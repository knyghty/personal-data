//! Tests for the Interactive Brokers source against a fake Flex Web Service.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use anyhow::ensure;
use axum::extract::{Query, State};
use axum::routing::get;

use super::*;
use crate::testing;

/// The token the tests configure.
const TOKEN: &str = "secret-flex-token";

/// The fake behind a lock.
type Fake = Arc<Mutex<Seen>>;

/// What the fake Flex Web Service serves and saw.
#[derive(Default)]
struct Seen {
    /// Answer every `SendRequest` with this error code instead.
    fail: Option<&'static str>,
    /// A weekday without a statement, like a market holiday.
    holiday: Option<NaiveDate>,
    /// `GetStatement` answers 1019 before each report until this many polls were made for it.
    not_ready: usize,
    /// The account's opening date.
    opened: Option<NaiveDate>,
    /// Polls made per reference code.
    polls: HashMap<String, usize>,
    /// Every query received, with the endpoint as `endpoint`.
    queries: Vec<HashMap<String, String>>,
    /// The window of each reference code handed out.
    windows: Vec<(NaiveDate, NaiveDate)>,
}

/// Lock a fake, poisoned or not.
fn lock<Inner>(shared: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A date from a `yyyyMMdd` query parameter.
fn param_date(query: &HashMap<String, String>, name: &str) -> Option<NaiveDate> {
    let Some(text) = query.get(name) else {
        return None;
    };
    NaiveDate::parse_from_str(text, "%Y%m%d").ok()
}

/// A report for `from` to `to`: account information and one NAV row per day the account was open.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn report_xml(from: NaiveDate, to: NaiveDate, opened: Option<NaiveDate>) -> String {
    let opened_attr = opened.map_or_else(String::new, |day| {
        format!(" dateOpened=\"{}\"", day.format("%Y%m%d"))
    });
    let mut rows: Vec<String> = Vec::new();
    let mut day = from;
    while day <= to {
        if opened.is_none_or(|start| day >= start) {
            rows.push(format!(
                "<EquitySummaryByReportDateInBase accountId=\"U1\" reportDate=\"{}\" total=\"100.5\" />",
                day.format("%Y%m%d")
            ));
        }
        day = day.succ_opt().unwrap_or(NaiveDate::MAX);
    }
    format!(
        "<FlexQueryResponse queryName=\"personal-data\" type=\"AF\"><FlexStatements count=\"1\">\
         <FlexStatement accountId=\"U1\" fromDate=\"{}\" toDate=\"{}\">\
         <AccountInformation accountId=\"U1\" name=\"A &amp; B\"{opened_attr} />\
         <EquitySummaryInBase>{}</EquitySummaryInBase><Trades />\
         </FlexStatement></FlexStatements></FlexQueryResponse>",
        from.format("%Y%m%d"),
        to.format("%Y%m%d"),
        rows.concat(),
    )
}

/// An error reply.
fn error_xml(code: &str, message: &str) -> String {
    format!(
        "<FlexStatementResponse timestamp=\"x\"><Status>Fail</Status><ErrorCode>{code}</ErrorCode>\
         <ErrorMessage>{message}</ErrorMessage></FlexStatementResponse>"
    )
}

/// A window narrowed to weekdays, as the source asks for it.
fn weekdays(window: (NaiveDate, NaiveDate)) -> (NaiveDate, NaiveDate) {
    let (mut from, mut to) = window;
    while matches!(from.weekday(), Weekday::Sat | Weekday::Sun) {
        from = from.succ_opt().unwrap_or(from);
    }
    while matches!(to.weekday(), Weekday::Sat | Weekday::Sun) {
        to = to.pred_opt().unwrap_or(to);
    }
    (from, to)
}

/// Take the queries the fake saw so far.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn queries(fake: &Fake) -> Vec<HashMap<String, String>> {
    mem::take(&mut lock(fake).queries)
}

/// An app wired to a fake GitHub and a fake Flex Web Service.
#[expect(
    clippy::significant_drop_tightening,
    reason = "the fake holds its lock for the whole request"
)]
async fn setup(state: Seen) -> (Arc<App>, testing::Shared, Fake) {
    let (github, recorded) = testing::fake_github().await;
    let fake: Fake = Arc::new(Mutex::new(state));
    let send = async |State(shared): State<Fake>,
                      Query(mut query): Query<HashMap<String, String>>|
           -> String {
        let mut seen = lock(&shared);
        drop(query.insert("endpoint".to_owned(), "SendRequest".to_owned()));
        seen.queries.push(query.clone());
        if let Some(code) = seen.fail {
            return error_xml(code, "Token has expired.");
        }
        if query.get("t").map(String::as_str) != Some(TOKEN)
            || query.get("v").map(String::as_str) != Some("3")
        {
            return error_xml("1015", "Token is invalid.");
        }
        let (Some(from), Some(to)) = (param_date(&query, "fd"), param_date(&query, "td")) else {
            // The query's own period: answered, but never fetched in these tests.
            return "<FlexStatementResponse timestamp=\"x\"><Status>Success</Status><ReferenceCode>0</ReferenceCode>\
                    </FlexStatementResponse>"
                .to_owned();
        };
        // Like IBKR, no statement for a window that starts before the account opened.
        if seen.opened.is_some_and(|day| from < day)
            || seen.holiday == Some(to)
            || matches!(to.weekday(), Weekday::Sat | Weekday::Sun)
        {
            return error_xml("1003", "Statement is not available.");
        }
        seen.windows.push((from, to));
        format!(
            "<FlexStatementResponse timestamp=\"x\"><Status>Success</Status><ReferenceCode>{}</ReferenceCode>\
             <url>https://example.invalid</url></FlexStatementResponse>",
            seen.windows.len()
        )
    };
    let fetch = async |State(shared): State<Fake>,
                       Query(mut query): Query<HashMap<String, String>>|
           -> String {
        let mut seen = lock(&shared);
        drop(query.insert("endpoint".to_owned(), "GetStatement".to_owned()));
        seen.queries.push(query.clone());
        let reference = query.get("q").cloned().unwrap_or_default();
        let not_ready = seen.not_ready;
        let polls = seen.polls.entry(reference.clone()).or_default();
        *polls = polls.saturating_add(1);
        if *polls <= not_ready {
            return error_xml(
                "1019",
                "Statement generation in progress. Please try again shortly.",
            );
        }
        let window = reference
            .parse::<usize>()
            .ok()
            .and_then(|index| seen.windows.get(index.saturating_sub(1)).copied());
        let Some((from, to)) = window else {
            return error_xml("1017", "Reference code is invalid.");
        };
        report_xml(from, to, seen.opened)
    };
    let router = Router::new()
        .route("/SendRequest", get(send))
        .route("/GetStatement", get(fetch))
        .with_state(Arc::clone(&fake));
    let base = testing::serve(router).await;
    let app = testing::app_with(&github, |cfg| {
        cfg.ibkr = Some(Flex {
            query: "123456".to_owned(),
            token: TOKEN.to_owned(),
            url: base,
        });
    });
    (app, recorded, fake)
}

/// The reports in every committed file, by window.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn stored(recorded: &testing::Shared) -> Result<Vec<Value>> {
    let seen = testing::lock(recorded);
    let mut out = Vec::new();
    for blob in &seen.blobs {
        let envelope: Value = tri!(serde_json::from_str(blob));
        out.push(envelope);
    }
    drop(seen);
    Ok(out)
}

/// The first run probes the last week, fetches a window up to yesterday, then backfills to the opening date over later runs; later
/// runs fetch again from a week back.
#[tokio::test]
async fn backfills_to_opening_then_overlaps() -> Result<()> {
    let yesterday = tri!(Utc::now().date_naive().pred_opt().context("yesterday"));
    let opened = tri!(yesterday.checked_sub_days(Days::new(200)).context("opened"));
    let (app, recorded, fake) = setup(Seen {
        not_ready: 1,
        opened: Some(opened),
        ..Default::default()
    })
    .await;

    tri!(Ibkr.daily(&app).await);
    let windows = mem::take(&mut lock(&fake).windows);
    let probe = tri!(
        yesterday
            .checked_sub_days(Days::new(PROBE_DAYS.saturating_sub(1)))
            .context("probe")
    );
    let first = tri!(window_start(yesterday));
    let second_end = tri!(first.pred_opt().context("day"));
    let second = tri!(window_start(second_end));
    let expected = [
        (probe, yesterday),
        (first, yesterday),
        (second, second_end),
        (opened, tri!(second.pred_opt().context("day"))),
    ]
    .map(weekdays);
    ensure!(
        windows == expected,
        "a probe, a window, then two backfill windows down to the opening date: {windows:?}"
    );
    let sent = queries(&fake);
    ensure!(sent.len() == 12, "each report polled twice: {}", sent.len());
    ensure!(
        app.store.get::<NaiveDate>(BACKFILL_KEY) == Some(opened),
        "the backfill reached the opening date but has not checked past it"
    );

    tri!(Ibkr.daily(&app).await);
    let rerun = mem::take(&mut lock(&fake).windows);
    let overlap = tri!(
        yesterday
            .checked_sub_days(Days::new(OVERLAP_DAYS))
            .context("overlap")
    );
    ensure!(
        rerun == [weekdays((overlap, yesterday))],
        "only the overlap: {rerun:?}"
    );
    ensure!(
        app.store.get::<NaiveDate>(BACKFILL_KEY).is_none(),
        "the backfill is done"
    );

    let files = tri!(stored(&recorded));
    ensure!(files.len() == 5, "five reports: {}", files.len());
    let newest = tri!(files.first().context("a file"));
    ensure!(
        newest.pointer("/request/td")
            == Some(&json!(
                weekdays((yesterday, yesterday))
                    .1
                    .format("%Y-%m-%d")
                    .to_string()
            )),
        "the window is in the request"
    );
    ensure!(
        newest.pointer("/response/statements/0/sections/AccountInformation/0/name")
            == Some(&json!("A & B")),
        "attributes are unescaped"
    );
    ensure!(
        newest.pointer("/response/statements/0/sections/Trades") == Some(&json!([])),
        "an empty section is an empty list"
    );
    ensure!(
        newest.pointer("/response/statements/0/sections/EquitySummaryInBase/0/_tag")
            == Some(&json!("EquitySummaryByReportDateInBase")),
        "rows carry their tag"
    );
    let blobs = testing::lock(&recorded).blobs.join("\n");
    ensure!(!blobs.contains(TOKEN), "the token is not stored");
    ensure!(
        testing::lock(&recorded).commit_messages
            == ["ibkr: daily (4 reports)", "ibkr: daily (1 reports)"],
        "one commit a run"
    );
    Ok(())
}

/// An expired token fails the run with what to do, without the token, and stores nothing.
#[tokio::test]
async fn expired_token_fails_with_a_hint() -> Result<()> {
    let (app, recorded, _fake) = setup(Seen {
        fail: Some("1012"),
        ..Default::default()
    })
    .await;
    let Err(error) = Ibkr.daily(&app).await else {
        bail!("an expired token fails the run");
    };
    let text = format!("{error:#}");
    ensure!(text.contains("1012"), "the code: {text}");
    ensure!(text.contains("IBKR_FLEX_TOKEN"), "the hint: {text}");
    ensure!(!text.contains(TOKEN), "no token: {text}");
    ensure!(testing::lock(&recorded).blobs.is_empty(), "nothing stored");
    ensure!(
        app.store.get::<NaiveDate>(NEXT_KEY).is_none(),
        "starts over next run"
    );
    Ok(())
}

/// An account opened recently: the window starts at its opening date, where IBKR has statements, and there is
/// nothing to backfill.
#[tokio::test]
async fn starts_at_a_recent_opening() -> Result<()> {
    let yesterday = tri!(Utc::now().date_naive().pred_opt().context("yesterday"));
    let opened = tri!(yesterday.checked_sub_days(Days::new(30)).context("opened"));
    let (app, _recorded, fake) = setup(Seen {
        opened: Some(opened),
        ..Default::default()
    })
    .await;
    tri!(Ibkr.daily(&app).await);
    let windows = mem::take(&mut lock(&fake).windows);
    let probe = tri!(
        yesterday
            .checked_sub_days(Days::new(PROBE_DAYS.saturating_sub(1)))
            .context("probe")
    );
    ensure!(
        windows == [(probe, yesterday), (opened, yesterday)].map(weekdays),
        "from the opening date: {windows:?}"
    );
    ensure!(
        app.store.get::<NaiveDate>(BACKFILL_KEY).is_none(),
        "nothing to backfill"
    );
    Ok(())
}

/// A window that ends on a holiday ends a weekday earlier.
#[tokio::test]
async fn steps_back_over_a_holiday() -> Result<()> {
    let yesterday = tri!(Utc::now().date_naive().pred_opt().context("yesterday"));
    let last = weekdays((yesterday, yesterday)).1;
    let before = weekdays((last, tri!(last.pred_opt().context("day")))).1;
    let (app, _recorded, fake) = setup(Seen {
        holiday: Some(last),
        ..Default::default()
    })
    .await;
    tri!(Ibkr.daily(&app).await);
    let windows = mem::take(&mut lock(&fake).windows);
    let probe = tri!(
        yesterday
            .checked_sub_days(Days::new(PROBE_DAYS.saturating_sub(1)))
            .context("probe")
    );
    ensure!(
        windows.first() == Some(&(weekdays((probe, yesterday)).0, before)),
        "the probe ends before the holiday: {windows:?}"
    );
    Ok(())
}

/// When IBKR has no statement even for the last week, the run fails with the code and keeps trying hourly; once a
/// pull succeeded, the hourly job leaves it to the daily one.
#[tokio::test]
async fn unavailable_fails_and_hourly_retries() -> Result<()> {
    let (app, recorded, fake) = setup(Seen {
        fail: Some("1003"),
        ..Default::default()
    })
    .await;
    let Err(error) = Ibkr.hourly(&app).await else {
        bail!("no statement fails the run");
    };
    let text = format!("{error:#}");
    ensure!(text.contains("1003"), "the code: {text}");
    ensure!(
        text.contains("also without dates"),
        "what was tried: {text}"
    );
    ensure!(testing::lock(&recorded).blobs.is_empty(), "nothing stored");
    ensure!(
        app.store.get::<NaiveDate>(NEXT_KEY).is_none(),
        "starts over next run"
    );

    lock(&fake).fail = None;
    tri!(Ibkr.hourly(&app).await);
    ensure!(
        app.store.get::<NaiveDate>(NEXT_KEY).is_some(),
        "the first pull happened hourly"
    );
    drop(mem::take(&mut lock(&fake).windows));
    tri!(Ibkr.hourly(&app).await);
    ensure!(
        lock(&fake).windows.is_empty(),
        "later hours leave it to the daily job"
    );
    Ok(())
}

/// Without a token or query the source does nothing.
#[tokio::test]
async fn unconfigured_is_skipped() -> Result<()> {
    let (github, recorded) = testing::fake_github().await;
    let app = testing::app(&github);
    tri!(Ibkr.daily(&app).await);
    ensure!(testing::lock(&recorded).blobs.is_empty(), "nothing stored");
    Ok(())
}

/// Replies parse into reference codes, failures and reports.
#[test]
fn replies_parse() -> Result<()> {
    let ok = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<FlexStatementResponse timestamp=\"x\">\n<Status>Success</Status>\n<ReferenceCode>42</ReferenceCode>\n</FlexStatementResponse>";
    ensure!(
        matches!(tri!(reply(ok)), Reply::Reference(code) if code == "42"),
        "a reference code"
    );
    let failed = error_xml("1019", "Statement generation in progress &amp; more.");
    ensure!(
        matches!(tri!(reply(&failed)), Reply::Failed(code, message)
            if code == "1019" && message == "Statement generation in progress & more."),
        "a failure"
    );
    ensure!(reply("<html></html>").is_err(), "anything else is an error");
    Ok(())
}
