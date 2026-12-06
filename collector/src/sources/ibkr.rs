//! Pull the owner's Interactive Brokers account through IBKR's Flex Web Service (v3), daily.
//!
//! IBKR offers individual accounts no other unattended API: the Web API needs a gateway logged into by hand, and its
//! OAuth is for advisors and businesses. The owner builds one Activity Flex Query in the portal (XML, with the
//! sections wanted) and a Flex Web Service token, valid for up to a year. Each run asks for a report of the query over
//! a date window (`SendRequest`), then polls for it (`GetStatement`) until IBKR has generated it.
//!
//! The report is XML of attributes only: `FlexQueryResponse` > `FlexStatements` > one `FlexStatement` per account >
//! sections (`Trades`, `CashTransactions`, `EquitySummaryInBase` and so on) > rows. It is stored as JSON in that
//! shape, `{query attributes, statements: [{statement attributes, sections: {Section: [{_tag, row attributes}]}}]}`, so
//! the query server reads it with its JSON functions. A section that is a single element, like
//! `AccountInformation`, is a list of that one row.
//!
//! The first run probes the last `PROBE_DAYS` to learn the accounts' opening dates, since IBKR answers 1003 for a
//! window that starts before an account opened. It then fetches the last `WINDOW_DAYS` (from the newest opening date at
//! the earliest), then backfills a few windows a run back to the account's opening
//! date (`AccountInformation/@dateOpened`). Later runs fetch again from a week before the last
//! run up to yesterday, since IBKR corrects recent days. The token never reaches the bucket, the logs or Sentry:
//! stored requests name the window only, and errors drop the URL.

#[cfg(test)]
mod tests;

use alloc::sync::Arc;
use core::mem;
use core::time::Duration;

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use axum::Router;
use chrono::{DateTime, Datelike as _, Days, NaiveDate, Utc, Weekday};
use quick_xml::escape::resolve_predefined_entity;
use quick_xml::events::{BytesStart, Event};
use quick_xml::{Reader, XmlVersion};
use serde_json::{Map, Value, json};
use tokio::time::sleep;
use tracing::{info, warn};

use super::Source;
use crate::app::App;
use crate::storage::{self, File};
use crate::tri;

/// Store key of the date before which the backfill continues, present while it is unfinished.
const BACKFILL_KEY: &str = "ibkr/v2/backfill_before";
/// Backfill windows per run, so a long history fills over a few days without long runs.
const BACKFILL_PER_RUN: usize = if cfg!(test) { 2 } else { 8 };
/// The earliest date the backfill reaches when the account's opening date is unknown.
const EARLIEST: NaiveDate = match NaiveDate::from_ymd_opt(2000, 1, 1) {
    Some(date) => date,
    // The date is valid, so this arm is never taken.
    None => NaiveDate::MIN,
};
/// Store key of the first day the next run fetches.
const NEXT_KEY: &str = "ibkr/v2/next_from";
/// Days fetched again each run, since IBKR books and corrects the last days late.
const OVERLAP_DAYS: u64 = 7;
/// Days of the first run's probe window, ending yesterday.
const PROBE_DAYS: u64 = 7;
/// Pause before each request: the limit is one a second and ten a minute per token.
const PACE_MS: u64 = if cfg!(test) { 0 } else { 6500 };
/// Weekdays a window's end steps back past while IBKR has no statement for it (market holidays).
const HOLIDAY_STEPS: u32 = 3;
/// Attempts per call while IBKR says to try again shortly.
const POLLS: u32 = if cfg!(test) { 3 } else { 30 };
/// Error codes that mean the report is not ready or IBKR is busy: try again shortly.
const RETRY_CODES: [&str; 10] = [
    "1001", "1004", "1005", "1006", "1007", "1008", "1009", "1018", "1019", "1021",
];
/// Directory name under `raw/`.
const SOURCE: &str = "ibkr";
/// The error code of a statement IBKR has no data for, as for days before the account opened.
const UNAVAILABLE: &str = "1003";
/// The longest window one report spans, in days, both ends included. IBKR allows 365, but a year of every section
/// for two accounts, broken out by day, is a large XML document to hold in memory twice on a 512 MB machine.
const WINDOW_DAYS: u64 = 92;

/// The Flex Web Service for the configured query.
struct Api<'app> {
    /// HTTP, the store and GitHub.
    app: &'app App,
    /// The query, token and base.
    flex: &'app Flex,
}

impl Api<'_> {
    /// GET `endpoint` with the token, version 3 and `params`, after the pace. The error leaves the URL out, since it
    /// holds the token.
    async fn call(&self, endpoint: &str, params: &[(&str, String)]) -> Result<String> {
        sleep(Duration::from_millis(PACE_MS)).await;
        let mut query = vec![("t", self.flex.token.clone()), ("v", "3".to_owned())];
        query.extend(params.iter().cloned());
        let reply = tri!(
            self.app
                .http
                .get(format!("{}/{endpoint}", self.flex.url))
                .query(&query)
                .send()
                .await
                .map_err(reqwest::Error::without_url)
                .with_context(|| format!("ibkr {endpoint}"))
        );
        let status = reply.status();
        let text = tri!(
            reply
                .text()
                .await
                .map_err(reqwest::Error::without_url)
                .with_context(|| format!("ibkr {endpoint}"))
        );
        if !status.is_success() {
            let snippet: String = text.chars().take(300).collect();
            bail!("ibkr {endpoint}: {status}: {snippet}");
        }
        Ok(text)
    }

    /// Whether IBKR accepts a request for the query over its own period, without dates. Only asks for a reference
    /// code, which it hands out once the statement exists.
    async fn reference(&self) -> Result<bool> {
        let text = tri!(
            self.call("SendRequest", &[("q", self.flex.query.clone())])
                .await
        );
        Ok(match tri!(reply(&text)) {
            Reply::Reference(_) => true,
            Reply::Failed(..) | Reply::Report(_) => false,
        })
    }

    /// The report of the query from `from` to `to`, both included, as stored JSON; `None` when IBKR has no
    /// statement for the window.
    async fn statement(&self, from: NaiveDate, to: NaiveDate) -> Result<Option<Value>> {
        let window = [
            ("q", self.flex.query.clone()),
            ("fd", from.format("%Y%m%d").to_string()),
            ("td", to.format("%Y%m%d").to_string()),
        ];
        let mut attempt = 0_u32;
        let reference = loop {
            attempt = attempt.saturating_add(1);
            let text = tri!(self.call("SendRequest", &window).await);
            match tri!(reply(&text)) {
                Reply::Reference(reference) => break reference,
                Reply::Failed(code, _) if code == UNAVAILABLE => return Ok(None),
                Reply::Failed(code, message) if is_retry(&code) && attempt < POLLS => {
                    warn!("ibkr: SendRequest {code} {message}, retrying");
                }
                Reply::Failed(code, message) => bail!(failure("SendRequest", &code, &message)),
                Reply::Report(_) => bail!("ibkr SendRequest: a report instead of a reference code"),
            }
        };
        let mut polls = 0_u32;
        loop {
            polls = polls.saturating_add(1);
            let text = tri!(self.call("GetStatement", &[("q", reference.clone())]).await);
            match tri!(reply(&text)) {
                Reply::Report(report) => return Ok(Some(report)),
                Reply::Failed(code, _) if code == UNAVAILABLE => return Ok(None),
                Reply::Failed(code, message) if is_retry(&code) && polls < POLLS => {
                    info!("ibkr: GetStatement {code} {message}, polling");
                }
                Reply::Failed(code, message) => bail!(failure("GetStatement", &code, &message)),
                Reply::Reference(_) => {
                    bail!("ibkr GetStatement: a reference code instead of a report")
                }
            }
        }
    }
}

/// One XML element: its name, attributes, children and text.
#[derive(Debug, Default)]
struct Element {
    /// Attributes, unescaped, in document order.
    attributes: Map<String, Value>,
    /// Child elements in document order.
    children: Vec<Self>,
    /// The element's name.
    tag: String,
    /// The text directly inside, unescaped, and trimmed once the element ends.
    text: String,
}

impl Element {
    /// The element for a start tag, with its attributes.
    fn open(start: &BytesStart<'_>) -> Result<Self> {
        let mut attributes = Map::new();
        for attribute in start.attributes() {
            let pair = tri!(attribute.context("ibkr report attribute"));
            let name = pair.key.0.to_owned();
            let value = tri!(
                pair.normalized_value(XmlVersion::Implicit1_0)
                    .context("ibkr report attribute value")
            );
            drop(attributes.insert(name, Value::String(value.into_owned())));
        }
        Ok(Self {
            attributes,
            children: Vec::new(),
            tag: start.name().0.to_owned(),
            text: String::new(),
        })
    }

    /// The element as a row: its attributes with `_tag`, its children as `_rows` and its text as `_text`, when any.
    fn row(&self) -> Value {
        let mut row = self.attributes.clone();
        drop(row.insert("_tag".to_owned(), Value::String(self.tag.clone())));
        if !self.children.is_empty() {
            let rows = self.children.iter().map(Self::row).collect();
            drop(row.insert("_rows".to_owned(), Value::Array(rows)));
        }
        if !self.text.is_empty() {
            drop(row.insert("_text".to_owned(), Value::String(self.text.clone())));
        }
        Value::Object(row)
    }

    /// A `FlexStatement` as stored: its attributes and its sections by name, each a list of rows.
    #[expect(clippy::single_call_fn, reason = "kept apart for readability")]
    fn statement(&self) -> Value {
        let mut sections = Map::new();
        for section in &self.children {
            let rows: Vec<Value> = if !section.children.is_empty() {
                section.children.iter().map(Self::row).collect()
            } else if section.attributes.is_empty() {
                // An empty section, like `<Trades />`.
                Vec::new()
            } else {
                vec![section.row()]
            };
            let entry = sections
                .entry(section.tag.clone())
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(list) = entry.as_array_mut() {
                list.extend(rows);
            }
        }
        let mut statement = self.attributes.clone();
        drop(statement.insert("sections".to_owned(), Value::Object(sections)));
        Value::Object(statement)
    }

    /// The text of the first child named `tag`.
    fn text_of(&self, tag: &str) -> Option<&str> {
        self.children
            .iter()
            .find(|child| child.tag == tag)
            .map(|child| child.text.as_str())
    }
}

/// The Flex Web Service settings: the Activity Flex Query's id and the token, from the IBKR portal.
#[derive(Clone, Debug)]
pub(crate) struct Flex {
    /// The Activity Flex Query's id.
    pub query: String,
    /// The Flex Web Service token, valid for up to a year; a secret.
    pub token: String,
    /// The Flex Web Service base, before `/SendRequest`.
    pub url: String,
}

/// The Interactive Brokers source.
pub(super) struct Ibkr;

#[async_trait]
impl Source for Ibkr {
    /// Fetch from the last run's overlap to yesterday, then continue the backfill.
    async fn daily(&self, app: &App) -> Result<()> {
        let Some(flex) = app.cfg.ibkr.as_ref() else {
            info!("ibkr: not configured, skipping");
            return Ok(());
        };
        pull(app, flex).await
    }

    /// Until the first pull succeeds, try it every hour rather than wait a day: a daily job that ran before the token
    /// was set counts as done.
    async fn hourly(&self, app: &App) -> Result<()> {
        let Some(flex) = app.cfg.ibkr.as_ref() else {
            return Ok(());
        };
        if app.store.get::<NaiveDate>(NEXT_KEY).is_some() {
            return Ok(());
        }
        pull(app, flex).await
    }

    fn name(&self) -> &'static str {
        SOURCE
    }

    fn router(&self) -> Router<Arc<App>> {
        Router::new()
    }
}

/// What a Flex Web Service call answered.
#[derive(Debug)]
enum Reply {
    /// A failure: the error code and message.
    Failed(String, String),
    /// A reference code to fetch the report with.
    Reference(String),
    /// The report, as stored.
    Report(Value),
}

/// The state of one daily run.
struct Run<'app> {
    /// The Flex Web Service.
    api: Api<'app>,
    /// Reports to commit.
    files: Vec<File>,
    /// Whether every forward window was fetched.
    forward_done: bool,
    /// The first day the forward windows started from.
    forward_from: Option<NaiveDate>,
    /// The newest opening date among the accounts, once a report named it.
    newest_opened: Option<NaiveDate>,
    /// When the run started; the files are stamped with it.
    now: DateTime<Utc>,
    /// The oldest opening date among the accounts, once a report named it.
    opened: Option<NaiveDate>,
}

impl Run<'_> {
    /// Fetch windows back from `before` (exclusive) to the account's opening date, at most `BACKFILL_PER_RUN`; `before`
    /// becomes `None` once the backfill reaches the start.
    async fn backfill(&mut self, before: &mut Option<NaiveDate>) -> Result<()> {
        for _ in 0..BACKFILL_PER_RUN {
            let Some(end_before) = *before else {
                return Ok(());
            };
            let floor = self.opened.unwrap_or(EARLIEST);
            let Some(to) = end_before.pred_opt().filter(|day| *day >= floor) else {
                *before = None;
                return Ok(());
            };
            let from = tri!(window_start(to)).max(floor);
            let Some(found) = tri!(self.fetch(from, to).await) else {
                // IBKR has nothing that far back for at least one account: stop there.
                info!("ibkr: backfill ends at {to}, no statement for {from} to {to}");
                *before = None;
                return Ok(());
            };
            // Without an opening date, the first window with nothing in it ends the backfill.
            *before = (found || self.opened.is_some()).then_some(from);
        }
        Ok(())
    }

    /// Fetch and keep the report from `from` to `to`; whether it held any rows, or `None` when IBKR has no
    /// statement for the window.
    ///
    /// IBKR makes statements for weekdays only and answers 1003 for a window that ends on a weekend or holiday, so the
    /// window is narrowed to weekdays, and its end steps back a weekday at a time while IBKR has nothing.
    async fn fetch(
        &mut self,
        window_from: NaiveDate,
        window_to: NaiveDate,
    ) -> Result<Option<bool>> {
        let from = weekday_from(window_from);
        let mut to = weekday_until(window_to);
        if from > to {
            // Only a weekend: nothing to ask for.
            return Ok(Some(false));
        }
        let mut steps = 0_u32;
        let report = loop {
            if let Some(report) = tri!(self.api.statement(from, to).await) {
                break report;
            }
            let earlier = to.pred_opt().map(weekday_until).filter(|day| *day >= from);
            match earlier {
                Some(day) if steps < HOLIDAY_STEPS => {
                    steps = steps.saturating_add(1);
                    info!("ibkr: no statement up to {to}, trying up to {day}");
                    to = day;
                }
                _ => return Ok(None),
            }
        };
        let dates = opening_dates(&report);
        if self.opened.is_none() {
            self.opened = dates.iter().min().copied();
        }
        if self.newest_opened.is_none() {
            self.newest_opened = dates.iter().max().copied();
        }
        let found = has_rows(&report);
        let body = tri!(serde_json::to_string(&report));
        let request = json!({
            "endpoint": "FlexWebService/SendRequest",
            "fd": from.format("%Y-%m-%d").to_string(),
            "td": to.format("%Y-%m-%d").to_string(),
        });
        let suffix = format!("{}_{}", from.format("%Y-%m-%d"), to.format("%Y-%m-%d"));
        self.files.push(File {
            path: storage::path(SOURCE, "statement", self.now, Some(&suffix), "json"),
            content: tri!(storage::envelope(self.now, request, &body)),
        });
        Ok(Some(found))
    }

    /// Fetch `from` to `to` in windows of at most `WINDOW_DAYS`, oldest first.
    async fn forward(&mut self, from: NaiveDate, to: NaiveDate) -> Result<()> {
        self.forward_from = Some(from);
        let mut start = from;
        while start <= to {
            let end = tri!(
                start
                    .checked_add_days(Days::new(WINDOW_DAYS.saturating_sub(1)))
                    .context("window end")
            )
            .min(to);
            if tri!(self.fetch(start, end).await).is_none() {
                bail!(failure(
                    "SendRequest",
                    UNAVAILABLE,
                    &format!("Statement is not available for {start} to {end}")
                ));
            }
            start = tri!(end.succ_opt().context("next window"));
        }
        self.forward_done = true;
        Ok(())
    }

    /// The first run's start: fetch the last `PROBE_DAYS` to learn the opening dates, then start a full window back,
    /// but not before the newest account opened.
    async fn probe(&mut self, end: NaiveDate) -> Result<NaiveDate> {
        let start = tri!(
            end.checked_sub_days(Days::new(PROBE_DAYS.saturating_sub(1)))
                .context("probe start")
        );
        if tri!(self.fetch(start, end).await).is_none() {
            let undated = if tri!(self.api.reference().await) {
                "but a request without dates (the query's own period) is accepted, so IBKR refuses the date window"
            } else {
                "and also without dates (the query's own period), so the query or its accounts have no statements"
            };
            bail!(failure(
                "SendRequest",
                UNAVAILABLE,
                &format!("Statement is not available for {start} to {end}, {undated}")
            ));
        }
        let full = tri!(window_start(end));
        Ok(self
            .newest_opened
            .map_or(full, |day| full.max(day).min(end)))
    }
}

/// An error for a failed call, with what to do about the ones the owner must fix.
fn failure(endpoint: &str, code: &str, message: &str) -> String {
    let hint = match code {
        "1012" | "1015" => {
            ": make a new Flex Web Service token in the IBKR portal and set it as IBKR_FLEX_TOKEN"
        }
        "1014" => ": check IBKR_FLEX_QUERY_ID against the query's id in the portal",
        "1010" => ": the query must be an Activity Flex Query",
        "1003" => {
            ": check the query's accounts and date settings in the portal, and that the token belongs to the same user"
        }
        _ => "",
    };
    format!("ibkr {endpoint}: {code} {message}{hint}")
}

/// Whether `error` is IBKR refusing for a reason only the owner can fix in the portal (no statement, token, query),
/// which no deploy fixes.
#[expect(clippy::single_call_fn, reason = "tested on its own")]
pub(crate) fn owner_must_fix(error: &str) -> bool {
    ["ibkr SendRequest: ", "ibkr GetStatement: "]
        .iter()
        .filter_map(|prefix| error.strip_prefix(prefix))
        .any(|rest| {
            ["1003 ", "1010 ", "1012 ", "1014 ", "1015 "]
                .iter()
                .any(|code| rest.starts_with(code))
        })
}

/// Whether any section other than the account's information has rows.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn has_rows(report: &Value) -> bool {
    statements(report).iter().any(|statement| {
        statement
            .get("sections")
            .and_then(Value::as_object)
            .is_some_and(|sections| {
                sections.iter().any(|(name, rows)| {
                    name != "AccountInformation"
                        && rows.as_array().is_some_and(|list| !list.is_empty())
                })
            })
    })
}

/// Whether IBKR says to try `code` again shortly.
fn is_retry(code: &str) -> bool {
    RETRY_CODES.contains(&code)
}

/// The opening dates of the report's accounts.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn opening_dates(report: &Value) -> Vec<NaiveDate> {
    statements(report)
        .iter()
        .filter_map(|statement| statement.pointer("/sections/AccountInformation/0/dateOpened"))
        .filter_map(Value::as_str)
        .filter_map(|text| {
            NaiveDate::parse_from_str(text, "%Y%m%d")
                .or_else(|_| NaiveDate::parse_from_str(text, "%Y-%m-%d"))
                .or_else(|_| NaiveDate::parse_from_str(text, "%m/%d/%Y"))
                .ok()
        })
        .collect()
}

/// Parse an XML document into its root element.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn parse(xml: &str) -> Result<Element> {
    let mut reader = Reader::from_str(xml);
    let mut stack: Vec<Element> = Vec::new();
    loop {
        let event = tri!(reader.read_event().context("ibkr report XML"));
        let finished = match event {
            Event::Start(start) => {
                stack.push(tri!(Element::open(&start)));
                None
            }
            Event::Empty(start) => {
                let element = tri!(Element::open(&start));
                match stack.last_mut() {
                    Some(parent) => {
                        parent.children.push(element);
                        None
                    }
                    None => Some(element),
                }
            }
            Event::End(_) => {
                let mut element = tri!(stack.pop().context("ibkr report XML: unbalanced end tag"));
                let text = mem::take(&mut element.text);
                text.trim().clone_into(&mut element.text);
                match stack.last_mut() {
                    Some(parent) => {
                        parent.children.push(element);
                        None
                    }
                    None => Some(element),
                }
            }
            Event::Text(text) => {
                if let Some(current) = stack.last_mut() {
                    current.text.push_str(&text.xml10_content());
                }
                None
            }
            Event::GeneralRef(reference) => {
                if let Some(current) = stack.last_mut() {
                    let character =
                        tri!(reference.resolve_char_ref().context("ibkr report entity"));
                    if let Some(letter) = character {
                        current.text.push(letter);
                    } else {
                        let name = reference.xml10_content();
                        let resolved = resolve_predefined_entity(&name)
                            .map_or_else(|| format!("&{name};"), str::to_owned);
                        current.text.push_str(&resolved);
                    }
                }
                None
            }
            Event::Eof => bail!("ibkr report XML: no root element"),
            Event::CData(_)
            | Event::Comment(_)
            | Event::Decl(_)
            | Event::PI(_)
            | Event::DocType(_) => None,
        };
        if let Some(root) = finished {
            return Ok(root);
        }
    }
}

/// One pull: the windows since the last, then a few backfill windows.
async fn pull(app: &App, flex: &Flex) -> Result<()> {
    let api = Api { app, flex };
    let now = Utc::now();
    let end = tri!(now.date_naive().pred_opt().context("yesterday"));
    let stored: Option<NaiveDate> = app.store.get(NEXT_KEY);
    let mut run = Run {
        api,
        files: Vec::new(),
        forward_done: false,
        forward_from: None,
        newest_opened: None,
        now,
        opened: None,
    };
    let mut result = match stored {
        Some(next) => run.forward(next.min(end), end).await,
        None => match run.probe(end).await {
            Ok(from) => run.forward(from, end).await,
            Err(error) => Err(error),
        },
    };
    let mut backfill: Option<NaiveDate> = if stored.is_none() {
        run.forward_from
    } else {
        app.store.get(BACKFILL_KEY)
    };
    if result.is_ok() {
        result = run.backfill(&mut backfill).await;
    }
    let message = format!("ibkr: daily ({} reports)", run.files.len());
    drop(tri!(app.save(&run.files, &message).await));
    if stored.is_none() && run.files.is_empty() && result.is_err() {
        // Nothing fetched on the first run: start over next time.
        return result;
    }
    if run.forward_done {
        let next = tri!(
            end.checked_sub_days(Days::new(OVERLAP_DAYS))
                .context("next window")
        );
        tri!(app.store.set(NEXT_KEY, &next));
    }
    match backfill {
        Some(before) => tri!(app.store.set(BACKFILL_KEY, &before)),
        None => tri!(app.store.remove(BACKFILL_KEY)),
    }
    result
}

/// What a Flex Web Service reply says: a reference code, a failure, or the report as stored.
fn reply(text: &str) -> Result<Reply> {
    let root = tri!(parse(text));
    if root.tag == "FlexStatementResponse" {
        if let Some(reference) = root
            .text_of("ReferenceCode")
            .filter(|code| !code.is_empty())
        {
            return Ok(Reply::Reference(reference.to_owned()));
        }
        let code = root.text_of("ErrorCode").unwrap_or_default().to_owned();
        let message = root.text_of("ErrorMessage").unwrap_or_default().to_owned();
        return Ok(Reply::Failed(code, message));
    }
    if root.tag != "FlexQueryResponse" {
        bail!("ibkr: unexpected reply <{}>", root.tag);
    }
    Ok(Reply::Report(report(&root)))
}

/// A `FlexQueryResponse` as stored: its attributes and its statements.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn report(root: &Element) -> Value {
    let list: Vec<Value> = root
        .children
        .iter()
        .filter(|child| child.tag == "FlexStatements")
        .flat_map(|statements| &statements.children)
        .filter(|child| child.tag == "FlexStatement")
        .map(Element::statement)
        .collect();
    let mut stored = root.attributes.clone();
    drop(stored.insert("statements".to_owned(), Value::Array(list)));
    Value::Object(stored)
}

/// The statements of a stored report.
fn statements(report: &Value) -> &[Value] {
    report
        .get("statements")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}

/// `day`, or the next weekday when it is a weekend day.
#[expect(clippy::single_call_fn, reason = "kept apart for readability")]
fn weekday_from(day: NaiveDate) -> NaiveDate {
    match day.weekday() {
        Weekday::Sat => day.checked_add_days(Days::new(2)).unwrap_or(day),
        Weekday::Sun => day.succ_opt().unwrap_or(day),
        Weekday::Mon | Weekday::Tue | Weekday::Wed | Weekday::Thu | Weekday::Fri => day,
    }
}

/// `day`, or the Friday before when it is a weekend day.
fn weekday_until(day: NaiveDate) -> NaiveDate {
    match day.weekday() {
        Weekday::Sat => day.pred_opt().unwrap_or(day),
        Weekday::Sun => day.checked_sub_days(Days::new(2)).unwrap_or(day),
        Weekday::Mon | Weekday::Tue | Weekday::Wed | Weekday::Thu | Weekday::Fri => day,
    }
}

/// The first day of the longest window that ends on `end`.
fn window_start(end: NaiveDate) -> Result<NaiveDate> {
    end.checked_sub_days(Days::new(WINDOW_DAYS.saturating_sub(1)))
        .context("window start")
}
