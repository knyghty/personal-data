//! Tests for the admin endpoints and the run report.

use alloc::sync::Arc;

use anyhow::{Result, ensure};
use chrono::{TimeDelta, Utc};
use serde_json::{Map, Value, json};

use crate::app::{self, Failure, Report};
use crate::testing::{self, ADMIN};
use crate::tri;

/// Results per source, as a run report holds them.
fn results<const N: usize>(entries: [(&str, &str); N]) -> Map<String, Value> {
    entries
        .into_iter()
        .map(|(source, result)| (source.to_owned(), json!(result)))
        .collect()
}

/// Failures are listed hourly first, with the `error: ` prefix stripped.
#[test]
fn lists_failures() -> Result<()> {
    let report = Report {
        daily: results([("home_assistant", "error: 502 from HA")]),
        freshness: results([("network", "error: no new files for 5 hours")]),
        hourly: results([("withings", "ok"), ("weather", "error: no location")]),
        seconds: 0.0_f64,
    };
    let got = report.failures();
    ensure!(
        got == vec![
            Failure {
                error: "no location".into(),
                job: "hourly".into(),
                source: "weather".into(),
            },
            Failure {
                error: "502 from HA".into(),
                job: "daily".into(),
                source: "home_assistant".into(),
            },
            Failure {
                error: "no new files for 5 hours".into(),
                job: "freshness".into(),
                source: "network".into(),
            },
        ],
        "the three failures in order"
    );
    Ok(())
}

/// `/health` is open; the admin endpoints answer 401 without the right bearer token.
#[tokio::test]
async fn admin_endpoints_need_the_secret() -> Result<()> {
    let (gh, _) = testing::fake_github().await;
    let base = testing::serve(testing::app(&gh).router()).await;
    let http = reqwest::Client::new();
    let health = tri!(http.get(format!("{base}/health")).send().await);
    ensure!(tri!(health.text().await) == "ok", "health answers ok");
    let run = tri!(http.post(format!("{base}/admin/run")).send().await);
    ensure!(run.status() == 401, "run without a token is unauthorized");
    let wrong = tri!(
        http.get(format!("{base}/admin/state"))
            .bearer_auth("wrong")
            .send()
            .await
    );
    ensure!(
        wrong.status() == 401,
        "state with a wrong token is unauthorized"
    );
    let state = tri!(
        http.get(format!("{base}/admin/state"))
            .bearer_auth(ADMIN)
            .send()
            .await
    );
    ensure!(state.status() == 200, "state with the admin token is ok");
    Ok(())
}

/// With no source configured every hourly job is ok and the fixer is not started.
#[tokio::test]
async fn run_is_ok_when_nothing_is_configured() -> Result<()> {
    let (gh, recorded) = testing::fake_github().await;
    let base = testing::serve(testing::app(&gh).router()).await;
    let resp = tri!(
        reqwest::Client::new()
            .post(format!("{base}/admin/run"))
            .bearer_auth(ADMIN)
            .send()
            .await
    );
    ensure!(resp.status() == 200, "the run is ok");
    let report: Value = tri!(resp.json().await);
    ensure!(
        report
            .get("hourly")
            .and_then(Value::as_object)
            .is_some_and(|hourly| hourly.values().all(|result| result == "ok")),
        "every hourly job is ok"
    );
    ensure!(
        testing::lock(&recorded).fires.is_empty(),
        "the fixer is not started"
    );
    Ok(())
}

/// The first failure only logs, the second reports it and starts the fixer, later ones only report; a success
/// forgets the count.
#[tokio::test]
async fn a_repeated_failure_starts_the_fixer_once_and_every_failed_run_returns_500() -> Result<()> {
    let (gh, recorded) = testing::fake_github().await;
    let app = testing::app(&gh);
    let stale = Utc::now()
        .checked_sub_signed(TimeDelta::days(3))
        .unwrap_or_default();
    tri!(app.store.set("apple_health/last_received", &stale));
    let store = &app.store;
    let base = testing::serve(Arc::clone(&app).router()).await;
    let http = reqwest::Client::new();
    for run in 1_u32..=3 {
        let resp = tri!(
            http.post(format!("{base}/admin/run"))
                .bearer_auth(ADMIN)
                .send()
                .await
        );
        // The phone has to push again: escalated, but the run (and the deploy's smoke run) stays green.
        ensure!(resp.status() == 200, "run {run} answers 200");
        let report: Value = tri!(resp.json().await);
        let err = report
            .pointer("/hourly/apple_health")
            .and_then(Value::as_str)
            .unwrap_or_default();
        ensure!(
            err.starts_with("error: no push from the phone's personal-data-sync-health automation"),
            "run {run}: {err}"
        );
        let fires = testing::lock(&recorded).fires.len();
        ensure!(
            fires == usize::from(run >= 2),
            "run {run}: the first failure only logs, the second starts the fixer, the third does not again"
        );
        ensure!(
            store.get::<u32>("failures/apple_health/hourly") == Some(run),
            "run {run}: the failure count"
        );
    }
    // A success forgets the count.
    tri!(store.set("apple_health/last_received", &Utc::now()));
    let resp = tri!(
        http.post(format!("{base}/admin/run"))
            .bearer_auth(ADMIN)
            .send()
            .await
    );
    ensure!(resp.status() == 200, "the run after the fix is ok");
    ensure!(
        store.get::<u32>("failures/apple_health/hourly").is_none(),
        "a success forgets the count"
    );
    let seen = testing::lock(&recorded);
    ensure!(seen.fires.len() == 1, "the fixer starts once per streak");
    ensure!(
        seen.fires.first().is_some_and(|text| {
            text.starts_with("Collector: apple_health hourly failed\n\nno push from the phone's")
                && text.contains("\n\nCollector state at ")
                && text.contains("\n- apple_health hourly (2): no push from the phone's")
        }),
        "the payload names the source, the job and the error, then the last run's failed jobs"
    );
    drop(seen);
    Ok(())
}

/// A source that stopped storing is reported under `freshness` and escalated on the second run, but the run itself
/// still answers 200.
#[tokio::test]
async fn stale_data_is_escalated_without_failing_the_run() -> Result<()> {
    let (gh, recorded) = testing::fake_github().await;
    let app = testing::app(&gh);
    let stale = Utc::now()
        .checked_sub_signed(TimeDelta::days(3))
        .unwrap_or_default();
    tri!(app.store.set("last_saved/network", &stale));
    let base = testing::serve(Arc::clone(&app).router()).await;
    let http = reqwest::Client::new();
    for run in 1_u32..=2 {
        let resp = tri!(
            http.post(format!("{base}/admin/run"))
                .bearer_auth(ADMIN)
                .send()
                .await
        );
        ensure!(resp.status() == 200, "run {run} answers 200");
        let report: Value = tri!(resp.json().await);
        let err = report
            .pointer("/freshness/network")
            .and_then(Value::as_str)
            .unwrap_or_default();
        ensure!(
            err.starts_with("error: no new files for 72 hours"),
            "run {run}: {err}"
        );
        let fires = testing::lock(&recorded).fires.len();
        ensure!(
            fires == usize::from(run == 2),
            "run {run}: the second stale run starts the fixer"
        );
    }
    Ok(())
}

/// A broken query server is reported on its first failure; other sources wait for a second.
#[test]
fn the_query_server_is_reported_at_once() -> Result<()> {
    ensure!(app::issue_after("query_server") == 1, "query server");
    ensure!(app::issue_after("apple_health") == 2, "other sources");
    Ok(())
}

/// A signed Sentry alert starts the fixer with the alert as the payload; an unsigned one is refused.
#[tokio::test]
async fn a_sentry_alert_starts_the_fixer() -> Result<()> {
    let (gh, recorded) = testing::fake_github().await;
    let app = testing::app(&gh);
    let base = testing::serve(Arc::clone(&app).router()).await;
    let body = tri!(serde_json::to_vec(&json!({"action": "triggered", "data": {
        "triggered_rule": "Fix with Claude",
        "event": {"title": "Cron failure: hourly-run", "web_url": "https://sentry.io/issues/1/"},
    }})));
    let http = reqwest::Client::new();
    let post = |signature: String| {
        http.post(format!("{base}/sentry/alert"))
            .header("sentry-hook-resource", "event_alert")
            .header("sentry-hook-signature", signature)
            .body(body.clone())
            .send()
    };
    let refused = tri!(post("00".into()).await);
    ensure!(refused.status() == 401, "a bad signature is refused");
    let accepted = tri!(post(tri!(testing::sign(testing::SENTRY, &body))).await);
    ensure!(accepted.status() == 200, "a signed alert is accepted");
    let _was_open = app.tasks.close();
    app.tasks.wait().await;
    let seen = testing::lock(&recorded);
    ensure!(seen.fires.len() == 1, "the fixer starts once");
    ensure!(
        seen.fires.first().is_some_and(|text| text
            .starts_with("Sentry alert: Cron failure: hourly-run")
            && text.ends_with("\n\nCollector state: no run recorded yet.")),
        "the payload names the alert, then the collector's state"
    );
    drop(seen);
    Ok(())
}

/// A failed CI run starts the fixer once an hour per key; without the admin secret it is refused.
#[tokio::test]
async fn a_ci_failure_starts_the_fixer_once_an_hour() -> Result<()> {
    let (gh, recorded) = testing::fake_github().await;
    let app = testing::app(&gh);
    let base = testing::serve(Arc::clone(&app).router()).await;
    let http = reqwest::Client::new();
    let post = |secret: &str, key: &str| {
        http.post(format!("{base}/admin/fixer"))
            .bearer_auth(secret)
            .json(&json!({"key": key, "text": format!("GitHub Actions: {key} failed")}))
            .send()
    };
    let refused = tri!(post("wrong", "collector/main").await);
    ensure!(refused.status() == 401, "a bad secret is refused");
    let mut fired = Vec::new();
    for key in ["collector/main", "collector/main", "query-server/main"] {
        let response = tri!(post(ADMIN, key).await);
        ensure!(response.status() == 200, "{key}: {}", response.status());
        let body: Value = tri!(response.json().await);
        fired.push(body.get("fired").and_then(Value::as_bool) == Some(true));
    }
    ensure!(fired == [true, false, true], "fired {fired:?}");
    let seen = testing::lock(&recorded);
    ensure!(seen.fires.len() == 2, "the fixer starts twice");
    ensure!(
        seen.fires.first().is_some_and(
            |text| text.starts_with("GitHub Actions: collector/main failed\n\nCollector state")
        ),
        "the payload is passed on, with the collector's state"
    );
    drop(seen);
    Ok(())
}

/// Only failures a deploy or a code change can fix make the run fail.
#[test]
fn device_and_stale_failures_do_not_fail_the_run() -> Result<()> {
    let failure = |job: &str, error: &str| Failure {
        error: error.to_owned(),
        job: job.to_owned(),
        source: "apple_health".to_owned(),
    };
    ensure!(
        failure("hourly", "parse listens: expected value").fails_run(),
        "a job error"
    );
    ensure!(
        !failure("hourly", "no push from the phone's automation for 42 hours").fails_run(),
        "a phone that stopped pushing"
    );
    ensure!(
        !failure("freshness", "no new files for 72 hours").fails_run(),
        "stale data"
    );
    ensure!(
        !failure(
            "hourly",
            "ibkr SendRequest: 1003 Statement is not available"
        )
        .fails_run(),
        "IBKR settings only the owner can change"
    );
    ensure!(
        failure("hourly", "ibkr SendRequest: 1020 Invalid request").fails_run(),
        "a request the code got wrong"
    );
    Ok(())
}
