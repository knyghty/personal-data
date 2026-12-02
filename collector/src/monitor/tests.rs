//! Tests for the Sentry cron monitor.

use anyhow::{Result, ensure};
use serde_json::json;

use super::{Cron, alert_text, signed};
use crate::testing::sign;
use crate::tri;

/// The check-in URL comes from the DSN's host, project and key.
#[test]
fn derives_crons_url() -> Result<()> {
    let cron: Cron = tri!("https://abc123@o42.ingest.de.sentry.io/99".parse());
    ensure!(
        cron.url.as_deref()
            == Some("https://o42.ingest.de.sentry.io/api/99/cron/hourly-run/abc123/"),
        "check-in URL"
    );
    Ok(())
}

/// Only the body signed with the client secret passes.
#[test]
fn checks_the_signature() -> Result<()> {
    let body = br#"{"action":"triggered"}"#;
    let good = tri!(sign("secret", body));
    ensure!(signed("secret", body, &good), "the right signature");
    ensure!(!signed("other", body, &good), "another secret");
    ensure!(!signed("secret", b"{}", &good), "another body");
    ensure!(!signed("secret", body, ""), "no signature");
    ensure!(!signed("secret", body, "zz"), "not hex");
    Ok(())
}

/// An issue alert becomes a payload with the title, the message and the link; collector job failures and other
/// webhooks are left out.
#[test]
fn turns_alerts_into_payloads() {
    let alert = |title: &str| {
        json!({"action": "triggered", "data": {
            "triggered_rule": "Fix with Claude",
            "event": {
                "title": title,
                "culprit": "collector::app",
                "metadata": {"value": "query server status: 502"},
                "web_url": "https://sentry.io/issues/1/events/2/",
            },
        }})
    };
    let text = alert_text("event_alert", &alert("Smoke: query failed")).unwrap_or_default();
    assert!(
        text.starts_with("Sentry alert: Smoke: query failed\n\nquery server status: 502\n\nCulprit: collector::app"),
        "{text}"
    );
    assert!(
        text.ends_with("Rule: Fix with Claude\nIssue: https://sentry.io/issues/1/events/2/"),
        "{text}"
    );
    assert!(
        alert_text("event_alert", &alert("Collector: withings hourly failed")).is_none(),
        "the collector already fired the routine"
    );
    assert!(
        alert_text("installation", &alert("Smoke: query failed")).is_none(),
        "not an alert"
    );
    let metric = json!({"action": "critical", "data": {
        "description_title": "Critical: errors",
        "description_text": "100 errors in 1 hour",
        "web_url": "https://sentry.io/alerts/rules/details/3/",
    }});
    let metric_text = alert_text("metric_alert", &metric).unwrap_or_default();
    assert!(
        metric_text.starts_with("Sentry alert: Critical: errors\n\n100 errors in 1 hour"),
        "{metric_text}"
    );
}
