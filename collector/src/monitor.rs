//! Report errors and the hourly run to Sentry, and start the fixer routine, for a failed job or a Sentry alert. Each
//! part is a no-op when its secret is unset.

#[cfg(test)]
mod tests;

use core::str::{FromStr, from_utf8};

use anyhow::{Context as _, Error, Result, bail};
use hmac::{Hmac, KeyInit as _, Mac as _};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::Sha256;
use tracing::{info, warn};
use url::Url;
use uuid::Uuid;

use crate::tri;

/// Slug of the one cron monitor on the free plan.
const MONITOR: &str = "hourly-run";

/// Characters of an alert's message passed to the routine; the rest is on the Sentry issue.
const MESSAGE_CHARS: usize = 4000;

/// Cron check-ins for the hourly run, parsed from the Sentry DSN. Sentry opens an issue when a check-in is missed, late
/// or failed. The default sends nothing.
#[derive(Default)]
pub(crate) struct Cron {
    /// The check-in URL, or `None` without a DSN.
    url: Option<String>,
}

/// A Claude routine with an API trigger. `fire` starts one cloud session with `text` as its payload.
pub(crate) struct Routine {
    /// Shared HTTP client.
    pub http: Client,
    /// Bearer token of the trigger.
    pub token: Option<String>,
    /// The trigger URL.
    pub url: Option<String>,
}

impl Cron {
    /// Report the end of a run.
    pub(crate) async fn finish(&self, http: &Client, id: &str, ok: bool) {
        let status = if ok { "ok" } else { "error" };
        self.send(http, json!({"check_in_id": id, "status": status}))
            .await;
    }

    /// Post one check-in, logging instead of failing.
    async fn send(&self, http: &Client, body: Value) {
        let Some(url) = self.url.as_deref() else {
            return;
        };
        match http.post(url).json(&body).send().await {
            Ok(response) if response.status().is_success() => {}
            Ok(response) => warn!("sentry: check-in returned {}", response.status()),
            Err(error) => warn!("sentry: check-in failed: {error:#}"),
        }
    }

    /// Report the start of a run. Also creates or updates the monitor itself.
    pub(crate) async fn start(&self, http: &Client) -> String {
        let id = Uuid::new_v4().to_string();
        self.send(
            http,
            json!({
                "check_in_id": id,
                "status": "in_progress",
                "monitor_config": {
                    "schedule": {"type": "interval", "value": 1_u32, "unit": "hour"},
                    "checkin_margin": 30_u32,
                    "max_runtime": 55_u32,
                    "failure_issue_threshold": 1_u32,
                    "recovery_threshold": 1_u32,
                    "timezone": "UTC",
                },
            }),
        )
        .await;
        id
    }
}

impl FromStr for Cron {
    type Err = Error;

    /// Derive the check-in URL from the DSN `https://<key>@<host>/<project>`.
    fn from_str(dsn: &str) -> Result<Self> {
        let parsed = tri!(Url::parse(dsn).context("parse SENTRY_DSN"));
        let host = tri!(parsed.host_str().context("SENTRY_DSN has no host"));
        let project = parsed.path().trim_matches('/');
        Ok(Self {
            url: Some(format!(
                "{}://{host}/api/{project}/cron/{MONITOR}/{}/",
                parsed.scheme(),
                parsed.username()
            )),
        })
    }
}

impl Routine {
    /// Whether both the trigger URL and its token are set.
    pub(crate) const fn configured(&self) -> bool {
        self.url.is_some() && self.token.is_some()
    }

    /// Start a run. Returns the session URL.
    ///
    /// # Errors
    /// The routine is not configured or the trigger request fails.
    pub(crate) async fn fire(&self, text: &str) -> Result<String> {
        let (Some(url), Some(token)) = (self.url.as_deref(), self.token.as_deref()) else {
            bail!("routine not configured");
        };
        let response = tri!(
            self.http
                .post(url)
                .bearer_auth(token)
                .header("anthropic-beta", "experimental-cc-routine-2026-04-01")
                .header("anthropic-version", "2023-06-01")
                .json(&json!({"text": text}))
                .send()
                .await
                .context("fire routine")
        );
        let status = response.status();
        let body: Value = response.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            bail!("fire routine: {status} {body}");
        }
        let session = body
            .get("claude_code_session_url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        info!(session, "routine fired");
        Ok(session)
    }
}

/// The routine payload for a Sentry webhook of type `resource`, or `None` when it needs no fixer: not an alert, or a
/// collector job failure, which `App::escalate` already handed to the routine.
#[cfg_attr(
    not(test),
    expect(clippy::single_call_fn, reason = "tested on its own")
)]
pub(crate) fn alert_text(resource: &str, body: &Value) -> Option<String> {
    let Some(data) = body.get("data") else {
        return None;
    };
    let field = |value: &Value, pointer: &str| {
        value
            .pointer(pointer)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let (title, message, link) = match resource {
        "event_alert" => {
            let Some(event) = data.get("event") else {
                return None;
            };
            let mut message = field(event, "/metadata/value");
            if message.is_empty() {
                message = field(event, "/message");
            }
            let culprit = field(event, "/culprit");
            if !culprit.is_empty() {
                message = format!("{message}\n\nCulprit: {culprit}");
            }
            (field(event, "/title"), message, field(event, "/web_url"))
        }
        "metric_alert" => (
            field(data, "/description_title"),
            field(data, "/description_text"),
            field(data, "/web_url"),
        ),
        _ => return None,
    };
    if title.is_empty() || title.starts_with("Collector: ") {
        return None;
    }
    let short: String = message.trim().chars().take(MESSAGE_CHARS).collect();
    let rule = field(data, "/triggered_rule");
    Some(format!(
        "Sentry alert: {title}\n\n{short}\n\nRule: {rule}\nIssue: {link}"
    ))
}

/// Whether `signature`, from the `Sentry-Hook-Signature` header, is the hex HMAC-SHA256 of `body` keyed with the
/// integration's client secret.
#[cfg_attr(
    not(test),
    expect(clippy::single_call_fn, reason = "tested on its own")
)]
pub(crate) fn signed(secret: &str, body: &[u8], signature: &str) -> bool {
    let Some(expected) = signature
        .as_bytes()
        .chunks(2)
        .map(|pair| from_utf8(pair).map_or(None, |digits| u8::from_str_radix(digits, 16).ok()))
        .collect::<Option<Vec<u8>>>()
    else {
        return false;
    };
    let Ok(mut mac) = Hmac::<Sha256>::new_from_slice(secret.as_bytes()) else {
        return false;
    };
    mac.update(body);
    mac.verify_slice(&expected).is_ok()
}
