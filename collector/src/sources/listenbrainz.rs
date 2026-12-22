//! Pull the owner's `ListenBrainz` listens: a resumable backfill of the whole history, then every new listen hourly.

#[cfg(test)]
mod tests;

use alloc::sync::Arc;
use core::time::Duration;
use std::collections::HashMap;

use anyhow::{Context as _, Error, Result, bail};
use async_trait::async_trait;
use axum::Router;
use chrono::{DateTime, Utc};
use reqwest::StatusCode;
use reqwest::header::CONNECTION;
use serde_json::{Value, json};
use tokio::time::sleep;
use tracing::{info, warn};

use super::Source;
use super::luchtmeetnet::RateLimited;
use crate::app::App;
use crate::storage::{self, File};
use crate::tri;

/// Most listens per request the API allows.
const COUNT: i64 = 1000;
/// Upper bound of the next backfill page in Unix seconds, exclusive, present while the backfill is unfinished.
const CURSOR_KEY: &str = "listenbrainz/cursor";
/// Time of the newest stored listen, in Unix seconds.
const LAST_KEY: &str = "listenbrainz/last";
/// How far before the newest stored listen each hourly run looks for listens sent late, as scrobblers that send in
/// batches do with their original times.
const LOOKBACK_SECS: i64 = 14 * 24 * 3600;
/// Pause before each request, to stay well inside the rate limit.
const PACE_MS: u64 = if cfg!(test) { 0 } else { 250 };
/// Requests per hourly run, so a long history backfills over several runs.
const PAGES_PER_RUN: u64 = if cfg!(test) { 3 } else { 50 };
/// Extra attempts for 5xx replies, network errors and replies that are not JSON. The API's browser check answers about
/// half of all connections, and every request on such a connection, so the retries each open a new one.
const RETRIES: u64 = 8;
/// Pause before the first retry, doubled for the second.
const RETRY_PAUSE_MS: u64 = if cfg!(test) { 0 } else { 2000 };
/// Keys of the stored listens within the lookback, with their times.
const SEEN_KEY: &str = "listenbrainz/seen";
/// Directory name under `raw/`.
const SOURCE: &str = "listenbrainz";

/// The `ListenBrainz` API for the configured user.
struct Api<'app> {
    /// The app, for its HTTP client, configuration and store.
    app: &'app App,
    /// Optional user token, kept out of errors and stored requests.
    token: Option<String>,
    /// User whose listens to pull.
    user: String,
}

impl Api<'_> {
    /// One page of listens before `max_ts` (exclusive), newest first, after `min_ts` (exclusive) when given.
    /// Returns the body, its parsed reply and the request. Retries 5xx, network errors and success replies that are not
    /// JSON, and fails with `RateLimited` on a 429.
    async fn listens(&self, max_ts: i64, min_ts: Option<i64>) -> Result<(String, Value, Value)> {
        let mut params = vec![("count", COUNT.to_string()), ("max_ts", max_ts.to_string())];
        if let Some(min) = min_ts {
            params.push(("min_ts", min.to_string()));
        }
        let url = format!(
            "{}/1/user/{}/listens",
            self.app.cfg.listenbrainz_api_url, self.user
        );
        let request =
            json!({"url": url, "params": params.iter().cloned().collect::<HashMap<_, _>>()});
        let mut attempt = 0_u64;
        loop {
            sleep(Duration::from_millis(PACE_MS)).await;
            let mut builder = self.app.http.get(&url).query(&params);
            if let Some(token) = self.token.as_ref() {
                builder = builder.header("Authorization", format!("Token {token}"));
            }
            if attempt > 0 {
                // Off the pooled connection, which would get the same answer again.
                builder = builder.header(CONNECTION, "close");
            }
            let message = match builder.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    match resp.text().await {
                        Ok(text) if status.is_success() => {
                            match serde_json::from_str::<Value>(&text) {
                                Ok(reply) => return Ok((text, reply, request)),
                                Err(error) => {
                                    let snippet: String = text.chars().take(100).collect();
                                    format!("parse listens: {error}: {snippet}")
                                }
                            }
                        }
                        Ok(text) => {
                            let snippet: String = text.chars().take(300).collect();
                            let message = format!("listens {status}: {snippet}");
                            if status == StatusCode::TOO_MANY_REQUESTS {
                                return Err(Error::msg(RateLimited(message)));
                            }
                            if !status.is_server_error() {
                                bail!(message);
                            }
                            message
                        }
                        Err(error) => format!("listens: {error:#}"),
                    }
                }
                Err(error) => format!("listens: {error:#}"),
            };
            if attempt == RETRIES {
                bail!(message);
            }
            attempt = attempt.saturating_add(1);
            warn!("listenbrainz: {message}, retrying");
            sleep(Duration::from_millis(
                RETRY_PAUSE_MS.saturating_mul(attempt),
            ))
            .await;
        }
    }
}

/// The `ListenBrainz` source.
pub(super) struct ListenBrainz;

#[async_trait]
impl Source for ListenBrainz {
    async fn daily(&self, _app: &App) -> Result<()> {
        Ok(())
    }

    /// Continue the backfill while one is open, then re-read the lookback for new listens.
    async fn hourly(&self, app: &App) -> Result<()> {
        let Some(user) = app.cfg.listenbrainz_user.clone() else {
            info!("listenbrainz: not configured, skipping");
            return Ok(());
        };
        let api = Api {
            app,
            token: app.cfg.listenbrainz_token.clone(),
            user,
        };
        let now = Utc::now().timestamp();
        let mut pull = Pull {
            cursor: app.store.get(CURSOR_KEY),
            files: Vec::new(),
            last: app.store.get(LAST_KEY),
            pages: 0,
            seen: app.store.get(SEEN_KEY).unwrap_or_default(),
        };
        // Nothing stored yet: backfill everything up to now.
        if pull.last.is_none() && pull.cursor.is_none() {
            pull.cursor = Some(now.saturating_add(1));
        }
        let mut result = pull.backfill(&api).await;
        if result.is_ok() {
            result = pull.recheck(&api, now).await;
        }
        let message = format!("listenbrainz: hourly ({} files)", pull.files.len());
        drop(tri!(app.save(&pull.files, &message).await));
        if let Some(last) = pull.last {
            pull.seen
                .retain(|_, time| *time >= last.saturating_sub(LOOKBACK_SECS));
            tri!(app.store.set(LAST_KEY, &last));
        }
        tri!(app.store.set(SEEN_KEY, &pull.seen));
        match pull.cursor {
            Some(cursor) => tri!(app.store.set(CURSOR_KEY, &cursor)),
            None => tri!(app.store.remove(CURSOR_KEY)),
        }
        match result {
            Err(error) if error.is::<RateLimited>() => {
                info!("listenbrainz: rate limited, resuming next run: {error}");
                Ok(())
            }
            other => other,
        }
    }

    fn name(&self) -> &'static str {
        SOURCE
    }

    fn router(&self) -> Router<Arc<App>> {
        Router::new()
    }
}

/// The state of one hourly pull.
struct Pull {
    /// Upper bound of the next backfill page, while the backfill is unfinished.
    cursor: Option<i64>,
    /// Files to commit.
    files: Vec<File>,
    /// Time of the newest stored listen.
    last: Option<i64>,
    /// Requests made this run.
    pages: u64,
    /// Keys of the stored listens within the lookback, with their times.
    seen: HashMap<String, i64>,
}

impl Pull {
    /// Page back from the cursor, newest first, storing each page verbatim, until the oldest listen or the page limit.
    async fn backfill(&mut self, api: &Api<'_>) -> Result<()> {
        while let Some(cursor) = self.cursor {
            if self.pages >= PAGES_PER_RUN {
                return Ok(());
            }
            self.pages = self.pages.saturating_add(1);
            let (text, reply, request) = tri!(api.listens(cursor, None).await);
            let page = listens(&reply);
            let times: Vec<i64> = page.iter().filter_map(listened_at).collect();
            let (Some(&oldest), Some(&newest)) = (times.iter().min(), times.iter().max()) else {
                self.cursor = None;
                return Ok(());
            };
            for listen in page {
                if let Some(time) = listened_at(listen) {
                    let _: Option<i64> = self.seen.insert(key(listen, time), time);
                }
            }
            self.files
                .push(tri!(file("listens", tri!(at(oldest)), request, &text)));
            self.last = Some(self.last.map_or(newest, |last| last.max(newest)));
            self.cursor = Some(oldest);
        }
        Ok(())
    }

    /// Re-read from `LOOKBACK_SECS` before the newest stored listen to now and queue the listens not seen before.
    async fn recheck(&mut self, api: &Api<'_>, now: i64) -> Result<()> {
        let Some(last) = self.last else {
            return Ok(());
        };
        let min_ts = last.saturating_sub(LOOKBACK_SECS);
        let mut max_ts = now.saturating_add(1);
        let mut fresh: Vec<Value> = Vec::new();
        let mut request = Value::Null;
        while self.pages < PAGES_PER_RUN {
            self.pages = self.pages.saturating_add(1);
            let (_text, reply, asked) = tri!(api.listens(max_ts, Some(min_ts)).await);
            if request.is_null() {
                request = asked;
            }
            let page = listens(&reply);
            let Some(oldest) = page.iter().filter_map(listened_at).min() else {
                break;
            };
            for listen in page {
                if let Some(time) = listened_at(listen)
                    && self.seen.insert(key(listen, time), time).is_none()
                {
                    fresh.push(listen.clone());
                }
            }
            max_ts = oldest;
        }
        let times: Vec<i64> = fresh.iter().filter_map(listened_at).collect();
        if let (Some(&oldest), Some(&newest)) = (times.iter().min(), times.iter().max()) {
            if let Some(object) = request.as_object_mut() {
                drop(object.insert("listens".to_owned(), json!(fresh.len())));
            }
            let body = tri!(serde_json::to_string(&fresh));
            self.files
                .push(tri!(file("listen", tri!(at(oldest)), request, &body)));
            self.last = Some(last.max(newest));
        }
        Ok(())
    }
}

/// A time in Unix seconds, as a date.
fn at(seconds: i64) -> Result<DateTime<Utc>> {
    DateTime::from_timestamp(seconds, 0).context("listen time out of range")
}

/// A raw file of `kind` named by `at`, with the request in its envelope.
fn file(kind: &str, at: DateTime<Utc>, request: Value, body: &str) -> Result<File> {
    Ok(File {
        path: storage::path(SOURCE, kind, at, None, "json"),
        content: tri!(storage::envelope(Utc::now(), request, body)),
    })
}

/// The key a listen is deduplicated on: its time and `ListenBrainz`'s id for the submitted recording, or the artist and
/// track when it has none.
fn key(listen: &Value, time: i64) -> String {
    if let Some(msid) = listen.get("recording_msid").and_then(Value::as_str) {
        return format!("{time} {msid}");
    }
    let field = |name: &str| {
        listen
            .pointer(&format!("/track_metadata/{name}"))
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    format!("{time} {} {}", field("artist_name"), field("track_name"))
}

/// The time of a listen in Unix seconds.
fn listened_at(listen: &Value) -> Option<i64> {
    listen.get("listened_at").and_then(Value::as_i64)
}

/// The listens of a reply.
fn listens(reply: &Value) -> &[Value] {
    reply
        .pointer("/payload/listens")
        .and_then(Value::as_array)
        .map_or(&[], Vec::as_slice)
}
