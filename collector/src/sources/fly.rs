//! What the pipeline's own Fly.io machines and volumes cost: each hourly run stores, per minute of the last hours,
//! which machines were up (Fly's managed Prometheus, `fly_instance_up`), with every app's machine sizes and volumes
//! from the Machines API. The query server turns that into uptime and an estimated cost per machine and day.
//!
//! Needs `FLY_METRICS_TOKEN`, a read-only token for the organization (`fly tokens create readonly`).

#[cfg(test)]
mod tests;

use alloc::sync::Arc;
use core::slice;

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use axum::Router;
use chrono::{DateTime, DurationRound as _, TimeDelta, Utc};
use serde_json::{Map, Value, json};
use tracing::info;

use super::Source;
use crate::app::App;
use crate::storage::{self, File};
use crate::tri;

/// Hours before the current one that each run covers again, so runs that were missed are filled in.
const HOURS: i64 = 6;
/// Machine fields kept: sizes, schedule and mounts. The rest (image, environment) says nothing about cost.
const MACHINE_KEYS: [&str; 6] = ["id", "name", "state", "region", "created_at", "updated_at"];
/// Machine config fields kept.
const CONFIG_KEYS: [&str; 4] = ["guest", "schedule", "metadata", "mounts"];
/// Directory under `raw/`.
const SOURCE: &str = "fly";
/// Volume fields kept.
const VOLUME_KEYS: [&str; 7] = [
    "id",
    "name",
    "state",
    "region",
    "size_gb",
    "attached_machine_id",
    "created_at",
];

/// Fly.io usage of the pipeline's own apps.
pub(super) struct Fly;

/// The Fly API with the read-only token.
struct Api<'app> {
    /// The app, for its HTTP client and configuration.
    app: &'app App,
    /// The `Authorization` header value.
    auth: String,
}

impl Api<'_> {
    /// The app's machines and volumes, with only the fields in `MACHINE_KEYS`, `CONFIG_KEYS` and `VOLUME_KEYS`.
    async fn app_usage(&self, name: &str) -> Result<Value> {
        let base = format!("{}/v1/apps/{name}", self.app.cfg.fly.machines_url);
        let machine_list = tri!(self.get(&format!("{base}/machines"), &[]).await);
        let volume_list = tri!(self.get(&format!("{base}/volumes"), &[]).await);
        let machines: Vec<Value> = tri!(machine_list.as_array().context("machines: not a list"))
            .iter()
            .map(|machine| {
                let mut kept = pick(machine, &MACHINE_KEYS);
                if let Some(config) = machine.get("config") {
                    drop(kept.insert("config".into(), Value::Object(pick(config, &CONFIG_KEYS))));
                }
                Value::Object(kept)
            })
            .collect();
        let volumes: Vec<Value> = tri!(volume_list.as_array().context("volumes: not a list"))
            .iter()
            .map(|volume| Value::Object(pick(volume, &VOLUME_KEYS)))
            .collect();
        Ok(json!({"app": name, "machines": machines, "volumes": volumes}))
    }

    /// GET `url` with `query` and parse the JSON reply.
    async fn get(&self, url: &str, query: &[(&str, String)]) -> Result<Value> {
        let response = tri!(
            self.app
                .http
                .get(url)
                .header("Authorization", &self.auth)
                .query(query)
                .send()
                .await
        );
        let status = response.status();
        let text = tri!(response.text().await);
        if !status.is_success() {
            bail!(
                "fly {url} {status}: {}",
                text.chars().take(300).collect::<String>()
            );
        }
        Ok(tri!(
            serde_json::from_str(&text).with_context(|| format!("fly {url}: not JSON"))
        ))
    }

    /// Per minute from `start` (exclusive) to `end`, which instances of the apps were up: a Prometheus range query
    /// whose point at `t` covers the minute before `t`.
    async fn up(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> Result<(String, Value)> {
        let apps = self.app.cfg.fly.apps.join("|");
        let query = format!("max_over_time(fly_instance_up{{app=~\"{apps}\"}}[1m])");
        let first = tri!(
            start
                .checked_add_signed(TimeDelta::minutes(1))
                .context("first minute")
        );
        let reply = tri!(
            self.get(
                &format!("{}/api/v1/query_range", self.app.cfg.fly.prometheus_url),
                &[
                    ("query", query.clone()),
                    ("start", first.timestamp().to_string()),
                    ("end", end.timestamp().to_string()),
                    ("step", "60".into()),
                ],
            )
            .await
        );
        if reply.get("status").and_then(Value::as_str) != Some("success") {
            bail!(
                "fly prometheus: {}",
                reply.to_string().chars().take(300).collect::<String>()
            );
        }
        Ok((query, reply))
    }
}

#[async_trait]
impl Source for Fly {
    async fn daily(&self, _app: &App) -> Result<()> {
        Ok(())
    }

    /// Store the last `HOURS` whole hours of machine uptime and the apps' machines and volumes now.
    async fn hourly(&self, app: &App) -> Result<()> {
        let Some(secret) = app.cfg.fly.token.as_deref() else {
            info!("fly: no FLY_METRICS_TOKEN, skipping");
            return Ok(());
        };
        let token = secret.trim();
        // `fly tokens create` prints the header value, `FlyV1 fm2_...`.
        let auth = if token.starts_with("FlyV1 ") {
            token.to_owned()
        } else {
            format!("FlyV1 {token}")
        };
        let api = Api { app, auth };
        let now = Utc::now();
        let end = tri!(now.duration_trunc(TimeDelta::hours(1)));
        let start = tri!(
            end.checked_sub_signed(TimeDelta::hours(HOURS))
                .context("start of the window")
        );
        let (query, up) = tri!(api.up(start, end).await);
        let mut apps = Vec::new();
        for name in &app.cfg.fly.apps {
            apps.push(tri!(api.app_usage(name).await));
        }
        let body = json!({
            "fetched_at": now.to_rfc3339(),
            "start": start.to_rfc3339(),
            "end": end.to_rfc3339(),
            "query": query,
            "up": up,
            "apps": apps,
        });
        let file = File {
            path: storage::path(SOURCE, "usage", now, None, "json"),
            content: tri!(serde_json::to_string(&body)),
        };
        drop(tri!(app.save(slice::from_ref(&file), "fly: usage").await));
        Ok(())
    }

    fn name(&self) -> &'static str {
        SOURCE
    }

    fn router(&self) -> Router<Arc<App>> {
        Router::new()
    }
}

/// The fields of `value` named in `keys` that it has.
fn pick(value: &Value, keys: &[&str]) -> Map<String, Value> {
    keys.iter()
        .filter_map(|&key| value.get(key).map(|field| (key.to_owned(), field.clone())))
        .collect()
}
