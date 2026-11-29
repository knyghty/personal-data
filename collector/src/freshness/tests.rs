//! Tests for the freshness check.

use std::env::temp_dir;
use std::fs::remove_dir_all;
use std::process;

use anyhow::{Result, ensure};
use chrono::{TimeDelta, Utc};
use serde_json::Value;

use super::Freshness;
use crate::storage::File;
use crate::store::Store;
use crate::tri;

/// A file at `path` with no content.
fn file(path: &str) -> File {
    File {
        path: path.to_owned(),
        content: String::new(),
    }
}

/// An unknown source starts counting, a recent store is ok, an old one fails with its age, and storing again clears it.
#[test]
fn flags_sources_that_stopped_storing() -> Result<()> {
    let dir = temp_dir().join(format!("collector-freshness-{}", process::id()));
    let store = Store::from(dir.join("state.json"));
    let now = Utc::now();
    let first = Freshness(&store).check(now);
    ensure!(
        first.values().all(|result| result == "ok"),
        "nothing is stale before anything was recorded: {first:?}"
    );
    let later = now
        .checked_add_signed(TimeDelta::hours(5))
        .unwrap_or_default();
    Freshness(&store).record(
        &[
            file("raw/weather/open_meteo/2026/11/29/a.json"),
            file("raw/weather/open_meteo_daily/2026/11/29/b.json"),
        ],
        later,
    );
    let second = Freshness(&store).check(later);
    ensure!(
        second.get("weather").and_then(Value::as_str) == Some("ok"),
        "a source that just stored is fresh"
    );
    let network = second
        .get("network")
        .and_then(Value::as_str)
        .unwrap_or_default();
    ensure!(
        network.starts_with("error: no new files for 5 hours"),
        "an hourly push quiet for 5 hours is stale: {network}"
    );
    ensure!(
        second.get("withings").and_then(Value::as_str) == Some("ok"),
        "a daily source quiet for 5 hours is fine"
    );
    Freshness(&store).record(&[file("raw/network/push/2026/11/29/c.json")], later);
    ensure!(
        Freshness(&store)
            .check(later)
            .get("network")
            .and_then(Value::as_str)
            == Some("ok"),
        "storing again clears it"
    );
    tri!(remove_dir_all(dir));
    Ok(())
}

/// Paths outside `raw/` record nothing.
#[test]
fn ignores_other_paths() -> Result<()> {
    let dir = temp_dir().join(format!("collector-freshness-other-{}", process::id()));
    let store = Store::from(dir.join("state.json"));
    Freshness(&store).record(&[file("lab/network/x.json")], Utc::now());
    ensure!(
        store.get::<Value>("last_saved/network").is_none(),
        "a path outside raw/ is not a source"
    );
    Ok(())
}
