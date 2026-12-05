//! Notice sources that stop storing data without failing: a phone, Mac or Pi that stops pushing, or a pull that
//! succeeds but stores nothing.
//!
//! Every stored batch records when its source last stored a file. Each run then compares that with how long the
//! source may normally stay quiet. A source past its limit fails its `freshness` job, which is reported like any
//! other job: a Sentry issue per source after `ISSUE_AFTER` runs in a row. Sources that store only on change (Steam,
//! calendars, Kindle and the like) can be quiet for weeks and are not checked; Apple Health checks its own pushes.

#[cfg(test)]
mod tests;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Map, Value};
use tracing::error;

use crate::storage::File;
use crate::store::Store;

/// The job name in run reports and Sentry issue titles.
pub(crate) const JOB: &str = "freshness";

/// Each checked source with the longest quiet spell that is still normal, in hours. Hourly sources get a few runs of
/// slack; daily ones two days, since the daily job runs about every 24 hours.
const LIMITS: [(&str, i64); 14] = [
    ("withings", 36),
    ("screen_time", 24),
    ("network", 3),
    ("home_assistant", 3),
    ("weather", 3),
    ("luchtmeetnet", 12),
    ("bunq", 48),
    ("water", 12),
    ("knmi", 48),
    ("knmi_edr", 48),
    ("knmi_radar", 3),
    ("earthquakes", 48),
    ("offers", 48),
    ("ibkr", 48),
];

/// Store key prefix of each source's last stored file time.
const PREFIX: &str = "last_saved/";

/// The freshness check over the state store.
pub(crate) struct Freshness<'store>(pub &'store Store);

impl Freshness<'_> {
    /// Check each source in `LIMITS` against its last stored file. A source with no record yet, as after the first
    /// deploy, starts counting from `now`. Returns `ok` or `error: <why>` per source, as the run report holds job
    /// results.
    pub(crate) fn check(&self, now: DateTime<Utc>) -> Map<String, Value> {
        LIMITS
            .iter()
            .map(|&(source, hours)| {
                let key = format!("{PREFIX}{source}");
                let result = self.0.get::<DateTime<Utc>>(&key).map_or_else(
                    || {
                        if let Err(err) = self.0.set(&key, &now) {
                            error!("freshness: start counting {source}: {err:#}");
                        }
                        "ok".to_owned()
                    },
                    |last| {
                        let age = now.signed_duration_since(last);
                        if age > TimeDelta::hours(hours) {
                            format!(
                                "error: no new files for {} hours, last at {last}; normally at least every {hours} \
                                 hours",
                                age.num_hours()
                            )
                        } else {
                            "ok".to_owned()
                        }
                    },
                );
                (source.to_owned(), Value::String(result))
            })
            .collect()
    }

    /// Remember `now` as the last stored file time of each source among `files`, named by their `raw/<source>/`
    /// paths.
    pub(crate) fn record(&self, files: &[File], now: DateTime<Utc>) {
        let mut sources: Vec<&str> = files
            .iter()
            .filter_map(|file| file.path.strip_prefix("raw/"))
            .filter_map(|rest| rest.split('/').next())
            .filter(|source| !source.is_empty())
            .collect();
        sources.sort_unstable();
        sources.dedup();
        for source in sources {
            if let Err(err) = self.0.set(&format!("{PREFIX}{source}"), &now) {
                error!("freshness: record {source}: {err:#}");
            }
        }
    }
}
