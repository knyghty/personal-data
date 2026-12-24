//! Check how a notification is turned into a time window, and the callbacks against a fake API.

use alloc::sync::Arc;
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard, PoisonError};

use anyhow::{Context as _, Result, ensure};
use axum::extract::{Form, State};
use axum::routing::post;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde_json::{Value, json};

use super::{APPLIS, Client, Notification, Tokens};
use crate::testing;
use crate::tri;

/// The callbacks the fake Withings holds, as category and URL.
type Fake = Arc<Mutex<Vec<(String, String)>>>;

/// Lock a test mutex, ignoring poisoning.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A notification with the given form fields.
fn notification(pairs: &[(&str, &str)]) -> Notification {
    let fields: HashMap<String, String> = pairs
        .iter()
        .map(|&(name, value)| (name.to_owned(), value.to_owned()))
        .collect();
    Notification(fields)
}

/// A `date` gives the day before to the day after it.
#[test]
fn notification_window_covers_the_day_around_date() -> Result<()> {
    let received = tri!(received());
    let midnight = 1_791_849_600_i64;
    let window = notification(&[("date", "2026-10-13")]).window(received);
    ensure!(
        window == (midnight - 86_400, midnight + 2 * 86_400),
        "unexpected window"
    );
    Ok(())
}

/// Without a range or a date the window is the 24 h before the notification arrived.
#[test]
fn notification_window_falls_back_to_last_day() -> Result<()> {
    let received = tri!(received());
    let window = notification(&[("appli", "1")]).window(received);
    ensure!(
        window == (1_800_000_000 - 86_400, 1_800_000_000),
        "unexpected window"
    );
    Ok(())
}

/// An explicit `startdate`/`enddate` wins over a `date`.
#[test]
fn notification_window_prefers_explicit_range() -> Result<()> {
    let received = tri!(received());
    let window = notification(&[
        ("startdate", "100"),
        ("enddate", "200"),
        ("date", "2026-10-13"),
    ])
    .window(received);
    ensure!(window == (100, 200), "unexpected window");
    Ok(())
}

/// The time the notifications in these tests arrived.
fn received() -> Result<DateTime<Utc>> {
    let at = tri!(DateTime::from_timestamp(1_800_000_000, 0).context("timestamp out of range"));
    Ok(at)
}

/// Callbacks at a previous host go, even where the new one is refused; one that is not the collector's stays.
#[tokio::test]
async fn subscribing_revokes_the_callbacks_of_a_previous_host() -> Result<()> {
    let other = ("1".to_owned(), "https://other.example/hook".to_owned());
    let mut held: Vec<(String, String)> = APPLIS
        .iter()
        .map(|appli| {
            (
                appli.to_string(),
                "https://old.example/withings/notify".to_owned(),
            )
        })
        .collect();
    held.push(other.clone());
    let fake: Fake = Arc::new(Mutex::new(held));
    // Answer as Withings does. Category 50 refuses new subscriptions.
    let notify = async |State(callbacks): State<Fake>,
                        Form(form): Form<HashMap<String, String>>| {
        let field = |name: &str| form.get(name).cloned().unwrap_or_default();
        let entry = (field("appli"), field("callbackurl"));
        let mut current = lock(&callbacks);
        match field("action").as_str() {
            "list" => {
                let profiles: Vec<Value> = current
                .iter()
                .filter(|callback| callback.0 == entry.0)
                .map(|callback| json!({"appli": callback.0.parse::<u32>().ok(), "callbackurl": callback.1}))
                .collect();
                return Json(json!({"status": 0_i32, "body": {"profiles": profiles}}));
            }
            "revoke" => current.retain(|callback| *callback != entry),
            _ if entry.0 == "50" => return Json(json!({"status": 293_i32, "error": "refused"})),
            _ => {
                if !current.contains(&entry) {
                    current.push(entry);
                }
            }
        }
        drop(current);
        Json(json!({"status": 0_i32, "body": {}}))
    };
    let router = Router::new()
        .route("/notify", post(notify))
        .with_state(Arc::clone(&fake));
    let base = testing::serve(router).await;
    let (github, recorded) = testing::fake_github().await;
    let app = testing::app_with(&github, |cfg| {
        cfg.withings_api_url = base;
        cfg.withings_client_id = Some("id".into());
        cfg.withings_client_secret = Some("secret".into());
    });
    tri!(app.store.set(
        "withings/tokens",
        &Tokens {
            access_token: "access".into(),
            expires_at: i64::MAX,
            refresh_token: "refresh".into(),
            userid: json!(1_i32),
        },
    ));
    let client = tri!(Client::new(&app).context("client"));
    tri!(client.subscribe_all().await);
    let mut expected = vec![other];
    expected.extend(APPLIS.iter().filter(|appli| **appli != 50).map(|appli| {
        (
            appli.to_string(),
            "http://localhost/withings/notify".to_owned(),
        )
    }));
    ensure!(*lock(&fake) == expected, "only this host's callbacks");
    ensure!(
        app.store.get::<String>("withings/callback").as_deref()
            == Some("http://localhost/withings/notify"),
        "callback remembered"
    );
    let stored = lock(&recorded).blobs.concat();
    ensure!(stored.contains("refused"), "refusal stored");
    Ok(())
}
