//! Tests for the `ListenBrainz` source against a fake API.

use core::mem;
use std::sync::{Mutex, MutexGuard, PoisonError};

use anyhow::ensure;
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse as _, Response};
use axum::routing::get;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};

use super::*;
use crate::testing;

/// The fake behind a lock.
type Fake = Arc<Mutex<Seen>>;

/// What the fake `ListenBrainz` serves and saw.
#[derive(Default)]
struct Seen {
    /// Authorization header of every request.
    auth: Vec<Option<String>>,
    /// Answer this many requests with a 200 that is not JSON, as a proxy page or a cut-off body would be.
    garbled: usize,
    /// Answer 429 once this many requests were served.
    limit_after: Option<usize>,
    /// Listen times, any order.
    listens: Vec<i64>,
    /// Most listens per page, below the API's own limit so tests page.
    page_size: usize,
    /// Every query received.
    queries: Vec<HashMap<String, String>>,
}

/// Listen times in every committed file, sorted.
fn committed(recorded: &testing::Shared) -> Result<Vec<i64>> {
    let seen = lock(recorded);
    let mut out = Vec::new();
    for blob in &seen.blobs {
        let envelope: Value = tri!(serde_json::from_str(blob));
        // Backfill pages are verbatim; lookback files are lists of new listens.
        let response = envelope.get("response").unwrap_or(&Value::Null);
        let items = response
            .as_array()
            .map_or_else(|| listens(response), Vec::as_slice);
        out.extend(items.iter().filter_map(listened_at));
    }
    drop(seen);
    out.sort_unstable();
    Ok(out)
}

/// Lock a fake, poisoned or not.
fn lock<Inner>(shared: &Mutex<Inner>) -> MutexGuard<'_, Inner> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A numeric query parameter, when present and well-formed.
fn param(query: &HashMap<String, String>, name: &str) -> Option<i64> {
    let Some(text) = query.get(name) else {
        return None;
    };
    text.parse().ok()
}

/// Take the queries the fake saw so far.
fn queries(fake: &Fake) -> Vec<HashMap<String, String>> {
    mem::take(&mut lock(fake).queries)
}

/// An app wired to a fake GitHub and a fake `ListenBrainz` holding `listens`, two per page.
async fn setup(history: Vec<i64>) -> (Arc<App>, testing::Shared, Fake) {
    let (github, recorded) = testing::fake_github().await;
    let fake: Fake = Arc::new(Mutex::new(Seen {
        listens: history,
        page_size: 2,
        ..Default::default()
    }));
    let api = async |State(shared): State<Fake>,
                     Path(user): Path<String>,
                     headers: HeaderMap,
                     Query(query): Query<HashMap<String, String>>|
           -> Response {
        assert_eq!(user, "alex");
        let mut seen = lock(&shared);
        seen.queries.push(query.clone());
        let auth = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        seen.auth.push(auth);
        if seen
            .limit_after
            .is_some_and(|limit| seen.queries.len() > limit)
        {
            return (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response();
        }
        if seen.garbled > 0 {
            seen.garbled = seen.garbled.saturating_sub(1);
            return (StatusCode::OK, "<html>try again</html>").into_response();
        }
        let max_ts = param(&query, "max_ts").unwrap_or(i64::MAX);
        let min_ts = param(&query, "min_ts").unwrap_or(i64::MIN);
        let count = usize::try_from(param(&query, "count").unwrap_or(25)).unwrap_or(25);
        let mut times: Vec<i64> = seen
            .listens
            .iter()
            .copied()
            .filter(|&time| time < max_ts && time > min_ts)
            .collect();
        times.sort_unstable_by(|left, right| right.cmp(left));
        times.truncate(count.min(seen.page_size));
        drop(seen);
        let list: Vec<Value> = times
            .iter()
            .map(|&time| {
                json!({
                    "inserted_at": time.saturating_add(5),
                    "listened_at": time,
                    "recording_msid": format!("msid-{time}"),
                    "track_metadata": {
                        "artist_name": "A", "track_name": "T", "release_name": "Al",
                        "additional_info": {"submission_client": "test"},
                    },
                    "user_name": "alex",
                })
            })
            .collect();
        Json(json!({"payload": {"count": list.len(), "listens": list, "user_id": "alex"}}))
            .into_response()
    };
    let router = Router::new()
        .route("/1/user/{user}/listens", get(api))
        .with_state(Arc::clone(&fake));
    let base = testing::serve(router).await;
    let app = testing::app_with(&github, |cfg| {
        cfg.listenbrainz_user = Some("alex".to_owned());
        cfg.listenbrainz_api_url = base;
    });
    (app, recorded, fake)
}

/// The first runs page back through the whole history, newest first, and resume where they stopped.
#[tokio::test]
async fn backfill_pages_back_and_resumes() -> Result<()> {
    // Old listens, before the lookback: 7 listens are 4 pages of 2, and a run makes 3 requests in tests.
    let start = Utc::now().timestamp().saturating_sub(100 * 24 * 3600);
    let all: Vec<i64> = (start..).step_by(300).take(7).collect();
    let (app, recorded, fake) = setup(all.clone()).await;
    tri!(ListenBrainz.hourly(&app).await);
    let first_run = queries(&fake);
    ensure!(first_run.len() == 3, "three requests");
    ensure!(
        first_run.iter().all(|query| !query.contains_key("min_ts")),
        "the backfill has no lower bound"
    );
    ensure!(
        first_run.get(1).and_then(|query| query.get("max_ts"))
            == all.get(5).map(ToString::to_string).as_ref(),
        "the second page ends at the first page's oldest"
    );
    ensure!(
        app.store.get::<i64>(LAST_KEY) == all.last().copied(),
        "last is the newest"
    );
    ensure!(
        app.store.get::<i64>(CURSOR_KEY) == all.get(1).copied(),
        "the cursor is the oldest stored"
    );
    ensure!(
        lock(&recorded).commit_messages == ["listenbrainz: hourly (3 files)"],
        "one commit"
    );

    // The second run reads the last listen and the empty page after it, then re-reads the lookback.
    tri!(ListenBrainz.hourly(&app).await);
    let second_run = queries(&fake);
    ensure!(
        second_run.len() == 3,
        "two backfill requests and one lookback"
    );
    ensure!(
        second_run
            .get(2)
            .is_some_and(|query| query.contains_key("min_ts")),
        "then the lookback"
    );
    ensure!(
        app.store.get::<i64>(CURSOR_KEY).is_none(),
        "the backfill is done"
    );
    ensure!(
        tri!(committed(&recorded)) == all,
        "every listen committed once"
    );
    Ok(())
}

/// Listens sent late with times inside the lookback are committed once; a run with nothing new commits nothing.
#[tokio::test]
async fn late_listens_within_the_lookback_are_committed_once() -> Result<()> {
    let now = Utc::now().timestamp();
    let recent = now.saturating_sub(600);
    let (app, recorded, fake) = setup(vec![recent]).await;
    tri!(ListenBrainz.hourly(&app).await);
    ensure!(lock(&recorded).trees.len() == 1, "the backfill commits");

    // Nothing new: the lookback page and the empty one after it, no commit.
    drop(queries(&fake));
    tri!(ListenBrainz.hourly(&app).await);
    let run = queries(&fake);
    ensure!(run.len() == 2, "two requests");
    ensure!(
        run.first().and_then(|query| param(query, "min_ts"))
            == Some(recent.saturating_sub(LOOKBACK_SECS)),
        "min_ts is the lookback before the newest"
    );
    ensure!(lock(&recorded).trees.len() == 1, "nothing new committed");

    // A batch arrives with older times, plus one newer listen.
    let late = [
        now.saturating_sub(3 * 24 * 3600),
        now.saturating_sub(7200),
        now.saturating_sub(60),
    ];
    lock(&fake).listens.extend(late);
    tri!(ListenBrainz.hourly(&app).await);
    ensure!(lock(&recorded).trees.len() == 2, "one more commit");
    let mut expected = vec![recent];
    expected.extend(late);
    expected.sort_unstable();
    ensure!(tri!(committed(&recorded)) == expected, "each listen once");
    ensure!(
        app.store.get::<i64>(LAST_KEY) == late.last().copied(),
        "last moved"
    );
    let blobs = lock(&recorded).blobs.clone();
    ensure!(
        blobs
            .last()
            .is_some_and(|blob| blob.contains(r#""listens":3"#)),
        "the request records the count"
    );

    tri!(ListenBrainz.hourly(&app).await);
    ensure!(lock(&recorded).trees.len() == 2, "nothing new again");
    Ok(())
}

/// A 429 ends the run after saving progress, without failing it.
#[tokio::test]
async fn rate_limit_stops_the_run_and_keeps_progress() -> Result<()> {
    let start = Utc::now().timestamp().saturating_sub(100 * 24 * 3600);
    let all: Vec<i64> = (start..).step_by(300).take(7).collect();
    let (app, recorded, fake) = setup(all.clone()).await;
    lock(&fake).limit_after = Some(1);
    tri!(ListenBrainz.hourly(&app).await);
    ensure!(
        lock(&recorded).commit_messages == ["listenbrainz: hourly (1 files)"],
        "the first page committed"
    );
    ensure!(
        app.store.get::<i64>(CURSOR_KEY) == all.get(5).copied(),
        "the cursor kept"
    );
    lock(&fake).limit_after = None;
    tri!(ListenBrainz.hourly(&app).await);
    tri!(ListenBrainz.hourly(&app).await);
    ensure!(tri!(committed(&recorded)) == all, "every listen committed");
    Ok(())
}

/// A success reply that is not JSON is retried, and fails the run only when it persists.
#[tokio::test]
async fn non_json_replies_are_retried() -> Result<()> {
    let listen = Utc::now().timestamp().saturating_sub(60);
    let (app, recorded, fake) = setup(vec![listen]).await;
    lock(&fake).garbled = 1;
    tri!(ListenBrainz.hourly(&app).await);
    ensure!(
        tri!(committed(&recorded)) == [listen],
        "the listen committed"
    );

    // The API's browser check answers about half of all requests, several in a row at times.
    let (streak, streak_recorded, streak_fake) = setup(vec![listen]).await;
    lock(&streak_fake).garbled = 4;
    tri!(ListenBrainz.hourly(&streak).await);
    ensure!(
        tri!(committed(&streak_recorded)) == [listen],
        "the listen committed after a streak of non-JSON replies"
    );

    let (broken, _broken_recorded, broken_fake) = setup(vec![listen]).await;
    lock(&broken_fake).garbled = usize::MAX;
    let Err(error) = ListenBrainz.hourly(&broken).await else {
        bail!("the run should fail");
    };
    ensure!(format!("{error:#}").contains("parse listens"), "{error:#}");
    Ok(())
}

/// The browser check answers every request on a connection it picked, so retries leave that connection.
#[tokio::test]
async fn browser_check_on_a_connection_is_left_behind() -> Result<()> {
    let listen = Utc::now().timestamp().saturating_sub(60);
    let (app, _recorded, _fake) = setup(vec![listen]).await;
    let check = testing::serve(Router::new().fallback(async || "<html>verifying</html>")).await;
    // In front of the fake: the first connection gets the check for as long as it lives, the rest pass through.
    let listener = tri!(TcpListener::bind("127.0.0.1:0").await);
    let addr = tri!(listener.local_addr());
    let strip = |url: &str| url.trim_start_matches("http://").to_owned();
    let (checked, upstream) = (strip(&check), strip(&app.cfg.listenbrainz_api_url));
    drop(tokio::spawn(async move {
        let mut first = true;
        while let Ok((mut client, _)) = listener.accept().await {
            let target = if mem::take(&mut first) {
                checked.clone()
            } else {
                upstream.clone()
            };
            drop(tokio::spawn(async move {
                if let Ok(mut server) = TcpStream::connect(target).await {
                    drop(copy_bidirectional(&mut client, &mut server).await);
                }
            }));
        }
    }));
    let (github, recorded) = testing::fake_github().await;
    let behind = testing::app_with(&github, |cfg| {
        cfg.listenbrainz_user = Some("alex".to_owned());
        cfg.listenbrainz_api_url = format!("http://{addr}");
    });
    tri!(ListenBrainz.hourly(&behind).await);
    ensure!(
        tri!(committed(&recorded)) == [listen],
        "the listen committed over a new connection"
    );
    Ok(())
}

/// Other errors fail the run.
#[tokio::test]
async fn client_errors_fail() -> Result<()> {
    let (github, _recorded) = testing::fake_github().await;
    let router = Router::new().route(
        "/1/user/{user}/listens",
        get(async || (StatusCode::NOT_FOUND, "no such user")),
    );
    let base = testing::serve(router).await;
    let app = testing::app_with(&github, |cfg| {
        cfg.listenbrainz_user = Some("alex".to_owned());
        cfg.listenbrainz_api_url = base;
    });
    let run = ListenBrainz.hourly(&app).await;
    let Err(error) = run else {
        bail!("the run should fail");
    };
    ensure!(format!("{error:#}").contains("listens 404"), "{error:#}");
    Ok(())
}

/// A token, when set, goes in the Authorization header and not in the stored request.
#[tokio::test]
async fn token_is_sent_as_a_header() -> Result<()> {
    let (app, recorded, fake) = setup(vec![Utc::now().timestamp().saturating_sub(60)]).await;
    let (github, with_token_recorded) = testing::fake_github().await;
    let with_token = testing::app_with(&github, |cfg| {
        cfg.listenbrainz_user = Some("alex".to_owned());
        cfg.listenbrainz_token = Some("lb-token".to_owned());
        cfg.listenbrainz_api_url
            .clone_from(&app.cfg.listenbrainz_api_url);
    });
    tri!(ListenBrainz.hourly(&with_token).await);
    ensure!(
        lock(&fake)
            .auth
            .iter()
            .all(|auth| auth.as_deref() == Some("Token lb-token")),
        "the token header"
    );
    ensure!(
        lock(&with_token_recorded)
            .blobs
            .iter()
            .all(|blob| !blob.contains("lb-token")),
        "the token stays out of the blobs"
    );
    ensure!(
        lock(&recorded).blobs.is_empty(),
        "the first app made no calls"
    );
    Ok(())
}

/// Without a user, the run does nothing.
#[tokio::test]
async fn unconfigured_is_skipped() -> Result<()> {
    let (github, recorded) = testing::fake_github().await;
    let app = testing::app(&github);
    tri!(ListenBrainz.hourly(&app).await);
    ensure!(lock(&recorded).trees.is_empty(), "nothing committed");
    Ok(())
}

/// A connection dropped before the reply is retried, not a failed run.
#[tokio::test]
async fn dropped_connections_are_retried() -> Result<()> {
    let listen = Utc::now().timestamp().saturating_sub(60);
    let (app, _recorded, _fake) = setup(vec![listen]).await;
    // In front of the fake: close the first connection unanswered, then pass the rest through.
    let listener = tri!(TcpListener::bind("127.0.0.1:0").await);
    let addr = tri!(listener.local_addr());
    let upstream = app
        .cfg
        .listenbrainz_api_url
        .trim_start_matches("http://")
        .to_owned();
    drop(tokio::spawn(async move {
        let mut first = true;
        while let Ok((mut client, _)) = listener.accept().await {
            if mem::take(&mut first) {
                drop(client);
                continue;
            }
            let target = upstream.clone();
            drop(tokio::spawn(async move {
                if let Ok(mut server) = TcpStream::connect(target).await {
                    drop(copy_bidirectional(&mut client, &mut server).await);
                }
            }));
        }
    }));
    let (github, flaky_recorded) = testing::fake_github().await;
    let flaky = testing::app_with(&github, |cfg| {
        cfg.listenbrainz_user = Some("alex".to_owned());
        cfg.listenbrainz_api_url = format!("http://{addr}");
    });
    tri!(ListenBrainz.hourly(&flaky).await);
    ensure!(
        tri!(committed(&flaky_recorded)) == [listen],
        "the listen committed"
    );
    Ok(())
}
