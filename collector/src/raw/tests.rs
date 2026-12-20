//! Tests against the fake bucket and ingest route.

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::env::temp_dir;
use std::fs::{read, read_dir, remove_dir_all};

use anyhow::{Result, ensure};
use tokio::sync::{Mutex, Semaphore};
use uuid::Uuid;
use zstd::bulk::decompress;

use super::Raw;

use crate::storage::File;
use crate::testing;
use crate::tri;

/// A file to store.
fn file(path: &str, content: &str) -> File {
    File {
        content: content.into(),
        path: path.into(),
    }
}

/// Every file goes up gzipped under its path plus `.gz`, then one ingest call names them all.
#[tokio::test]
async fn uploads_files_and_tells_the_query_server() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    let app = testing::app(&api);
    let files = [file("raw/a/1.json", "{\"a\":1}"), file("raw/b/2.txt", "x")];
    let key = tri!(app.save(&files, "test: two files").await);
    ensure!(
        key.as_deref() == Some("raw/a/1.json.gz"),
        "the first file's key"
    );
    let seen = testing::lock(&recorded);
    ensure!(
        seen.keys == vec!["raw/a/1.json.gz", "raw/b/2.txt.gz"],
        "one key per file"
    );
    ensure!(
        seen.blobs == vec!["{\"a\":1}", "x"],
        "the contents, gunzipped"
    );
    ensure!(
        seen.trees == vec![vec!["raw/a/1.json", "raw/b/2.txt"]],
        "one ingest call with both paths"
    );
    ensure!(
        seen.commit_messages == vec!["test: two files"],
        "the ingest call carries the message"
    );
    drop(seen);
    Ok(())
}

/// An empty file list makes no requests and returns `None`.
#[tokio::test]
async fn nothing_to_store_is_none() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    let app = testing::app(&api);
    ensure!(
        tri!(app.save(&[], "empty").await).is_none(),
        "no key without files"
    );
    let seen = testing::lock(&recorded);
    ensure!(
        seen.keys.is_empty() && seen.commit_messages.is_empty(),
        "no upload and no ingest call"
    );
    drop(seen);
    Ok(())
}

/// A 5xx from the bucket is retried, and the file lands once.
#[tokio::test]
async fn retries_a_failed_upload() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    testing::lock(&recorded).fail_blobs = 2;
    let app = testing::app(&api);
    drop(tri!(app.save(&[file("raw/a.json", "a")], "m").await));
    ensure!(
        testing::lock(&recorded).keys == vec!["raw/a.json.gz"],
        "stored once after two failures"
    );
    Ok(())
}

/// Three 5xx answers in a row fail the save, and no ingest call goes out.
#[tokio::test]
async fn gives_up_after_three_failures() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    testing::lock(&recorded).fail_blobs = 3;
    let app = testing::app(&api);
    ensure!(
        app.save(&[file("raw/a.json", "a")], "m").await.is_err(),
        "the save fails"
    );
    ensure!(
        testing::lock(&recorded).commit_messages.is_empty(),
        "no ingest call for a failed upload"
    );
    Ok(())
}

/// A file added by hand goes up under its path and is named in an ingest call; paths outside raw/ are refused.
#[tokio::test]
async fn uploads_a_file_added_by_hand() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    let app = testing::app(&api);
    let key = tri!(app.raw.upload("raw/blood_test/report.json", b"{}").await);
    ensure!(key == "raw/blood_test/report.json.gz", "the key");
    for bad in ["raw/../state.json", "duckdb/tables.sql", "raw//a.json"] {
        ensure!(app.raw.upload(bad, b"x").await.is_err(), "{bad} is refused");
    }
    let seen = testing::lock(&recorded);
    ensure!(
        seen.keys == vec!["raw/blood_test/report.json.gz"],
        "one upload"
    );
    ensure!(
        seen.trees == vec![vec!["raw/blood_test/report.json"]],
        "one ingest call"
    );
    drop(seen);
    Ok(())
}

/// With `defer_ingest`, a file stored outside a run is only queued; the next run's call names it.
#[tokio::test]
async fn defers_ingest_outside_a_run() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    let app = testing::app(&api);
    app.raw.defer_ingest.store(true, Ordering::SeqCst);
    let _queued = tri!(app.save(&[file("raw/push/1.json", "{}")], "push").await);
    ensure!(
        testing::lock(&recorded).trees.is_empty(),
        "no ingest call outside a run"
    );
    {
        let _running = app.raw.start_run();
        let _sent = tri!(app.save(&[file("raw/poll/2.json", "{}")], "poll").await);
    };
    ensure!(
        testing::lock(&recorded).trees == vec![vec!["raw/push/1.json", "raw/poll/2.json"]],
        "the run's call names the queued file too"
    );
    let _flushed = tri!(app.save(&[file("raw/push/3.json", "{}")], "push").await);
    app.raw.flush().await;
    ensure!(
        testing::lock(&recorded).trees.last() == Some(&vec!["raw/push/3.json".to_owned()]),
        "flush names what is queued"
    );
    Ok(())
}

/// With a local root, JSON lands zstd-compressed under its path plus `.zst` and anything else as it is, nothing is
/// left in `incoming/`, and one ingest call names both paths.
#[tokio::test]
async fn writes_to_a_local_directory() -> Result<()> {
    let (api, recorded) = testing::fake_github().await;
    let root = temp_dir().join(format!("raw-{}", Uuid::new_v4()));
    let raw = Raw {
        bucket: None,
        compressing: Semaphore::new(2),
        defer_ingest: AtomicBool::new(false),
        http: reqwest::Client::new(),
        ingest_url: Some(format!("{api}/ingest")),
        pending: Mutex::default(),
        root: Some(root.clone()),
        runs: AtomicUsize::new(0),
    };
    let files = [
        file("raw/a/1.json", "{\"a\":1}"),
        file("raw/b/2.csv", "x,y"),
    ];
    let key = tri!(raw.save(&files, "local").await);
    ensure!(key.as_deref() == Some("raw/a/1.json.zst"), "the first key");
    let packed = tri!(read(root.join("raw/a/1.json.zst")));
    ensure!(
        tri!(decompress(&packed, 1 << 20)) == b"{\"a\":1}",
        "the JSON, compressed"
    );
    ensure!(
        tri!(read(root.join("raw/b/2.csv"))) == b"x,y",
        "the CSV, as it is"
    );
    ensure!(
        tri!(read_dir(root.join("incoming"))).next().is_none(),
        "no file left half way"
    );
    ensure!(
        testing::lock(&recorded).trees == vec![vec!["raw/a/1.json", "raw/b/2.csv"]],
        "one ingest call with both paths"
    );
    tri!(remove_dir_all(&root));
    Ok(())
}
