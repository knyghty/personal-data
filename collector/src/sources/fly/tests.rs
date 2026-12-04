//! Tests for the Fly usage source.

use alloc::sync::Arc;
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use anyhow::{Context as _, Result, ensure};
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{Value, json};

use super::Fly;
use crate::sources::Source as _;
use crate::testing;
use crate::tri;

/// The `Authorization` header and query of every request the fake Fly API received.
type Asked = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;

/// Record a request.
fn record(asked: &Asked, headers: &HeaderMap, query: HashMap<String, String>) {
    let auth = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned();
    asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push((auth, query));
}

/// Without a token nothing is asked or stored; with one, a run stores the uptime and each app's trimmed machines and
/// volumes in one file.
#[tokio::test]
async fn stores_uptime_machines_and_volumes() -> Result<()> {
    let (github, recorded) = testing::fake_github().await;
    let asked: Asked = Arc::default();
    let router = Router::new()
        .route(
            "/api/v1/query_range",
            get(
                async |State(seen): State<Asked>,
                       headers: HeaderMap,
                       Query(query): Query<HashMap<String, String>>| {
                    record(&seen, &headers, query);
                    Json(json!({"status": "success", "data": {"resultType": "matrix", "result": [
                        {"metric": {"app": "query-app", "instance": "m1"}, "values": [[1_764_806_460_i64, "1"]]}
                    ]}}))
                },
            ),
        )
        .route(
            "/v1/apps/{name}/machines",
            get(
                async |State(seen): State<Asked>, headers: HeaderMap, Path(name): Path<String>| {
                    record(&seen, &headers, HashMap::new());
                    Json(json!([{
                        "id": format!("{name}-m1"), "state": "stopped", "image_ref": {"tag": "x"},
                        "config": {"guest": {"cpu_kind": "shared", "cpus": 1_i64, "memory_mb": 512_i64},
                                   "env": {"SECRETISH": "no"}, "mounts": [{"volume": "vol_1"}]}
                    }]))
                },
            ),
        )
        .route(
            "/v1/apps/{name}/volumes",
            get(async |Path(name): Path<String>| {
                Json(json!([{"id": format!("{name}-vol"), "size_gb": 20_i64, "encrypted": true}]))
            }),
        )
        .with_state(Arc::clone(&asked));
    let base = testing::serve(router).await;
    let off = testing::app_with(&github, |cfg| {
        cfg.fly.machines_url.clone_from(&base);
        cfg.fly.prometheus_url.clone_from(&base);
    });
    tri!(Fly.hourly(&off).await);
    ensure!(
        asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .is_empty(),
        "no requests without a token"
    );
    let app = testing::app_with(&github, |cfg| {
        cfg.fly.machines_url.clone_from(&base);
        cfg.fly.prometheus_url.clone_from(&base);
        cfg.fly.token = Some("FlyV1 fm2_abc".into());
    });
    tri!(Fly.hourly(&app).await);
    let requests = asked.lock().unwrap_or_else(PoisonError::into_inner).clone();
    ensure!(
        requests.iter().all(|request| request.0 == "FlyV1 fm2_abc"),
        "token sent as is: {requests:?}"
    );
    let query = &tri!(requests.first().context("prometheus request")).1;
    ensure!(
        query.get("query").map(String::as_str)
            == Some("max_over_time(fly_instance_up{app=~\"collector-app|query-app\"}[1m])"),
        "{query:?}"
    );
    let start: i64 = tri!(tri!(query.get("start").context("start")).parse());
    let end: i64 = tri!(tri!(query.get("end").context("end")).parse());
    ensure!(
        end.rem_euclid(3600) == 0 && end - start == 6 * 3600 - 60,
        "six whole hours"
    );
    let record = testing::lock(&recorded);
    ensure!(record.commit_messages == ["fly: usage"], "one save");
    let blob: Value = tri!(serde_json::from_str(tri!(
        record.blobs.first().context("stored file")
    )));
    drop(record);
    ensure!(
        blob.pointer("/up/data/result/0/metric/instance") == Some(&json!("m1")),
        "uptime stored"
    );
    let machine = tri!(blob.pointer("/apps/1/machines/0").context("machine"));
    ensure!(
        machine.get("id") == Some(&json!("query-app-m1"))
            && machine.pointer("/config/guest/memory_mb") == Some(&json!(512_i64))
            && machine.get("image_ref").is_none()
            && machine.pointer("/config/env").is_none(),
        "machine trimmed: {machine}"
    );
    ensure!(
        blob.pointer("/apps/1/volumes/0/size_gb") == Some(&json!(20_i64))
            && blob.pointer("/apps/1/volumes/0/encrypted").is_none(),
        "volume trimmed"
    );
    Ok(())
}
