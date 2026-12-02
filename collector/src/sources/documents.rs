//! Receive documents dropped in the Mac's inbox folder (tax returns, mortgage statements, contracts) and store each
//! file as received under `raw/documents/file/`, named by the time of receipt and the original file name.
//!
//! The Mac helper uploads with the screen time secret, which it already holds. The query server extracts the text
//! of each PDF.
//!
//! `MacroFactor` exports (`MacroFactor-<time>.csv` or `.xlsx`, as the app names them) go to `raw/macrofactor/`
//! instead, where the query server builds its tables from them: a CSV whose header names foods to `food-log`, one
//! that names exercises to `workout-log`, and a workbook to `workbook`.

use alloc::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse as _, Json, Response};
use axum::routing::put;
use chrono::Utc;
use serde_json::json;
use tracing::warn;

use super::Source;
use crate::app::App;
use crate::storage;

#[cfg(test)]
mod tests;

/// File types accepted, lower case.
const EXTENSIONS: [&str; 9] = [
    "csv", "jpeg", "jpg", "json", "pdf", "png", "txt", "xlsx", "xml",
];
/// Directory under `raw/`.
const SOURCE: &str = "documents";

/// Documents added by hand through the Mac's inbox folder.
pub(super) struct Documents;

#[async_trait]
impl Source for Documents {
    async fn daily(&self, _app: &App) -> Result<()> {
        Ok(())
    }

    async fn hourly(&self, _app: &App) -> Result<()> {
        Ok(())
    }

    fn name(&self) -> &'static str {
        SOURCE
    }

    fn router(&self) -> Router<Arc<App>> {
        let upload = async |State(app): State<Arc<App>>,
                            headers: HeaderMap,
                            Path(name): Path<String>,
                            body: Bytes|
               -> Response {
            let Some(secret) = app.cfg.screen_time_secret.as_deref() else {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    "SCREEN_TIME_SECRET is not set",
                )
                    .into_response();
            };
            if App::bearer(&headers) != Some(secret) {
                warn!("documents: rejected upload, wrong or missing bearer token");
                return StatusCode::UNAUTHORIZED.into_response();
            }
            // `raw/documents/file/<date>/<time>-<slug of the name>.<extension in lower case>`.
            // A `MacroFactor` export goes to `raw/macrofactor/<kind>/<date>/<time>.<extension>`, as stored by hand
            // before: a CSV whose header names foods is a food log, one naming exercises a workout log.
            let header = body.split(|byte| *byte == b'\n').next().unwrap_or_default();
            let names = |field: &str| {
                header
                    .windows(field.len())
                    .any(|window| window == field.as_bytes())
            };
            let accepted = name.rsplit_once('.').and_then(|(stem, extension)| {
                let lower = extension.to_ascii_lowercase();
                let slug = storage::slug(stem);
                let macrofactor = match lower.as_str() {
                    _ if !slug.starts_with("macrofactor") => None,
                    "xlsx" => Some("workbook"),
                    "csv" if names("Food Name") => Some("food-log"),
                    "csv" if names("Exercise") => Some("workout-log"),
                    _ => None,
                };
                (!slug.is_empty() && EXTENSIONS.contains(&lower.as_str())).then(|| {
                    macrofactor.map_or_else(
                        || storage::path(SOURCE, "file", Utc::now(), Some(&slug), &lower),
                        |kind| storage::path("macrofactor", kind, Utc::now(), None, &lower),
                    )
                })
            });
            let Some(path) = accepted else {
                return (
                    StatusCode::BAD_REQUEST,
                    format!("not a supported file name: {name}"),
                )
                    .into_response();
            };
            if body.is_empty() {
                return (StatusCode::BAD_REQUEST, "empty file").into_response();
            }
            match app.raw.upload(&path, &body).await {
                Ok(_) => Json(json!({"path": path})).into_response(),
                Err(error) => {
                    warn!("documents: upload failed: {error:#}");
                    (StatusCode::BAD_GATEWAY, format!("upload failed: {error:#}")).into_response()
                }
            }
        };
        Router::new().route(
            "/documents/{name}",
            put(upload).layer(DefaultBodyLimit::max(64 << 20)),
        )
    }
}
