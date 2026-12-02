//! Tests for the document upload endpoint.

use std::sync::PoisonError;

use anyhow::{Context as _, Result, ensure};
use serde_json::Value;

use super::Documents;
use crate::sources::Source as _;
use crate::testing::{self, SCREEN};
use crate::tri;

/// PUT `body` as `name`, with `token` as bearer when given.
async fn upload(
    base: &str,
    name: &str,
    token: Option<&str>,
    body: &str,
) -> Result<reqwest::Response> {
    let mut request = reqwest::Client::new()
        .put(format!("{base}/documents/{name}"))
        .body(body.to_owned());
    if let Some(bearer) = token {
        request = request.bearer_auth(bearer);
    }
    let response = tri!(request.send().await);
    Ok(response)
}

/// The screen time secret and a supported name are required; the file is stored as received under a slug of its
/// name.
#[tokio::test]
async fn stores_an_upload_with_the_secret() -> Result<()> {
    let (github, recorded) = testing::fake_github().await;
    let app = testing::app(&github);
    let base = testing::serve(Documents.router().with_state(app)).await;
    ensure!(
        tri!(upload(&base, "a.pdf", None, "%PDF").await).status() == 401,
        "no token"
    );
    ensure!(
        tri!(upload(&base, "a.exe", Some(SCREEN), "MZ").await).status() == 400,
        "unsupported type"
    );
    for refused in ["noextension", "...pdf"] {
        ensure!(
            tri!(upload(&base, refused, Some(SCREEN), "x").await).status() == 400,
            "{refused} refused"
        );
    }
    let response = tri!(upload(&base, "Aanslag%20IB%202024.PDF", Some(SCREEN), "%PDF-1.7").await);
    ensure!(response.status() == 200, "accepted");
    let reply: Value = tri!(response.json().await);
    let path = tri!(reply.get("path").and_then(Value::as_str).context("path"));
    ensure!(
        path.starts_with("raw/documents/file/") && path.ends_with("-aanslag-ib-2024.pdf"),
        "{path}"
    );
    ensure!(
        recorded
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .blobs
            == ["%PDF-1.7"],
        "stored verbatim"
    );
    Ok(())
}

/// `MacroFactor` exports go to `raw/macrofactor/`, sorted by their content; other CSVs stay documents.
#[tokio::test]
async fn routes_macrofactor_exports() -> Result<()> {
    let (github, _recorded) = testing::fake_github().await;
    let app = testing::app(&github);
    let base = testing::serve(Documents.router().with_state(app)).await;
    let cases = [
        (
            "MacroFactor-20261202194907.csv",
            "\u{feff}\"Date\",\"Time\",\"Food Name\"\n1",
            "raw/macrofactor/food-log/",
        ),
        (
            "MacroFactor-20261202194910.csv",
            "\"Date\",\"Workout\",\"Exercise\"\n1",
            "raw/macrofactor/workout-log/",
        ),
        (
            "MacroFactor-20261202194940.xlsx",
            "PK",
            "raw/macrofactor/workbook/",
        ),
        ("MacroFactor-notes.csv", "a,b\n1,2", "raw/documents/file/"),
        ("budget.csv", "Food Name\n1", "raw/documents/file/"),
    ];
    for (name, body, prefix) in cases {
        let response = tri!(upload(&base, name, Some(SCREEN), body).await);
        ensure!(response.status() == 200, "{name} accepted");
        let reply: Value = tri!(response.json().await);
        let path = tri!(reply.get("path").and_then(Value::as_str).context("path"));
        ensure!(path.starts_with(prefix), "{name}: {path}");
    }
    Ok(())
}
