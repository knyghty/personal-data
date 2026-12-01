//! Tests for the Enable Banking source.

use alloc::sync::Arc;
use std::collections::HashMap;
use std::sync::{Mutex, PoisonError};

use anyhow::{Context as _, Result, ensure};
use axum::Router;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::Json;
use axum::routing::get;
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use chrono::{TimeDelta, Utc};
use rsa::pkcs1v15::{Signature, VerifyingKey};
use rsa::pkcs8::{EncodePrivateKey as _, LineEnding};
use rsa::signature::Verifier as _;
use rsa::{RsaPrivateKey, RsaPublicKey};
use serde_json::{Value, json};
use sha2::Sha256;

use super::{ING, Session};
use crate::sources::Source as _;
use crate::testing;
use crate::tri;

/// The path and query of every request the fake API received.
type Asked = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;

/// A fresh RSA key and its PKCS#8 PEM.
fn key() -> Result<(RsaPrivateKey, String)> {
    let private = tri!(RsaPrivateKey::new(&mut rand_core::OsRng, 2048));
    let pem = tri!(private.to_pkcs8_pem(LineEnding::LF)).to_string();
    Ok((private, pem))
}

/// `token` carries the application id as `kid`, Enable Banking's claims and a valid RS256 signature by `private`.
#[expect(
    clippy::single_call_fn,
    reason = "split out of the pull test, which is over `too_many_lines` otherwise"
)]
fn verify(token: &str, private: &RsaPrivateKey) -> Result<()> {
    let mut parts = token.split('.');
    let (Some(head), Some(body), Some(signature)) = (parts.next(), parts.next(), parts.next())
    else {
        anyhow::bail!("three parts");
    };
    let header: Value = tri!(serde_json::from_slice(&tri!(
        BASE64_URL_SAFE_NO_PAD.decode(head)
    )));
    let claims: Value = tri!(serde_json::from_slice(&tri!(
        BASE64_URL_SAFE_NO_PAD.decode(body)
    )));
    ensure!(
        header == json!({"typ": "JWT", "alg": "RS256", "kid": "app-1"}),
        "{header}"
    );
    ensure!(
        claims.get("aud") == Some(&json!("api.enablebanking.com"))
            && claims.get("iss") == Some(&json!("enablebanking.com")),
        "{claims}"
    );
    let bytes = tri!(BASE64_URL_SAFE_NO_PAD.decode(signature));
    let parsed = tri!(Signature::try_from(bytes.as_slice()));
    let signed = format!("{head}.{body}");
    tri!(
        VerifyingKey::<Sha256>::new(RsaPublicKey::from(private)).verify(signed.as_bytes(), &parsed)
    );
    Ok(())
}

/// A session reply lists accounts as objects with a uid, or as bare ids.
#[test]
fn reads_the_session() -> Result<()> {
    let reply = json!({
        "session_id": "s1",
        "accounts": [{"uid": "a1", "account_id": {"iban": "NL00INGB0000000001"}}, "a2"],
        "access": {"valid_until": "2027-05-30T10:00:00+00:00"},
    });
    let session = tri!(Session::try_from(&reply));
    ensure!(session.id == "s1", "id");
    ensure!(session.accounts == ["a1", "a2"], "{:?}", session.accounts);
    ensure!(
        session
            .valid_until
            .to_rfc3339()
            .starts_with("2027-05-30T10:00:00"),
        "until"
    );
    ensure!(Session::try_from(&json!({})).is_err(), "no session id");
    Ok(())
}

/// A pull stores balances and every transaction page, follows the continuation key, sends the JWT, and waits six
/// hours before the next pull.
#[tokio::test]
async fn pulls_pages_and_waits_between_pulls() -> Result<()> {
    let (github, recorded) = testing::fake_github().await;
    let (private, pem) = tri!(key());
    let asked: Asked = Arc::default();
    let balances = async |State(seen): State<Asked>,
                          headers: HeaderMap,
                          Path(account): Path<String>|
           -> Json<Value> {
        let bearer = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        seen.lock().unwrap_or_else(PoisonError::into_inner).push((
            format!("balances/{account}"),
            HashMap::from([("authorization".to_owned(), bearer)]),
        ));
        Json(json!({"balances": [{"balance_amount": {"amount": "12.34", "currency": "EUR"}}]}))
    };
    let transactions = async |State(seen): State<Asked>,
                              Path(account): Path<String>,
                              Query(query): Query<HashMap<String, String>>|
           -> Json<Value> {
        let next = if query.contains_key("continuation_key") {
            Value::Null
        } else {
            json!("k2")
        };
        seen.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((format!("transactions/{account}"), query));
        Json(json!({"transactions": [{"entry_reference": "e1"}], "continuation_key": next}))
    };
    let api = testing::serve(
        Router::new()
            .route("/accounts/{account}/balances", get(balances))
            .route("/accounts/{account}/transactions", get(transactions))
            .with_state(Arc::clone(&asked)),
    )
    .await;
    let app = testing::app_with(&github, |cfg| {
        cfg.enable_banking_app = Some("app-1".into());
        cfg.enable_banking_key = Some(pem);
        cfg.enable_banking_url = api;
    });
    let until = tri!(
        Utc::now()
            .checked_add_signed(TimeDelta::days(60))
            .context("until")
    );
    tri!(app.store.set(
        "ing/session",
        &Session {
            accounts: vec!["a1".into()],
            id: "s1".into(),
            valid_until: until,
        }
    ));
    tri!(ING.hourly(&app).await);
    tri!(ING.hourly(&app).await);
    let seen = asked.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let paths: Vec<&str> = seen.iter().map(|pair| pair.0.as_str()).collect();
    ensure!(
        paths == ["balances/a1", "transactions/a1", "transactions/a1"],
        "{paths:?}"
    );
    let first = tri!(seen.first().context("balances request"));
    let token = tri!(
        first
            .1
            .get("authorization")
            .and_then(|value| value.strip_prefix("Bearer "))
            .context("bearer token")
    );
    tri!(verify(token, &private));
    let second = tri!(seen.get(2).context("second page"));
    ensure!(
        second
            .1
            .get("continuation_key")
            .is_some_and(|next| next == "k2"),
        "continuation sent"
    );
    let keys = recorded
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .keys
        .clone();
    ensure!(keys.len() == 3, "{keys:?}");
    ensure!(
        keys.iter()
            .filter(|key| key.starts_with("raw/ing/transactions/"))
            .count()
            == 2,
        "{keys:?}"
    );
    Ok(())
}

/// An ended consent fails the job with the link to renew it; one ending within a week fails after pulling.
#[tokio::test]
async fn fails_when_consent_ends() -> Result<()> {
    let (github, _) = testing::fake_github().await;
    let (_, pem) = tri!(key());
    let app = testing::app_with(&github, |cfg| {
        cfg.enable_banking_app = Some("app-1".into());
        cfg.enable_banking_key = Some(pem);
    });
    tri!(ING.hourly(&app).await);
    let ended = tri!(
        Utc::now()
            .checked_sub_signed(TimeDelta::days(1))
            .context("ended")
    );
    tri!(app.store.set(
        "ing/session",
        &Session {
            accounts: vec![],
            id: "s1".into(),
            valid_until: ended,
        }
    ));
    let error = tri!(
        ING.hourly(&app)
            .await
            .err()
            .context("an ended consent fails")
    );
    ensure!(format!("{error}").contains("/ing/auth"), "{error}");
    let soon = tri!(
        Utc::now()
            .checked_add_signed(TimeDelta::days(3))
            .context("soon")
    );
    tri!(app.store.set(
        "ing/session",
        &Session {
            accounts: vec![],
            id: "s1".into(),
            valid_until: soon,
        }
    ));
    ensure!(ING.hourly(&app).await.is_err(), "ending soon fails");
    ensure!(
        app.store
            .get::<chrono::DateTime<Utc>>("ing/last_pull")
            .is_some(),
        "still pulled"
    );
    Ok(())
}
