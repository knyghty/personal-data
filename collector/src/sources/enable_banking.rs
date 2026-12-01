//! Bank accounts that bunq does not hold, read through Enable Banking's PSD2 account information API: today the ING
//! current account the mortgage is paid from. Mortgages themselves are not payment accounts, so PSD2 does not
//! cover them; the query server computes the mortgage from its terms and checks it against these payments.
//!
//! Linking happens by hand: `GET /ing/auth?key=ADMIN_SECRET` sends the browser to ING to approve access, and ING
//! returns to `/ing/callback`, which opens the session and pulls up to two years of history at once, while the
//! approval is fresh. After that every run pulls balances and the transactions of the last week, at most every six
//! hours: PSD2 allows four unattended reads a day. Consent lasts as long as the bank allows (180 days at most); from
//! a week before it ends the hourly job fails, which raises an alert, until it is linked again.
//!
//! Every reply is stored verbatim in the usual envelope: `session`, and per account `balances` and `transactions`
//! (one file per page).

#[cfg(test)]
mod tests;

use alloc::sync::Arc;
use std::collections::HashMap;

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use axum::Router;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse as _, Redirect, Response};
use axum::routing::get;
use base64::prelude::{BASE64_URL_SAFE_NO_PAD, Engine as _};
use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use reqwest::Method;
use rsa::RsaPrivateKey;
use rsa::pkcs1::DecodeRsaPrivateKey as _;
use rsa::pkcs1v15::SigningKey;
use rsa::pkcs8::DecodePrivateKey as _;
use rsa::signature::{SignatureEncoding as _, Signer as _};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use tracing::{info, warn};
use uuid::Uuid;

use super::Source;
use crate::app::App;
use crate::storage::{self, File};
use crate::tri;

/// Consent asked for when the bank does not say its maximum.
const DEFAULT_CONSENT_DAYS: i64 = 90;
/// Days of history asked for right after linking.
const HISTORY_DAYS: i64 = 730;
/// Days of history asked for when the bank refuses `HISTORY_DAYS`.
const HISTORY_FALLBACK_DAYS: i64 = 89;
/// Hours between unattended pulls.
const PULL_HOURS: i64 = 6;
/// Days each unattended pull reaches back, for bookings the bank adds late.
const OVERLAP_DAYS: i64 = 7;
/// Pages read per account and pull, a guard against a continuation key that never ends.
const MAX_PAGES: usize = 200;
/// Days before the consent ends that the hourly job starts failing.
const WARN_DAYS: i64 = 7;

/// ING Netherlands.
pub(super) const ING: EnableBanking = EnableBanking {
    aspsp: "ING",
    country: "NL",
    name: "ing",
};

/// One bank read through Enable Banking.
#[derive(Clone, Copy, Debug)]
pub(super) struct EnableBanking {
    /// The bank's name in Enable Banking's list.
    aspsp: &'static str,
    /// The bank's country code.
    country: &'static str,
    /// Directory under `raw/`, route prefix and store key prefix.
    name: &'static str,
}

/// An open session, as kept in the store.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub(super) struct Session {
    /// The accounts' ids.
    pub accounts: Vec<String>,
    /// The session id.
    pub id: String,
    /// When the consent ends.
    pub valid_until: DateTime<Utc>,
}

impl TryFrom<&Value> for Session {
    type Error = anyhow::Error;

    /// The session from a `POST /sessions` reply.
    fn try_from(reply: &Value) -> Result<Self> {
        let id = tri!(
            reply
                .get("session_id")
                .and_then(Value::as_str)
                .context("no session_id in the reply")
        );
        let until = tri!(
            reply
                .pointer("/access/valid_until")
                .and_then(Value::as_str)
                .context("no access.valid_until in the reply")
        );
        let valid_until = tri!(DateTime::parse_from_rfc3339(until).context("access.valid_until"));
        // Accounts are objects with a uid; older replies listed the bare ids.
        let accounts = reply
            .get("accounts")
            .and_then(Value::as_array)
            .map_or_default(|list| {
                list.iter()
                    .filter_map(|account| {
                        account
                            .as_str()
                            .or_else(|| account.get("uid").and_then(Value::as_str))
                            .map(String::from)
                    })
                    .collect()
            });
        Ok(Self {
            accounts,
            id: id.to_owned(),
            valid_until: valid_until.to_utc(),
        })
    }
}

impl EnableBanking {
    /// Open the session for the code the bank returned, store it and pull the history.
    async fn finish(self, app: &App, code: &str, state: &str) -> Result<usize> {
        let expected = app.store.get::<String>(&self.key("auth_state"));
        if expected.as_deref() != Some(state) {
            bail!("unknown state: start again at /{}/auth", self.name);
        }
        let api = tri!(Api::new(app));
        let now = Utc::now();
        let body = json!({"code": code});
        let reply = tri!(api.call(Method::POST, "/sessions", &[], Some(&body)).await);
        let parsed: Value = tri!(serde_json::from_str(&reply));
        let session = tri!(Session::try_from(&parsed));
        let file = File {
            path: storage::path(self.name, "session", now, None, "json"),
            content: tri!(storage::envelope(now, json!({"path": "/sessions"}), &reply)),
        };
        drop(tri!(
            app.save(&[file], &format!("{}: session", self.name)).await
        ));
        tri!(app.store.set(&self.key("session"), &session));
        tri!(app.store.remove(&self.key("auth_state")));
        info!(
            accounts = session.accounts.len(),
            until = %session.valid_until,
            "{}: linked",
            self.name
        );
        let today = now.date_naive();
        for account in &session.accounts {
            let from = tri!(
                today
                    .checked_sub_signed(TimeDelta::days(HISTORY_DAYS))
                    .context("history start")
            );
            if let Err(error) = self.pull_account(app, &api, account, from).await {
                warn!(
                    "{}: full history refused, reading {HISTORY_FALLBACK_DAYS} days: {error:#}",
                    self.name
                );
                let recent = tri!(
                    today
                        .checked_sub_signed(TimeDelta::days(HISTORY_FALLBACK_DAYS))
                        .context("history start")
                );
                tri!(self.pull_account(app, &api, account, recent).await);
            }
        }
        tri!(app.store.set(&self.key("last_pull"), &now));
        Ok(session.accounts.len())
    }

    /// Store key of `what` for this bank.
    fn key(self, what: &str) -> String {
        format!("{}/{what}", self.name)
    }

    /// Store one account's balances and its transactions booked from `from`.
    async fn pull_account(
        self,
        app: &App,
        api: &Api,
        account: &str,
        from: NaiveDate,
    ) -> Result<()> {
        let tag: String = storage::slug(account).chars().take(12).collect();
        let now = Utc::now();
        let balances_path = format!("/accounts/{account}/balances");
        let balances = tri!(api.call(Method::GET, &balances_path, &[], None).await);
        let mut files = vec![File {
            path: storage::path(self.name, "balances", now, Some(&tag), "json"),
            content: tri!(storage::envelope(
                now,
                json!({"path": balances_path}),
                &balances
            )),
        }];
        let transactions_path = format!("/accounts/{account}/transactions");
        let date_from = from.format("%Y-%m-%d").to_string();
        let mut continuation: Option<String> = None;
        for page in 0..MAX_PAGES {
            let mut query = vec![("date_from", date_from.as_str())];
            if let Some(next) = continuation.as_deref() {
                query.push(("continuation_key", next));
            }
            let reply = tri!(
                api.call(Method::GET, &transactions_path, &query, None)
                    .await
            );
            let parsed: Value = tri!(serde_json::from_str(&reply));
            let suffix = format!("{tag}-p{page}");
            files.push(File {
                path: storage::path(self.name, "transactions", now, Some(&suffix), "json"),
                content: tri!(storage::envelope(
                    now,
                    json!({"path": transactions_path, "query": {"date_from": date_from, "continuation_key": continuation}}),
                    &reply
                )),
            });
            continuation = parsed
                .get("continuation_key")
                .and_then(Value::as_str)
                .filter(|next| !next.is_empty())
                .map(String::from);
            if continuation.is_none() {
                break;
            }
        }
        let message = format!("{}: account {tag} from {date_from}", self.name);
        drop(tri!(app.save(&files, &message).await));
        Ok(())
    }

    /// Send the browser to the bank to approve access.
    async fn start(self, app: &App) -> Result<String> {
        let api = tri!(Api::new(app));
        let banks = tri!(
            api.call(Method::GET, "/aspsps", &[("country", self.country)], None)
                .await
        );
        let listed: Value = tri!(serde_json::from_str(&banks));
        let seconds = listed
            .get("aspsps")
            .and_then(Value::as_array)
            .and_then(|list| {
                list.iter().find(|bank| {
                    bank.get("name").and_then(Value::as_str) == Some(self.aspsp)
                        && bank.get("country").and_then(Value::as_str) == Some(self.country)
                })
            })
            .and_then(|bank| bank.get("maximum_consent_validity").and_then(Value::as_i64));
        let validity = seconds.map_or(TimeDelta::days(DEFAULT_CONSENT_DAYS), |max| {
            // A minute short of the maximum, so clock skew does not push it over.
            TimeDelta::seconds(max.saturating_sub(60))
        });
        let until = tri!(
            Utc::now()
                .checked_add_signed(validity)
                .context("consent end")
        );
        let state = Uuid::new_v4().to_string();
        tri!(app.store.set(&self.key("auth_state"), &state));
        let body = json!({
            "access": {"valid_until": until.to_rfc3339()},
            "aspsp": {"name": self.aspsp, "country": self.country},
            "state": state,
            "redirect_url": format!("{}/{}/callback", app.cfg.public_url, self.name),
            "psu_type": "personal",
        });
        let reply = tri!(api.call(Method::POST, "/auth", &[], Some(&body)).await);
        let parsed: Value = tri!(serde_json::from_str(&reply));
        let url = tri!(
            parsed
                .get("url")
                .and_then(Value::as_str)
                .context("no url in the /auth reply")
        );
        Ok(url.to_owned())
    }
}

#[async_trait]
impl Source for EnableBanking {
    async fn daily(&self, _app: &App) -> Result<()> {
        Ok(())
    }

    async fn hourly(&self, app: &App) -> Result<()> {
        if app.cfg.enable_banking_app.is_none() || app.cfg.enable_banking_key.is_none() {
            return Ok(());
        }
        let Some(session) = app.store.get::<Session>(&self.key("session")) else {
            return Ok(());
        };
        let now = Utc::now();
        let relink = format!(
            "link again at {}/{}/auth?key=ADMIN_SECRET",
            app.cfg.public_url, self.name
        );
        if session.valid_until <= now {
            bail!(
                "{} consent ended on {}: {relink}",
                self.aspsp,
                session.valid_until.date_naive()
            );
        }
        let last = app.store.get::<DateTime<Utc>>(&self.key("last_pull"));
        let due =
            last.is_none_or(|at| now.signed_duration_since(at) >= TimeDelta::hours(PULL_HOURS));
        if due {
            let api = tri!(Api::new(app));
            let from = tri!(
                now.date_naive()
                    .checked_sub_signed(TimeDelta::days(OVERLAP_DAYS))
                    .context("pull start")
            );
            for account in &session.accounts {
                tri!(self.pull_account(app, &api, account, from).await);
            }
            tri!(app.store.set(&self.key("last_pull"), &now));
        }
        if session.valid_until.signed_duration_since(now) < TimeDelta::days(WARN_DAYS) {
            bail!(
                "{} consent ends on {}: {relink}",
                self.aspsp,
                session.valid_until.date_naive()
            );
        }
        Ok(())
    }

    fn name(&self) -> &'static str {
        self.name
    }

    fn router(&self) -> Router<Arc<App>> {
        let bank = *self;
        let auth = async move |State(app): State<Arc<App>>,
                               Query(query): Query<HashMap<String, String>>|
                    -> Response {
            if query.get("key") != Some(&app.cfg.admin_secret) {
                return StatusCode::UNAUTHORIZED.into_response();
            }
            match bank.start(&app).await {
                Ok(url) => Redirect::to(&url).into_response(),
                Err(error) => (
                    StatusCode::BAD_GATEWAY,
                    format!("could not start the link: {error:#}\n"),
                )
                    .into_response(),
            }
        };
        let callback = async move |State(app): State<Arc<App>>,
                                   Query(query): Query<HashMap<String, String>>|
                    -> Response {
            let (Some(code), Some(state)) = (query.get("code"), query.get("state")) else {
                let why = query
                    .get("error_description")
                    .or_else(|| query.get("error"))
                    .map_or("no code in the redirect", String::as_str);
                return (StatusCode::BAD_REQUEST, format!("not linked: {why}\n")).into_response();
            };
            match bank.finish(&app, code, state).await {
                Ok(accounts) => format!(
                    "{} linked: {accounts} account(s). History is stored; later runs pull every {PULL_HOURS} hours.\n",
                    bank.aspsp
                )
                .into_response(),
                Err(error) => (
                    StatusCode::BAD_GATEWAY,
                    format!("not linked: {error:#}\n"),
                )
                    .into_response(),
            }
        };
        Router::new()
            .route(&format!("/{}/auth", self.name), get(auth))
            .route(&format!("/{}/callback", self.name), get(callback))
    }
}

/// Signed calls to the Enable Banking API.
struct Api {
    /// API base.
    base: String,
    /// HTTP client.
    http: reqwest::Client,
    /// The bearer token: a JWT signed with the application key.
    jwt: String,
}

impl Api {
    /// Call `path` and return the reply body.
    async fn call(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        body: Option<&Value>,
    ) -> Result<String> {
        let mut request = self
            .http
            .request(method.clone(), format!("{}{path}", self.base))
            .bearer_auth(&self.jwt)
            .query(query);
        if let Some(json) = body {
            request = request.json(json);
        }
        let response = tri!(
            request
                .send()
                .await
                .with_context(|| format!("{method} {path}"))
        );
        let status = response.status();
        let text = tri!(response.text().await);
        if !status.is_success() {
            bail!(
                "{method} {path}: {status} {}",
                text.chars().take(300).collect::<String>()
            );
        }
        Ok(text)
    }

    /// A client with a fresh JWT: RS256 with the application id as `kid`, valid for an hour.
    fn new(app: &App) -> Result<Self> {
        let (Some(application), Some(stored)) = (
            app.cfg.enable_banking_app.as_deref(),
            app.cfg.enable_banking_key.as_deref(),
        ) else {
            bail!("ENABLE_BANKING_APP_ID and ENABLE_BANKING_KEY are not set");
        };
        // Fly secrets are easiest set on one line: accept the PEM with literal \n for its line breaks.
        let pem = stored.replace("\\n", "\n");
        let key = tri!(
            RsaPrivateKey::from_pkcs8_pem(&pem)
                .or_else(|_pkcs8| RsaPrivateKey::from_pkcs1_pem(&pem))
                .context("ENABLE_BANKING_KEY is not an RSA private key in PEM")
        );
        let issued = Utc::now().timestamp();
        let header = json!({"typ": "JWT", "alg": "RS256", "kid": application});
        let claims = json!({
            "iss": "enablebanking.com",
            "aud": "api.enablebanking.com",
            "iat": issued,
            "exp": issued.saturating_add(3600),
        });
        let signed = format!(
            "{}.{}",
            BASE64_URL_SAFE_NO_PAD.encode(header.to_string()),
            BASE64_URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let signature = SigningKey::<Sha256>::new(key).sign(signed.as_bytes());
        Ok(Self {
            base: app.cfg.enable_banking_url.clone(),
            http: app.http.clone(),
            jwt: format!(
                "{signed}.{}",
                BASE64_URL_SAFE_NO_PAD.encode(signature.to_bytes())
            ),
        })
    }
}
