//! Deployment-pinned OAuth endpoints. Browser grants live only on the initiating socket.
use super::{checked_url, config};
use anyhow::{Context, Result, ensure};
use axum::{extract::Query, http::StatusCode};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use reqwest::{Client, Url};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use tokio::{sync::oneshot, time::Instant};
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Settings {
    token_url: String,
    client_id: String,
    client_secret_env: Option<String>,
    authorization_url: Option<String>,
    redirect_uri: Option<String>,
    #[serde(default)]
    scopes: Vec<String>,
}

#[derive(Clone)]
pub(super) struct OAuth {
    endpoint: Url,
    client_id: String,
    secret: Option<String>,
    browser: Option<(Url, Url)>,
    scope: String,
    resource: String,
    cache: Arc<tokio::sync::Mutex<Cache>>,
}

#[derive(Default)]
struct Cache {
    access: Option<(String, Instant)>,
    refresh: Option<String>,
}

impl OAuth {
    pub fn new(s: Settings, resource: &str) -> Result<Self> {
        let endpoint = checked_url(&s.token_url)?;
        ensure!(!s.client_id.trim().is_empty(), "missing client ID");
        let secret = s
            .client_secret_env
            .map(|key| {
                ensure!(
                    key.starts_with("MCP_OAUTH_SECRET_")
                        && key
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_'),
                    "invalid secret variable"
                );
                config::token(&key)
            })
            .transpose()?;
        let browser = match (s.authorization_url, s.redirect_uri) {
            (Some(url), Some(uri)) => {
                let redirect = checked_url(&uri)?;
                let auth = checked_url(&url)?;
                ensure!(
                    redirect.path() == "/mcp/oauth/callback"
                        && redirect.query().is_none()
                        && auth.query().is_none(),
                    "invalid OAuth endpoints"
                );
                Some((auth, redirect))
            }
            (None, None) if secret.is_some() => None,
            _ => anyhow::bail!("incomplete OAuth settings"),
        };
        Ok(Self {
            endpoint,
            client_id: s.client_id,
            secret,
            browser,
            scope: s.scopes.join(" "),
            resource: resource.into(),
            cache: Default::default(),
        })
    }

    pub(super) fn matches(&self, other: &Self) -> bool {
        self.endpoint == other.endpoint
            && self.client_id == other.client_id
            && self.secret == other.secret
            && self.browser == other.browser
            && self.scope == other.scope
            && self.resource == other.resource
    }

    pub fn interactive(&self) -> bool {
        self.browser.is_some()
    }

    async fn exchange(
        &self,
        client: &Client,
        cache: &mut Cache,
        grant: Option<(&str, &str)>,
    ) -> Result<String> {
        let mut form = vec![
            ("client_id", self.client_id.as_str()),
            ("resource", &self.resource),
        ];
        if let Some(secret) = &self.secret {
            form.push(("client_secret", secret));
        }
        if let Some((code, verifier)) = grant {
            let (_, redirect) = self.browser.as_ref().context("no browser login")?;
            form.extend([
                ("grant_type", "authorization_code"),
                ("code", code),
                ("code_verifier", verifier),
                ("redirect_uri", redirect.as_str()),
            ]);
        } else if let Some(refresh) = &cache.refresh {
            form.extend([
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh.as_str()),
            ]);
        } else {
            ensure!(!self.interactive(), "sign in again");
            form.push(("grant_type", "client_credentials"));
            if !self.scope.is_empty() {
                form.push(("scope", &self.scope));
            }
        }
        let mut response = client
            .post(self.endpoint.clone())
            .form(&form)
            .timeout(Duration::from_secs(300))
            .send()
            .await?;
        ensure!(response.status().is_success(), "OAuth exchange failed");
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            ensure!(
                body.len() + chunk.len() <= 65536,
                "token response too large"
            );
            body.extend_from_slice(&chunk);
        }
        let data: Value = serde_json::from_slice(&body)?;
        ensure!(
            data["token_type"]
                .as_str()
                .is_some_and(|v| v.eq_ignore_ascii_case("bearer")),
            "expected bearer"
        );
        let access = data["access_token"].as_str().context("missing token")?;
        ensure!(
            !access.is_empty() && access.bytes().all(|b| b.is_ascii_graphic()),
            "invalid token"
        );
        if let Some(refresh) = data["refresh_token"].as_str() {
            cache.refresh = Some(refresh.into());
        }
        let ttl = data["expires_in"].as_u64().unwrap_or(300).clamp(1, 86400);
        cache.access = Some((
            access.into(),
            Instant::now() + Duration::from_secs(ttl - (ttl / 5).min(30)),
        ));
        Ok(access.into())
    }

    pub async fn bearer(&self, client: &Client) -> Result<String> {
        let mut cache = self.cache.lock().await;
        if let Some((token, expiry)) = &cache.access
            && *expiry > Instant::now()
        {
            return Ok(token.clone());
        }
        self.exchange(client, &mut cache, None).await
    }
}

type Callbacks = HashMap<String, oneshot::Sender<Option<String>>>;
static CALLBACKS: LazyLock<Mutex<Callbacks>> = LazyLock::new(Default::default);

pub async fn callback(Query(q): Query<HashMap<String, String>>) -> StatusCode {
    let Some(state) = q.get("state") else {
        return StatusCode::BAD_REQUEST;
    };
    let sender = CALLBACKS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(state);
    if let Some(tx) = sender
        && tx.send(q.get("code").cloned()).is_ok()
    {
        StatusCode::OK
    } else {
        StatusCode::BAD_REQUEST
    }
}

pub struct Login {
    state: String,
    pub name: String,
    pub id: String,
    verifier: String,
    config: config::Config,
    rx: oneshot::Receiver<Option<String>>,
    deadline: Instant,
}

impl Drop for Login {
    fn drop(&mut self) {
        CALLBACKS
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.state);
    }
}

impl Login {
    pub fn start(p: &Value, remote: &super::Mcp) -> Result<(Self, Value)> {
        let name = p["name"].as_str().context("missing server")?;
        // Bind the entire exchange to one socket configuration. A file change
        // during a browser redirect must never redirect the resulting bearer.
        let mut config = remote.browser.get(name).context("no OAuth")?.clone();
        let oauth = config.oauth.as_mut().context("no OAuth")?;
        oauth.cache = Default::default();
        let (mut url, redirect) = oauth.browser.clone().context("browser login disabled")?;
        ensure!(
            p["scopes"].is_null()
                && p["clientRegistration"].is_null()
                && p["environmentId"].is_null(),
            "deployment configured login only"
        );
        let state = Uuid::new_v4().to_string();
        let id = Uuid::new_v4().to_string();
        let verifier = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", &oauth.client_id)
            .append_pair("redirect_uri", redirect.as_str())
            .append_pair("state", &state)
            .append_pair("resource", &oauth.resource)
            .append_pair("scope", &oauth.scope)
            .append_pair("code_challenge_method", "S256")
            .append_pair("code_challenge", &challenge);
        let (tx, rx) = oneshot::channel();
        let mut callbacks = CALLBACKS.lock().unwrap_or_else(|e| e.into_inner());
        ensure!(callbacks.len() < 64, "too many logins");
        callbacks.insert(state.clone(), tx);
        let reply = json!({"authorizationUrl":url.as_str(),"loginId":id});
        let deadline = Instant::now()
            + Duration::from_secs(p["timeoutSecs"].as_u64().unwrap_or(180).clamp(1, 600));
        Ok((
            Self {
                state,
                name: name.into(),
                id,
                verifier,
                config,
                rx,
                deadline,
            },
            reply,
        ))
    }

    pub async fn wait(pending: &mut Option<Self>) -> Option<String> {
        let Some(login) = pending else {
            return std::future::pending().await;
        };
        tokio::time::timeout_at(login.deadline, &mut login.rx)
            .await
            .ok()?
            .ok()?
    }

    pub(super) async fn finish(
        &self,
        client: &Client,
        code: Option<String>,
    ) -> Result<config::Config> {
        let oauth = self.config.oauth.as_ref().context("no OAuth")?;
        let mut cache = oauth.cache.lock().await;
        oauth
            .exchange(
                client,
                &mut cache,
                Some((code.as_deref().context("login canceled")?, &self.verifier)),
            )
            .await?;
        Ok(self.config.clone())
    }
}
