//! Managed device login for a private, single-owner WASIX instance.
mod lite;
mod routing;
mod session;
mod transport;
mod vault;

use crate::error;
use anyhow::{Context, Result, ensure};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use session::{Login, updated};
use std::{env, path::PathBuf, pin::Pin, sync::Arc, time::Duration};
use transport::{Challenge, Transport};
use uuid::Uuid;
use vault::Vault;

// Cargo assigns this name only to examples/loopback-auth.rs. The deployed
// binary has no runtime setting to enable the test transport.
const LOOPBACK_ONLY: bool = matches!(env!("CARGO_CRATE_NAME").as_bytes(), b"loopback_auth");

#[derive(Default, Clone, Serialize, Deserialize)]
struct State {
    // Retained on logout so a new owner cannot inherit another account's schedules.
    owner: Option<[u8; 32]>,
    active: Option<Login>,
    pending: Option<Uuid>,
}

pub struct Account {
    http: Client,
    transport: Transport,
    vault: Vault,
}

fn encryption_key(raw: &str) -> Result<[u8; 32]> {
    ensure!(
        raw.len() == 64 && raw.is_ascii(),
        "expected a 32-byte hex account key"
    );
    let mut key = [0; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&raw[index * 2..index * 2 + 2], 16)
            .context("invalid hex account key")?;
    }
    Ok(key)
}

impl Account {
    pub fn configured(model: &str) -> Result<Option<Self>> {
        match env::var("CODEX_CHATGPT_LOGIN").as_deref() {
            Err(env::VarError::NotPresent) | Ok("0") => return Ok(None),
            Ok("1") => {}
            _ => anyhow::bail!("CODEX_CHATGPT_LOGIN must be 0 or 1"),
        }
        ensure!(!model.trim().is_empty(), "set OPENAI_MODEL for ChatGPT");
        // Any principal admitted to this server can use the account and manage its login.
        // Reject competing authorities and destinations instead of choosing by precedence.
        for name in ["OIDC_ISSUER", "OPENAI_API_KEY", "RESPONSES_URL"] {
            ensure!(
                env::var_os(name).is_none(),
                "unset {name} for private ChatGPT login"
            );
        }
        if let Some(mcp) = env::var_os("MCP_TOKEN") {
            for name in ["APP_TOKEN", "CODEX_HEARTBEAT_TOKEN"] {
                ensure!(
                    env::var_os(name).as_ref() != Some(&mcp),
                    "use a separate MCP_TOKEN"
                );
            }
        }
        let root = env::var_os("CODEX_STATE_DIR").map(PathBuf::from);
        let key = if root.is_some() {
            let raw = env::var("CODEX_CHATGPT_AUTH_KEY")
                .ok()
                .context("set CODEX_CHATGPT_AUTH_KEY for durable login")?;
            for name in ["APP_TOKEN", "MCP_TOKEN", "CODEX_HEARTBEAT_TOKEN"] {
                ensure!(
                    !env::var(name).is_ok_and(|s| s.eq_ignore_ascii_case(&raw)),
                    "use a separate account key"
                );
            }
            Some(encryption_key(&raw)?)
        } else {
            ensure!(
                env::var_os("CODEX_CHATGPT_AUTH_KEY").is_none(),
                "account persistence requires CODEX_STATE_DIR"
            );
            None
        };
        // Never inherit MCP proxy settings or trust roots. Managed networks
        // require an explicit, operator-approved HTTPS CONNECT proxy.
        let mut builder = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none());
        if let Some(raw) = env::var_os("CODEX_CHATGPT_HTTPS_PROXY") {
            ensure!(!LOOPBACK_ONLY, "ChatGPT proxies are disabled for fixtures");
            let url = raw
                .to_str()
                .and_then(|value| reqwest::Url::parse(value).ok())
                .context("invalid ChatGPT proxy")?;
            ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.has_host()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.path() == "/",
                "invalid ChatGPT proxy"
            );
            builder = builder.proxy(reqwest::Proxy::https(url)?);
            if let Some(pem) = env::var_os("CODEX_CHATGPT_PROXY_CA_PEM") {
                let ca = reqwest::Certificate::from_pem(pem.as_encoded_bytes())
                    .map_err(|_| anyhow::anyhow!("invalid ChatGPT proxy CA"))?;
                builder = builder.add_root_certificate(ca);
            }
        } else {
            ensure!(
                env::var_os("CODEX_CHATGPT_PROXY_CA_PEM").is_none(),
                "ChatGPT proxy CA requires CODEX_CHATGPT_HTTPS_PROXY"
            );
        }
        let http = builder
            .user_agent(concat!("codex_cli_rs/", env!("CARGO_PKG_VERSION")))
            .timeout(Duration::from_secs(90))
            .build()?;
        Ok(Some(Self {
            transport: Transport::new(http.clone())?,
            http,
            vault: Vault::new(root, key)?,
        }))
    }

    async fn start(&self) -> Result<(Uuid, Challenge)> {
        ensure!(
            self.vault.lock().await?.state.active.is_none(),
            "already signed in"
        );
        let challenge = self.transport.start().await?;
        let mut guard = self.vault.lock().await?;
        ensure!(guard.state.active.is_none(), "already signed in");
        let id = Uuid::new_v4();
        guard.state.pending = Some(id);
        guard.save()?;
        Ok((id, challenge))
    }

    async fn complete(&self, id: Uuid, challenge: Challenge) -> Result<Value> {
        // No lock during the user's approval window. A later login, cancellation
        // or logout on any replica invalidates this attempt before publication.
        let result = self
            .transport
            .complete(challenge, || async move {
                ensure!(
                    self.vault.lock().await?.state.pending == Some(id),
                    "login superseded"
                );
                Ok(())
            })
            .await;
        let result = async {
            let login = Login::from_tokens(result?, None)?;
            self.transport
                .route(&login)
                .await?
                .context("account unavailable")?;
            Ok(login)
        }
        .await;
        let mut guard = self.vault.lock().await?;
        ensure!(guard.state.pending == Some(id), "login superseded");
        guard.state.pending = None;
        let login = result.and_then(|login| guard.state.install(login));
        guard.save()?;
        login?;
        Ok(updated(guard.state.active.as_ref()))
    }

    async fn cancel(&self, id: Uuid) -> Result<bool> {
        let mut guard = self.vault.lock().await?;
        if guard.state.pending != Some(id) {
            return Ok(false);
        }
        guard.state.pending = None;
        guard.save()?;
        Ok(true)
    }

    async fn logout(&self) -> Result<()> {
        let previous = {
            let mut guard = self.vault.lock().await?;
            guard.state.pending = None;
            let previous = guard.state.active.take();
            guard.save()?;
            previous
        };
        if let Some(login) = previous {
            self.transport.revoke(&login.refresh_token).await;
        }
        Ok(())
    }
}

fn completed(login_id: Uuid, success: bool) -> Value {
    json!({"method":"account/login/completed","params":{
        "loginId":login_id, "success":success, "onboardingEntrypoint":null,
        "error":(!success).then_some("Login was not completed")
    }})
}

type Completion = Pin<Box<dyn Future<Output = Vec<Value>> + Send>>;

/// The socket owns the poll future. Dropping it on cancellation or disconnect
/// stops polling. Selecting another incoming frame leaves the same future intact.
#[derive(Default)]
pub struct LoginFlow {
    attempt: Option<(Uuid, Completion)>,
}

impl LoginFlow {
    pub fn pending(&self) -> bool {
        self.attempt.is_some()
    }

    pub async fn completion(&mut self) -> Vec<Value> {
        let Some((_, poll)) = self.attempt.as_mut() else {
            return std::future::pending().await;
        };
        let notices = poll.await;
        self.attempt = None;
        notices
    }

    fn stop(&mut self, messages: &mut Vec<Value>) {
        if let Some((id, _)) = self.attempt.take() {
            messages.push(completed(id, false));
        }
    }

    pub async fn request(
        &mut self,
        account: &Arc<Account>,
        id: &Value,
        method: &str,
        params: &Value,
    ) -> Vec<Value> {
        // Provider, file and parser errors may contain sensitive input.
        self.handle(account, id, method, params)
            .await
            .unwrap_or_else(|_| vec![error(id, -32000, "ChatGPT account operation failed")])
    }

    async fn handle(
        &mut self,
        account: &Arc<Account>,
        id: &Value,
        method: &str,
        params: &Value,
    ) -> Result<Vec<Value>> {
        let reply = |result: Value| json!({"id":id,"result":result});
        let mut messages = Vec::new();
        match method {
            "account/read" => {
                let refresh = match params.get("refreshToken") {
                    None | Some(Value::Null) => false,
                    Some(Value::Bool(value)) => *value,
                    _ => return Ok(vec![error(id, -32602, "Expected a boolean refreshToken")]),
                };
                messages.push(reply(account.read(refresh).await?));
            }
            "account/login/start" => {
                if params["type"] != "chatgptDeviceCode" {
                    return Ok(vec![error(
                        id,
                        -32602,
                        "Only chatgptDeviceCode login is supported",
                    )]);
                }
                let (login_id, challenge) = account.start().await?;
                messages.push(reply(json!({"type":"chatgptDeviceCode","loginId":login_id,
                    "verificationUrl":challenge.verification_url,"userCode":challenge.user_code})));
                self.stop(&mut messages);
                let account = Arc::clone(account);
                self.attempt = Some((
                    login_id,
                    Box::pin(async move {
                        match account.complete(login_id, challenge).await {
                            Ok(update) => vec![completed(login_id, true), update],
                            Err(_) => vec![completed(login_id, false)],
                        }
                    }),
                ));
            }
            "account/login/cancel" => {
                let Some(login_id) = params["loginId"]
                    .as_str()
                    .and_then(|s| Uuid::parse_str(s).ok())
                else {
                    return Ok(vec![error(id, -32600, "Invalid loginId")]);
                };
                let canceled = account.cancel(login_id).await?;
                messages.push(reply(
                    json!({"status":if canceled {"canceled"} else {"notFound"}}),
                ));
                if canceled
                    && self
                        .attempt
                        .as_ref()
                        .is_some_and(|(key, _)| *key == login_id)
                {
                    self.stop(&mut messages);
                }
            }
            "account/logout" => {
                account.logout().await?;
                messages.push(reply(json!({})));
                self.stop(&mut messages);
                messages.push(updated(None));
            }
            _ => messages.push(error(id, -32601, "Unknown account method")),
        }
        Ok(messages)
    }
}
