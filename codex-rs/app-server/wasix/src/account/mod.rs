//! Managed device login for a private, single-owner WASIX instance.
mod lite;
mod routing;
mod saved;
mod session;
mod transport;
mod vault;

use crate::error;
use anyhow::{Context, Result, ensure};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use session::{Login, updated};
use std::{env, path::PathBuf, pin::Pin, sync::Arc};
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
    // The primary always owns legacy storage, schedules and webhooks.
    active: Option<Login>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    other: Option<Login>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    selected_other: bool,
    pending: Option<Uuid>,
}

#[derive(Clone)]
pub struct Account {
    http: Client,
    transport: Arc<Transport>,
    vault: Arc<Vault>,
    pub(crate) switching: bool,
    // A connection's provider and store are bound to one principal. Background
    // requests and existing connections never silently change providers.
    secondary: Option<[u8; 32]>,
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
        // WebSocket authentication pins one OIDC subject for this shared account.
        for name in ["OPENAI_API_KEY", "RESPONSES_URL"] {
            ensure!(
                env::var_os(name).is_none(),
                "unset {name} for private ChatGPT login"
            );
        }
        let root = env::var_os("CODEX_STATE_DIR").map(PathBuf::from);
        let key = if root.is_some() {
            let raw = env::var("CODEX_CHATGPT_AUTH_KEY")
                .ok()
                .context("set CODEX_CHATGPT_AUTH_KEY for durable login")?;
            // An old WebSocket credential may still be present during migration.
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
            .build()?;
        Ok(Some(Self {
            transport: Arc::new(Transport::new(http.clone())?),
            http,
            vault: Arc::new(Vault::new(root, key)?),
            switching: crate::flag("CODEX_CHATGPT_SAVED_ACCOUNTS", false)?,
            secondary: None,
        }))
    }

    async fn start(&self, adding: bool) -> Result<(Uuid, Challenge)> {
        let check = |state: &State| -> Result<()> {
            if adding {
                ensure!(
                    self.switching
                        && self.secondary.is_none()
                        && state.active.is_some()
                        && state.other.is_none(),
                    "cannot add account"
                );
            } else {
                ensure!(
                    self.secondary.is_none() && state.active.is_none(),
                    "already signed in"
                );
            }
            Ok(())
        };
        let initiator = {
            let guard = self.vault.lock().await?;
            check(&guard.state)?;
            guard.state.active.as_ref().map(|l| l.generation)
        };
        let challenge = self.transport.start().await?;
        let mut guard = self.vault.lock().await?;
        check(&guard.state)?;
        ensure!(
            initiator == guard.state.active.as_ref().map(|l| l.generation),
            "login changed"
        );
        let id = Uuid::new_v4();
        guard.state.pending = Some(id);
        guard.save()?;
        Ok((id, challenge))
    }

    async fn complete(&self, id: Uuid, challenge: Challenge, adding: bool) -> Result<Value> {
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
            let login = Login::from_tokens(result?, None).context("account identity")?;
            self.transport
                .route(&login)
                .await
                .context("account routing")?
                .context("account unavailable")?;
            Ok(login)
        }
        .await;
        let mut guard = self.vault.lock().await.context("account storage")?;
        ensure!(guard.state.pending == Some(id), "login superseded");
        guard.state.pending = None;
        let login = result.and_then(|login| {
            if adding {
                guard.state.add(login).context("account install")
            } else {
                guard.state.install(login).context("account install")
            }
        });
        guard.save().context("account storage")?;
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
            guard.state.selected_other = false;
            let previous = [guard.state.active.take(), guard.state.other.take()];
            guard.save()?;
            previous
        };
        for login in previous.into_iter().flatten() {
            self.transport.revoke(&login.refresh_token).await;
        }
        Ok(())
    }
}

fn completed(login_id: Uuid, success: bool) -> Value {
    completed_with(login_id, success, None)
}

fn completed_with(login_id: Uuid, success: bool, error: Option<String>) -> Value {
    json!({"method":"account/login/completed","params":{
        "loginId":login_id, "success":success, "onboardingEntrypoint":null,
        "error":(!success).then(|| error.unwrap_or_else(|| "Login was not completed".into()))
    }})
}

/// Stage-labelled login failure for the operator. Only fixed labels from
/// this module and the transport are surfaced; provider bodies, decoder
/// errors and token material never reach the notification.
fn login_error(error: &anyhow::Error) -> String {
    const STAGES: &[&str] = &[
        "device code approval",
        "token exchange",
        "account identity",
        "account routing",
        "account unavailable",
        "account install",
        "account storage",
        "login superseded",
        "ChatGPT device code expired",
    ];
    const REASONS: &[&str] = &[
        "different account",
        "account changed",
        "missing workspace",
        "missing account owner",
        "missing ID token",
        "missing refresh token",
        "empty token",
        "unsupported account routing",
        "account storage busy",
        "ChatGPT authorization request failed",
        "Invalid ChatGPT authorization response",
        "ChatGPT response interrupted",
        "ChatGPT authorization response too large",
        "Invalid ChatGPT device authorization",
    ];
    let chain: Vec<String> = error.chain().map(|e| e.to_string()).collect();
    let stage = chain.iter().find(|m| STAGES.contains(&m.as_str()));
    let reason = chain.iter().find(|m| {
        REASONS.contains(&m.as_str())
            || m.starts_with("ChatGPT authorization failed (")
    });
    match (stage, reason) {
        (Some(stage), Some(reason)) => format!("Login failed at {stage}: {reason}"),
        (Some(stage), None) => format!("Login failed at {stage}"),
        (None, Some(reason)) => format!("Login failed: {reason}"),
        (None, None) => "Login was not completed".into(),
    }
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
            "accountSession/list" => {
                if !params.is_object()
                    || !matches!(
                        params.get("refreshWorkspaceMetadata"),
                        None | Some(Value::Bool(false))
                    )
                {
                    return Ok(vec![error(
                        id,
                        -32602,
                        "Workspace discovery is unavailable",
                    )]);
                }
                messages.push(reply(account.sessions().await?));
            }
            "account/login/start" | "accountSession/add" => {
                let adding = method == "accountSession/add";
                if adding
                    && !matches!(params, Value::Object(p) if p.is_empty() || params == &json!({"switchToAddedAccount":false}))
                {
                    return Ok(vec![error(id, -32602, "Add without switching first")]);
                }
                if !adding && params["type"] != "chatgptDeviceCode" {
                    return Ok(vec![error(
                        id,
                        -32602,
                        "Only chatgptDeviceCode login is supported",
                    )]);
                }
                let (login_id, challenge) = account.start(adding).await?;
                let mut data = json!({"type":"chatgptDeviceCode","loginId":login_id,
                    "verificationUrl":challenge.verification_url,"userCode":challenge.user_code});
                if adding {
                    data["authUrl"] = json!(challenge.verification_url);
                }
                messages.push(reply(data));
                self.stop(&mut messages);
                let account = Arc::clone(account);
                self.attempt = Some((
                    login_id,
                    Box::pin(async move {
                        match account.complete(login_id, challenge, adding).await {
                            Ok(_) if adding => vec![completed(login_id, true)],
                            Ok(update) => vec![completed(login_id, true), update],
                            Err(error) => vec![completed_with(
                                login_id,
                                false,
                                Some(login_error(&error)),
                            )],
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

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::anyhow;

    #[test]
    fn login_error_names_stage_without_leaking_detail() {
        let error = anyhow!("different account").context("account install");
        assert_eq!(
            login_error(&error),
            "Login failed at account install: different account"
        );
        let error = anyhow!("provider body with secret").context("token exchange");
        assert_eq!(login_error(&error), "Login failed at token exchange");
        assert_eq!(
            login_error(&anyhow!("anything else")),
            "Login was not completed"
        );
    }
}
