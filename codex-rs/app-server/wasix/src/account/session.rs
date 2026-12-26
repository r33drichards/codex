//! Managed ChatGPT credentials. Only the pinned OAuth transport supplies tokens.
//! Parsed claims supply display/routing information, never WebSocket authorization.

use super::transport::{RefreshError, Route, TokenReply};
use super::{Account, State};
use anyhow::{Context, Result, bail, ensure};
use chrono::Utc;
use codex_core::{ResponseFuture, ResponsesTransport};
use codex_protocol::ThreadId;
use codex_protocol::account::PlanType;
use reqwest::{Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

#[allow(
    dead_code,
    reason = "only the native claim and expiry parsers are needed on WASIX"
)]
#[path = "../../../../login/src/token_data.rs"]
mod token_data;
use token_data::{parse_chatgpt_jwt_claims, parse_jwt_expiration};

#[derive(Clone, Serialize, Deserialize)]
pub(super) struct Login {
    pub(super) generation: Uuid,
    pub(super) revision: Uuid,
    pub(super) owner: [u8; 32],
    pub(super) account_id: String,
    pub(super) user_id: Option<String>,
    pub(super) email: Option<String>,
    plan: PlanType,
    pub(super) access_token: String,
    pub(super) refresh_token: String,
    expiry: Option<i64>,
    pub(super) rotated_at: i64,
}

impl Login {
    pub(super) fn from_tokens(reply: TokenReply, old: Option<&Login>) -> Result<Self> {
        let (account_id, user_id, email, plan) = if let Some(id) = &reply.id_token {
            let claims = parse_chatgpt_jwt_claims(id)?;
            ensure!(
                !claims.chatgpt_account_is_fedramp,
                "unsupported account routing"
            );
            let account = claims
                .chatgpt_account_id
                .filter(|id| !id.trim().is_empty())
                .context("missing workspace")?;
            let user = claims.chatgpt_user_id.filter(|id| !id.trim().is_empty());
            let plan = claims
                .chatgpt_plan_type
                .map(PlanType::from)
                .unwrap_or(PlanType::Unknown);
            (
                account,
                user,
                claims.email.filter(|v| !v.trim().is_empty()),
                plan,
            )
        } else {
            let login = old.context("missing ID token")?;
            (
                login.account_id.clone(),
                login.user_id.clone(),
                login.email.clone(),
                login.plan,
            )
        };
        // Bind existing history and background schedules to the original principal.
        let principal = user_id
            .as_ref()
            .or(email.as_ref())
            .context("missing account owner")?;
        let owner = Sha256::digest(serde_json::to_vec(&(&account_id, principal))?).into();
        ensure!(
            old.is_none_or(|login| login.owner == owner),
            "account changed"
        );
        let refresh_token = reply
            .refresh_token
            .or_else(|| old.map(|login| login.refresh_token.clone()))
            .context("missing refresh token")?;
        ensure!(
            !refresh_token.is_empty() && !reply.access_token.is_empty(),
            "empty token"
        );
        let now = Utc::now().timestamp();
        let expiry = parse_jwt_expiration(&reply.access_token)
            .ok()
            .flatten()
            .map(|e| e.timestamp())
            .or_else(|| now.checked_add(i64::try_from(reply.expires_in?).ok()?));
        Ok(Self {
            generation: old.map_or_else(Uuid::new_v4, |login| login.generation),
            revision: Uuid::new_v4(),
            owner,
            account_id,
            user_id,
            email,
            plan,
            access_token: reply.access_token,
            refresh_token,
            expiry,
            rotated_at: now,
        })
    }

    fn refresh_reason(&self) -> Option<&'static str> {
        let now = Utc::now().timestamp();
        match self.expiry {
            Some(exp) if exp <= now + 300 => Some("proactive_expiry"),
            None if self.rotated_at + 8 * 86400 <= now => Some("scheduled"),
            _ => None,
        }
    }
}

impl State {
    pub(super) fn install(&mut self, login: Login) -> Result<()> {
        // A token rotation must never switch accounts. A fresh login (no
        // active session, e.g. after the operator explicitly logged out)
        // may rebind the volume to a different ChatGPT account: the
        // WebSocket OIDC subject is the operator either way, and blocking
        // this made account switching impossible with a generic error.
        ensure!(
            self.active.is_none()
                || self.owner.is_none_or(|owner| owner == login.owner),
            "different account"
        );
        self.owner = Some(login.owner);
        self.active = Some(login);
        self.pending = None;
        Ok(())
    }
}

pub(crate) struct Session {
    account: Arc<Account>,
    generation: Uuid,
}

enum Refresh {
    IfDue,
    Forced,
    Rejected(String),
}

impl Account {
    pub(crate) async fn current_login(&self) -> Result<Option<Uuid>> {
        let guard = self.vault.lock().await?;
        Ok(self.bound(&guard.state).map(|login| login.generation))
    }

    pub(crate) async fn session(self: &Arc<Self>) -> Result<Session> {
        let guard = self.vault.lock().await?;
        let login = self.bound(&guard.state).context("signed out")?;
        Ok(Session {
            account: self.clone(),
            generation: login.generation,
        })
    }

    // Dropping the caller on interrupt, disconnect or heartbeat timeout must
    // not discard a rotated refresh token between exchange and publication.
    async fn login(
        self: &Arc<Self>,
        mut generation: Option<Uuid>,
        mut refresh: Refresh,
    ) -> Result<Option<(Login, Route)>> {
        loop {
            let retry = matches!(refresh, Refresh::IfDue);
            let account = Arc::clone(self);
            let next =
                tokio::spawn(async move { account.rotate_if_needed(generation, refresh).await })
                    .await??;
            let Some(login) = next else { return Ok(None) };
            if let Some(route) = self.transport.route(&login).await? {
                return Ok(Some((login, route)));
            }
            ensure!(retry, "account unavailable");
            generation = Some(login.generation);
            refresh = Refresh::Rejected(login.access_token);
        }
    }

    // Serialize rotation with logout, including across Edge instances. A waiting
    // 401 retry must use a token already rotated by another caller.
    async fn rotate_if_needed(
        &self,
        generation: Option<Uuid>,
        refresh: Refresh,
    ) -> Result<Option<Login>> {
        let mut guard = self.vault.lock().await?;
        let Some(login) = self.bound(&guard.state) else {
            return Ok(None);
        };
        ensure!(
            generation.is_none_or(|id| id == login.generation),
            "login replaced"
        );
        let reason = match refresh {
            Refresh::IfDue => login.refresh_reason(),
            Refresh::Forced => Some("forced"),
            Refresh::Rejected(rejected) => {
                (rejected == login.access_token).then_some("unauthorized_recovery")
            }
        };
        if let Some(reason) = reason {
            let next = match self.transport.refresh(&login.refresh_token, reason).await {
                Ok(reply) => Some(Login::from_tokens(reply, Some(login))?),
                Err(RefreshError::Invalid) => None,
                Err(RefreshError::Transient) => bail!("unable to refresh ChatGPT authorization"),
            };
            if self.secondary.is_some() {
                if next.is_none() {
                    guard.state.selected_other = false;
                }
                guard.state.other = next;
            } else {
                if next.is_none() {
                    guard.state.pending = None;
                }
                guard.state.active = next;
            }
            guard.save()?;
        }
        Ok(self.bound(&guard.state).cloned())
    }

    pub(super) async fn validate_selection(self: &Arc<Self>, id: Uuid) -> Result<()> {
        self.login(Some(id), Refresh::IfDue)
            .await?
            .context("signed out")?;
        Ok(())
    }

    pub(super) async fn read(self: &Arc<Self>, force: bool) -> Result<Value> {
        let login = self
            .login(
                None,
                if force {
                    Refresh::Forced
                } else {
                    Refresh::IfDue
                },
            )
            .await?
            .map(|(login, _)| login);
        let account = login.as_ref().map(|l| {
            json!({
                "type":"chatgpt", "email":l.email, "planType":l.plan, "workspaceName":null
            })
        });
        Ok(
            json!({"account":account,"userId":login.and_then(|l| l.user_id),"requiresOpenaiAuth":true}),
        )
    }
}

pub(super) fn updated(login: Option<&Login>) -> Value {
    json!({"method":"account/updated","params":{
        "authMode":login.map(|_| "chatgpt"),"planType":login.map(|l| l.plan),"reason":null
    }})
}

// Gateways read the routing fields before large input items. Keep them
// first on the wire, matching the native ResponsesApiRequest field order.
#[derive(Serialize)]
struct ChatGptPrompt {
    model: String,
    stream: bool,
    #[serde(flatten)]
    body: serde_json::Map<String, Value>,
    #[serde(skip)]
    thread_id: String,
    #[serde(skip)]
    lite: bool,
}

impl ChatGptPrompt {
    fn new(thread_id: ThreadId, mut prompt: Value) -> Result<Self> {
        let thread_id = thread_id.to_string();
        let model = prompt["model"]
            .as_str()
            .context("missing model")?
            .to_owned();
        ensure!(prompt["stream"] == true, "streaming required");
        // Other providers can persist plaintext reasoning. ChatGPT rejects it
        // on replay, so project only this owned request, not the stored history.
        if let Some(input) = prompt.get_mut("input").and_then(Value::as_array_mut) {
            input.retain_mut(|item| {
                if item["type"] != "reasoning" {
                    return true;
                }
                if let Some(fields) = item.as_object_mut() {
                    fields.remove("content");
                }
                item["encrypted_content"]
                    .as_str()
                    .is_some_and(|s| !s.is_empty())
                    || item["summary"].as_array().is_some_and(|s| !s.is_empty())
            });
        }
        let lite = model.starts_with("gpt-") && model.ends_with("-astra");
        if lite {
            prompt["prompt_cache_key"] = json!(thread_id);
            super::lite::prepare(&mut prompt)?;
        }
        let Value::Object(mut body) = prompt else {
            bail!("invalid prompt")
        };
        body.remove("model");
        body.remove("stream");
        let request = Self {
            model,
            stream: true,
            body,
            thread_id,
            lite,
        };
        ensure!(
            serde_json::to_vec(&request)?.len() <= 4 * 1024 * 1024,
            codex_core::SampleLimit::Context
        );
        Ok(request)
    }
}

impl Session {
    async fn post(&self, prompt: &ChatGptPrompt, login: &Login, route: Route) -> Result<Response> {
        // Discovery can take seconds. A logout or rotation on another socket
        // during that request must take effect before we submit a new prompt.
        ensure!(
            self.account
                .bound(&self.account.vault.lock().await?.state)
                .is_some_and(|current| current.revision == login.revision),
            "login changed"
        );
        let mut request = self
            .account
            .http
            .post(self.account.transport.responses_url())
            .bearer_auth(&login.access_token)
            .header("ChatGPT-Account-ID", &login.account_id)
            .header("originator", "codex_cli_rs")
            .header("Accept", "text/event-stream");
        if prompt.lite {
            request = request
                .header("x-openai-internal-codex-responses-lite", "true")
                .header("session-id", &prompt.thread_id)
                .header("thread-id", &prompt.thread_id)
                .header("x-client-request-id", &prompt.thread_id);
        }
        if let Some(header) = route.header {
            request = request.header("X-OpenAI-Account-Routing-Override", header);
        }
        Ok(request
            .header("Accept-Encoding", "identity")
            .json(prompt)
            .send()
            .await?)
    }
}

impl ResponsesTransport for Session {
    fn expects_event_stream(&self) -> bool {
        true
    }

    fn send(&self, thread_id: ThreadId, prompt: Value) -> ResponseFuture<'_> {
        Box::pin(async move {
            let prompt = ChatGptPrompt::new(thread_id, prompt)?;
            let generation = Some(self.generation);
            let (login, route) = self
                .account
                .login(generation, Refresh::IfDue)
                .await?
                .context("signed out")?;
            let response = self.post(&prompt, &login, route).await?;
            if response.status() != StatusCode::UNAUTHORIZED {
                return Ok(response);
            }
            drop(response);
            let (refreshed, route) = self
                .account
                .login(generation, Refresh::Rejected(login.access_token))
                .await?
                .context("signed out")?;
            self.post(&prompt, &refreshed, route).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

    #[test]
    fn mixed_history_is_projected_for_each_chatgpt_follow_up() -> Result<()> {
        let thread = ThreadId::from_string("01900000-0000-7000-8000-000000000001")?;
        let content = json!([{"type":"reasoning_text","text":"synthetic"}]);
        let summary = json!([{"type":"summary_text","text":"brief"}]);
        let history = json!([
            {"type":"reasoning","summary":[],"content":content,"encrypted_content":null},
            {"type":"reasoning","summary":[],"content":content,"encrypted_content":"opaque"},
            {"type":"reasoning","summary":summary,"content":content}
        ]);
        for model in ["gpt-5", "gpt-6.3-astra"] {
            for text in ["first", "second"] {
                let message = json!({"type":"message","role":"user",
                    "content":[{"type":"input_text","text":text}]});
                let mut prompt = json!({"model":model,"stream":true,"input":history});
                prompt["input"]
                    .as_array_mut()
                    .unwrap()
                    .push(message.clone());
                let request = ChatGptPrompt::new(thread, prompt)?;
                assert_eq!(
                    serde_json::to_value(request)?["input"],
                    json!([
                        {"type":"reasoning","summary":[],"encrypted_content":"opaque"},
                        {"type":"reasoning","summary":summary},
                        message
                    ])
                );
            }
        }
        assert_eq!(history[0]["content"], content);
        Ok(())
    }

    fn grant(user: &str, workspace: &str) -> TokenReply {
        let claims = json!({"https://api.openai.com/auth": {
            "chatgpt_user_id": user, "chatgpt_account_id": workspace
        }});
        let payload = URL_SAFE_NO_PAD.encode(claims.to_string());
        TokenReply {
            id_token: Some(format!("e30.{payload}.c2ln")),
            access_token: "first".into(),
            refresh_token: Some("fixture".into()),
            expires_in: Some(30),
        }
    }

    #[test]
    fn refresh_preserves_owner_and_optional_fields() -> Result<()> {
        let login = Login::from_tokens(grant("user", "workspace"), None)?;
        assert_eq!(login.refresh_reason(), Some("proactive_expiry"));
        let next = Login::from_tokens(
            TokenReply {
                id_token: None,
                access_token: "second".into(),
                refresh_token: None,
                expires_in: Some(3600),
            },
            Some(&login),
        )?;
        assert_eq!(next.refresh_reason(), None);
        assert_eq!(next.owner, login.owner);
        assert_eq!(next.generation, login.generation);
        assert_ne!(next.revision, login.revision);
        assert_eq!(next.refresh_token, login.refresh_token);
        Ok(())
    }

    #[test]
    fn additional_logins_preserve_the_original_owner_and_vault_format() -> Result<()> {
        // Legacy records have neither a saved grant nor a selection.
        let mut state: State = serde_json::from_value(json!({
            "owner":null,"active":null,"pending":null
        }))?;
        let first = Login::from_tokens(grant("alice", "work"), None)?;
        let second = Login::from_tokens(grant("bob", "home"), None)?;
        assert!(state.add(second.clone()).is_err());
        state.install(first.clone())?;
        assert!(state.add(first.clone()).is_err());
        state.add(second.clone())?;
        assert!(
            state
                .add(Login::from_tokens(grant("charlie", "school"), None)?)
                .is_err()
        );
        state.selected_other = true;
        let reopened: State = serde_json::from_slice(&serde_json::to_vec(&state)?)?;
        assert_eq!(reopened.owner, Some(first.owner));
        assert_eq!(reopened.active.unwrap().generation, first.generation);
        assert!(reopened.selected_other);
        assert_eq!(reopened.other.unwrap().generation, second.generation);
        Ok(())
    }

    #[test]
    fn owner_change_requires_fresh_login_not_rotation() -> Result<()> {
        let login = Login::from_tokens(grant("user", "workspace"), None)?;
        let mut state = State::default();
        state.install(login.clone())?;
        // Rotation while signed in can never switch accounts.
        for (user, workspace) in [("other", "workspace"), ("user", "other")] {
            assert!(Login::from_tokens(grant(user, workspace), Some(&login)).is_err());
            let other = Login::from_tokens(grant(user, workspace), None)?;
            assert!(state.install(other).is_err());
        }
        // After explicit logout, a fresh login rebinds to the new account.
        state.active = None;
        state.install(Login::from_tokens(grant("other", "workspace"), None)?)?;
        assert_ne!(state.active.as_ref().unwrap().generation, login.generation);
        assert_ne!(state.active.as_ref().unwrap().owner, login.owner);
        Ok(())
    }
}
