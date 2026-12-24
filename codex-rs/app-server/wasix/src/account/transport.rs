//! ChatGPT OAuth over the app server's non-redirecting WASIX HTTP client.
//! Keep provider bodies, decoder errors, and request details out of RPC errors.

#[path = "../../../../login/src/device_code_wire.rs"]
mod wire;

use anyhow::{Context, Result, anyhow, ensure};
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout_at};

const TOKEN_PATH: &str = "/oauth/token";
const MAX_RESPONSE_BYTES: usize = 256 * 1024;

#[derive(Clone, Copy)]
pub(super) struct Route {
    revision: uuid::Uuid,
    pub header: Option<&'static str>,
}

pub(super) struct Transport {
    http: Client,
    issuer: String,
    responses: Url,
    route: tokio::sync::Mutex<Option<Route>>,
}

pub(super) struct Challenge {
    pub verification_url: String,
    pub user_code: String,
    device_auth_id: String,
    interval: Duration,
    deadline: Instant,
}

#[derive(Deserialize)]
pub(super) struct TokenReply {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub id_token: Option<String>,
    pub expires_in: Option<u64>,
}

pub(super) enum RefreshError {
    Invalid,
    Transient,
}

impl Transport {
    pub(super) fn new(http: Client) -> Result<Self> {
        let (issuer, model) = if !super::LOOPBACK_ONLY {
            ensure!(
                std::env::var_os("CODEX_TEST_CHATGPT_ORIGIN").is_none(),
                "ChatGPT endpoint overrides are disabled"
            );
            (
                "https://auth.openai.com".to_owned(),
                "https://chatgpt.com".to_owned(),
            )
        } else {
            // A test build must never fall back to production or take a remote origin.
            let addr = std::env::var("CODEX_TEST_CHATGPT_ORIGIN")
                .ok()
                .and_then(|s| {
                    s.strip_prefix("http://")?
                        .parse::<std::net::SocketAddrV4>()
                        .ok()
                })
                .filter(|a| *a.ip() == std::net::Ipv4Addr::LOCALHOST && a.port() != 0)
                .ok_or_else(|| {
                    anyhow!("Set CODEX_TEST_CHATGPT_ORIGIN to http://127.0.0.1:<port>")
                })?;
            let origin = format!("http://{addr}");
            (origin.clone(), origin)
        };
        let responses = Url::parse(&format!("{model}/backend-api/codex/responses"))?;
        Ok(Self {
            http,
            issuer,
            responses,
            route: Default::default(),
        })
    }

    // Cache only the selected route. Each grant (including a rotation by a
    // different replica) gets a new revision, and a restart clears the cache.
    // A 401 lets the caller recover once via the serialized refresh path.
    pub(super) async fn route(&self, login: &super::Login) -> Result<Option<Route>> {
        let mut cached = self.route.lock().await;
        if cached.is_some_and(|r| r.revision == login.revision) {
            return Ok(*cached);
        }
        let request = self
            .http
            .get(self.responses.join("/backend-api/wham/accounts/check")?)
            .bearer_auth(&login.access_token)
            .header("ChatGPT-Account-ID", &login.account_id)
            .timeout(Duration::from_secs(60));
        let response = send(request).await?;
        if response.status() == StatusCode::UNAUTHORIZED {
            return Ok(None);
        }
        let body = success(response).await?;
        let header = super::routing::resolve(&body, &login.account_id)?;
        *cached = Some(Route {
            revision: login.revision,
            header,
        });
        Ok(*cached)
    }

    pub(super) fn responses_url(&self) -> Url {
        self.responses.clone()
    }

    fn post(&self, path: &str) -> RequestBuilder {
        self.http
            .post(format!("{}{path}", self.issuer))
            .timeout(Duration::from_secs(120))
    }

    pub(super) async fn start(&self) -> Result<Challenge> {
        let request = self.post(wire::USER_CODE_PATH).json(&wire::UserCodeReq {
            client_id: wire::CLIENT_ID,
        });
        let reply: wire::UserCodeResp = success(send(request).await?).await?;
        ensure!(
            !reply.device_auth_id.trim().is_empty()
                && !reply.user_code.trim().is_empty()
                && !reply.user_code.chars().any(char::is_control),
            "Invalid ChatGPT device code"
        );
        Ok(Challenge {
            verification_url: format!("{}{}", self.issuer, wire::VERIFICATION_PATH),
            user_code: reply.user_code,
            device_auth_id: reply.device_auth_id,
            // Missing or zero intervals must not cause a busy loop on a shared server.
            interval: Duration::from_secs(reply.interval.clamp(1, wire::POLL_TIMEOUT.as_secs())),
            deadline: Instant::now() + wire::POLL_TIMEOUT,
        })
    }

    async fn poll<F: Future<Output = Result<()>> + Send>(
        &self,
        challenge: &Challenge,
        check_pending: impl Fn() -> F,
    ) -> Result<wire::CodeSuccessResp> {
        let body = wire::TokenPollReq {
            device_auth_id: &challenge.device_auth_id,
            user_code: &challenge.user_code,
        };
        loop {
            check_pending().await?;
            let response = send(self.post(wire::TOKEN_POLL_PATH).json(&body)).await?;
            if !wire::poll_pending(response.status().as_u16()) {
                let code = success(response).await?;
                check_pending().await?;
                return Ok(code);
            }
            drop(response);
            sleep(challenge.interval).await;
        }
    }

    pub(super) async fn complete<F: Future<Output = Result<()>> + Send>(
        &self,
        challenge: Challenge,
        check_pending: impl Fn() -> F,
    ) -> Result<TokenReply> {
        let code = timeout_at(challenge.deadline, self.poll(&challenge, check_pending))
            .await
            .map_err(|_| anyhow!("ChatGPT device code expired"))?
            .map_err(|e| e.context("device code approval"))?;
        ensure!(
            !code.authorization_code.is_empty()
                && !code.code_challenge.is_empty()
                && !code.code_verifier.is_empty(),
            "Invalid ChatGPT device authorization"
        );
        let redirect_uri = format!("{}{}", self.issuer, wire::CALLBACK_PATH);
        let request = self.post(TOKEN_PATH).form(&[
            ("grant_type", "authorization_code"),
            ("client_id", wire::CLIENT_ID),
            ("code", &code.authorization_code),
            ("redirect_uri", &redirect_uri),
            ("code_verifier", &code.code_verifier),
        ]);
        success(send(request).await?)
            .await
            .context("token exchange")
    }

    pub(super) async fn refresh(
        &self,
        refresh_token: &str,
        reason: &str,
    ) -> Result<TokenReply, RefreshError> {
        let request = self.post(TOKEN_PATH).json(&json!({
            "grant_type": "refresh_token",
            "client_id": wire::CLIENT_ID,
            "refresh_token": refresh_token,
            "refresh_reason": reason,
        }));
        let response = send(request).await.map_err(|_| RefreshError::Transient)?;
        let status = response.status();
        if status.is_success() {
            return read_json(response)
                .await
                .map_err(|_| RefreshError::Transient);
        }
        if status == StatusCode::UNAUTHORIZED {
            return Err(RefreshError::Invalid);
        }
        let body: Value = read_json(response)
            .await
            .map_err(|_| RefreshError::Transient)?;
        Err(refresh_rejection(status, &body))
    }

    pub(super) async fn revoke(&self, refresh_token: &str) {
        let _ = self
            .post("/oauth/revoke")
            .timeout(Duration::from_secs(60))
            .json(&json!({
                "token": refresh_token,
                "token_type_hint": "refresh_token",
                "client_id": wire::CLIENT_ID,
            }))
            .send()
            .await;
    }
}

// Match native login's distinction between permanent grant failures and
// transport, rate-limit, or issuer errors for which the grant should be kept.
fn refresh_rejection(status: StatusCode, body: &Value) -> RefreshError {
    let code = body["error"]
        .as_str()
        .or_else(|| body["error"]["code"].as_str())
        .or_else(|| body["code"].as_str())
        .unwrap_or_default();
    match code.to_ascii_lowercase().as_str() {
        "invalid_grant" if status == StatusCode::BAD_REQUEST => RefreshError::Invalid,
        "refresh_token_expired" | "refresh_token_reused" | "refresh_token_invalidated" => {
            RefreshError::Invalid
        }
        _ => RefreshError::Transient,
    }
}

async fn send(request: RequestBuilder) -> Result<Response> {
    request
        .send()
        .await
        .map_err(|_| anyhow!("ChatGPT authorization request failed"))
}

async fn success<T: DeserializeOwned>(response: Response) -> Result<T> {
    ensure!(
        response.status().is_success(),
        "ChatGPT authorization failed ({})",
        response.status()
    );
    read_json(response).await
}

async fn read_json<T: DeserializeOwned>(mut response: Response) -> Result<T> {
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| anyhow!("ChatGPT response interrupted"))?
    {
        ensure!(
            chunk.len() <= MAX_RESPONSE_BYTES - body.len(),
            "ChatGPT authorization response too large"
        );
        body.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&body).map_err(|_| anyhow!("Invalid ChatGPT authorization response"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_permanent_refresh_failures_remove_the_session() {
        for body in [
            json!({"error":"invalid_grant"}),
            json!({"error":{"code":"refresh_token_reused"}}),
            json!({"code":"refresh_token_expired"}),
        ] {
            assert!(matches!(
                refresh_rejection(StatusCode::BAD_REQUEST, &body),
                RefreshError::Invalid
            ));
        }
        for status in [StatusCode::TOO_MANY_REQUESTS, StatusCode::BAD_GATEWAY] {
            assert!(matches!(
                refresh_rejection(status, &json!({"error":"invalid_grant"})),
                RefreshError::Transient
            ));
        }
    }
}
