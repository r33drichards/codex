//! Server-selected model and credentials, shared by interactive and scheduled turns.
//! Muse: per-thread model switching (thread/settings/update v2) selects
//! among the configured model plus CODEX_AVAILABLE_MODELS; credentials and
//! endpoint stay deployment-wide.
use crate::{account::Account, mcp};
use anyhow::{Result, ensure};
use codex_core::{ModelClient, ResponseFuture, ResponsesTransport};
use reqwest::{Client, Url};
use serde_json::Value;
use std::{env, sync::Arc};

#[derive(Clone)]
pub struct Provider {
    pub http: Client,
    pub account: Option<Arc<Account>>,
    pub model: String,
}

/// Configured model first, then CODEX_AVAILABLE_MODELS entries in order,
/// trimmed and deduplicated. Empty entries are dropped, so an unset
/// configured model with no extras yields an empty list.
pub(crate) fn parse_available(configured: &str, extra: Option<&str>) -> Vec<String> {
    let mut models: Vec<String> = Vec::new();
    for candidate in std::iter::once(configured)
        .chain(extra.into_iter().flat_map(|list| list.split(',')))
    {
        let candidate = candidate.trim();
        if !candidate.is_empty() && !models.iter().any(|model| model == candidate) {
            models.push(candidate.to_owned());
        }
    }
    models
}

impl Provider {
    pub fn new(http: Client) -> Result<Self> {
        let model = env::var("OPENAI_MODEL").unwrap_or_default();
        let account = Account::configured(&model)?.map(Arc::new);
        Ok(Self {
            http,
            account,
            model,
        })
    }

    /// Models a thread may select: OPENAI_MODEL (the default) plus the
    /// comma-separated CODEX_AVAILABLE_MODELS allowlist.
    pub fn available_models(&self) -> Vec<String> {
        parse_available(
            &self.model,
            env::var("CODEX_AVAILABLE_MODELS").ok().as_deref(),
        )
    }

    // Default-model client; per-thread callers use client_for.
    #[allow(dead_code)]
    pub async fn client(&self) -> Result<ModelClient> {
        self.client_for(&self.model).await
    }

    pub async fn client_for(&self, model: &str) -> Result<ModelClient> {
        let transport: Box<dyn ResponsesTransport> = if let Some(account) = &self.account {
            ensure!(!model.is_empty(), "model not configured");
            Box::new(account.session().await?)
        } else {
            let key = env::var("OPENAI_API_KEY")?;
            ensure!(!model.is_empty() && !key.is_empty(), "model not configured");
            let endpoint = if env::var_os("RESPONSES_URL").is_some() {
                mcp::endpoint("RESPONSES_URL")?
            } else {
                "https://api.openai.com/v1/responses".parse()?
            };
            Box::new(ApiKey {
                http: self.http.clone(),
                key,
                endpoint,
            })
        };
        Ok(ModelClient {
            model: model.to_owned(),
            transport,
        })
    }
}

struct ApiKey {
    http: Client,
    key: String,
    endpoint: Url,
}

impl ResponsesTransport for ApiKey {
    fn send(&self, _thread_id: codex_protocol::ThreadId, prompt: Value) -> ResponseFuture<'_> {
        Box::pin(async move {
            Ok(self
                .http
                .post(self.endpoint.clone())
                .bearer_auth(&self.key)
                .json(&prompt)
                .send()
                .await?)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn available_models_trim_dedupe_and_keep_configured_first() {
        assert_eq!(parse_available("m", None), vec!["m"]);
        assert_eq!(
            parse_available("m", Some(" a, b ,a,, m ,c")),
            vec!["m", "a", "b", "c"]
        );
        assert_eq!(parse_available("", Some("a,b")), vec!["a", "b"]);
        assert!(parse_available("", None).is_empty());
        assert!(parse_available(" ", Some(" , ")).is_empty());
    }
}
