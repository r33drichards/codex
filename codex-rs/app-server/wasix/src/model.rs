//! Server-selected model and credentials, shared by interactive and scheduled turns.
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

    pub async fn client(&self) -> Result<ModelClient> {
        let transport: Box<dyn ResponsesTransport> = if let Some(account) = &self.account {
            Box::new(account.session().await?)
        } else {
            let key = env::var("OPENAI_API_KEY")?;
            ensure!(
                !self.model.is_empty() && !key.is_empty(),
                "model not configured"
            );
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
            model: self.model.clone(),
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
