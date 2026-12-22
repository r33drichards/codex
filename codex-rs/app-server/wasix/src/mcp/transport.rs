use super::config::Config;
use super::elicitation::{Gate, elicitation_enabled};
use super::{MODERN_VERSION, legacy_protocol, read};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::{Client, RequestBuilder, Url};
use serde_json::{Value as V, json};

/// The socket's event streams share the exact MCP session used for its tools.
#[derive(Clone)]
pub struct EventServer {
    pub name: String,
    pub wake_on_event: bool,
    pub subscriptions: Vec<V>,
    pub(crate) startup: std::time::Duration,
    pub(super) tool: std::time::Duration,
    headers: reqwest::header::HeaderMap,
    client: Client,
    pub(super) url: Url,
    token: Option<String>,
    pub(super) oauth: Option<super::oauth::OAuth>,
    version: String,
    session: Option<String>,
}

fn client_info() -> V {
    json!({"name":"codex-mcp-wasix","version":env!("CARGO_PKG_VERSION")})
}

// Mirror the native Streamable HTTP adapter's SEP-2243 name encoding.
fn name_header(name: &str) -> String {
    if name.trim() != name
        || name.bytes().any(|b| !(0x20..=0x7e).contains(&b))
        || (name.starts_with("=?base64?") && name.ends_with("?="))
    {
        format!("=?base64?{}?=", STANDARD.encode(name))
    } else {
        name.to_owned()
    }
}

impl EventServer {
    pub(super) fn new(client: Client, config: Config) -> Self {
        Self {
            name: config.name,
            startup: config.startup,
            tool: config.tool,
            headers: config.headers,
            wake_on_event: config.wake_on_event,
            subscriptions: config.subscriptions,
            client,
            url: config.url,
            token: config.token,
            oauth: config.oauth,
            version: config.version,
            session: None,
        }
    }

    pub(super) fn authenticated(&self) -> bool {
        self.token.is_some()
    }

    pub async fn prepare(&self, params: &mut V, method: &str) -> Result<RequestBuilder> {
        let mut request = self
            .client
            .post(self.url.clone())
            .headers(self.headers.clone());
        if method != "initialize" {
            request = request.header("MCP-Protocol-Version", &self.version);
        }
        if let Some(session) = &self.session {
            request = request.header("Mcp-Session-Id", session);
        }
        if let Some(oauth) = &self.oauth {
            request = request.bearer_auth(oauth.bearer(&self.client).await?);
        }
        if let Some(token) = &self.token {
            request = request.bearer_auth(token);
        }
        if self.version == MODERN_VERSION {
            request = request.header("Mcp-Method", method);
            if let Some(name) = params["name"].as_str() {
                request = request.header("Mcp-Name", name_header(name));
            }
            ensure!(
                params.is_object() && (params["_meta"].is_object() || params["_meta"].is_null()),
                "expected object params"
            );
            let meta = &mut params["_meta"];
            meta["io.modelcontextprotocol/protocolVersion"] = json!(MODERN_VERSION);
            meta["io.modelcontextprotocol/clientInfo"] = client_info();
            meta["io.modelcontextprotocol/clientCapabilities"] = json!({});
        }
        Ok(request)
    }

    pub(super) async fn handshake(&mut self) -> Result<V> {
        if self.version == MODERN_VERSION {
            let discovery = self.rpc(1, "server/discover", json!({})).await?;
            ensure!(
                discovery["supportedVersions"]
                    .as_array()
                    .is_some_and(|versions| versions.iter().any(|v| v == MODERN_VERSION)),
                "server does not support the configured MCP version"
            );
            return Ok(discovery);
        }
        let init = self
            .rpc(
                1,
                "initialize",
                json!({
                    "protocolVersion": self.version,
                    "capabilities": if elicitation_enabled() { json!({"elicitation":{"form":{}}}) } else { json!({}) },
                    "clientInfo": client_info()
                }),
            )
            .await?;
        let version = init["protocolVersion"]
            .as_str()
            .context("protocol version missing")?;
        ensure!(legacy_protocol(version), "unsupported MCP version");
        self.version = version.into();
        self.rpc(2, "notifications/initialized", json!({})).await?;
        Ok(init)
    }

    pub(super) async fn rpc(&mut self, id: u64, method: &str, params: V) -> Result<V> {
        self.rpc_with_gate(id, method, params, None)
            .await
            .with_context(|| method.to_owned())
    }

    pub(super) async fn respond_to_form(&self, message: &V, gate: Option<&Gate>) -> Result<()> {
        ensure!(
            elicitation_enabled()
                && self.version != MODERN_VERSION
                && message["jsonrpc"] == "2.0"
                && (message["id"].is_i64() || message["id"].is_string()),
            "unexpected MCP server request"
        );
        let result = match gate {
            Some(gate) => gate
                .elicit(&self.name, &message["params"])
                .await
                .unwrap_or_else(|_| json!({"action":"cancel"})),
            None => json!({"action":"cancel"}),
        };
        let response = self
            .prepare(&mut V::Null, "elicitation/create")
            .await?
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":message["id"],"result":result}))
            .timeout(self.tool)
            .send()
            .await?;
        ensure!(response.status().is_success(), "MCP form response failed");
        Ok(())
    }

    pub(super) async fn rpc_with_gate(
        &mut self,
        id: u64,
        method: &str,
        mut params: V,
        gate: Option<&Gate>,
    ) -> Result<V> {
        // Discovery errors reach clients. Keep credentials, URLs and raw
        // upstream error messages out of the reported chain.
        let request = self
            .prepare(&mut params, method)
            .await
            .map_err(|_| anyhow::anyhow!("MCP request preparation or authentication failed"))?;
        let mut body = json!({"jsonrpc":"2.0","method":method,"params":params});
        let notify = method.starts_with("notifications/");
        if !notify {
            body["id"] = json!(id);
        }
        let response = request
            .header("Accept", "application/json, text/event-stream")
            .json(&body)
            .send()
            .await
            .map_err(reqwest::Error::without_url)?;
        ensure!(
            response.status().is_success(),
            "MCP HTTP error {}",
            response.status()
        );
        if method == "initialize" {
            self.session = response
                .headers()
                .get("Mcp-Session-Id")
                .map(|x| x.to_str().map(String::from))
                .transpose()?;
        }
        if notify {
            return Ok(V::Null);
        }
        let mut reply = read(response, id, self, gate).await.map_err(|e| {
            match e.downcast::<reqwest::Error>() {
                Ok(e) => anyhow::Error::new(e.without_url()),
                Err(e) => e,
            }
        })?;
        if let Some(code) = reply["error"]["code"].as_i64() {
            anyhow::bail!("MCP JSON-RPC error {code}");
        }
        ensure!(
            reply["id"] == id && reply["jsonrpc"] == "2.0" && reply.get("error").is_none(),
            "MCP request failed"
        );
        let result = reply.get_mut("result").context("no result")?.take();
        ensure!(
            self.version != MODERN_VERSION || result["resultType"] == "complete",
            "unsupported MCP result"
        );
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn header_encoding_matches_native_client() {
        assert_eq!(name_header("issue.changed"), "issue.changed");
        assert_eq!(name_header("é"), "=?base64?w6k=?=");
        assert!(name_header("a\nb").starts_with("=?base64?"));
    }
}
