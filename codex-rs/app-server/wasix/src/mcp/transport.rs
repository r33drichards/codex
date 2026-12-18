use super::config::Config;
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
    client: Client,
    url: Url,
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
        let mut request = self.client.post(self.url.clone());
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

    pub(super) async fn handshake(&mut self) -> Result<()> {
        if self.version == MODERN_VERSION {
            let discovery = self.rpc(1, "server/discover", json!({})).await?;
            ensure!(
                discovery["supportedVersions"]
                    .as_array()
                    .is_some_and(|versions| versions.iter().any(|v| v == MODERN_VERSION)),
                "server does not support the configured MCP version"
            );
            return Ok(());
        }
        let init = self
            .rpc(
                1,
                "initialize",
                json!({
                    "protocolVersion": self.version,
                    "capabilities": {},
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
        Ok(())
    }

    pub(super) async fn rpc(&mut self, id: u64, method: &str, mut params: V) -> Result<V> {
        let request = self.prepare(&mut params, method).await?;
        let mut body = json!({"jsonrpc":"2.0","method":method,"params":params});
        let notify = method.starts_with("notifications/");
        if !notify {
            body["id"] = json!(id);
        }
        let response = request
            .header("Accept", "application/json, text/event-stream")
            .json(&body)
            .send()
            .await?;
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
        let mut reply = read(response, Some(id)).await?;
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
