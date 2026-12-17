use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, Url};
use serde_json::{Map, Value as V, json};
use std::collections::{BTreeMap, HashSet};
use std::env;
use std::pin::Pin;
use std::sync::Arc;

#[path = "../../../codex-mcp/src/mcp/tool_names.rs"]
mod tool_names;

const FLAT_NAME_LIMIT: usize = 64;

const MAX_BODY: usize = 2 * 1024 * 1024;

pub fn endpoint(key: &str) -> Result<Url> {
    parse_endpoint(key, &env::var(key)?)
}

pub fn parse_endpoint(key: &str, value: &str) -> Result<Url> {
    let url = Url::parse(value)?;
    ensure!(
        url.scheme() == "https"
            || (url.scheme() == "http"
                && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))),
        "{key} requires HTTPS outside loopback"
    );
    Ok(url)
}

// A server may keep an SSE connection open after sending the requested result.
pub async fn read(mut response: Response, id: Option<u64>) -> Result<V> {
    let streaming = response
        .headers()
        .get("content-type")
        .is_some_and(|v| v.as_bytes().starts_with(b"text/event-stream"));
    let mut data = Vec::new();
    let mut event = String::new();
    let mut total = 0;
    while let Some(chunk) = response.chunk().await? {
        total += chunk.len();
        ensure!(total <= MAX_BODY, "response too large");
        if !streaming {
            data.extend_from_slice(&chunk);
            continue;
        }
        for byte in chunk {
            if byte != b'\n' {
                data.push(byte);
                continue;
            }
            let line = std::str::from_utf8(&data)?.trim_end_matches('\r');
            if let Some(value) = line.strip_prefix("data:") {
                event.push_str(value.trim_start());
                event.push('\n');
            } else if line.is_empty() && !event.is_empty() {
                let message: V = serde_json::from_str(&event)?;
                if id.is_some_and(|id| message["id"] == id) {
                    return Ok(message);
                }
                event.clear();
            }
            data.clear();
        }
    }
    ensure!(!streaming, "MCP stream ended without result");
    Ok(serde_json::from_slice(&data)?)
}

// Resolve names after the last page, since matching sanitized names on
// different pages must receive different stable suffixes.
fn model_bindings(server: &'static str, tools: &Map<String, V>) -> BTreeMap<String, String> {
    tool_names::normalize(
        tools.keys().cloned(),
        |name| tool_names::ToolNameInput {
            server,
            environment: None,
            namespace: server,
            connector_id: None,
            callable_name: name,
            raw_name: name,
            with_prefix: true,
        },
        FLAT_NAME_LIMIT,
        |_| {}, // The raw catalog already has unique keys.
    )
    .into_iter()
    .map(|(raw, namespace, name)| (format!("{namespace}__{name}"), raw))
    .collect()
}

// Apply the operator's allowlist before exposing any provider's tools to the
// model or to direct WebSocket calls. Only the resulting catalog can dispatch.
pub struct Catalog {
    allowed: HashSet<String>,
    tools: Map<String, V>,
}

impl Catalog {
    fn new(allow: &str) -> Self {
        Self {
            allowed: allow
                .split(',')
                .map(|name| name.trim().to_owned())
                .collect(),
            tools: Map::new(),
        }
    }

    pub fn configured() -> Self {
        Self::new(&env::var("MCP_TOOLS").unwrap_or_default())
    }

    pub fn extend<'a>(&mut self, items: impl IntoIterator<Item = &'a V>) {
        for tool in items {
            let Some(name) = tool["name"].as_str() else {
                continue;
            };
            if !self.allowed.contains(name) || name.is_empty() || name.contains('\0') {
                continue;
            }
            let schema = &tool["inputSchema"];
            if !schema.is_object() || schema.get("type").is_some_and(|kind| kind != "object") {
                continue;
            }
            self.tools.entry(name).or_insert_with(|| tool.clone());
        }
    }
}

pub type Pending<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// The operator selects a provider at startup. Each WebSocket and scheduled
/// turn opens an independent session from the same factory.
pub trait Provider: Send + Sync {
    fn open(&self) -> Pending<'_, Mcp>;
}

pub type Source = Arc<dyn Provider>;

pub fn configured(client: Client) -> Result<Source> {
    match env::var("CODEX_MCP_PROVIDER").as_deref() {
        Err(env::VarError::NotPresent) | Ok("remote") => Ok(Arc::new(Http {
            client,
            url: endpoint("MCP_URL")?,
        })),
        Ok("quickjs") => Ok(Arc::new(crate::quickjs::Embedded::configured()?)),
        _ => bail!("CODEX_MCP_PROVIDER must be remote or quickjs"),
    }
}

pub trait Session: Send {
    fn call<'a>(&'a mut self, name: &'a str, arguments: V) -> Pending<'a, V>;
}

pub struct Mcp {
    server: &'static str,
    auth_status: &'static str,
    tools: Map<String, V>,
    model_to_raw: BTreeMap<String, String>,
    session: Box<dyn Session>,
}

impl Mcp {
    pub fn new(
        server: &'static str,
        auth_status: &'static str,
        catalog: Catalog,
        session: impl Session + 'static,
    ) -> Self {
        Self {
            server,
            auth_status,
            model_to_raw: model_bindings(server, &catalog.tools),
            tools: catalog.tools,
            session: Box::new(session),
        }
    }

    pub fn status(&self) -> V {
        json!({
            "name": self.server,
            "tools": self.tools,
            "resources": [],
            "resourceTemplates": [],
            "authStatus": self.auth_status,
        })
    }

    pub fn accepts(&self, server: &V, tool: &str) -> bool {
        server == self.server && self.tools.contains_key(tool)
    }

    pub async fn call(&mut self, name: &str, args: V) -> Result<V> {
        ensure!(
            self.tools.contains_key(name) && args.is_object(),
            "tool unavailable or invalid arguments"
        );
        self.session.call(name, args).await
    }
}

struct Http {
    client: Client,
    url: Url,
}

impl Provider for Http {
    fn open(&self) -> Pending<'_, Mcp> {
        Box::pin(HttpSession::connect(self.client.clone(), self.url.clone()))
    }
}

struct HttpSession {
    client: Client,
    url: Url,
    session: Option<String>,
    version: String,
    seq: u64,
}
impl HttpSession {
    async fn connect(client: Client, url: Url) -> Result<Mcp> {
        let mut m = Self {
            client,
            url,
            session: None,
            version: "2025-06-18".into(),
            seq: 0,
        };
        let init = m
            .rpc(
                "initialize",
                json!({
                    "protocolVersion": m.version,
                    "capabilities": {},
                    "clientInfo": {"name":"codex-mcp-wasix","version":env!("CARGO_PKG_VERSION")}
                }),
            )
            .await?;
        let version = init["protocolVersion"]
            .as_str()
            .context("protocol version missing")?;
        ensure!(
            matches!(version, "2025-06-18" | "2025-03-26" | "2025-11-25"),
            "unsupported MCP version"
        );
        m.version = version.into();
        m.rpc("notifications/initialized", json!({})).await?;
        let mut catalog = Catalog::configured();
        let mut seen_cursors = HashSet::new();
        let mut params = json!({});
        for _ in 0..16 {
            let page = m.rpc("tools/list", params).await?;
            catalog.extend(page["tools"].as_array().context("missing tools")?);
            if page["nextCursor"].is_null() {
                let auth = env::var_os("MCP_TOKEN").map_or("unsupported", |_| "bearerToken");
                return Ok(Mcp::new("remote", auth, catalog, m));
            }
            let next = page["nextCursor"].as_str().context("invalid MCP cursor")?;
            ensure!(seen_cursors.insert(next.to_owned()), "repeated MCP cursor");
            params = json!({"cursor": next});
        }
        bail!("too many MCP pages")
    }

    async fn rpc(&mut self, method: &str, params: V) -> Result<V> {
        self.seq += 1;
        let mut body = json!({"jsonrpc":"2.0","method":method,"params":params});
        let notify = method.starts_with("notifications/");
        if !notify {
            body["id"] = json!(self.seq)
        }
        let mut request = self
            .client
            .post(self.url.clone())
            .header("Accept", "application/json, text/event-stream")
            .json(&body);
        if method != "initialize" {
            request = request.header("MCP-Protocol-Version", &self.version)
        }
        if let Some(session) = &self.session {
            request = request.header("Mcp-Session-Id", session)
        }
        if let Ok(token) = env::var("MCP_TOKEN") {
            request = request.bearer_auth(token)
        }
        let response = request.send().await?;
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
        let reply = read(response, Some(self.seq)).await?;
        ensure!(
            reply["id"] == self.seq && reply["jsonrpc"] == "2.0" && reply.get("error").is_none(),
            "MCP request failed"
        );
        reply.get("result").cloned().context("no result")
    }
}

impl Session for HttpSession {
    fn call<'a>(&'a mut self, name: &'a str, arguments: V) -> Pending<'a, V> {
        Box::pin(self.rpc("tools/call", json!({"name":name,"arguments":arguments})))
    }
}

impl codex_core::RemoteTools for Mcp {
    fn server(&self) -> &str {
        self.server
    }

    fn definitions(&self) -> Vec<V> {
        self.model_to_raw
            .iter()
            .map(|(name, raw)| {
                let tool = &self.tools[raw];
                json!({
                    "type": "function",
                    "name": name,
                    "description": tool["description"].as_str().unwrap_or_default(),
                    "parameters": tool["inputSchema"],
                    "strict": false,
                })
            })
            .collect()
    }

    fn resolve(&self, name: &str) -> Option<&str> {
        self.model_to_raw.get(name).map(String::as_str)
    }

    async fn call(&mut self, name: &str, arguments: V) -> Result<V> {
        let raw = self
            .resolve(name)
            .context("unknown MCP function")?
            .to_owned();
        self.call(&raw, arguments).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Echo;

    impl Session for Echo {
        fn call<'a>(&'a mut self, name: &'a str, args: V) -> Pending<'a, V> {
            Box::pin(async move { Ok(json!([name, args])) })
        }
    }

    #[tokio::test]
    async fn model_and_direct_calls_share_one_filtered_catalog() -> Result<()> {
        use codex_core::RemoteTools;
        let mut catalog = Catalog::new("read.file");
        catalog.extend(&[
            json!({"name":"read.file","inputSchema":{"type":"object"}}),
            json!({"name":"hidden","inputSchema":{"type":"object"}}),
        ]);
        let mut mcp = Mcp::new("quickjs", "unsupported", catalog, Echo);
        assert!(mcp.accepts(&json!("quickjs"), "read.file"));
        assert!(!mcp.accepts(&json!("remote"), "read.file"));
        assert_eq!(mcp.definitions()[0]["name"], "mcp__quickjs__read_file");
        let direct = mcp.call("read.file", json!({})).await?;
        assert_eq!(direct, json!(["read.file", {}]));
        assert_eq!(
            RemoteTools::call(&mut mcp, "mcp__quickjs__read_file", json!({})).await?,
            direct
        );
        assert!(mcp.call("hidden", json!({})).await.is_err());
        assert!(
            RemoteTools::call(&mut mcp, "mcp__quickjs__hidden", json!({}))
                .await
                .is_err()
        );
        assert!(
            RemoteTools::call(&mut mcp, "mcp__remote__read_file", json!({}))
                .await
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn catalog_filters_before_normalization_and_preserves_raw_names() -> Result<()> {
        let mut catalog = Catalog::new("echo.example,broken");
        let page = json!({"tools": [
            {"name":"echo.example","inputSchema":{"type":"object"}},
            {"name":"echo-example","inputSchema":{"type":"object"}},
            {"name":"broken","inputSchema":null},
            {"description":"missing name"}
        ]});
        catalog.extend(page["tools"].as_array().context("test fixture")?);
        let names = model_bindings("remote", &catalog.tools);
        assert_eq!(names.len(), 1);
        assert_eq!(names["mcp__remote__echo_example"], "echo.example");
        assert_eq!(catalog.tools["echo.example"]["name"], "echo.example");
        let names = model_bindings("quickjs", &catalog.tools);
        assert_eq!(names["mcp__quickjs__echo_example"], "echo.example");
        Ok(())
    }

    #[test]
    fn colliding_and_long_names_are_distinct_and_stable_across_pages() -> Result<()> {
        let long_name = "long.name".repeat(16);
        let allowed = HashSet::from(["read.file", "read-file", &long_name]);
        let mut pages = [
            json!({"tools":[{"name":"read.file","inputSchema":{"type":"object"}}]}),
            json!({"tools":[
                {"name":"read-file","inputSchema":{"type":"object"}},
                {"name": long_name,"inputSchema":{"type":"object"}}
            ]}),
        ];
        let mut catalog = Catalog::new(&format!("read.file,read-file,{long_name}"));
        for page in &pages {
            catalog.extend(page["tools"].as_array().context("test fixture")?);
        }
        let bindings = model_bindings("remote", &catalog.tools);
        assert_eq!(bindings.len(), 3);
        assert!(bindings.keys().all(|name| name.len() <= FLAT_NAME_LIMIT));
        assert!(!bindings.contains_key("mcp__remote__read_file"));
        assert_eq!(
            bindings
                .values()
                .map(String::as_str)
                .collect::<HashSet<_>>(),
            allowed
        );
        pages.reverse();
        catalog.tools.clear();
        for page in &pages {
            catalog.extend(page["tools"].as_array().context("test fixture")?);
        }
        assert_eq!(bindings, model_bindings("remote", &catalog.tools));
        Ok(())
    }
}
