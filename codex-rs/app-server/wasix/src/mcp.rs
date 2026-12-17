use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, Url};
use serde_json::{Map, Value as V, json};
use std::collections::{BTreeMap, HashSet};
use std::env;

#[path = "../../../codex-mcp/src/mcp/tool_names.rs"]
mod tool_names;

const SERVER: &str = "remote";
const FLAT_NAME_LIMIT: usize = 64;

const MAX_BODY: usize = 2 * 1024 * 1024;

pub fn endpoint(key: &str) -> Result<Url> {
    let url = Url::parse(&env::var(key)?)?;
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
fn model_bindings(tools: &Map<String, V>) -> BTreeMap<String, String> {
    tool_names::normalize(
        tools.keys().cloned(),
        |name| tool_names::ToolNameInput {
            server: SERVER,
            environment: None,
            namespace: SERVER,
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

fn collect_tools(tools: &mut Map<String, V>, page: &V, allowed: &HashSet<&str>) -> Result<()> {
    for tool in page["tools"].as_array().context("missing tools")? {
        let Some(name) = tool["name"].as_str() else {
            continue;
        };
        if !allowed.contains(name) || name.is_empty() || name.contains('\0') {
            continue;
        }
        let schema = &tool["inputSchema"];
        if !schema.is_object() || schema.get("type").is_some_and(|kind| kind != "object") {
            continue;
        }
        tools.entry(name).or_insert_with(|| tool.clone());
    }
    Ok(())
}

pub struct Mcp {
    client: Client,
    url: Url,
    session: Option<String>,
    version: String,
    seq: u64,
    pub tools: Map<String, V>,
    model_to_raw: BTreeMap<String, String>,
}
impl Mcp {
    pub async fn open(client: Client) -> Result<Self> {
        let mut m = Self {
            client,
            url: endpoint("MCP_URL")?,
            session: None,
            version: "2025-06-18".into(),
            seq: 0,
            tools: Map::new(),
            model_to_raw: BTreeMap::new(),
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
        let allow = env::var("MCP_TOOLS").unwrap_or_default();
        let allowed = allow.split(',').map(str::trim).collect();
        let mut seen_cursors = HashSet::new();
        let mut params = json!({});
        for _ in 0..16 {
            let page = m.rpc("tools/list", params).await?;
            collect_tools(&mut m.tools, &page, &allowed)?;
            if page["nextCursor"].is_null() {
                m.model_to_raw = model_bindings(&m.tools);
                return Ok(m);
            }
            let next = page["nextCursor"].as_str().context("invalid MCP cursor")?;
            ensure!(seen_cursors.insert(next.to_owned()), "repeated MCP cursor");
            params = json!({"cursor": next});
        }
        bail!("too many MCP pages")
    }

    pub fn model_tools(&self) -> Vec<V> {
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

    pub async fn call_model(&mut self, name: &str, args: V) -> Result<V> {
        let raw = self
            .model_to_raw
            .get(name)
            .context("unknown MCP function")?
            .clone();
        self.call(&raw, args).await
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
    pub async fn call(&mut self, name: &str, args: V) -> Result<V> {
        ensure!(
            self.tools.contains_key(name) && args.is_object(),
            "tool unavailable or invalid arguments"
        );
        self.rpc("tools/call", json!({"name":name,"arguments":args}))
            .await
    }
}

impl codex_core::RemoteTools for Mcp {
    fn definitions(&self) -> Vec<V> {
        self.model_tools()
    }

    fn resolve(&self, name: &str) -> Option<&str> {
        self.model_to_raw.get(name).map(String::as_str)
    }

    async fn call(&mut self, name: &str, arguments: V) -> Result<V> {
        self.call_model(name, arguments).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_filters_before_normalization_and_preserves_raw_names() -> Result<()> {
        let mut tools = Map::new();
        let page = json!({"tools": [
            {"name":"echo.example","inputSchema":{"type":"object"}},
            {"name":"echo-example","inputSchema":{"type":"object"}},
            {"name":"broken","inputSchema":null},
            {"description":"missing name"}
        ]});
        let allowed = HashSet::from(["echo.example", "broken"]);
        collect_tools(&mut tools, &page, &allowed)?;
        let names = model_bindings(&tools);
        assert_eq!(names.len(), 1);
        assert_eq!(names["mcp__remote__echo_example"], "echo.example");
        assert_eq!(tools["echo.example"]["name"], "echo.example");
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
        let mut tools = Map::new();
        for page in &pages {
            collect_tools(&mut tools, page, &allowed)?;
        }
        let bindings = model_bindings(&tools);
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
        tools.clear();
        for page in &pages {
            collect_tools(&mut tools, page, &allowed)?;
        }
        assert_eq!(bindings, model_bindings(&tools));
        Ok(())
    }
}
