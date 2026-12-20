use crate::{reasoning::Reasoning, recovery::Guard};
use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Response, Url};
use serde_json::{Map, Value as V, json};
use std::collections::{BTreeMap, HashSet};
use std::env;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::task::JoinSet;

mod config;
pub mod elicitation;
pub(crate) use config::{validate_manifest, validate_plugins};
pub mod oauth;
mod status;
mod transport;
pub use transport::EventServer;

#[path = "../../../codex-mcp/src/mcp/tool_names.rs"]
mod tool_names;

/// A rejected or unavailable approval happens before the RPC can be sent.
/// Recovery may safely report a failed call without operator reconciliation.
#[derive(Debug)]
pub(crate) struct ApprovalMissing;

impl std::fmt::Display for ApprovalMissing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MCP call was not approved")
    }
}

/// The RPC was attempted but no valid tool result was received.
#[derive(Debug)]
pub(crate) struct UnconfirmedCall;

impl std::fmt::Display for UnconfirmedCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MCP call unconfirmed")
    }
}

const LEGACY_VERSION: &str = "2025-06-18";
const MODERN_VERSION: &str = "2026-07-28";
const FLAT_NAME_LIMIT: usize = 64;
const MAX_BODY: usize = 2 * 1024 * 1024;

/// Advertise the reserved model-supplied per-call `timeout_ms` argument
/// (stripped in `Mcp::call`) unless the tool declares its own. Guest
/// catalogs validate arguments against this schema, so it must be
/// present there as well as in direct tool definitions.
fn with_timeout_ms(mut schema: V) -> V {
    if schema["properties"].get("timeout_ms").is_none() {
        if !schema["properties"].is_object() {
            schema["properties"] = json!({});
        }
        schema["properties"]["timeout_ms"] = json!({
            "type": "integer", "minimum": 1, "maximum": 86400000,
            "description": "Optional per-call timeout in milliseconds, supplied by you. Defaults to the server tool timeout (3600s). On expiry you get a recoverable error result; the remote outcome is unknown, so verify before retrying side effects."
        });
    }
    schema
}

fn legacy_protocol(version: &str) -> bool {
    matches!(version, "2025-06-18" | "2025-03-26" | "2025-11-25")
}

pub fn endpoint(key: &str) -> Result<Url> {
    checked_url(&env::var(key).ok().context("missing endpoint")?)
}

pub(crate) fn checked_url(raw: &str) -> Result<Url> {
    let url = Url::parse(raw)?;
    ensure!(
        url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
            && (url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "[::1]")))),
        "expected HTTPS endpoint without credentials or fragment (HTTP allowed on loopback)"
    );
    Ok(url)
}

// A server may keep an SSE connection open after sending the requested result.
async fn read(
    mut response: Response,
    id: u64,
    server: &EventServer,
    gate: Option<&elicitation::Gate>,
) -> Result<V> {
    let mut forms = 0;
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
                // MCP request IDs are independent in each direction.
                if message["method"] == "elicitation/create" {
                    forms += 1;
                    ensure!(forms <= 8, "too many MCP elicitations");
                    server.respond_to_form(&message, gate).await?;
                } else if message.get("method").is_none() && message["id"] == id {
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

type Binding = (String, String);

// Normalize once across all servers and pages. Never parse a model-visible
// name to determine the destination or the raw tool name.
fn model_bindings(tools: impl IntoIterator<Item = Binding>) -> Result<BTreeMap<String, Binding>> {
    let normalized = tool_names::normalize(
        tools,
        |(server, name)| tool_names::ToolNameInput {
            server,
            environment: None,
            namespace: server,
            connector_id: None,
            callable_name: name,
            raw_name: name,
            with_prefix: true,
        },
        FLAT_NAME_LIMIT,
        |_| {},
    );
    let mut bindings = BTreeMap::new();
    for (binding, namespace, name) in normalized {
        ensure!(
            bindings
                .insert(format!("{namespace}__{name}"), binding)
                .is_none(),
            "ambiguous flattened MCP tool name"
        );
    }
    Ok(bindings)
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

struct Connection {
    plugin: Option<config::Plugin>,
    server_info: V,
    capabilities: V,
    tool_list_meta: V,
    server: EventServer,
    resources: Vec<V>,
    events: bool,
    seq: AtomicU64,
    tools: Map<String, V>,
}

impl Connection {
    fn enabled(&self) -> bool {
        self.plugin
            .as_ref()
            .is_none_or(|p| crate::extensions::mcp_active(&p.id, &p.raw))
    }

    async fn open(client: Client, config: config::Config) -> Result<Self> {
        tokio::time::timeout(config.startup, Self::discover(client, config))
            .await
            .context("MCP startup timed out")?
    }

    async fn discover(client: Client, mut config: config::Config) -> Result<Self> {
        let allow = std::mem::take(&mut config.tools);
        let events = config.events;
        let uris = std::mem::take(&mut config.resources);
        let plugin = config.plugin.take();
        let mut server = EventServer::new(client, config);
        let hello = server.handshake().await.context("handshake")?;
        let info = &hello["serverInfo"];
        let server_info = if info["name"].is_string() && info["version"].is_string() {
            info.clone()
        } else {
            V::Null
        };
        let mut connection = Self {
            plugin,
            server_info,
            capabilities: hello["capabilities"].clone(),
            tool_list_meta: V::Null,
            server,
            resources: vec![],
            events,
            seq: AtomicU64::new(2),
            tools: Map::new(),
        };
        if !uris.is_empty() {
            let mut args = json!({});
            let mut cursors = HashSet::new();
            loop {
                let page = connection.rpc("resources/list", args).await?;
                for resource in page["resources"].as_array().context("invalid resources")? {
                    if uris.iter().any(|uri| resource["uri"] == *uri) {
                        connection.resources.push(resource.clone());
                    }
                }
                ensure!(
                    serde_json::to_vec(&connection.resources)?.len() <= MAX_BODY,
                    "resources too large"
                );
                if page["nextCursor"].is_null() {
                    break;
                }
                let next = page["nextCursor"].as_str().context("invalid cursor")?;
                ensure!(
                    cursors.len() < 15 && cursors.insert(next.to_owned()),
                    "invalid resource pages"
                );
                args = json!({"cursor":next});
            }
        }
        if allow.is_empty() {
            return Ok(connection);
        }
        let allowed = allow.iter().map(String::as_str).collect();
        let mut seen_cursors = HashSet::new();
        let mut params = json!({});
        for _ in 0..16 {
            let page = connection.rpc("tools/list", params).await?;
            if seen_cursors.is_empty() {
                connection.tool_list_meta = page["_meta"].clone();
            }
            collect_tools(&mut connection.tools, &page, &allowed).context("tools/list")?;
            ensure!(
                serde_json::to_vec(&connection.tools)?.len() <= MAX_BODY,
                "catalog too large"
            );
            if page["nextCursor"].is_null() {
                return Ok(connection);
            }
            let next = page["nextCursor"].as_str().context("invalid MCP cursor")?;
            ensure!(seen_cursors.insert(next.to_owned()), "repeated MCP cursor");
            params = json!({"cursor": next});
        }
        bail!("too many MCP pages")
    }

    async fn rpc(&self, method: &str, params: V) -> Result<V> {
        // Only initialize mutates session metadata. After the handshake,
        // concurrent cells use the same client, session and request ID source.
        let id = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        self.server.clone().rpc(id, method, params).await
    }
}

#[derive(Clone)]
pub struct Mcp {
    servers: Arc<BTreeMap<String, Arc<Connection>>>,
    browser: Arc<BTreeMap<String, config::Config>>,
    model_to_raw: Arc<BTreeMap<String, Binding>>,
    // Per-turn state travels with nested dispatchers, never the shared connections.
    pub(crate) gate: Option<elicitation::Gate>,
    guard: Option<Guard>,
    reasoning: Option<Reasoning>,
}

// App-only tools must never be reachable through either model interface.
// Keep them accessible to an authorized app using the raw MCP methods.
fn model_visible(tool: &V) -> bool {
    let Some(ui) = tool["_meta"].get("ui") else {
        return true;
    };
    ui.is_object()
        && ui.get("visibility").is_none_or(|v| {
            v.as_array()
                .is_some_and(|items| items.iter().any(|item| item == "model"))
        })
}

impl Mcp {
    pub fn validate_config() -> Result<()> {
        config::load().map(|_| ())
    }

    pub(crate) fn empty() -> Self {
        Self {
            servers: Arc::default(),
            browser: Arc::default(),
            model_to_raw: Arc::default(),
            gate: None,
            guard: None,
            reasoning: None,
        }
    }

    pub(crate) fn has_model_tools(&self) -> bool {
        !self.model_to_raw.is_empty()
    }

    pub(crate) fn set_guard(&mut self, guard: Option<Guard>) {
        self.guard = guard;
    }

    pub(crate) fn set_reasoning(&mut self, reasoning: Reasoning) {
        self.reasoning = Some(reasoning);
    }

    /// Clone sharing the opened connections/catalog, without per-turn
    /// gate/guard/reasoning. Webhook progress notices use this instead
    /// of a second concurrent `Mcp::open` of the whole catalog, which
    /// collided with the turn's own connection (401s, ~30s aborts).
    pub(crate) fn progress_clone(&self) -> Self {
        Self {
            servers: self.servers.clone(),
            browser: self.browser.clone(),
            model_to_raw: self.model_to_raw.clone(),
            gate: None,
            guard: None,
            reasoning: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn shares_catalog_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.servers, &other.servers)
            && Arc::ptr_eq(&self.model_to_raw, &other.model_to_raw)
    }

    pub async fn open(client: Client) -> Result<Self> {
        Self::discover(client, None).await
    }

    pub async fn reload(&mut self, client: Client) -> Result<()> {
        // Retain the current sessions and catalog if any replacement fails.
        let next = Self::discover(client, Some(self)).await?;
        *self = next;
        Ok(())
    }

    async fn discover(client: Client, previous: Option<&Self>) -> Result<Self> {
        let mut pending = JoinSet::new();
        let mut browser = BTreeMap::new();
        for mut config in
            config::load().map_err(|_| anyhow::anyhow!("invalid MCP configuration"))?
        {
            if let Some(auth) = &config.oauth
                && auth.interactive()
            {
                browser.insert(config.name.clone(), config.clone());
                let Some(grant) = previous
                    .and_then(|m| m.servers.get(&config.name))
                    .and_then(|c| c.server.oauth.as_ref())
                    .filter(|grant| grant.matches(auth))
                else {
                    continue;
                };
                config.oauth = Some(grant.clone());
            }
            let client = client.clone();
            pending.spawn(async move {
                let name = config.name.clone();
                Connection::open(client, config)
                    .await
                    .with_context(|| format!("server {name}"))
            });
        }
        // Avoid a partial catalog. A missing server could change the mapping
        // of a colliding tool name retained in a resumed thread.
        let mut servers = BTreeMap::new();

        while let Some(result) = pending.join_next().await {
            let connection = result.map_err(|_| anyhow::anyhow!("discovery task failed"))??;
            servers.insert(connection.server.name.clone(), Arc::new(connection));
        }
        Self::catalog(servers, Arc::new(browser)).context("combined catalog")
    }

    pub async fn login(
        &mut self,
        client: Client,
        login: &oauth::Login,
        code: Option<String>,
    ) -> Result<()> {
        let config = login.finish(&client, code).await?;
        let connection = Connection::open(client, config).await?;
        let mut servers = (*self.servers).clone();
        servers.insert(login.name.clone(), Arc::new(connection));
        *self = Self::catalog(servers, self.browser.clone())?;
        Ok(())
    }

    fn catalog(
        servers: BTreeMap<String, Arc<Connection>>,
        browser: Arc<BTreeMap<String, config::Config>>,
    ) -> Result<Self> {
        let mut size = 0;
        for server in servers.values() {
            size += serde_json::to_vec(&server.tools)?.len()
                + serde_json::to_vec(&server.resources)?.len()
                + serde_json::to_vec(&(
                    &server.capabilities,
                    &server.server_info,
                    &server.tool_list_meta,
                ))?
                .len();
            ensure!(size <= MAX_BODY, "combined MCP catalog too large");
        }
        let mut model_to_raw = model_bindings(servers.iter().flat_map(|(name, connection)| {
            connection
                .tools
                .keys()
                .map(move |raw| (name.clone(), raw.clone()))
        }))?;
        // Filter after normalization to keep existing collision suffixes stable.
        model_to_raw.retain(|_, (server, raw)| model_visible(&servers[server].tools[raw]));
        Ok(Self {
            servers: Arc::new(servers),
            browser,
            model_to_raw: Arc::new(model_to_raw),
            gate: None,
            guard: None,
            reasoning: None,
        })
    }

    /// Preserve the MCP input and output schemas for guest-side validation.
    /// Do not copy server configuration, annotations or private metadata.
    pub fn guest_tools(&self) -> Vec<V> {
        self.model_to_raw
            .iter()
            .filter(|(_, (server, _))| self.servers[server].enabled())
            .map(|(name, (server, raw))| {
                let tool = &self.servers[server].tools[raw];
                let mut descriptor = json!({"name": name, "inputSchema": with_timeout_ms(tool["inputSchema"].clone())});
                for key in ["description", "outputSchema"] {
                    if let Some(value) = tool.get(key) {
                        descriptor[key] = value.clone();
                    }
                }
                descriptor
            })
            .collect()
    }

    pub fn event_servers(&self) -> Vec<EventServer> {
        self.servers
            .values()
            .filter(|s| s.events)
            .map(|s| s.server.clone())
            .collect()
    }

    pub async fn resource(&self, p: &V) -> Result<V> {
        ensure!(
            p["target"].is_null()
                && p["environmentId"].is_null()
                && p["connectorId"].is_null()
                && p["originCallId"].is_null(),
            "unsupported scope"
        );
        let server = self
            .servers
            .get(p["server"].as_str().context("missing server")?)
            .filter(|s| s.enabled())
            .context("unknown server")?;
        let uri = p["uri"].as_str().context("missing URI")?;
        ensure!(
            server.resources.iter().any(|r| r["uri"] == uri),
            "resource unavailable"
        );
        let result = tokio::time::timeout(
            server.server.tool,
            server.rpc("resources/read", json!({"uri":uri})),
        )
        .await
        .context("MCP resource read timed out")??;
        let contents = result["contents"].as_array().context("missing contents")?;
        ensure!(
            contents.iter().all(|c| c["uri"] == uri),
            "unexpected resource"
        );
        Ok(json!({"contents":contents}))
    }

    pub fn has_tool(&self, server: &str, raw: &str) -> bool {
        self.servers
            .get(server)
            .is_some_and(|s| s.enabled() && s.tools.contains_key(raw))
    }

    pub(crate) fn unique_server_for_tool(&self, raw: &str) -> Option<String> {
        let mut matches = self
            .servers
            .iter()
            .filter(|(_, server)| server.tools.contains_key(raw));
        let (name, _) = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        Some(name.clone())
    }

    pub async fn call(&mut self, server: &str, raw: &str, mut args: V) -> Result<V> {
        ensure!(
            self.has_tool(server, raw) && args.is_object(),
            "tool unavailable or invalid arguments"
        );
        let connection = self.servers.get(server).context("unknown MCP server")?;
        // Model-supplied per-call timeout: a reserved `timeout_ms` argument
        // (stripped before dispatch) unless the tool declares its own.
        // Expiry is a recoverable error result, never a turn crash; the
        // remote outcome is unknown, so verify before retrying side effects.
        let declared = connection.tools[raw]["inputSchema"]["properties"]
            .get("timeout_ms")
            .is_some();
        let mut limit = connection.server.tool;
        if !declared {
            if let Some(value) = args.as_object_mut().and_then(|o| o.remove("timeout_ms")) {
                let ms = value.as_u64().context("timeout_ms must be an integer")?;
                ensure!((1..=86_400_000).contains(&ms), "timeout_ms out of range");
                limit = std::time::Duration::from_millis(ms);
            }
        }
        elicitation::approve(self.gate.as_ref(), server, raw, &args)
            .await
            .context(ApprovalMissing)?;
        // Plugin configuration can change while the user reviews this call.
        ensure!(connection.enabled(), "MCP server disabled");
        let params = json!({"name":raw,"arguments":args});
        // A cell or child may outlive the parent's last tool-batch check.
        if let Some(guard) = &self.guard {
            guard.check()?;
        }
        let id = connection.seq.fetch_add(1, Ordering::Relaxed) + 1;
        tool_call(
            limit,
            connection
                .server
                .clone()
                .rpc_with_gate(id, "tools/call", params, self.gate.as_ref()),
        )
        .await
        .context(UnconfirmedCall)
    }
}

async fn tool_call(limit: std::time::Duration, call: impl Future<Output = Result<V>>) -> Result<V> {
    tokio::time::timeout(limit, call)
        .await
        .map_err(|_| anyhow::anyhow!("MCP tool timed out after {}ms; remote outcome unknown, verify before retrying, or retry with a larger timeout_ms", limit.as_millis()))?
}

#[tokio::test]
async fn stalled_tool_reports_unknown_outcome_without_replay() {
    let mut attempts = 0;
    let err = tool_call(std::time::Duration::from_millis(5), async {
        attempts += 1;
        std::future::pending().await
    })
    .await
    .unwrap_err();
    assert_eq!(attempts, 1);
    assert!(err.to_string().contains("remote outcome unknown"));
}

impl codex_core::RemoteTools for Mcp {
    fn prepare_sample(
        &mut self,
        prompt: &mut V,
        _progress: &codex_core::TurnProgress,
    ) -> Result<()> {
        if let Some(reasoning) = &mut self.reasoning {
            reasoning.apply(prompt, chrono::Utc::now().timestamp())?;
        }
        Ok(())
    }

    fn definitions(&self) -> Vec<V> {
        self.model_to_raw
            .iter()
            .filter(|(_, (server, _))| self.servers[server].enabled())
            .map(|(name, (server, raw))| {
                let tool = &self.servers[server].tools[raw];
                let parameters = with_timeout_ms(tool["inputSchema"].clone());
                json!({
                    "type": "function",
                    "name": name,
                    "description": tool["description"].as_str().unwrap_or_default(),
                    "parameters": parameters,
                    "strict": false,
                })
            })
            .collect()
    }

    fn server(&self, name: &str) -> Option<&str> {
        self.model_to_raw
            .get(name)
            .map(|(server, _)| server.as_str())
    }

    fn resolve(&self, name: &str) -> Option<&str> {
        self.model_to_raw.get(name).map(|(_, raw)| raw.as_str())
    }

    async fn call(&mut self, name: &str, arguments: V) -> Result<V> {
        let (server, raw) = self
            .model_to_raw
            .get(name)
            .context("unknown MCP function")?
            .clone();
        self.call(&server, &raw, arguments).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloned_dispatcher_rechecks_revision_before_allocating_an_rpc_id() -> Result<()> {
        use crate::storage::tests::{completed, messages, with_store};

        let mut remote = Mcp::empty();
        let server = EventServer::new(
            Client::new(),
            config::Config {
                startup: std::time::Duration::from_secs(30),
                tool: std::time::Duration::from_secs(300),
                headers: Default::default(),
                plugin: None,
                oauth: None,
                resources: Vec::new(),
                name: "test".into(),
                url: Url::parse("http://127.0.0.1:0")?,
                token: None,
                version: LEGACY_VERSION.into(),
                tools: vec!["write".into()],
                events: false,
                wake_on_event: false,
                subscriptions: Vec::new(),
            },
        );
        let mut tools = Map::new();
        tools.insert("write".into(), json!({}));
        remote.servers = Arc::new(BTreeMap::from([(
            "test".into(),
            Arc::new(Connection {
                plugin: None,
                capabilities: V::Null,
                server_info: V::Null,
                tool_list_meta: V::Null,
                server,
                resources: Vec::new(),
                events: false,
                seq: AtomicU64::new(2),
                tools,
            }),
        )]));
        with_store(|store, id| {
            store.create(id)?;
            remote.set_guard(Some(Guard::Ordinary(store.clone(), id, 0)));
            let mut nested = remote.clone();
            remote.set_guard(None);
            store.append(id, 0, &messages()?, &completed(1))?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            let error = runtime
                .block_on(nested.call("test", "write", json!({})))
                .unwrap_err();
            assert_eq!(error.to_string(), "stale thread");
            assert_eq!(remote.servers["test"].seq.load(Ordering::Relaxed), 2);
            Ok(())
        })
    }

    #[test]
    fn webhook_reasoning_is_local_to_the_turn() -> Result<()> {
        use codex_core::{RemoteTools, TurnProgress};

        let mut shared = Mcp::empty();
        let mut webhook = shared.clone();
        webhook.set_reasoning(Reasoning::new(Some(crate::reasoning::Effort::High), 0)?);
        let progress = TurnProgress::default();
        let mut prompt = json!({});
        shared.prepare_sample(&mut prompt, &progress)?;
        assert_eq!(prompt, json!({}));
        webhook.prepare_sample(&mut prompt, &progress)?;
        assert_eq!(prompt["reasoning"]["effort"], "high");
        Ok(())
    }

    fn legacy(tools: &Map<String, V>) -> Result<BTreeMap<String, String>> {
        let bindings = model_bindings(tools.keys().map(|name| ("remote".into(), name.clone())))?;
        Ok(bindings
            .into_iter()
            .map(|(name, (_, raw))| (name, raw))
            .collect())
    }

    #[test]
    fn duplicate_tool_names_on_colliding_servers_use_separate_destinations() -> Result<()> {
        let mut tools = [
            ("a-b".to_owned(), "read".to_owned()),
            ("a.b".to_owned(), "read".to_owned()),
        ];
        let catalog = model_bindings(tools.clone())?;
        assert_eq!(catalog.len(), 2);
        assert!(!catalog.contains_key("mcp__a_b__read"));
        assert_eq!(
            catalog.values().collect::<HashSet<_>>(),
            tools.iter().collect::<HashSet<_>>()
        );
        tools.reverse();
        assert_eq!(catalog, model_bindings(tools)?);
        Ok(())
    }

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
        let names = legacy(&tools)?;
        assert_eq!(names.len(), 1);
        assert_eq!(names["mcp__remote__echo_example"], "echo.example");
        assert_eq!(tools["echo.example"]["name"], "echo.example");
        Ok(())
    }

    #[test]
    fn app_only_tools_are_excluded_from_model_bindings() {
        assert!(model_visible(&json!({})));
        assert!(model_visible(
            &json!({"_meta":{"ui":{"visibility":["app","model"]}}})
        ));
        for ui in [
            json!({"visibility":["app"]}),
            json!({"visibility":"model"}),
            json!(null),
        ] {
            assert!(!model_visible(&json!({"_meta":{"ui":ui}})));
        }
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
        let bindings = legacy(&tools)?;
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
        assert_eq!(bindings, legacy(&tools)?);
        Ok(())
    }
}
