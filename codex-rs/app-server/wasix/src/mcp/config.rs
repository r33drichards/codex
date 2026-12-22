//! Only the deployment chooses upstreams and the credentials sent to each one.
use super::LEGACY_VERSION;
use super::MODERN_VERSION;
use super::checked_url;
use super::legacy_protocol;
use anyhow::Context;
use anyhow::Result;
use anyhow::anyhow;
use anyhow::ensure;
use reqwest::Url;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::Error;
use serde::de::MapAccess;
use serde::de::Visitor;
use serde_json::Value;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::env;
use std::fs;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    startup_timeout_sec: Option<f64>,
    tool_timeout_sec: Option<f64>,
    #[serde(default)]
    http_headers: BTreeMap<String, String>,
    #[serde(default)]
    env_http_headers: BTreeMap<String, String>,
    #[serde(rename = "type")]
    transport: Option<String>,
    url: String,
    oauth: Option<super::oauth::Settings>,
    #[serde(default)]
    resources: Vec<String>,
    #[serde(default)]
    tools: Vec<String>,
    #[serde(rename = "tokenEnv")]
    token_env: Option<String>,
    #[serde(rename = "protocolVersion")]
    protocol_version: Option<String>,
    #[serde(default)]
    events: bool,
    #[serde(default)]
    wake_on_event: bool,
    #[serde(default)]
    subscriptions: Vec<Value>,
}

// Reject duplicate names rather than silently accepting the last endpoint.
struct Entries(BTreeMap<String, Entry>);

impl<'de> Deserialize<'de> for Entries {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntriesVisitor;
        impl<'de> Visitor<'de> for EntriesVisitor {
            type Value = Entries;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object of named MCP servers")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Entries, A::Error> {
                let mut entries = BTreeMap::new();
                while let Some((name, entry)) = map.next_entry()? {
                    if entries.insert(name, entry).is_some() || entries.len() > 16 {
                        return Err(A::Error::custom("duplicate or too many servers"));
                    }
                }
                Ok(Entries(entries))
            }
        }
        deserializer.deserialize_map(EntriesVisitor)
    }
}

#[derive(Clone)]
pub(super) struct Plugin {
    pub id: String,
    pub raw: Arc<str>,
}

#[derive(Clone)]
pub(super) struct Config {
    pub startup: std::time::Duration,
    pub tool: std::time::Duration,
    pub headers: reqwest::header::HeaderMap,
    pub plugin: Option<Plugin>,
    pub name: String,
    pub url: Url,
    pub oauth: Option<super::oauth::OAuth>,
    pub resources: Vec<String>,
    pub token: Option<String>,
    pub version: String,
    pub tools: Vec<String>,
    pub events: bool,
    pub wake_on_event: bool,
    pub subscriptions: Vec<Value>,
}

pub(super) fn token(key: &str) -> Result<String> {
    let value = env::var(key).ok().context("missing MCP bearer")?;
    ensure!(
        !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()),
        "invalid MCP bearer"
    );
    for private in [
        // Never send a client credential (including a stale legacy one) upstream.
        "CODEX_JWT",
        "APP_TOKEN",
        "CODEX_HEARTBEAT_TOKEN",
        "CODEX_CHATGPT_AUTH_KEY",
        "OPENAI_API_KEY",
    ] {
        ensure!(
            !env::var(private).is_ok_and(|s| s.eq_ignore_ascii_case(&value)),
            "use a separate MCP_TOKEN for outbound MCP access"
        );
    }
    Ok(value)
}

fn named_token(key: &str) -> Result<String> {
    ensure!(
        key.strip_prefix("MCP_TOKEN_").is_some_and(|suffix| {
            !suffix.is_empty()
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        }),
        "expected MCP_TOKEN_ prefixed bearer variable"
    );
    token(key)
}

fn parse(raw: &str) -> Result<Vec<Config>> {
    ensure!(raw.len() <= 64 * 1024, "MCP_SERVERS exceeds 64 KiB");
    let Entries(entries) =
        serde_json::from_str(raw).map_err(|_| anyhow!("invalid MCP_SERVERS configuration"))?;
    convert(entries)
}

fn duration(seconds: Option<f64>, default: u64) -> Result<std::time::Duration> {
    let value = std::time::Duration::try_from_secs_f64(seconds.unwrap_or(default as f64))?;
    ensure!(
        !value.is_zero() && std::time::Instant::now().checked_add(value).is_some(),
        "invalid MCP timeout"
    );
    Ok(value)
}

fn convert(entries: BTreeMap<String, Entry>) -> Result<Vec<Config>> {
    let mut configs = Vec::new();
    let mut automatic = 0;
    for (name, entry) in entries {
        ensure!(
            matches!(
                entry.transport.as_deref(),
                None | Some("http" | "streamable_http")
            ),
            "expected streamable HTTP"
        );
        ensure!(
            !name.is_empty()
                && name.len() <= 128
                && name
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)),
            "invalid MCP server name"
        );
        ensure!(
            entry
                .tools
                .iter()
                .all(|name| !name.trim().is_empty() && !name.chars().any(char::is_control))
                && entry.tools.iter().collect::<HashSet<_>>().len() == entry.tools.len(),
            "invalid or duplicate MCP tool"
        );
        let version = entry
            .protocol_version
            .unwrap_or_else(|| LEGACY_VERSION.into());
        ensure!(
            legacy_protocol(&version) || version == MODERN_VERSION,
            "invalid MCP protocol version"
        );
        ensure!(
            !entry.wake_on_event || entry.events,
            "MCP wakes require events"
        );
        crate::events::validate(&entry.subscriptions)?;
        if entry.wake_on_event {
            automatic += entry
                .subscriptions
                .iter()
                .filter(|s| s["enabled"] != false)
                .count();
            ensure!(automatic <= 64, "too many automatic MCP subscriptions");
        }
        let bearer = if let Some(key) = entry.token_env {
            Some(named_token(&key)?)
        } else {
            None
        };
        ensure!(
            bearer.is_none() || entry.oauth.is_none(),
            "choose one auth mode"
        );
        ensure!(
            entry
                .resources
                .iter()
                .all(|uri| !uri.is_empty() && !uri.chars().any(char::is_control)),
            "invalid resource URI"
        );
        let mut headers = reqwest::header::HeaderMap::new();
        for (name, raw) in entry
            .http_headers
            .into_iter()
            .map(|(k, v)| (k, Ok(v)))
            .chain(
                entry
                    .env_http_headers
                    .into_iter()
                    .map(|(k, v)| (k, named_token(&v))),
            )
        {
            let key = reqwest::header::HeaderName::from_bytes(name.as_bytes())?;
            ensure!(
                !matches!(
                    key.as_str(),
                    "host"
                        | "content-length"
                        | "transfer-encoding"
                        | "connection"
                        | "upgrade"
                        | "proxy-authorization"
                        | "accept"
                        | "content-type"
                        | "last-event-id"
                ) && !key.as_str().starts_with("mcp-")
                    && (key != reqwest::header::AUTHORIZATION
                        || (bearer.is_none() && entry.oauth.is_none())),
                "reserved MCP header"
            );
            let mut value = reqwest::header::HeaderValue::from_str(&raw?)?;
            value.set_sensitive(true);
            ensure!(headers.insert(key, value).is_none(), "duplicate MCP header");
        }
        configs.push(Config {
            startup: duration(entry.startup_timeout_sec, 120)?,
            tool: duration(entry.tool_timeout_sec, 3600)?,
            headers,
            plugin: None,
            oauth: entry
                .oauth
                .map(|s| super::oauth::OAuth::new(s, &entry.url))
                .transpose()?,
            resources: entry.resources,
            name,
            url: checked_url(&entry.url)?,
            token: bearer,
            version,
            tools: entry.tools,
            events: entry.events,
            wake_on_event: entry.wake_on_event,
            subscriptions: entry.subscriptions,
        });
    }
    Ok(configs)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Manifest {
    mcp_servers: Entries,
}

// Plugin files cannot reference secrets from the deployment environment or
// register background listeners. Those require explicit operator configuration.
fn manifest(raw: &str) -> Result<Vec<Config>> {
    ensure!(raw.len() <= 65536, "manifest too large");
    let Manifest {
        mcp_servers: Entries(entries),
    } = serde_json::from_str(raw).map_err(|_| anyhow!("invalid plugin MCP manifest"))?;
    for entry in entries.values() {
        ensure!(
            entry.token_env.is_none()
                && entry.http_headers.is_empty()
                && entry.env_http_headers.is_empty()
                && entry.oauth.is_none()
                && !entry.events
                && !entry.wake_on_event
                && entry.subscriptions.is_empty(),
            "plugin servers cannot select credentials or events"
        );
    }
    convert(entries)
}

pub(crate) fn validate_manifest(raw: &str) -> Result<Vec<String>> {
    Ok(manifest(raw)?.into_iter().map(|cfg| cfg.name).collect())
}

pub(crate) fn validate_plugins(plugins: Vec<(String, String)>) -> Result<()> {
    combine(deployment()?, plugins).map(|_| ())
}

pub(super) fn load() -> Result<Vec<Config>> {
    combine(deployment()?, crate::extensions::mcp_manifests())
}

fn combine(mut configs: Vec<Config>, plugins: Vec<(String, String)>) -> Result<Vec<Config>> {
    let mut names: HashSet<_> = configs.iter().map(|c| c.name.clone()).collect();
    for (id, raw) in plugins {
        let plugin = Plugin {
            id,
            raw: raw.into(),
        };
        for mut cfg in manifest(&plugin.raw)? {
            ensure!(
                names.insert(cfg.name.clone()) && names.len() <= 16,
                "duplicate or too many MCP servers"
            );
            cfg.plugin = Some(plugin.clone());
            configs.push(cfg);
        }
    }
    Ok(configs)
}

fn read_file(path: &Path) -> Result<String> {
    ensure!(
        path.is_absolute() && fs::symlink_metadata(path)?.is_file(),
        "expected absolute MCP file path"
    );
    let mut text = String::new();
    fs::File::open(path)?
        .take(65537)
        .read_to_string(&mut text)?;
    ensure!(text.len() <= 65536, "MCP configuration too large");
    Ok(text)
}

fn deployment() -> Result<Vec<Config>> {
    let file = env::var_os("MCP_SERVERS_FILE");
    if env::var_os("MCP_SERVERS").is_some() || file.is_some() {
        ensure!(
            ["MCP_URL", "MCP_TOKEN", "MCP_TOOLS"]
                .iter()
                .all(|k| env::var_os(k).is_none()),
            "unset MCP_URL, MCP_TOKEN and MCP_TOOLS when using MCP_SERVERS or MCP_SERVERS_FILE"
        );
        if let Some(file) = file {
            ensure!(
                env::var_os("MCP_SERVERS").is_none(),
                "choose a single MCP configuration"
            );
            return parse(&read_file(Path::new(&file))?);
        }
        return parse(
            &env::var("MCP_SERVERS")
                .ok()
                .context("invalid MCP_SERVERS")?,
        );
    }
    if env::var_os("MCP_URL").is_none() {
        ensure!(
            env::var_os("MCP_TOKEN").is_none() && env::var_os("MCP_TOOLS").is_none(),
            "legacy MCP_TOKEN and MCP_TOOLS require MCP_URL"
        );
        return Ok(Vec::new());
    }
    Ok(vec![Config {
        startup: duration(None, 30)?,
        tool: duration(None, 300)?,
        headers: Default::default(),
        plugin: None,
        name: "remote".into(),
        oauth: None,
        resources: vec![],
        url: super::endpoint("MCP_URL")?,
        token: env::var_os("MCP_TOKEN")
            .map(|_| token("MCP_TOKEN"))
            .transpose()?,
        version: LEGACY_VERSION.into(),
        tools: env::var("MCP_TOOLS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|n| !n.is_empty())
            .map(str::to_owned)
            .collect(),
        events: false,
        wake_on_event: false,
        subscriptions: vec![],
    }])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn server_deadlines_and_headers() -> Result<()> {
        let mut configs = parse(
            r#"{"a":{"url":"https://a"},"b":{"url":"https://b","startup_timeout_sec":0.5,"tool_timeout_sec":700,"http_headers":{"X-Team":"example"}}}"#,
        )?;
        assert_eq!(configs[0].startup.as_secs(), 120);
        assert_eq!(configs[0].tool.as_secs(), 3600);
        assert!(configs[0].headers.is_empty());
        let b = configs.pop().unwrap();
        assert_eq!(b.startup.as_millis(), 500);
        assert_eq!(b.tool.as_secs(), 700);
        let server = super::super::EventServer::new(reqwest::Client::new(), b);
        let req = server
            .prepare(&mut serde_json::json!({}), "tools/call")
            .await?
            .build()?;
        assert_eq!(req.headers()["x-team"], "example");
        assert!(req.headers()["x-team"].is_sensitive());
        assert!(parse(r#"{"a":{"url":"https://a","tool_timeout_sec":0}}"#).is_err());
        assert!(parse(r#"{"a":{"url":"https://a","http_headers":{"Host":"bad"}}}"#).is_err());
        Ok(())
    }

    #[test]
    fn config_rejects_ambiguous_or_unsafe_upstreams() {
        for raw in [
            r#"{"a":{"url":"https://a"},"a":{"url":"https://b"}}"#,
            r#"{"a":{"url":"https://a","tokenEnv":"APP_TOKEN"}}"#,
            r#"{"a":{"url":"https://a","token":"raw"}}"#,
            r#"{"a":{"url":"http://remote.invalid"}}"#,
            r#"{"a":{"url":"https://user:secret@example.invalid"}}"#,
            r#"{"a":{"url":"https://a","wake_on_event":true}}"#,
            r#"{"a":{"url":"https://a","tools":["read","read"]}}"#,
            r#"{"a":{"url":"https://a","protocolVersion":"unsupported"}}"#,
        ] {
            assert!(parse(raw).is_err());
        }
    }

    #[test]
    fn plugin_servers_cannot_bypass_deployment_boundaries() -> Result<()> {
        for raw in [
            r#"{"mcpServers":{"a":{"type":"stdio","command":"echo"}}}"#,
            r#"{"mcpServers":{"a":{"type":"sse","url":"https://example.invalid"}}}"#,
            r#"{"mcpServers":{"a":{"url":"https://a","tokenEnv":"MCP_TOKEN_TEST"}}}"#,
            r#"{"mcpServers":{"a":{"url":"https://a","events":true}}}"#,
            r#"{"mcpServers":{"a":{"url":"https://a","oauth":{"tokenUrl":"https://oauth","clientId":"app"}}}}"#,
            r#"{"mcpServers":{"a":{"url":"https://a"},"a":{"url":"https://b"}}}"#,
        ] {
            assert!(validate_manifest(raw).is_err());
        }
        let raw = r#"{"mcpServers":{"docs":{"type":"http","url":"https://a","tools":["read"]}}}"#;
        let plugin = ("sample@wasix".to_owned(), raw.to_owned());
        assert_eq!(validate_manifest(raw)?, ["docs"]);
        let merged = combine(vec![], vec![plugin.clone()])?;
        assert_eq!(merged[0].plugin.as_ref().unwrap().id, "sample@wasix");
        assert_eq!(merged[0].tools, ["read"]);
        assert!(
            combine(
                parse(r#"{"docs":{"url":"https://b"}}"#)?,
                vec![plugin.clone()]
            )
            .is_err()
        );
        assert!(combine(vec![], vec![plugin.clone(), plugin]).is_err());
        Ok(())
    }

    #[test]
    fn no_implicit_access() -> Result<()> {
        assert!(parse("{}")?.is_empty());
        let configs = parse(r#"{"remote":{"url":"https://example.invalid"}}"#)?;
        assert!(configs[0].tools.is_empty());
        assert!(configs[0].token.is_none());
        assert!(!configs[0].events && !configs[0].wake_on_event);
        Ok(())
    }
}
