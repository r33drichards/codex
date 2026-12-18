//! Only the deployment chooses upstreams and the credentials sent to each one.
use super::{LEGACY_VERSION, MODERN_VERSION, checked_url, legacy_protocol};
use anyhow::{Context, Result, anyhow, ensure};
use reqwest::Url;
use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::env;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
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

pub(super) struct Config {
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

fn parse(raw: &str) -> Result<Vec<Config>> {
    ensure!(raw.len() <= 64 * 1024, "MCP_SERVERS exceeds 64 KiB");
    let Entries(entries) =
        serde_json::from_str(raw).map_err(|_| anyhow!("invalid MCP_SERVERS configuration"))?;
    let mut configs = Vec::new();
    let mut automatic = 0;
    for (name, entry) in entries {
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
            ensure!(
                key.strip_prefix("MCP_TOKEN_").is_some_and(|suffix| {
                    !suffix.is_empty()
                        && suffix
                            .bytes()
                            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                }),
                "expected MCP_TOKEN_ prefixed bearer variable"
            );
            Some(token(&key)?)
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
        configs.push(Config {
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

pub(super) fn load() -> Result<Vec<Config>> {
    if env::var_os("MCP_SERVERS").is_some() {
        ensure!(
            ["MCP_URL", "MCP_TOKEN", "MCP_TOOLS"]
                .iter()
                .all(|k| env::var_os(k).is_none()),
            "unset MCP_URL, MCP_TOKEN and MCP_TOOLS when using MCP_SERVERS"
        );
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
    fn no_implicit_access() -> Result<()> {
        assert!(parse("{}")?.is_empty());
        let configs = parse(r#"{"remote":{"url":"https://example.invalid"}}"#)?;
        assert!(configs[0].tools.is_empty());
        assert!(configs[0].token.is_none());
        assert!(!configs[0].events && !configs[0].wake_on_event);
        Ok(())
    }
}
