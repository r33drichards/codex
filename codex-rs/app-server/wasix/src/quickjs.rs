//! The UniFFI runtime owns one thread-confined QuickJS worker per session.
//! Its async methods yield while synchronous JavaScript and MCP calls execute.
use crate::mcp::{Catalog, Mcp, Pending, Provider, Session, parse_endpoint};
use anyhow::{Result, anyhow, bail};
use mcp_js_uniffi::{EmbeddedRuntime, QuickJsConfig};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Duration};
use tokio::time::timeout;

const WORKER_TIMEOUT: Duration = Duration::from_secs(90);

pub struct Embedded {
    config: QuickJsConfig,
}

fn setting(key: &str) -> Result<Option<String>> {
    match env::var(key) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => bail!("{key} requires UTF-8"),
    }
}

// Apply the app's endpoint policy before handing credentials to the runtime.
// The runtime validates the full configuration, including names and grants.
fn check_endpoints(servers: &str) -> Result<()> {
    #[derive(Deserialize)]
    struct Endpoint {
        url: String,
    }
    let endpoints: Vec<Endpoint> = serde_json::from_str(servers)
        .map_err(|_| anyhow!("invalid MCP_JS_SERVERS configuration"))?;
    for endpoint in endpoints {
        parse_endpoint("MCP_JS_SERVERS", &endpoint.url)?;
    }
    Ok(())
}

impl Embedded {
    pub fn configured() -> Result<Self> {
        // The app's /data volume and credentials belong to Codex. Only
        // explicitly configured guest capabilities cross this boundary.
        let servers = setting("MCP_JS_SERVERS")?;
        servers.as_deref().map(check_endpoints).transpose()?;
        Ok(Self {
            config: QuickJsConfig {
                policy: setting("MCP_JS_POLICY")?,
                servers,
                init_script: setting("MCP_JS_INIT_SCRIPT")?,
                pre_run_script: setting("MCP_JS_PRE_RUN_SCRIPT")?,
            },
        })
    }
}

impl Provider for Embedded {
    fn open(&self) -> Pending<'_, Mcp> {
        Box::pin(async move {
            let config = self.config.clone();
            let initialize = tokio::task::spawn_blocking(move || EmbeddedRuntime::quickjs(config));
            let runtime = timeout(WORKER_TIMEOUT, initialize)
                .await??
                .map_err(|_| anyhow!("QuickJS initialization failed"))?;
            let tools = timeout(WORKER_TIMEOUT, runtime.list_tools_async())
                .await?
                .map_err(|_| anyhow!("QuickJS discovery failed"))?;
            let mut catalog = Catalog::configured();
            for tool in tools {
                let schema: Value = serde_json::from_str(&tool.input_schema_json)?;
                let mut descriptor = json!({"name":tool.name, "inputSchema":schema});
                if let Some(description) = tool.description {
                    descriptor["description"] = Value::String(description);
                }
                catalog.extend([&descriptor]);
            }
            Ok(Mcp::new(
                "quickjs",
                "unsupported",
                catalog,
                QuickJsSession(runtime),
            ))
        })
    }
}

struct QuickJsSession(Arc<EmbeddedRuntime>);

impl Session for QuickJsSession {
    fn call<'a>(&'a mut self, name: &'a str, arguments: Value) -> Pending<'a, Value> {
        Box::pin(async move {
            let call = self
                .0
                .call_tool_async(name.to_owned(), arguments.to_string());
            let result = timeout(WORKER_TIMEOUT, call)
                .await?
                .map_err(|_| anyhow!("QuickJS tool call failed"))?;
            Ok(serde_json::from_str(&result)?)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_downstream_endpoint_requires_https_outside_loopback() -> Result<()> {
        check_endpoints(r#"[{"url":"https://tools.example/mcp"},{"url":"http://127.0.0.1/mcp"}]"#)?;
        assert!(
            check_endpoints(
                r#"[{"url":"http://localhost/mcp"},{"url":"http://tools.example/mcp"}]"#
            )
            .is_err()
        );
        assert!(check_endpoints(r#"[{"name":"missing-url"}]"#).is_err());
        Ok(())
    }
}
