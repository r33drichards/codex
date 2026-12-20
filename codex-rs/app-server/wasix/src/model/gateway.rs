//! One editable Responses gateway per deployment. Match the complete URL and
//! environment key pair before looking up a credential, including on reload.
use super::Provider;
use anyhow::{Context, Result, ensure};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    env,
    fs::File,
    io::{ErrorKind, Read},
    path::PathBuf,
    sync::Arc,
};

const FILE: &str = "codex-provider-v1.json";

#[derive(Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Route {
    base_url: String,
    env_key: String,
}

impl Route {
    fn endpoint(&self) -> Result<Url> {
        let mut url = crate::mcp::checked_url(&self.base_url)?;
        ensure!(
            url.query().is_none() && self.base_url.len() <= 2048,
            "invalid base URL"
        );
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("bad URL"))?
            .pop_if_empty()
            .push("responses");
        Ok(url)
    }

    fn key(&self) -> Result<String> {
        env::var(&self.env_key)
            .ok()
            .filter(|s| !s.is_empty())
            .context("gateway key unavailable")
    }
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Gateway {
    name: Option<String>,
    route: Option<Route>,
}

impl Gateway {
    fn validate(&self, routes: &[Route]) -> Result<()> {
        if let Some(name) = &self.name {
            ensure!(
                !name.trim().is_empty() && name.len() <= 128 && !name.chars().any(char::is_control),
                "invalid name"
            );
        }
        if let Some(route) = &self.route {
            ensure!(routes.contains(route), "gateway not allowed");
            route.endpoint()?;
            route.key()?;
        }
        Ok(())
    }

    pub(super) fn credentials(&self) -> Result<Option<(Url, String)>> {
        self.route
            .as_ref()
            .map(|route| Ok((route.endpoint()?, route.key()?)))
            .transpose()
    }

    fn edit(&mut self, params: &Value, routes: &[Route]) -> Result<()> {
        let settings = params["settings"]
            .as_object()
            .context("expected settings")?;
        ensure!(
            params.as_object().is_some_and(|p| p.len() == 1)
                && settings.keys().all(|k| matches!(
                    k.as_str(),
                    "type" | "providerId" | "name" | "baseUrl" | "envKey"
                ))
                && settings.get("type") == Some(&json!("customGateway"))
                && settings.get("providerId") == Some(&json!("openai")),
            "invalid provider patch"
        );
        if let Some(name) = settings.get("name") {
            self.name = Some(name.as_str().context("invalid name")?.to_owned());
        }
        match (settings.get("baseUrl"), settings.get("envKey")) {
            (Some(Value::Null), Some(Value::Null)) => self.route = None,
            (None, None) => {}
            (base, key) => {
                let old = self.route.as_ref();
                let value = |field: Option<&Value>, previous: Option<&String>| -> Result<String> {
                    match field {
                        Some(v) => Ok(v.as_str().context("invalid route")?.to_owned()),
                        None => previous.cloned().context("incomplete route"),
                    }
                };
                self.route = Some(Route {
                    base_url: value(base, old.map(|r| &r.base_url))?,
                    env_key: value(key, old.map(|r| &r.env_key))?,
                });
            }
        }
        self.validate(routes)
    }

    fn summary(&self, editable: bool) -> Value {
        let custom = self.route.is_some() || env::var_os("RESPONSES_URL").is_some();
        let settings = if let Some(route) = &self.route {
            json!({"type":"customGateway","auth":{"mode":"environmentVariable","envKey":route.env_key}})
        } else if custom || editable {
            json!({"type":"customGateway","auth":{"mode":"externallyConfigured","envKey":null}})
        } else {
            json!({"type":"openai"})
        };
        json!({"id":"openai","name":self.name.as_deref().unwrap_or(if custom {"Responses gateway"} else {"OpenAI"}),
            "settings":settings,"canEdit":editable,"baseUrl":self.route.as_ref().map(|r| &r.base_url)})
    }
}

struct Config {
    path: PathBuf,
    routes: Vec<Route>,
}

impl Config {
    fn load(&self) -> Result<Gateway> {
        let file = match File::open(&self.path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Gateway::default()),
            Err(e) => return Err(e.into()),
        };
        let mut bytes = vec![];
        file.take(16385).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 16384, "oversized gateway config");
        let gateway: Gateway = serde_json::from_slice(&bytes)?;
        gateway.validate(&self.routes)?;
        Ok(gateway)
    }
}

impl Provider {
    fn config(&self) -> Result<Option<Config>> {
        let Some(raw) = env::var_os("CODEX_PROVIDER_GATEWAYS") else {
            return Ok(None);
        };
        ensure!(
            self.account.is_none() && env::var("CODEX_CONFIG_WRITES").as_deref() == Ok("1"),
            "gateway editing requires API key mode and CODEX_CONFIG_WRITES=1"
        );
        let path = PathBuf::from(
            env::var_os("CODEX_STATE_DIR").context("gateway editing requires storage")?,
        )
        .join(FILE);
        let routes: Vec<Route> =
            serde_json::from_str(raw.to_str().context("invalid gateway list")?)?;
        ensure!((1..=32).contains(&routes.len()), "expected 1–32 gateways");
        for route in &routes {
            route.endpoint()?;
            ensure!(
                !route.env_key.is_empty()
                    && route.env_key.len() <= 128
                    && route
                        .env_key
                        .bytes()
                        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_'),
                "invalid envKey"
            );
        }
        Ok(Some(Config { path, routes }))
    }

    // Pin the route for the entire turn, including its recovery checkpoint
    // and subagents. A config write affects subsequent turn admissions.
    pub(crate) fn for_turn(&self) -> Result<Self> {
        let mut provider = self.clone();
        provider.gateway = self.config()?.map(|c| c.load().map(Arc::new)).transpose()?;
        Ok(provider)
    }

    pub(crate) fn routing_fingerprint(&self) -> String {
        self.gateway
            .as_ref()
            .and_then(|g| g.route.as_ref())
            .map(|route| json!(route).to_string())
            .unwrap_or_default()
    }

    pub(crate) fn provider_list(&self) -> Result<Value> {
        let config = self.config()?;
        let gateway = config
            .as_ref()
            .map(Config::load)
            .transpose()?
            .unwrap_or_default();
        Ok(
            json!({"data":[gateway.summary(config.is_some())],"defaultProviderId":"openai","canChangeDefault":false}),
        )
    }

    pub(crate) fn edit_provider(&self, params: &Value) -> Result<Value> {
        let config = self.config()?.context("provider editing disabled")?;
        let mut gateway = config.load()?;
        gateway.edit(params, &config.routes)?;
        crate::discovery::save(&config.path, &json!(gateway))?;
        Ok(json!({"provider":gateway.summary(true)}))
    }
}
