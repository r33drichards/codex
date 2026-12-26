//! Deployment-only fetch grants. Never put secret values in Rego or tool descriptions.
use super::POLICY;
use anyhow::{Context, Result, ensure};
use mcp_js_runtime::{Config, FetchCredential, FetchHeader, QuickJs};
use serde::Deserialize;
use serde_json::json;
use std::sync::OnceLock;

static FETCH: OnceLock<Config> = OnceLock::new();

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Grant {
    origin: String,
    methods: Vec<String>,
    #[serde(default)]
    headers: Vec<Header>,
}

#[derive(Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum Header {
    Static {
        name: String,
        value_env: String,
        #[serde(default)]
        prefix: String,
    },
    #[serde(rename = "oauth")]
    OAuth {
        token_url: String,
        client_id: String,
        client_secret_env: String,
        scope: Option<String>,
    },
}

fn parse(raw: &str, read: impl Fn(&str) -> Option<String>) -> Result<Config> {
    let grants: Vec<Grant> = serde_json::from_str(raw)
        .ok()
        .context("invalid CODEX_QUICKJS_FETCH")?;
    ensure!(!grants.is_empty(), "empty fetch grants");
    let secret = |key: &str| {
        ensure!(
            key.starts_with("CODEX_FETCH_SECRET_")
                && key
                    .bytes()
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == b'_'),
            "expected CODEX_FETCH_SECRET_ variable"
        );
        read(key)
            .filter(|v| !v.trim().is_empty())
            .context("missing fetch secret")
    };
    let mut origins = Vec::new();
    let mut allowed = Vec::new();
    let mut rules = Vec::new();
    for grant in grants {
        let url = crate::mcp::checked_url(&grant.origin)?;
        let origin = url.origin().ascii_serialization();
        ensure!(
            grant.origin == origin || grant.origin == format!("{origin}/"),
            "use a canonical fetch origin without paths"
        );
        ensure!(!origins.contains(&origin), "duplicate fetch origin");
        ensure!(!grant.methods.is_empty(), "missing fetch methods");
        for method in &grant.methods {
            ensure!(
                matches!(
                    method.as_str(),
                    "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
                ),
                "invalid fetch method"
            );
            allowed.push(json!([
                url.scheme(),
                url.host_str(),
                url.port_or_known_default(),
                method
            ]));
        }
        let mut names = std::collections::HashSet::new();
        for header in grant.headers {
            let (header, credential) = match header {
                Header::Static {
                    name,
                    value_env,
                    prefix,
                } => (
                    name,
                    FetchCredential::Static {
                        value: format!("{prefix}{}", secret(&value_env)?),
                        override_existing: true,
                    },
                ),
                Header::OAuth {
                    token_url,
                    client_id,
                    client_secret_env,
                    scope,
                } => (
                    "Authorization".into(),
                    FetchCredential::OAuth {
                        token_url,
                        client_id,
                        client_secret: secret(&client_secret_env)?,
                        scope,
                    },
                ),
            };
            ensure!(
                names.insert(header.to_ascii_lowercase()),
                "duplicate fetch header"
            );
            rules.push(FetchHeader {
                origin: origin.clone(),
                methods: grant.methods.clone(),
                header,
                credential,
            });
        }
        origins.push(origin);
    }
    let policy = format!(
        r#"{POLICY}
allow if {{
    input.capability == "fetch"
    u := input.url_parsed
    [u.scheme, u.host, u.port, input.method] in {}
}}"#,
        json!(allowed)
    );
    let config = Config {
        policy: Some(policy),
        fetch: Some(origins.join(",")),
        fetch_headers: rules,
        ..Config::default()
    };
    QuickJs::new(config.clone()).map_err(|_| anyhow::anyhow!("invalid QuickJS fetch settings"))?;
    Ok(config)
}

pub(super) fn init() -> Result<()> {
    if let Some(raw) = std::env::var_os("CODEX_QUICKJS_FETCH") {
        let config = parse(raw.to_str().context("invalid fetch encoding")?, |k| {
            std::env::var(k).ok()
        })?;
        FETCH
            .set(config)
            .map_err(|_| anyhow::anyhow!("fetch already configured"))?;
    }
    Ok(())
}

pub(super) fn config() -> Config {
    FETCH.get().cloned().unwrap_or_else(|| Config {
        policy: Some(POLICY.into()),
        ..Config::default()
    })
}

pub(crate) fn description() -> String {
    match FETCH.get().and_then(|c| c.fetch.as_deref()) {
        Some(origins) => format!(
            " fetch() is available for permitted methods on {origins}. The host applies configured credentials."
        ),
        None => " No fetch.".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant(origin: &str) -> serde_json::Value {
        json!([{"origin": origin,"methods":["GET"],"headers":[{"type":"static","name":"Authorization",
        "prefix":"Bearer ","valueEnv":"CODEX_FETCH_SECRET_TEST"}]}])
    }

    #[test]
    fn rejects_invalid_deployment_settings() {
        for origin in [
            "http://example.org",
            "https://example.org/path",
            "https://*.example.org",
        ] {
            assert!(parse(&grant(origin).to_string(), |_| Some("dummy".into())).is_err());
        }
        let mut data = grant("https://example.org");
        assert!(parse(&data.to_string(), |_| None).is_err());
        data[0]["headers"][0]["valueEnv"] = json!("OPENAI_API_KEY");
        assert!(parse(&data.to_string(), |_| panic!("must reject before lookup")).is_err());
        data[0]["headers"][0] = json!({"type":"oauth","tokenUrl":"https://auth.example.org/token",
            "clientId":"app","clientSecretEnv":"CODEX_FETCH_SECRET_CLIENT"});
        assert!(parse(&data.to_string(), |_| Some("dummy".into())).is_ok());
    }
}
