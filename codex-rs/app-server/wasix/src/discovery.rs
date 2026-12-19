//! Native picker and configuration RPCs for a deployment with one provider.
//! Only allowlisted settings cross the socket. Deployment credentials, host
//! instructions, endpoint URLs and arbitrary file paths are never returned.
use crate::{extensions, model::Provider, quickjs, reasoning::Effort};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env, fs,
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    sync::{LazyLock, Mutex},
};

static PICKER: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(concat!(std::env!("OUT_DIR"), "/picker.json")))
        .expect("invalid bundled picker")
});
const EFFORT: &str = "model_reasoning_effort";
static WRITER: Mutex<()> = Mutex::new(());

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct List {
    cursor: Option<String>,
    limit: Option<u32>,
    include_hidden: Option<bool>,
    model_provider: Option<String>,
    compact: Option<bool>,
    names: Option<Vec<String>>,
    thread_id: Option<String>,
}

impl List {
    fn parse(params: &Value) -> Result<Self> {
        if params.is_null() {
            return Ok(Self::default());
        }
        ensure!(params.is_object(), "invalid list parameters");
        Ok(serde_json::from_value(params.clone())?)
    }

    fn page(&self, items: Vec<Value>) -> Result<Value> {
        let start = self.cursor.as_deref().unwrap_or("0").parse::<usize>()?;
        ensure!(start <= items.len(), "invalid cursor");
        let count = self.limit.unwrap_or(u32::MAX).max(1) as usize;
        let end = start.saturating_add(count).min(items.len());
        let cursor = (end < items.len()).then(|| end.to_string());
        Ok(json!({"data": &items[start..end], "nextCursor":cursor}))
    }

    fn models(&self, provider: &Provider) -> Result<Value> {
        ensure!(
            self.model_provider.as_deref().is_none_or(|p| p == "openai"),
            "unknown provider"
        );
        // Muse: one row per available model (configured default plus
        // CODEX_AVAILABLE_MODELS); only the configured model is default.
        let mut rows = Vec::new();
        for model in provider.available_models() {
            // Unlisted gateways can use a private model id. Never copy a
            // different model's modalities or reasoning presets into
            // that entry.
            let mut row = PICKER.get(&model).cloned().unwrap_or_else(|| {
                json!({
                    "id":model, "model":model, "displayName":model, "description":"Deployment model",
                    "hidden":false, "isDefault":false, "inputModalities":["text"],
                    "supportedReasoningEfforts":[], "defaultReasoningEffort":"medium"
                })
            });
            if row["hidden"] == true && self.include_hidden != Some(true) {
                continue;
            }
            // These fields are nullable or have defaults in the Rust
            // schema, but TypeScript clients expect them present on
            // every picker row.
            for key in [
                "upgrade",
                "upgradeInfo",
                "availabilityNux",
                "modelSpecialty",
                "multiAgentVersion",
                "defaultServiceTier",
                "availableAccessPrograms",
            ] {
                row[key] = Value::Null;
            }
            row["isDefault"] = json!(model == provider.model);
            row["supportsPersonality"] = json!(false);
            row["additionalSpeedTiers"] = json!([]);
            row["serviceTiers"] = json!([]);
            if let Some(effort) = Effort::configured()? {
                row["defaultReasoningEffort"] = json!(effort);
            }
            rows.push(row);
        }
        self.page(rows)
    }

    fn features(&self) -> Result<Value> {
        if let Some(id) = &self.thread_id {
            codex_protocol::ThreadId::from_string(id)?;
        }
        // These flags are deployment-wide, including on resumed threads.
        let flags = [
            (
                "code_mode",
                "underDevelopment",
                quickjs::cells_enabled(),
                true,
            ),
            ("multi_agent", "deprecated", crate::agents::enabled(), true),
            ("plugins", "stable", extensions::mounted(), false),
            ("apps", "stable", false, false),
        ];
        let compact = self.compact == Some(true);
        let items = flags
            .into_iter()
            .filter(|(key, ..)| {
                self.names
                    .as_ref()
                    .is_none_or(|names| names.iter().any(|n| n == key))
            })
            .map(|(name, stage, enabled, default)| {
                if compact {
                    json!([name, stage, enabled, default])
                } else {
                    json!({"name":name,"stage":stage,"enabled":enabled,"defaultEnabled":default,
                       "displayName":null,"description":null,"announcement":null})
                }
            })
            .collect();
        let mut result = self.page(items)?;
        if compact && result["data"] != json!([]) {
            let states = std::mem::replace(&mut result["data"], json!([]));
            result["states"] = states;
        }
        Ok(result)
    }
}

// The WASIX deployment can mount plugins and connect to MCP servers.
// Neither is an installation in the hosted ChatGPT connector catalog.
fn apps(params: &Value, installed: bool) -> Result<Value> {
    let list = List::parse(params)?;
    if let Some(id) = &list.thread_id {
        codex_protocol::ThreadId::from_string(id)?;
    }
    let flag = if installed {
        "forceRefresh"
    } else {
        "forceRefetch"
    };
    ensure!(
        params.get(flag).is_none_or(Value::is_boolean),
        "invalid refresh flag"
    );
    if installed {
        Ok(json!({"apps":[]}))
    } else {
        list.page(vec![])
    }
}

fn permission_profiles(params: &Value) -> Result<Value> {
    ensure!(
        params["cwd"].is_null() || params["cwd"].is_string(),
        "invalid cwd"
    );
    List::parse(params)?.page(vec![json!({
        "id":":read-only", "allowed":true,
        "description":"No shell or local file tools. Remote tools use their own permissions."
    })])
}

fn provider_list() -> Value {
    let custom = env::var_os("RESPONSES_URL").is_some();
    let settings = if custom {
        json!({"type":"customGateway","auth":{"mode":"externallyConfigured","envKey":null}})
    } else {
        json!({"type":"openai"})
    };
    json!({"data":[{"id":"openai","name":if custom {"Responses gateway"} else {"OpenAI"},
        "settings":settings,"canEdit":false,"baseUrl":null}],
        "defaultProviderId":"openai","canChangeDefault":false})
}

fn state_file(name: &str) -> PathBuf {
    env::var_os("CODEX_STATE_DIR")
        .map_or_else(|| PathBuf::from("/"), PathBuf::from)
        .join(name)
}

fn effort_file() -> Result<Option<PathBuf>> {
    if env::var("CODEX_CONFIG_WRITES").as_deref() != Ok("1") {
        return Ok(None);
    }
    ensure!(
        env::var_os("CODEX_STATE_DIR").is_some(),
        "CODEX_CONFIG_WRITES requires CODEX_STATE_DIR"
    );
    let path = state_file("codex-defaults-v1.json");
    ensure!(path.is_absolute(), "invalid state path");
    Ok(Some(path))
}

pub(crate) fn saved_effort() -> Result<Option<Effort>> {
    let Some(path) = effort_file()? else {
        return Ok(None);
    };
    match fs::symlink_metadata(&path) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
        Ok(meta) => ensure!(meta.is_file() && meta.len() <= 256, "invalid defaults file"),
    }
    let mut bytes = Vec::new();
    fs::File::open(path)?.take(257).read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= 256, "oversized defaults file");
    let value: Value = serde_json::from_slice(&bytes)?;
    Effort::parse(value.get(EFFORT).context("invalid defaults file")?)
}

fn save(path: &Path, config: &Value) -> Result<()> {
    let stage = path.with_file_name(format!(".defaults-{}", uuid::Uuid::new_v4()));
    let mut file = fs::File::create_new(&stage)?;
    let result = (|| -> Result<()> {
        file.write_all(&serde_json::to_vec(config)?)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&stage, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&stage);
    }
    result
}

fn version(config: &Value) -> String {
    format!("{:x}", Sha256::digest(config.to_string()))
}

fn config_read(params: &Value, provider: &Provider) -> Result<Value> {
    ensure!(
        params["cwd"].is_null() || params["cwd"].is_string(),
        "invalid cwd"
    );
    for key in ["includeLayers", "excludeOrigins"] {
        ensure!(
            params[key].is_null() || params[key].is_boolean(),
            "invalid flag"
        );
    }
    let base = json!({
        "model": (!provider.model.is_empty()).then_some(&provider.model), "model_provider":"openai",
        "model_reasoning_effort": Effort::deployed()?, "web_search":"disabled",
        "forced_login_method": if provider.account.is_some() {"chatgpt"} else {"api"},
        "sandbox_mode":"read-only",
        "approval_policy": if env::var("CODEX_MCP_APPROVALS").as_deref() == Ok("1") {"on-request"} else {"never"}
    });
    // Preserve the native Config shape without exposing any private fields.
    let mut config = json!({
        "review_model":null,"model_context_window":null,"model_auto_compact_token_limit":null,
        "model_auto_compact_token_limit_scope":null,"approvals_reviewer":"user",
        "sandbox_workspace_write":null,"forced_chatgpt_workspace_id":null,"tools":null,
        "instructions":null,"developer_instructions":null,"compact_prompt":null,
        "model_reasoning_summary":null,"model_verbosity":null,"service_tier":null,
        "analytics":null,"browser_use":null,"computer_use":null,"desktop":null
    });
    let mut layers = Vec::new();
    let mut origins = json!({});
    let mut layer = |name: Value, values: Value| {
        let metadata = json!({"name":name,"version":version(&values)});
        for (key, value) in values.as_object().unwrap() {
            config[key] = value.clone();
            if params["excludeOrigins"] != true {
                origins[key] = metadata.clone();
            }
        }
        if params["includeLayers"] == true {
            let mut row = metadata;
            row["disabledReason"] = Value::Null;
            row["config"] = values;
            layers.push(row);
        }
    };
    layer(json!({"type":"sessionFlags"}), base);
    if let Some(path) = effort_file()?
        && let Some(effort) = saved_effort()?
    {
        layer(
            json!({"type":"user","profile":null,"file":path}),
            json!({EFFORT:effort}),
        );
    }
    if extensions::mounted() {
        layer(
            json!({"type":"user","profile":null,"file":state_file("codex-extensions-v1.json")}),
            json!({"plugins":extensions::plugin_config()}),
        );
    }
    layers.reverse();
    Ok(
        json!({"config":config,"origins":origins,"layers":(params["includeLayers"] == true).then_some(layers)}),
    )
}

fn check_target(params: &Value, file: &Path, before: &Value) -> Result<()> {
    ensure!(
        params["filePath"].is_null() || params["filePath"] == json!(file),
        "wrong file"
    );
    ensure!(
        params["expectedVersion"].is_null() || params["expectedVersion"] == version(before),
        "stale config"
    );
    Ok(())
}

fn config_write(params: &Value, batch: bool) -> Result<Value> {
    let _writer = WRITER
        .lock()
        .map_err(|_| anyhow::anyhow!("config unavailable"))?;
    let edits = if batch {
        ensure!(
            params["reloadUserConfig"].is_null() || params["reloadUserConfig"].is_boolean(),
            "invalid reload flag"
        );
        params["edits"]
            .as_array()
            .context("missing edits")?
            .as_slice()
    } else {
        std::slice::from_ref(params)
    };
    ensure!((1..=128).contains(&edits.len()), "invalid edit count");
    let mut plugins = Vec::new();
    let mut effort = None;
    for edit in edits {
        ensure!(
            matches!(edit["mergeStrategy"].as_str(), Some("replace" | "upsert")),
            "invalid merge strategy"
        );
        let key = edit["keyPath"].as_str().context("missing key")?;
        let value = edit.get("value").context("missing value")?;
        if key == EFFORT {
            effort = Some(Effort::parse(value)?);
        } else {
            let id = key
                .strip_prefix("plugins.")
                .and_then(|s| s.strip_suffix(".enabled"))
                .context("invalid setting")?;
            let id = id
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(id);
            plugins.push((
                id.to_owned(),
                value.as_bool().context("invalid plugin setting")?,
            ));
        }
    }
    // Never partially apply a batch across two independently stored files.
    let (path, after) = if let Some(value) = effort {
        ensure!(plugins.is_empty(), "mixed configuration files");
        let path = effort_file()?.context("writes disabled")?;
        check_target(params, &path, &json!({EFFORT:saved_effort()?}))?;
        let config = json!({EFFORT:value});
        save(&path, &config)?;
        (path, config)
    } else {
        let path = state_file("codex-extensions-v1.json");
        let mut before = extensions::plugin_config();
        check_target(params, &path, &json!({"plugins":before}))?;
        extensions::set_plugins_enabled(&plugins, Some(&before))?;
        // Publish this edit's version, even if a concurrent plugin install
        // changes the catalog immediately after the write lock is released.
        for (id, enabled) in plugins {
            before[id]["enabled"] = json!(enabled);
        }
        (path, json!({"plugins":before}))
    };
    Ok(json!({"status":"ok","filePath":path,"version":version(&after),"overriddenMetadata":null}))
}

pub(crate) fn handle(
    method: &str,
    id: &Value,
    params: &Value,
    provider: &Provider,
) -> Option<Value> {
    let result = match method {
        "model/list" => List::parse(params).and_then(|list| list.models(provider)),
        "experimentalFeature/list" => List::parse(params).and_then(|list| list.features()),
        "permissionProfile/list" => permission_profiles(params),
        "app/list" => apps(params, false),
        "app/installed" => apps(params, true),
        "modelProvider/list" => Ok(provider_list()),
        "modelProvider/capabilities/read" => Ok(json!({"webSearch":false,"imageGeneration":false})),
        "account/read" if provider.account.is_none() => {
            if !params["refreshToken"].is_null() && !params["refreshToken"].is_boolean() {
                return Some(crate::error(id, -32602, "Invalid refreshToken"));
            }
            let configured = env::var("OPENAI_API_KEY").is_ok_and(|s| !s.is_empty());
            Ok(
                json!({"account":configured.then(|| json!({"type":"apiKey"})), "requiresOpenaiAuth":true,"userId":null}),
            )
        }
        "config/read" => config_read(params, provider),
        "configRequirements/read" => {
            Ok(json!({"requirements":null,"supportsIndependentSpeedModes":false}))
        }
        "config/value/write" | "config/batchWrite" => {
            config_write(params, method == "config/batchWrite")
        }
        _ => return None,
    };
    Some(match result {
        Ok(value) => json!({"id":id, "result":value}),
        Err(_) => crate::error(
            id,
            -32602,
            "Invalid discovery parameters, unavailable setting or stale version",
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn feature_filters_precede_pagination() -> Result<()> {
        let mut query = json!({"names":["plugins","missing","apps"], "compact":true, "limit":0});
        let first = List::parse(&query)?.features()?;
        assert_eq!(first["data"], json!([]));
        assert_eq!(first["states"][0][0], "plugins");
        query["cursor"] = first["nextCursor"].clone();
        let second = List::parse(&query)?.features()?;
        assert_eq!(second["states"], json!([["apps", "stable", false, false]]));
        assert!(second["nextCursor"].is_null());
        query["cursor"] = json!("3");
        assert!(List::parse(&query)?.features().is_err());
        Ok(())
    }
}
