//! Operator-managed skill and plugin catalog. Only the mounted bundle scanner
//! resolves files. Client requests select already validated entries by name or ID.
pub(crate) mod author;
mod registry;
pub(crate) mod scripts;
pub use registry::{changes_catalog, plugin_config, set_plugins_enabled};
pub use scripts::script_digest;
#[path = "../../../skills/src/parser.rs"]
mod parser;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{ErrorKind, Read},
    path::{Component, Path, PathBuf},
    sync::{Arc, OnceLock, RwLock, RwLockReadGuard},
};

const MAX_FILE: usize = 64 * 1024;
const MAX_SKILLS: usize = 64;
pub const DEFAULT_DIR: &str = "/extensions";
const MARKET: &str = "wasix";
pub const TOOL: &str = "load_skill";

#[derive(Default)]
struct Catalog {
    authored: author::Store,
    mount: Option<PathBuf>,
    skills: BTreeMap<String, Skill>,
    plugins: BTreeMap<String, Value>,
    bundles: BTreeMap<String, Bundle>,
    settings: registry::Settings,
    marketplace: Option<PathBuf>,
}

#[derive(PartialEq)]
struct Bundle {
    root: PathBuf,
    manifest: Arc<Value>,
    mcp: Option<String>,
}

#[derive(PartialEq)]
struct Skill {
    metadata: Value,
    instructions: String,
    implicit: bool,
    scripts: scripts::Scripts,
    preinstalled: bool,
    installed: bool,
}

impl Skill {
    fn render(&self) -> String {
        let name = self.metadata["name"].as_str().expect("catalog skill name");
        let path = self.metadata["path"].as_str().expect("catalog skill path");
        format!(
            "<skill>\n<name>{name}</name>\n<path>{path}</path>\n{}\n</skill>",
            self.instructions
        )
    }

    fn enabled(&self) -> bool {
        self.installed && self.metadata["enabled"] == true
    }
}

static CATALOG: OnceLock<RwLock<Catalog>> = OnceLock::new();

fn catalog() -> Result<RwLockReadGuard<'static, Catalog>> {
    CATALOG
        .get()
        .context("uninitialized catalog")?
        .read()
        .map_err(|_| anyhow::anyhow!("catalog unavailable"))
}

impl Catalog {
    fn mcp_manifests(&self) -> Vec<(String, String)> {
        self.bundles
            .iter()
            .filter_map(|(name, bundle)| {
                let summary = &self.plugins[name]["summary"];
                if summary["enabled"] != true {
                    return None;
                }
                Some((summary["id"].as_str()?.to_owned(), bundle.mcp.clone()?))
            })
            .collect()
    }

    fn validate_servers(&self) -> Result<()> {
        let manifests = self.mcp_manifests();
        if !manifests.is_empty() {
            crate::mcp::validate_plugins(manifests)?;
        }
        Ok(())
    }
}

pub fn mcp_manifests() -> Vec<(String, String)> {
    catalog().map(|c| c.mcp_manifests()).unwrap_or_default()
}

pub fn mcp_active(plugin_id: &str, raw: &str) -> bool {
    let Some((name, MARKET)) = plugin_id.split_once('@') else {
        return false;
    };
    catalog().is_ok_and(|c| {
        c.bundles.get(name).is_some_and(|b| {
            b.mcp.as_deref() == Some(raw) && c.plugins[name]["summary"]["enabled"] == true
        })
    })
}

pub fn active_manifests() -> Vec<(PathBuf, Arc<Value>)> {
    let Ok(catalog) = catalog() else {
        return vec![];
    };
    catalog
        .bundles
        .iter()
        .filter(|(name, _)| catalog.plugins[*name]["summary"]["enabled"] == true)
        .map(|(_, bundle)| (bundle.root.clone(), Arc::clone(&bundle.manifest)))
        .collect()
}

pub fn init() -> Result<()> {
    let configured = env::var_os("CODEX_EXTENSIONS_DIR");
    let root = configured
        .as_deref()
        .map(Path::new)
        .unwrap_or(Path::new(DEFAULT_DIR));
    // Only the conventional mount is optional. A bad explicit override must
    // never silently load another directory's scripts or plugins.
    let mut catalog = if configured.is_none() && !directory(root)? {
        Catalog::default()
    } else {
        Catalog::load(root)
            .map_err(|_| anyhow::anyhow!("invalid CODEX_EXTENSIONS_DIR or extension package"))?
    };
    catalog.load_authored(author::Store::configured()?)?;
    catalog.apply(registry::Settings::load()?);
    catalog.validate_servers()?;
    ensure!(
        CATALOG.set(RwLock::new(catalog)).is_ok(),
        "catalog already initialized"
    );
    Ok(())
}

pub fn mounted() -> bool {
    catalog().is_ok_and(|c| c.mount.is_some())
}

fn directory(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            ensure!(meta.is_dir(), "expected extension directory");
            Ok(true)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn regular_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) => {
            ensure!(meta.is_file(), "expected regular extension file");
            Ok(true)
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

fn folders(path: &Path) -> Result<Vec<PathBuf>> {
    let mut dirs = Vec::new();
    for (index, entry) in fs::read_dir(path)?.enumerate() {
        ensure!(index < 128, "too many entries");
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_str().context("non-UTF-8 extension name")?;
        let kind = entry.file_type()?;
        ensure!(!kind.is_symlink(), "unexpected symlink");
        if !name.starts_with('.') && kind.is_dir() {
            ensure!(valid_id(name), "invalid extension folder");
            dirs.push(entry.path());
        }
    }
    dirs.sort();
    Ok(dirs)
}

fn valid_id(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

fn read(path: &Path) -> Result<String> {
    read_limit(path, MAX_FILE)
}

fn read_limit(path: &Path, limit: usize) -> Result<String> {
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_file() && meta.len() <= limit as u64,
        "invalid extension file"
    );
    let mut text = String::new();
    fs::File::open(path)?
        .take(limit as u64 + 1)
        .read_to_string(&mut text)?;
    ensure!(
        text.len() as u64 == meta.len() && !text.contains('\0'),
        "invalid extension data"
    );
    Ok(text)
}

#[derive(Deserialize)]
struct Agent {
    policy: Option<Policy>,
}

#[derive(Deserialize)]
struct Policy {
    allow_implicit_invocation: Option<bool>,
}

fn skill_metadata(dir: &Path, contents: &str) -> Result<parser::ParsedSkillFrontmatter> {
    let fallback = dir
        .file_name()
        .and_then(|s| s.to_str())
        .context("invalid folder")?;
    let meta = parser::parse_skill_frontmatter_metadata(contents, || fallback.to_owned())?;
    ensure!(valid_id(&meta.name), "invalid skill name");
    Ok(meta)
}

fn allows_implicit(dir: &Path) -> Result<bool> {
    let agents = dir.join("agents");
    if directory(&agents)? && regular_file(&agents.join("openai.yaml"))? {
        let agent: Agent = serde_yaml::from_str(&read(&agents.join("openai.yaml"))?)?;
        return Ok(agent
            .policy
            .and_then(|p| p.allow_implicit_invocation)
            .unwrap_or(true));
    }
    Ok(true)
}

impl Catalog {
    fn load(root: &Path) -> Result<Self> {
        ensure!(
            root.is_absolute()
                && root.parent().is_some()
                && root
                    .components()
                    .all(|p| matches!(p, Component::RootDir | Component::Normal(_))),
            "absolute extension mount required"
        );
        for path in root.ancestors().take_while(|p| p.parent().is_some()) {
            ensure!(directory(path)?, "missing extension directory");
        }
        let mut catalog = Self {
            mount: Some(root.to_owned()),
            ..Self::default()
        };
        let skills = root.join("skills");
        if directory(&skills)? {
            catalog.add_skills(&skills, None, true)?;
        }
        let plugins = root.join("plugins");
        let market = root.join("marketplace");
        if directory(&market)? {
            catalog.marketplace = Some(market.clone());
            let skills = market.join("skills");
            if directory(&skills)? {
                catalog.add_skills(&skills, None, false)?;
            }
        } else if directory(&plugins)? {
            catalog.marketplace = Some(plugins.clone());
        }
        for (path, preinstalled) in [(plugins, true), (market.join("plugins"), false)] {
            if directory(&path)? {
                for plugin in folders(&path)? {
                    ensure!(catalog.plugins.len() < 16, "too many plugins");
                    catalog.add_plugin(&plugin, preinstalled)?;
                }
            }
        }
        Ok(catalog)
    }

    fn add_skills(&mut self, root: &Path, plugin: Option<&str>, preinstalled: bool) -> Result<()> {
        let dirs = if regular_file(&root.join("SKILL.md"))? {
            vec![root.to_owned()]
        } else {
            folders(root)?
        };
        for dir in dirs {
            ensure!(
                self.skills.len() < MAX_SKILLS && directory(&dir)?,
                "invalid skill directory"
            );
            let path = dir.join("SKILL.md");
            let contents = read(&path)?;
            let meta = skill_metadata(&dir, &contents)?;
            ensure!(
                meta.description.len() <= 1024
                    && meta
                        .short_description
                        .as_ref()
                        .is_none_or(|s| s.len() <= 1024),
                "invalid skill metadata"
            );
            let name = match plugin {
                Some(namespace) => format!("{namespace}:{}", meta.name),
                None => meta.name,
            };
            let skill = Skill {
                metadata: json!({"name":name, "description":meta.description, "path":path,
                    "scope":"admin", "enabled":true, "shortDescription":meta.short_description, "pluginId":plugin.map(|p| format!("{p}@{MARKET}"))}),
                instructions: contents,
                implicit: allows_implicit(&dir)?,
                scripts: scripts::Scripts::load(&dir)?,
                preinstalled,
                installed: preinstalled,
            };
            ensure!(self.skills.insert(name, skill).is_none(), "duplicate skill");
        }
        Ok(())
    }

    fn add_plugin(&mut self, root: &Path, preinstalled: bool) -> Result<()> {
        let dir = root.join(".codex-plugin");
        ensure!(directory(&dir)?, "missing plugin manifest");
        let manifest: Value = serde_json::from_str(&read(&dir.join("plugin.json"))?)?;
        crate::plugin_hooks::validate(&manifest)?;
        let name = manifest["name"]
            .as_str()
            .filter(|s| valid_id(s))
            .context("invalid plugin name")?;
        let id = format!("{name}@{MARKET}");
        ensure!(!self.plugins.contains_key(name), "duplicate plugin");
        let paths = match &manifest["skills"] {
            Value::Null => vec![],
            Value::String(_) => vec![&manifest["skills"]],
            Value::Array(v) => v.iter().collect(),
            _ => anyhow::bail!("invalid skill paths"),
        };
        if paths.is_empty() && directory(&root.join("skills"))? {
            self.add_skills(&root.join("skills"), Some(name), preinstalled)?;
        }
        ensure!(paths.len() <= 8, "too many skill roots");
        for item in paths {
            let path = item
                .as_str()
                .and_then(|p| p.strip_prefix("./"))
                .context("invalid skill root")?;
            let mut full = root.to_owned();
            for (depth, part) in path.trim_end_matches('/').split('/').enumerate() {
                ensure!(depth < 8 && valid_id(part), "invalid skill root");
                full.push(part);
                ensure!(directory(&full)?, "missing skill root");
            }
            self.add_skills(&full, Some(name), preinstalled)?;
        }

        let version = manifest["version"].as_str();
        let description = manifest["description"].as_str();
        ensure!(
            version.is_none_or(|v| v.len() <= 128) && description.is_none_or(|s| s.len() <= 4096),
            "oversized plugin metadata"
        );
        let mcp_path = root.join(".mcp.json");
        let mcp = if env::var("CODEX_PLUGIN_MCP").as_deref() == Ok("1") && regular_file(&mcp_path)?
        {
            Some(read(&mcp_path)?)
        } else {
            None
        };
        let servers = mcp
            .as_deref()
            .map(crate::mcp::validate_manifest)
            .transpose()?
            .unwrap_or_default();
        let policy = if preinstalled {
            "INSTALLED_BY_DEFAULT"
        } else {
            "AVAILABLE"
        };
        let summary = json!({"id":id,"name":name,"source":{"type":"local","path":root},
            "installed":preinstalled,"enabled":preinstalled,"installPolicy":policy,
            "authPolicy":"ON_USE","availability":"AVAILABLE","version":version,"localVersion":version,
            "remotePluginId":null,"shareContext":null,"installedAt":null,"installPolicySource":null,
            "mustShowInstallationInterstitial":null,"disabledReason":null,"eligiblePlanTypes":null,
            "interface":null,"keywords":[]});
        let skills: Vec<_> = self
            .skills
            .values()
            .filter(|s| s.metadata["pluginId"] == id)
            .map(|s| {
                json!({"name":s.metadata["name"],"description":s.metadata["description"],
                "path":s.metadata["path"], "shortDescription": s.metadata["shortDescription"],"enabled":preinstalled,"interface":null})
            })
            .collect();
        let mut hooks = Vec::new();
        for (key, event) in [
            ("denyTools", "preToolUse"),
            ("instructions", "preModelRequest"),
        ] {
            if !manifest["wasixHooks"][key].is_null() {
                hooks.push(json!({"key":key,"eventName":event}));
            }
        }
        let detail = json!({"marketplaceName":MARKET,"marketplacePath":self.marketplace,
            "summary":summary,"description":description,"skills":skills,"apps":[],"hooks":hooks,
            "mcpServers":servers,"appTemplates":[],"scheduledTasks":null,"shareUrl":null,"onboardingSkill":null});
        self.plugins.insert(name.to_owned(), detail);
        self.bundles.insert(
            name.to_owned(),
            Bundle {
                root: root.to_owned(),
                manifest: Arc::new(manifest),
                mcp,
            },
        );
        Ok(())
    }

    fn hook_inventory(&self) -> Value {
        use sha2::{Digest, Sha256};
        let mut hooks = vec![];
        let mut warnings = vec![];
        for (name, bundle) in &self.bundles {
            let summary = &self.plugins[name]["summary"];
            if summary["enabled"] != true {
                continue;
            }
            let policy = &bundle.manifest["wasixHooks"];
            let id = summary["id"].as_str().expect("catalog plugin ID");
            // Native metadata has no handler type for an in-process deny list.
            if policy["denyTools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
            {
                warnings.push(format!("{id} has an active preToolUse denyTools policy. See plugin/read for its declaration."));
            }
            if let Some(prompt) = policy["instructions"]
                .as_str()
                .filter(|v| !v.trim().is_empty())
            {
                hooks.push(json!({
                    "key":format!("{id}/instructions"), "eventName":"preModelRequest",
                    "handlerType":"prompt","matcher":null,"timeoutSec":0,"statusMessage":null,
                    "additionalContextLimit":null,"sourcePath":bundle.root.join(".codex-plugin/plugin.json"),
                    "source":"plugin","pluginId":id,"environmentId":null,"displayOrder":hooks.len(),
                    "enabled":true,"isManaged":true,"trustStatus":"managed",
                    "currentHash":format!("{:x}",Sha256::digest(prompt.as_bytes()))
                }));
            }
        }
        json!({"data":[{"cwd":"/","hooks":hooks,"warnings":warnings,"errors":[]}]})
    }

    fn plugin_skill(&self, params: &Value) -> Result<Value> {
        ensure!(
            params["remoteMarketplaceName"] == MARKET,
            "unknown marketplace"
        );
        let id = params["remotePluginId"]
            .as_str()
            .context("missing plugin ID")?;
        let (plugin, MARKET) = id.split_once('@').context("invalid plugin ID")? else {
            anyhow::bail!("invalid marketplace")
        };
        ensure!(
            self.plugins
                .get(plugin)
                .is_some_and(|detail| detail["summary"]["enabled"] == true),
            "unavailable plugin"
        );
        let skill = params["skillName"].as_str().context("missing skill name")?;
        let short = skill.strip_prefix(&format!("{plugin}:")).unwrap_or(skill);
        ensure!(valid_id(short), "invalid skill name");
        let contents = self
            .skills
            .get(&format!("{plugin}:{short}"))
            .filter(|s| s.enabled() && s.metadata["pluginId"] == id)
            .map(|s| &s.instructions);
        Ok(json!({"contents":contents}))
    }

    fn query(&self, method: &str, params: &Value) -> Result<Value> {
        ensure!(params.is_null() || params.is_object(), "invalid parameters");
        if let Some(cwds) = params["cwds"].as_array() {
            ensure!(
                cwds.is_empty() || (cwds.len() == 1 && cwds[0] == "/"),
                "unsupported working directory"
            );
        } else {
            ensure!(params["cwds"].is_null(), "invalid cwds");
        }
        match method {
            "skills/available" => {
                let skills: Vec<_> = self.skills.values().filter(|s| s.metadata["pluginId"].is_null())
                    .map(|s| json!({"name":s.metadata["name"],"description":s.metadata["description"],"installed":s.installed,"enabled":s.enabled()})).collect();
                Ok(json!({"skills":skills}))
            }
            "skills/list" => {
                let skills: Vec<_> = self
                    .skills
                    .values()
                    .filter(|s| s.installed)
                    .map(|s| &s.metadata)
                    .collect();
                Ok(json!({"data":[{"cwd":"/","skills":skills,"errors":[]}]}))
            }
            "plugin/list" | "plugin/installed" => {
                let mut markets = Vec::new();
                let kinds = &params["marketplaceKinds"];
                let local = kinds.is_null()
                    || kinds
                        .as_array()
                        .context("invalid kinds")?
                        .iter()
                        .any(|k| k == "local");
                if local && let Some(first) = self.plugins.values().next() {
                    let suggestions = params["installSuggestionPluginNames"].as_array();
                    let plugins: Vec<_> = self
                        .plugins
                        .values()
                        .map(|p| &p["summary"])
                        .filter(|p| {
                            method == "plugin/list"
                                || p["installed"] == true
                                || suggestions.is_some_and(|names| names.contains(&p["name"]))
                        })
                        .collect();
                    markets.push(
                        json!({"name":MARKET,"path":first["marketplacePath"],"plugins":plugins,"interface":null}),
                    );
                }
                let mut result = json!({"marketplaces":markets,"marketplaceLoadErrors":[]});
                if method == "plugin/list" {
                    result["featuredPluginIds"] = json!([]);
                }
                Ok(result)
            }
            "hooks/list" => {
                ensure!(
                    params["threadId"].is_null()
                        || (params["threadId"].is_string() && params["cwds"].is_null()),
                    "invalid thread selector"
                );
                Ok(self.hook_inventory())
            }
            "plugin/skill/read" => self.plugin_skill(params),
            "plugin/search" => self.search(params),
            "plugin/read" => {
                let detail = params["pluginName"]
                    .as_str()
                    .and_then(|n| self.plugins.get(n))
                    .context("unknown plugin")?;
                ensure!(
                    params["remoteMarketplaceName"].is_null()
                        && (params["marketplacePath"].is_null()
                            || params["marketplacePath"] == detail["marketplacePath"]),
                    "unknown marketplace"
                );
                Ok(json!({"plugin":detail}))
            }
            _ => anyhow::bail!("unsupported method"),
        }
    }

    fn expand(&self, item: &Value) -> Result<String> {
        let name = item["name"].as_str().context("missing name")?;
        let path = item["path"].as_str().context("missing path")?;
        if item["type"] == "mention" && path.starts_with("plugin://") {
            let plugin = self.plugins.get(name).context("unknown plugin")?;
            let id = plugin["summary"]["id"].as_str().context("invalid id")?;
            ensure!(
                plugin["summary"]["enabled"] == true && path.strip_prefix("plugin://") == Some(id),
                "wrong plugin id"
            );
            let available: Vec<_> = self
                .skills
                .iter()
                .filter(|(_, s)| s.enabled() && s.implicit && s.metadata["pluginId"] == id)
                .map(|(name, _)| name)
                .collect();
            return Ok(format!(
                "Use plugin {id}. Select relevant skills from {available:?} with {TOOL}."
            ));
        }
        let skill = self.skills.get(name).context("unknown skill")?;
        ensure!(
            skill.enabled() && skill.metadata["path"] == path,
            "invalid skill path"
        );
        Ok(skill.render())
    }
}

pub fn request(method: &str, params: &Value) -> Option<Result<Value>> {
    if changes_catalog(method, params) {
        return Some(registry::mutate(method, params));
    }
    matches!(
        method,
        "skills/list"
            | "plugin/list"
            | "plugin/installed"
            | "plugin/read"
            | "plugin/search"
            | "hooks/list"
            | "plugin/skill/read"
            | "skills/available"
    )
    .then(|| catalog()?.query(method, params))
}

pub fn expand(item: &Value) -> Result<String> {
    catalog()?.expand(item)
}

pub fn enabled() -> bool {
    catalog().is_ok_and(|c| c.skills.values().any(|s| s.enabled() && s.implicit))
}

pub fn definition() -> Option<Value> {
    let catalog = catalog().ok()?;
    let available: BTreeMap<_, _> = catalog
        .skills
        .iter()
        .filter(|(_, s)| s.enabled() && s.implicit)
        .map(|(k, s)| (k, &s.metadata["description"]))
        .collect();
    if available.is_empty() {
        return None;
    }
    Some(json!({"type":"function","name":TOOL,
        "description":format!("Read an installed skill's instructions and file list, or supply path to read one listed agent skill file as text. Available skills by name and description: {}",json!(available)),
        "parameters":{"type":"object","properties":{"name":{"type":"string","enum":available.keys().collect::<Vec<_>>() }, "path":{"type":"string"}},
            "required":["name"],"additionalProperties":false}}))
}

pub fn call(args: Value) -> Result<Value> {
    catalog()?.load_skill(args)
}

impl Catalog {
    fn load_skill(&self, args: Value) -> Result<Value> {
        ensure!(
            args.as_object()
                .is_some_and(|a| a.keys().all(|k| k == "name" || k == "path")),
            "unexpected skill argument"
        );
        let name = args["name"].as_str().context("missing skill name")?;
        let skill = self
            .skills
            .get(name)
            .filter(|s| s.enabled() && s.implicit)
            .context("skill unavailable")?;
        let text = match args.get("path") {
            None => skill.render(),
            Some(path) => self
                .authored
                .file(name, path.as_str().context("invalid skill file path")?)?
                .to_owned(),
        };
        Ok(json!({"content":[{"type":"text","text":text}]}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_out_of_bundle_roots_and_oversized_manifests() -> Result<()> {
        let root = env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let dir = root.join(".codex-plugin");
        fs::create_dir_all(&dir)?;
        let manifest = dir.join("plugin.json");
        for path in [
            "./../outside",
            "././skills",
            "./nested/../../data",
            "/data",
            "skills",
        ] {
            let data = json!({"name":"docs", "skills":path});
            fs::write(&manifest, data.to_string())?;
            assert!(Catalog::default().add_plugin(&root, true).is_err());
        }
        fs::write(&manifest, " ".repeat(MAX_FILE + 1))?;
        assert!(read(&manifest).is_err());
        fs::remove_file(manifest)?;
        fs::remove_dir(dir)?;
        fs::remove_dir(root)?;
        Ok(())
    }
}
