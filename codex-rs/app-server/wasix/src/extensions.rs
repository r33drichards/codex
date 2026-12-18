//! Read-only, operator-installed skill and plugin catalog. Resolve all files at
//! startup. Client paths and tool arguments only select existing catalog entries.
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
    sync::OnceLock,
};

const MAX_FILE: usize = 64 * 1024;
const MAX_SKILLS: usize = 64;
const MARKET: &str = "wasix";
pub const TOOL: &str = "load_skill";

#[derive(Default)]
struct Catalog {
    skills: BTreeMap<String, Skill>,
    plugins: BTreeMap<String, Value>,
}

struct Skill {
    metadata: Value,
    instructions: String,
    implicit: bool,
}

static CATALOG: OnceLock<Catalog> = OnceLock::new();

pub fn init() -> Result<()> {
    let catalog = match env::var_os("CODEX_EXTENSIONS_DIR") {
        Some(root) => Catalog::load(Path::new(&root))
            .map_err(|_| anyhow::anyhow!("invalid CODEX_EXTENSIONS_DIR or extension package"))?,
        None => Catalog::default(),
    };
    ensure!(CATALOG.set(catalog).is_ok(), "catalog already initialized");
    Ok(())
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
    let meta = fs::symlink_metadata(path)?;
    ensure!(
        meta.is_file() && meta.len() <= MAX_FILE as u64,
        "invalid extension file"
    );
    let mut text = String::new();
    fs::File::open(path)?
        .take(MAX_FILE as u64 + 1)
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
        let mut catalog = Self::default();
        let skills = root.join("skills");
        if directory(&skills)? {
            catalog.add_skills(&skills, None)?;
        }
        let plugins = root.join("plugins");
        if directory(&plugins)? {
            for plugin in folders(&plugins)? {
                ensure!(catalog.plugins.len() < 16, "too many plugins");
                catalog.add_plugin(&plugin)?;
            }
        }
        Ok(catalog)
    }

    fn add_skills(&mut self, root: &Path, plugin: Option<&str>) -> Result<()> {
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
            let fallback = dir
                .file_name()
                .and_then(|s| s.to_str())
                .context("invalid folder")?;
            let meta = parser::parse_skill_frontmatter_metadata(&contents, || fallback.to_owned())?;
            ensure!(
                valid_id(&meta.name)
                    && meta.description.len() <= 1024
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
                instructions: format!(
                    "<skill>\n<name>{name}</name>\n<path>{}</path>\n{contents}\n</skill>",
                    path.display()
                ),
                implicit: allows_implicit(&dir)?,
            };
            ensure!(self.skills.insert(name, skill).is_none(), "duplicate skill");
        }
        Ok(())
    }

    fn add_plugin(&mut self, root: &Path) -> Result<()> {
        let dir = root.join(".codex-plugin");
        ensure!(directory(&dir)?, "missing plugin manifest");
        let manifest: Value = serde_json::from_str(&read(&dir.join("plugin.json"))?)?;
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
            self.add_skills(&root.join("skills"), Some(name))?;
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
            self.add_skills(&full, Some(name))?;
        }

        let version = manifest["version"].as_str();
        let description = manifest["description"].as_str();
        ensure!(
            version.is_none_or(|v| v.len() <= 128) && description.is_none_or(|s| s.len() <= 4096),
            "oversized plugin metadata"
        );
        let summary = json!({"id":id,"name":name,"source":{"type":"local","path":root},
            "installed":true,"enabled":true,"installPolicy":"INSTALLED_BY_DEFAULT",
            "authPolicy":"ON_USE","availability":"AVAILABLE","version":version,"localVersion":version});
        let skills: Vec<_> = self
            .skills
            .values()
            .filter(|s| s.metadata["pluginId"] == id)
            .map(|s| {
                json!({"name":s.metadata["name"],"description":s.metadata["description"],
                "path":s.metadata["path"], "shortDescription": s.metadata["shortDescription"],"enabled":true})
            })
            .collect();
        let detail = json!({"marketplaceName":MARKET,"marketplacePath":root.parent(),
            "summary":summary,"description":description,"skills":skills,"apps":[],"hooks":[],
            "mcpServers":[],"appTemplates":[]});
        self.plugins.insert(name.to_owned(), detail);
        Ok(())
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
            "skills/list" => {
                let skills: Vec<_> = self.skills.values().map(|s| &s.metadata).collect();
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
                    let plugins: Vec<_> = self.plugins.values().map(|p| &p["summary"]).collect();
                    markets.push(
                        json!({"name":MARKET,"path":first["marketplacePath"],"plugins":plugins}),
                    );
                }
                let mut result = json!({"marketplaces":markets,"marketplaceLoadErrors":[]});
                if method == "plugin/list" {
                    result["featuredPluginIds"] = json!([]);
                }
                Ok(result)
            }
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
                path.strip_prefix("plugin://") == Some(id),
                "wrong plugin id"
            );
            let available: Vec<_> = self
                .skills
                .iter()
                .filter(|(_, s)| s.implicit && s.metadata["pluginId"] == id)
                .map(|(name, _)| name)
                .collect();
            return Ok(format!(
                "Use plugin {id}. Select relevant skills from {available:?} with {TOOL}."
            ));
        }
        let skill = self.skills.get(name).context("unknown skill")?;
        ensure!(skill.metadata["path"] == path, "invalid skill path");
        Ok(skill.instructions.clone())
    }
}

pub fn request(method: &str, params: &Value) -> Option<Result<Value>> {
    matches!(
        method,
        "skills/list" | "plugin/list" | "plugin/installed" | "plugin/read"
    )
    .then(|| {
        CATALOG
            .get()
            .context("uninitialized catalog")?
            .query(method, params)
    })
}

pub fn expand(item: &Value) -> Result<String> {
    CATALOG.get().context("uninitialized catalog")?.expand(item)
}

pub fn enabled() -> bool {
    CATALOG
        .get()
        .is_some_and(|catalog| catalog.skills.values().any(|s| s.implicit))
}

pub fn definition() -> Option<Value> {
    let available: BTreeMap<_, _> = CATALOG
        .get()?
        .skills
        .iter()
        .filter(|(_, s)| s.implicit)
        .map(|(k, s)| (k, &s.metadata["description"]))
        .collect();
    if available.is_empty() {
        return None;
    }
    Some(json!({"type":"function","name":TOOL,
        "description":format!("Read an installed skill's instructions when relevant. Available skills by name and description: {}",json!(available)),
        "parameters":{"type":"object","properties":{"name":{"type":"string","enum":available.keys().collect::<Vec<_>>() }},
            "required":["name"],"additionalProperties":false}}))
}

pub fn call(args: Value) -> Result<Value> {
    ensure!(
        args.as_object().is_some_and(|a| a.len() == 1),
        "expected only a skill name"
    );
    let skill = args["name"]
        .as_str()
        .and_then(|n| CATALOG.get()?.skills.get(n))
        .filter(|s| s.implicit)
        .context("skill unavailable")?;
    Ok(json!({"content":[{"type":"text","text":skill.instructions}]}))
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
            assert!(Catalog::default().add_plugin(&root).is_err());
        }
        fs::write(&manifest, " ".repeat(MAX_FILE + 1))?;
        assert!(read(&manifest).is_err());
        fs::remove_file(manifest)?;
        fs::remove_dir(dir)?;
        fs::remove_dir(root)?;
        Ok(())
    }
}
