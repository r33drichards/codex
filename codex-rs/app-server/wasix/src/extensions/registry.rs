//! Installation selects mounted bundles. No client-controlled paths are opened.
//! Share one set of choices across the app, like the mounted catalog itself.
use super::*;
use serde::Serialize;
use std::{collections::BTreeSet, io::Write, sync::RwLockWriteGuard};

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    // Plugin IDs contain @, standalone skill names never do.
    installed: BTreeMap<String, bool>,
    disabled: BTreeSet<String>,
}

// Sanity bound for this small settings file only; not a skill storage cap.
const MAX_PREFERENCES: usize = 64 * 1024;

fn settings_path() -> Option<PathBuf> {
    env::var_os("CODEX_STATE_DIR").map(|dir| PathBuf::from(dir).join("codex-extensions-v1.json"))
}

pub(super) fn atomic_write(path: &Path, data: &[u8]) -> Result<()> {
    let tmp = path.with_extension(format!("{}.tmp", uuid::Uuid::new_v4()));
    let mut file = fs::File::create_new(&tmp)?;
    let result = (|| {
        file.write_all(data)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    Ok(result?)
}

impl Settings {
    pub(super) fn load() -> Result<Self> {
        if let Some(path) = settings_path()
            && regular_file(&path)?
        {
            return Ok(serde_json::from_str(&read(&path)?)?);
        }
        Ok(Self::default())
    }

    fn save(&self) -> Result<()> {
        let Some(path) = settings_path() else {
            return Ok(());
        };
        let data = serde_json::to_vec(self)?;
        ensure!(
            data.len() <= MAX_PREFERENCES,
            "too many extension preferences"
        );
        atomic_write(&path, &data)
    }

    fn set_enabled(&mut self, name: &str, enabled: bool) {
        if enabled {
            self.disabled.remove(name);
        } else {
            self.disabled.insert(name.to_owned());
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Search {
    search_term: String,
    scope: Option<String>,
    cursor: Option<String>,
    limit: Option<u32>,
}

impl Catalog {
    pub(super) fn search(&self, params: &Value) -> Result<Value> {
        let Search {
            search_term,
            scope,
            cursor,
            limit,
        } = serde_json::from_value(params.clone())?;
        ensure!(
            matches!(scope.as_deref(), None | Some("global" | "workspace")),
            "no personal marketplace"
        );
        let term = search_term.trim().to_lowercase();
        let matches: Vec<_> = self
            .plugins
            .iter()
            .filter(|(name, p)| {
                name.to_lowercase().contains(&term)
                    || p["description"]
                        .as_str()
                        .is_some_and(|desc| desc.to_lowercase().contains(&term))
            })
            .map(|(_, p)| {
                json!({"plugin":p["summary"], "marketplaceName":MARKET, "marketplacePath":self.marketplace})
            })
            .collect();
        let start = cursor.as_deref().unwrap_or("0").parse::<usize>()?;
        ensure!(start <= matches.len(), "invalid cursor");
        let end = start
            .saturating_add(limit.unwrap_or(16).max(1) as usize)
            .min(matches.len());
        let next = (end < matches.len()).then(|| end.to_string());
        Ok(json!({"data":&matches[start..end],"nextCursor":next}))
    }

    pub(super) fn apply(&mut self, settings: Settings) {
        for detail in self.plugins.values_mut() {
            let summary = &mut detail["summary"];
            let id = summary["id"].as_str().expect("plugin id");
            let installed = settings
                .installed
                .get(id)
                .copied()
                .unwrap_or(summary["installPolicy"] == "INSTALLED_BY_DEFAULT");
            let enabled = installed && !settings.disabled.contains(id);
            summary["installed"] = json!(installed);
            summary["enabled"] = json!(enabled);
            summary["localVersion"] = if installed {
                summary["version"].clone()
            } else {
                Value::Null
            };
        }
        for (name, skill) in &mut self.skills {
            let parent_enabled = if let Some((plugin, _)) = name.split_once(':') {
                let summary = &self.plugins[plugin]["summary"];
                skill.installed = summary["installed"] == true;
                summary["enabled"] == true
            } else {
                skill.installed = settings
                    .installed
                    .get(name)
                    .copied()
                    .unwrap_or(skill.preinstalled);
                skill.installed
            };
            skill.metadata["enabled"] = json!(parent_enabled && !settings.disabled.contains(name));
        }
        for detail in self.plugins.values_mut() {
            for meta in detail["skills"].as_array_mut().expect("plugin skills") {
                let skill = &self.skills[meta["name"].as_str().expect("skill name")];
                meta["enabled"] = json!(skill.enabled());
            }
        }
        self.settings = settings;
    }

    fn commit(&mut self, settings: Settings) -> Result<()> {
        let previous = self.settings.clone();
        self.apply(settings);
        if let Err(err) = self.validate_servers().and_then(|_| self.settings.save()) {
            self.apply(previous);
            return Err(err);
        }
        Ok(())
    }

    fn plugin_config(&self) -> Value {
        Value::Object(
            self.plugins
                .values()
                .map(|p| &p["summary"])
                .filter(|p| p["installed"] == true)
                .map(|p| {
                    (
                        p["id"].as_str().expect("plugin id").to_owned(),
                        json!({"enabled":p["enabled"]}),
                    )
                })
                .collect(),
        )
    }

    fn change(&mut self, method: &str, params: &Value) -> Result<Value> {
        let mut settings = self.settings.clone();
        let mut skill_name = None;
        let result = match method {
            "plugin/install" => {
                let detail = self.query("plugin/read", params)?;
                let id = detail["plugin"]["summary"]["id"]
                    .as_str()
                    .context("invalid plugin")?;
                settings.installed.insert(id.to_owned(), true);
                settings.set_enabled(id, true);
                json!({"authPolicy":"ON_USE","appsNeedingAuth":[]})
            }
            "plugin/uninstall" => {
                let id = params["pluginId"].as_str().context("missing pluginId")?;
                ensure!(self.plugin_config().get(id).is_some(), "unknown plugin");
                settings.installed.insert(id.to_owned(), false);
                json!({})
            }
            "skills/install" | "skills/uninstall" => {
                let name = params["name"].as_str().context("missing name")?;
                let skill = self.skills.get(name).context("unknown skill")?;
                ensure!(
                    skill.metadata["pluginId"].is_null(),
                    "manage through owning plugin"
                );
                let install = method == "skills/install";
                settings.installed.insert(name.to_owned(), install);
                settings.set_enabled(name, install);
                json!({})
            }
            "skills/config/write" => {
                let enabled = params["enabled"].as_bool().context("expected enabled")?;
                let (name, _) = self
                    .skills
                    .iter()
                    .find(|(name, skill)| {
                        skill.installed
                            && match (&params["name"], &params["path"]) {
                                (Value::String(n), Value::Null) => *name == n,
                                (Value::Null, Value::String(path)) => {
                                    skill.metadata["path"] == path.as_str()
                                }
                                _ => false,
                            }
                    })
                    .context("expected one installed skill selector")?;
                settings.set_enabled(name, enabled);
                skill_name = Some(name.clone());
                Value::Null
            }
            _ => anyhow::bail!("unsupported mutation"),
        };
        self.commit(settings)?;
        Ok(match skill_name {
            Some(name) => json!({"effectiveEnabled":self.skills[&name].enabled()}),
            None => result,
        })
    }

    fn changed_plugins(&self, next: &Self) -> Vec<Value> {
        let names: BTreeSet<_> = self.plugins.keys().chain(next.plugins.keys()).collect();
        let mut changes = vec![];
        for name in names {
            let details: Vec<_> = [self, next]
                .into_iter()
                .filter_map(|c| c.plugins.get(name))
                .collect();
            if !details.iter().any(|p| p["summary"]["installed"] == true) {
                continue;
            }
            let prefix = format!("{name}:");
            if self.bundles.get(name) == next.bundles.get(name)
                && self.plugins.get(name) == next.plugins.get(name)
                && self
                    .skills
                    .iter()
                    .filter(|(k, _)| k.starts_with(&prefix))
                    .eq(next.skills.iter().filter(|(k, _)| k.starts_with(&prefix)))
            {
                continue;
            }
            let has = |key: &str| {
                details
                    .iter()
                    .any(|p| p[key].as_array().is_some_and(|a| !a.is_empty()))
            };
            changes.push(
                json!({"id":format!("{name}@{MARKET}"), "hasMcps":has("mcpServers"),
                "hasApps":false, "hasHooks":has("hooks"), "hasSkills":has("skills")}),
            );
        }
        changes
    }
}

fn writable() -> Result<RwLockWriteGuard<'static, Catalog>> {
    ensure!(
        env::var("CODEX_EXTENSION_MANAGEMENT").as_deref() == Ok("1"),
        "read-only catalog"
    );
    write_catalog()
}

pub(super) fn write_catalog() -> Result<RwLockWriteGuard<'static, Catalog>> {
    CATALOG
        .get()
        .context("uninitialized catalog")?
        .write()
        .map_err(|_| anyhow::anyhow!("catalog unavailable"))
}

pub fn plugin_config() -> Value {
    catalog().map_or_else(|_| json!({}), |c| c.plugin_config())
}

pub fn set_plugins_enabled(changes: &[(String, bool)], expected: Option<&Value>) -> Result<()> {
    let mut c = writable()?;
    let current = c.plugin_config();
    ensure!(
        expected.is_none_or(|value| value == &current),
        "stale configuration"
    );
    let mut settings = c.settings.clone();
    for (id, enabled) in changes {
        ensure!(current.get(id).is_some(), "unknown plugin");
        settings.set_enabled(id, *enabled);
    }
    c.commit(settings)
}

pub fn changes_catalog(method: &str, params: &Value) -> bool {
    match method {
        "plugin/install"
        | "plugin/uninstall"
        | "skills/config/write"
        | "skills/install"
        | "skills/uninstall"
        | "plugin/reconcile"
        | "marketplace/upgrade" => true,
        "skills/list" | "plugin/list" => {
            let flag = if method == "skills/list" {
                "forceReload"
            } else {
                "forceRefetch"
            };
            params[flag] == true
                && (env::var("CODEX_EXTENSION_MANAGEMENT").as_deref() == Ok("1")
                    || (method == "skills/list" && catalog().is_ok_and(|c| c.authored.enabled())))
        }
        _ => false,
    }
}

pub(super) fn mutate(method: &str, params: &Value) -> Result<Value> {
    ensure!(params.is_object() || params.is_null(), "invalid parameters");
    let mut c = if method == "skills/list" && params["forceReload"] == true {
        write_catalog()?
    } else {
        writable()?
    };
    if !matches!(
        method,
        "plugin/reconcile" | "marketplace/upgrade" | "skills/list" | "plugin/list"
    ) {
        return c.change(method, params);
    }

    // Validate the whole replacement before publishing anything, even on refresh.
    let mut next = match &c.mount {
        Some(root) => Catalog::load(root)?,
        None if c.authored.enabled() => Catalog::default(),
        None => anyhow::bail!("missing extension mount"),
    };
    next.load_authored(c.authored.clone())?;
    next.apply(c.settings.clone());
    next.validate_servers()?;
    let result = match method {
        "plugin/reconcile" => json!({"changedPlugins":c.changed_plugins(&next),
            "failedRemotePluginIds":[],"failedMaterializationRemotePluginIds":[]}),
        "marketplace/upgrade" => {
            ensure!(
                params["marketplaceName"].is_null() || params["marketplaceName"] == MARKET,
                "unknown marketplace"
            );
            let path = next.marketplace.as_ref().context("missing marketplace")?;
            json!({"selectedMarketplaces":[MARKET],"upgradedRoots":[path],"errors":[]})
        }
        _ => next.query(method, params)?,
    };
    *c = next;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marketplace_selection_applies_to_mentions_tools_and_queries() -> Result<()> {
        let root = env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        let plugin = root.join("marketplace/plugins/news");
        let skill = plugin.join("skills/digest");
        fs::create_dir_all(&skill)?;
        fs::create_dir_all(plugin.join(".codex-plugin"))?;
        fs::write(
            plugin.join(".codex-plugin/plugin.json"),
            r#"{"name":"news","version":"1"}"#,
        )?;
        let path = skill.join("SKILL.md");
        fs::write(&path, "---\ndescription: Summarize.\n---\nFirst")?;
        let mut c = Catalog::load(&root)?;
        c.apply(Settings::default());
        let mention = json!({"type":"mention","name":"news","path":"plugin://news@wasix"});
        let explicit = json!({"type":"skill","name":"news:digest","path":path});
        let listed = |c: &Catalog| -> Result<Value> {
            Ok(c.query("skills/list", &json!({}))?["data"][0]["skills"].clone())
        };
        assert!(c.expand(&mention).is_err() && c.expand(&explicit).is_err());
        assert_eq!(listed(&c)?, json!([]));
        let found = c.query("plugin/search", &json!({"searchTerm":"NEW"}))?;
        assert_eq!(found["data"][0]["plugin"]["installed"], false);
        assert!(
            c.query("plugin/search", &json!({"searchTerm":"x","cursor":"1"}))
                .is_err()
        );
        assert!(
            c.change(
                "plugin/install",
                &json!({"pluginName":"news","marketplacePath":"/data"})
            )
            .is_err()
        );
        let mut settings = Settings::default();
        settings.installed.insert("news@wasix".into(), true);
        c.apply(settings.clone());
        assert!(c.expand(&mention)?.contains("news:digest"));
        assert!(c.expand(&explicit)?.contains("First"));
        assert_eq!(listed(&c)?[0]["enabled"], true);
        assert!(c.changed_plugins(&c).is_empty());
        fs::write(&path, "---\ndescription: Summarize.\n---\nSecond")?;
        let mut refreshed = Catalog::load(&root)?;
        refreshed.apply(settings.clone());
        assert_eq!(c.changed_plugins(&refreshed)[0]["hasSkills"], true);
        assert!(refreshed.expand(&explicit)?.contains("Second"));
        settings.set_enabled("news@wasix", false);
        c.apply(settings.clone());
        assert!(!c.skills["news:digest"].enabled());
        assert!(c.expand(&mention).is_err() && c.expand(&explicit).is_err());
        settings.set_enabled("news@wasix", true);
        settings.set_enabled("news:digest", false);
        c.apply(serde_json::from_str(&serde_json::to_string(&settings)?)?);
        assert!(!c.expand(&mention)?.contains("news:digest"));
        assert!(c.expand(&explicit).is_err());
        assert_eq!(listed(&c)?[0]["enabled"], false);
        fs::remove_dir_all(root)?;
        Ok(())
    }
}
