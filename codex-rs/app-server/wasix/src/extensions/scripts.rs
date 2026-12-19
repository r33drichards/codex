//! Only execute code in the operator's catalog. Clients and models choose
//! existing entries by exact name, never a path or source string.
use super::{Skill, catalog, directory, read, valid_id};
use crate::{mcp::Mcp, quickjs};
use anyhow::{Context, Result, ensure};
use codex_core::NestedTools;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

pub(crate) const TOOL: &str = "run_skill_script";

#[derive(Clone, Default, PartialEq)]
pub(super) struct Scripts(BTreeMap<String, String>);

impl Scripts {
    pub(super) fn load(skill_dir: &Path) -> Result<Self> {
        let root = skill_dir.join("scripts");
        if !quickjs::skill_scripts_enabled() || !directory(&root)? {
            return Ok(Self::default());
        }
        Self::read_dir(&root)
    }

    fn read_dir(root: &Path) -> Result<Self> {
        let mut scripts = Self::default();
        let mut bytes = 0;
        for (index, entry) in fs::read_dir(root)?.enumerate() {
            ensure!(index < 128, "too many script entries");
            let entry = entry?;
            let kind = entry.file_type()?;
            ensure!(!kind.is_symlink(), "unexpected script symlink");
            let name = entry.file_name();
            let name = name.to_str().context("invalid script name")?;
            if !kind.is_file() || !(name.ends_with(".js") || name.ends_with(".ts")) {
                continue;
            }
            ensure!(
                valid_id(name) && scripts.0.len() < 8,
                "invalid script entry"
            );
            let source = read(&entry.path())?;
            bytes += source.len();
            ensure!(
                source.len() <= 24 * 1024 && bytes <= 64 * 1024,
                "oversized scripts"
            );
            scripts.0.insert(name.to_owned(), source);
        }
        Ok(scripts)
    }
}

/// Block automatic recovery if the active script inventory or code changed.
pub fn script_digest(hash: &mut Sha256) {
    let Ok(catalog) = catalog() else { return };
    for (name, skill) in &catalog.skills {
        if !skill.enabled() {
            continue;
        }
        for (file, source) in &skill.scripts.0 {
            // The scanner rejects NUL bytes. Both maps have stable key order.
            hash.update(b"skill-script\0");
            hash.update([skill.implicit as u8]);
            for field in [name, file, source] {
                hash.update(field);
                hash.update([0]);
            }
        }
    }
}

/// Each parent turn starts with an empty selection. Only validated skill
/// items in its initial input or steering grant explicit access, never model text,
/// history, plugin mentions or events.
#[derive(Default)]
pub(crate) struct Selection(BTreeMap<String, String>);

impl Selection {
    pub(crate) fn extend(&mut self, items: &[Value]) -> bool {
        let mut changed = false;
        for item in items {
            if item["type"] == "skill"
                && let Some(name) = item["name"].as_str()
                && let Some(path) = item["path"].as_str()
                && self.0.get(name).is_none_or(|prior| prior != path)
            {
                self.0.insert(name.to_owned(), path.to_owned());
                changed = true;
            }
        }
        changed
    }
}

fn available(name: &str, skill: &Skill, selected: Option<&Selection>) -> bool {
    skill.enabled()
        && !skill.scripts.0.is_empty()
        && selected.is_none_or(|selection| {
            skill.implicit
                || selection
                    .0
                    .get(name)
                    .is_some_and(|path| skill.metadata["path"] == path.as_str())
        })
}

fn inventory(selected: Option<&Selection>) -> BTreeMap<String, Vec<String>> {
    if !quickjs::skill_scripts_enabled() {
        return BTreeMap::new();
    }
    let Ok(catalog) = catalog() else {
        return BTreeMap::new();
    };
    catalog
        .skills
        .iter()
        .filter(|(name, s)| available(name, s, selected))
        .map(|(name, s)| (name.clone(), s.scripts.0.keys().cloned().collect()))
        .collect()
}

pub(crate) fn list() -> Value {
    json!({"scripts":inventory(None)})
}

pub(crate) fn definition(selected: &Selection) -> Option<Value> {
    let scripts = inventory(Some(selected));
    if scripts.is_empty() {
        return None;
    }
    Some(json!({
        "type":"function","name":TOOL,"strict":false,
        "description":format!("Run an installed skill script in QuickJS with a JSON arguments object. Follow the skill instructions in the input or use load_skill for usage. Scripts can call authorized MCP tools. Available filenames by skill: {}", json!(scripts)),
        "parameters":{
            "type":"object","properties":{
                "name":{"type":"string","enum":scripts.keys().collect::<Vec<_>>()},
                "script":{"type":"string"},
                "arguments":{"type":"object"}
            },"required":["name","script","arguments"],"additionalProperties":false
        }
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request<'a> {
    thread_id: Option<&'a str>,
    name: &'a str,
    script: &'a str,
    #[serde(alias = "input")]
    arguments: Value,
}

fn source(params: &Value, selected: Option<&Selection>) -> Result<String> {
    let request = Request::deserialize(params)?;
    ensure!(
        request.thread_id.is_some() == selected.is_none() && request.arguments.is_object(),
        "invalid skill script request"
    );
    let catalog = catalog()?;
    let script = catalog
        .skills
        .get(request.name)
        .filter(|s| available(request.name, s, selected))
        .and_then(|s| s.scripts.0.get(request.script))
        .context("skill script unavailable")?;
    // Encode a JSON string literal and parse it as data. This also preserves
    // own properties like "__proto__" that JS object literals treat specially.
    let data = serde_json::to_string(&request.arguments.to_string())?;
    Ok(format!(
        "const skillArgs = JSON.parse({data});\nglobalThis.skillInput = skillArgs;\n{script}"
    ))
}

pub(crate) async fn run(
    params: &Value,
    remote: &mut Mcp,
    turn: Option<(&Selection, &mut NestedTools)>,
) -> Result<Value> {
    let (selected, nested) = turn.unzip();
    let code = source(params, selected)?;
    // Skill scripts never inherit an operator-enabled app-server self-pipe.
    quickjs::execute_source(code, remote, nested, None).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_approval_requires_a_matching_skill_item_for_this_turn() {
        let skill_path = "/extensions/skills/report/SKILL.md";
        let mut skill = Skill {
            metadata: json!({"enabled":true,"path":skill_path}),
            instructions: String::new(),
            implicit: false,
            scripts: Scripts(BTreeMap::from([("run.ts".into(), "console.log(1)".into())])),
            preinstalled: true,
            installed: true,
        };
        let mut selected = Selection::default();
        assert!(selected.extend(&[json!({
            "type":"skill", "name":"report", "path":skill_path
        })]));
        assert!(!selected.extend(&[json!({"type":"text","text":"continue"})]));
        assert!(available("report", &skill, None));
        assert!(available("report", &skill, Some(&selected)));
        for input in [
            json!({"type":"text","text":"$report"}),
            json!({"type":"mention","name":"report","path":skill_path}),
            json!({"type":"skill","name":"report","path":"/other"}),
            json!({"type":"skill","name":"other","path":skill_path}),
        ] {
            let mut denied = Selection::default();
            denied.extend(&[input]);
            assert!(!available("report", &skill, Some(&denied)));
        }
        skill.metadata["enabled"] = json!(false);
        assert!(!available("report", &skill, Some(&selected)));
        assert!(!available("report", &skill, None));
    }

    #[test]
    fn scan_only_bounded_scripts() -> Result<()> {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        fs::create_dir(&dir)?;
        fs::write(dir.join("test.sh"), "ignored")?;
        fs::write(dir.join("run.ts"), "console.log(skillArgs)")?;
        let scripts = Scripts::read_dir(&dir)?;
        assert_eq!(scripts.0.len(), 1);
        assert_eq!(scripts.0["run.ts"], "console.log(skillArgs)");
        fs::write(dir.join("run.js"), " ".repeat(24 * 1024 + 1))?;
        assert!(Scripts::read_dir(&dir).is_err());
        for index in 0..8 {
            fs::write(dir.join(format!("{index}.js")), "1")?;
        }
        fs::remove_file(dir.join("run.js"))?;
        assert!(Scripts::read_dir(&dir).is_err());
        // On WASIX, deleting entries while iterating can skip siblings.
        let entries = fs::read_dir(&dir)?.collect::<std::io::Result<Vec<_>>>()?;
        for entry in entries {
            fs::remove_file(entry.path())?;
        }
        fs::remove_dir(dir)?;
        Ok(())
    }
}
