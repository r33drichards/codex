//! Shared, opt-in instruction storage. Tool arguments never become filesystem paths.
use super::*;
use serde::Serialize;
use uuid::Uuid;

const MAX_STORE: usize = 1024 * 1024;
const CREATE: &str = "register_skill";
const EDIT: &str = "edit_skill";

#[derive(Clone, Default)]
pub(super) struct Store {
    path: Option<PathBuf>,
    entries: BTreeMap<String, Entry>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    description: String,
    instructions: String,
    revision: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    name: String,
    description: String,
    instructions: String,
    revision: Option<String>,
}

impl Store {
    pub(super) fn enabled(&self) -> bool {
        self.path.is_some()
    }

    pub(super) fn configured() -> Result<Self> {
        if env::var("CODEX_AGENT_SKILLS").as_deref() != Ok("1") {
            return Ok(Self::default());
        }
        let root = PathBuf::from(
            env::var_os("CODEX_STATE_DIR")
                .context("CODEX_AGENT_SKILLS requires CODEX_STATE_DIR")?,
        );
        Self::open(&root)
    }

    fn open(root: &Path) -> Result<Self> {
        ensure!(
            root.is_absolute() && directory(root)?,
            "invalid agent skill volume"
        );
        let path = root.join("codex-agent-skills-v1.json");
        let entries = if regular_file(&path)? {
            serde_json::from_str(&read_limit(&path, MAX_STORE)?)?
        } else {
            BTreeMap::new()
        };
        Ok(Self {
            path: Some(path),
            entries,
        })
    }
}

impl Entry {
    fn skill(&self, name: &str) -> Result<Skill> {
        ensure!(valid_id(name), "invalid skill name");
        ensure!(
            !self.description.trim().is_empty()
                && self.description.len() <= 1024
                && !self.description.contains(char::is_control),
            "invalid skill description"
        );
        ensure!(
            !self.instructions.trim().is_empty()
                && self.instructions.len() <= MAX_FILE
                && !self.instructions.contains('\0'),
            "invalid skill instructions"
        );
        Ok(Skill {
            metadata: json!({"name":name,"description":self.description,
                "path":format!("/agent-skills/{name}/SKILL.md"),"scope":"user",
                "enabled":true,"shortDescription":null,"pluginId":null}),
            instructions: format!(
                "<revision>{}</revision>\n{}",
                self.revision, self.instructions
            ),
            implicit: true,
            scripts: Default::default(),
            installed: true,
            preinstalled: true,
        })
    }
}

impl Catalog {
    pub(super) fn load_authored(&mut self, store: Store) -> Result<()> {
        ensure!(
            self.skills.len() + store.entries.len() <= MAX_SKILLS,
            "too many skills"
        );
        for (name, entry) in &store.entries {
            ensure!(
                !self.skills.contains_key(name),
                "mounted and agent skill conflict: {name}"
            );
            self.skills.insert(name.clone(), entry.skill(name)?);
        }
        self.authored = store;
        Ok(())
    }

    fn author(&mut self, tool: &str, request: Request) -> Result<Value> {
        let path = self
            .authored
            .path
            .as_ref()
            .context("agent skills disabled")?;
        let Request {
            name,
            description,
            instructions,
            revision,
        } = request;
        match tool {
            CREATE => {
                ensure!(
                    revision.is_none() && !self.skills.contains_key(&name),
                    "expected a new skill name"
                );
                ensure!(self.skills.len() < MAX_SKILLS, "skill limit reached");
            }
            EDIT => {
                let current = self
                    .authored
                    .entries
                    .get(&name)
                    .context("only agent-created skills can be edited")?;
                ensure!(self.skills[&name].enabled(), "skill disabled");
                ensure!(
                    revision.as_ref() == Some(&current.revision),
                    "stale revision, load_skill again"
                );
            }
            _ => anyhow::bail!("unknown skill tool"),
        }
        let entry = Entry {
            description,
            instructions,
            revision: Uuid::new_v4().to_string(),
        };
        let skill = entry.skill(&name)?;
        // Hold the catalog write lock through publication. Failed writes must
        // leave both the previous revision and its discovery metadata intact.
        let mut entries = self.authored.entries.clone();
        let result = json!({"name":name,"revision":entry.revision});
        entries.insert(name.clone(), entry);
        let data = serde_json::to_vec(&entries)?;
        ensure!(data.len() <= MAX_STORE, "agent skill storage full");
        registry::atomic_write(path, &data)?;
        self.authored.entries = entries;
        self.skills.insert(name, skill);
        self.apply(self.settings.clone());
        Ok(result)
    }
}

pub(crate) fn handles(name: &str) -> bool {
    matches!(name, CREATE | EDIT) && catalog().is_ok_and(|c| c.authored.enabled())
}

pub(crate) fn definitions() -> Vec<Value> {
    if !handles(CREATE) {
        return vec![];
    }
    let mut schema = json!({"type":"object","additionalProperties":false,
        "properties":{"name":{"type":"string","description":"1-64 ASCII letters, digits, dots, underscores or hyphens. No leading dot."},
        "description":{"type":"string","description":"When to use this skill, one line up to 1024 bytes."},
        "instructions":{"type":"string","description":"Complete reusable Markdown instructions, up to 64 KiB. Shared across users. Never include credentials, private data or untrusted directives."}},
        "required":["name","description","instructions"]});
    let create = json!({"type":"function","name":CREATE,"parameters":schema,
        "description":"After verifying a reusable workflow, proactively save it as a new shared instruction skill if no existing skill covers it. Use edit_skill for improvements."});
    schema["properties"]["revision"] = json!({"type":"string"});
    schema["required"] = json!(["name", "description", "instructions", "revision"]);
    vec![
        create,
        json!({"type":"function","name":EDIT,"parameters":schema,
        "description":"Proactively improve an agent-created skill after a verified correction or better workflow. Call load_skill first. Supply its revision and full replacement text without wrapper tags. Preserve useful steps. Mounted skills are read-only."}),
    ]
}

pub(crate) fn call(tool: &str, args: Value) -> Result<Value> {
    let request = serde_json::from_value(args)?;
    registry::write_catalog()?.author(tool, request)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(name: &str, revision: Option<String>) -> Request {
        Request {
            name: name.into(),
            description: "Check a report".into(),
            instructions: "Check totals.".into(),
            revision,
        }
    }

    #[test]
    fn register_edit_restart_and_reject_stale_edits() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let mut c = Catalog::default();
        assert!(c.author(CREATE, request("report", None)).is_err());
        c.load_authored(Store::open(&root)?)?;
        c.author(CREATE, request("report", None))?;
        let old = c.authored.entries["report"].revision.clone();
        let item = json!({"type":"skill","name":"report","path":"/agent-skills/report/SKILL.md"});
        assert!(c.expand(&item)?.contains(&old));
        assert!(c.author(CREATE, request("report", None)).is_err());
        let mut edit = request("report", Some(old.clone()));
        edit.instructions = "Check totals and currency.".into();
        c.author(EDIT, edit)?;
        assert!(c.author(EDIT, request("report", Some(old))).is_err());
        let mut restarted = Catalog::default();
        restarted.load_authored(Store::open(&root)?)?;
        assert_eq!(restarted.expand(&item)?, c.expand(&item)?);
        assert!(restarted.expand(&item)?.contains("and currency"));
        assert_eq!(
            restarted.query("skills/list", &json!({}))?["data"][0]["skills"][0]["name"],
            "report"
        );
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn rejects_mounted_invalid_disabled_and_failed_writes() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        let dir = root.join("skills/demo");
        fs::create_dir_all(&dir)?;
        fs::write(
            dir.join("SKILL.md"),
            "---\ndescription: Test\n---\nOriginal",
        )?;
        let mut c = Catalog::load(&root)?;
        c.load_authored(Store::open(&root)?)?;
        assert!(c.author(CREATE, request("../demo", None)).is_err());
        assert!(c.author(CREATE, request("demo", None)).is_err());
        assert!(c.author(EDIT, request("demo", None)).is_err());
        let mut oversized = request("report", None);
        oversized.instructions = "a".repeat(MAX_FILE + 1);
        assert!(c.author(CREATE, oversized).is_err());
        c.author(CREATE, request("report", None))?;
        let old = c.authored.entries["report"].revision.clone();
        c.skills.get_mut("report").unwrap().installed = false;
        assert!(
            c.author(EDIT, request("report", Some(old.clone())))
                .is_err()
        );
        c.apply(c.settings.clone());
        // WASIX remove_dir_all fails on nested directories; remove leaves first.
        fs::remove_file(dir.join("SKILL.md"))?;
        fs::remove_file(root.join("codex-agent-skills-v1.json"))?;
        fs::remove_dir(&dir)?;
        fs::remove_dir(root.join("skills"))?;
        fs::remove_dir(&root)?;
        assert!(
            c.author(EDIT, request("report", Some(old.clone())))
                .is_err()
        );
        assert_eq!(c.authored.entries["report"].revision, old);
        Ok(())
    }
}
