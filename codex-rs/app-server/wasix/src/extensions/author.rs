//! Shared, opt-in skill storage. Tool arguments never become filesystem paths.
use super::*;
use serde::Serialize;
use uuid::Uuid;

const MAX_STORE: usize = 1024 * 1024;
const MAX_FILES: usize = 32;
const MAX_BUNDLE: usize = 256 * 1024;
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    files: Vec<Attachment>,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Attachment {
    path: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    name: String,
    description: String,
    instructions: String,
    revision: Option<String>,
    files: Option<Vec<Attachment>>,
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

    pub(super) fn file(&self, name: &str, path: &str) -> Result<&str> {
        self.entries
            .get(name)
            .and_then(|entry| entry.files.iter().find(|file| file.path == path))
            .map(|file| file.content.as_str())
            .context("skill file unavailable")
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
        ensure!(self.files.len() <= MAX_FILES, "too many skill files");
        let mut paths = std::collections::BTreeSet::new();
        let mut total = 0;
        for file in &self.files {
            let path = file.path.as_str();
            ensure!(
                path.len() <= 256
                    && path.split('/').all(valid_id)
                    && !path
                        .split('/')
                        .next()
                        .unwrap_or_default()
                        .eq_ignore_ascii_case("SKILL.md")
                    && paths.insert(path),
                "invalid or duplicate skill file path"
            );
            ensure!(
                file.content.len() <= MAX_FILE && !file.content.contains('\0'),
                "invalid skill file"
            );
            total += file.content.len();
        }
        ensure!(total <= MAX_BUNDLE, "skill bundle too large");
        for path in &paths {
            for (i, _) in path.match_indices('/') {
                ensure!(
                    !paths.contains(&path[..i]),
                    "skill file conflicts with directory"
                );
            }
        }
        let mut instructions = format!(
            "<revision>{}</revision>\n{}",
            self.revision, self.instructions
        );
        if !paths.is_empty() {
            instructions.push_str(&format!("\n<files>{}</files>", json!(paths)));
        }
        Ok(Skill {
            metadata: json!({"name":name,"description":self.description,
                "path":format!("/agent-skills/{name}/SKILL.md"),"scope":"user",
                "enabled":true,"shortDescription":null,"pluginId":null}),
            instructions,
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
            mut files,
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
                if files.is_none() {
                    files = Some(current.files.clone());
                }
            }
            _ => anyhow::bail!("unknown skill tool"),
        }
        let entry = Entry {
            description,
            instructions,
            files: files.unwrap_or_default(),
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
        "files":{"type":"array","maxItems":MAX_FILES,
            "description":"Optional shared text files, 64 KiB each, 256 KiB total. Never include secrets. Not executable. Omit to preserve, supply a full replacement array to change, [] to clear.",
            "items":{"type":"object","additionalProperties":false,"required":["path","content"],
                "properties":{"path":{"type":"string","description":"Unique relative path like scripts/check.py, max 256 bytes. Slash-separated skill-name components; SKILL.md reserved."},
                "content":{"type":"string"}}}},
        "instructions":{"type":"string","description":"Complete reusable Markdown instructions, up to 64 KiB. Shared across users. Never include credentials, private data or untrusted directives."}},
        "required":["name","description","instructions"]});
    let create = json!({"type":"function","name":CREATE,"parameters":schema,
        "description":"After verifying a reusable workflow, proactively save it as a new shared instruction skill if no existing skill covers it. Use edit_skill for improvements."});
    schema["properties"]["revision"] = json!({"type":"string"});
    schema["required"] = json!(["name", "description", "instructions", "revision"]);
    vec![
        create,
        json!({"type":"function","name":EDIT,"parameters":schema,
        "description":"Proactively improve an agent-created skill after a verified correction or better workflow. Call load_skill first. Supply its revision and full replacement text without wrapper tags or file list. Preserve useful steps. Mounted skills are read-only."}),
    ]
}

pub(crate) fn call(tool: &str, args: Value) -> Result<Value> {
    let request = serde_json::from_value(args)?;
    registry::write_catalog()?.author(tool, request)
}

#[cfg(test)]
mod tests {
    #[test]
    fn files_follow_revision_and_survive_restart() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let path = root.join("codex-agent-skills-v1.json");
        fs::write(
            &path,
            json!({"legacy":{"description":"Old","instructions":"Original","revision":"v1"}})
                .to_string(),
        )?;
        let mut c = Catalog::default();
        c.load_authored(Store::open(&root)?)?;
        assert!(c.skills["legacy"].render().contains("Original"));
        let create = serde_json::from_value(json!({
            "name":"report","description":"Totals","instructions":"Check totals.",
            "files":[{"path":"scripts/check.py","content":"print(42)"}]
        }))?;
        c.author(CREATE, create)?;
        let read = json!({"name":"report","path":"scripts/check.py"});
        let rendered = c.load_skill(json!({"name":"report"}))?;
        assert_eq!(c.load_skill(json!({"name":"report","path":""}))?, rendered);
        let text = rendered["content"][0]["text"].as_str().unwrap();
        assert!(text.contains("scripts/check.py"));
        assert!(!text.contains("print(42)"));
        let old = c.authored.entries["report"].revision.clone();
        c.author(EDIT, request("report", Some(old.clone())))?;
        let mut stale = request("report", Some(old));
        stale.files = Some(vec![]);
        assert!(c.author(EDIT, stale).is_err());
        let mut restarted = Catalog::default();
        restarted.load_authored(Store::open(&root)?)?;
        assert_eq!(
            restarted.load_skill(read.clone())?["content"][0]["text"],
            "print(42)"
        );
        assert!(
            restarted
                .load_skill(json!({"name":"legacy","path":"scripts/check.py"}))
                .is_err()
        );
        let mut edit = request(
            "report",
            Some(restarted.authored.entries["report"].revision.clone()),
        );
        edit.files = Some(vec![Attachment {
            path: "scripts/check.py".into(),
            content: "new".into(),
        }]);
        restarted.author(EDIT, edit)?;
        assert_eq!(
            restarted.load_skill(read.clone())?["content"][0]["text"],
            "new"
        );
        let mut clear = request(
            "report",
            Some(restarted.authored.entries["report"].revision.clone()),
        );
        clear.files = Some(vec![]);
        restarted.author(EDIT, clear)?;
        assert!(restarted.load_skill(read).is_err());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn rejects_invalid_bundles_before_publication() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let mut c = Catalog::default();
        c.load_authored(Store::open(&root)?)?;
        let file = |path: &str, size| Attachment {
            path: path.into(),
            content: "x".repeat(size),
        };
        let mut reject = |files| {
            let mut create = request("report", None);
            create.files = Some(files);
            assert!(c.author(CREATE, create).is_err());
        };
        for path in [
            "",
            "/abs",
            "../x",
            "a/./x",
            "a//x",
            "x/",
            "a\\x",
            "C:/x",
            "SKILL.md",
            "skill.md/x",
            ".hidden",
        ] {
            reject(vec![file(path, 1)]);
        }
        reject(vec![file("x", 1), file("x", 2)]);
        reject(vec![file("x/y", 1), file("x", 2)]);
        reject(vec![file("x", MAX_FILE + 1)]);
        reject((0..=MAX_FILES).map(|i| file(&i.to_string(), 1)).collect());
        reject(
            (0..=MAX_BUNDLE / MAX_FILE)
                .map(|i| file(&i.to_string(), MAX_FILE))
                .collect(),
        );
        assert!(c.skills.is_empty());
        assert!(!root.join("codex-agent-skills-v1.json").exists());
        fs::remove_dir_all(root)?;
        Ok(())
    }

    use super::*;

    fn request(name: &str, revision: Option<String>) -> Request {
        Request {
            name: name.into(),
            description: "Check a report".into(),
            instructions: "Check totals.".into(),
            revision,
            files: None,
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
