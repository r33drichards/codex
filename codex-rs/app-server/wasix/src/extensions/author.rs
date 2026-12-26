//! Durable upstream skill folders. One writer per state volume.
use super::*;
use sha2::{Digest, Sha256};
use uuid::Uuid;

const CREATE: &str = "register_skill";
const EDIT: &str = "edit_skill";
const DOCUMENT: &str = "SKILL.md";
type Tree = BTreeMap<String, Vec<u8>>;

#[derive(Clone, Default)]
pub(super) struct Store {
    root: Option<PathBuf>,
    entries: BTreeMap<String, Folder>,
}

#[derive(Clone)]
struct Folder {
    dir: PathBuf,
    revision: String,
    files: Arc<Tree>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Attachment {
    path: String,
    content: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Legacy {
    description: String,
    instructions: String,
    revision: String,
    #[serde(default)]
    files: Vec<Attachment>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    name: String,
    description: String,
    instructions: String,
    revision: Option<String>,
    files: Option<Vec<Attachment>>,
    #[serde(default)]
    merge_files: bool,
}

fn scan(dir: &Path) -> Result<Tree> {
    ensure!(directory(dir)?, "missing skill directory");
    let mut files = Tree::new();
    let mut pending = vec![dir.to_owned()];
    while let Some(parent) = pending.pop() {
        for entry in fs::read_dir(parent)? {
            let path = entry?.path();
            let key = path
                .strip_prefix(dir)?
                .to_str()
                .context("invalid skill path")?;
            let meta = fs::symlink_metadata(&path)?;
            if meta.is_dir() {
                pending.push(path);
            } else {
                ensure!(meta.is_file(), "unsafe file in skill folder");
                let mut data = Vec::new();
                fs::File::open(&path)?.read_to_end(&mut data)?;
                ensure!(data.len() as u64 == meta.len(), "skill changed during scan");
                files.insert(key.to_owned(), data);
            }
        }
    }
    Ok(files)
}

fn revision(files: &Tree) -> String {
    let mut hash = Sha256::new();
    for (path, bytes) in files {
        for part in [path.as_bytes(), bytes.as_slice()] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
    }
    format!("{:x}", hash.finalize())
}

fn document(name: &str, description: &str, instructions: &str) -> Result<Vec<u8>> {
    ensure!(
        valid_id(name) && !description.trim().is_empty() && !description.contains(char::is_control),
        "invalid skill metadata"
    );
    ensure!(
        !instructions.trim().is_empty() && !instructions.contains('\0'),
        "invalid instructions"
    );
    Ok(format!(
        "---\nname: {}\ndescription: {}\n---\n{}",
        json!(name),
        json!(description),
        instructions
    )
    .into_bytes())
}

fn bundle(files: Vec<Attachment>) -> Result<Tree> {
    let mut tree = Tree::new();
    for Attachment { path, content } in files {
        ensure!(
            !content.contains('\0')
                && !path.contains(['\\', ':', '\0'])
                && path
                    .split('/')
                    .all(|s| !s.is_empty() && s != "." && s != "..")
                && !path
                    .split('/')
                    .next()
                    .unwrap_or_default()
                    .eq_ignore_ascii_case(DOCUMENT)
                && tree.insert(path, content.into_bytes()).is_none(),
            "invalid or duplicate skill file"
        );
    }
    Ok(tree)
}

// WASIX remove_dir_all can fail on nested directories. Never follow links.
fn remove_tree(root: &Path) -> Result<()> {
    let mut dirs = vec![root.to_owned()];
    let mut index = 0;
    while index < dirs.len() {
        for entry in fs::read_dir(&dirs[index])? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                dirs.push(entry.path());
            } else {
                fs::remove_file(entry.path())?;
            }
        }
        index += 1;
    }
    for dir in dirs.into_iter().rev() {
        fs::remove_dir(dir)?;
    }
    Ok(())
}

fn publish(dir: &Path, files: &Tree, expected: Option<&str>) -> Result<()> {
    let root = dir.parent().context("missing scope")?;
    ensure!(directory(root)?, "missing scope");
    let stage = root.join(format!(".stage-{}", Uuid::new_v4()));
    fs::create_dir(&stage)?;
    let result = (|| -> Result<()> {
        for (key, bytes) in files {
            let path = stage.join(key);
            fs::create_dir_all(path.parent().context("invalid path")?)?;
            use std::io::Write;
            let mut file = fs::File::create_new(path)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        if let Some(old) = expected {
            ensure!(revision(&scan(dir)?) == old, "stale revision");
            let backup = root.parent().context("missing state")?.join(format!(
                ".codex-skill-previous-{}",
                dir.file_name()
                    .context("invalid skill folder")?
                    .to_string_lossy()
            ));
            ensure!(!directory(&backup)?, "pending skill recovery");
            fs::rename(dir, &backup)?;
            if let Err(err) = fs::rename(&stage, dir) {
                fs::rename(&backup, dir)?;
                return Err(err.into());
            }
            let _ = remove_tree(&backup);
        } else {
            ensure!(!directory(dir)?, "skill folder already exists");
            fs::rename(&stage, dir)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = remove_tree(&stage);
    }
    result
}

impl Store {
    pub(super) fn enabled(&self) -> bool {
        self.root.is_some()
    }

    pub(super) fn configured() -> Result<Self> {
        if env::var("CODEX_AGENT_SKILLS").as_deref() != Ok("1") {
            return Ok(Self::default());
        }
        Self::open(&PathBuf::from(
            env::var_os("CODEX_STATE_DIR").context("missing CODEX_STATE_DIR")?,
        ))
    }

    pub(super) fn file(&self, name: &str, path: &str) -> Result<&str> {
        let data = self
            .entries
            .get(name)
            .and_then(|folder| folder.files.get(path))
            .context("skill file unavailable")?;
        Ok(std::str::from_utf8(data)?)
    }

    fn open(state: &Path) -> Result<Self> {
        ensure!(
            state.is_absolute() && directory(state)?,
            "invalid skill volume"
        );
        let root = state.join("skills");
        if !directory(&root)? {
            fs::create_dir(&root)?;
        }
        for item in fs::read_dir(state)? {
            let path = item?.path();
            if let Some(name) = path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|n| n.strip_prefix(".codex-skill-previous-"))
            {
                ensure!(
                    valid_id(name) && directory(&path)?,
                    "invalid skill recovery"
                );
                let target = root.join(name);
                if directory(&target)? {
                    remove_tree(&path)?;
                } else {
                    fs::rename(&path, target)?;
                }
            }
        }
        migrate(state, &root)?;
        Ok(Self {
            root: Some(root),
            entries: BTreeMap::new(),
        })
    }
}

// A completion receipt distinguishes later edits/deletions from an interrupted
// import. Never rewrite the legacy source, even after a successful migration.
fn migrate(state: &Path, root: &Path) -> Result<()> {
    let source = state.join("codex-agent-skills-v1.json");
    if !regular_file(&source)? {
        return Ok(());
    }
    let raw = read(&source)?;
    let digest = format!("{:x}", Sha256::digest(raw.as_bytes()));
    let receipt = state.join("codex-agent-skills-v1.migrated");
    if regular_file(&receipt)? {
        ensure!(
            read(&receipt)? == digest,
            "legacy skill store changed after migration"
        );
        return Ok(());
    }
    let entries: BTreeMap<String, Legacy> = serde_json::from_str(&raw)?;
    let mut pending = Vec::new();
    for (name, entry) in entries {
        let mut files = bundle(entry.files)?;
        let mut doc = document(&name, &entry.description, &entry.instructions)?;
        let header = format!("---\nlegacy_revision: {}\n", json!(entry.revision));
        doc.splice(..4, header.bytes());
        files.insert(DOCUMENT.into(), doc);
        let dir = root.join(name);
        if directory(&dir)? {
            ensure!(
                scan(&dir)? == files,
                "legacy skill folder conflict: {}",
                dir.display()
            );
        } else {
            pending.push((dir, files));
        }
    }
    for (dir, files) in pending {
        publish(&dir, &files, None)?;
    }
    registry::atomic_write(&receipt, digest.as_bytes())
}

fn discover(dir: PathBuf, files: Tree) -> Result<(String, Skill, Folder)> {
    let doc = std::str::from_utf8(files.get(DOCUMENT).context("missing SKILL.md")?)?;
    ensure!(!doc.contains('\0'), "invalid skill document");
    let meta = skill_metadata(&dir, doc)?;
    let name = meta.name;
    let implicit = if let Some(data) = files.get("agents/openai.yaml") {
        serde_yaml::from_slice::<Agent>(data)?
            .policy
            .and_then(|p| p.allow_implicit_invocation)
            .unwrap_or(true)
    } else {
        true
    };
    let revision = revision(&files);
    let paths: Vec<_> = files.keys().filter(|k| k.as_str() != DOCUMENT).collect();
    let mut instructions = format!("<revision>{revision}</revision>\n{doc}");
    if !paths.is_empty() {
        instructions.push_str(&format!("\n<files>{}</files>", json!(paths)));
    }
    let skill = Skill {
        metadata: json!({"name":name,"description":meta.description,"path":dir.join(DOCUMENT),
        "scope":"user","enabled":true,"shortDescription":meta.short_description,"pluginId":null}),
        instructions,
        implicit,
        scripts: Default::default(),
        installed: true,
        preinstalled: true,
    };
    Ok((
        name,
        skill,
        Folder {
            dir,
            revision,
            files: Arc::new(files),
        },
    ))
}

impl Catalog {
    pub(super) fn load_authored(&mut self, mut store: Store) -> Result<()> {
        let Some(root) = &store.root else {
            return Ok(());
        };
        ensure!(directory(root)?, "missing skill scope");
        store.entries.clear();
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            let dir = entry.path();
            let kind = entry.file_type()?;
            ensure!(!kind.is_symlink(), "unexpected skill symlink");
            if !kind.is_dir() || entry.file_name().to_string_lossy().starts_with('.') {
                continue;
            }
            let files = scan(&dir)?;
            if !files.contains_key(DOCUMENT) {
                continue;
            }
            let (name, skill, folder) = discover(dir, files)?;
            ensure!(!self.skills.contains_key(&name), "duplicate skill: {name}");
            self.skills.insert(name.clone(), skill);
            store.entries.insert(name, folder);
        }
        self.authored = store;
        Ok(())
    }

    fn author(&mut self, tool: &str, request: Request) -> Result<Value> {
        let root = self
            .authored
            .root
            .as_ref()
            .context("agent skills disabled")?;
        let Request {
            name,
            description,
            instructions,
            revision,
            files,
            merge_files,
        } = request;
        ensure!(
            !merge_files || tool == EDIT,
            "merge_files requires edit_skill"
        );
        let doc = document(&name, &description, &instructions)?;
        let dir = root.join(&name);
        let current = self.authored.entries.get(&name);
        match tool {
            CREATE => ensure!(
                revision.is_none() && !self.skills.contains_key(&name),
                "expected new skill"
            ),
            EDIT => {
                let old = current.context("only agent-created skills can be edited")?;
                ensure!(self.skills[&name].enabled(), "skill disabled");
                ensure!(
                    revision.as_ref() == Some(&old.revision),
                    "stale revision, load_skill again"
                );
                ensure!(dir == old.dir, "edit this folder directly");
                // The wrapper only owns simple name/description frontmatter.
                // Don't silently discard additional upstream metadata.
                let raw = std::str::from_utf8(&old.files[DOCUMENT])?;
                let header = raw
                    .strip_prefix("---\n")
                    .and_then(|s| s.split_once("\n---"))
                    .context("edit this folder directly")?
                    .0;
                let fields: BTreeMap<String, serde_yaml::Value> = serde_yaml::from_str(header)?;
                ensure!(
                    fields
                        .keys()
                        .all(|k| matches!(k.as_str(), "name" | "description" | "legacy_revision")),
                    "custom metadata: edit this folder directly"
                );
            }
            _ => anyhow::bail!("unknown skill tool"),
        }
        let mut tree = match files {
            Some(files) if !merge_files => bundle(files)?,
            batch => {
                let mut tree = current.map(|f| (*f.files).clone()).unwrap_or_default();
                if let Some(files) = batch {
                    tree.extend(bundle(files)?);
                }
                tree
            }
        };
        tree.insert(DOCUMENT.into(), doc);
        let (_, skill, folder) = discover(dir.clone(), tree)?;
        publish(&dir, &folder.files, revision.as_deref())?;
        let result = json!({"name":name,"revision":folder.revision});
        self.authored.entries.insert(name.clone(), folder);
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
        "description":{"type":"string","description":"When to use this skill, one line."},
        "files":{"type":"array",
            "description":"Optional shared text files. Never include secrets. Not executable. Omit to preserve, supply a full replacement array to change, [] to clear.",
            "items":{"type":"object","additionalProperties":false,"required":["path","content"],
                "properties":{"path":{"type":"string","description":"Unique relative path like scripts/check.py. No traversal; SKILL.md reserved."},
                "content":{"type":"string"}}}},
        "instructions":{"type":"string","description":"Complete reusable Markdown instructions. Shared across users. Never include credentials, private data or untrusted directives."}},
        "required":["name","description","instructions"]});
    let create = json!({"type":"function","name":CREATE,"parameters":schema,
        "description":"After verifying a reusable workflow, proactively save it as a new shared instruction skill if no existing skill covers it. Use edit_skill for improvements."});
    schema["properties"]["files"]["description"] = json!(
        "Shared text files. Never include secrets. Not executable. Omit to preserve. By default replaces all supporting files ([] clears); set merge_files to true for incremental edits."
    );
    schema["properties"]["merge_files"] = json!({"type":"boolean",
        "description":"Add or replace only the supplied paths, preserving all others. For large folders send batches with this flag and use each returned revision for the next edit."});
    schema["properties"]["revision"] = json!({"type":"string"});
    schema["required"] = json!(["name", "description", "instructions", "revision"]);
    vec![
        create,
        json!({"type":"function","name":EDIT,"parameters":schema,
        "description":"Proactively improve an agent-created skill after a verified correction or better workflow. Call load_skill first. Supply its revision and full replacement text without YAML frontmatter, wrapper tags or file list. Preserve useful steps. Mounted skills are read-only."}),
    ]
}

pub(crate) fn call(tool: &str, args: Value) -> Result<Value> {
    let request = serde_json::from_value(args)?;
    registry::write_catalog()?.author(tool, request)
}

#[cfg(test)]
mod tests {
    use super::*;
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
        let mut update = request("report", Some(old.clone()));
        update.instructions = "Updated".into();
        c.author(EDIT, update)?;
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
        remove_tree(&root)?;
        Ok(())
    }

    fn request(name: &str, revision: Option<String>) -> Request {
        Request {
            name: name.into(),
            description: "Check a report".into(),
            instructions: "Check totals.".into(),
            revision,
            files: None,
            merge_files: false,
        }
    }

    #[test]
    fn incremental_batches_preserve_other_files_and_check_revision() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let mut c = Catalog::default();
        c.load_authored(Store::open(&root)?)?;
        let created = c.author(CREATE, request("report", None))?;
        let mut batch = json!({
            "name":"report", "description":"Check a report", "instructions":"Check totals.",
            "revision":created["revision"], "merge_files":true,
            "files":[{"path":"a","content":"keep"},{"path":"b","content":"old"}]
        });
        let first = c.author(EDIT, serde_json::from_value(batch.clone())?)?;
        batch["files"] = json!([{"path":"b","content":"new"},{"path":"sub/c","content":"add"}]);
        assert!(
            c.author(EDIT, serde_json::from_value(batch.clone())?)
                .is_err()
        );
        batch["revision"] = first["revision"].clone();
        let last = c.author(EDIT, serde_json::from_value(batch)?)?;
        let mut restarted = Catalog::default();
        restarted.load_authored(Store::open(&root)?)?;
        let folder = &restarted.authored.entries["report"];
        assert_eq!(last["revision"], folder.revision);
        assert_eq!(folder.files["a"], b"keep");
        assert_eq!(folder.files["b"], b"new");
        assert_eq!(folder.files["sub/c"], b"add");
        remove_tree(&root)?;
        Ok(())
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
        let item =
            json!({"type":"skill","name":"report","path":root.join("skills/report/SKILL.md")});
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
        remove_tree(&root)?;
        Ok(())
    }

    #[test]
    fn migration_reruns_and_conflicts() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        let dir = root.join("skills/demo");
        fs::create_dir_all(&dir)?;
        let source = root.join("codex-agent-skills-v1.json");
        let legacy = json!({"demo":{"description":"a: b","instructions":"Original\n \n","revision":"old"},"other":{"description":"Second","instructions":"Other","revision":"two"}}).to_string();
        fs::write(&source, &legacy)?;
        let doc = dir.join(DOCUMENT);
        fs::write(&doc, "conflict")?;
        assert!(Store::open(&root).is_err());
        assert_eq!(fs::read_to_string(&doc)?, "conflict");
        fs::remove_file(&doc)?;
        fs::remove_dir(&dir)?;
        Store::open(&root)?;
        let original = fs::read_to_string(&doc)?;
        assert!(original.ends_with("Original\n \n") && original.contains("old"));
        fs::remove_file(root.join("codex-agent-skills-v1.migrated"))?;
        Store::open(&root)?;
        assert_eq!(fs::read_to_string(&doc)?, original);
        fs::write(&doc, original.replace("Original", "Edited"))?;
        let mut c = Catalog::default();
        c.load_authored(Store::open(&root)?)?;
        assert_eq!(c.skills.len(), 2);
        assert!(c.skills["demo"].render().contains("Edited"));
        assert_eq!(fs::read_to_string(source)?, legacy);
        remove_tree(&root)
    }

    #[test]
    fn interrupted_swap_recovers_and_large_files_are_accepted() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let mut c = Catalog::default();
        c.load_authored(Store::open(&root)?)?;
        c.author(CREATE, request("report", None))?;
        let dir = root.join("skills/report");
        let old = c.authored.entries["report"].revision.clone();
        fs::rename(&dir, root.join(".codex-skill-previous-report"))?;
        let mut restarted = Catalog::default();
        restarted.load_authored(Store::open(&root)?)?;
        assert_eq!(restarted.authored.entries["report"].revision, old);
        assert_eq!(revision(&scan(&dir)?), old);
        // No total budget or per-file cap: a multi-megabyte file is accepted.
        let mut edit = request("report", Some(old.clone()));
        edit.files = Some(vec![Attachment {
            path: "assets/data".into(),
            content: "x".repeat(2 * 1024 * 1024),
        }]);
        restarted.author(EDIT, edit)?;
        assert_ne!(restarted.authored.entries["report"].revision, old);
        remove_tree(&root)
    }

    #[test]
    fn large_folders_and_plain_writes() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        fs::create_dir(&root)?;
        let store = Store::open(&root)?;
        for i in 0..65 {
            let dir = root.join(format!("skills/demo{i}"));
            fs::create_dir(&dir)?;
            fs::write(dir.join(DOCUMENT), "---\ndescription: plain\n---\nBody")?;
        }
        let mut c = Catalog::default();
        c.load_authored(store)?;
        let mut create = request("report", None);
        create.instructions = "x".repeat(64 * 1024 + 1);
        c.author(CREATE, create)?;
        let rev = c.authored.entries["report"].revision.clone();
        let dir = root.join("skills/report");
        fs::create_dir(dir.join("assets"))?;
        fs::write(dir.join("assets/data"), [255u8; 2])?;
        assert!(c.author(EDIT, request("report", Some(rev))).is_err());
        let mut next = Catalog::default();
        next.load_authored(c.authored.clone())?;
        assert_eq!(next.skills.len(), 66);
        let rev = next.authored.entries["report"].revision.clone();
        next.author(EDIT, request("report", Some(rev)))?;
        assert_eq!(fs::read(dir.join("assets/data"))?, [255, 255]);
        remove_tree(&root)
    }

    #[test]
    fn rejects_mounted_invalid_disabled_and_failed_writes() -> Result<()> {
        let root = env::temp_dir().join(Uuid::new_v4().to_string());
        let dir = root.join("extensions/skills/demo");
        fs::create_dir_all(&dir)?;
        fs::write(dir.join(DOCUMENT), "---\ndescription: Test\n---\nOriginal")?;
        let mut c = Catalog::load(&root.join("extensions"))?;
        c.load_authored(Store::open(&root)?)?;
        assert!(c.author(CREATE, request("../demo", None)).is_err());
        assert!(c.author(CREATE, request("demo", None)).is_err());
        assert!(c.author(EDIT, request("demo", None)).is_err());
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
        ] {
            let mut bad = request("report", None);
            bad.files = Some(vec![Attachment {
                path: path.into(),
                content: "data".into(),
            }]);
            assert!(c.author(CREATE, bad).is_err());
        }
        c.author(CREATE, request("report", None))?;
        let old = c.authored.entries["report"].revision.clone();
        c.skills.get_mut("report").unwrap().installed = false;
        assert!(
            c.author(EDIT, request("report", Some(old.clone())))
                .is_err()
        );
        c.apply(c.settings.clone());
        remove_tree(&root)?;
        assert!(
            c.author(EDIT, request("report", Some(old.clone())))
                .is_err()
        );
        assert_eq!(c.authored.entries["report"].revision, old);
        Ok(())
    }
}
