//! The thread store has no SQLite. Publish one immutable catalog revision per
//! edit, so reordering and multi-thread imports have one commit point even
//! when independent socket workers share the volume.
use crate::storage::Snapshot;
use crate::storage::Store;
use crate::storage::directory;
use crate::storage::positive_id;
use crate::storage::read_record;
use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use codex_protocol::ThreadId;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::fs;
use uuid::Uuid;

mod projects;

const PINNED: &str = "01984de2-8f74-7c91-a3b2-5c5e937cf318";
const MAX_CATALOG: usize = 2 * 1024 * 1024;

#[derive(Serialize, Deserialize)]
struct Section {
    value: Value,
    members: Vec<(String, u64)>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Catalog {
    revision: usize,
    sections: Vec<Section>,
    projects: Vec<Value>,
    // Creation key -> stable project ID, including tombstones.
    keys: BTreeMap<String, String>,
    // An explicit edit in a later thread revision supersedes an import.
    imports: BTreeMap<String, (usize, String)>,
}

fn name(p: &Value) -> Result<&str> {
    p["name"]
        .as_str()
        .map(str::trim)
        .filter(|v| !v.is_empty() && v.len() <= 2048 && !v.chars().any(char::is_control))
        .context("invalid name")
}

fn appearance(p: &Value) -> Result<Value> {
    let a = &p["appearance"];
    if a.is_null() {
        return Ok(Value::Null);
    }
    ensure!(a.is_object(), "invalid appearance");
    for field in ["icon", "color"] {
        ensure!(
            a[field].is_null()
                || a[field].as_str().is_some_and(|s| !s.trim().is_empty()
                    && s.len() <= 64
                    && !s.chars().any(char::is_control)),
            "invalid section appearance"
        );
    }
    Ok(json!({"icon":a["icon"],"color":a["color"]}))
}

fn page(rows: Vec<Value>, p: &Value) -> Result<Value> {
    let limit = crate::history::limit(p, 25, 100)?;
    let start = if p["cursor"].is_null() {
        0
    } else {
        rows.iter()
            .position(|r| r["id"] == p["cursor"])
            .context("unknown cursor")?
            + 1
    };
    let end = (start + limit).min(rows.len());
    let next = (end < rows.len()).then(|| &rows[end - 1]["id"]);
    Ok(json!({"data":rows[start..end],"nextCursor":next}))
}

impl Catalog {
    pub(crate) fn load(store: &Store) -> Result<Self> {
        let root = store.root().join("catalog-v1");
        if root.try_exists()? {
            directory(&root)?;
            let mut latest = 0;
            for entry in fs::read_dir(&root)? {
                latest = latest.max(positive_id(
                    entry?.file_name().to_str().context("catalog slot")?,
                )?);
            }
            if latest > 0 {
                let bytes = read_record(&root.join(latest.to_string()), MAX_CATALOG)?;
                let state: Self = serde_json::from_slice(&bytes)?;
                ensure!(state.revision == latest, "wrong catalog revision");
                return Ok(state);
            }
        }
        Ok(Self {
            revision: 0,
            sections: vec![Section {
                value: json!({"id":PINNED,"name":"Pinned","appearance":null}),
                members: vec![],
            }],
            projects: vec![],
            keys: BTreeMap::new(),
            imports: BTreeMap::new(),
        })
    }

    fn save(&mut self, store: &Store) -> Result<()> {
        let root = store.root().join("catalog-v1");
        fs::create_dir_all(&root)?;
        directory(&root)?;
        self.revision += 1;
        let bytes = serde_json::to_vec(self)?;
        ensure!(bytes.len() <= MAX_CATALOG, "catalog full");
        store.publish(&root.join(self.revision.to_string()), &bytes)
    }

    pub(crate) fn project_id(&self, value: &Value) -> Result<Option<String>> {
        if value.is_null() || value == "" {
            return Ok(None);
        }
        let id = value.as_str().context("invalid project ID")?;
        ensure!(
            self.projects.iter().any(|p| p["id"] == id),
            "unknown project"
        );
        Ok(Some(id.to_owned()))
    }

    fn assignment<'a>(&'a self, id: &str, s: &'a Snapshot) -> Option<&'a str> {
        let project = match self.imports.get(id) {
            Some((rev, project)) if *rev == s.info.project_revision => project.as_str(),
            _ => s.info.project_id.as_deref()?,
        };
        self.projects
            .iter()
            .any(|p| p["id"] == project)
            .then_some(project)
    }

    // Return the server-owned section position for the list sort key.
    pub(crate) fn apply(&self, store: &Store, id: ThreadId, s: &mut Snapshot) -> Result<usize> {
        let key = id.to_string();
        s.info.project_id = self.assignment(&key, s).map(str::to_owned);
        if s.info.side_chat {
            let parent =
                ThreadId::from_string(s.info.forked_from.as_deref().context("side chat parent")?)?;
            if store.root().join(parent.to_string()).try_exists()? {
                s.attached_to = Some(parent);
            }
        }
        for section in &self.sections {
            if let Some((index, (_, time))) = section
                .members
                .iter()
                .enumerate()
                .find(|(_, (k, _))| k == &key)
            {
                s.section = section.value.clone();
                s.section_entered_at = Some(*time);
                return Ok(index);
            }
        }
        Ok(usize::MAX)
    }

    pub(crate) fn snapshot(store: &Store, id: ThreadId) -> Result<Snapshot> {
        let mut s = store.load(id)?;
        Self::load(store)?.apply(store, id, &mut s)?;
        Ok(s)
    }

    /// Model-context snapshot for turn execution (excludeTurns opens):
    /// upstream checkpoint-bounded load, no public transcript parse.
    pub(crate) fn snapshot_execution(store: &Store, id: ThreadId) -> Result<Snapshot> {
        let mut s = store.load_execution(id)?;
        Self::load(store)?.apply(store, id, &mut s)?;
        Ok(s)
    }

    fn move_thread(&mut self, store: &Store, p: &Value) -> Result<()> {
        let key = p["threadId"].as_str().context("missing thread")?;
        let id = ThreadId::from_string(key)?;
        ensure!(id.to_string() == key, "invalid thread");
        store.load(id)?;
        let target = p.get("sectionId").context("missing sectionId")?;
        let before = &p["beforeThreadId"];
        if let Some(anchor) = before.as_str() {
            store.load(ThreadId::from_string(anchor)?)?;
        }
        let mut time = crate::millis() / 1000;
        for section in &mut self.sections {
            if let Some(index) = section.members.iter().position(|(v, _)| v == key) {
                let (_, old) = section.members.remove(index);
                if section.value["id"] == *target {
                    time = old;
                }
            }
        }
        if target.is_null() {
            ensure!(before.is_null(), "cannot order unsectioned threads");
            return Ok(());
        }
        let section = self
            .sections
            .iter_mut()
            .find(|s| s.value["id"] == *target)
            .context("unknown section")?;
        let index = if before.is_null() {
            section.members.len()
        } else {
            section
                .members
                .iter()
                .position(|(v, _)| before == v)
                .context("unknown placement")?
        };
        section.members.insert(index, (key.to_owned(), time));
        Ok(())
    }
}

pub(crate) fn handles(method: &str) -> bool {
    matches!(
        method,
        "threadSection/list"
            | "threadSection/create"
            | "threadSection/update"
            | "threadSection/delete"
            | "thread/section/move"
            | "project/list"
            | "project/read"
            | "project/create"
            | "project/import"
            | "project/update"
            | "project/move"
            | "project/delete"
    )
}

pub(crate) fn request(store: &Store, method: &str, p: &Value) -> Result<(Value, Vec<Value>)> {
    let mut c = Catalog::load(store)?;
    let mut notices = Vec::new();
    let reply = match method {
        "threadSection/list" => {
            let rows = c.sections.into_iter().map(|s| s.value).collect();
            return Ok((page(rows, p)?, notices));
        }
        "threadSection/create" => {
            let section = json!({"id":Uuid::now_v7().to_string(),"name":name(p)?,"appearance":appearance(p)?});
            c.sections.push(Section {
                value: section.clone(),
                members: vec![],
            });
            json!({"section":section})
        }
        "threadSection/update" | "threadSection/delete" => {
            ensure!(p["sectionId"] != PINNED, "reserved section");
            let index = c
                .sections
                .iter()
                .position(|s| s.value["id"] == p["sectionId"])
                .context("unknown section")?;
            if method == "threadSection/delete" {
                c.sections.remove(index);
                json!({})
            } else {
                let section = &mut c.sections[index].value;
                section["name"] = json!(name(p)?);
                if p.get("appearance").is_some() {
                    section["appearance"] = appearance(p)?;
                }
                json!({"section":section})
            }
        }
        "thread/section/move" => {
            c.move_thread(store, p)?;
            notices.push(json!({"method":"thread/section/changed","params":{"threadId":p["threadId"],"sectionId":p["sectionId"]}}));
            json!({})
        }
        _ if method.starts_with("project/") => return c.projects_request(store, method, p),
        _ => bail!("unsupported catalog method"),
    };
    c.save(store)?;
    Ok((reply, notices))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::Change;
    use crate::management::list;
    use crate::storage::tests::with_store;

    #[test]
    fn conflicting_catalog_edits_never_replace_the_winner() -> Result<()> {
        with_store(|store, _| {
            let mut stale = Catalog::load(store)?;
            request(store, "threadSection/create", &json!({"name":"Work"}))?;
            assert!(stale.save(store).is_err());
            let (sections, _) = request(store, "threadSection/list", &json!({}))?;
            assert_eq!(sections["data"][1]["name"], "Work");
            assert!(request(store, "threadSection/delete", &json!({"sectionId":PINNED})).is_err());
            Ok(())
        })
    }

    #[test]
    fn project_import_is_atomic_and_retries_do_not_reassign_threads() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let mut p = json!({"name":"Work","roots":[],"idempotencyKey":"k","threads":[id,ThreadId::new()]});
            assert!(request(store, "project/import", &p).is_err());
            assert!(Catalog::load(store)?.projects.is_empty());
            p["threads"] = json!([id]);
            let (reply, notices) = request(store, "project/import", &p)?;
            assert_eq!(notices.len(), 2);
            let mut s = Catalog::snapshot(store, id)?;
            assert_eq!(json!(s.info.project_id), reply["project"]["id"]);
            s.info.project_revision = 1;
            s.info.project_id = None;
            store.save_info(id, 0, &[], &s.info)?;
            assert!(request(store, "project/import", &p)?.1.is_empty());
            assert!(Catalog::snapshot(store, id)?.info.project_id.is_none());
            Ok(())
        })
    }

    #[test]
    fn explicitly_selected_saved_side_chats_must_belong_to_the_parent() -> Result<()> {
        with_store(|store, id| {
            store.create_with_mode(id, None, None, true)?;
            let other = ThreadId::new();
            store.create(other)?;
            let fork = || -> Result<ThreadId> {
                let p =
                    json!({"threadId":id, "attachToSource":true,"threadSource":"tui_side_chat"});
                let Change::Fork(child) = super::super::request(store, "thread/fork", &p, None)?
                else {
                    bail!("expected a durable fork")
                };
                Ok(child)
            };
            let kept = fork()?;
            let removed = fork()?;
            let attached = list(store, &json!({"attachedToThreadId":id}), false)?;
            assert_eq!(attached["data"].as_array().unwrap().len(), 2);
            let mut p = json!({"threadId":id,"savedSideChatIds":[removed,other]});
            assert!(super::super::request(store, "thread/delete", &p, None).is_err());
            assert!(store.load(removed).is_ok());
            // A competing edit on the last member must roll back all staged removals.
            assert!(store.delete_group(&[(removed, 1), (kept, 0)]).is_err());
            assert!(store.load(removed).is_ok() && store.load(kept).is_ok());
            p["savedSideChatIds"] = json!([removed]);
            super::super::request(store, "thread/delete", &p, None)?;
            assert!(store.load(removed).is_err());
            assert!(store.load(id).is_err());
            assert!(store.load(other).is_ok());
            let survivor = Catalog::snapshot(store, kept)?;
            assert_eq!(survivor.info.forked_from, Some(id.to_string()));
            assert!(survivor.attached_to.is_none());
            Ok(())
        })
    }
}
