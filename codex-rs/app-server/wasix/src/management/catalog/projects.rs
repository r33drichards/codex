use super::Catalog;
use super::name;
use super::page;
use crate::storage::Store;
use anyhow::Context;
use anyhow::Result;
use anyhow::bail;
use anyhow::ensure;
use codex_protocol::ThreadId;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::path::Component;
use std::path::Path;
use uuid::Uuid;

fn roots(p: &Value) -> Result<Value> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for value in p["roots"].as_array().context("missing roots")? {
        let raw = value["path"].as_str().context("root path")?;
        let path = Path::new(raw);
        ensure!(
            path.is_absolute()
                && !raw.contains('\0')
                && !path.components().any(|c| c == Component::ParentDir)
                && seen.insert(path),
            "invalid or duplicate root"
        );
        out.push(json!({"path":raw}));
    }
    Ok(Value::Array(out))
}

fn metadata(p: &Value) -> Result<Value> {
    let meta: Option<BTreeMap<String, String>> = serde_json::from_value(p["metadata"].clone())?;
    Ok(json!(meta.unwrap_or_default()))
}

impl Catalog {
    // Compute recency from committed history. This avoids a second write after
    // every turn and ignores archived threads even if they were recently active.
    fn project_rows(&self, store: &Store) -> Result<Vec<Value>> {
        let mut rows = self.projects.clone();
        if !rows.is_empty() {
            for id in store.ids()? {
                let s = store.load(id)?;
                if !s.archived
                    && let Some(key) = self.assignment(&id.to_string(), &s)
                    && let Some(row) = rows.iter_mut().find(|r| r["id"] == key)
                {
                    let recency = s
                        .turns
                        .last()
                        .and_then(|t| t["completedAt"].as_u64())
                        .or(s.created_at);
                    row["recencyAt"] = json!(row["recencyAt"].as_u64().max(recency));
                }
            }
        }
        Ok(rows)
    }

    fn project_list(&self, store: &Store, p: &Value) -> Result<Value> {
        let mut rows = self.project_rows(store)?;
        ensure!(
            !p["sortKey"].is_null() || p["sortDirection"].is_null(),
            "missing sortKey"
        );
        ensure!(
            p["sortDirection"].is_null()
                || matches!(p["sortDirection"].as_str(), Some("asc" | "desc")),
            "unknown direction"
        );
        if p["sortKey"] == "recencyAt" {
            rows.sort_by(
                |a, b| match (a["recencyAt"].as_u64(), b["recencyAt"].as_u64()) {
                    (Some(x), Some(y)) if p["sortDirection"] == "asc" => x.cmp(&y),
                    (x, y) => y.cmp(&x),
                },
            );
        } else {
            ensure!(
                p["sortKey"].is_null() || p["sortKey"] == "position",
                "unknown sortKey"
            );
            if p["sortDirection"] == "desc" {
                rows.reverse();
            }
        }
        page(rows, p)
    }

    fn read_project(&self, store: &Store, id: &str) -> Result<Value> {
        let project = self
            .project_rows(store)?
            .into_iter()
            .find(|r| r["id"] == id)
            .context("unknown project")?;
        Ok(json!({"project":project}))
    }

    pub(super) fn projects_request(
        mut self,
        store: &Store,
        method: &str,
        p: &Value,
    ) -> Result<(Value, Vec<Value>)> {
        let mut affected = Vec::<String>::new();
        let now = crate::millis() / 1000;
        let (id, change, reply) = if matches!(method, "project/create" | "project/import") {
            let key = p["idempotencyKey"]
                .as_str()
                .filter(|v| !v.trim().is_empty() && v.len() <= 512)
                .context("invalid idempotencyKey")?;
            if let Some(id) = self.keys.get(key) {
                return Ok((self.read_project(store, id)?, vec![]));
            }
            let id = Uuid::now_v7().to_string();
            if method == "project/import" {
                let members: Option<Vec<String>> = serde_json::from_value(p["threads"].clone())?;
                affected = members.unwrap_or_default();
                let mut seen = HashSet::new();
                for k in &affected {
                    let tid = ThreadId::from_string(k)?;
                    ensure!(
                        tid.to_string() == *k && seen.insert(k),
                        "invalid or repeated member"
                    );
                    let s = store.load(tid)?;
                    self.imports
                        .insert(k.clone(), (s.info.project_revision, id.clone()));
                }
            }
            self.keys.insert(key.to_owned(), id.clone());
            self.projects.push(json!({"id":id,"name":name(p)?,"roots":roots(p)?,"metadata":metadata(p)?,"createdAt":now,"updatedAt":now,"recencyAt":null}));
            let reply = self.read_project(store, &id)?;
            (id, "created", reply)
        } else {
            if method == "project/list" {
                return Ok((self.project_list(store, p)?, vec![]));
            }
            let id = p["projectId"]
                .as_str()
                .context("missing project")?
                .to_owned();
            let index = self
                .projects
                .iter()
                .position(|r| r["id"] == id)
                .context("unknown project")?;
            match method {
                "project/read" => return Ok((self.read_project(store, &id)?, vec![])),
                "project/delete" => {
                    for tid in store.ids()? {
                        let s = store.load(tid)?;
                        if !s.archived && self.assignment(&tid.to_string(), &s) == Some(id.as_str())
                        {
                            affected.push(tid.to_string());
                        }
                    }
                    self.projects.remove(index);
                    // Retain import overrides so deleting an imported project
                    // cannot resurrect a prior membership in another project.
                    (id, "deleted", json!({}))
                }
                "project/move" => {
                    let row = self.projects.remove(index);
                    let dest = if p["beforeProjectId"].is_null() {
                        self.projects.len()
                    } else {
                        self.projects
                            .iter()
                            .position(|r| r["id"] == p["beforeProjectId"])
                            .context("unknown destination")?
                    };
                    if dest == index {
                        return Ok((json!({}), vec![]));
                    }
                    self.projects.insert(dest, row);
                    (id, "updated", json!({}))
                }
                "project/update" => {
                    let mut row = self.projects[index].clone();
                    if !p["name"].is_null() {
                        row["name"] = json!(name(p)?);
                    }
                    if !p["roots"].is_null() {
                        row["roots"] = roots(p)?;
                    }
                    if !p["metadata"].is_null() {
                        row["metadata"] = metadata(p)?;
                    }
                    if row == self.projects[index] {
                        return Ok((self.read_project(store, &id)?, vec![]));
                    }
                    row["updatedAt"] = json!(now);
                    self.projects[index] = row;
                    let reply = self.read_project(store, &id)?;
                    (id, "updated", reply)
                }
                _ => bail!("unknown method"),
            }
        };
        self.save(store)?;
        let mut notices =
            vec![json!({"method":"project/changed","params":{"projectId":id,"changeType":change}})];
        let project = (change != "deleted").then_some(id);
        for thread in affected {
            notices.push(json!({"method":"thread/project/updated","params":{"threadId":thread,"projectId":project}}));
        }
        Ok((reply, notices))
    }
}
