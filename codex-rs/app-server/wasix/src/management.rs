//! Durable thread operations. Every mutation competes for the next immutable revision.
use crate::storage::{Snapshot, Store};
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

pub fn metadata(id: ThreadId, s: &Snapshot, ephemeral: bool) -> Value {
    let created = s.created_at.unwrap_or_else(|| crate::millis() / 1000);
    let updated = s
        .turns
        .last()
        .and_then(|t| t["completedAt"].as_u64())
        .unwrap_or(created);
    let preview: String = s
        .turns
        .first()
        .and_then(|t| t["items"][0]["content"][0]["text"].as_str())
        .unwrap_or_default()
        .chars()
        .take(120)
        .collect();
    json!({"id":id,"sessionId":id,"ephemeral":ephemeral,"preview":preview,
        "name":s.info.name,"gitInfo":s.info.git_info,"forkedFromId":s.info.forked_from,
        "historyMode":if ephemeral {"legacy"} else {"paginated"}, "reasoningEffort":s.effort,
        "model":s.model,
        "projectId":null,"modelProvider":"openai","createdAt":created,"updatedAt":updated,
        "status":{"type":"idle"},"cwd":"/","cliVersion":"0.1.0","source":"appServer","turns":[]})
}

fn snippet(s: &Snapshot, term: &str) -> Option<String> {
    for item in s
        .turns
        .iter()
        .filter_map(|t| t["items"].as_array())
        .flatten()
    {
        let texts = item["text"].as_str().into_iter().chain(
            item["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v["text"].as_str()),
        );
        for text in texts {
            if let Some(pos) = text.to_lowercase().find(term) {
                let start = text.floor_char_boundary(pos.min(text.len()).saturating_sub(48));
                return Some(text[start..].chars().take(240).collect());
            }
        }
    }
    None
}

fn id_filter(value: &Value) -> Result<Option<Vec<ThreadId>>> {
    let ids: Option<Vec<ThreadId>> = serde_json::from_value(value.clone())?;
    ensure!(
        ids.as_ref().is_none_or(|ids| ids.len() <= 100),
        "too many thread IDs"
    );
    Ok(ids)
}

fn list(store: &Store, p: &Value, search: bool) -> Result<Value> {
    ensure!(p["limit"].is_null() || p["limit"].is_u64(), "invalid limit");
    ensure!(
        p["archived"].is_null() || p["archived"].is_boolean(),
        "invalid archived filter"
    );
    ensure!(
        p["searchTerm"].is_null() || p["searchTerm"].is_string(),
        "invalid search"
    );
    ensure!(
        p["sortDirection"].is_null() || matches!(p["sortDirection"].as_str(), Some("asc" | "desc")),
        "invalid direction"
    );
    ensure!(p["currentAccountOnly"] != true, "no account-scoped storage");
    let limit = p["limit"].as_u64().unwrap_or(25);
    ensure!((1..=100).contains(&limit), "invalid page size");
    let term = p["searchTerm"].as_str().unwrap_or("").trim().to_lowercase();
    ensure!(!search || !term.is_empty(), "missing search term");
    let key = match p["sortKey"].as_str().unwrap_or("created_at") {
        "created_at" => "createdAt",
        "updated_at" | "recency_at" => "updatedAt",
        _ => anyhow::bail!("unknown sort"),
    };
    let included = id_filter(&p["includedThreadIds"])?;
    let excluded = id_filter(&p["excludedThreadIds"])?.unwrap_or_default();
    let filter = |key: &str, expected: &str| -> Result<bool> {
        let values: Option<Vec<String>> = serde_json::from_value(p[key].clone())?;
        Ok(values.is_none_or(|values| values.is_empty() || values.iter().any(|s| s == expected)))
    };
    ensure!(
        p["originators"].is_null() || p["originators"].as_array().is_some_and(Vec::is_empty),
        "unsupported originator filter"
    );
    let cwd = match &p["cwd"] {
        Value::Null => true,
        Value::String(path) => path == "/",
        Value::Array(paths) if paths.iter().all(Value::is_string) => {
            paths.iter().any(|path| path == "/")
        }
        _ => anyhow::bail!("invalid cwd filter"),
    };
    if !cwd
        || !p["sectionId"].is_null()
        || !filter("modelProviders", "openai")?
        || !filter("sourceKinds", "appServer")?
    {
        return Ok(json!({"data":[],"nextCursor":null,"backwardsCursor":null}));
    }
    let mut rows = Vec::new();
    for id in store.ids()? {
        if included.as_ref().is_some_and(|ids| !ids.contains(&id)) || excluded.contains(&id) {
            continue;
        }
        let s = store.load(id)?;
        if s.archived != (p["archived"] == true) {
            continue;
        }
        let thread = metadata(id, &s, false);
        let row = if search {
            let Some(snippet) = snippet(&s, &term) else {
                continue;
            };
            json!({"thread":thread,"snippet":snippet})
        } else {
            if ![&thread["name"], &thread["preview"]]
                .into_iter()
                .filter_map(Value::as_str)
                .any(|field| field.to_lowercase().contains(&term))
            {
                continue;
            }
            thread.clone()
        };
        rows.push((
            (thread[key].as_u64().unwrap_or_default(), id.to_string()),
            row,
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    if p["sortDirection"] != "asc" {
        rows.reverse();
    }
    let start = if p["cursor"].is_null() {
        0
    } else if let Some(raw) = p["cursor"].as_str().and_then(|c| c.strip_prefix("at:")) {
        // The timestamp alone is ambiguous when several threads were
        // opened in the same second. Preserve the full ordering key.
        let anchor: (u64, String) = serde_json::from_str(raw)?;
        rows.partition_point(|r| {
            if p["sortDirection"] == "asc" {
                r.0 < anchor
            } else {
                r.0 > anchor
            }
        })
    } else {
        rows.iter()
            .position(|r| p["cursor"] == r.0.1)
            .context("invalid cursor")?
            + 1
    };
    let end = (start + limit as usize).min(rows.len());
    let next = (end < rows.len()).then(|| rows[end - 1].0.1.clone());
    let backwards = rows.get(start).map(|r| format!("at:{}", json!(r.0)));
    let data: Vec<_> = rows.drain(start..end).map(|r| r.1).collect();
    Ok(json!({"data":data,"nextCursor":next,"backwardsCursor":backwards}))
}

pub enum Change {
    Reply(Value),
    Fork(ThreadId),
    Restore(ThreadId, Snapshot, Value),
}

pub fn request(
    store: &Store,
    method: &str,
    p: &Value,
    active: Option<(ThreadId, usize)>,
) -> Result<Change> {
    if matches!(method, "thread/list" | "thread/search") {
        return Ok(Change::Reply(list(store, p, method == "thread/search")?));
    }
    let id = ThreadId::from_string(p["threadId"].as_str().context("thread ID")?)?;
    ensure!(p["threadId"] == id.to_string(), "invalid ID");
    let s = store.load(id)?;
    let n = s.turns.len();
    let index = |key: &str| {
        s.turns
            .iter()
            .position(|t| t["id"] == p[key])
            .context("unknown turn")
    };
    if method == "thread/fork" {
        ensure!(
            p["excludeTurns"].is_null() || p["excludeTurns"].is_boolean(),
            "invalid excludeTurns"
        );
        ensure!(
            p["ephemeral"] != true && p["path"].is_null(),
            "only durable forks by ID are supported"
        );
        let keep = if !p["beforeTurnId"].is_null() {
            ensure!(p["lastTurnId"].is_null(), "ambiguous boundary");
            index("beforeTurnId")?
        } else if !p["lastTurnId"].is_null() {
            index("lastTurnId")? + 1
        } else {
            n
        };
        return Ok(Change::Fork(store.change(id, &s, keep, false, true)?));
    }
    ensure!(
        crate::journal::Journal::open(store, id)?.active().is_none(),
        "pending persistent turn"
    );
    if active.is_some_and(|a| a.0 == id) {
        ensure!(active == Some((id, s.revision)), "stale thread");
    }
    if matches!(method, "thread/archive" | "thread/unarchive") {
        let archive = method == "thread/archive";
        if archive != s.archived {
            store.change(id, &s, n, archive, false)?;
        }
        return Ok(Change::Reply(if archive {
            json!({})
        } else {
            json!({"thread":metadata(id,&s,false)})
        }));
    }
    ensure!(
        !s.archived && active == Some((id, s.revision)),
        "resume first"
    );
    let keep = if method == "thread/revert" {
        index("beforeTurnId")?
    } else {
        let count = p["numTurns"].as_u64().context("numTurns")?;
        ensure!(count > 0 && count <= n as u64, "invalid count");
        n - count as usize
    };
    store.change(id, &s, keep, false, false)?;
    let restored = store.load(id)?;
    let mut thread = metadata(id, &restored, false);
    if method == "thread/rollback" {
        thread["turns"] = json!(restored.turns);
    }
    let mut reply = crate::history::heads(id, &restored);
    reply["thread"] = thread;
    Ok(Change::Restore(id, restored, reply))
}
