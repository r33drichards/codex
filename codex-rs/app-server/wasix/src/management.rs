//! Durable thread operations. Every mutation competes for the next immutable revision.
mod attachments;
pub(crate) mod catalog;
pub(crate) mod records;
mod scans;
pub(crate) mod search;
pub(crate) use crate::history::is_read;
use crate::storage::Snapshot;
use crate::storage::Store;
use anyhow::Context;
use anyhow::Result;
use anyhow::ensure;
use codex_protocol::ThreadId;
pub(crate) use scans::Scans;
use serde_json::Value;
use serde_json::json;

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
        "historyMode":if s.paginated {"paginated"} else {"legacy"}, "daybreakEnabled":s.info.daybreak_enabled,"recencyAt":updated, "reasoningEffort":s.effort,
        "model":s.model,
        "section":s.section,"sectionEnteredAt":s.section_entered_at,
        "threadSource":s.info.side_chat.then_some("tui_side_chat"),"attachedToThreadId":s.attached_to,
        "projectId":s.info.project_id,"modelProvider":"openai","createdAt":created,"updatedAt":updated,
        "status":{"type":"idle"},"cwd":"/","cliVersion":"0.1.0","source":"appServer","turns":[]})
}

pub(crate) fn read_state(id: ThreadId, s: &Snapshot) -> Value {
    let props = &s.info;
    let first = if props.marked_unread {
        Some(json!({"type":"threadStart"}))
    } else {
        s.retained
            .iter()
            .zip(&s.turns)
            .find(|((rev, _), turn)| {
                *rev > props.read_through && turn["items"][0]["type"] != "contextCompaction"
            })
            .map(|(_, t)| json!({"type":"turn","turnId":t["id"]}))
    };
    json!({"firstUnread":first,"revision":format!("{id}:{}",s.revision)})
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
    scan(store, p, search, |_| Ok(()))
}

fn scan(
    store: &Store,
    p: &Value,
    search: bool,
    mut progress: impl FnMut(Option<&Value>) -> Result<()>,
) -> Result<Value> {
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
    ensure!(
        (!search || !term.is_empty()) && term.len() <= 65536,
        "missing search term"
    );
    let key = match p["sortKey"].as_str().unwrap_or("created_at") {
        "created_at" => "createdAt",
        "updated_at" | "recency_at" => "updatedAt",
        "section_position" if p["sectionId"].is_string() => "sectionPosition",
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
    let ascending =
        p["sortDirection"] == "asc" || (p["sortDirection"].is_null() && key == "sectionPosition");
    for field in ["sectionId", "projectId", "attachedToThreadId"] {
        ensure!(p[field].is_null() || p[field].is_string(), "invalid filter");
    }
    if !cwd
        || ["ancestorThreadId", "parentThreadId"]
            .iter()
            .any(|key| !p[*key].is_null())
        || !filter("modelProviders", "openai")?
        || !filter("sourceKinds", "appServer")?
    {
        return Ok(json!({"data":[],"nextCursor":null,"backwardsCursor":null}));
    }
    let catalog = catalog::Catalog::load(store)?;
    let mut rows = Vec::new();
    for id in store.ids()? {
        progress(None)?;
        if included.as_ref().is_some_and(|ids| !ids.contains(&id)) || excluded.contains(&id) {
            continue;
        }
        let mut s = store.load(id)?;
        if s.archived != (p["archived"] == true) {
            continue;
        }
        let position = catalog.apply(store, id, &mut s)?;
        let thread = metadata(id, &s, false);
        if p.get("projectId")
            .is_some_and(|v| *v != thread["projectId"])
            || p.get("sectionId")
                .is_some_and(|v| *v != thread["section"]["id"])
            || if p["attachedToThreadId"].is_null() {
                s.attached_to.is_some() && p["includeAttachedThreads"] != true
            } else {
                p["attachedToThreadId"] != thread["attachedToThreadId"]
            }
        {
            continue;
        }
        let row = if search {
            let Some(snippet) = search::snippet(&s, &term) else {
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
        if search {
            progress(Some(&row))?;
        }
        rows.push((
            (
                thread[key].as_u64().unwrap_or(position as u64),
                id.to_string(),
            ),
            row,
            read_state(id, &s),
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    if !ascending {
        rows.reverse();
    }
    let start = if p["cursor"].is_null() {
        0
    } else if let Some(raw) = p["cursor"].as_str().and_then(|c| c.strip_prefix("at:")) {
        // The timestamp alone is ambiguous when several threads were
        // opened in the same second. Preserve the full ordering key.
        let anchor: (u64, String) = serde_json::from_str(raw)?;
        rows.partition_point(|r| {
            if ascending {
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
    let mut receipts = serde_json::Map::new();
    let data: Vec<_> = rows
        .drain(start..end)
        .map(|r| {
            receipts.insert(r.0.1, r.2);
            r.1
        })
        .collect();
    let mut response = json!({"data":data,"nextCursor":next,"backwardsCursor":backwards});
    if !search {
        response["readStates"] = Value::Object(receipts);
    }
    Ok(response)
}

pub fn handles(method: &str) -> bool {
    matches!(
        method,
        "thread/list"
            | "thread/search"
            | "thread/archive"
            | "thread/unarchive"
            | "thread/delete"
            | "thread/attachment/add"
            | "thread/attachment/list"
            | "thread/attachment/remove"
            | "thread/attachmentOwner/list"
            | "thread/readState/update"
            | "thread/fork"
            | "thread/revert"
            | "thread/rollback"
    )
}

pub fn notification(method: &str, p: &Value, reply: &mut Value) -> Option<Value> {
    let mut params = json!({"threadId":p["threadId"]});
    let name = match method {
        "thread/attachment/add" | "thread/attachment/remove" => {
            return attachments::notification(method, p, reply);
        }
        "thread/delete" => "thread/deleted",
        "thread/readState/update" => {
            params["readState"] = reply["readState"].clone();
            "thread/readState/changed"
        }
        _ => return crate::history::notification(method, p),
    };
    Some(json!({"method":name,"params":params}))
}

pub enum Change {
    Reply(Value),
    Updated(ThreadId, usize, Value),
    Fork(ThreadId),
    EphemeralFork(Snapshot),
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
    if method == "thread/attachmentOwner/list" {
        return Ok(Change::Reply(attachments::owners(store, p)?));
    }
    let id = ThreadId::from_string(p["threadId"].as_str().context("thread ID")?)?;
    ensure!(p["threadId"] == id.to_string(), "invalid ID");
    let s = catalog::Catalog::snapshot(store, id)?;
    if method == "thread/attachment/list" {
        return Ok(Change::Reply(attachments::list(id, &s, p)?));
    }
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
            (p["ephemeral"].is_null() || p["ephemeral"].is_boolean())
                && p["path"].is_null()
                && (p["attachToSource"].is_null() || p["attachToSource"].is_boolean())
                && p["experimentalPredictionMode"] != true,
            "unsupported fork options"
        );
        let side_chat = p["attachToSource"] == true;
        ensure!(
            !side_chat
                || (s.paginated
                    && p["threadSource"] == "tui_side_chat"
                    && p["ephemeral"] != true
                    && p["deferGoalContinuation"] != true),
            "invalid side chat"
        );
        let keep = if !p["beforeTurnId"].is_null() {
            ensure!(p["lastTurnId"].is_null(), "ambiguous boundary");
            index("beforeTurnId")?
        } else if !p["lastTurnId"].is_null() {
            index("lastTurnId")? + 1
        } else {
            n
        };
        if p["ephemeral"] == true {
            ensure!(
                !s.paginated || p["excludeTurns"] == true,
                "exclude paginated history"
            );
            ensure!(p["deferGoalContinuation"] != true, "no deferred goals");
            return Ok(Change::EphemeralFork(store.ephemeral_fork(id, &s, keep)?));
        }
        return Ok(Change::Fork(store.fork_thread(id, &s, keep, side_chat)?));
    }
    ensure!(
        crate::journal::Journal::open(store, id)?.active().is_none(),
        "pending persistent turn"
    );
    if active.is_some_and(|a| a.0 == id) {
        ensure!(active == Some((id, s.revision)), "stale thread");
    }
    if matches!(method, "thread/attachment/add" | "thread/attachment/remove") {
        return attachments::edit(store, id, &s, method, p);
    }
    if method == "thread/delete" {
        // A fork is an independent durable thread. Only explicitly named,
        // verified attached TUI forks can be included in this deletion.
        let mut children = Vec::new();
        for child in id_filter(&p["savedSideChatIds"])?.unwrap_or_default() {
            let snapshot = store.load(child)?;
            ensure!(
                snapshot.info.side_chat
                    && snapshot.info.forked_from == Some(id.to_string())
                    && child != id
                    && !children.iter().any(|(other, _)| *other == child)
                    && crate::journal::Journal::open(store, child)?
                        .active()
                        .is_none(),
                "invalid saved side chat"
            );
            children.push((child, snapshot.revision));
        }
        if children.is_empty() {
            store.delete(id, s.revision)?;
        } else {
            children.push((id, s.revision));
            store.delete_group(&children)?;
        }
        return Ok(Change::Reply(json!({})));
    }
    if method == "thread/readState/update" {
        ensure!(
            !s.archived && p["expectedRevision"] == read_state(id, &s)["revision"],
            "stale receipt"
        );
        let mut s = s;
        s.info.marked_unread = match p["operation"]["type"].as_str() {
            Some("read") => false,
            Some("unread") => true,
            _ => anyhow::bail!("unknown operation"),
        };
        s.info.read_through = s.revision;
        store.save_info(id, s.revision, &s.retained, &s.info)?;
        s.revision += 1;
        let reply = json!({"readState":read_state(id,&s)});
        return Ok(Change::Updated(id, s.revision, reply));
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
    let restored = catalog::Catalog::snapshot(store, id)?;
    let mut thread = metadata(id, &restored, false);
    if method == "thread/rollback" {
        thread["turns"] = json!(restored.turns);
    }
    let mut response = crate::history::heads(id, &restored);
    response["thread"] = thread;
    Ok(Change::Restore(id, restored, response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::read;
    use crate::history::turns;
    use crate::storage::tests::completed;
    use crate::storage::tests::messages;
    use crate::storage::tests::with_store;

    #[test]
    fn metadata_updates_are_persistent_and_do_not_change_history() -> Result<()> {
        with_store(|store, id| {
            store.create_with_mode(id, None, None, true)?;
            store.append(id, 0, &messages()?, &completed(1))?;
            let edit = |method: &str, p: Value, rev| {
                let result = request(store, method, &p, Some((id, rev)))?;
                let Change::Updated(target, next, reply) = result else {
                    anyhow::bail!("missing update")
                };
                assert_eq!(target, id);
                assert_eq!(next, rev + 1);
                Ok(reply)
            };
            let mut s = store.load(id)?;
            s.info.name = Some("Project A".to_string());
            store.save_info(id, s.revision, &s.retained, &s.info)?;
            let s = store.load(id)?;
            assert_eq!(s.history, messages()?);
            let read = read(id, &s, "thread/read", &json!({"threadId":id}), false)?;
            assert_eq!(read["thread"]["turns"], json!([]));
            assert_eq!(
                read["readState"]["firstUnread"]["turnId"],
                completed(1)["id"]
            );
            let update = json!({"threadId":id,"operation":{"type":"read"},"expectedRevision":read["readState"]["revision"]});
            let receipt = edit("thread/readState/update", update.clone(), 2)?;
            assert!(receipt["readState"]["firstUnread"].is_null());
            assert!(edit("thread/readState/update", update, 3).is_err());
            store.append(id, 3, &messages()?, &completed(2))?;
            let page = list(
                store,
                &json!({"includedThreadIds":[id],"searchTerm":"PROJECT"}),
                false,
            )?;
            assert_eq!(
                page["readStates"][id.to_string()]["firstUnread"]["turnId"],
                completed(2)["id"]
            );
            assert_eq!(page["data"][0]["name"], "Project A");
            assert_eq!(
                list(store, &json!({"excludedThreadIds":[id]}), false)?["data"],
                json!([])
            );
            assert!(list(store, &json!({"includedThreadIds":["bad"]}), false).is_err());
            Ok(())
        })
    }

    #[test]
    fn history_pages_are_bidirectional_and_do_not_expose_private_state() -> Result<()> {
        let id = ThreadId::new();
        let mut s = Snapshot {
            turns: vec![completed(1), completed(2)],
            ..Default::default()
        };
        let user = json!({"type":"userMessage","id":"q","content":[{"type":"text","text":"😀İ ÜBER ÜBER"},
            {"type":"image","url":"data:image/png;base64,AAAA"}]});
        s.turns[0]["items"].as_array_mut().unwrap().insert(0, user);
        let mut q = json!({"threadId":id,"limit":1,"itemsView":"notLoaded"});
        let newest = turns(id, &s, &q)?;
        assert_eq!(newest["data"][0]["id"], completed(2)["id"]);
        assert_eq!(newest["data"][0]["items"], json!([]));
        q["cursor"] = newest["nextCursor"].clone();
        let older = turns(id, &s, &q)?;
        assert_eq!(older["data"][0]["id"], completed(1)["id"]);
        q["cursor"] = older["backwardsCursor"].clone();
        q["sortDirection"] = json!("asc");
        q["itemsView"] = json!("full");
        assert_eq!(turns(id, &s, &q)?["data"][0]["items"], s.turns[0]["items"]);
        assert!(turns(ThreadId::new(), &s, &q).is_err());
        let q =
            json!({"threadId":id,"turnId":completed(1)["id"],"itemIds":["q"],"deferImages":true});
        let item = read(id, &s, "thread/items/read", &q, true)?;
        assert!(!item.to_string().contains("AAAA"));
        let mut reference = item["data"][0]["item"]["content"][1]["imageRef"].clone();
        reference["threadId"] = json!(id);
        let image = read(id, &s, "thread/images/read", &reference, true)?;
        assert_eq!(image["url"], "data:image/png;base64,AAAA");
        let q = json!({"threadId":id,"turnId":completed(1)["id"],"cursor":{"type":"item","itemId":"q"}});
        let page = read(id, &s, "thread/items/list", &q, true)?;
        assert_eq!(page["data"][0]["item"]["id"], "msg_answer");
        let mut q = json!({"threadId":id,"searchTerm":"über","limit":1});
        let result = read(id, &s, "thread/searchOccurrences", &q, true)?;
        assert_eq!(
            result["data"][0]["snippetMatchRange"],
            json!({"start":4,"end":8})
        );
        q["cursor"] = result["nextCursor"].clone();
        let second = read(id, &s, "thread/searchOccurrences", &q, true)?;
        assert_eq!(
            second["data"][0]["snippetMatchRange"],
            json!({"start":9,"end":13})
        );
        assert!(second["nextCursor"].is_null());
        Ok(())
    }

    #[test]
    fn delete_fences_stale_clients_and_preserves_independent_fork() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            store.append(id, 0, &messages()?, &completed(1))?;
            assert!(store.delete(id, 0).is_err());
            let p = json!({"threadId":id});
            let Change::Fork(other) = request(store, "thread/fork", &p, Some((id, 1)))? else {
                anyhow::bail!("missing fork")
            };
            let child = store.child_store(id)?;
            let child_id = ThreadId::new();
            child.create(child_id)?;
            let heartbeat = store.heartbeat_root().join(id.to_string());
            let journal = store.recovery_root().join(id.to_string());
            std::fs::create_dir_all(&heartbeat)?;
            std::fs::create_dir_all(&journal)?;
            request(store, "thread/delete", &p, Some((id, 1)))?;
            assert!(!heartbeat.try_exists()? && !journal.try_exists()?);
            assert!(store.load(id).is_err() && child.load(child_id).is_err());
            assert!(store.check_writable(id, 1, 2).is_err());
            assert!(store.check_controls(id, 1).is_err());
            let copy = store.load(other)?;
            assert_eq!(copy.info.forked_from, Some(id.to_string()));
            assert_eq!(copy.turns, vec![completed(1)]);
            Ok(())
        })
    }
}
