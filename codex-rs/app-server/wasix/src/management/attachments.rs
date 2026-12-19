//! Thread-local JSON records. An attachment is identified by an exact pair
//! (type, key), never by a device path or a provider file ID.
use super::Change;
use crate::storage::{Attachment, Snapshot, Store};
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

// Match codex_state's attachment bounds without linking its SQLite runtime.
const MAX_ATTACHMENTS: usize = 100;
const MAX_PAYLOAD: usize = 64 * 1024;

fn identity(p: &Value) -> Result<(&str, &str)> {
    let field = |k: &str| {
        p[k].as_str()
            .filter(|v| !v.trim().is_empty() && v.len() <= 256)
            .context("invalid attachment identity")
    };
    Ok((field("attachmentType")?, field("identityKey")?))
}

fn limit(p: &Value) -> Result<usize> {
    let n: Option<u32> = serde_json::from_value(p["limit"].clone())?;
    Ok(n.unwrap_or(25).clamp(1, 100) as usize)
}

pub(super) fn list(id: ThreadId, s: &Snapshot, p: &Value) -> Result<Value> {
    let limit = limit(p)?;
    let mut items: Vec<_> = s.attachments.iter().collect();
    items.sort_by_key(|a| (a.created_at, &a.id));
    if !p["cursor"].is_null() {
        let mut cursor = p["cursor"].as_str().context("cursor")?.split('|');
        ensure!(
            cursor.next() == Some(id.to_string().as_str()),
            "wrong thread"
        );
        let at = cursor.next().context("createdAt")?.parse::<i64>()?;
        let key = cursor.next().context("attachment ID")?;
        ensure!(cursor.next().is_none() && uuid::Uuid::parse_str(key).is_ok());
        items.retain(|a| (a.created_at, a.id.as_str()) > (at, key));
    }
    let next = (items.len() > limit).then(|| {
        let last = items[limit - 1];
        format!("{id}|{}|{}", last.created_at, last.id)
    });
    items.truncate(limit);
    Ok(json!({"data":items, "nextCursor":next}))
}

#[derive(serde::Serialize, serde::Deserialize)]
struct OwnerCursor {
    attachment_type: String,
    identity_key: String,
    archived: Option<bool>,
    thread_id: ThreadId,
}

pub(super) fn owners(store: &Store, p: &Value) -> Result<Value> {
    let (kind, key) = identity(p)?;
    let archived: Option<bool> = serde_json::from_value(p["archived"].clone())?;
    let limit = limit(p)?;
    let mut ids = store.ids()?;
    ids.sort_by_cached_key(ThreadId::to_string);
    if !p["cursor"].is_null() {
        let from: OwnerCursor = serde_json::from_str(p["cursor"].as_str().context("cursor")?)?;
        ensure!(
            from.attachment_type == kind && from.identity_key == key && from.archived == archived,
            "wrong owner cursor"
        );
        let after = from.thread_id.to_string();
        ids.retain(|id| id.to_string() > after);
    }
    let mut rows = Vec::new();
    for id in ids {
        let s = store.load(id)?;
        if archived.is_none_or(|flag| s.archived == flag)
            && s.attachments
                .iter()
                .any(|a| a.attachment_type == kind && a.identity_key == key)
        {
            rows.push((id, s.archived));
            if rows.len() > limit {
                break;
            }
        }
    }
    let next = if rows.len() > limit {
        rows.pop();
        Some(serde_json::to_string(&OwnerCursor {
            attachment_type: kind.to_owned(),
            identity_key: key.to_owned(),
            archived,
            thread_id: rows[limit - 1].0,
        })?)
    } else {
        None
    };
    let data: Vec<_> = rows
        .into_iter()
        .map(|(id, archived)| json!({"threadId":id,"archived":archived}))
        .collect();
    Ok(json!({"data":data, "nextCursor":next}))
}

pub(super) fn edit(
    store: &Store,
    id: ThreadId,
    s: &Snapshot,
    method: &str,
    p: &Value,
) -> Result<Change> {
    let (kind, key) = identity(p)?;
    let existing = s
        .attachments
        .iter()
        .find(|a| a.attachment_type == kind && a.identity_key == key);
    let mut control = json!({"id":ThreadId::new(), "retain":s.turns.len(),
        "active":s.retained.last().map_or(0, |r| r.1), "archive":s.archived});
    let reply = if method == "thread/attachment/add" {
        let payload = p.get("payload").context("missing payload")?;
        ensure!(
            serde_json::to_vec(payload)?.len() <= MAX_PAYLOAD,
            "attachment too large"
        );
        if let Some(a) = existing {
            return Ok(Change::Reply(json!({"outcome":"existing","attachment":a})));
        }
        ensure!(s.attachments.len() < MAX_ATTACHMENTS, "attachment capacity");
        let a = Attachment {
            id: uuid::Uuid::now_v7().to_string(),
            attachment_type: kind.into(),
            identity_key: key.into(),
            payload: payload.clone(),
            created_at: chrono::Utc::now().timestamp(),
        };
        control["attach"] = json!([a]);
        // Extra nesting in the persisted tuple must not push a deeply nested
        // client payload past the reader's recursion limit.
        let record = json!([control]);
        ensure!(serde_json::from_slice::<Value>(&serde_json::to_vec(&record)?)? == record);
        json!({"outcome":"created","attachment":a})
    } else {
        let Some(a) = existing else {
            return Ok(Change::Reply(json!({})));
        };
        control["detach"] = json!(a.id);
        // notification() consumes this ID before the empty response is sent.
        json!({"removed":a.id})
    };
    store.append(id, s.revision, &[], &control)?;
    Ok(Change::Updated(id, s.revision + 1, reply))
}

pub(super) fn notification(method: &str, p: &Value, reply: &mut Value) -> Option<Value> {
    let (operation, id) = match method {
        "thread/attachment/add" if reply["outcome"] == "created" => {
            ("created", reply["attachment"]["id"].clone())
        }
        "thread/attachment/remove" => ("deleted", reply.as_object_mut()?.remove("removed")?),
        _ => return None,
    };
    Some(json!({"method":"thread/attachment/updated","params":{
        "threadId":p["threadId"], "attachmentType":p["attachmentType"], "identityKey":p["identityKey"],
        "attachmentId":id, "operation":operation
    }}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management::request;
    use crate::storage::tests::{completed, messages, with_store};

    #[test]
    fn attachment_changes_are_independent_of_retained_turns() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            store.append(id, 0, &messages()?, &completed(1))?;
            let mut p =
                json!({"threadId":id, "attachmentType":"ref", "identityKey":"one", "payload":null});
            for key in ["one", "two"] {
                p["identityKey"] = json!(key);
                request(store, "thread/attachment/add", &p, None)?;
            }
            let s = store.load(id)?;
            assert_eq!(s.turns, vec![completed(1)]);
            assert_eq!(s.revision, 3);
            let first = list(id, &s, &json!({"limit":1}))?;
            let after = json!({"cursor":first["nextCursor"]});
            let fork = store.change(id, &s, 0, false, true)?;
            let copy = store.load(fork)?;
            assert!(copy.turns.is_empty());
            assert_eq!(copy.attachments.len(), 2);
            assert_ne!(copy.attachments[0].id, s.attachments[0].id);
            assert!(list(fork, &copy, &after).is_err());
            store.change(fork, &copy, 0, true, false)?;
            let mut q = json!({"attachmentType":"ref","identityKey":"two","limit":1});
            let page = owners(store, &q)?;
            assert_eq!(page["data"][0]["threadId"], id.to_string());
            q["cursor"] = page["nextCursor"].clone();
            assert_eq!(
                owners(store, &q)?["data"],
                json!([{"threadId":fork,"archived":true}])
            );
            q["archived"] = json!(true);
            assert!(owners(store, &q).is_err());
            q["cursor"] = Value::Null;
            assert_eq!(
                owners(store, &q)?["data"],
                json!([{"threadId":fork,"archived":true}])
            );
            p["identityKey"] = first["data"][0]["identityKey"].clone();
            request(store, "thread/attachment/remove", &p, Some((id, 3)))?;
            let remaining = list(id, &store.load(id)?, &after)?;
            assert_eq!(remaining["data"].as_array().unwrap().len(), 1);
            assert_ne!(remaining["data"][0]["identityKey"], p["identityKey"]);
            assert_eq!(store.load(fork)?.attachments.len(), 2);
            Ok(())
        })
    }

    #[test]
    fn rejects_invalid_or_stale_mutations_before_commit() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            let add = |p: &Value| request(store, "thread/attachment/add", p, Some((id, 0)));
            let mut p = json!({"threadId":id, "attachmentType":"ref", "identityKey":"one"});
            assert!(add(&p).is_err());
            p["payload"] = json!("x".repeat(MAX_PAYLOAD));
            assert!(add(&p).is_err());
            p["payload"] = json!(false);
            p["identityKey"] = json!(" ");
            assert!(add(&p).is_err());
            p["identityKey"] = json!("valid");
            add(&p)?;
            p["identityKey"] = json!("another");
            assert!(add(&p).is_err());
            assert_eq!(store.load(id)?.revision, 1);
            Ok(())
        })
    }
}
