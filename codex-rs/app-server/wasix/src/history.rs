//! v2 history reads project only the committed display transcript. Cursors bind
//! to stable turn IDs and offsets, so new appends don't shift previous pages.
use crate::management::metadata;
use crate::storage::{Snapshot, Store};
use crate::thread::Thread;
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

pub fn handles(method: &str) -> bool {
    matches!(
        method,
        "thread/read"
            | "thread/turns/list"
            | "thread/items/list"
            | "thread/items/read"
            | "thread/name/set"
            | "thread/metadata/update"
    )
}

pub fn notification(method: &str, p: &Value) -> Option<Value> {
    let mut params = json!({"threadId":p["threadId"]});
    let event = match method {
        "thread/name/set" => {
            params["threadName"] = json!(p["name"].as_str()?.trim());
            "thread/name/updated"
        }
        "thread/archive" => "thread/archived",
        "thread/unarchive" => "thread/unarchived",
        "thread/revert" => "thread/reverted",
        _ => return None,
    };
    Some(json!({"method":event,"params":params}))
}

pub async fn request(
    storage: Option<&Store>,
    active: Option<&mut Thread>,
    method: &str,
    p: &Value,
    experimental: bool,
) -> Result<Value> {
    let id = ThreadId::from_string(p["threadId"].as_str().context("missing thread ID")?)?;
    ensure!(id.to_string() == p["threadId"], "invalid thread ID");
    let active = active.filter(|t| t.core.id == id);
    if let Some(t) = active.as_deref().filter(|t| !t.is_durable()) {
        ensure!(
            method == "thread/read"
                && (p.get("includeTurns").is_none() || p["includeTurns"] == false),
            "ephemeral history unavailable"
        );
        let snapshot = Snapshot {
            created_at: Some(t.opened_at),
            effort: t.effort,
            model: Some(t.effective_model().to_owned()),
            ..Default::default()
        };
        return Ok(json!({"thread":metadata(id,&snapshot,true)}));
    }
    ensure!(
        method != "thread/items/read" || experimental,
        "experimental API required"
    );
    let store = storage.context("durability required")?.clone();
    let revision = active.as_deref().map(Thread::revision);
    let method = method.to_owned();
    let p = p.clone();
    let (reply, changed) = tokio::task::spawn_blocking(move || -> Result<_> {
        let mut s = store.load(id)?;
        if matches!(
            method.as_str(),
            "thread/name/set" | "thread/metadata/update"
        ) {
            ensure!(
                !s.archived && revision.is_none_or(|r| r == s.revision),
                "not writable"
            );
            ensure!(
                crate::journal::Journal::open(&store, id)?
                    .active()
                    .is_none(),
                "pending turn"
            );
            let reply = if method == "thread/name/set" {
                s.info.name = Some(text(&p["name"])?.to_owned());
                json!({})
            } else {
                update_git(&mut s.info.git_info, &p)?;
                json!({"thread":metadata(id,&s,false)})
            };
            store.save_info(id, s.revision, &s.retained, &s.info)?;
            return Ok((reply, Some(s.revision + 1)));
        }
        if method == "thread/read" {
            ensure!(
                p.get("includeTurns").is_none() || p["includeTurns"].is_boolean(),
                "invalid includeTurns"
            );
            let mut thread = metadata(id, &s, false);
            if revision.is_none() {
                thread["status"] = json!({"type":"notLoaded"});
            }
            if p["includeTurns"] == true {
                thread["turns"] = Value::Array(s.turns);
            }
            return Ok((json!({"thread":thread}), None));
        }
        Ok((page(id, &s, &method, &p)?, None))
    })
    .await??;
    if let (Some(t), Some(revision)) = (active, changed) {
        // Metadata changes leave the in-memory model history and child handles intact.
        t.revision = revision;
    }
    Ok(reply)
}

fn text(v: &Value) -> Result<&str> {
    v.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 2048 && !s.chars().any(char::is_control))
        .context("invalid metadata value")
}

fn update_git(info: &mut Value, p: &Value) -> Result<()> {
    let patch = p["gitInfo"].as_object().context("missing gitInfo")?;
    ensure!(
        !patch.is_empty() && p["projectId"].is_null() && p["daybreakEnabled"].is_null(),
        "unsupported metadata patch"
    );
    for (k, v) in patch {
        ensure!(
            matches!(k.as_str(), "branch" | "sha" | "originUrl"),
            "unknown Git field"
        );
        if v.is_null() {
            if let Some(fields) = info.as_object_mut() {
                fields.remove(k);
            }
            continue;
        }
        let value = text(v)?;
        info[k] = if k == "originUrl" {
            ensure!(
                !value.contains(['?', '#']),
                "signed URL parameters unsupported"
            );
            let remote = codex_protocol::SanitizedGitUrl::try_from(value)
                .map_err(|_| anyhow::anyhow!("invalid Git URL"))?;
            json!(remote)
        } else {
            json!(value)
        };
    }
    if info.as_object().is_some_and(|fields| fields.is_empty()) {
        *info = Value::Null;
    }
    Ok(())
}

struct Row<'a> {
    turn: &'a Value,
    item: Option<usize>,
}

impl Row<'_> {
    fn item_id(&self) -> Option<&Value> {
        self.turn["items"].get(self.item?)?.get("id")
    }

    fn cursor(&self, id: ThreadId, scope: &str, inclusive: bool) -> String {
        json!([id, scope, self.turn["id"], self.item, inclusive]).to_string()
    }

    fn render(&self, view: &str) -> Value {
        if let Some(index) = self.item {
            return json!({"turnId":self.turn["id"],"item":self.turn["items"][index]});
        }
        let mut turn = self.turn.clone();
        turn["itemsView"] = json!(view);
        if view == "notLoaded" {
            turn["items"] = json!([]);
        } else if view == "summary"
            && let Some(items) = turn["items"].as_array_mut()
        {
            let final_answer = items
                .iter()
                .rposition(|i| i["type"] == "agentMessage" && i["phase"] != "commentary");
            let mut index = 0;
            items.retain(|i| {
                let keep = i["type"] == "userMessage" || Some(index) == final_answer;
                index += 1;
                keep
            });
        }
        turn
    }
}

fn revision(id: ThreadId, s: &Snapshot) -> String {
    format!("{id}:{}", s.revision)
}

pub fn heads(id: ThreadId, s: &Snapshot) -> Value {
    let turn = s.turns.last();
    json!({
        "itemsRevision":revision(id,s),
        "turnsBackwardsCursor":turn.map(|turn| Row {turn, item:None}.cursor(id,"turns",true)),
        "itemsBackwardsCursor":turn.and_then(|turn| {
            let index = turn["items"].as_array()?.len().checked_sub(1)?;
            Some(Row {turn, item:Some(index)}.cursor(id,"items",true))
        })
    })
}

fn page(id: ThreadId, s: &Snapshot, method: &str, p: &Value) -> Result<Value> {
    let turns = method == "thread/turns/list";
    let target = if turns || p["turnId"].is_null() {
        None
    } else {
        Some(
            p["turnId"]
                .as_str()
                .filter(|v| !v.is_empty())
                .context("invalid turn")?,
        )
    };
    let scope = target.unwrap_or(if turns { "turns" } else { "items" });
    ensure!(
        p["deferImages"].is_null() || p["deferImages"] == false,
        "unsupported image deferral"
    );
    ensure!(
        p["deferOutput"].is_null()
            || p["deferOutput"]
                .as_object()
                .is_some_and(|m| m.values().all(|v| v == false)),
        "unsupported output deferral"
    );
    let mut rows = Vec::new();
    for turn in &s.turns {
        if turns {
            rows.push(Row { turn, item: None });
        } else if target.is_none_or(|t| turn["id"] == t) {
            let items = turn["items"].as_array().context("missing items")?;
            rows.extend((0..items.len()).map(|index| Row {
                turn,
                item: Some(index),
            }));
        }
    }
    ensure!(target.is_none() || !rows.is_empty(), "unknown turn");
    if method == "thread/items/read" {
        let ids = p["itemIds"].as_array().context("missing item IDs")?;
        ensure!(
            target.is_some() && (1..=100).contains(&ids.len()) && ids.iter().all(Value::is_string),
            "invalid selection"
        );
        let data: Vec<_> = rows
            .iter()
            .filter(|row| row.item_id().is_some_and(|v| ids.contains(v)))
            .map(|row| row.render("full"))
            .collect();
        return Ok(json!({"data":data}));
    }
    let view = match p["itemsView"].as_str() {
        Some(view @ ("notLoaded" | "summary" | "full")) => view,
        _ if p["itemsView"].is_null() => "summary",
        _ => anyhow::bail!("invalid itemsView"),
    };
    let desc = match p["sortDirection"].as_str() {
        Some("asc") => false,
        Some("desc") => true,
        _ if p["sortDirection"].is_null() => turns,
        _ => anyhow::bail!("invalid direction"),
    };
    if desc {
        rows.reverse();
    }
    let start = match &p["cursor"] {
        Value::Null => 0,
        Value::String(raw) => {
            let (owner, kind, turn, item, inclusive): (
                String,
                String,
                String,
                Option<usize>,
                bool,
            ) = serde_json::from_str(raw)?;
            ensure!(owner == id.to_string() && kind == scope, "wrong cursor");
            rows.iter()
                .position(|r| r.turn["id"] == turn && r.item == item)
                .context("unknown cursor")?
                + usize::from(!inclusive)
        }
        anchor if target.is_some() && anchor["type"] == "item" && anchor["itemId"].is_string() => {
            rows.iter()
                .position(|row| row.item_id() == anchor.get("itemId"))
                .context("unknown anchor")?
                + 1
        }
        _ => anyhow::bail!("invalid cursor"),
    };
    let limit = serde_json::from_value::<Option<u32>>(p["limit"].clone())?
        .unwrap_or(25)
        .clamp(1, 100) as usize;
    let end = (start + limit).min(rows.len());
    let selected = &rows[start..end];
    let next = (end < rows.len()).then(|| rows[end - 1].cursor(id, scope, false));
    let backwards = selected.first().map(|row| row.cursor(id, scope, true));
    let data: Vec<_> = selected.iter().map(|row| row.render(view)).collect();
    let mut page = json!({"data":data,"nextCursor":next,"backwardsCursor":backwards});
    if turns && view == "notLoaded" {
        page["itemsRevision"] = json!(revision(id, s));
    }
    Ok(page)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::{completed, messages, with_store};

    #[test]
    fn turns_are_paged_by_stable_anchors_in_both_directions() -> Result<()> {
        let id = ThreadId::new();
        let mut s = Snapshot {
            turns: vec![completed(1), completed(2), completed(3)],
            ..Default::default()
        };
        let method = "thread/turns/list";
        let page1 = page(id, &s, method, &json!({"limit":1,"itemsView":"notLoaded"}))?;
        assert_eq!(page1["data"][0]["items"], json!([]));
        assert_eq!(page1["data"][0]["id"], completed(3)["id"]);
        let reverse = json!({"cursor":page1["backwardsCursor"],"sortDirection":"asc"});
        let next = json!({"cursor":page1["nextCursor"]});
        s.turns.push(completed(4));
        let reversed = page(id, &s, method, &reverse)?;
        assert_eq!(reversed["data"].as_array().unwrap().len(), 2);
        assert_eq!(reversed["data"][0]["id"], completed(3)["id"]);
        assert_eq!(reversed["data"][1]["id"], completed(4)["id"]);
        assert_eq!(
            page(id, &s, method, &next)?["data"][0]["id"],
            completed(2)["id"]
        );
        assert!(page(ThreadId::new(), &s, method, &next).is_err());
        assert!(page(id, &s, "thread/items/list", &next).is_err());
        s.turns.truncate(2);
        assert!(page(id, &s, method, &next).is_err());
        Ok(())
    }

    #[test]
    fn summaries_and_single_turn_item_selection_use_display_items() -> Result<()> {
        let id = ThreadId::new();
        let mut s = Snapshot {
            turns: vec![completed(1)],
            ..Default::default()
        };
        let turn_id = s.turns[0]["id"].clone();
        s.turns[0]["items"] = json!([
            {"type":"userMessage","id":"question"},
            {"type":"agentMessage","id":"comment","phase":"commentary"},
            {"type":"mcpToolCall","id":"call"},
            {"type":"agentMessage","id":"answer"}
        ]);
        let summary = page(id, &s, "thread/turns/list", &json!({}))?;
        assert_eq!(summary["data"][0]["items"].as_array().unwrap().len(), 2);
        assert_eq!(summary["data"][0]["items"][1]["id"], "answer");
        let anchor = json!({"type":"item","itemId":"comment"});
        let method = "thread/items/list";
        assert!(page(id, &s, method, &json!({"cursor":anchor})).is_err());
        let items = page(id, &s, method, &json!({"turnId":turn_id,"cursor":anchor}))?;
        assert_eq!(items["data"][0]["item"]["id"], "call");
        let subset = page(
            id,
            &s,
            "thread/items/read",
            &json!({"turnId":turn_id,"itemIds":["answer","question"]}),
        )?;
        assert_eq!(subset["data"][0]["item"]["id"], "question");
        assert_eq!(subset["data"][1]["item"]["id"], "answer");
        Ok(())
    }

    #[test]
    fn metadata_survives_revert_without_becoming_a_turn() -> Result<()> {
        with_store(|store, id| {
            store.create(id)?;
            store.append(id, 0, &messages()?, &completed(1))?;
            let mut s = store.load(id)?;
            s.info.name = Some("first".to_string());
            update_git(
                &mut s.info.git_info,
                &json!({"gitInfo":{"branch":"main","sha":"abc"}}),
            )?;
            update_git(&mut s.info.git_info, &json!({"gitInfo":{"sha":null}}))?;
            store.save_info(id, s.revision, &s.retained, &s.info)?;
            assert!(
                store
                    .save_info(id, s.revision, &s.retained, &s.info)
                    .is_err()
            );
            let current = store.load(id)?;
            assert_eq!(current.turns, vec![completed(1)]);
            assert_eq!(current.history, s.history);
            assert_eq!(current.receipts, s.receipts);
            store.change(id, &current, 0, false, false)?;
            let reverted = store.load(id)?;
            assert_eq!(reverted.info.name.as_deref(), Some("first"));
            assert_eq!(reverted.info.git_info, json!({"branch":"main"}));
            assert!(reverted.turns.is_empty());
            Ok(())
        })
    }
}
