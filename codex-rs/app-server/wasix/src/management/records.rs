//! Derive native turn metadata from public WASIX items. These records refer
//! back to source items and never contain tool arguments or result bodies.
use crate::history::{limit, turn_cursor};
use crate::storage::Snapshot;
use anyhow::{Context, Result, ensure};
use codex_protocol::ThreadId;
use serde_json::{Value, json};

fn record(item: &Value) -> Option<Value> {
    Some(match item["type"].as_str()? {
        "agentMessage" if item["phase"] == "commentary" => json!({"type":"commentary"}),
        "reasoning" => json!({"type":"reasoning"}),
        "mcpToolCall" => json!({
            "type":"mcpToolCall","server":item["server"],"tool":item["tool"],
            "pluginId":item["pluginId"],"appContext":item["appContext"],
            "resourceUri":item["resourceUri"],"requiresFullItem":item["status"]=="failed",
            "providers":null,"hasExplicitResourceActivities":false,"resources":[]
        }),
        "collabAgentToolCall" => json!({"type":"agent","activity":{
            "type":"collaboration","tool":item["tool"],"status":item["status"],
            "senderThreadId":item["senderThreadId"],"model":item["model"],"assignmentPreview":null
        }}),
        _ => return None,
    })
}

pub(crate) fn list(id: ThreadId, s: &Snapshot, p: &Value) -> Result<Value> {
    let count = limit(p, 128, 128)?;
    let selected = &p["turnId"];
    let scope = if selected.is_null() {
        format!("{id}/meta/")
    } else {
        let turn = s
            .turns
            .iter()
            .find(|t| t["id"] == *selected)
            .context("unknown turn")?;
        format!("{}/meta/", turn_cursor(id, turn))
    };
    let cursor = if p["cursor"].is_null() {
        None
    } else {
        Some(
            p["cursor"]
                .as_str()
                .and_then(|v| v.strip_prefix(&scope))
                .context("invalid cursor")?
                .parse::<usize>()?,
        )
    };
    let mut data = Vec::new();
    let mut next = None;
    let mut pending = cursor.is_some();
    // Walk newest turns first, retaining the original item order within
    // each turn. Appending a turn cannot invalidate a continuation.
    let mut ordinal = s
        .turns
        .iter()
        .filter_map(|t| t["items"].as_array())
        .map(Vec::len)
        .sum::<usize>();
    'turns: for turn in s.turns.iter().rev() {
        let items = turn["items"].as_array().context("missing items")?;
        ordinal -= items.len();
        if !selected.is_null() && *selected != turn["id"] {
            continue;
        }
        for (i, item) in items.iter().enumerate() {
            let position = ordinal + i;
            if pending && cursor != Some(position) {
                continue;
            }
            let Some(record) = record(item) else {
                continue;
            };
            pending = false;
            if data.len() >= count {
                next = Some(format!("{scope}{position}"));
                break 'turns;
            }
            data.push(json!({"turnId":turn["id"],"sourceItemId":item["id"],
                "firstSeenOrdinal":position,"record":record}));
        }
    }
    ensure!(!pending, "unknown metadata cursor");
    Ok(json!({"data":data,"nextCursor":next,"unavailableTurnIds":[]}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::tests::completed;

    #[test]
    fn metadata_pages_retain_source_order_and_hide_tool_payloads() -> Result<()> {
        let id = ThreadId::new();
        let mut s = Snapshot {
            turns: vec![completed(1), completed(2)],
            ..Snapshot::default()
        };
        for turn in &mut s.turns {
            turn["items"] = json!([
                {"type":"agentMessage","phase":"commentary","id":"first","text":"hidden"},
                {"type":"mcpToolCall","id":"second","server":"remote","tool":"echo","arguments":"hidden"},
            ]);
        }
        let mut q = json!({"limit":1});
        let first = list(id, &s, &q)?;
        assert_eq!(first["data"][0]["record"]["type"], "commentary");
        assert_eq!(first["data"][0]["turnId"], s.turns[1]["id"]);
        q["cursor"] = first["nextCursor"].clone();
        let second = list(id, &s, &q)?;
        assert_eq!(second["data"][0]["sourceItemId"], "second");
        assert!(!second.to_string().contains("hidden"));
        q["turnId"] = s.turns[1]["id"].clone();
        assert!(list(id, &s, &q).is_err());
        q["cursor"] = Value::Null;
        q["limit"] = json!(128);
        let single = list(id, &s, &q)?;
        assert_eq!(single["data"].as_array().unwrap().len(), 2);
        assert!(single["nextCursor"].is_null());
        Ok(())
    }
}
