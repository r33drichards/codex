//! Project a standard WASIX request onto the native Responses Lite wire format.
//! The two developer items belong only to this request, never to saved history.
use anyhow::{Context, Result, ensure};
use codex_protocol::DEFAULT_FUNCTION_NAMESPACE;
use codex_protocol::models::ContentItemMetadata;
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use uuid::Uuid;

// Match thread-context-ids' UUIDv5 allocation using the WASIX SHA-1 dependency.
// These are stable item names, never authentication or integrity checks.
fn content_uuid(namespace: Uuid, content: &[u8]) -> Uuid {
    let digest = Sha1::new()
        .chain_update(namespace.as_bytes())
        .chain_update(content)
        .finalize();
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_sha1_bytes(bytes).into_uuid()
}

pub(super) fn prepare(prompt: &mut Value) -> Result<()> {
    let body = prompt
        .as_object_mut()
        .context("invalid Responses request")?;
    let namespace = body
        .get("prompt_cache_key")
        .and_then(Value::as_str)
        .map(|thread| content_uuid(Uuid::NAMESPACE_OID, thread.as_bytes()));
    let mut prefix = Vec::with_capacity(2);
    // Native Lite groups freeform exec and JSON functions such as wait in
    // the same namespace. Preserve each declaration's own input format.
    if let Some(tools) = body.remove("tools") {
        let members = tools.as_array().context("invalid tool declarations")?;
        ensure!(
            members.iter().all(|tool| tool["type"] == "function"
                || (tool["type"] == "custom" && tool["name"] == "exec")),
            "unsupported Lite tool declaration"
        );
        if !members.is_empty() {
            let mut item = json!({
                "type": "additional_tools", "role": "developer",
                "tools": [{"type": "namespace", "name": DEFAULT_FUNCTION_NAMESPACE,
                           "description": "", "tools": members}]
            });
            if let Some(ns) = namespace {
                let id = content_uuid(ns, &serde_json::to_vec(&item["tools"])?);
                item["id"] = json!(format!("at_{id}"));
            }
            prefix.push(item);
        }
    }
    if let Some(instructions) = body.remove("instructions") {
        let text = instructions.as_str().context("invalid base instructions")?;
        if !text.is_empty() {
            let mut item = json!({
                "type": "message", "role": "developer",
                "content": [{"type": "input_text", "text": text}],
                "internal_chat_message_metadata_passthrough": {
                    "content_item_kinds": ["model.base_instructions"],
                    "content_item_metadata": [ContentItemMetadata::harness()]
                }
            });
            if let Some(ns) = namespace {
                let id = content_uuid(ns, text.as_bytes());
                item["id"] = json!(format!("msg_{id}"));
            }
            prefix.push(item);
        }
    }
    let input = body
        .get_mut("input")
        .and_then(Value::as_array_mut)
        .context("invalid Responses input")?;
    // Provider switch: other Responses providers (DeepSeek via
    // OpenRouter) return reasoning items carrying plaintext
    // `content: [{type: reasoning_text}]`, and history replayed to
    // ChatGPT rejects every such item ("input[N].content: array too
    // long, expected maximum length 0", 2026-12-26). Native reasoning
    // continuity rides in `encrypted_content`/`summary`, so strip
    // plaintext content here, and drop reasoning items left carrying
    // neither — they convey nothing on this wire. Saved history is
    // untouched; only this request projection changes.
    input.retain_mut(|item| {
        if item["type"] != "reasoning" {
            return true;
        }
        if let Some(object) = item.as_object_mut() {
            object.remove("content");
        }
        let encrypted = item["encrypted_content"]
            .as_str()
            .is_some_and(|text| !text.is_empty());
        let summary = item["summary"]
            .as_array()
            .is_some_and(|entries| !entries.is_empty());
        encrypted || summary
    });
    input.splice(0..0, prefix);
    body.insert("parallel_tool_calls".into(), Value::Bool(false));
    let reasoning = body.entry("reasoning").or_insert(Value::Null);
    if reasoning.is_null() {
        *reasoning = json!({});
    }
    let reasoning = reasoning.as_object_mut().context("invalid reasoning")?;
    reasoning.entry("effort").or_insert(json!("low"));
    reasoning.insert("context".into(), json!("all_turns"));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_free_request_keeps_history_and_omits_empty_namespace() -> Result<()> {
        let history = json!([
            {"type":"message", "role":"user", "content":[{"type":"input_text", "text":"hello"}]},
            {"type":"reasoning", "summary":[], "encrypted_content":"opaque"}
        ]);
        let mut body = json!({
            "instructions":"instructions", "input":history, "tools":[],
            "parallel_tool_calls":true, "reasoning":null, "prompt_cache_key":"thread"
        });
        prepare(&mut body)?;
        assert!(body.get("tools").is_none() && body.get("instructions").is_none());
        assert_eq!(body["parallel_tool_calls"], false);
        assert_eq!(
            body["reasoning"],
            json!({"effort":"low","context":"all_turns"})
        );
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["id"], "msg_8d1e94a4-78ef-59a1-b543-51e3acd02f9c");
        assert_eq!(input[0]["role"], "developer");
        assert_eq!(input[0]["content"][0]["text"], "instructions");
        assert_eq!(&input[1..], history.as_array().unwrap().as_slice());
        Ok(())
    }

    #[test]
    fn functions_precede_instructions_and_replay_preserves_call_pairs() -> Result<()> {
        let tools = json!([{"type":"function", "name":"mcp__remote__echo", "strict":false,
                            "parameters":{"type":"object"}}]);
        let history = json!([
            {"type":"function_call", "name":"mcp__remote__echo", "call_id":"a", "arguments":"{}"},
            {"type":"function_call_output", "call_id":"a", "output":"ok"}
        ]);
        let mut body = json!({
            "instructions":"base", "input":history, "tools":tools, "reasoning":{"effort":"medium"}
        });
        prepare(&mut body)?;
        let input = body["input"].as_array().unwrap();
        assert_eq!(
            input[0],
            json!({
                "type":"additional_tools", "role":"developer",
                "tools":[{"type":"namespace", "name":"functions", "description":"", "tools":tools}]
            })
        );
        assert_eq!(input[1]["type"], "message");
        assert_eq!(&input[2..], history.as_array().unwrap().as_slice());
        assert_eq!(body["reasoning"]["effort"], "medium");
        Ok(())
    }

    #[test]
    fn lite_keeps_exec_freeform_and_wait_a_function() -> Result<()> {
        let tools = json!([
            {"type":"custom", "name":"exec", "description":"Run JavaScript.",
             "format":{"type":"grammar", "syntax":"lark", "definition":"start: /.+/"}},
            {"type":"function", "name":"wait", "description":"Wait for a cell.",
             "parameters":{"type":"object","properties":{"cell_id":{"type":"string"}}}}
        ]);
        let history = json!([
            {"type":"custom_tool_call", "name":"exec", "namespace":"functions",
             "call_id":"a", "input":"text('hello')"},
            {"type":"custom_tool_call_output", "call_id":"a", "output":"running"},
            {"type":"function_call", "name":"wait", "call_id":"b", "arguments":"{}"},
            {"type":"function_call_output", "call_id":"b", "output":"hello"}
        ]);
        let mut body = json!({"input":history, "tools":tools, "prompt_cache_key":"thread"});
        prepare(&mut body)?;
        assert!(body.get("tools").is_none());
        let input = body["input"].as_array().unwrap();
        assert_eq!(input[0]["type"], "additional_tools");
        assert_eq!(input[0]["tools"][0]["name"], "functions");
        assert_eq!(input[0]["tools"][0]["tools"], tools);
        assert_eq!(&input[1..], history.as_array().unwrap().as_slice());
        Ok(())
    }

    #[test]
    fn foreign_reasoning_content_is_stripped_or_dropped() -> Result<()> {
        // DeepSeek-era history replayed to ChatGPT: plaintext
        // reasoning_text content must never reach the wire.
        let history = json!([
            {"type":"message", "role":"user", "content":[{"type":"input_text", "text":"hi"}]},
            {"type":"reasoning", "id":"rs_1", "summary":[],
             "content":[{"type":"reasoning_text", "text":"private chain"}],
             "encrypted_content":null},
            {"type":"reasoning", "id":"rs_2", "summary":[],
             "content":[{"type":"reasoning_text", "text":"private chain"}],
             "encrypted_content":"opaque"},
            {"type":"reasoning", "id":"rs_3",
             "summary":[{"type":"summary_text", "text":"did things"}],
             "content":[{"type":"reasoning_text", "text":"private chain"}],
             "encrypted_content":null},
            {"type":"message", "role":"assistant",
             "content":[{"type":"output_text", "text":"done"}]}
        ]);
        let mut body = json!({"input":history, "tools":[]});
        prepare(&mut body)?;
        let input = body["input"].as_array().unwrap();
        assert_eq!(input.len(), 4);
        assert!(
            input
                .iter()
                .all(|item| item["type"] != "reasoning" || item.get("content").is_none())
        );
        assert_eq!(input[1]["id"], "rs_2");
        assert_eq!(input[1]["encrypted_content"], "opaque");
        assert_eq!(input[2]["id"], "rs_3");
        Ok(())
    }
}
