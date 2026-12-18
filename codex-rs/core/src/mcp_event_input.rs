//! Project an eligible MCP notification into a standalone, untrusted tool result.
//! Filtering arguments and transport metadata stay outside model context.
use codex_protocol::models::FunctionCallOutputPayload;
use codex_protocol::models::ResponseItem;
use serde_json::Value;

pub(super) fn from_notification(
    server: &str,
    name: &str,
    method: &str,
    params: &Value,
) -> Option<ResponseItem> {
    if method != "notifications/events/event" {
        return None;
    }
    if params.get("name")?.as_str()? != name {
        return None;
    }
    let mut output = serde_json::json!({
        "server": server,
        "name": name,
        "data": params.get("data")?,
    });
    for key in ["eventId", "timestamp"] {
        if let Some(value) = params.get(key).filter(|value| value.is_string()) {
            output[key] = value.clone();
        }
    }
    Some(ResponseItem::FunctionCallOutput {
        id: None,
        call_id: None,
        name: Some("event".to_string()),
        namespace: Some("mcp".to_string()),
        output: FunctionCallOutputPayload::from_text(output.to_string()),
        internal_chat_message_metadata_passthrough: None,
    })
}
