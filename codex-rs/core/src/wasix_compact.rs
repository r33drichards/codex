//! WASIX local compaction over the same authenticated Responses transport.
//! Keep the summary private. Publication is the only mutation of thread state.
#[path = "../../prompts/src/compact.rs"]
mod native;

use crate::{CodexThread, ModelClient, model_input};
use anyhow::{Context, Result, ensure};
use codex_protocol::models::{
    BaseInstructions, ContentItem, ContentItemKind, InternalChatMessageMetadataPassthrough,
    ResponseInputItem, ResponseItem, input_text,
};
use serde_json::json;
use std::collections::HashSet;

// Match codex_context_fragments::COMPACTION_SUMMARY_KIND and the native local
// compactor's approximate 20k-token recent user-message retention budget.
const SUMMARY_KIND: &str = "compaction.summary";
const RETAIN_BYTES: usize = 20_000 * 4;
const MAX_SUMMARY_BYTES: usize = 64 * 1024;
const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

fn user_text(text: String) -> ResponseItem {
    ResponseInputItem::Message {
        role: "user".into(),
        content: vec![input_text(text)],
        phase: None,
    }
    .into()
}

fn recent_text(history: &[ResponseItem]) -> Vec<ResponseItem> {
    // Never promote images, heartbeat envelopes, previous summaries, or tool
    // outputs to fresh user instructions.
    let mut retained = Vec::new();
    let mut remaining = RETAIN_BYTES;
    for item in history.iter().rev() {
        let ResponseItem::Message {
            role,
            content,
            internal_chat_message_metadata_passthrough: None,
            ..
        } = item
        else {
            continue;
        };
        if role != "user" {
            continue;
        }
        let text = content
            .iter()
            .filter_map(|part| match part {
                ContentItem::InputText { text } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        if text.trim().is_empty() {
            continue;
        }
        let start = text.ceil_char_boundary(text.len().saturating_sub(remaining));
        let text = &text[start..];
        if text.is_empty() {
            break;
        }
        remaining -= text.len();
        retained.push(user_text(text.to_owned()));
        if start > 0 || remaining == 0 {
            break;
        }
    }
    retained.reverse();
    retained
}

// A completed response can exceed the next request's wire limit. Walk
// backwards at turn boundaries only. Never split a call from its output,
// truncate media bytes, or pass an incomplete reasoning item to the provider.
fn fit_history(history: &[ResponseItem], budget: usize) -> Result<Vec<ResponseItem>> {
    const NOTICE: &str = "The request size limit omitted some conversation history. Only recent complete turns or user text remain. Mention this gap in your summary and do not infer missing details.";
    let notice = user_text(NOTICE.into());
    // The request already contains the final compaction prompt. Each new
    // entry costs its serialized size plus a separating comma.
    let notice_bytes = serde_json::to_vec(&notice)?.len() + 1;
    ensure!(budget >= notice_bytes, "no space for compaction notice");
    let mut remaining = budget;
    let mut end = history.len();
    let mut keep = end;
    for (start, item) in history.iter().enumerate().rev() {
        let trigger = matches!(item, ResponseItem::Message { role, .. } if role == "user")
            || matches!(item, ResponseItem::FunctionCallOutput { call_id: None, .. });
        if !trigger && start != 0 {
            continue;
        }
        // Host metadata is removed on replay, so this is a conservative bound.
        let cost = serde_json::to_vec(&history[start..end])?.len() - 1;
        if cost > remaining {
            break;
        }
        if start == 0 {
            return Ok(model_input(history));
        }
        remaining -= cost;
        if remaining >= notice_bytes {
            keep = start;
        }
        end = start;
    }
    let mut input = vec![notice];
    if keep < history.len() {
        input.extend(model_input(&history[keep..]));
    } else {
        // The newest turn alone overflowed. Retain bounded ordinary text
        // rather than forwarding any of its incomplete model/tool output.
        let mut space = budget - notice_bytes;
        for message in recent_text(history).into_iter().rev() {
            let bytes = serde_json::to_vec(&message)?.len() + 1;
            if bytes > space {
                break;
            }
            input.push(message);
            space -= bytes;
        }
        input[1..].reverse();
    }
    Ok(input)
}

pub(super) fn replacement(history: &[ResponseItem], summary: &str) -> Vec<ResponseItem> {
    let mut retained = recent_text(history);
    let mut checkpoint = user_text(format!("{}\n{summary}", native::SUMMARY_PREFIX));
    if let ResponseItem::Message {
        internal_chat_message_metadata_passthrough,
        ..
    } = &mut checkpoint
    {
        *internal_chat_message_metadata_passthrough =
            Some(InternalChatMessageMetadataPassthrough {
                content_item_kinds: Some(vec![ContentItemKind(SUMMARY_KIND.to_owned())]),
                ..Default::default()
            });
    }
    retained.push(checkpoint);
    retained
}

/// Summarize `history` into a compaction checkpoint replacement. Shared by
/// pre-turn/manual compaction and mid-turn compaction, where the input is
/// the thread history plus the current turn's completed steps: stock Codex
/// compacts pre-sampling and mid-turn instead of failing context-full.
pub(crate) async fn compact_items(
    model: &ModelClient,
    thread_id: codex_protocol::ThreadId,
    history: &[ResponseItem],
) -> Result<Vec<ResponseItem>> {
    let prompt = user_text(native::SUMMARIZATION_PROMPT.to_owned());
    let mut body = json!({
        "model":model.model, "input":[prompt],
        "instructions":BaseInstructions::default().text,
        "tools":[], "tool_choice":"auto", "parallel_tool_calls":false,
        "stream":true, "store":false, "include":["reasoning.encrypted_content"]
    });
    let budget = MAX_REQUEST_BYTES.saturating_sub(serde_json::to_vec(&body)?.len());
    let mut input = fit_history(history, budget)?;
    input.push(prompt);
    body["input"] = serde_json::to_value(input)?;
    ensure!(
        serde_json::to_vec(&body)?.len() <= MAX_REQUEST_BYTES,
        "compaction request too large"
    );
    let (_, state) = model
        .sample_with_retry(thread_id, body, None, 1, &mut HashSet::new())
        .await?;
    ensure!(!state.needs_follow_up, "incomplete compaction");
    let summary = state
        .last_agent_message
        .final_answer
        .context("no compaction summary")?;
    ensure!(
        !summary.trim().is_empty() && summary.len() <= MAX_SUMMARY_BYTES,
        "invalid summary"
    );
    Ok(replacement(history, &summary))
}

impl CodexThread {
    pub fn has_compactable_history(&self) -> bool {
        self.history.iter().any(|item| {
            matches!(item,
            ResponseItem::Message { role, .. } if role == "assistant")
        })
    }

    pub fn should_compact(&self, threshold: usize) -> Result<bool> {
        Ok(threshold != 0
            && self.has_compactable_history()
            && serde_json::to_vec(&self.history)?.len() >= threshold)
    }

    /// The immutable record must close with a host-marked summary. User text
    /// containing the native prefix never constitutes a checkpoint on its own.
    pub fn is_compaction_checkpoint(items: &[ResponseItem]) -> bool {
        let Some((last, earlier)) = items.split_last() else {
            return false;
        };
        let ResponseItem::Message {
            role,
            content,
            internal_chat_message_metadata_passthrough: Some(meta),
            ..
        } = last
        else {
            return false;
        };
        role == "user"
            && matches!(content.as_slice(), [ContentItem::InputText { text }] if
                text.strip_prefix(native::SUMMARY_PREFIX).is_some_and(|suffix| !suffix.trim().is_empty()))
            && matches!(meta.content_item_kinds.as_deref(), Some([kind]) if kind.0 == SUMMARY_KIND)
            && earlier.iter().all(|item| matches!(item,
                ResponseItem::Message { role, content, internal_chat_message_metadata_passthrough: None, .. }
                    if role == "user" && matches!(content.as_slice(), [ContentItem::InputText { .. }])
            ))
    }

    pub async fn compact(
        &mut self,
        model: &ModelClient,
        publish: impl FnOnce(&[ResponseItem]) -> Result<()> + Send,
    ) -> Result<()> {
        ensure!(
            self.has_compactable_history(),
            "no completed turns to compact"
        );
        let next = compact_items(model, self.id, &self.history).await?;
        // Never discard history on interruption, provider errors or stale writers.
        publish(&next)?;
        self.history = next;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checkpoint_replaces_previous_summary_and_handles_unicode() {
        let user = user_text("🎵".repeat(RETAIN_BYTES));
        let first = replacement(&[user], "first summary");
        assert_eq!(first.len(), 2);
        assert!(CodexThread::is_compaction_checkpoint(&first));
        let next = replacement(&first, "second summary");
        assert_eq!(next.len(), 2);
        assert_eq!(next[0], first[0]);
        assert_ne!(next[1], first[1]);
        assert!(!CodexThread::is_compaction_checkpoint(&model_input(&first)));
    }

    #[test]
    fn oversized_history_keeps_complete_turns_and_reports_omissions() -> Result<()> {
        let mut history = vec![user_text("start".into())];
        let huge: ResponseItem =
            serde_json::from_value(json!({"type":"message","role":"assistant",
            "content":[{"type":"output_text","text":"x".repeat(4096)}]}))?;
        history.push(huge.clone());
        let fallback = fit_history(&history, 1024)?;
        assert_eq!(fallback.len(), 2);
        assert_eq!(fallback[1], history[0]);
        assert!(serde_json::to_string(&fallback[0])?.contains("omitted"));
        let recent: Vec<ResponseItem> = serde_json::from_value(json!([
            {"type":"message","role":"user","content":[{"type":"input_text","text":"recent"}]},
            {"type":"function_call","call_id":"abc","name":"echo","arguments":"{}"},
            {"type":"function_call_output","call_id":"abc","output":"done"},
            {"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}
        ]))?;
        history.extend(recent.clone());
        let fitted = fit_history(&history, 1024)?;
        assert_eq!(fitted[1..], recent);
        assert!(serde_json::to_vec(&fitted)?.len() - 1 <= 1024);
        assert_eq!(fit_history(&history, 8192)?, history);
        history.push(huge);
        let fallback = fit_history(&history, 1024)?;
        assert_eq!(fallback.len(), 3);
        assert_eq!(fallback[2], recent[0]);
        Ok(())
    }

    #[test]
    fn scheduled_inputs_are_not_promoted_to_user_prompts() -> Result<()> {
        let envelope = crate::heartbeat_input("run_1", "2026-09-23T00:00:00Z", "check")?;
        let item = crate::user_item(&[envelope], crate::UserInputOrigin::Heartbeat)?;
        let next = replacement(&[item], "completed");
        assert_eq!(next.len(), 1);
        assert!(CodexThread::is_compaction_checkpoint(&next));
        Ok(())
    }
}
