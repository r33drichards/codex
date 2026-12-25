//! Only supersede standalone operator probes, never general instructions.
use serde_json::Value;

fn number(word: &str) -> Option<u64> {
    let digits = word.strip_prefix("ACK")?;
    (digits.bytes().all(|b| b.is_ascii_digit())).then(|| digits.parse().ok())?
}

pub(crate) fn probe(text: &str) -> Option<u64> {
    let text = text.trim().to_ascii_uppercase();
    let text = text.strip_prefix("CODEX: ").unwrap_or(&text);
    let text = text.strip_prefix("REPLY ").unwrap_or(text);
    number(
        text.strip_prefix("ONLY ")
            .unwrap_or(text)
            .trim_end_matches('.'),
    )
}

pub(crate) fn answered(job: &Value, scope: &str, requested: u64, turns: &[Value]) -> bool {
    let Some(accepted) = job["acceptedAt"].as_u64().filter(|t| *t > 0) else {
        return false;
    };
    job["queuedBehind"].is_string()
        && job["trust"] == true
        && turns.iter().rev().any(|turn| {
            turn["webhookScope"] == scope
                && turn["status"] == "completed"
                && turn["startedAt"]
                    .as_u64()
                    .is_some_and(|t| t > accepted / 1000)
                && turn["items"]
                    .as_array()
                    .and_then(|items| {
                        items
                            .iter()
                            .rev()
                            .find(|i| i["type"] == "agentMessage" && i["phase"] != "commentary")
                    })
                    .and_then(|item| item["text"].as_str())
                    .and_then(|text| text.split_whitespace().next())
                    .and_then(|word| number(word.trim_end_matches(['.', ':', ','])))
                    .is_some_and(|n| n >= requested)
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compound_requests_require_more_than_a_later_ack() {
        // #134: a count doesn't complete a standing task, and a later
        // equivalent test doesn't establish what an earlier exec did.
        // Only the incoming messages are verbatim; no reply was preserved.
        for text in [
            "ACK046A reply ACK046A wood count, then continue wood.",
            "ACK047 timeout test: call any read-only weechat tool with timeout_ms=1, expect a recoverable error result, then reply ACK047 plus the error text, then continue wood with exact count.",
            "ACK048 timeout test via exec: await a read-only weechat tool with timeout_ms=1, expect recoverable timed-out error result, then reply ACK048 plus error text, then continue wood exact count.",
            "ACK048B inspect only: in exec, print ALL_TOOLS entry and any schema you can see for the read-only weechat tool you tried; does it declare timeout_ms, and what exact call did you make? Reply ACK048B with that, then continue wood.",
            "ACK901 then send the invoice.",
        ] {
            assert_eq!(probe(text), None, "{text}");
        }
    }

    #[test]
    fn direct_status_request_is_not_a_queued_probe() {
        // #134: the channel update was observed, but no turn receipt
        // established that the status request and continuation were handled.
        let text = "Status check from muse: are you still running wood? Reply exact deposited/carried count, health/food, location, then continue. Last update 766/3456 at 21:18 EST.";
        assert_eq!(probe(text), None);

        // Isolate the queue guard even when a later ACK would otherwise match.
        let job = json!({"queuedBehind":null,"acceptedAt":100000,"trust":true,"scope":"irc"});
        let turns = [
            json!({"webhookScope":"irc","startedAt":10900,"status":"completed",
            "items":[{"type":"agentMessage","text":"ACK902"}]}),
        ];
        assert!(!answered(&job, "irc", 901, &turns));
    }

    #[test]
    fn later_answer_supersedes_only_queued_ack() {
        let job = json!({"queuedBehind":"parent","acceptedAt":100000,"trust":true,"scope":"irc"});
        let mut turns = [
            json!({"webhookScope":"irc","startedAt":10900,"status":"completed",
            "items":[{"type":"agentMessage","text":"ACK902"}]}),
        ];
        assert_eq!(probe("codex: reply only ACK901."), Some(901));
        assert_eq!(probe("ACK901 and deposit wood"), None);
        assert!(answered(&job, "irc", 901, &turns));
        assert!(!answered(&job, "irc", 903, &turns));
        turns[0]["webhookScope"] = json!("other");
        assert!(!answered(&job, "irc", 901, &turns));
        turns[0]["webhookScope"] = json!("irc");
        turns[0]["startedAt"] = json!(100);
        assert!(!answered(&job, "irc", 901, &turns));
    }
}
