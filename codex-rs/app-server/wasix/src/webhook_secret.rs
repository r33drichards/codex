//! Treat recognized credentials as non-deliverable, not as text to mask
//! and then execute. Never log matching values.
use serde_json::Value;

fn sensitive_text(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if [
        "bearer ",
        "whsec_",
        "sk-proj-",
        "ghp_",
        "github_pat_",
        "-----begin private key",
    ]
    .iter()
    .any(|prefix| lower.contains(prefix))
    {
        return true;
    }
    // Twitch stream keys, including an unlabelled key in an RTMP URL.
    if lower.match_indices("live_").any(|(i, _)| {
        lower[i + 5..].split_once('_').is_some_and(|(id, rest)| {
            !id.is_empty()
                && id.bytes().all(|b| b.is_ascii_digit())
                && rest.starts_with(|c: char| c.is_ascii_alphanumeric())
        })
    }) {
        return true;
    }
    let normalized = lower.replace(['-', '_'], " ");
    [
        "stream key",
        "streamkey",
        "api key",
        "apikey",
        "password",
        "secret",
        "token",
        "authorization",
    ]
    .iter()
    .any(|label| {
        normalized.match_indices(label).any(|(i, _)| {
            let tail = normalized[i + label.len()..].trim_start_matches([' ', '\t', '"', '\'']);
            tail.starts_with([':', '=']) || tail.starts_with("is ")
        })
    })
}

pub(crate) fn sensitive(value: &Value) -> bool {
    match value {
        Value::String(text) => sensitive_text(text),
        Value::Array(items) => items.iter().any(sensitive),
        Value::Object(fields) => fields.iter().any(|(key, value)| {
            matches!(
                key.to_ascii_lowercase()
                    .replace(['-', '_', ' '], "")
                    .as_str(),
                "streamkey"
                    | "twitchstreamkey"
                    | "apikey"
                    | "password"
                    | "secret"
                    | "clientsecret"
                    | "token"
                    | "accesstoken"
                    | "refreshtoken"
                    | "authorization"
            ) || sensitive(value)
        }),
        _ => false,
    }
}

pub(crate) fn replay_blocked(job: &Value) -> bool {
    job.get("event")
        .is_none_or(|event| !event.is_object() || sensitive(event))
        || job["redacted"] == true
}

pub(crate) fn redact(record: &mut Value) {
    if sensitive(record) {
        *record = serde_json::json!({
            "redacted": true,
            "failureReason": record["failureReason"],
            "deadLetteredAt": record["deadLetteredAt"],
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn blocks_replay_and_drops_all_copies() {
        for data in [
            json!({"text":"rtmp://example.invalid/live_123_fixture"}),
            json!({"nested":[{"streamKey":"fixture"}]}),
            json!({"text":"STREAM_KEY = fixture"}),
            json!({"text":"Authorization: Bearer fixture"}),
        ] {
            let mut job = json!({"event":{"data":data},"failureDetail":"fixture","failureReason":"turn_failed"});
            assert!(replay_blocked(&job));
            redact(&mut job);
            assert!(!job.to_string().contains("fixture"));
            assert!(replay_blocked(&job));
        }
    }

    #[test]
    fn ordinary_messages_replay_but_sensitive_diagnostics_are_removed() {
        let mut job = json!({"event":{"data":{"text":"rotate the stream key"}}});
        assert!(!replay_blocked(&job));
        let original = job.clone();
        redact(&mut job);
        assert_eq!(job, original);
        job["failureDetail"] = json!("password=fixture");
        redact(&mut job);
        assert_eq!(job["redacted"], true);
    }
}
