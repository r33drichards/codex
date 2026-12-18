//! Validate the selected accounts/check entry without accepting a new destination.
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;

const INVALID: &str = "unsupported or ambiguous ChatGPT workspace routing";

pub(super) fn resolve(body: &Value, account_id: &str) -> Result<Option<&'static str>> {
    ensure!(
        !account_id.is_empty() && account_id.trim() == account_id && account_id != "default",
        INVALID
    );
    match &body["accounts"] {
        Value::Array(list) => {
            let mut matches = list.iter().filter(|entry| entry["id"] == account_id);
            let entry = matches.next().context(INVALID)?;
            ensure!(matches.next().is_none(), INVALID);
            route(entry, entry)
        }
        Value::Object(map) => {
            // The legacy response may also contain a duplicate "default" alias.
            let order = body["account_ordering"].as_array().context(INVALID)?;
            let selected_ids = order.iter().filter(|id| id.as_str() == Some(account_id));
            ensure!(selected_ids.count() == 1, INVALID);
            let selected = map.get(account_id).context(INVALID)?;
            ensure!(selected["account"]["account_id"] == account_id, INVALID);
            let header = route(selected, &selected["account"])?;
            for (key, entry) in map {
                if key != account_id && entry["account"]["account_id"] == account_id {
                    ensure!(key == "default", INVALID);
                    ensure!(route(entry, &entry["account"])? == header, INVALID);
                }
            }
            Ok(header)
        }
        _ => bail!(INVALID),
    }
}

fn route(entry: &Value, account: &Value) -> Result<Option<&'static str>> {
    let access = &entry["can_access_with_session"];
    ensure!(access.is_null() || access.as_bool() == Some(true), INVALID);
    for flag in ["is_deactivated", "is_fedramp_compliant_workspace"] {
        ensure!(
            matches!(account.get(flag), None | Some(Value::Bool(false))),
            INVALID
        );
    }
    ensure!(
        matches!(
            account["workspace_backend_origin"].as_str(),
            Some("https://chatgpt.com" | "https://chatgpt.com/" | "NO_CONSTRAINT")
        ),
        INVALID
    );
    match account["account_routing_override"].as_str() {
        Some("NO_CONSTRAINT") => Ok(None),
        Some("us") => Ok(Some("us")),
        Some("us_cr") => Ok(Some("us_cr")),
        _ => bail!(INVALID),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn uses_only_the_selected_workspace() -> Result<()> {
        let mut selected = json!({"id":"a", "workspace_backend_origin":"NO_CONSTRAINT",
            "account_routing_override":"NO_CONSTRAINT"});
        assert_eq!(
            resolve(&json!({"accounts":[{"id":"b"},selected]}), "a")?,
            None
        );
        selected["workspace_backend_origin"] = json!("https://chatgpt.com/");
        selected["account_routing_override"] = json!("us_cr");
        assert_eq!(
            resolve(&json!({"accounts":[selected]}), "a")?,
            Some("us_cr")
        );
        assert!(resolve(&json!({"accounts":[selected,selected]}), "a").is_err());
        assert!(resolve(&json!({"accounts":[selected]}), "b").is_err());
        Ok(())
    }

    #[test]
    fn checks_legacy_map_identity_and_aliases() -> Result<()> {
        let entry = json!({"account":{"account_id":"a","account_routing_override":"us",
            "workspace_backend_origin":"https://chatgpt.com"}});
        let mut body = json!({"account_ordering":["a"],"accounts":{"default":entry,"a":entry}});
        assert_eq!(resolve(&body, "a")?, Some("us"));
        body["accounts"]["default"]["account"]["account_routing_override"] = json!("us_cr");
        assert!(resolve(&body, "a").is_err());
        body["accounts"]["a"]["account"]["account_id"] = json!("b");
        assert!(resolve(&body, "a").is_err());
        Ok(())
    }

    #[test]
    fn rejects_incomplete_or_unsupported_routes() {
        for (key, value) in [
            (
                "workspace_backend_origin",
                json!("https://chatgpt.com@other.invalid"),
            ),
            ("workspace_backend_origin", json!("https://gov.chatgpt.com")),
            ("account_routing_override", json!("unknown")),
            ("account_routing_override", Value::Null),
            ("is_fedramp_compliant_workspace", json!(true)),
            ("is_deactivated", json!(true)),
            ("can_access_with_session", json!(false)),
        ] {
            let mut entry = json!({"id":"a","workspace_backend_origin":"https://chatgpt.com",
                "account_routing_override":"us"});
            entry[key] = value;
            assert!(resolve(&json!({"accounts":[entry]}), "a").is_err());
        }
        assert!(resolve(&json!({"accounts":[{"id":"a"}]}), "a").is_err());
    }
}
