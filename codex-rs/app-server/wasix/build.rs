//! Extract the native Astra policy without shipping the full model catalog in the WebC.
use serde_json::{Value, json};
use std::{env, fs, path::PathBuf};

fn main() {
    println!("cargo:rerun-if-changed=../../models-manager/models.json");
    let catalog: Value = serde_json::from_str(include_str!("../../models-manager/models.json"))
        .expect("invalid bundled model catalog");
    let astra = catalog["models"]
        .as_array()
        .unwrap()
        .iter()
        .find(|model| model["slug"] == "gpt-6.3-astra")
        .expect("missing native Astra policy");
    let messages = &astra["model_messages"];

    // Keep the native task and follow-through guidance. The surrounding sections
    // assume the CLI's sleep, notification and Up Next tools and a fixed cadence.
    let instructions = messages["persistent_instructions"]
        .as_str()
        .and_then(|text| text.split_once("## Persistence"))
        .and_then(|(_, rest)| rest.split_once("## Misc"))
        .expect("review Astra's persistent instructions for WASIX")
        .0;
    let mut budget = messages["persistent_turn_budget"].clone();
    let guidance = budget["instructions"]
        .as_str()
        .and_then(|text| text.split_once(" You can use clock.curr_time"))
        .expect("review Astra's budget guidance for WASIX")
        .0
        .replace("24-hour time budget", "time budget");
    budget["instructions"] = Value::String(guidance);
    let policy = json!({
        "ultra": astra["multi_agent_reasoning_effort"],
        "instructions": format!("## Persistence{}", instructions.trim_end()),
        "budget": budget,
    });
    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    fs::write(out.join("astra-policy.json"), policy.to_string()).unwrap();

    // Keep picker metadata separate from instructions and provider policies.
    // The runtime exposes only the single model configured by the operator.
    let picker: serde_json::Map<_, _> = catalog["models"]
        .as_array().unwrap().iter().map(|model| {
            let slug = model["slug"].as_str().unwrap();
            let efforts = model["supported_reasoning_levels"].as_array().unwrap().iter()
                .map(|preset| json!({"reasoningEffort": preset["effort"], "description": preset["description"]}))
                .collect::<Vec<_>>();
            (slug.to_owned(), json!({
                "id": slug,
                "model": slug,
                "displayName": model["display_name"],
                "description": model["description"],
                "isDefault": true,
                "hidden": model["visibility"] != "list",
                "inputModalities": model["input_modalities"],
                "supportedReasoningEfforts": efforts,
                "defaultReasoningEffort": model["default_reasoning_level"]
            }))
        }).collect();
    fs::write(out.join("picker.json"), Value::Object(picker).to_string()).unwrap();
}
