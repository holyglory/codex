//! Exact capability differences between persistent chats and ephemeral predictions.

use serde_json::Value;
use serde_json::json;

const DURABLE_ALARM_NAMES: [&str; 5] = [
    "alarm_ack",
    "alarm_cancel",
    "alarm_list",
    "alarm_set",
    "alarm_status",
];

pub const DURABLE_ALARM_REMOVAL_NOTICE: &str = concat!(
    "The following tools are no longer available. Do not call them:",
    "\n- functions.alarm_ack",
    "\n- functions.alarm_cancel",
    "\n- functions.alarm_list",
    "\n- functions.alarm_set",
    "\n- functions.alarm_status",
);

/// Assert the exact durable-alarm capability set before comparing shared tools.
pub fn without_durable_alarm_tools(tools: &Value, expected_present: bool) -> Value {
    let mut tools = tools.as_array().expect("tool declarations").clone();
    let mut removed = Vec::new();
    let mut retain_shared = |tool: &Value| {
        let name = tool["name"].as_str();
        let is_alarm = tool["type"] == "function"
            && name.is_some_and(|name| DURABLE_ALARM_NAMES.contains(&name));
        if is_alarm {
            removed.push(name.expect("matched alarm name").to_string());
        }
        !is_alarm
    };
    for tool in &mut tools {
        if tool["type"] == "namespace" && tool["name"] == "functions" {
            tool["tools"]
                .as_array_mut()
                .expect("functions namespace tools")
                .retain(&mut retain_shared);
        }
    }
    tools.retain(retain_shared);
    removed.sort_unstable();
    let expected = if expected_present {
        DURABLE_ALARM_NAMES
            .into_iter()
            .map(str::to_string)
            .collect()
    } else {
        Vec::new()
    };
    assert_eq!(removed, expected);
    Value::Array(tools)
}

/// Remove only the exact expected retirement notice, preserving all other input.
pub fn remove_durable_alarm_notice(body: &mut Value) {
    let input = body["input"].as_array_mut().expect("request input");
    let positions = input
        .iter()
        .enumerate()
        .filter_map(|(index, item)| {
            (item["role"] == "developer"
                && item["content"]
                    == json!([{
                        "type": "input_text", "text": DURABLE_ALARM_REMOVAL_NOTICE
                    }]))
            .then_some(index)
        })
        .collect::<Vec<_>>();
    assert_eq!(
        positions.len(),
        1,
        "one exact durable-alarm retirement notice"
    );
    let removed = input.remove(positions[0]);
    assert_eq!(
        removed["internal_chat_message_metadata_passthrough"]["content_item_kinds"],
        json!(["tools.removed_definition"])
    );
}
