use codex_event_subscriptions::Alarm;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ContentItemKind;
use codex_protocol::models::ResponseItem;
use codex_protocol::models::input_text;

use super::ContextualUserFragment;

pub(crate) struct DurableAlarmContext<'a>(pub(crate) &'a Alarm);

impl DurableAlarmContext<'_> {
    /// Recognize a previously flushed alarm when the older runtime exited
    /// before writing its delivery receipt.
    pub(crate) fn matches_legacy_input(item: &ResponseItem, alarm: &Alarm) -> bool {
        let ResponseItem::Message {
            role,
            content,
            internal_chat_message_metadata_passthrough: Some(metadata),
            ..
        } = item
        else {
            return false;
        };
        let [ContentItem::InputText { text }] = content.as_slice() else {
            return false;
        };
        if role != "developer"
            || text.len() > 8 * 1024 + 64
            || !matches!(metadata.content_item_kinds.as_deref(),
                Some([kind]) if kind.0 == "event_subscription.wake")
        {
            return false;
        }
        let Some(payload) = text
            .strip_prefix("<event_subscription_wake>\n")
            .and_then(|body| body.split_once('\n').map(|(_, json)| json))
            .and_then(|json| json.strip_suffix("\n</event_subscription_wake>"))
        else {
            return false;
        };
        let Ok(payload) = serde_json::from_str::<serde_json::Value>(payload) else {
            return false;
        };
        let id = alarm.id.to_string();
        let owner = alarm.thread_id.to_string();
        payload["notifications"]
            .as_array()
            .is_some_and(|notifications| {
                notifications.iter().any(|entry| {
                    let event = &entry["event"];
                    event["source"] == "codex.alarm"
                        && event["eventType"] == "alarm.due"
                        && event["alarm"]["alarm_id"] == id
                        && event["alarm"]["owner_thread_id"] == owner
                })
            })
    }
}

impl ContextualUserFragment for DurableAlarmContext<'_> {
    fn role(&self) -> &'static str {
        "user"
    }

    fn content_kind(&self) -> ContentItemKind {
        ContentItemKind("alarm.due".into())
    }

    fn markers(&self) -> (&'static str, &'static str) {
        Self::type_markers()
    }

    fn type_markers() -> (&'static str, &'static str) {
        ("<durable_alarm>", "</durable_alarm>")
    }

    fn body(&self) -> ContentItem {
        let alarm = self.0;
        let payload = serde_json::json!({
            "alarm_id": alarm.id,
            "subject": alarm.spec.subject,
            "summary": alarm.spec.summary,
            "due_at_ms": alarm.due_at_ms,
        });
        let payload = payload
            .to_string()
            .replace('<', "\\u003c")
            .replace('>', "\\u003e");
        input_text(format!("\n{payload}\n"))
    }
}
