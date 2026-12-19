//! Versioned Coordinator contract. No Coordinator code or database is linked here.
use super::*;
use codex_protocol::ThreadId;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReviewReminder {
    version: u8,
    reminder_id: String,
    repository_id: String,
    workstream_id: Option<String>,
    owner_thread_id: String,
    pub(super) alarm_namespace: String,
    window_start_ms: i64,
    window_end_ms: i64,
    pub(super) due_at_ms: i64,
    last_completed_receipt: Option<String>,
    escalation: bool,
}
impl ReviewReminder {
    pub(super) fn event(
        self,
        cursor: u64,
        occurred_at: &str,
    ) -> Result<PublishedEvent, SourceError> {
        if self.version != 1
            || self.alarm_namespace != REVIEW_NAMESPACE
            || self.window_start_ms < 0
            || self.window_end_ms <= self.window_start_ms
            || self.due_at_ms < self.window_end_ms
            || (!self.escalation && self.due_at_ms != self.window_end_ms)
        {
            return Err(SourceError::InvalidEnvelope);
        }
        let mut labels = BTreeMap::from([
            ("reminder_id".into(), self.reminder_id),
            ("repository_id".into(), self.repository_id),
            ("owner_thread_id".into(), self.owner_thread_id),
            ("alarm_namespace".into(), self.alarm_namespace),
            ("window_start_ms".into(), self.window_start_ms.to_string()),
            ("window_end_ms".into(), self.window_end_ms.to_string()),
            ("escalation".into(), self.escalation.to_string()),
            ("due_at_ms".into(), self.due_at_ms.to_string()),
        ]);
        if let Some(scope) = self.workstream_id {
            labels.insert("workstream_id".into(), scope);
        }
        if let Some(receipt) = self.last_completed_receipt {
            labels.insert("last_completed_receipt".into(), receipt);
        }
        let event = PublishedEvent {
            id: cursor.to_string(),
            source: "devcoordinator".into(),
            event_type: "review.reminder".into(),
            cursor: SourceCursor {
                sequence: cursor,
                value: None,
            },
            labels,
            occurred_at_ms: DateTime::parse_from_rfc3339(occurred_at)
                .map_err(|_| SourceError::InvalidEnvelope)?
                .timestamp_millis(),
        };
        event.validate().map_err(|_| SourceError::InvalidEnvelope)?;
        Ok(event)
    }
}

pub(super) async fn deliver(
    store: &SqliteEventSubscriptionStore,
    service: &EventSubscriptionService,
    event: &PublishedEvent,
) -> Result<(), SourceError> {
    let Ok(owner) = ThreadId::from_string(&event.labels["owner_thread_id"]) else {
        return Ok(());
    };
    let subscriptions = store
        .coordinator_subscriptions(owner)
        .await
        .map_err(|_| SourceError::Unavailable)?;
    for subscription in subscriptions {
        if event.labels["owner_thread_id"] != subscription.thread_id.to_string()
            || !subscription
                .filter
                .as_ref()
                .is_some_and(|filter| filter.matches(event))
        {
            continue;
        }
        let labels = &event.labels;
        let spec = codex_event_subscriptions::AlarmSpec {
            dedupe_key: format!("{}:{}", labels["alarm_namespace"], labels["reminder_id"]),
            project_id: Some(labels["repository_id"].clone()),
            workstream_id: labels.get("workstream_id").cloned(),
            subject: if labels["escalation"] == "true" {
                "Performance review escalation"
            } else {
                "Performance review due"
            }
            .into(),
            summary: format!(
                "Coordinator review window [{},{}). Check review.policy.status before unrelated work. Skip inactive, transferred or covered reminders. Read review.prepare for this scope and check pending_follow_up first. Follow all evidence and usage pages. Read usage_stats performance_review for from_at_ms={} and to_at_ms={} including descendants where applicable. Reassemble reportSections and every outcome through the last cursor. Preserve all categories and gaps. Compare request-to-verified-outcome wall time first, then official API cost. Measure the previous change or explain deferral. Follow Coordinator instructions for review.record and retain its receipt. Last receipt {}. Use alarm_ack(alarm_id) to acknowledge this reminder only. An outstanding escalation requires a completed review or explicit user override.",
                labels["window_start_ms"],
                labels["window_end_ms"],
                labels["window_start_ms"],
                labels["window_end_ms"],
                labels
                    .get("last_completed_receipt")
                    .map_or("none", String::as_str)
            ),
            absolute_at_ms: Some(
                labels["due_at_ms"]
                    .parse()
                    .map_err(|_| SourceError::InvalidEnvelope)?,
            ),
            relative_ms: None,
            active_work_ms: None,
            operation_result: None,
            expires_at_ms: None,
        };
        store
            .set_alarm(
                subscription.thread_id,
                spec,
                chrono::Utc::now().timestamp_millis(),
            )
            .await
            .map_err(|_| SourceError::Unavailable)?;
        service.notify_thread_ready(subscription.thread_id);
        // A partial write can replay safely under the stable reminder key.
        store
            .advance_event_route(subscription.id, event.cursor.sequence)
            .await
            .map_err(|_| SourceError::Unavailable)?;
    }
    Ok(())
}
