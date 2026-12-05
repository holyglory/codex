use super::PublishedEvent;
use super::REVIEW_NAMESPACE;
use super::SourceError;
use super::alarm::ReviewReminder;
use chrono::DateTime;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use serde_json::json;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

const MAX_ENVELOPE_BYTES: usize = 65_536;
const MAX_PENDING_REMINDERS: usize = 4_096;
const PAGE_SIZE: usize = 16;

pub(super) struct Batch {
    pub(super) cursor: u64,
    pub(super) events: Vec<PublishedEvent>,
}

#[derive(Deserialize)]
struct Envelope<T> {
    protocol: u8,
    ok: bool,
    data: Option<T>,
    error: Option<Failure>,
}

#[derive(Deserialize)]
struct Failure {
    code: String,
}

async fn request<T: DeserializeOwned>(
    operation: &str,
    params: Value,
    cancellation: &CancellationToken,
) -> Result<T, SourceError> {
    if cancellation.is_cancelled() {
        return Err(SourceError::Cancelled);
    }
    let mut command = Command::new("devcoordinator2");
    command
        .args(["--client", "codex", "call", operation, "--params"])
        .arg(params.to_string())
        .env_remove("DEVCOORDINATOR_WORK_CONTEXT")
        .env_remove("CODEX_ALARM_CONTEXT")
        .env_remove("CODEX_ALARM_ACTIVATION")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    #[cfg(target_os = "linux")]
    {
        let parent = i32::try_from(std::process::id()).map_err(|_| SourceError::Unavailable)?;
        // SAFETY: the child only installs its parent-death signal before exec.
        unsafe {
            command
                .pre_exec(move || codex_utils_pty::process_group::set_parent_death_signal(parent));
        }
    }
    #[cfg(windows)]
    let job = codex_utils_pty::JobObject::create().map_err(|_| SourceError::Unavailable)?;
    #[cfg(windows)]
    let mut child = job
        .spawn_contained(&mut command)
        .map_err(|_| SourceError::Unavailable)?;
    #[cfg(not(windows))]
    let mut child = command.spawn().map_err(|_| SourceError::Unavailable)?;

    let result = tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(SourceError::Cancelled),
        result = async {
            let stdout = child.stdout.take().ok_or(SourceError::Unavailable)?;
            let mut bytes = Vec::new();
            stdout.take((MAX_ENVELOPE_BYTES + 1) as u64).read_to_end(&mut bytes).await.map_err(|_| SourceError::Unavailable)?;
            if bytes.len() > MAX_ENVELOPE_BYTES {
                return Err(SourceError::InvalidEnvelope);
            }
            let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await
                .map_err(|_| SourceError::Unavailable)?
                .map_err(|_| SourceError::Unavailable)?;
            let envelope: Envelope<T> = serde_json::from_slice(&bytes).map_err(|_| SourceError::InvalidEnvelope)?;
            if envelope.protocol != 3 {
                return Err(SourceError::InvalidEnvelope);
            }
            if !envelope.ok || !status.success() {
                return Err(if envelope.error.is_some_and(|error| error.code == "cursor_stale") {
                    SourceError::CursorStale
                } else {
                    SourceError::Unavailable
                });
            }
            envelope.data.ok_or(SourceError::InvalidEnvelope)
        } => result,
    };
    if child.id().is_some() {
        let _ = child.kill().await;
    }
    result
}

#[derive(Deserialize)]
struct PendingPage {
    cursor: u64,
    reminders: Vec<ReviewReminder>,
    next_after_id: Option<u64>,
}

pub(super) async fn pending(cancellation: &CancellationToken) -> Result<Batch, SourceError> {
    let mut after = 0;
    let mut watermark = None;
    let mut events = Vec::new();
    loop {
        let page: PendingPage = tokio::time::timeout(
            Duration::from_secs(10),
            request(
                "review.delivery.pending",
                json!({"alarm_namespace": REVIEW_NAMESPACE, "after_id": after}),
                cancellation,
            ),
        )
        .await
        .map_err(|_| SourceError::Unavailable)??;
        if page.reminders.len() > PAGE_SIZE
            || events.len() + page.reminders.len() > MAX_PENDING_REMINDERS
        {
            return Err(SourceError::InvalidEnvelope);
        }
        // Later pages can observe newer events. Start the stream at the first page's watermark.
        let cursor = *watermark.get_or_insert(page.cursor);
        for reminder in page.reminders {
            let due = DateTime::from_timestamp_millis(reminder.due_at_ms)
                .ok_or(SourceError::InvalidEnvelope)?;
            events.push(reminder.event(cursor, &due.to_rfc3339())?);
        }
        match page.next_after_id {
            Some(next) if next > after && events.len() < MAX_PENDING_REMINDERS => after = next,
            Some(_) => return Err(SourceError::InvalidEnvelope),
            None => return Ok(Batch { cursor, events }),
        }
    }
}

#[derive(Deserialize)]
struct WaitResult {
    cursor: u64,
    events: Vec<Delivery>,
}

#[derive(Deserialize)]
struct Delivery {
    event: OwnedEvent,
}

#[derive(Deserialize)]
struct OwnedEvent {
    cursor: u64,
    occurred_at: String,
    event: Payload,
}

#[derive(Deserialize)]
#[serde(tag = "category", content = "data", rename_all = "snake_case")]
enum Payload {
    Other {
        kind: String,
        review: Option<ReviewReminder>,
    },
    #[serde(other)]
    Unknown,
}

impl WaitResult {
    fn into_batch(self, after: u64) -> Result<Batch, SourceError> {
        if self.cursor < after || self.events.len() > PAGE_SIZE {
            return Err(SourceError::InvalidEnvelope);
        }
        let mut previous = after;
        let mut events = Vec::new();
        for delivery in self.events {
            let record = delivery.event;
            if record.cursor <= previous || record.cursor > self.cursor {
                return Err(SourceError::InvalidEnvelope);
            }
            previous = record.cursor;
            if let Payload::Other { kind, review } = record.event
                && kind == "review.reminder"
            {
                let review = review.ok_or(SourceError::InvalidEnvelope)?;
                if review.alarm_namespace == REVIEW_NAMESPACE {
                    events.push(review.event(record.cursor, &record.occurred_at)?);
                }
            }
        }
        Ok(Batch {
            cursor: self.cursor,
            events,
        })
    }
}

pub(super) async fn wait(
    after: u64,
    cancellation: &CancellationToken,
) -> Result<Batch, SourceError> {
    let page: WaitResult = request(
        "event.wait",
        json!({"cursor": after, "limit": PAGE_SIZE, "filters": [{"filter_id":"codex","categories":["other"],"kinds":["review.reminder"]}]}),
        cancellation,
    ).await?;
    page.into_batch(after)
}
