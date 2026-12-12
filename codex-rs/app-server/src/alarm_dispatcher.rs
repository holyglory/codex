use std::collections::HashMap;
use std::time::Duration;

use codex_event_subscriptions::Alarm;
use codex_protocol::ThreadId;
use codex_state::SqliteEventSubscriptionStore;
use futures::StreamExt;
use tokio_util::task::AbortOnDropHandle;

use crate::request_processors::ThreadRequestProcessor;

const IDLE_RECHECK: Duration = Duration::from_secs(30);
const PENDING_RECHECK: Duration = Duration::from_secs(2);

pub(crate) struct AlarmDispatcher {
    service: codex_event_subscriptions::EventSubscriptionService,
    task: AbortOnDropHandle<()>,
}

impl AlarmDispatcher {
    pub(crate) fn spawn(
        store: SqliteEventSubscriptionStore,
        processor: ThreadRequestProcessor,
    ) -> Self {
        let service = store.service();
        service.set_running(/*running*/ true);
        let task = AbortOnDropHandle::new(tokio::spawn(run(store, processor)));
        Self { service, task }
    }

    pub(crate) fn stop(&self) {
        self.service.set_running(/*running*/ false);
        self.task.abort();
    }
}

impl Drop for AlarmDispatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

async fn run(store: SqliteEventSubscriptionStore, processor: ThreadRequestProcessor) {
    let service = store.service();
    loop {
        let delay = match dispatch_pass(&store, &processor).await {
            Ok(delay) => delay,
            Err(error) => {
                tracing::warn!(%error, "could not check durable alarms");
                PENDING_RECHECK
            }
        };
        tokio::select! {
            _ = service.wait_until_changed() => {}
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

async fn dispatch_pass(
    store: &SqliteEventSubscriptionStore,
    processor: &ThreadRequestProcessor,
) -> Result<Duration, codex_event_subscriptions::StoreError> {
    let now = chrono::Utc::now().timestamp_millis();
    if store
        .next_alarm_deadline()
        .await?
        .is_some_and(|deadline| deadline <= now)
    {
        store.collect_alarm_deadlines(now).await?;
    }
    let alarms = store.due_alarms().await?;
    let retry = if alarms.is_empty() {
        IDLE_RECHECK
    } else {
        PENDING_RECHECK
    };
    let mut by_thread = HashMap::<ThreadId, Vec<Alarm>>::new();
    for alarm in alarms {
        by_thread.entry(alarm.thread_id).or_default().push(alarm);
    }
    futures::stream::iter(by_thread)
        .for_each_concurrent(/*limit*/ 8, |(thread_id, alarms)| async move {
            if let Err(error) = dispatch_thread(store, processor, thread_id, alarms).await {
                tracing::debug!(%thread_id, %error, "durable alarm remains pending");
            }
        })
        .await;
    let remaining = store.next_alarm_deadline().await?.map(|deadline| {
        let now = chrono::Utc::now().timestamp_millis();
        Duration::from_millis(deadline.saturating_sub(now).max(1) as u64)
    });
    Ok(remaining.map_or(retry, |delay| delay.min(retry)))
}

async fn dispatch_thread(
    store: &SqliteEventSubscriptionStore,
    processor: &ThreadRequestProcessor,
    thread_id: ThreadId,
    alarms: Vec<Alarm>,
) -> anyhow::Result<()> {
    let thread = match processor.thread_manager.get_thread(thread_id).await {
        Ok(thread) if !thread.has_shutdown_status() => thread,
        Ok(_) | Err(_) => {
            let policy = store.read_wake_policy(thread_id).await?;
            if !alarms
                .iter()
                .any(|alarm| policy.allows_background(alarm.id))
            {
                return Ok(());
            }
            processor.load_thread_for_durable_alarm(thread_id).await?
        }
    };
    for alarm in &alarms {
        if thread.dispatch_durable_alarm(alarm).await? {
            break;
        }
    }
    Ok(())
}
