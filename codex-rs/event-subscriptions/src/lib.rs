//! Types and notifications for durable one-shot alarms.

mod alarm;
mod types;
mod wake_policy;

pub use alarm::*;
pub use types::*;
pub use wake_policy::*;

use codex_protocol::ThreadId;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use thiserror::Error;
use tokio::sync::Notify;

pub const MAX_EVENT_TYPES: usize = 32;
pub const MAX_LABELS: usize = 16;
pub const MAX_SUBSCRIPTIONS_PER_THREAD: usize = 128;
pub const MAX_TOTAL_SUBSCRIPTIONS: usize = 4_096;

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum StoreError {
    #[error("the subscription store is unavailable: {0}")]
    Unavailable(String),
    #[error("the maximum number of event subscriptions has been reached")]
    TotalCapacity,
    #[error("the thread already has the maximum number of event subscriptions")]
    ThreadCapacity,
    #[error("stored event subscription data is invalid")]
    InvalidData,
    #[error("{0}")]
    InvalidAlarmSpec(&'static str),
    #[error("wake policy changed: expected revision {expected}, current revision {actual}")]
    RevisionConflict { expected: i64, actual: i64 },
}

/// Signals the runtime to recheck the queue after an alarm, permission, or thread changes.
#[derive(Clone, Default)]
pub struct EventSubscriptionService(Arc<DispatcherSignal>);

#[derive(Default)]
struct DispatcherSignal {
    changed: Notify,
    running: AtomicBool,
}

impl EventSubscriptionService {
    pub fn set_running(&self, running: bool) {
        self.0.running.store(running, Ordering::Release);
    }

    pub fn is_running(&self) -> bool {
        self.0.running.load(Ordering::Acquire)
    }

    pub fn notify_thread_ready(&self, _thread_id: ThreadId) {
        self.notify_deadline_change();
    }

    pub fn notify_deadline_change(&self) {
        self.0.changed.notify_one();
    }

    pub async fn wait_until_changed(&self) {
        self.0.changed.notified().await;
    }
}
