use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use crate::JournalCheckpoint;
use crate::JournalReadLimits;
use crate::Result;
use crate::StorageError;
use crate::USAGE_DIRECTORY_NAME;
#[cfg(test)]
use crate::UsagePublisher;
use crate::reader::REPORT_TAIL_LIMITS;

const PUBLICATION_LIMITS: JournalReadLimits = JournalReadLimits {
    max_bytes: 16 * 1024 * 1024,
    max_entries: 16_384,
};
const RETENTION_INTERVAL: Duration = Duration::from_secs(/*secs*/ 60);
const COALESCE_INTERVAL: Duration = Duration::from_secs(/*secs*/ 5);

struct PublisherRegistration {
    owner: Weak<PublisherOwner>,
    signal: Weak<PublisherSignal>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum MaintenanceKind {
    PublicationRecovery,
    Retention,
    Reclaim,
}

struct MaintenanceRequest {
    kind: MaintenanceKind,
    completion: mpsc::SyncSender<()>,
}

struct MaintenanceHandle {
    requests: mpsc::SyncSender<MaintenanceRequest>,
    operations: crate::operation_id_maintenance::Recovery,
}

fn maintenance_channel(
    operations: crate::operation_id_maintenance::Recovery,
) -> (MaintenanceHandle, mpsc::Receiver<MaintenanceRequest>) {
    let (requests, receiver) = mpsc::sync_channel(/*bound*/ 1);
    let handle = MaintenanceHandle {
        requests,
        operations,
    };
    (handle, receiver)
}

struct PendingMaintenance {
    kind: MaintenanceKind,
    done: mpsc::Receiver<()>,
}

impl PendingMaintenance {
    fn in_flight(&self) -> bool {
        self.done.try_recv() == Err(mpsc::TryRecvError::Empty)
    }
}

type Publishers = BTreeMap<PathBuf, PublisherRegistration>;
static PUBLISHERS: OnceLock<Mutex<Publishers>> = OnceLock::new();

#[derive(Debug)]
struct PublisherSignal {
    wake: Mutex<Option<mpsc::SyncSender<()>>>,
}

impl PublisherSignal {
    fn notify(&self) {
        if let Ok(wake) = self.wake.try_lock()
            && let Some(wake) = wake.as_ref()
        {
            let _ = wake.try_send(());
        }
    }
}

#[derive(Debug)]
struct PublisherOwner {
    signal: Arc<PublisherSignal>,
    global_cancel: Arc<crate::global_review_cancel::GlobalReviewCancellation>,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl Drop for PublisherOwner {
    fn drop(&mut self) {
        self.global_cancel.cancel();
        drop(
            self.signal
                .wake
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take(),
        );
        // Never leave DuckDB work running while the host process tears down
        // its native libraries. Notification handles do not own these joins,
        // so capture remains independent of publication and report reads.
        for worker in self
            .workers
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain(..)
        {
            if worker.join().is_err() {
                tracing::warn!("usage worker ended unexpectedly during shutdown");
            }
        }
    }
}

/// Lifetime handle for the process's independent publisher for one Codex home.
/// Clones share one worker. Dropping the last handle closes its wake channel;
/// the workers finish their bounded work and join before shutdown returns.
#[derive(Clone, Debug)]
pub struct UsagePublisherRuntime {
    _owner: Arc<PublisherOwner>,
}

impl UsagePublisherRuntime {
    /// Start without waiting for recovery, publication or any report query.
    /// Multiple thread managers using the same local store share one worker.
    pub fn start(codex_home: impl Into<PathBuf>) -> Result<Self> {
        Self::start_with_retention(codex_home, crate::RetentionPolicy::default())
    }

    /// Configure detail retention for this process's shared background worker.
    pub fn start_with_retention(
        codex_home: impl Into<PathBuf>,
        policy: crate::RetentionPolicy,
    ) -> Result<Self> {
        policy.validate()?;
        let root = codex_home.into().join(USAGE_DIRECTORY_NAME);
        let mut publishers = PUBLISHERS
            .get_or_init(Mutex::default)
            .lock()
            .map_err(|_| StorageError::InvalidData("publisher registry lock poisoned".into()))?;
        publishers.retain(|_, publisher| publisher.owner.strong_count() != 0);
        if let Some(owner) = publishers
            .get(&root)
            .and_then(|entry| entry.owner.upgrade())
        {
            return Ok(Self { _owner: owner });
        }
        let (wake, receiver) = mpsc::sync_channel(1);
        let signal = Arc::new(PublisherSignal {
            wake: Mutex::new(Some(wake)),
        });
        let owner = Arc::new(PublisherOwner {
            signal: Arc::clone(&signal),
            global_cancel: crate::global_review_cancel::GlobalReviewCancellation::for_store(&root),
            workers: Mutex::default(),
        });
        let (warm, ready) = mpsc::channel();
        let warm_root = root.clone();
        let warm_signal = Arc::downgrade(&owner);
        let warm_worker = std::thread::Builder::new()
            .name("codex-usage-startup-warmup".into())
            .spawn(move || {
                if ready.recv().is_ok() {
                    prewarm_recent_chats(warm_root, warm_signal);
                }
            })?;
        let worker_root = root.clone();
        let mut retention_maintenance = crate::retention::Maintenance::default();
        let (maintenance, maintain) = maintenance_channel(retention_maintenance.operations.clone());
        let (headline, headlines) = mpsc::sync_channel(/*bound*/ 1);
        let (global, globals) = mpsc::sync_channel(/*bound*/ 1);
        let global_root = root.clone();
        let global_cancel = Arc::clone(&owner.global_cancel);
        let global_worker = std::thread::Builder::new()
            .name("codex-usage-global-analytics".into())
            .spawn(move || crate::global_review_store::run(global_root, globals, global_cancel))?;
        let headline_root = root.clone();
        let headline_worker = std::thread::Builder::new()
            .name("codex-usage-token-headline".into())
            .spawn(move || crate::headline_store::run(headline_root, headlines))?;
        let maintenance_root = root.clone();
        let maintenance_worker = std::thread::Builder::new()
            .name("codex-usage-retention".into())
            .spawn(move || {
                let mut pending = None;
                while let Some(request) = pending.take().or_else(|| maintain.recv().ok()) {
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis()
                        .min(i64::MAX as u128) as i64;
                    let mut result = match request.kind {
                        MaintenanceKind::PublicationRecovery => retention_maintenance
                            .resume_publication(&maintenance_root)
                            .map(|_| ()),
                        MaintenanceKind::Reclaim => {
                            crate::reclamation::reclaim(&maintenance_root).map(|_| ())
                        }
                        MaintenanceKind::Retention => crate::retention::maintain(
                            &maintenance_root,
                            policy,
                            now_ms,
                            &mut retention_maintenance,
                        ),
                    };
                    if matches!(request.kind, MaintenanceKind::Retention) && result.is_ok() {
                        let started = Instant::now();
                        while started.elapsed() < Duration::from_secs(10) {
                            // Yield between compactions to publication recovery
                            // or shutdown, even if there is more optional work.
                            match maintain.try_recv() {
                                Ok(next) => {
                                    pending = Some(next);
                                    break;
                                }
                                Err(mpsc::TryRecvError::Disconnected) => return,
                                Err(mpsc::TryRecvError::Empty) => {}
                            }
                            match crate::review_compaction::compact_one(&maintenance_root) {
                                Ok(true) => {}
                                Ok(false) => break,
                                Err(error) => {
                                    result = Err(error);
                                    break;
                                }
                            }
                        }
                    }
                    if result.is_err() {
                        tracing::debug!("usage maintenance deferred after failure");
                    }
                    let _ = request.completion.send(());
                }
            })?;
        let publisher_worker = std::thread::Builder::new()
            .name("codex-usage-publisher".into())
            .spawn(move || {
                publish_loop(worker_root, receiver, warm, maintenance, headline, global)
            })?;
        *owner
            .workers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            // The publisher owns the worker wake senders. Join it first so the
            // maintenance and warmup receivers observe channel closure during
            // shutdown instead of waiting on a sender held by the publisher.
            vec![publisher_worker, maintenance_worker, warm_worker, headline_worker, global_worker];
        signal.notify();
        publishers.insert(
            root,
            PublisherRegistration {
                owner: Arc::downgrade(&owner),
                signal: Arc::downgrade(&signal),
            },
        );
        Ok(Self { _owner: owner })
    }
}

/// A wake is advisory; durable append success never depends on a publisher.
pub(crate) fn notify_publisher(codex_home: &Path) {
    let Some(publishers) = PUBLISHERS.get() else {
        return;
    };
    let Ok(publishers) = publishers.try_lock() else {
        return;
    };
    if let Some(signal) = publishers
        .get(&codex_home.join(USAGE_DIRECTORY_NAME))
        .and_then(|entry| entry.signal.upgrade())
    {
        signal.notify();
    }
}

// Even a few events captured during a slow write leave the journal ahead
// of the manifest. Batch those small tails too, otherwise a busy daemon
// immediately rewrites the entire index again. Keep half the reader budget
// available for new captures while publication is in progress.
fn can_coalesce(start: JournalCheckpoint, end: JournalCheckpoint) -> bool {
    end.sequence.saturating_sub(start.sequence) < REPORT_TAIL_LIMITS.max_entries as u64 / 2
        && end.byte_offset.saturating_sub(start.byte_offset) < REPORT_TAIL_LIMITS.max_bytes / 2
}

fn publish_loop(
    root: PathBuf,
    receiver: mpsc::Receiver<()>,
    warm: mpsc::Sender<()>,
    maintenance: MaintenanceHandle,
    headline: mpsc::SyncSender<()>,
    global: mpsc::SyncSender<()>,
) {
    publish_until_shutdown(
        root,
        receiver,
        warm,
        maintenance,
        headline,
        global,
        Instant::now() + RETENTION_INTERVAL,
    );
}

fn publish_until_shutdown(
    root: PathBuf,
    receiver: mpsc::Receiver<()>,
    warm: mpsc::Sender<()>,
    maintenance: MaintenanceHandle,
    headline: mpsc::SyncSender<()>,
    global: mpsc::SyncSender<()>,
    mut next_maintenance: Instant,
) {
    let journal = crate::UsageJournal::new(root.join("events.jsonl"));
    let mut warm = Some(warm);
    let mut retention = None::<PendingMaintenance>;
    let mut recovery = None::<PendingMaintenance>;
    let mut failure = None;
    let mut settled = None::<JournalCheckpoint>;
    let mut pause_until = Instant::now();
    let mut next_check = pause_until;

    loop {
        // Check for shutdown even when catching up batch after batch. A busy
        // stream of wakes never pushes back the coalescing or retry deadline.
        let wait = next_check.saturating_duration_since(Instant::now());
        match receiver.recv_timeout(wait) {
            Ok(()) | Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
        }
        let now = Instant::now();
        if let Some(start) = settled {
            if let Ok(end) = journal.checkpoint() {
                if now < pause_until && can_coalesce(start, end) {
                    continue;
                }
                // Independent writers need no notification. Check their cheap
                // journal frontier without reopening a large idle manifest.
                if end == start && now < next_maintenance {
                    next_check = now + Duration::from_secs(/*secs*/ 1);
                    continue;
                }
            }
        } else if now < pause_until {
            continue;
        }

        let result = crate::review_worker::publish_snapshot(&root, PUBLICATION_LIMITS);
        let now = Instant::now();
        let maintenance_requested = match result {
            Ok(manifest) => {
                let _ = headline.try_send(());
                let _ = global.try_send(());
                let start = JournalCheckpoint {
                    sequence: manifest.watermark,
                    byte_offset: manifest.journal_byte_offset,
                };
                let end = journal.checkpoint();
                let catch_up = end.as_ref().is_ok_and(|end| end.sequence > start.sequence);
                settled = (!manifest.pending_corrections && manifest.summaries_include_corrections)
                    .then_some(start);
                // Incremental descriptors can be tiny even for large stores.
                // File size is only a scheduling hint. A descriptor must never
                // be decoded here without a pin after the writer lock drops.
                let large = manifest.large;
                if large && end.is_ok_and(|end| can_coalesce(start, end)) {
                    pause_until = now + COALESCE_INTERVAL;
                    next_check = pause_until;
                } else {
                    pause_until = now;
                    next_check = if catch_up {
                        now
                    } else {
                        now + Duration::from_secs(/*secs*/ 1)
                    };
                }
                if !catch_up && let Some(warm) = warm.take() {
                    let _ = warm.send(());
                }
                failure = None;
                (now >= next_maintenance).then_some(MaintenanceKind::Retention)
            }
            Err(error) => {
                // Leave the journal intact, give maintenance a chance to take
                // the writer lock, and retry even without a new capture.
                let (kind, delay) = match error {
                    StorageError::OperationIndexAtCapacity => (
                        MaintenanceKind::PublicationRecovery,
                        Duration::from_millis(/*millis*/ 100),
                    ),
                    StorageError::Io(ref io) if io.kind() == std::io::ErrorKind::StorageFull => {
                        (MaintenanceKind::Reclaim, Duration::from_secs(/*secs*/ 5))
                    }
                    StorageError::Io(_)
                    | StorageError::Json(_)
                    | StorageError::InvalidData(_)
                    | StorageError::UnsupportedFormat(_)
                    | StorageError::Columnar(_) => {
                        (MaintenanceKind::Retention, Duration::from_secs(/*secs*/ 1))
                    }
                };
                if failure.is_none() {
                    tracing::warn!(
                        "usage snapshot publication failed; durable journal remains available"
                    );
                }
                settled = None;
                pause_until = now + delay;
                next_check = pause_until;
                let previous = failure.replace(kind);
                (kind != MaintenanceKind::Retention
                    || previous != Some(kind)
                    || now >= next_maintenance)
                    .then_some(kind)
            }
        };
        let Some(kind) = maintenance_requested else {
            continue;
        };

        retention = retention.filter(PendingMaintenance::in_flight);
        recovery = recovery.filter(PendingMaintenance::in_flight);
        // A queued wake cannot interrupt an ongoing scan or reclamation.
        // The failed batch has released its writer lock. Advance just the
        // shared operation merge, then check for shutdown and retry as usual.
        if kind == MaintenanceKind::PublicationRecovery
            && (retention.is_some()
                || recovery
                    .as_ref()
                    .is_some_and(|pending| pending.kind == MaintenanceKind::Reclaim))
        {
            if maintenance.operations.step(&root).is_err() {
                tracing::debug!("usage maintenance deferred after failure");
            }
            continue;
        }

        // One in-flight routine pass and one urgent request are enough.
        // Never block publication on queue space or a periodic retention pass.
        let slot = match kind {
            MaintenanceKind::Retention => {
                next_maintenance = now + RETENTION_INTERVAL;
                &mut retention
            }
            MaintenanceKind::PublicationRecovery | MaintenanceKind::Reclaim => &mut recovery,
        };
        if slot.is_none() {
            let (completion, completed) = mpsc::sync_channel(/*bound*/ 1);
            let request = MaintenanceRequest { kind, completion };
            if maintenance.requests.try_send(request).is_ok() {
                *slot = Some(PendingMaintenance {
                    kind,
                    done: completed,
                });
            }
        }
        // Only a failed publication yields to its recovery step. Bound that
        // wait too, since an earlier retention pass might still be running.
        if failure.is_some()
            && let Some(pending) = slot.as_ref()
            && pending.done.recv_timeout(Duration::from_secs(/*secs*/ 1))
                != Err(mpsc::RecvTimeoutError::Timeout)
        {
            *slot = None;
        }
    }
}

fn prewarm_recent_chats(root: PathBuf, signal: Weak<PublisherOwner>) {
    let Ok(reader) = crate::UsageReader::open_review_at(root) else {
        tracing::debug!("usage startup warmup could not pin a snapshot");
        return;
    };
    // Retain only ten candidates while walking metadata; no history query,
    // thread enumeration from the app, or user-visible request is required.
    let mut recent = std::collections::BTreeSet::new();
    for (thread, at) in &reader.manifest().thread_last_activity_at_ms {
        recent.insert((*at, thread.as_str()));
        if recent.len() > 10 {
            recent.pop_first();
        }
    }
    for (_, thread) in recent.into_iter().rev() {
        if signal.strong_count() == 0 {
            break;
        }
        let filter = crate::UsageFilter::default().for_thread(thread);
        if reader.can_read_metadata_summary(&filter)
            && reader.summary(crate::TimeRange::all(), &filter).is_err()
        {
            tracing::debug!("usage startup warmup skipped an unavailable summary");
        }
    }
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    if signal.strong_count() > 0 {
        // The hints use only the immutable counts. Release the snapshot
        // first so slow storage cannot extend the retention pin.
        let totals = Arc::clone(&reader.manifest);
        let root = reader.root.clone();
        drop(reader);
        crate::review_accelerator::prefetch_existing(&root, &totals.thread_totals);
    }
}

#[cfg(test)]
#[path = "runtime_fairness_tests.rs"]
mod fairness_tests;

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
