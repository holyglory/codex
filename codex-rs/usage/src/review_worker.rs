//! Process boundary for usage reports. Only executables which dispatch our
//! private pipe protocol can re-exec themselves. Library hosts (including
//! libtest) retain their synchronous, in-process storage API.
use std::ffi::OsString;
use std::io;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::process::Child;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::TryLockError;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::time::Instant;

use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::GlobalReviewPublisher;
use crate::Result;
use crate::StorageError;
use crate::global_review_cancel::GlobalReviewCancellation;

#[path = "review_worker_child.rs"]
mod child;

pub use child::dispatch;

const ARG: &str = "--codex-internal-usage-worker";
/// One budget including admission, startup and serving a complete response.
pub const TIME_LIMIT: Duration = Duration::from_secs(60);
// The largest public reply is 2 MiB. Allow the private Result envelope
// without accepting a worker-supplied, unbounded allocation in the daemon.
const FRAME_BYTES: usize = 3 * 1024 * 1024;
const CANCEL_INTERVAL: Duration = Duration::from_millis(5);
static REGISTERED: AtomicBool = AtomicBool::new(false);

pub fn enabled() -> bool {
    REGISTERED.load(Ordering::Acquire)
}

/// Each protocol keeps its own immutable continuation cache in its child.
/// A tool read never queues behind an RPC or a background publication.
#[derive(Clone, Copy)]
pub enum ReviewWorker {
    Tool,
    Local,
}

struct Cache {
    idle: Option<(Worker, Instant)>,
    expiring: bool,
}

impl Cache {
    const fn new() -> Self {
        Self {
            idle: None,
            expiring: false,
        }
    }

    fn expire(cache: &'static Mutex<Self>, mut wait: Duration) {
        loop {
            thread::sleep(wait);
            let mut slot = cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((_, until)) = &slot.idle
                && let Some(remaining) = until.checked_duration_since(Instant::now())
            {
                wait = remaining;
                continue;
            }
            slot.expiring = false;
            let old = slot.idle.take();
            drop(slot);
            drop(old);
            return;
        }
    }
}

impl ReviewWorker {
    /// Use one lifetime for the child and its existing snapshot cache. Start
    /// idle expiry after the reply so it never shortens a successful lease.
    pub const fn retention(self) -> Duration {
        match self {
            Self::Tool => Duration::from_secs(10 * 60),
            Self::Local => Duration::from_secs(5),
        }
    }

    /// Run from the caller's cancellable blocking task. Returning the worker to
    /// the cache requires consuming one complete, correctly typed reply.
    pub fn request<T: DeserializeOwned>(
        self,
        request: &impl Serialize,
        until: Instant,
    ) -> Result<T> {
        static TOOL: Mutex<Cache> = Mutex::new(Cache::new());
        static LOCAL: Mutex<Cache> = Mutex::new(Cache::new());
        let (cache, role) = match self {
            Self::Tool => (&TOOL, "tool"),
            Self::Local => (&LOCAL, "local"),
        };
        let request = serde_json::to_vec(request)?;
        if request.len() > FRAME_BYTES {
            return Err(unavailable());
        }
        let mut slot = loop {
            let remaining = check(until, /*cancellation*/ None)?;
            match cache.try_lock() {
                Ok(guard) => break guard,
                Err(TryLockError::WouldBlock) => thread::sleep(remaining.min(CANCEL_INTERVAL)),
                Err(TryLockError::Poisoned(_)) => return Err(unavailable()),
            }
        };
        // Cancellation while queued must never take ownership of another
        // request's worker or invalidate its completed leases.
        check(until, /*cancellation*/ None)?;
        let mut worker = if let Some((mut worker, _)) = slot.idle.take()
            && worker.child.try_wait()?.is_none()
        {
            worker
        } else {
            Worker::start(role)?
        };
        let result = worker.exchange(request, until, /*cancellation*/ None)?;
        let retention = self.retention();
        if !slot.expiring {
            thread::Builder::new()
                .name("usage-review-expiry".into())
                .spawn(move || Cache::expire(cache, retention))?;
            slot.expiring = true;
        }
        slot.idle = Some((worker, Instant::now() + retention));
        check(until, /*cancellation*/ None)?;
        Ok(result)
    }
}

#[derive(Deserialize, Serialize)]
struct PublisherRequest {
    root: OsString,
    max_bytes: u64,
    max_entries: usize,
}

#[derive(Deserialize, Serialize)]
enum PublisherResponse {
    Published(PublisherProgress),
    StorageFull,
    OperationIndexAtCapacity,
    Failed(PublisherFailure),
}

#[derive(Deserialize, Serialize)]
pub(crate) struct PublisherProgress {
    pub(crate) watermark: u64,
    pub(crate) journal_byte_offset: u64,
    pub(crate) pending_corrections: bool,
    pub(crate) summaries_include_corrections: bool,
    pub(crate) large: bool,
}

impl PublisherRequest {
    fn publish(&self) -> Result<PublisherProgress> {
        let root = Path::new(&self.root);
        let limits = crate::JournalReadLimits {
            max_bytes: self.max_bytes,
            max_entries: self.max_entries,
        };
        let manifest = crate::UsagePublisher::new(root.to_path_buf()).publish_batch(limits)?;
        let large = manifest.segment_files.len() >= 512
            || manifest.review_segment_contributions.len() >= 512
            || manifest
                .review_projection_file
                .as_deref()
                .and_then(|name| crate::review_storage::segment_path(root, name).ok())
                .and_then(|path| std::fs::metadata(path).ok())
                .is_some_and(|meta| meta.len() >= 16 * 1024 * 1024);
        Ok(PublisherProgress {
            watermark: manifest.watermark,
            journal_byte_offset: manifest.journal_byte_offset,
            pending_corrections: !manifest.pending_corrections.is_empty(),
            summaries_include_corrections: manifest.summaries_include_corrections,
            large,
        })
    }
}

#[derive(Deserialize, Serialize)]
enum PublisherFailure {
    Io(String),
    Json(String),
    InvalidData(String),
    UnsupportedFormat(String),
    Columnar(String),
}

/// Publish one bounded journal batch outside the long-lived daemon process.
/// DuckDB native failures therefore cannot corrupt the daemon or retain its
/// address space after the batch completes.
pub(crate) fn publish_snapshot(
    root: &Path,
    limits: crate::JournalReadLimits,
) -> Result<PublisherProgress> {
    let until = Instant::now() + TIME_LIMIT;
    let request = PublisherRequest {
        root: root.as_os_str().to_owned(),
        max_bytes: limits.max_bytes,
        max_entries: limits.max_entries,
    };
    if !enabled() {
        return request.publish();
    }
    let request = serde_json::to_vec(&request)?;
    let mut worker = Worker::start("publisher")?;
    check(until, /*cancellation*/ None)?;
    let response = worker.exchange(request, until, /*cancellation*/ None)?;
    check(until, /*cancellation*/ None)?;
    match response {
        PublisherResponse::Published(progress) => Ok(progress),
        PublisherResponse::StorageFull => Err(StorageError::Io(io::ErrorKind::StorageFull.into())),
        PublisherResponse::OperationIndexAtCapacity => Err(StorageError::OperationIndexAtCapacity),
        PublisherResponse::Failed(failure) => Err(match failure {
            PublisherFailure::Io(message) => StorageError::Io(io::Error::other(message)),
            PublisherFailure::Json(message) => {
                StorageError::Json(serde::de::Error::custom(message))
            }
            PublisherFailure::InvalidData(message) => StorageError::InvalidData(message),
            PublisherFailure::UnsupportedFormat(format) => {
                // StorageError borrows the codec's static label. Never leak worker strings.
                let label = [
                    "Arrow",
                    "DuckDB",
                    "usage correction segments require ParquetCorrectionSegmentCodec",
                ]
                .into_iter()
                .find(|label| *label == format)
                .unwrap_or("unknown publisher format");
                StorageError::UnsupportedFormat(label)
            }
            PublisherFailure::Columnar(message) => StorageError::Columnar(message),
        }),
    }
}

pub(crate) fn publish_global(
    root: &Path,
    cancellation: &Arc<GlobalReviewCancellation>,
) -> Result<()> {
    let until = Instant::now() + TIME_LIMIT;
    cancellation.check()?;
    if !enabled() {
        return publish(root, Arc::clone(cancellation));
    }
    // On interruption the next publisher reclaims the abandoned candidate
    // under its exclusive writer lock. Never extend the deadline for cleanup.
    Worker::start("global")?.exchange(
        serde_json::to_vec(root.as_os_str())?,
        until,
        Some(cancellation),
    )
}

fn publish(root: &Path, cancellation: Arc<GlobalReviewCancellation>) -> Result<()> {
    if let Some(mut publisher) =
        GlobalReviewPublisher::open_cancellable(root.to_path_buf(), cancellation)?
    {
        publisher.publish()?;
    }
    Ok(())
}

pub(crate) fn maintain_index(
    root: &Path,
    cancellation: &Arc<GlobalReviewCancellation>,
) -> Result<bool> {
    let until = Instant::now() + TIME_LIMIT;
    cancellation.check()?;
    if !enabled() {
        return crate::review_accelerator::maintain(root);
    }
    Worker::start("index")?.exchange(
        serde_json::to_vec(root.as_os_str())?,
        until,
        Some(cancellation),
    )
}

fn unavailable() -> StorageError {
    StorageError::InvalidData("usage review worker unavailable".into())
}

fn check(until: Instant, cancellation: Option<&GlobalReviewCancellation>) -> Result<Duration> {
    crate::read_cancel::check()?;
    if let Some(cancellation) = cancellation {
        cancellation.check()?;
    }
    until
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or_else(|| StorageError::Io(io::ErrorKind::TimedOut.into()))
}

fn read_frame(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut length = [0; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if !(1..=FRAME_BYTES).contains(&length) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn write_frame(writer: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    if !(1..=FRAME_BYTES).contains(&bytes.len()) {
        return Err(io::ErrorKind::InvalidData.into());
    }
    writer.write_all(&(bytes.len() as u32).to_be_bytes())?;
    writer.write_all(bytes)?;
    writer.flush()
}

struct Exchange {
    request: Vec<u8>,
    until: Instant,
    reply: mpsc::SyncSender<io::Result<Vec<u8>>>,
}

struct Worker {
    child: Child,
    sender: Option<mpsc::SyncSender<Exchange>>,
    io: Option<thread::JoinHandle<()>>,
}

impl Worker {
    fn start(role: &str) -> Result<Self> {
        // Re-exec the actual serving image, including while its installation
        // path is being replaced. Never forward the daemon's environment.
        #[cfg(target_os = "linux")]
        let executable = Path::new("/proc/self/exe");
        #[cfg(not(target_os = "linux"))]
        let executable = std::env::current_exe()?;
        let mut command = Command::new(executable);
        command.env_clear();
        // Ctrl-Z stops the TUI's entire foreground process group. Keep this
        // pipe-only worker and its deadline running so it can release store
        // locks even while the parent is suspended.
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt;
            command.process_group(/*pgroup*/ 0);
        }
        #[cfg(windows)]
        if let Some(system_root) = std::env::var_os("SystemRoot") {
            command.env("SystemRoot", system_root);
        }
        let child = command
            .args([ARG, role])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        // Establish ownership before any fallible setup.
        let mut worker = Self {
            child,
            sender: None,
            io: None,
        };
        let mut input = worker.child.stdin.take().ok_or_else(unavailable)?;
        let mut output = worker.child.stdout.take().ok_or_else(unavailable)?;
        let (sender, receiver) = mpsc::sync_channel::<Exchange>(/*bound*/ 1);
        worker.sender = Some(sender);
        // A pipe write can block as well as a read. The owner always keeps
        // the process handle and can interrupt either operation by killing it.
        worker.io = Some(
            thread::Builder::new()
                .name("usage-review-pipe".into())
                .spawn(move || {
                    for action in receiver {
                        let left = action
                            .until
                            .saturating_duration_since(Instant::now())
                            .min(TIME_LIMIT);
                        let result = input
                            .write_all(&(left.as_nanos() as u64).to_be_bytes())
                            .and_then(|()| write_frame(&mut input, &action.request))
                            .and_then(|()| read_frame(&mut output));
                        let failed = result.is_err();
                        if action.reply.send(result).is_err() || failed {
                            break;
                        }
                    }
                })?,
        );
        Ok(worker)
    }

    fn exchange<T: DeserializeOwned>(
        &mut self,
        request: Vec<u8>,
        until: Instant,
        cancellation: Option<&GlobalReviewCancellation>,
    ) -> Result<T> {
        if cancellation.is_some() {
            check(until, cancellation)?;
        }
        let (reply, receiver) = mpsc::sync_channel(/*bound*/ 1);
        self.sender
            .as_ref()
            .ok_or_else(unavailable)?
            .try_send(Exchange {
                request,
                until,
                reply,
            })
            .map_err(|_| unavailable())?;
        loop {
            let left = check(until, cancellation)?;
            match receiver.recv_timeout(left.min(CANCEL_INTERVAL)) {
                Ok(result) => {
                    let value = serde_json::from_slice(&result?)?;
                    if cancellation.is_some() {
                        check(until, cancellation)?;
                    }
                    return Ok(value);
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => return Err(unavailable()),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
            }
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        // This runs on the blocking owner, including cancellation and failures.
        drop(self.sender.take());
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(thread) = self.io.take() {
            let _ = thread.join();
        }
    }
}
