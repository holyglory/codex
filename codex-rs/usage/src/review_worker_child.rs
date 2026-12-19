//! Child-only dispatch, before normal startup or any database initialization.
use super::*;
use std::ffi::OsString;

#[path = "review_worker_limits.rs"]
mod limits;

#[cfg(all(test, target_os = "linux"))]
#[path = "review_worker_replay_tests.rs"]
mod tests;

/// Register support on ordinary startup. In a worker, read only the inherited
/// pipes and never start the daemon, capture runtime, authentication or tools.
pub fn dispatch(handle: impl FnMut(ReviewWorker, &[u8]) -> io::Result<Vec<u8>>) {
    let mut args = std::env::args_os().skip(1);
    if args.next().as_deref() != Some(std::ffi::OsStr::new(ARG)) {
        REGISTERED.store(true, Ordering::Release);
        return;
    }
    let Some(role) = args.next() else {
        stop(1);
    };
    if args.next().is_some() || limits::enforce().is_err() {
        stop(1);
    }
    let _ = serve(&role, handle);
    stop(1)
}

fn serve(
    role: &std::ffi::OsStr,
    mut handle: impl FnMut(ReviewWorker, &[u8]) -> io::Result<Vec<u8>>,
) -> Result<()> {
    // Keep reading while SQL runs. EOF means the parent is gone, including
    // abrupt daemon termination with a report still in progress.
    let (writer, requests) = mpsc::sync_channel(/*bound*/ 0);
    thread::Builder::new()
        .name("usage-review-input".into())
        .spawn(move || {
            let mut reader = io::stdin().lock();
            let mut header = [0; 8];
            while reader.read_exact(&mut header).is_ok() {
                let remaining = Duration::from_nanos(u64::from_be_bytes(header)).min(TIME_LIMIT);
                let until = Instant::now() + remaining;
                let Ok(bytes) = read_frame(&mut reader) else {
                    break;
                };
                if writer.send((until, bytes)).is_err() {
                    break;
                }
            }
            stop(0)
        })?;
    // This watchdog is independent of the database, async scheduler and
    // parent's timer. Arming is synchronous and includes sending the reply.
    let (arm, timer) = mpsc::sync_channel::<Option<Instant>>(/*bound*/ 0);
    thread::Builder::new()
        .name("usage-review-deadline".into())
        .spawn(move || {
            while let Ok(Some(until)) = timer.recv() {
                #[cfg(not(target_os = "macos"))]
                {
                    let left = until.saturating_duration_since(Instant::now());
                    if left.is_zero() || !matches!(timer.recv_timeout(left), Ok(None)) {
                        stop(124);
                    }
                }
                #[cfg(target_os = "macos")]
                loop {
                    let left = until.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        stop(124);
                    }
                    let left = left.min(CANCEL_INTERVAL);
                    match timer.recv_timeout(left) {
                        Ok(None) => break,
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            if !limits::memory()
                                .is_ok_and(|info| info.pti_resident_size <= limits::MAX_BYTES)
                            {
                                stop(125);
                            }
                        }
                        _ => stop(124),
                    }
                }
            }
        })?;
    let mut stdout = io::stdout().lock();
    for (until, request) in requests {
        arm.send(Some(until)).map_err(|_| unavailable())?;
        let response = match role.to_str() {
            Some("tool") => handle(ReviewWorker::Tool, &request)?,
            Some("local") => handle(ReviewWorker::Local, &request)?,
            Some("publisher") => {
                let request = serde_json::from_slice::<super::PublisherRequest>(&request)?;
                let limits = crate::JournalReadLimits {
                    max_bytes: request.max_bytes,
                    max_entries: request.max_entries,
                };
                match crate::UsagePublisher::new(request.root.clone()).publish_batch(limits) {
                    Ok(manifest) => serde_json::to_vec(&super::PublisherResponse::Published(
                        super::PublisherProgress {
                            watermark: manifest.watermark,
                            journal_byte_offset: manifest.journal_byte_offset,
                            pending_corrections: !manifest.pending_corrections.is_empty(),
                            summaries_include_corrections: manifest.summaries_include_corrections,
                            large: super::publisher_manifest_is_large(&request.root, &manifest),
                        },
                    ))?,
                    Err(crate::StorageError::Io(error))
                        if error.kind() == std::io::ErrorKind::StorageFull =>
                    {
                        serde_json::to_vec(&super::PublisherResponse::StorageFull)?
                    }
                    Err(crate::StorageError::OperationIndexAtCapacity) => {
                        serde_json::to_vec(&super::PublisherResponse::OperationIndexAtCapacity)?
                    }
                    Err(error) => {
                        let failure = match error {
                            crate::StorageError::Io(error) => {
                                super::PublisherFailure::Io(error.to_string())
                            }
                            crate::StorageError::Json(error) => {
                                super::PublisherFailure::Json(error.to_string())
                            }
                            crate::StorageError::InvalidData(message) => {
                                super::PublisherFailure::InvalidData(message)
                            }
                            crate::StorageError::UnsupportedFormat(format) => {
                                super::PublisherFailure::UnsupportedFormat(format.to_string())
                            }
                            crate::StorageError::Columnar(message) => {
                                super::PublisherFailure::Columnar(message)
                            }
                            crate::StorageError::OperationIndexAtCapacity => unreachable!(),
                        };
                        serde_json::to_vec(&super::PublisherResponse::Failed(failure))?
                    }
                }
            }
            Some("global") => {
                let path = serde_json::from_slice::<OsString>(&request)?;
                let root = Path::new(&path);
                publish(root, GlobalReviewCancellation::for_store(root))?;
                serde_json::to_vec(&())?
            }
            Some("index") => {
                let path = serde_json::from_slice::<OsString>(&request)?;
                serde_json::to_vec(&crate::review_accelerator::maintain(Path::new(&path))?)?
            }
            _ => return Err(unavailable()),
        };
        write_frame(&mut stdout, &response)?;
        arm.send(None).map_err(|_| unavailable())?;
    }
    Ok(())
}

fn stop(status: i32) -> ! {
    // Never run exit hooks concurrently with an interrupted native query.
    #[cfg(unix)]
    // SAFETY: this helper only executes in the isolated worker process.
    unsafe {
        libc::_exit(status)
    }
    #[cfg(not(unix))]
    std::process::exit(status)
}
