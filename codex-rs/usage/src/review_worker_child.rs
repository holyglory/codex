//! Child-only dispatch, before normal startup or any database initialization.
use super::*;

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
                use PublisherResponse::Failed;

                let request = serde_json::from_slice::<PublisherRequest>(&request)?;
                let response = match request.publish() {
                    Ok(progress) => PublisherResponse::Published(progress),
                    Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull => {
                        PublisherResponse::StorageFull
                    }
                    Err(StorageError::OperationIndexAtCapacity) => {
                        PublisherResponse::OperationIndexAtCapacity
                    }
                    Err(StorageError::Io(error)) => Failed(PublisherFailure::Io(error.to_string())),
                    Err(StorageError::Json(error)) => {
                        Failed(PublisherFailure::Json(error.to_string()))
                    }
                    Err(StorageError::InvalidData(message)) => {
                        Failed(PublisherFailure::InvalidData(message))
                    }
                    Err(StorageError::UnsupportedFormat(format)) => {
                        Failed(PublisherFailure::UnsupportedFormat(format.to_string()))
                    }
                    Err(StorageError::Columnar(message)) => {
                        Failed(PublisherFailure::Columnar(message))
                    }
                };
                serde_json::to_vec(&response)?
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
