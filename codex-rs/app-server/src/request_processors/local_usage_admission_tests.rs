use super::*;
use pretty_assertions::assert_eq;
use std::future::Future;
use std::sync::Condvar;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;

#[tokio::test]
async fn coalesces_before_admission_and_bounds_active_and_pending_reads() {
    let admission = Arc::new(Admission::default());
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let reads = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Semaphore::new(0));
    let mut requests = Vec::new();
    let mut all_pending = true;
    for index in 0..10 {
        let (gate, reads, active, peak, started) = (
            Arc::clone(&gate),
            Arc::clone(&reads),
            Arc::clone(&active),
            Arc::clone(&peak),
            Arc::clone(&started),
        );
        let mut request = Box::pin(Arc::clone(&admission).read(
            (PathBuf::from("fixture"), vec![index]),
            move || {
                reads.fetch_add(1, Ordering::SeqCst);
                let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(count, Ordering::SeqCst);
                started.add_permits(1);
                let guard = gate.0.lock().unwrap();
                let _released = gate
                    .1
                    .wait_timeout_while(guard, Duration::from_secs(30), |released| !*released)
                    .unwrap();
                active.fetch_sub(1, Ordering::SeqCst);
                Err(internal_error("fixture source result"))
            },
        ));
        all_pending &=
            std::future::poll_fn(|cx| Poll::Ready(request.as_mut().poll(cx).is_pending())).await;
        requests.push(request);
    }
    let duplicate_reads = Arc::clone(&reads);
    let mut duplicate = Box::pin(Arc::clone(&admission).read(
        (PathBuf::from("fixture"), vec![0]),
        move || {
            duplicate_reads.fetch_add(1, Ordering::SeqCst);
            Err(internal_error("duplicate must share the original read"))
        },
    ));
    let duplicate_pending =
        std::future::poll_fn(|cx| Poll::Ready(duplicate.as_mut().poll(cx).is_pending())).await;
    let rejected = Arc::clone(&admission)
        .read((PathBuf::from("fixture"), vec![10]), || {
            Err(internal_error("excess read must not start"))
        })
        .await;
    let started_result = tokio::time::timeout(
        Duration::from_secs(10),
        Arc::clone(&started).acquire_many_owned(2),
    )
    .await;
    // Release every worker before assertions, including on an observed failure.
    *gate.0.lock().unwrap() = true;
    gate.1.notify_all();
    let mut results = Vec::new();
    for request in requests {
        results.push(request.await);
    }
    let duplicate = duplicate.await;
    assert!(all_pending && duplicate_pending);
    assert!(started_result.is_ok());
    assert_eq!(peak.load(Ordering::SeqCst), 2);
    assert_eq!(reads.load(Ordering::SeqCst), 10);
    assert_eq!(rejected.unwrap_err().data.unwrap()["reason"], "reader_busy");
    assert_eq!(duplicate, results[0]);
    assert!(
        results
            .iter()
            .all(|result| result.as_ref().unwrap_err().message == "fixture source result")
    );
}

#[tokio::test]
async fn local_usage_cancels_only_when_the_last_reader_leaves() {
    let admission = Arc::new(Admission::default());
    let key = (PathBuf::from("fixture"), vec![1]);
    let (start, started) = tokio::sync::oneshot::channel();
    let (finish, gate) = std::sync::mpsc::channel();
    let mut first = Box::pin(Arc::clone(&admission).read(key.clone(), move || {
        start.send(()).unwrap();
        gate.recv_timeout(Duration::from_secs(10)).unwrap();
        Err(internal_error("shared result"))
    }));
    assert!(futures::poll!(&mut first).is_pending());
    started.await.unwrap();
    let mut second = Box::pin(
        Arc::clone(&admission).read(key.clone(), || panic!("live readers must share a worker")),
    );
    assert!(futures::poll!(&mut second).is_pending());
    drop(first);
    finish.send(()).unwrap();
    assert_eq!(second.await.unwrap_err().message, "shared result");

    // A queued request with no remaining client should immediately release
    // its place. The same key can then be read afresh by a new request.
    let blocked = admission.active.acquire_many(2).await.unwrap();
    let mut waiting = Box::pin(
        Arc::clone(&admission).read(key.clone(), || panic!("abandoned request must not execute")),
    );
    assert!(futures::poll!(&mut waiting).is_pending());
    assert_eq!(admission.admitted.available_permits(), 9);
    drop(waiting);
    assert_eq!(admission.admitted.available_permits(), 10);
    drop(blocked);
    let next = admission
        .read(key, || Err(internal_error("fresh result")))
        .await;
    assert_eq!(next.unwrap_err().message, "fresh result");
}

#[tokio::test]
async fn review_deadline_includes_time_before_admission() {
    let home = tempfile::tempdir().unwrap();
    let params = LocalUsageSummaryParams {
        from_at_ms: Some(0),
        to_at_ms: Some(1_000),
        include_review: true,
        ..Default::default()
    };
    let received_at = Instant::now() - codex_usage::review_worker::TIME_LIMIT;
    let response = super::super::local_usage_processor::summary(
        home.path().to_path_buf(),
        params.clone(),
        received_at,
    )
    .await;
    assert_eq!(response, Err(unavailable("review_deadline_exceeded")));

    // Both readers are still busy. Expiring the queued request must free its
    // admission slot without starting a worker or disturbing either reader.
    let active = RICH.active.acquire_many(2).await.unwrap();
    let received_at =
        Instant::now() - codex_usage::review_worker::TIME_LIMIT + Duration::from_millis(250);
    let mut queued = Box::pin(super::super::local_usage_processor::summary(
        home.path().to_path_buf(),
        params,
        received_at,
    ));
    assert!(futures::poll!(&mut queued).is_pending());
    assert_eq!(RICH.admitted.available_permits(), 9);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), queued)
            .await
            .unwrap(),
        Err(unavailable("review_deadline_exceeded"))
    );
    assert_eq!(RICH.admitted.available_permits(), 10);
    assert_eq!(active.num_permits(), 2);
    assert!(!home.path().join(codex_usage::USAGE_DIRECTORY_NAME).exists());
}
