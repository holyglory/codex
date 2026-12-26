use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::*;
use crate::ManifestStore;
use crate::UsageManifest;

#[test]
fn unrelated_publication_failure_requests_full_maintenance() {
    let directory = tempdir().expect("directory");
    let root = directory.path().to_path_buf();
    let manifest = UsageManifest {
        format_version: 0,
        ..UsageManifest::default()
    };
    ManifestStore::new(root.join("manifest.json"))
        .save(&manifest)
        .expect("unsupported manifest fixture");
    let (wake, receiver) = mpsc::channel();
    let (warm, _ready) = mpsc::channel();
    let (maintenance, requests) = maintenance_channel(Default::default());
    let (headline, _headlines) = mpsc::sync_channel(/*bound*/ 1);
    let (global, _globals) = mpsc::sync_channel(/*bound*/ 1);
    std::thread::scope(|scope| {
        let publisher =
            scope.spawn(move || publish_loop(root, receiver, warm, maintenance, headline, global));
        wake.send(()).expect("publication wake");
        let request = requests.recv_timeout(Duration::from_secs(/*secs*/ 5));
        drop(wake);
        drop(requests);
        let request = request.expect("failed publication requests maintenance");
        let kind = request.kind;
        request
            .completion
            .send(())
            .expect("release maintenance handoff");
        publisher.join().expect("publisher stops after handoff");
        assert_eq!(kind, MaintenanceKind::Retention);
    });
}

fn background_query(
    root: &Path,
    connection: duckdb::Connection,
    cancellation: &Arc<crate::global_review_cancel::GlobalReviewCancellation>,
) -> crate::report_query::ReportQuery {
    let reader = crate::UsageReader::open_review_at(root.to_owned()).expect("review reader");
    let query = crate::report_query::ReportQuery::with_connection(
        &reader,
        crate::TimeRange::all(),
        &crate::UsageFilter::default(),
        connection,
        crate::report_query::Materialization::Background,
        Some(Arc::clone(cancellation)),
    )
    .expect("materialize a cancellable background report");
    assert!(
        cancellation.register(&query.connection).is_err(),
        "the prepared query must already own the active interrupt registration"
    );
    query
}

#[test]
fn global_analytics_owner_drop_interrupts_duckdb_and_releases_private_candidate() {
    let directory = tempdir().expect("directory");
    let root = directory.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = crate::UsageJournal::new(root.join("events.jsonl"));
    let mut first = crate::UsageRecord::new_millis(
        "first", /*observed_at_ms*/ 1_000, /*input_tokens*/ 1, /*output_tokens*/ 0,
    )
    .with_operation("first")
    .with_thread("agent");
    first.event = Some("model_request_finished".into());
    first.started_at_ms = Some(900);
    first.ended_at_ms = Some(1_000);
    first.provider_total_tokens = Some(1);
    journal.append_record(first).expect("capture");
    crate::UsagePublisher::open_at(&root)
        .expect("canonical publisher")
        .publish_batch(crate::JournalReadLimits {
            max_bytes: 1024 * 1024,
            max_entries: 64,
        })
        .expect("canonical snapshot");
    assert_eq!(
        crate::GlobalReviewPublisher::open_at(&root)
            .expect("initial builder")
            .expect("first source")
            .publish()
            .expect("completed report"),
        crate::GlobalReviewPublication::Published
    );
    let previous = std::fs::read(root.join("global-review.json")).expect("completed report bytes");
    journal
        .append_record(crate::UsageRecord::new_millis(
            "later", /*observed_at_ms*/ 2_000, /*input_tokens*/ 1,
            /*output_tokens*/ 0,
        ))
        .expect("later capture");
    let cancellation = Arc::new(crate::global_review_cancel::GlobalReviewCancellation::default());
    let (started, ready) = mpsc::channel();
    let (completed, result) = mpsc::channel();
    let worker_root = root.clone();
    let worker_cancel = Arc::clone(&cancellation);
    let worker = std::thread::spawn(move || {
        let builder = crate::GlobalReviewPublisher::open_cancellable(
            worker_root.clone(),
            Arc::clone(&worker_cancel),
        )
        .expect("cancellable builder")
        .expect("new source");
        let work = std::fs::read_dir(&worker_root)
            .expect("work directory")
            .map(|entry| entry.expect("entry").path())
            .find(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("global-review-work-"))
            })
            .expect("normal producer work path");
        let spill = work.join("spill");
        drop(crate::storage_file::open_read_write(&spill.join(".private")).expect("private spill"));
        let connection =
            crate::duckdb_connection::open_background_report(&work.join("report.duckdb"), &spill)
                .expect("bounded real engine");
        let query = background_query(&worker_root, connection, &worker_cancel);
        let interrupt = Arc::downgrade(&query.connection.interrupt_handle());
        started.send(()).expect("query starting");
        let interrupted = worker_cancel
            .check()
            .and_then(|()| {
                query
                    .connection
                    .query_row(
                        "SELECT sum(i % 17)::BIGINT FROM range(1000000000000) r(i)",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .map(|_| ())
                    .map_err(crate::reader_query::query_error)
            })
            .is_err();
        drop(query);
        assert!(interrupt.upgrade().is_none(), "interrupt handle leaked");
        drop(builder);
        completed.send(interrupted).expect("cancellation result");
    });
    let owner = PublisherOwner {
        signal: Arc::new(PublisherSignal {
            wake: Mutex::new(None),
        }),
        global_cancel: cancellation,
        workers: Mutex::new(vec![worker]),
    };
    ready
        .recv_timeout(Duration::from_secs(/*secs*/ 5))
        .expect("registered query");
    // Match the bundled DuckDB interrupt test's allowance for query startup.
    std::thread::sleep(Duration::from_millis(/*millis*/ 100));
    let started = std::time::Instant::now();
    drop(owner);
    assert!(started.elapsed() < Duration::from_secs(/*secs*/ 5));
    assert!(
        result
            .recv_timeout(Duration::from_secs(/*secs*/ 1))
            .expect("query interrupted")
    );
    assert_eq!(
        std::fs::read(root.join("global-review.json")).expect("no partial publication"),
        previous
    );
    assert!(!std::fs::read_dir(&root).expect("root").any(|entry| {
        entry
            .expect("entry")
            .file_name()
            .to_str()
            .is_some_and(|name| name.starts_with("global-review-work-"))
    }));
    // A DuckDB interrupt delivered while idle is cleared by its next query.
    // The same stage guard used by materialization and report queries must
    // therefore refuse the next SQL closure after cancellation completes.
    let cancellation = Arc::new(crate::global_review_cancel::GlobalReviewCancellation::default());
    let next_query_started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = Arc::new(std::sync::Barrier::new(/*n*/ 2));
    let (completed_first, first_done) = mpsc::channel();
    let (completed_second, second_done) = mpsc::channel();
    let worker_cancel = Arc::clone(&cancellation);
    let worker_started = Arc::clone(&next_query_started);
    let worker_release = Arc::clone(&release);
    let worker_root = root.clone();
    let worker = std::thread::spawn(move || {
        let spill = worker_root.join("between-stages-spill");
        drop(
            crate::storage_file::open_read_write(&spill.join(".private"))
                .expect("private staged spill"),
        );
        let connection = crate::duckdb_connection::open_background_report(
            &worker_root.join("between-stages.duckdb"),
            &spill,
        )
        .expect("bounded staged engine");
        let query = background_query(&worker_root, connection, &worker_cancel);
        worker_cancel
            .run_stage(|| {
                query
                    .connection
                    .execute_batch("SELECT 1")
                    .map_err(crate::reader_query::query_error)
            })
            .expect("first statement completed");
        completed_first.send(()).expect("first statement receipt");
        worker_release.wait();
        let refused = worker_cancel
            .run_stage(|| {
                worker_started.store(true, std::sync::atomic::Ordering::Release);
                query
                    .connection
                    .query_row(
                        "SELECT sum(i % 17)::BIGINT FROM range(1000000000000) r(i)",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .map(|_| ())
                    .map_err(crate::reader_query::query_error)
            })
            .is_err();
        drop(query);
        completed_second
            .send(refused)
            .expect("second statement admission result");
    });
    let owner = PublisherOwner {
        signal: Arc::new(PublisherSignal {
            wake: Mutex::new(None),
        }),
        global_cancel: Arc::clone(&cancellation),
        workers: Mutex::new(vec![worker]),
    };
    first_done
        .recv_timeout(Duration::from_secs(/*secs*/ 5))
        .expect("completed first statement");
    cancellation.cancel();
    release.wait();
    let started = std::time::Instant::now();
    drop(owner);
    assert!(started.elapsed() < Duration::from_secs(/*secs*/ 5));
    assert!(
        second_done
            .recv_timeout(Duration::from_secs(/*secs*/ 1))
            .expect("next query was refused")
    );
    assert!(!next_query_started.load(std::sync::atomic::Ordering::Acquire));
    assert_eq!(
        std::fs::read(root.join("global-review.json")).expect("previous completed prefix"),
        previous
    );
}

#[test]
fn full_projection_slots_retry_without_another_capture_after_readers_leave() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let journal = crate::UsageJournal::new(root.join("events.jsonl"));
    journal.append_record(crate::UsageRecord::new(
        "one", /*observed_at*/ 1, /*input_tokens*/ 2, /*output_tokens*/ 0,
    ))?;
    let first = UsagePublisher::open_at(root)?.publish_batch(PUBLICATION_LIMITS)?;
    let reader = crate::UsageReader::open_at(root)?;
    // Populate the other slots without running another 63 Parquet exports.
    // Each descriptor needs its own reader to create genuine slot pressure.
    let segments = root.join("segments");
    let original = segments.join(first.review_projection_file.as_ref().expect("first slot"));
    let mut pins = Vec::new();
    for index in 1..64 {
        let name = format!("review-projection-slot-{index:02}.json");
        std::fs::copy(&original, segments.join(&name))?;
        pins.push(crate::projection_storage::pin(root, &name)?.expect("pinned slot"));
    }
    journal.append_record(crate::UsageRecord::new(
        "two", /*observed_at*/ 2, /*input_tokens*/ 3, /*output_tokens*/ 1,
    ))?;
    let (wake, receiver) = mpsc::channel();
    let (warm, ready) = mpsc::channel();
    let (maintenance, requests) = maintenance_channel(Default::default());
    let (headline, _headlines) = mpsc::sync_channel(/*bound*/ 1);
    let (global, _globals) = mpsc::sync_channel(/*bound*/ 1);
    let path = root.to_path_buf();
    let worker = std::thread::spawn(move || {
        publish_loop(path, receiver, warm, maintenance, headline, global)
    });
    wake.send(()).expect("capture wake");
    let request = requests
        .recv_timeout(Duration::from_secs(10))
        .expect("reclaim request");
    assert_eq!(request.kind, MaintenanceKind::Reclaim);
    assert_eq!(
        ManifestStore::new(root.join("manifest.json")).load()?,
        first
    );
    assert_eq!(
        crate::reclamation::reclaim(root)?,
        crate::reclamation::Reclamation::default()
    );
    // Release just one middle slot. Neither the oldest reader nor the
    // remaining 62 pins should prevent a retry without a new capture.
    drop(pins.remove(/*index*/ 31));
    request.completion.send(()).expect("retry");
    ready
        .recv_timeout(Duration::from_secs(20))
        .expect("background catch-up");
    drop(wake);
    worker.join().expect("publisher stopped");
    let recovered = crate::UsageReader::open_at(root)?;
    assert_eq!(
        recovered.manifest().watermark,
        journal.checkpoint()?.sequence
    );
    assert_eq!(recovered.manifest().snapshot_totals.input_tokens, 5);
    assert_eq!(
        recovered.manifest().review_projection_file.as_deref(),
        Some("review-projection-slot-32.json")
    );
    assert_eq!(
        crate::review_projection::load_review_projection_shared(root, reader.manifest())?
            .expect("oldest reader")
            .watermark
            .sequence,
        first.watermark
    );
    Ok(())
}

#[test]
fn captures_during_publication_coalesce_only_with_room_for_the_report_tail() {
    let start = JournalCheckpoint {
        sequence: 4_000_000,
        byte_offset: 2_500_000_000,
    };
    let small_tail = JournalCheckpoint {
        sequence: start.sequence + 1,
        byte_offset: start.byte_offset + 1024,
    };
    assert!(can_coalesce(start, small_tail));
    assert!(!can_coalesce(
        start,
        JournalCheckpoint {
            sequence: start.sequence + REPORT_TAIL_LIMITS.max_entries as u64 / 2,
            ..small_tail
        }
    ));
    assert!(!can_coalesce(
        start,
        JournalCheckpoint {
            byte_offset: start.byte_offset + REPORT_TAIL_LIMITS.max_bytes / 2,
            ..small_tail
        }
    ));
}
