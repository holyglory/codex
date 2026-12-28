use std::env;
use std::fs;
use std::io;
use std::path::Path;
use std::path::PathBuf;
use std::time::Instant;

use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::*;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::lineage::ThreadLineageScope;
use crate::lineage::read_descendant_threads;

fn record(id: &str, at: i64, input: u64) -> UsageRecord {
    UsageRecord::new(id, at, input, /*output_tokens*/ 1)
        .with_account("account-a")
        .with_thread(format!("thread-{id}"))
        .with_repository("repo-a")
}

fn limits() -> JournalReadLimits {
    JournalReadLimits {
        max_bytes: 8 * 1024 * 1024,
        max_entries: 64,
    }
}

fn projection_slots(segments: &Path) -> io::Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for entry in fs::read_dir(segments)? {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.starts_with("review-projection-slot-") && name.ends_with(".json") {
            names.insert(name);
        }
    }
    Ok(names)
}

fn assert_private_store(root: &Path, manifest: &UsageManifest) {
    for directory in [root.to_path_buf(), root.join("segments")] {
        codex_private_storage::verify_private_directory(&directory)
            .expect("private usage directory");
    }
    for file in ["events.jsonl", "manifest.json", ".snapshot.lock"] {
        codex_private_storage::verify_private_file(&root.join(file))
            .expect("private usage metadata/journal");
    }
    for file in manifest
        .segment_files
        .iter()
        .chain(&manifest.correction_files)
        .chain(manifest.membership_file.iter())
        .chain(manifest.lineage_file.iter())
    {
        codex_private_storage::verify_private_file(&root.join("segments").join(file))
            .expect("private published Parquet");
    }
}

fn linked_record(id: &str, child: &str, parent: &str) -> UsageRecord {
    let mut record = UsageRecord::new(
        id, /*observed_at*/ 3_600, /*input_tokens*/ 0, /*output_tokens*/ 0,
    )
    .with_thread(child);
    record.parent_thread_id = Some(parent.to_string());
    record
}

fn copy_private_tree(source: &Path, destination: &Path) -> io::Result<()> {
    let metadata = fs::symlink_metadata(source)?;
    if metadata.file_type().is_symlink() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "diagnostic source contains a symlink",
        ));
    }
    if metadata.is_dir() {
        fs::create_dir_all(destination)?;
        for entry in fs::read_dir(source)? {
            let entry = entry?;
            copy_private_tree(&entry.path(), &destination.join(entry.file_name()))?;
        }
        return Ok(());
    }
    if metadata.is_file() {
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(source, destination)?;
        return Ok(());
    }
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        "diagnostic source contains a special file",
    ))
}

#[test]
fn lineage_survives_late_parent_facts_stale_publishers_and_restart() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root).expect("publisher");
    let mut stale = UsagePublisher::open_at(root).expect("independent publisher");
    journal
        .append_batch(vec![
            JournalPayload::Record(
                record(
                    "child-started-unknown-parent",
                    /*at*/ 3_600,
                    /*input*/ 0,
                )
                .with_thread("child"),
            ),
            JournalPayload::Record(linked_record("grandchild-started", "grandchild", "child")),
        ])
        .expect("initial lifecycle facts");
    let before = publisher
        .publish_batch(limits())
        .expect("publish known links only");
    assert_private_store(root, &before);
    let pinned = UsageReader::open_at(root).expect("pin old report generation");
    assert_eq!(
        read_descendant_threads(root, &before, "root", ThreadLineageScope::Descendants, &[])
            .expect("unknown child ancestry"),
        vec!["root"]
    );
    assert_eq!(
        read_descendant_threads(root, &before, "child", ThreadLineageScope::Descendants, &[])
            .expect("explicit grandchild"),
        vec!["child", "grandchild"]
    );
    let first_file = before.lineage_file.clone().expect("initial sidecar");
    let first_bytes =
        fs::read(root.join("segments").join(&first_file)).expect("pinned lineage bytes");
    journal
        .append_record(linked_record("child-parent-now-known", "child", "root"))
        .expect("late verified parent fact");
    let after = stale
        .publish_batch(limits())
        .expect("independent publisher merges previous links");
    let restarted = ManifestStore::new(root.join("manifest.json"))
        .load()
        .expect("restart manifest");
    assert_eq!(restarted, after);
    assert_eq!(
        read_descendant_threads(
            root,
            &restarted,
            "root",
            ThreadLineageScope::Descendants,
            &[]
        )
        .expect("restart descendants"),
        vec!["child", "grandchild", "root"]
    );
    assert_eq!(
        read_descendant_threads(root, &before, "root", ThreadLineageScope::Descendants, &[])
            .expect("old generation remains pinned"),
        vec!["root"]
    );
    assert_eq!(
        fs::read(root.join("segments").join(&first_file)).expect("immutable prior index"),
        first_bytes
    );
    assert_eq!(
        crate::reclamation::reclaim(root).expect("defer for pinned reader"),
        crate::reclamation::Reclamation::default()
    );
    assert_eq!(
        pinned
            .thread_scope("root", ThreadLineageScope::Descendants)
            .expect("pinned report"),
        vec!["root"]
    );
    drop(pinned);
    let checkpoint = journal.checkpoint().expect("before retirement");
    let reclaimed = crate::reclamation::reclaim(root).expect("reclaim obsolete generations");
    assert!(reclaimed.files_removed > 0);
    assert!(reclaimed.journal_rotated);
    assert!(!root.join("segments").join(first_file).exists());
    assert_eq!(journal.checkpoint().expect("stable frontier"), checkpoint);
    assert!(fs::metadata(journal.path()).expect("retired journal").len() < checkpoint.byte_offset);
    assert_eq!(
        UsageReader::open_at(root)
            .expect("reopen report")
            .thread_scope("root", ThreadLineageScope::Descendants)
            .expect("retained lineage"),
        vec!["child", "grandchild", "root"]
    );
    journal
        .append_record(linked_record("same-parent-confirmed", "child", "root"))
        .expect("repeated consistent relationship");
    let confirmed = UsagePublisher::open_at(root)
        .expect("restarted publisher")
        .publish_batch(limits())
        .expect("idempotent relationship");
    assert_eq!(confirmed.lineage_file, restarted.lineage_file);
}

#[test]
fn startup_worker_prewarms_ten_most_recent_chats_from_persisted_activity() {
    let Some(success_marker) = crate::test_support::enter_isolated_test(
        "publisher::tests::startup_worker_prewarms_ten_most_recent_chats_from_persisted_activity",
    ) else {
        return;
    };
    let directory = tempdir().expect("home");
    let root = directory.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_batch(
            (0..12)
                .map(|index| {
                    JournalPayload::Record(record(
                        &index.to_string(),
                        /*at*/ index,
                        /*input*/ 2,
                    ))
                })
                .collect(),
        )
        .expect("capture chats");
    journal
        .append_record(record("reopened", /*at*/ 100, /*input*/ 3).with_thread("thread-0"))
        .expect("reopen oldest chat");
    let manifest = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("persist before startup");
    assert_eq!(manifest.thread_last_activity_at_ms["thread-0"], 100_000);
    let runtime = crate::UsagePublisherRuntime::start(directory.path()).expect("startup runtime");
    let reader = UsageReader::open_at(&root).expect("foreground independent snapshot");
    let expected = std::iter::once("thread-0".to_string())
        .chain((3..12).map(|index| format!("thread-{index}")))
        .collect::<Vec<_>>();
    let cached = |thread: &str| {
        crate::summary_cache::get(
            root.clone(),
            reader.metadata_revision,
            reader.manifest().snapshot_generation,
            reader.manifest().watermark,
            reader.journal_watermark(),
            reader.pending_entries(),
            reader.manifest().pending_corrections.len(),
            TimeRange::all(),
            &UsageFilter::default().for_thread(thread),
        )
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if expected.iter().all(|thread| cached(thread).is_some()) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "background startup warmup did not finish"
        );
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert!(cached("thread-1").is_none());
    assert!(cached("thread-2").is_none());
    assert_eq!(
        cached("thread-0").expect("recent summary")["inputTokens"],
        5
    );
    assert_eq!(
        journal
            .checkpoint()
            .expect("unchanged captured data")
            .sequence,
        manifest.watermark
    );
    drop(reader);
    let publication = crate::storage_file::open_read_write(&root.join(".snapshot.lock"))
        .expect("publication gate");
    publication.lock().expect("hold publication");
    crate::capture_record(
        directory.path(),
        record("shutdown", /*at*/ 101, /*input*/ 7),
    )
    .expect("capture stays independent of the held publication gate");
    let (stopped, completion) = std::sync::mpsc::channel();
    let shutdown = std::thread::spawn(move || {
        drop(runtime);
        stopped.send(()).expect("report joined shutdown");
    });
    assert_eq!(
        completion.recv_timeout(std::time::Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout)
    );
    drop(publication);
    completion
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("all publisher workers joined");
    shutdown.join().expect("shutdown thread");
    assert_eq!(
        ManifestStore::new(root.join("manifest.json"))
            .load()
            .expect("last queued publication")
            .watermark,
        journal.checkpoint().expect("durable journal").sequence
    );
    println!("{success_marker}");
}

#[test]
fn retention_preserves_corrected_totals_and_resumed_chats_offline_across_restart() {
    const DAY: i64 = 86_400;
    let connection = crate::duckdb_connection::open_in_memory().expect("offline connection");
    let automatic_extensions = connection
        .query_row(
            "SELECT current_setting('autoinstall_known_extensions'), \
             current_setting('autoload_known_extensions')",
            [],
            |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?)),
        )
        .expect("extension settings");
    assert_eq!(automatic_extensions, (false, false));
    drop(connection);
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut orphan = record("orphan", 11 * DAY, /*input*/ 40);
    orphan.thread_id = None;
    journal
        .append_batch(vec![
            JournalPayload::Record(record("old", DAY, /*input*/ 10).with_thread("active")),
            JournalPayload::Record(record("inactive", 9 * DAY, /*input*/ 20)),
            JournalPayload::Record(record("recent", 11 * DAY, /*input*/ 30).with_thread("active")),
            JournalPayload::Record(orphan),
            JournalPayload::Correction(UsageCorrection::new(
                "adjust-old",
                "old",
                11 * DAY,
                /*input_tokens_delta*/ 5,
                /*output_tokens_delta*/ 0,
                "late provider total",
            )),
        ])
        .expect("capture mixed ages and a late correction");
    let initial = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("publish before retention");
    let pinned = UsageReader::open_at(&root).expect("pin before retirement");
    let filter = UsageFilter::default()
        .for_account("account-a")
        .for_repository("repo-a");
    let recent = TimeRange::new(/*start*/ 10 * DAY, /*end*/ 13 * DAY).expect("finite range");
    let recent_summary = pinned
        .summary(recent, &filter)
        .expect("finite JSON query using bundled extensions");
    assert_eq!(recent_summary["inputTokens"], serde_json::json!(70));
    let expected = pinned
        .totals(TimeRange::all(), &filter)
        .expect("corrected totals");
    assert_eq!(
        expected,
        UsageTotals {
            input_tokens: 105,
            cached_input_tokens: 0,
            output_tokens: 4,
            reasoning_output_tokens: 0,
            records: 4
        }
    );
    let policy = crate::RetentionPolicy {
        raw_retention_days: 7,
        inactive_chat_days: 2,
    };
    for _ in 0..4 {
        crate::retention::maintain(&root, policy, 12 * DAY * 1_000, &mut Default::default())
            .expect("background retention");
    }
    let retained = UsageReader::open_at(&root).expect("restart after retention");
    let retained_summary = retained
        .summary(recent, &filter)
        .expect("finite JSON query after offline retention and restart");
    assert_eq!(
        retained_summary["inputTokens"],
        recent_summary["inputTokens"]
    );
    assert_eq!(retained.manifest().retired_observations, 2);
    assert_eq!(
        retained
            .totals(TimeRange::all(), &filter)
            .expect("filtered rollup totals"),
        expected
    );
    let retained_ids = retained
        .page(
            TimeRange::all(),
            &UsageFilter::default(),
            crate::RecordKind::All,
            /*after*/ None,
            /*limit*/ 50,
        )
        .expect("remaining raw detail")
        .records
        .into_iter()
        .map(|record| record.id)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        retained_ids,
        BTreeSet::from(["orphan".to_string(), "recent".to_string()])
    );
    let index = crate::load_id_index(
        &root,
        retained.manifest().id_index_file.as_deref(),
        crate::JournalCheckpoint {
            sequence: retained.manifest().watermark,
            byte_offset: retained.manifest().journal_byte_offset,
        },
    )
    .expect("retained replay index");
    assert_eq!(
        crate::lookup_ids(
            &root,
            &index,
            &BTreeSet::from(["old".to_string(), "inactive".to_string()]),
        )
        .expect("only raw-horizon identities remain")
        .found
        .into_keys()
        .collect::<Vec<_>>(),
        vec!["inactive".to_string()]
    );
    journal
        .append_record(record("inactive", 9 * DAY, /*input*/ 20))
        .expect("replay an inactive chat within raw horizon");
    assert_eq!(
        UsagePublisher::open_at(&root)
            .expect("publisher")
            .publish_batch(limits())
            .expect("deduplicate younger inactive detail")
            .snapshot_totals,
        expected
    );
    assert_eq!(
        pinned
            .page(
                TimeRange::all(),
                &filter,
                crate::RecordKind::All,
                /*after*/ None,
                /*limit*/ 50
            )
            .expect("older pinned detail remains readable")
            .records
            .len(),
        4
    );
    let repository = retained
        .repositories(
            TimeRange::all(),
            &filter,
            /*after*/ None,
            /*limit*/ 50,
        )
        .expect("repository aggregates")
        .remove(0);
    assert_eq!(
        (
            repository.id,
            repository.first_observed_at_ms,
            repository.last_observed_at_ms,
            repository.totals
        ),
        (
            "repo-a".to_string(),
            DAY * 1_000,
            11 * DAY * 1_000,
            expected
        )
    );
    drop(pinned);
    drop(retained);
    crate::reclamation::reclaim(&root).expect("reclaim after readers close");
    assert!(
        !root
            .join("segments")
            .join(&initial.segment_files[0])
            .exists()
    );
    journal
        .append_record(record("resumed", 12 * DAY + 1, /*input*/ 7).with_thread("thread-inactive"))
        .expect("resume archived chat");
    UsagePublisher::open_at(&root)
        .expect("restart publisher")
        .publish_batch(limits())
        .expect("new activity");
    let resumed = UsageReader::open_at(&root).expect("resumed report");
    let chat = UsageFilter::default()
        .for_thread("thread-inactive")
        .for_account("account-a");
    assert_eq!(
        resumed
            .totals(TimeRange::all(), &chat)
            .expect("lifetime plus new activity"),
        UsageTotals {
            input_tokens: 27,
            cached_input_tokens: 0,
            output_tokens: 2,
            reasoning_output_tokens: 0,
            records: 2
        }
    );
    journal
        .append_correction(UsageCorrection::new(
            "expired-adjustment",
            "inactive",
            12 * DAY + 2,
            /*input_tokens_delta*/ -3,
            /*output_tokens_delta*/ 0,
            "after detail retention",
        ))
        .expect("capture correction after retirement");
    let waiting = UsageReader::open_at(&root).expect("pin before correction disposition");
    assert_eq!(
        (waiting.freshness(), waiting.pending_entries()),
        (Freshness::Stale, 1)
    );
    let expired = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("record expired correction coverage");
    assert!(expired.pending_corrections.is_empty());
    assert_eq!(expired.unapplied_retention_corrections, 1);
    let final_reader = UsageReader::open_at(&root).expect("read explicit coverage");
    let summary = final_reader
        .summary(TimeRange::all(), &chat)
        .expect("retained chat summary");
    assert_eq!(
        (
            &summary["inputTokens"],
            &summary["coverage"]["tokenTotals"],
            &summary["coverage"]["unappliedCorrectionsAfterRetention"]
        ),
        (
            &serde_json::json!(27),
            &serde_json::json!("partial_retention"),
            &serde_json::json!(1)
        )
    );
    journal
        .append_correction(UsageCorrection::new(
            "expired-adjustment",
            "inactive",
            12 * DAY + 3,
            /*input_tokens_delta*/ -300,
            /*output_tokens_delta*/ 0,
            "duplicate expired id",
        ))
        .expect("capture duplicate correction");
    let duplicate = UsageReader::open_at(&root).expect("ignore known expired id in foreground");
    assert_eq!(
        duplicate
            .summary(TimeRange::all(), &chat)
            .expect("same canonical summary"),
        summary
    );
    let settled = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("settle duplicate without increasing gap count");
    assert_eq!(settled.unapplied_retention_corrections, 1);
}

#[test]
fn detail_retirement_removes_exact_ids_and_corrections_without_recounting_replays() {
    const DAY: i64 = 86_400;
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let old = record("old", DAY, /*input*/ 10);
    let correction = UsageCorrection::new(
        "adjust-old",
        "old",
        2 * DAY,
        /*input_tokens_delta*/ 5,
        /*output_tokens_delta*/ 0,
        "provider adjustment",
    );
    journal
        .append_batch(vec![
            JournalPayload::Record(old.clone()),
            JournalPayload::Correction(correction.clone()),
        ])
        .expect("capture old corrected observation");
    let initial = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("publish corrected totals");
    crate::retention::maintain(
        &root,
        crate::RetentionPolicy::default(),
        12 * DAY * 1_000,
        &mut Default::default(),
    )
    .expect("retire expired detail and identities");
    let retired = UsageReader::open_at(&root).expect("reopen aggregate-only history");
    assert_eq!(
        retired
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("corrected lifetime total"),
        initial.snapshot_totals
    );
    assert!(retired.manifest().segment_files.is_empty());
    assert!(retired.manifest().correction_files.is_empty());
    assert!(retired.manifest().applied_correction_ids.is_empty());
    assert!(retired.manifest().expired_correction_ids.is_empty());
    let index = crate::load_id_index(
        &root,
        retired.manifest().id_index_file.as_deref(),
        crate::JournalCheckpoint {
            sequence: retired.manifest().watermark,
            byte_offset: retired.manifest().journal_byte_offset,
        },
    )
    .expect("reopen empty replay index");
    assert!(index.runs.is_empty());
    drop(retired);
    journal
        .append_batch(vec![
            JournalPayload::Record(old),
            JournalPayload::Correction(correction),
        ])
        .expect("replay expired observations after restart");
    let waiting = UsageReader::open_at(&root).expect("do not overlay retired replays");
    assert_eq!(
        (waiting.freshness(), waiting.pending_entries()),
        (Freshness::Stale, 2)
    );
    assert_eq!(
        waiting
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("unchanged before replay disposition"),
        initial.snapshot_totals
    );
    drop(waiting);
    let settled = UsagePublisher::open_at(&root)
        .expect("restarted publisher")
        .publish_batch(limits())
        .expect("consume expired replay attempts");
    assert_eq!(
        (
            settled.snapshot_totals,
            settled.unapplied_retention_records,
            settled.unapplied_retention_corrections,
            settled.correction_files,
            settled.pending_corrections,
        ),
        (initial.snapshot_totals, 1, 1, vec![], vec![])
    );
    journal
        .append_record(record("resumed", 12 * DAY + 1, /*input*/ 7))
        .expect("resume the retired chat");
    let resumed = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("accept new observation after retirement");
    assert_eq!(resumed.snapshot_totals.input_tokens, 22);
    assert_eq!(resumed.snapshot_totals.records, 2);
    journal
        .append_correction(UsageCorrection::new(
            "late-unknown-target",
            "old",
            12 * DAY + 2,
            /*input_tokens_delta*/ -3,
            /*output_tokens_delta*/ 0,
            "target identity is outside the retained window",
        ))
        .expect("capture a correction whose opaque target may be retired or delayed");
    let pending = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("retain unresolved target through the correction window");
    assert_eq!(pending.pending_corrections, vec!["late-unknown-target"]);
    crate::retention::maintain(
        &root,
        crate::RetentionPolicy::default(),
        20 * DAY * 1_000,
        &mut Default::default(),
    )
    .expect("expire unresolved correction detail after its horizon");
    let settled = UsageReader::open_at(&root).expect("reopen explicit expired-target coverage");
    assert!(settled.manifest().pending_corrections.is_empty());
    assert!(settled.manifest().correction_files.is_empty());
    assert_eq!(settled.manifest().unapplied_retention_corrections, 2);
    assert_eq!(
        settled
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("unapplyable adjustment leaves retained totals unchanged"),
        resumed.snapshot_totals
    );
}

#[test]
fn retention_waits_for_captured_backlog_and_a_short_journal_writer_barrier() {
    const DAY: i64 = 86_400;
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(record("old", DAY, /*input*/ 10))
        .expect("capture observation");
    let initial = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("publish target before downtime");
    let writer =
        crate::storage_file::open_read_write(&root.join("events.lock")).expect("capture barrier");
    writer.lock().expect("hold capture barrier");
    assert!(
        !crate::detail_retention::Maintenance::default()
            .advance_admission(&root, crate::RetentionPolicy::default(), 12 * DAY * 1_000,)
            .expect("cleanup must not install while capture owns its barrier")
    );
    drop(writer);
    journal
        .append_batch(vec![
            JournalPayload::Record(record("delayed", 2 * DAY, /*input*/ 20)),
            JournalPayload::Correction(UsageCorrection::new(
                "delayed-adjustment",
                "old",
                2 * DAY,
                /*input_tokens_delta*/ 5,
                /*output_tokens_delta*/ 0,
                "captured before admission advances",
            )),
        ])
        .expect("durable backlog after downtime");
    crate::retention::maintain(
        &root,
        crate::RetentionPolicy::default(),
        12 * DAY * 1_000,
        &mut Default::default(),
    )
    .expect("defer retirement while durable backlog exists");
    let deferred = crate::ManifestStore::new(root.join("manifest.json"))
        .load()
        .expect("read unchanged snapshot");
    assert_eq!(deferred.raw_admission_cutoff_at_ms, None);
    assert_eq!(deferred.segment_files, initial.segment_files);
    let caught_up = UsagePublisher::open_at(&root)
        .expect("restarted publisher")
        .publish_batch(limits())
        .expect("process durable backlog before advancing admission");
    assert_eq!(caught_up.snapshot_totals.input_tokens, 35);
    assert_eq!(caught_up.unapplied_retention_records, 0);
    assert_eq!(caught_up.unapplied_retention_corrections, 0);
    crate::retention::maintain(
        &root,
        crate::RetentionPolicy::default(),
        12 * DAY * 1_000,
        &mut Default::default(),
    )
    .expect("retire after backlog has been incorporated");
    assert_eq!(
        UsageReader::open_at(&root)
            .expect("restart after cleanup")
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("backlog remains represented in aggregates"),
        caught_up.snapshot_totals
    );
}

#[test]
fn recent_correction_scans_persist_cursor_without_advancing_snapshot_or_spinning() {
    const DAY: i64 = 86_400;
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(record("recent", 11 * DAY, /*input*/ 1))
        .expect("capture target");
    UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("publish target");
    for index in 0..65 {
        journal
            .append_correction(UsageCorrection::new(
                format!("adjust-{index}"),
                "recent",
                11 * DAY + index,
                /*input_tokens_delta*/ 1,
                /*output_tokens_delta*/ 0,
                "recent provider adjustment",
            ))
            .expect("capture separate correction fragment");
        UsagePublisher::open_at(&root)
            .expect("publisher")
            .publish_batch(limits())
            .expect("publish correction fragment");
    }
    crate::detail_retention::Maintenance::default()
        .advance_admission(&root, crate::RetentionPolicy::default(), 12 * DAY * 1_000)
        .expect("publish admission frontier");
    let store = crate::ManifestStore::new(root.join("manifest.json"));
    let before = store.load().expect("before metadata scan");
    assert_eq!(before.correction_files.len(), 65);
    assert!(
        !crate::correction_retention::Maintenance::default()
            .step(&root)
            .expect("scan recent metadata only")
    );
    let after = store.load().expect("persisted scan position");
    let mut expected = before;
    expected.correction_retention_scan_offset = 32;
    assert_eq!(after, expected);
    crate::retention::maintain(
        &root,
        crate::RetentionPolicy::default(),
        12 * DAY * 1_000,
        &mut Default::default(),
    )
    .expect("one bounded correction scan despite independent ID work");
    let after = store.load().expect("after maintenance");
    assert_eq!(after.correction_retention_scan_offset, 64);
    assert_eq!(after.snapshot_totals.input_tokens, 66);
}

#[test]
fn bounded_id_retirement_preserves_progress_new_runs_and_unpublished_capture() {
    const DAY: i64 = 86_400;
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_batch(
            (0..20)
                .map(|index| {
                    JournalPayload::Record(record(&format!("old-{index}"), DAY, /*input*/ 1))
                })
                .collect(),
        )
        .expect("capture old ID run");
    let initial = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("publish old run");
    let mut maintenance = crate::detail_retention::Maintenance::default();
    maintenance
        .advance_admission(&root, crate::RetentionPolicy::default(), 12 * DAY * 1_000)
        .expect("advance short admission barrier");
    assert!(
        maintenance
            .step_index(&root, /*max_entries*/ 2)
            .expect("yield bounded first step")
    );
    assert_eq!(
        crate::ManifestStore::new(root.join("manifest.json"))
            .load()
            .expect("rewrite not installed yet")
            .id_index_file,
        initial.id_index_file
    );
    journal
        .append_record(record("recent", 12 * DAY, /*input*/ 7))
        .expect("capture while rewrite is suspended");
    let published = UsagePublisher::open_at(&root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("append a newer ID run");
    for _ in 0..9 {
        assert!(
            maintenance
                .step_index(&root, /*max_entries*/ 2)
                .expect("resume same old run")
        );
    }
    journal
        .append_record(record("tail", 12 * DAY + 1, /*input*/ 3))
        .expect("capture before rewrite install");
    assert!(
        maintenance
            .step_index(&root, /*max_entries*/ 2)
            .expect("install despite newer publication and capture")
    );
    let settled = crate::ManifestStore::new(root.join("manifest.json"))
        .load()
        .expect("new index metadata");
    assert_eq!(
        (settled.watermark, settled.snapshot_totals),
        (published.watermark, published.snapshot_totals)
    );
    let index = crate::load_id_index(
        &root,
        settled.id_index_file.as_deref(),
        crate::JournalCheckpoint {
            sequence: settled.watermark,
            byte_offset: settled.journal_byte_offset,
        },
    )
    .expect("index includes current journal frontier");
    assert_eq!(
        crate::lookup_ids(
            &root,
            &index,
            &BTreeSet::from(["old-0".to_string(), "recent".to_string()]),
        )
        .expect("current run preserved, expired run removed")
        .found
        .into_keys()
        .collect::<Vec<_>>(),
        vec!["recent"]
    );
    assert_eq!(
        UsagePublisher::open_at(&root)
            .expect("publisher")
            .publish_batch(limits())
            .expect("publish waiting capture")
            .snapshot_totals
            .input_tokens,
        30
    );
}

#[test]
fn lineage_overlay_uses_canonical_tail_facts_and_validates_conflicts() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(linked_record("published-child", "child", "root"))
        .expect("canonical child");
    let mut manifest = UsagePublisher::open_at(root)
        .expect("publisher")
        .publish_batch(limits())
        .expect("published parent");
    let mut unknown = linked_record("unknown-first", "unknown", "root");
    unknown.parent_thread_id = None;
    let tail = vec![
        linked_record("new-grandchild", "grandchild", "child"),
        linked_record("published-child", "child", "arbitrary-duplicate-parent"),
        unknown,
        linked_record("unknown-first", "unknown", "root"),
    ];
    assert_eq!(
        read_descendant_threads(
            root,
            &manifest,
            "root",
            ThreadLineageScope::Descendants,
            &tail
        )
        .expect("complete unmaterialized tail"),
        vec!["child", "grandchild", "root"]
    );
    for invalid_tail in [
        vec![linked_record("conflict", "child", "other")],
        vec![linked_record("cycle", "root", "child")],
        vec![
            linked_record("first-parent", "new-child", "root"),
            linked_record("second-parent", "new-child", "other"),
        ],
    ] {
        assert!(matches!(
            read_descendant_threads(
                root,
                &manifest,
                "root",
                ThreadLineageScope::Descendants,
                &invalid_tail
            ),
            Err(StorageError::InvalidData(_))
        ));
    }
    manifest.lineage_file = Some("missing-index.parquet".into());
    assert_eq!(
        read_descendant_threads(root, &manifest, "root", ThreadLineageScope::RootOnly, &tail)
            .expect("root-only needs no index"),
        vec!["root"]
    );

    // The pinned review reader must see every link across batches and groups.
    // Reversing the physical columns exercises the existing named SQL reader.
    let store = ManifestStore::new(root.join("manifest.json"));
    let connection = crate::duckdb_connection::open_in_memory().expect("lineage writer");
    let chain = "SELECT 'node-' || i AS child_thread_id,
                        'node-' || (i - 1) AS parent_thread_id
                 FROM range(1, 4098) AS nodes(i)";
    let mut expected = (0..=4097).map(|i| format!("node-{i}")).collect::<Vec<_>>();
    expected.sort();
    for (name, select) in [
        ("chain", "*"),
        ("reversed", "parent_thread_id, child_thread_id"),
        (
            "null",
            "child_thread_id, NULLIF(parent_thread_id, 'node-4096') AS parent_thread_id",
        ),
    ] {
        let file = format!("lineage-{name}.parquet");
        let path = root.join("segments").join(&file);
        let target = crate::review_storage::quoted(&path.to_string_lossy());
        connection
            .execute_batch(&format!(
                "COPY (SELECT {select} FROM ({chain})) TO {target} (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)"
            ))
            .expect("multi-group lineage");
        crate::storage_file::finish_generated(&path).expect("protect sidecar");
        manifest.lineage_file = Some(file);
        store.save(&manifest).expect("publish lineage");
        let reader = UsageReader::open_review_at(root.to_owned()).expect("pin review");
        let result = reader.thread_scope("node-0", ThreadLineageScope::Descendants);
        if name == "null" {
            assert!(matches!(result, Err(StorageError::InvalidData(_))));
        } else {
            assert_eq!(result.expect("entire transitive chain"), expected);
        }
    }
}

#[test]
fn conflicting_or_cyclic_parent_facts_do_not_advance_publication() {
    for invalid in [
        linked_record("conflict", "child", "other"),
        linked_record("cycle", "root", "child"),
        linked_record("self", "self", "self"),
    ] {
        let directory = tempdir().expect("directory");
        let root = directory.path();
        let journal = UsageJournal::new(root.join("events.jsonl"));
        journal
            .append_record(linked_record("canonical-child", "child", "root"))
            .expect("verified child");
        let mut publisher = UsagePublisher::open_at(root).expect("publisher");
        let before = publisher
            .publish_batch(limits())
            .expect("valid publication");
        journal
            .append_record(invalid)
            .expect("retain conflicting canonical fact for diagnosis");
        assert!(matches!(
            publisher.publish_batch(limits()),
            Err(StorageError::InvalidData(_))
        ));
        assert_eq!(
            ManifestStore::new(root.join("manifest.json"))
                .load()
                .expect("prior snapshot intact"),
            before
        );
        assert_eq!(journal.last_sequence().expect("no canonical loss"), 2);
        assert_eq!(
            read_descendant_threads(root, &before, "root", ThreadLineageScope::Descendants, &[])
                .expect("valid pinned descendants"),
            vec!["child", "root"]
        );
    }
}

#[test]
fn stale_publishers_preserve_first_ids_pinned_fragments_and_exact_membership() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut first = UsagePublisher::open_at(root).expect("metadata-only open");
    let mut stale = UsagePublisher::open_at(root).expect("independent publisher");
    journal
        .append_batch(vec![
            JournalPayload::Record(record("one", /*at*/ 5, /*input*/ 8)),
            JournalPayload::Record(record("two", /*at*/ 3_605, /*input*/ 4)),
        ])
        .expect("initial records");
    let first_manifest = first
        .publish_batch(JournalReadLimits {
            max_entries: 1,
            ..limits()
        })
        .expect("bounded first publication");
    assert_eq!(
        (
            first_manifest.watermark,
            first_manifest.snapshot_totals.records
        ),
        (1, 1)
    );
    let first_file = first_manifest.segment_files[0].clone();
    let first_bytes =
        fs::read(root.join("segments").join(&first_file)).expect("first immutable bytes");
    let second_manifest = stale
        .publish_batch(JournalReadLimits {
            max_entries: 1,
            ..limits()
        })
        .expect("stale publisher reconciles");
    assert_eq!(
        (
            second_manifest.watermark,
            second_manifest.snapshot_totals.records
        ),
        (2, 2)
    );
    assert!(second_manifest.segment_files.contains(&first_file));
    let pinned = UsageReader::open_at(root).expect("pin old generation");
    journal
        .append_batch(vec![
            JournalPayload::Record(record("three", /*at*/ 10, /*input*/ 2)),
            JournalPayload::Record(
                record("one", /*at*/ 7_205, /*input*/ 999).with_account("ignored-duplicate"),
            ),
        ])
        .expect("late records and duplicate");
    let overlay = UsageReader::open_at(root).expect("canonical unpublished overlay");
    assert_eq!(
        overlay
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("do not recount published id before publication"),
        UsageTotals {
            input_tokens: 14,
            output_tokens: 3,
            records: 3,
            ..UsageTotals::default()
        }
    );
    assert_eq!(
        overlay
            .totals(
                TimeRange::all(),
                &UsageFilter::default().for_account("ignored-duplicate")
            )
            .expect("duplicate cannot introduce another account"),
        UsageTotals::default()
    );
    let latest = first
        .publish_batch(limits())
        .expect("incremental publication");
    assert_private_store(root, &latest);
    assert_eq!(
        latest.snapshot_totals,
        UsageTotals {
            input_tokens: 14,
            output_tokens: 3,
            records: 3,
            ..UsageTotals::default()
        }
    );
    assert!(!latest.account_totals.contains_key("ignored-duplicate"));
    assert_eq!(
        pinned
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("pinned summary"),
        UsageTotals {
            input_tokens: 12,
            output_tokens: 2,
            records: 2,
            ..UsageTotals::default()
        }
    );
    assert_eq!(
        fs::read(root.join("segments").join(&first_file)).expect("retained old file"),
        first_bytes
    );
    assert!(latest.segment_files.contains(&first_file));
    assert_eq!(latest.segment_files.len(), 3);
    let current = UsageReader::open_at(root).expect("current reader");
    assert_eq!(
        current
            .totals(
                TimeRange::new(/*start*/ 0, /*end*/ 3_600).expect("range"),
                &UsageFilter::default().for_thread("thread-one")
            )
            .expect("membership-selected query"),
        record("one", /*at*/ 5, /*input*/ 8).totals()
    );
    let connection = crate::duckdb_connection::open_in_memory().expect("membership reader");
    let index = root
        .join("segments")
        .join(latest.membership_file.expect("complete membership"));
    let count: u64 = connection
        .query_row(
            &format!(
                "SELECT COUNT(*) FROM read_parquet({}) WHERE segment_file = {}",
                quoted(&index.to_string_lossy()),
                quoted(&first_file)
            ),
            [],
            |row| row.get(0),
        )
        .expect("index rows");
    assert_eq!(count, 3);
    journal
        .append_batch(
            (0..100)
                .map(|index| {
                    JournalPayload::Record(record(
                        &format!("bounded-{index}"),
                        /*at*/ 20_000,
                        /*input*/ 1,
                    ))
                })
                .collect(),
        )
        .expect("capture beyond the foreground identity-routing budget");
    let deferred = UsageReader::open_at(root).expect("serve a consistent published snapshot");
    assert_eq!(
        (deferred.freshness(), deferred.pending_entries()),
        (Freshness::Stale, 100)
    );
    assert_eq!(
        deferred
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("saved totals"),
        UsageTotals {
            input_tokens: 14,
            output_tokens: 3,
            records: 3,
            ..UsageTotals::default()
        }
    );
    first.publish_batch(limits()).expect("first catch-up batch");
    first
        .publish_batch(limits())
        .expect("second catch-up batch");
    let caught_up = UsageReader::open_at(root).expect("caught-up reader");
    assert_eq!(
        (caught_up.freshness(), caught_up.pending_entries()),
        (Freshness::Fresh, 0)
    );
    assert_eq!(
        caught_up
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("complete totals"),
        UsageTotals {
            input_tokens: 114,
            output_tokens: 103,
            records: 103,
            ..UsageTotals::default()
        }
    );
}

#[test]
fn corrections_fold_once_and_unknown_targets_resolve_after_restart() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_batch(vec![
            JournalPayload::Correction(UsageCorrection::new(
                "late",
                "future",
                /*observed_at*/ 7_200,
                /*input_tokens_delta*/ -2,
                /*output_tokens_delta*/ 1,
                "target not yet observed",
            )),
            JournalPayload::Record(record("one", /*at*/ 3_605, /*input*/ 10)),
            JournalPayload::Correction(UsageCorrection::new(
                "fix",
                "one",
                /*observed_at*/ 7_201,
                /*input_tokens_delta*/ -3,
                /*output_tokens_delta*/ 2,
                "reconciliation",
            )),
            JournalPayload::Correction(UsageCorrection::new(
                "fix",
                "one",
                /*observed_at*/ 8_000,
                /*input_tokens_delta*/ -999,
                /*output_tokens_delta*/ 999,
                "duplicate ID ignored",
            )),
        ])
        .expect("records and corrections");
    let mut publisher = UsagePublisher::open_at(root).expect("publisher");
    let first = publisher
        .publish_batch(limits())
        .expect("publish known correction");
    assert_private_store(root, &first);
    assert_eq!(
        first.snapshot_totals,
        UsageTotals {
            input_tokens: 7,
            output_tokens: 3,
            records: 1,
            ..UsageTotals::default()
        }
    );
    assert_eq!(
        first.applied_correction_ids,
        BTreeSet::from(["fix".to_string()])
    );
    assert_eq!(first.pending_corrections, vec!["late"]);
    assert!(!first.summaries_include_corrections);
    let correction_files = first.correction_files.clone();
    let retried = publisher
        .publish_batch(limits())
        .expect("unresolved target retry");
    assert_eq!(retried.correction_files, correction_files);
    assert_eq!(retried.snapshot_totals, first.snapshot_totals);
    journal
        .append_batch(vec![
            JournalPayload::Record(record("future", /*at*/ 5, /*input*/ 5)),
            JournalPayload::Record(record("future", /*at*/ 9_000, /*input*/ 999)),
        ])
        .expect("late target and duplicate");
    let mut restarted = UsagePublisher::open_at(root).expect("restart publisher");
    let resolved = restarted
        .publish_batch(limits())
        .expect("resolve canonical correction");
    assert_eq!(
        resolved.snapshot_totals,
        UsageTotals {
            input_tokens: 10,
            output_tokens: 5,
            records: 2,
            ..UsageTotals::default()
        }
    );
    assert!(resolved.pending_corrections.is_empty());
    assert!(resolved.summaries_include_corrections);
    assert_eq!(resolved.correction_files, correction_files);
    assert_eq!(
        resolved.applied_correction_ids,
        BTreeSet::from(["fix".to_string(), "late".to_string()])
    );
    assert_eq!(
        resolved.thread_totals["thread-future"],
        UsageTotals {
            input_tokens: 3,
            output_tokens: 2,
            records: 1,
            ..UsageTotals::default()
        }
    );
    let reader = UsageReader::open_at(root).expect("restarted report");
    assert_eq!(
        reader
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("corrected cached summary"),
        resolved.snapshot_totals
    );
    assert_eq!(
        reader
            .totals(
                TimeRange::new(/*start*/ 3_600, /*end*/ 7_200).expect("range"),
                &UsageFilter::default().for_thread("thread-one")
            )
            .expect("correction uses target dimensions and time"),
        first.snapshot_totals
    );
    assert_eq!(
        restarted.publish_batch(limits()).expect("caught-up no-op"),
        resolved
    );
}

#[test]
fn restarted_publisher_resolves_duplicate_targets_and_classifications_across_batches() -> Result<()>
{
    let directory = tempdir()?;
    let root = directory.path();
    let segments = root.join("segments");
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    let mut class = record("old-class", /*at*/ 3_600, /*input*/ 0).with_operation("late-op");
    class.event = Some("classification_correction".into());
    journal.append_batch(vec![
        JournalPayload::Record(record("early", /*at*/ 3_601, /*input*/ 10)),
        JournalPayload::Record(class.clone()),
    ])?;
    let first = publisher.publish_batch(limits())?;
    let late = record("late", /*at*/ 3_602, /*input*/ 5);
    class.id = "new-class".into();
    journal.append_batch(vec![
        JournalPayload::Record(late.clone()),
        JournalPayload::Record(class.with_activity("coding", "implementation")),
    ])?;
    let mut manifest = publisher.publish_batch(limits())?;
    let mut projection = crate::review_projection::load_review_projection(root, &manifest)?
        .expect("published classification history");
    let width = crate::review_storage::MAX_PARQUET_FILES;
    let latest = projection
        .classification_files
        .pop()
        .expect("second classification");
    projection.classification_files =
        vec![projection.classification_files[0].clone(); 2 * width + 1];
    projection.classification_files[width] = latest;
    crate::review_storage::write_json(root, "wide-classes.json", &projection)?;
    manifest.review_projection_file = Some("wide-classes.json".into());

    // Model an older store with conflicting copies and a pending retry. The
    // smaller filename wins even when it comes last in the manifest. The
    // second group is needed for the late key, the final schema is never needed.
    let shadow = record("early", /*at*/ 3_601, /*input*/ 10).with_thread("wrong-thread");
    let rows = UsageSegment::new(/*segment_hour*/ 3_600, vec![shadow, late])?;
    write_immutable(
        &segments,
        "z-records.parquet",
        &ParquetSegmentCodec.encode(&rows)?,
    )?;
    let early = UsageCorrection::new(
        "a", "early", /*observed_at*/ 7_200, /*input_tokens_delta*/ -2,
        /*output_tokens_delta*/ 0, "winner",
    );
    let mut duplicate = early.clone();
    duplicate.input_tokens_delta = 99;
    let late = UsageCorrection::new(
        "b",
        "late",
        /*observed_at*/ 7_201,
        /*input_tokens_delta*/ 5,
        /*output_tokens_delta*/ 0,
        "late target",
    );
    for (name, corrections) in [
        ("a-changes.parquet", vec![early]),
        ("z-changes.parquet", vec![duplicate, late]),
    ] {
        let rows = UsageCorrectionSegment::new(/*segment_hour*/ 7_200, corrections)?;
        write_immutable(
            &segments,
            name,
            &ParquetCorrectionSegmentCodec.encode_corrections(&rows)?,
        )?;
    }
    write_immutable(&segments, "zz-unneeded.parquet", b"unreadable")?;
    let reversed = |first: &str, second: &str| {
        let mut files = vec![second.to_string(); width];
        files.extend(std::iter::repeat_n(first.to_string(), width));
        files.push("zz-unneeded.parquet".into());
        files
    };
    manifest.segment_files = reversed(&first.segment_files[0], "z-records.parquet");
    manifest.correction_files = reversed("a-changes.parquet", "z-changes.parquet");
    manifest.add_pending_correction("a");
    manifest.add_pending_correction("b");
    ManifestStore::new(root.join("manifest.json")).save(&manifest)?;

    let mut start = record("late-start", /*at*/ 7_202, /*input*/ 0).with_operation("late-op");
    start.event = Some("tool_started".into());
    start.started_at_ms = Some(7_202_000);
    journal.append_record(start)?;
    let resolved = UsagePublisher::open_at(root)?.publish_batch(limits())?;
    assert_eq!(
        resolved.applied_correction_ids,
        BTreeSet::from(["a".to_string(), "b".to_string()])
    );
    assert_eq!(
        (
            resolved.thread_totals["thread-early"].input_tokens,
            resolved.thread_totals["thread-late"].input_tokens,
            resolved.snapshot_totals.input_tokens
        ),
        (8, 10, 18)
    );
    let current = crate::review_projection::load_review_projection(root, &resolved)?
        .expect("updated operation summary");
    assert_eq!(
        crate::read_review_counts(root, &current, &crate::ReviewCountScope::Global)?,
        crate::ReviewCounts {
            operations: 1,
            tools: 1,
            unfinished: 1,
            unknown_intervals: 1,
            ..Default::default()
        }
    );
    Ok(())
}

#[test]
fn crash_orphans_are_not_read_or_overwritten_and_open_is_metadata_only() {
    let directory = tempdir().expect("directory");
    let root = directory.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(record("one", /*at*/ 5, /*input*/ 2))
        .expect("capture");
    let mut publisher = UsagePublisher::open_at(root).expect("publisher");
    let before = publisher.publish_batch(limits()).expect("first generation");
    let orphan = root.join("segments/segment-00000000000000000002_abandoned-0.parquet");
    fs::write(&orphan, b"interrupted unreferenced output").expect("crash orphan");
    journal
        .append_record(record("two", /*at*/ 7, /*input*/ 3))
        .expect("acknowledged tail");
    let next = UsagePublisher::open_at(root)
        .expect("recovery open")
        .publish_batch(limits())
        .expect("recovery publication");
    assert_eq!(next.snapshot_totals.records, 2);
    assert_eq!(next.watermark, 2);
    assert_eq!(
        fs::read(&orphan).expect("retained orphan evidence"),
        b"interrupted unreferenced output"
    );
    for file in before.segment_files {
        assert!(root.join("segments").join(file).is_file());
    }
    assert_eq!(journal.replay().expect("canonical observations").len(), 2);
    // Opening the publisher must not touch even a damaged operation segment.
    fs::write(
        root.join("segments").join(&next.segment_files[0]),
        b"damaged operation rows",
    )
    .expect("isolated damage");
    UsagePublisher::open_at(root).expect("metadata-only restart");
}

#[test]
fn concurrent_publishers_reload_under_the_publisher_lock() -> Result<()> {
    let directory = tempdir().expect("directory");
    let root = directory.path().to_path_buf();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    // The publisher's compaction plan runs once the prior descriptor has more
    // than the trigger number of runs. Keep the smallest fixture that reaches
    // that path while retaining one-entry publications for lock contention.
    let record_count = crate::id_index_compaction::ID_COMPACTION_TRIGGER + 3;
    journal.append_record(record("record-0", /*at*/ 5, /*input*/ 1))?;
    let first = UsagePublisher::open_at(&root)?.publish_batch(limits())?;
    // Include a reusable slot in the sweep's first inventory, then let the
    // publisher fill it again while the much larger raw sweep is outstanding.
    let segments = root.join("segments");
    let orphan = segments.join("segment-abandoned.parquet");
    fs::write(&orphan, b"abandoned")?;
    fs::write(
        segments.join("review-projection-slot-01.json"),
        b"interrupted",
    )?;
    let sweep = crate::reclamation::ReclamationPlan::prepare(&root)?.expect("admitted sweep");
    assert!(crate::reclamation::ReclamationPlan::prepare(&root)?.is_none());
    storage_file::open_read_write(&root.join(".snapshot.lock"))?
        .try_lock()
        .expect("deleting old files does not hold the publication lock");
    let oldest = UsageReader::open_at(&root)?;
    journal
        .append_batch(
            (1..record_count)
                .map(|index| {
                    JournalPayload::Record(record(
                        &format!("record-{index}"),
                        /*at*/ 5,
                        /*input*/ 1,
                    ))
                })
                .collect(),
        )
        .expect("captured observations");
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(/*n*/ 2));
    let publishers: Vec<_> = (0..2)
        .map(|_| {
            let root = root.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let mut publisher = UsagePublisher::open_at(&root).expect("publisher");
                barrier.wait();
                let mut rotating = UsageReader::open_at(&root).expect("initial view");
                for step in 0..record_count {
                    let manifest = publisher
                        .publish_batch(JournalReadLimits {
                            max_entries: 1,
                            ..limits()
                        })
                        .expect("concurrent publication");
                    // The oldest reader spans more than two full slot cycles.
                    // Open the next view before releasing the previous one.
                    if step.is_multiple_of(16) {
                        let next = UsageReader::open_at(&root).expect("overlapping view");
                        crate::review_projection::load_review_projection_shared(
                            &root,
                            rotating.manifest(),
                        )
                        .expect("still readable after concurrent publication")
                        .expect("published projection");
                        rotating = next;
                    }
                    if manifest.watermark == record_count as u64 {
                        return;
                    }
                }
                panic!("publisher did not reach captured target");
            })
        })
        .collect();
    for publisher in publishers {
        publisher.join().expect("publisher exited");
    }
    let reader = UsageReader::open_at(&root).expect("published reader");
    let index = load_id_index(
        &root,
        reader.manifest().id_index_file.as_deref(),
        JournalCheckpoint {
            sequence: reader.manifest().watermark,
            byte_offset: reader.manifest().journal_byte_offset,
        },
    )
    .expect("restarted identity index");
    assert!(
        index.runs.len() <= crate::id_index_compaction::ID_COMPACTION_TRIGGER,
        "publisher must install its bounded compaction output"
    );
    assert_eq!(
        lookup_ids(
            &root,
            &index,
            &BTreeSet::from([
                "record-0".to_string(),
                format!("record-{}", record_count - 1),
            ])
        )
        .expect("identities survive automatic compaction")
        .found
        .keys()
        .cloned()
        .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            "record-0".to_string(),
            format!("record-{}", record_count - 1),
        ])
    );
    assert_eq!(
        reader
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("concurrent summary"),
        UsageTotals {
            input_tokens: record_count as i64,
            output_tokens: record_count as i64,
            records: record_count as u64,
            ..UsageTotals::default()
        }
    );
    // Both rotating readers have gone. Only the two still-pinned descriptors
    // and the new current descriptor should survive another publication.
    journal.append_record(record("after-merge", /*at*/ 6, /*input*/ 1))?;
    let latest = UsagePublisher::open_at(&root)?.publish_batch(limits())?;
    assert_eq!(sweep.reclaim()?.files_removed, 1);
    assert!(!orphan.exists());
    assert_eq!(UsageReader::open_at(&root)?.manifest(), &latest);
    assert_eq!(
        crate::review_projection::load_review_projection_shared(&root, &latest)?
            .expect("latest projection after reclamation")
            .watermark
            .sequence,
        latest.watermark
    );
    assert_eq!(
        projection_slots(&root.join("segments"))?,
        BTreeSet::from([
            first.review_projection_file.expect("oldest slot"),
            reader
                .manifest()
                .review_projection_file
                .clone()
                .expect("merged slot"),
            latest.review_projection_file.expect("current slot"),
        ])
    );
    let original =
        crate::review_projection::load_review_projection_shared(&root, oldest.manifest())?
            .expect("lazy access to the first generation");
    assert_eq!(original.watermark.sequence, 1);
    assert_eq!(
        oldest.totals(TimeRange::all(), &UsageFilter::default())?,
        first.snapshot_totals
    );
    Ok(())
}

#[test]
#[ignore = "requires CODEX_USAGE_DIAGNOSTIC_ROOT pointing at a private usage-v2 copy"]
fn private_usage_v2_publish_batch_diagnostic() {
    let source = env::var_os("CODEX_USAGE_DIAGNOSTIC_ROOT")
        .map(PathBuf::from)
        .expect("CODEX_USAGE_DIAGNOSTIC_ROOT");
    let home = tempdir().expect("diagnostic home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    copy_private_tree(&source, &root).expect("copy private usage-v2 tree");
    let max_bytes = env::var("CODEX_USAGE_DIAGNOSTIC_MAX_BYTES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(16 * 1024 * 1024);
    let max_entries = env::var("CODEX_USAGE_DIAGNOSTIC_MAX_ENTRIES")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(16_384);
    let target = UsageJournal::new(root.join("events.jsonl"))
        .checkpoint()
        .expect("diagnostic target checkpoint")
        .sequence;
    let started = Instant::now();
    let first = UsagePublisher::open_at(&root)
        .expect("diagnostic publisher")
        .publish_batch(JournalReadLimits {
            max_bytes,
            max_entries,
        });
    if let Err(error) = &first {
        eprintln!(
            "usage-diagnostic {}",
            serde_json::json!({
                "result": "initial-error",
                "elapsedMs": started.elapsed().as_millis(),
                "error": error.to_string(),
                "debug": format!("{error:?}"),
                "targetSequence": target,
            })
        );
    }
    let _runtime = crate::UsagePublisherRuntime::start(home.path()).expect("diagnostic runtime");
    let deadline = Instant::now() + std::time::Duration::from_secs(300);
    loop {
        let manifest = ManifestStore::new(root.join("manifest.json"))
            .load()
            .expect("diagnostic manifest");
        if manifest.watermark >= target {
            eprintln!(
                "usage-diagnostic {}",
                serde_json::json!({
                    "result": "caught-up",
                    "elapsedMs": started.elapsed().as_millis(),
                    "watermark": manifest.watermark,
                    "targetSequence": target,
                    "snapshotGeneration": manifest.snapshot_generation,
                })
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "private usage-v2 runtime did not catch up from watermark {} to {target}",
            manifest.watermark
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

#[test]
fn projection_pressure_keeps_the_pinned_snapshot_and_resumes_from_the_journal() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut publisher = UsagePublisher::open_at(root)?;
    journal.append_record(record("first", /*at*/ 1, /*input*/ 2))?;
    let first = publisher.publish_batch(limits())?;
    let pinned = UsageReader::open_at(root)?;
    let snapshot = crate::review_projection::load_review_projection(root, &first)?;
    let segments = root.join("segments");
    // Keep an independent read lock on a sparse descriptor that fills the
    // retired byte budget. An unpinned orphan must not block publication.
    let name = "review-projection-slot-63.json";
    let orphan = segments.join(name);
    fs::File::create_new(&orphan)?.set_len(1 << 30)?;
    let pressure = crate::projection_storage::pin(root, name)?.expect("pinned large slot");
    journal.append_record(record("second", /*at*/ 2, /*input*/ 3))?;
    let inventory = || {
        fs::read_dir(&segments)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect::<BTreeSet<_>>()
    };
    let before = inventory();
    for _ in 0..2 {
        let mut restarted = UsagePublisher::open_at(root)?;
        assert!(matches!(restarted.publish_batch(limits()),
            Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull));
    }
    assert_eq!(inventory(), before);
    assert_eq!(
        ManifestStore::new(root.join("manifest.json")).load()?,
        first
    );
    assert_eq!(
        crate::review_projection::load_review_projection(root, pinned.manifest())?,
        snapshot
    );
    assert_eq!(
        pinned
            .totals(TimeRange::all(), &UsageFilter::default())?
            .input_tokens,
        2
    );
    let total = UsageReader::open_at(root)?.totals(TimeRange::all(), &UsageFilter::default())?;
    assert_eq!((total.records, total.input_tokens), (2, 5));
    drop(pressure);
    let current = UsagePublisher::open_at(root)?.publish_batch(limits())?;
    assert!(!orphan.exists());
    assert_eq!(
        crate::review_projection::load_review_projection(root, pinned.manifest())?,
        snapshot
    );
    assert_eq!(current.watermark, journal.checkpoint()?.sequence);
    assert_eq!(current.snapshot_totals, total);
    assert_eq!(publisher.publish_batch(limits())?, current);
    Ok(())
}

#[test]
fn headline_import_does_not_pin_obsolete_descriptors_during_concurrent_publication() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal.append_record(record("first", /*at*/ 1, /*input*/ 1))?;
    let first = UsagePublisher::open_at(root)?.publish_batch(limits())?;
    let mut headline = crate::UsageHeadlinePublisher::open_at(root)?.expect("pending import");
    let reader = UsageReader::open_at(root)?;
    let old = crate::review_projection::load_review_projection(root, &first)?;
    let segments = root.join("segments");
    let publish_pair = || -> Result<()> {
        std::thread::scope(|scope| {
            let publish = || {
                UsagePublisher::open_at(root)?.publish_batch(JournalReadLimits {
                    max_entries: 1,
                    ..limits()
                })
            };
            let one = scope.spawn(publish);
            let two = scope.spawn(publish);
            one.join().expect("first publisher")?;
            two.join().expect("second publisher")?;
            Ok(())
        })
    };
    for i in 2..=3 {
        journal.append_record(record(&format!("record-{i}"), i, /*input*/ 1))?;
    }
    publish_pair()?;
    assert_eq!(projection_slots(&segments)?.len(), 3);
    assert_eq!(
        crate::review_projection::load_review_projection(root, reader.manifest())?,
        old
    );
    drop(reader);
    for i in 4..=5 {
        journal.append_record(record(&format!("record-{i}"), i, /*input*/ 1))?;
    }
    publish_pair()?;
    assert_eq!(projection_slots(&segments)?.len(), 2);
    assert_eq!(
        crate::reclamation::reclaim(root)?,
        crate::reclamation::Reclamation::default()
    );
    assert!(segments.join(&first.segment_files[0]).exists());
    while !headline.step()? {}
    let latest = UsageReader::open_at(root)?;
    assert_eq!(latest.manifest().watermark, 5);
    assert_eq!(
        latest
            .totals(TimeRange::all(), &UsageFilter::default())?
            .records,
        5
    );
    Ok(())
}

#[test]
#[ignore = "requires CODEX_USAGE_SMALL_VOLUME on a disposable filesystem smaller than the reserve"]
fn constrained_volume_defers_projection_but_preserves_capture_through_restart() -> Result<()> {
    use crate::GlobalReviewPublication;
    use crate::GlobalReviewPublisher;
    use crate::GlobalReviewReader;
    use crate::global_review::PUBLICATION;

    let dir = tempfile::tempdir_in(env::var_os("CODEX_USAGE_SMALL_VOLUME").expect("small volume"))?;
    let root = dir.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal.append_record(record("captured", /*at*/ 1, /*input*/ 3))?;
    let saved = journal.checkpoint()?;
    let mut publisher = UsagePublisher::open_at(root)?;
    assert!(matches!(publisher.publish_batch(limits()),
        Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull));
    assert_eq!(fs::read_dir(root.join("segments"))?.count(), 0);
    assert!(!root.join("manifest.json").exists());
    drop(publisher);
    assert_eq!(UsageJournal::new(journal.path()).checkpoint()?, saved);
    let overlay = UsageReader::open_at(root)?.totals(TimeRange::all(), &UsageFilter::default())?;
    assert_eq!((overlay.records, overlay.input_tokens), (1, 3));
    let recovered = tempdir()?;
    fs::copy(journal.path(), recovered.path().join("events.jsonl"))?;
    let published = UsagePublisher::open_at(recovered.path())?.publish_batch(limits())?;
    assert_eq!(published.snapshot_totals, overlay);
    assert_eq!(published.watermark, saved.sequence);

    // Move a completed snapshot to the constrained mount. A failed refresh
    // must release abandoned private work and preserve the readable prefix.
    assert_eq!(
        GlobalReviewPublisher::open_at(recovered.path())?
            .expect("first global review")
            .publish()?,
        GlobalReviewPublication::Published
    );
    let constrained = tempfile::tempdir_in(root)?;
    let small = constrained.path();
    copy_private_tree(recovered.path(), small)?;
    let previous = fs::read(small.join(PUBLICATION))?;
    let orphan = small.join("global-review-work-interrupted");
    fs::create_dir(&orphan)?;
    fs::write(orphan.join("report.duckdb"), b"abandoned")?;
    let journal = UsageJournal::new(small.join("events.jsonl"));
    journal.append_record(record("during-pressure", /*at*/ 2, /*input*/ 5))?;
    let captured = journal.checkpoint()?;
    assert!(matches!(GlobalReviewPublisher::open_at(small),
        Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull));
    for entry in fs::read_dir(small)? {
        assert!(
            !entry?
                .file_name()
                .to_string_lossy()
                .starts_with("global-review-work-")
        );
    }
    assert_eq!(fs::read(small.join(PUBLICATION))?, previous);
    assert_eq!(UsageJournal::new(journal.path()).checkpoint()?, captured);
    let stale = GlobalReviewReader::open_at(small)?.expect("last good snapshot");
    assert_eq!(
        (
            stale.snapshot().included_journal_watermark,
            stale.snapshot().pending_entries
        ),
        (saved.sequence, 1)
    );

    let retry = tempdir()?;
    copy_private_tree(small, retry.path())?;
    assert_eq!(
        GlobalReviewPublisher::open_at(retry.path())?
            .expect("retry with available space")
            .publish()?,
        GlobalReviewPublication::Published
    );
    let current = GlobalReviewReader::open_at(retry.path())?.expect("recovered global review");
    assert_eq!(
        (
            current.snapshot().included_journal_watermark,
            current.snapshot().pending_entries
        ),
        (captured.sequence, 0)
    );
    assert_eq!(
        current.report(),
        &UsageReader::open_at(retry.path())?
            .performance_review(TimeRange::all(), &UsageFilter::default())?
    );
    Ok(())
}
