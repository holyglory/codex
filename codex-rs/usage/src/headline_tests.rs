use std::path::Path;

use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::*;
use crate::JournalReadLimits;
use crate::ParquetSegmentCodec;
use crate::RetentionPolicy;
use crate::SegmentCodec;
use crate::UsageCorrection;
use crate::UsageHeadlinePublisher;
use crate::UsageManifest;
use crate::UsagePublisher;
use crate::UsageRecord;
use crate::UsageSegment;

fn limits() -> JournalReadLimits {
    JournalReadLimits {
        max_bytes: 1024 * 1024,
        max_entries: 128,
    }
}

fn observation(id: &str, at_ms: i64, provider_total: Option<u64>) -> UsageRecord {
    let mut record = UsageRecord::new_millis(
        id, at_ms, /*input_tokens*/ 11, /*output_tokens*/ 3,
    )
    .with_repository("repo")
    .with_account("account")
    .with_thread("parent");
    record.event = Some("token_observation".into());
    record.provider_total_tokens = provider_total;
    record.cached_input_tokens = 4;
    record.reasoning_output_tokens = 2;
    record.cache_write_input_tokens = Some(5);
    record
}

fn publish(root: &Path) -> crate::UsageManifest {
    UsagePublisher::open_at(root)
        .expect("canonical publisher")
        .publish_batch(limits())
        .expect("canonical prefix")
}

fn index(root: &Path) -> usize {
    let mut builder = UsageHeadlinePublisher::open_at(root)
        .expect("headline writer")
        .expect("new prefix");
    while !builder.step().expect("bounded headline step") {}
    builder.imported_files()
}

fn copy_fixture(source: &Path, destination: &Path) {
    std::fs::create_dir_all(destination).expect("copy directory");
    for entry in std::fs::read_dir(source).expect("fixture files") {
        let entry = entry.expect("fixture entry");
        let target = destination.join(entry.file_name());
        if entry.file_type().expect("fixture type").is_dir() {
            copy_fixture(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).expect("copy immutable fixture");
        }
    }
}

#[test]
fn published_tokens_preserve_provider_unknowns_signed_corrections_and_exact_milliseconds() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let mut first = observation("first", /*at_ms*/ 1_000, Some(9_007_199_254_740_993));
    first.cache_write_input_tokens = Some(9_007_199_254_740_995);
    first.worktree_key = Some("checkout-a".into());
    journal.append_record(first.clone()).expect("capture");
    let mut child = observation("child", /*at_ms*/ 1_001, None);
    child.thread_id = Some("child".into());
    child.parent_thread_id = Some("parent".into());
    child.input_tokens = 7;
    child.output_tokens = 2;
    child.cache_write_input_tokens = None;
    journal.append_record(child).expect("child capture");
    journal.append_record(first).expect("duplicate replay");
    journal
        .append_record(observation("upper-bound", /*at_ms*/ 1_002, Some(1000)))
        .expect("boundary capture");
    journal
        .append_correction(UsageCorrection::new(
            "adjust",
            "first",
            /*observed_at*/ 4,
            /*input_tokens_delta*/ -20,
            /*output_tokens_delta*/ 0,
            "signed correction",
        ))
        .expect("correction");
    let manifest = publish(&root);
    assert_eq!(index(&root), 2);
    let reader = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("publication");
    let filter = UsageFilter::default()
        .for_repository("repo")
        .for_account("account");
    let partial = reader
        .report(
            TimeRange::from_millis(0, 1_002).expect("partial hour"),
            &filter,
        )
        .expect("headline")
        .expect("exact window");
    assert_eq!(partial.totals.input_tokens, -2);
    for (keys, tokens, unknowns) in [(None, -9, 0), (Some(Default::default()), 7, 1)] {
        let selection = UsageFilter {
            include_unassigned: Some(keys.is_some()),
            worktree_keys: keys,
            ..filter.clone()
        };
        let totals = reader
            .totals(TimeRange::from_millis(0, 1_002).expect("range"), &selection)
            .expect("checkout totals")
            .expect("exact window");
        assert_eq!(
            (totals.input_tokens, totals.provider_total_unknowns),
            (tokens, unknowns)
        );
    }
    assert_eq!(
        partial.provider_token_hours,
        Some(vec![UsageHeadlineHour {
            start_ms: 0,
            measured_tokens: 9_007_199_254_740_993,
            observation_count: 2,
            unknown_observations: 1,
        }])
    );
    let bounded = reader
        .report(
            TimeRange::from_millis(0, 112 * 86_400_000).expect("16 weeks"),
            &filter,
        )
        .expect("bounded report")
        .expect("exact");
    assert_eq!(bounded.provider_token_hours.as_ref().map(Vec::len), Some(1));
    for (end, expected) in [(0, None), (1, Some(Vec::<UsageHeadlineHour>::new()))] {
        let report = reader
            .report(
                TimeRange::from_millis(0, end).expect("empty range"),
                &filter,
            )
            .expect("empty selection")
            .expect("exact");
        assert_eq!(report.provider_token_hours, expected);
    }
    for range in [
        TimeRange::from_millis(0, 112 * 86_400_000 + 1).expect("over 16 weeks"),
        TimeRange::all(),
    ] {
        let report = reader
            .report(range, &filter)
            .expect("totals")
            .expect("exact");
        assert_eq!(report.totals, bounded.totals);
        assert_eq!(report.provider_token_hours, None);
    }
    assert_eq!(
        reader
            .totals(
                TimeRange::from_millis(1_000, 1_002).expect("range"),
                &filter
            )
            .expect("headline"),
        Some(UsageHeadlineTotals {
            input_tokens: -2,
            cached_input_tokens: 8,
            output_tokens: 5,
            reasoning_output_tokens: 4,
            token_observations: 2,
            known_provider_total_tokens: 9_007_199_254_740_993,
            provider_total_unknowns: 1,
            known_cache_write_input_tokens: 9_007_199_254_740_995,
            cache_write_unknowns: 1,
            missing_observations: 0,
            provider_total_tokens: None,
            cache_write_input_tokens: None,
        })
    );
    assert_eq!(
        reader
            .totals(
                TimeRange::from_millis(1_000, 1_001).expect("range"),
                &filter
            )
            .expect("boundary"),
        Some(UsageHeadlineTotals {
            input_tokens: -9,
            cached_input_tokens: 4,
            output_tokens: 3,
            reasoning_output_tokens: 2,
            token_observations: 1,
            known_provider_total_tokens: 9_007_199_254_740_993,
            provider_total_unknowns: 0,
            known_cache_write_input_tokens: 9_007_199_254_740_995,
            cache_write_unknowns: 0,
            missing_observations: 0,
            provider_total_tokens: Some(9_007_199_254_740_993),
            cache_write_input_tokens: Some(9_007_199_254_740_995),
        })
    );
    assert_eq!(
        reader.snapshot().source_watermark.sequence,
        manifest.watermark
    );
    assert_eq!(reader.snapshot().pending_entries, 0);
    journal
        .append_record(observation("pending", /*at_ms*/ 1_001, Some(600)))
        .expect("unpublished capture");
    // The headline must remain usable when rich metadata is unavailable.
    std::fs::rename(root.join("manifest.json"), root.join("cold-manifest.json"))
        .expect("hide rich metadata");
    let later = UsageHeadlineReader::open_at(&root)
        .expect("small reader")
        .expect("existing headline");
    assert_eq!(
        (
            later.snapshot().source_watermark.sequence,
            later.snapshot().pending_entries,
            later.snapshot().freshness
        ),
        (manifest.watermark, 1, Freshness::Stale)
    );
    assert_eq!(
        later
            .totals(TimeRange::all(), &filter)
            .expect("published only"),
        reader
            .totals(TimeRange::all(), &filter)
            .expect("same publication")
    );
}

#[test]
fn incremental_reconciliation_survives_interruption_and_preserves_pinned_publication() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(observation("one", /*at_ms*/ 1_000, Some(97)))
        .expect("capture");
    publish(&root);
    assert_eq!(index(&root), 1);
    let old = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("old publication");
    let old_id = old.snapshot().snapshot_id.clone();
    // Reopen a writer from before checkout capture. Its indexed rows have
    // no checkout evidence and need no raw-file reload.
    inventory_connection(&root)
        .execute_batch(
            "ALTER TABLE observations DROP COLUMN worktree_key;
         ALTER TABLE rollups DROP COLUMN worktree_key;",
        )
        .expect("historical writer schema");
    let mut second = observation("two", /*at_ms*/ 1_001, Some(101));
    second.worktree_key = Some("checkout-b".into());
    journal.append_record(second).expect("capture");
    let updated = publish(&root);
    let store = crate::ManifestStore::new(root.join("manifest.json"));
    // Validate even previously indexed names before retiring any files.
    for rejected in [
        updated.segment_files[0].clone(),
        "../outside.parquet".into(),
    ] {
        let mut malformed = updated.clone();
        malformed.correction_files.push(rejected);
        store.save(&malformed).expect("malformed fixture");
        assert!(matches!(
            UsageHeadlinePublisher::open_at(&root),
            Err(StorageError::InvalidData(_))
        ));
    }
    {
        // The new observation and the missing correction share one batch.
        // A failed read must roll both back and keep the old descriptor.
        let mut unavailable = updated.clone();
        unavailable.correction_files.push("missing.parquet".into());
        store.save(&unavailable).expect("unavailable correction");
        let mut failed = UsageHeadlinePublisher::open_at(&root)
            .expect("writer")
            .expect("pending files");
        assert!(failed.step().is_err());
        assert_eq!(failed.imported_files(), 0);
    }
    store.save(&updated).expect("restore complete prefix");
    {
        let mut interrupted = UsageHeadlinePublisher::open_at(&root)
            .expect("writer")
            .expect("new source");
        assert!(!interrupted.step().expect("commit one bounded import"));
        assert_eq!(interrupted.imported_files(), 1);
        assert!(
            UsageHeadlinePublisher::open_at(&root)
                .expect("exclusive writer")
                .is_none()
        );
    }
    assert_eq!(
        UsageHeadlineReader::open_at(&root)
            .expect("reader")
            .expect("old snapshot until install")
            .snapshot()
            .snapshot_id,
        old_id
    );
    // Restart reuses the already committed new file; the older file is never decoded again.
    assert_eq!(index(&root), 0);
    let current = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("new publication");
    assert_ne!(current.snapshot().snapshot_id, old_id);
    for snapshot in [old.snapshot(), current.snapshot()] {
        let parts = snapshot.snapshot_id.split('-').collect::<Vec<_>>();
        assert_eq!(parts.len(), 3);
        assert_eq!(
            parts[..2],
            [
                format!("g{}", snapshot.source_snapshot_generation),
                format!("w{}", snapshot.source_watermark.sequence)
            ]
        );
        assert!(parts[2].parse::<u128>().is_ok());
    }
    let filter = UsageFilter::default().for_thread("parent");
    for (include_unassigned, expected) in [(false, 101), (true, 97)] {
        let selection = UsageFilter {
            worktree_keys: include_unassigned.then(Default::default),
            include_unassigned: Some(include_unassigned),
            ..filter.clone()
        };
        assert_eq!(
            current
                .totals(TimeRange::all(), &selection)
                .expect("checkout totals")
                .expect("exact")
                .provider_total_tokens,
            Some(expected)
        );
    }
    assert_eq!(
        old.totals(TimeRange::all(), &filter)
            .expect("old exact tokens")
            .expect("exact")
            .provider_total_tokens,
        Some(97)
    );
    assert_eq!(
        current
            .totals(TimeRange::all(), &filter)
            .expect("new exact tokens")
            .expect("exact")
            .provider_total_tokens,
        Some(198)
    );
    crate::reclamation::reclaim(&root).expect("raw reclamation remains independent");
    assert!(
        root.join("headline-segments")
            .join(format!("headline-{old_id}.parquet"))
            .exists()
    );
    drop(old);
    drop(current);
    assert!(
        UsageHeadlinePublisher::open_at(&root)
            .expect("reclaim released publication")
            .is_none()
    );
    assert!(
        !root
            .join("headline-segments")
            .join(format!("headline-{old_id}.parquet"))
            .exists()
    );
    codex_private_storage::verify_private_file(&root.join("headline-writer.duckdb"))
        .expect("private retained writer");
    codex_private_storage::verify_private_file(&root.join("headline.json"))
        .expect("private small descriptor");
}

#[test]
fn retired_aggregate_boundaries_and_expired_corrections_are_explicit() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(observation("one", /*at_ms*/ 1_000, Some(97)))
        .expect("capture");
    journal
        .append_record(observation("two", /*at_ms*/ 2_000, Some(101)))
        .expect("capture");
    for (id, at_ms) in [("lifecycle-before", 500), ("lifecycle-after", 2_500)] {
        journal
            .append_record(
                UsageRecord::new_millis(
                    id, at_ms, /*input_tokens*/ 0, /*output_tokens*/ 0,
                )
                .with_repository("repo")
                .with_account("account")
                .with_thread("parent"),
            )
            .expect("unrelated lifecycle coverage");
    }
    publish(&root);
    assert_eq!(index(&root), 1);
    let now = 12 * 86_400_000;
    assert!(
        crate::token_rollup::compact_one(&root, RetentionPolicy::default(), now)
            .expect("retire raw detail")
    );
    assert_eq!(index(&root), 1);
    let reader = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("retained projection");
    let filter = UsageFilter::default().for_repository("repo");
    assert_eq!(
        reader
            .totals(
                TimeRange::from_millis(/*start_ms*/ 1_500, /*end_ms*/ 1_500)
                    .expect("empty range inside aggregate"),
                &filter
            )
            .expect("exact empty selection"),
        reader
            .totals(
                TimeRange::from_millis(/*start_ms*/ 3_000, /*end_ms*/ 3_001)
                    .expect("empty selection outside aggregate"),
                &filter
            )
            .expect("no selected observations")
    );
    assert_eq!(
        reader
            .totals(
                TimeRange::from_millis(1_000, 2_001).expect("range"),
                &filter
            )
            .expect("whole aggregate")
            .expect("exact")
            .provider_total_tokens,
        Some(198)
    );
    assert_eq!(
        reader
            .totals(
                TimeRange::from_millis(1_500, 2_001).expect("range"),
                &filter
            )
            .expect("bisected aggregate"),
        None
    );
    drop(reader);
    journal
        .append_correction(UsageCorrection::new(
            "too-late",
            "one",
            now / 1000,
            /*input_tokens_delta*/ -2,
            /*output_tokens_delta*/ 0,
            "target retired",
        ))
        .expect("late correction");
    publish(&root);
    assert_eq!(index(&root), 1);
    let reader = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("correction coverage");
    assert_eq!(reader.snapshot().unapplied_retention_corrections, 1);
    assert_eq!(
        reader
            .totals(TimeRange::all(), &filter)
            .expect("retained values")
            .expect("exact")
            .input_tokens,
        22
    );
    let same_hour = reader
        .report(TimeRange::from_millis(0, 3_000).expect("hour"), &filter)
        .expect("retained range")
        .expect("exact");
    assert_eq!(
        same_hour.provider_token_hours,
        Some(vec![UsageHeadlineHour {
            start_ms: 0,
            measured_tokens: 198,
            observation_count: 2,
            unknown_observations: 0,
        }])
    );
    drop(reader);
    journal
        .append_record(observation("later", now + 1_000, Some(17)))
        .expect("later observation");
    publish(&root);
    let policy = RetentionPolicy::default();
    assert!(crate::token_rollup::compact_one(&root, policy, now * 2).expect("retire later detail"));
    assert!(
        crate::rollup_compaction::compact_one(
            &root,
            policy,
            now * 2,
            crate::rollup_compaction::MergeMode::Available,
        )
        .expect("merge inactive lifetime buckets")
    );
    assert_eq!(index(&root), 1);
    let lifetime = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("new publication")
        .report(
            TimeRange::from_millis(0, now + 2_000).expect("whole lifetime"),
            &filter,
        )
        .expect("merged range")
        .expect("whole aggregate is exact");
    assert_eq!(lifetime.totals.provider_total_tokens, Some(215));
    assert_eq!(lifetime.provider_token_hours, None);
}

#[test]
fn bootstrap_commits_bounded_batches_and_resumes_without_redecoding() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    crate::storage_file::ensure_usage_directory(&root).expect("owned directory");
    let mut manifest = UsageManifest::default();
    for index in 0..65 {
        let file = format!("segment-{index}.parquet");
        let segment = UsageSegment::new(
            /*segment_hour*/ 0,
            vec![observation(
                &format!("record-{index}"),
                /*at_ms*/ 1_000,
                Some(1),
            )],
        )
        .expect("segment");
        std::fs::write(
            root.join("segments").join(&file),
            ParquetSegmentCodec.encode(&segment).expect("encode"),
        )
        .expect("immutable fixture");
        manifest.segment_files.push(file);
    }
    manifest.mark_snapshot(/*watermark*/ 0, Freshness::Fresh);
    crate::ManifestStore::new(root.join("manifest.json"))
        .save(&manifest)
        .expect("source snapshot");
    {
        let mut builder = UsageHeadlinePublisher::open_at(&root)
            .expect("writer")
            .expect("bootstrap");
        assert!(!builder.step().expect("one batch"));
        assert_eq!(builder.imported_files(), 64);
        assert!(
            UsageHeadlineReader::open_at(&root)
                .expect("reader")
                .is_none()
        );
    }
    assert_eq!(index(&root), 1);
    let reader = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("complete publication");
    assert_eq!(
        reader
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("tokens")
            .expect("exact")
            .provider_total_tokens,
        Some(65)
    );
    check_small_inventory_appends(&root, manifest, &reader);
}

fn inventory_connection(root: &Path) -> duckdb::Connection {
    let config = duckdb::Config::default()
        .enable_autoload_extension(/*enabled*/ false)
        .expect("no downloads")
        .threads(/*thread_num*/ 1)
        .expect("one writer")
        .max_memory("128MB")
        .expect("memory limit")
        .with("max_temp_directory_size", "256MB")
        .expect("spill limit");
    duckdb::Connection::open_with_flags(root.join("headline-writer.duckdb"), config)
        .expect("open existing private index")
}

fn inventory_layout(root: &Path, expected: u64) -> (u64, u64) {
    let connection = inventory_connection(root);
    let (groups, slots, live, primary_key): (u64, u64, u64, bool) = connection
        .query_row(
            "SELECT count(DISTINCT row_group_id), sum(\"count\")::UBIGINT, \
                (SELECT count(*) FROM files), \
                (SELECT pk FROM pragma_table_info('files') WHERE name='file') \
             FROM pragma_storage_info('files') WHERE column_name='file' AND segment_type='VARCHAR'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .expect("inventory layout");
    assert!(primary_key);
    assert_eq!(live, expected);
    (groups, slots)
}

fn check_small_inventory_appends(
    root: &Path,
    mut manifest: UsageManifest,
    pinned: &UsageHeadlineReader,
) {
    // Reproduce many small publications without decoding the segments again.
    // Each writer reopens the checkpointed table. All keys are still live.
    for (batch, names) in manifest.segment_files.chunks(2).enumerate() {
        let connection = inventory_connection(root);
        if batch == 0 {
            connection
                .execute_batch(
                    "CREATE OR REPLACE TABLE files(file VARCHAR PRIMARY KEY, kind VARCHAR)",
                )
                .expect("empty legacy inventory");
        }
        let mut files = connection.appender("files").expect("inventory appender");
        for name in names {
            files
                .append_row([name.as_str(), "observations"])
                .expect("index live file");
        }
        files.flush().expect("commit small batch");
        drop(files);
        connection.execute_batch("CHECKPOINT").expect("checkpoint");
    }
    let (fragmented, slots) = inventory_layout(root, 65);
    assert_eq!(slots, 65);
    assert!(fragmented >= 32, "many tiny groups without deleted rows");

    let append = |manifest: &mut UsageManifest, id: &str, value| {
        let file = format!("segment-{id}.parquet");
        let segment = UsageSegment::new(
            /*segment_hour*/ 0,
            vec![observation(id, /*at_ms*/ 1_000, Some(value))],
        )
        .expect("segment");
        std::fs::write(
            root.join("segments").join(&file),
            ParquetSegmentCodec.encode(&segment).expect("encode"),
        )
        .expect("immutable fixture");
        manifest.segment_files.push(file);
        manifest.mark_snapshot(/*watermark*/ 0, Freshness::Fresh);
        crate::ManifestStore::new(root.join("manifest.json"))
            .save(manifest)
            .expect("publish source");
    };
    // Retire one real observation. Interrupt after importing its replacement
    // but before installing a new immutable headline.
    manifest.segment_files.remove(0);
    append(&mut manifest, "replacement", 29);
    {
        let mut builder = UsageHeadlinePublisher::open_at(root)
            .expect("reconcile fragmented inventory")
            .expect("one replacement");
        assert!(!builder.step().expect("commit replacement"));
        assert_eq!(builder.imported_files(), 1);
    }
    assert_eq!(
        UsageHeadlineReader::open_at(root)
            .expect("reader")
            .expect("old publication until restart")
            .snapshot()
            .snapshot_id,
        pinned.snapshot().snapshot_id
    );
    assert_eq!(index(root), 0);
    let resumed = UsageHeadlineReader::open_at(root)
        .expect("reader")
        .expect("resumed publication");
    let (compacted, _) = inventory_layout(root, 65);
    append(&mut manifest, "follow-up", 7);
    assert_eq!(index(root), 1);
    let latest = UsageHeadlineReader::open_at(root)
        .expect("reader")
        .expect("ordinary append");
    let filter = UsageFilter::default().for_repository("repo");
    for (reader, count, total) in [(pinned, 65, 65), (&resumed, 65, 93), (&latest, 66, 100)] {
        let totals = reader
            .totals(TimeRange::all(), &filter)
            .expect("tokens")
            .expect("exact");
        assert_eq!(totals.token_observations, count);
        assert_eq!(totals.provider_total_tokens, Some(total));
    }
    let (appended, _) = inventory_layout(root, 66);
    assert!(
        compacted <= 2,
        "fragmented inventory still has {compacted} groups after publication"
    );
    assert_eq!(appended, compacted + 1, "healthy inventory was rebuilt");
}

#[test]
#[ignore = "10M-fact headline catch-up; requires governed scratch storage"]
fn large_headline_index_reuses_files_and_replaces_only_changed_observations() {
    const FILE_COUNT: u64 = 320_000;
    const TOKENS_PER_FILE: u64 = 3;
    const BATCH: u64 = 64;
    let home = tempdir().expect("home");
    // Include a realistic private replay prefix. Absolute paths are much
    // wider than the stable source names in the committed file inventory.
    let root = home
        .path()
        .join("isolated-usage-replay")
        .join("published-snapshot-00000000000000320000")
        .join("candidate-headline-writer")
        .join(crate::USAGE_DIRECTORY_NAME);
    crate::storage_file::ensure_usage_directory(&root).expect("owned directory");
    let store = crate::ManifestStore::new(root.join("manifest.json"));
    let mut manifest = UsageManifest {
        segment_files: vec!["retired.parquet".into(), "unchanged.parquet".into()],
        ..UsageManifest::default()
    };
    for (name, value) in [("retired", 13), ("unchanged", 19)] {
        let segment = UsageSegment::new(
            /*segment_hour*/ 0,
            vec![observation(name, /*at_ms*/ 1_000, Some(value))],
        )
        .expect("segment");
        std::fs::write(
            root.join("segments").join(format!("{name}.parquet")),
            ParquetSegmentCodec.encode(&segment).expect("encode"),
        )
        .expect("immutable fixture");
    }
    manifest.mark_snapshot(/*watermark*/ 0, Freshness::Fresh);
    store.save(&manifest).expect("initial source");
    assert_eq!(index(&root), 2);

    // Seed committed facts without creating hundreds of thousands of files.
    // The writer must reuse them and import only the new Parquet files.
    {
        let writer = inventory_connection(&root);
        let mut files = writer.appender("files").expect("indexed files");
        for generation in 0..FILE_COUNT {
            let stamp = 1_790_000_000_000_000_000 + generation * 1_000_000;
            let file = format!("segment-{generation:020}_1234567_{stamp}-1790000000.parquet");
            files
                .append_row([file.as_str(), "observations"])
                .expect("seed key");
            manifest.segment_files.push(file);
            if generation % 4096 == 4095 {
                files.flush().expect("commit indexed batch");
            }
        }
        files.flush().expect("commit indexed files");
        drop(files);
        writer
            .execute_batch(
                "INSERT INTO observations(source_file,id,at_ms,event)
             SELECT 'retired.parquet','retired-' || i,1000,'tool_finished' FROM range(3938) t(i)",
            )
            .expect("seed retired facts");
        // Bounded inserts isolate the publisher's memory/spill limits from
        // setup. Only a fraction of the source rows carry token observations.
        for start in (0..FILE_COUNT + 2).step_by(4096) {
            let end = start + 4096;
            writer.execute_batch(&format!(
                "INSERT INTO observations
                 SELECT file,md5(file || slot),1790000000000 + f.rowid*32 + slot,
                    'benchmark-account-' || (f.rowid % 16),md5((f.rowid % 32768)::VARCHAR),
                    'repository-' || md5((f.rowid % 97)::VARCHAR),'benchmark-model-' || (f.rowid % 3),
                    IF(token,'token_observation','tool_finished'),IF(token,11,0),IF(token,4,0),
                    IF(token,3,0),IF(token,2,0),IF(token,97,NULL),IF(token,5,NULL),0
                 FROM files f CROSS JOIN (SELECT i slot,i < {TOKENS_PER_FILE} AS token FROM range(32) t(i)) slots
                 WHERE f.rowid >= {start} AND f.rowid < {end} AND starts_with(file,'segment-')"
            )).expect("seed token and lifecycle observations");
        }
    }
    // A one-row input lets the optimizer build the join on that tiny side.
    // Use a full batch of populated Parquet files plus one for the restart.
    // Only the replacement carries a token value, so the exact sum also
    // checks that lifecycle facts neither count as tokens nor hide unknowns.
    manifest.segment_files.swap_remove(0);
    for generation in FILE_COUNT..=FILE_COUNT + BATCH {
        let stamp = 1_790_000_000_000_000_000 + generation * 1_000_000;
        let file = format!("segment-{generation:020}_1234567_{stamp}-0.parquet");
        let mut records = (0..4096)
            .map(|row| {
                let mut record = UsageRecord::new_millis(
                    format!("lifecycle-{generation:020}-{row:08}"),
                    1_000 + row,
                    /*input_tokens*/ 0,
                    /*output_tokens*/ 0,
                )
                .with_repository("repository-00000000000000000000000000000001")
                .with_thread("00000000-0000-0000-0000-000000000001")
                .with_account("benchmark-account-01")
                .with_model("benchmark-model-1");
                record.event = Some("tool_finished".into());
                record
            })
            .collect::<Vec<_>>();
        if generation == FILE_COUNT {
            records[0] = observation("new", /*at_ms*/ 1_000, Some(29));
        }
        let segment = UsageSegment::new(/*segment_hour*/ 0, records).expect("catch-up segment");
        std::fs::write(
            root.join("segments").join(&file),
            ParquetSegmentCodec
                .encode(&segment)
                .expect("encode catch-up batch"),
        )
        .expect("write catch-up input");
        manifest.segment_files.push(file);
    }
    manifest.mark_snapshot(/*watermark*/ 0, Freshness::Fresh);
    store.save(&manifest).expect("updated source");
    drop(manifest);
    {
        let mut writer = UsageHeadlinePublisher::open_at(&root)
            .expect("reconcile committed file inventory")
            .expect("catch-up pending");
        assert!(
            !writer
                .step()
                .expect("import a full batch at the writer memory limit")
        );
        assert_eq!(writer.imported_files(), BATCH as usize);
    }
    assert_eq!(index(&root), 1);
    let reader = UsageHeadlineReader::open_at(&root)
        .expect("headline reader")
        .expect("updated publication");
    let totals = reader
        .totals(TimeRange::all(), &UsageFilter::default())
        .expect("tokens")
        .expect("exact");
    let retained = FILE_COUNT * TOKENS_PER_FILE;
    assert_eq!(
        (totals.token_observations, totals.provider_total_tokens),
        (retained + 2, Some(retained * 97 + 48))
    );
}

#[test]
fn overlapping_headline_views_allow_publication_and_reclaim_only_unpinned_files() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal
        .append_record(observation("first", /*at_ms*/ 1_000, Some(1)))
        .expect("capture");
    publish(&root);
    index(&root);
    let oldest = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("first view");
    let old_file = root.join("headline-segments").join(format!(
        "headline-{}.parquet",
        oldest.snapshot().snapshot_id
    ));
    let mut current = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("overlapping view");
    // Exceed the publication cap while keeping two overlapping views alive.
    for index_number in 1..20 {
        journal
            .append_record(observation(
                &format!("record-{index_number}"),
                /*at_ms*/ 1_000 + index_number,
                Some(1),
            ))
            .expect("new capture");
        publish(&root);
        assert_eq!(index(&root), 1);
        let next = UsageHeadlineReader::open_at(&root)
            .expect("reader")
            .expect("next view");
        drop(current);
        current = next;
        assert!(old_file.exists());
    }
    assert_eq!(
        oldest
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("old view")
            .expect("exact")
            .provider_total_tokens,
        Some(1)
    );
    assert_eq!(
        current
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("current view")
            .expect("exact")
            .provider_total_tokens,
        Some(20)
    );
    drop(oldest);
    assert!(
        UsageHeadlinePublisher::open_at(&root)
            .expect("reclaim released old view")
            .is_none()
    );
    assert!(!old_file.exists());
    assert_eq!(
        current
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("current survives cleanup")
            .expect("exact")
            .provider_total_tokens,
        Some(20)
    );
}

#[test]
fn relocated_seed_reuses_indexed_facts_and_only_imports_new_canonical_files() {
    let home = tempdir().expect("home");
    let source = home.path().join("source").join(crate::USAGE_DIRECTORY_NAME);
    UsageJournal::new(source.join("events.jsonl"))
        .append_record(observation("first", /*at_ms*/ 1_000, Some(97)))
        .expect("capture");
    publish(&source);
    assert_eq!(index(&source), 1);
    let target = home
        .path()
        .join("relocated")
        .join(crate::USAGE_DIRECTORY_NAME);
    copy_fixture(&source, &target);
    let imported = UsageHeadlinePublisher::open_at(&target)
        .expect("relocated writer")
        .map_or(0, |mut builder| {
            while !builder.step().expect("reuse relocated state") {}
            builder.imported_files()
        });
    assert_eq!(imported, 0);
    UsageJournal::new(target.join("events.jsonl"))
        .append_record(observation("second", /*at_ms*/ 1_001, Some(101)))
        .expect("new target capture");
    publish(&target);
    assert_eq!(index(&target), 1);
    let old = UsageHeadlineReader::open_at(&source)
        .expect("source reader")
        .expect("unchanged source");
    let new = UsageHeadlineReader::open_at(&target)
        .expect("target reader")
        .expect("advanced target");
    assert_eq!(
        old.totals(TimeRange::all(), &UsageFilter::default())
            .expect("source")
            .expect("exact")
            .provider_total_tokens,
        Some(97)
    );
    assert_eq!(
        new.totals(TimeRange::all(), &UsageFilter::default())
            .expect("target")
            .expect("exact")
            .provider_total_tokens,
        Some(198)
    );
}

#[test]
fn headline_malformed_derived_descriptor_rebuilds_without_reimporting_or_changing_source() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    UsageJournal::new(root.join("events.jsonl"))
        .append_record(observation("first", /*at_ms*/ 1_000, Some(97)))
        .expect("capture");
    publish(&root);
    assert_eq!(index(&root), 1);
    let pinned = UsageHeadlineReader::open_at(&root)
        .expect("reader")
        .expect("completed index");
    let expected = pinned
        .totals(TimeRange::all(), &UsageFilter::default())
        .expect("known tokens");
    let manifest = std::fs::read(root.join("manifest.json")).expect("canonical source");
    std::fs::write(root.join("headline.json"), b"{malformed").expect("damaged derived descriptor");
    assert!(UsageHeadlineReader::open_at(&root).is_err());
    assert_eq!(index(&root), 0);
    assert_eq!(
        UsageHeadlineReader::open_at(&root)
            .expect("repaired reader")
            .expect("rebuilt index")
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("repaired tokens"),
        expected
    );
    assert_eq!(
        pinned
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("old pinned tokens"),
        expected
    );
    assert_eq!(
        std::fs::read(root.join("manifest.json")).expect("canonical source unchanged"),
        manifest
    );
    let mut retired: serde_json::Value = serde_json::from_slice(
        &std::fs::read(root.join("headline.json")).expect("current descriptor"),
    )
    .expect("descriptor");
    retired["version"] = serde_json::json!(1);
    std::fs::write(
        root.join("headline.json"),
        serde_json::to_vec(&retired).expect("retired derived format"),
    )
    .expect("retired derived descriptor");
    assert!(UsageHeadlineReader::open_at(&root).is_err());
    assert_eq!(index(&root), 0);
    assert_eq!(
        UsageHeadlineReader::open_at(&root)
            .expect("current-format reader")
            .expect("republished")
            .totals(TimeRange::all(), &UsageFilter::default())
            .expect("same facts"),
        expected
    );
}
