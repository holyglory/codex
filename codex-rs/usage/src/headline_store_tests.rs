use pretty_assertions::assert_eq;
use tempfile::tempdir;

use super::Publication;
use super::UsageHeadlinePublisher;
use super::new_failure;
use crate::JournalReadLimits;
use crate::StorageError;
use crate::UsageHeadlineReader;
use crate::UsageJournal;
use crate::UsagePublisher;
use crate::UsageRecord;

#[test]
fn retry_warnings_only_emit_fixed_labels_on_failure_changes_or_after_recovery() {
    let mut previous = None;
    let memory = || {
        Err(StorageError::Columnar(
            "headline export: Out of Memory Error: private fixture text".into(),
        ))
    };
    let warning = Some(("export", "memory_limit"));
    assert_eq!(new_failure(&mut previous, memory()), warning);
    assert_eq!(new_failure(&mut previous, memory()), None);
    assert_eq!(new_failure(&mut previous, Ok(Publication::Skipped)), None);
    assert_eq!(new_failure(&mut previous, memory()), None);
    let spill = Err(StorageError::Columnar(
        "headline export: Out of Memory Error: max_temp_directory_size".into(),
    ));
    assert_eq!(
        new_failure(&mut previous, spill),
        Some(("export", "spill_limit"))
    );
    let untrusted = Err(StorageError::Columnar(
        "headline private text: fixture".into(),
    ));
    assert_eq!(
        new_failure(&mut previous, untrusted),
        Some(("database", "database"))
    );
    assert_eq!(new_failure(&mut previous, memory()), warning);
    assert_eq!(new_failure(&mut previous, Ok(Publication::Published)), None);
    assert_eq!(new_failure(&mut previous, memory()), warning);
}

#[test]
fn interrupted_writer_releases_lock_with_duplicated_descriptor() {
    let home = tempdir().expect("home");
    let root = home.path().join(crate::USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let file_count = super::FILE_BATCH + 1;
    let records = (0..file_count)
        .map(|index| {
            let at = index as i64 * crate::HOUR_SECONDS * 1_000 + 1_000;
            let mut record = UsageRecord::new_millis(
                format!("observation-{index}"),
                at,
                /*input_tokens*/ 11,
                /*output_tokens*/ 3,
            );
            record.event = Some("token_observation".into());
            record.provider_total_tokens = Some(14);
            crate::JournalPayload::Record(record)
        })
        .collect();
    journal.append_batch(records).expect("capture records");
    let checkpoint = journal.checkpoint().expect("captured frontier");
    UsagePublisher::open_at(&root)
        .expect("canonical publisher")
        .publish_batch(JournalReadLimits {
            max_bytes: 1024 * 1024,
            max_entries: file_count,
        })
        .expect("publish captured record");

    let mut interrupted = UsageHeadlinePublisher::open_at(&root)
        .expect("writer")
        .expect("unpublished prefix");
    assert!(!interrupted.step().expect("commit first import"));
    assert_eq!(interrupted.imported_files(), super::FILE_BATCH);
    // Exercise a second import on the same connection before interruption.
    assert!(!interrupted.step().expect("commit next import"));
    assert_eq!(interrupted.imported_files(), file_count);
    // A duplicate shares the kernel lock just like a descriptor temporarily
    // inherited by a child process before it execs.
    let duplicate = interrupted
        ._writer
        .file
        .try_clone()
        .expect("duplicate writer descriptor");
    assert!(
        UsageHeadlinePublisher::open_at(&root)
            .expect("check for competing writer")
            .is_none()
    );
    drop(interrupted);

    let mut restarted = UsageHeadlinePublisher::open_at(&root)
        .expect("restart writer")
        .expect("released writer lock while a duplicate descriptor remains open");
    assert!(restarted.step().expect("publish committed import"));
    assert_eq!(restarted.imported_files(), 0);
    let reader = UsageHeadlineReader::open_at(&root)
        .expect("headline reader")
        .expect("completed publication");
    assert_eq!(reader.snapshot().source_watermark, checkpoint);
    let totals = reader
        .totals(crate::TimeRange::all(), &crate::UsageFilter::default())
        .expect("published totals")
        .expect("complete coverage");
    assert_eq!(
        (totals.token_observations, totals.provider_total_tokens),
        (file_count as u64, Some(14 * file_count as u64))
    );
    drop(duplicate);
}
