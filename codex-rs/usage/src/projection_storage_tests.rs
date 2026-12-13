use super::*;

// This boundary is independent of the host filesystem's actual capacity.
#[test]
fn space_for_the_replacement_manifest_must_remain_after_the_descriptor_write() {
    let slot = ProjectionSlot {
        name: "unpublished".into(),
        manifest_bytes: 95_000_000,
    };
    let available = FREE_RESERVE + 95_000_000 + 94_820_000;
    slot.check_space(available, /*bytes*/ 94_820_000)
        .expect("exact fit");
    assert!(matches!(slot.check_space(available, /*bytes*/ 94_820_001),
        Err(crate::StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull));
}

fn metadata_files(root: &Path) -> Result<std::collections::BTreeMap<std::path::PathBuf, u64>> {
    let mut files = std::collections::BTreeMap::new();
    for dir in [metadata_pages::REVIEW_PAGES, metadata_pages::MANIFEST_PAGES] {
        if root.join(dir).is_dir() {
            for file in fs::read_dir(root.join(dir))? {
                let file = file?;
                files.insert(file.path(), file.metadata()?.len());
            }
        }
    }
    Ok(files)
}

#[test]
#[ignore = "requires an isolated copy-on-write usage snapshot"]
fn private_replay_keeps_reports_advancing() -> Result<()> {
    use crate::JournalReadLimits;
    use crate::UsageJournal;
    use crate::UsagePublisher;
    use crate::UsageReader;
    use crate::UsageRecord;
    use crate::review_projection::load_review_projection_shared;
    use std::time::Instant;

    let root = std::path::PathBuf::from(std::env::var_os("CODEX_USAGE_REPLAY_ROOT").unwrap());
    assert!(root.join(".private-replay").is_file());
    let oldest = UsageReader::open_at(&root)?;
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let target = journal.checkpoint()?;
    let mut before = oldest.manifest().watermark;
    let mut maintenance = crate::retention::Maintenance::default();
    let mut publisher = UsagePublisher::new(root.clone());
    let limits = JournalReadLimits {
        max_entries: 16_384,
        max_bytes: 16 * 1024 * 1024,
    };
    let started = Instant::now();
    eprintln!("Replay starting at {before}, target {}", target.sequence);
    while before < target.sequence {
        let start = Instant::now();
        match publisher.publish_batch(limits) {
            Ok(manifest) => {
                assert!(manifest.watermark > before);
                before = manifest.watermark;
                eprintln!("Replay frontier {before} in {:?}", start.elapsed());
            }
            Err(crate::StorageError::OperationIndexAtCapacity) => {
                maintenance.resume_publication(&root)?;
            }
            Err(error) => return Err(error),
        }
        assert!(started.elapsed().as_secs() < 3600);
    }
    let previous = UsageReader::open_at(&root)?;
    assert_eq!(previous.manifest().watermark, target.sequence);
    let at = previous.manifest().watermark_at_ms.saturating_add(1);
    let mut initial = metadata_files(&root)?;
    for index in 0..2 {
        journal.append_record(UsageRecord::new_millis(
            format!("isolated-replay-{index}"),
            at,
            /*input_tokens*/ 1,
            /*output_tokens*/ 1,
        ))?;
        let start = Instant::now();
        let latest = publisher.publish_batch(limits)?;
        let current = metadata_files(&root)?;
        let pages: u64 = current
            .iter()
            .filter(|(p, _)| !initial.contains_key(*p))
            .map(|(_, v)| *v)
            .sum();
        let path = segment_path(&root, latest.review_projection_file.as_deref().unwrap())?;
        let headers = path.metadata()?.len() + root.join("manifest.json").metadata()?.len();
        eprintln!(
            "Single-event update in {:?}, new page bytes {pages}, header bytes {headers}",
            start.elapsed()
        );
        if !initial.is_empty() {
            assert!(pages + headers < current.values().sum::<u64>() / 4);
        }
        initial = current;
        let reopened = UsageReader::open_at(&root)?;
        assert_eq!(reopened.manifest().watermark, target.sequence + index + 1);
        assert!(reopened.manifest() == &latest);
    }
    for reader in [&oldest, &previous] {
        let review = load_review_projection_shared(&root, reader.manifest())?.unwrap();
        assert_eq!(review.watermark.sequence, reader.manifest().watermark);
    }
    Ok(())
}
