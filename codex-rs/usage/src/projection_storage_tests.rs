use pretty_assertions::assert_eq;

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

pub(crate) fn private_replay_root() -> std::path::PathBuf {
    // option_env! registers the replay tree as a compile-time dependency
    // even when a normal test build leaves it unset.
    let tree = std::env::var("CODEX_USAGE_REPLAY_TREE").expect("private replay source tree");
    assert_eq!(option_env!("CODEX_USAGE_REPLAY_TREE"), Some(tree.as_str()));
    eprintln!("Verified usage replay binary for {tree}");
    let root = std::path::PathBuf::from(std::env::var_os("CODEX_USAGE_REPLAY_ROOT").unwrap());
    assert!(root.join(".private-replay").is_file());
    // An older cached binary may not know about the compile-time check.
    std::fs::write(root.join(".verified-replay-tree"), tree).expect("record replay identity");
    root
}

#[test]
#[ignore = "requires isolated copies of the complete global review inputs"]
fn private_replay_rebuilds_global_review() -> Result<()> {
    let root = private_replay_root();
    verify_private_global_review(&root)
}

pub(crate) fn verify_private_global_review(root: &Path) -> Result<()> {
    use crate::GlobalReviewPublication;
    use crate::GlobalReviewPublisher;
    use crate::GlobalReviewReader;
    use crate::UsageJournal;
    use crate::UsageReader;
    use crate::UsageRecord;

    let source = UsageReader::open_review_at(root.to_owned())?;
    let manifest = source.manifest();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    assert_eq!(journal.checkpoint()?.sequence, manifest.watermark);
    assert!(GlobalReviewReader::open_at(root)?.is_none());
    let start = std::time::Instant::now();
    let mut publisher = GlobalReviewPublisher::open_at(root)?.expect("new private store");
    assert_eq!(publisher.publish()?, GlobalReviewPublication::Published);
    drop(publisher);
    let first = GlobalReviewReader::open_at(root)?.expect("completed report");
    assert_eq!(
        first.snapshot().included_journal_watermark,
        manifest.watermark
    );
    let report = first.report();
    let totals = &manifest.snapshot_totals;
    let measured = report["tokens"].as_array().expect("token categories");
    for (category, expected) in [
        ("input_tokens", totals.input_tokens),
        ("cached_input_tokens", totals.cached_input_tokens),
        ("output_tokens", totals.output_tokens),
        ("reasoning_output_tokens", totals.reasoning_output_tokens),
    ] {
        let row = measured
            .iter()
            .find(|r| r["category"] == category)
            .expect("category");
        assert_eq!(row["measuredTokens"], expected, "{category}");
    }
    let outcomes = &report["outcomes"];
    assert_eq!(
        outcomes["totals"]["operations"],
        report["counts"]["operations"]
    );
    assert_eq!(outcomes["timing"], report["timing"]);
    assert_eq!(outcomes["cost"], report["cost"]);
    assert_eq!(outcomes["contextSize"], report["contextSize"]);
    assert_ne!(report["workBindings"]["coverage"], "unavailable");
    let rows = outcomes["rows"].as_array().expect("outcome rows");
    let activities = report["costsByActivity"]
        .as_array()
        .expect("activity costs");
    let groups = report["operationsByActivity"]
        .as_array()
        .expect("activity counts");
    assert_eq!(
        groups
            .iter()
            .map(|row| row["count"].as_u64().unwrap())
            .sum::<u64>(),
        report["counts"]["operations"]
    );
    for row in groups {
        assert_eq!(row["mergedGroups"], 1);
        assert!(
            report["timingByActivity"]
                .as_array()
                .unwrap()
                .iter()
                .any(|time| time["phase"] == row["phase"] && time["activity"] == row["activity"])
        );
    }
    let efforts = rows
        .iter()
        .map(|r| &r["effort"])
        .chain(std::iter::once(&outcomes["unattributed"]));
    for field in [
        "providerTotalTokens",
        "pricedObservations",
        "unknownObservations",
        "estimatedUsdMicros",
        "inputUsdMicros",
        "cachedInputUsdMicros",
        "cacheWriteUsdMicros",
        "outputUsdMicros",
        "reasoningUsdMicros",
    ] {
        let expected = report["cost"][field].as_u64().unwrap_or_default();
        let amount = |row: &serde_json::Value| row["cost"][field].as_u64().unwrap_or_default();
        assert_eq!(
            activities.iter().map(amount).sum::<u64>(),
            expected,
            "activity {field}"
        );
        assert_eq!(
            efforts.clone().map(amount).sum::<u64>(),
            expected,
            "outcome {field}"
        );
    }
    for effort in efforts {
        let by_name = effort["activities"].as_object().expect("activity evidence");
        assert_eq!(
            by_name
                .values()
                .map(|v| v["measured"].as_u64().unwrap())
                .sum::<u64>(),
            effort["providerTotalTokens"]["measured"]
        );
        if effort["cost"]["pricedObservations"].as_u64().unwrap() > 0 {
            assert!(
                !effort["cost"]["rateCardRefs"]
                    .as_array()
                    .unwrap()
                    .is_empty()
            );
        }
    }
    eprintln!(
        "Global review reconciliation: {} operation groups, {} timed activities, {} priced / {} unpriced observations",
        groups.len(),
        report["timingByActivity"].as_array().unwrap().len(),
        report["cost"]["pricedObservations"],
        report["cost"]["unknownObservations"]
    );
    journal.append_record(UsageRecord::new_millis(
        "after-global-publication",
        manifest.watermark_at_ms.saturating_add(1),
        /*input_tokens*/ 1,
        /*output_tokens*/ 1,
    ))?;
    let reopened = GlobalReviewReader::open_at(root)?.expect("report survives new capture");
    assert_eq!(reopened.snapshot().pending_entries, 1);
    assert_eq!(reopened.report(), report);
    eprintln!(
        "Global review verified through {} in {:?}, {} bytes, {} outcome rows",
        manifest.watermark,
        start.elapsed(),
        serde_json::to_vec(report)?.len(),
        outcomes["totalRows"]
    );
    Ok(())
}

#[test]
#[ignore = "requires isolated copies of the journal and publisher inputs"]
fn private_replay_keeps_reports_advancing() -> Result<()> {
    use crate::JournalReadLimits;
    use crate::UsageJournal;
    use crate::UsagePublisher;
    use crate::UsageReader;
    use crate::UsageRecord;
    use crate::review_projection::load_review_projection_shared;
    use std::time::Instant;

    let root = private_replay_root();
    let oldest = UsageReader::open_at(&root)?;
    let routing = |manifest: &UsageManifest| -> Result<_> {
        let file = manifest
            .review_projection_file
            .as_deref()
            .expect("published review");
        let bytes = fs::read(segment_path(&root, file)?)?;
        let header: serde_json::Value = serde_json::from_slice(&bytes)?;
        let names = header["metadataPages"][1]
            .as_array()
            .map_or(&[][..], Vec::as_slice);
        let (descriptor, _) = metadata_pages::review_header(&root, file)?;
        let directory = root.join(metadata_pages::REVIEW_PAGES);
        let mut bytes = 0u64;
        for name in names {
            bytes += directory.join(name.as_str().unwrap()).metadata()?.len();
        }
        eprintln!(
            "Verified routing pages={} bytes={bytes} partitions={}",
            names.len(),
            descriptor.partitions.len(),
        );
        Ok((descriptor, bytes))
    };
    let (original, initial_bytes) = routing(oldest.manifest())?;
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
    let latest = UsageReader::open_at(&root)?;
    let (current, _) = routing(latest.manifest())?;
    if current.operation_id_index_file.is_some() {
        assert!(
            current
                .partitions
                .iter()
                .all(|p| p.operation_id_bloom.is_empty())
        );
    }
    // Both content and byte count must survive the change in page boundaries.
    let unchanged = routing(oldest.manifest())?;
    assert!(
        unchanged == (original, initial_bytes),
        "pinned routing changed"
    );
    Ok(())
}

#[test]
fn shared_metadata_survives_partial_commits_pins_and_reclamation() -> Result<()> {
    use crate::ManifestStore;
    use crate::UsageJournal;
    use crate::UsagePublisher;
    use crate::UsageReader;
    use crate::UsageRecord;
    use crate::review_projection::load_review_projection;

    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let journal = UsageJournal::new(root.join("events.jsonl"));
    journal.append_record(UsageRecord::new(
        "seed", /*observed_at*/ 1, /*input_tokens*/ 2, /*output_tokens*/ 0,
    ))?;
    let store = ManifestStore::new(root.join("manifest.json"));
    let mut manifest = UsagePublisher::open_at(root)?.publish_batch(crate::JournalReadLimits {
        max_bytes: 4096,
        max_entries: 1,
    })?;
    let mut review = load_review_projection(root, &manifest)?.expect("published review");
    // Grow only routing metadata. No row query can hide an incorrectly decoded
    // file list, and this needs neither thousands of databases nor a huge log.
    let fragment = review.contribution_fragments[0].clone();
    let extend = |m: &mut UsageManifest, projection: &mut ReviewProjectionDescriptor, i| {
        let segment = format!("segment-{i:020}.parquet");
        let mut row = fragment.clone();
        row.file = format!("review-contribution-{i:020}.parquet");
        row.membership_file = format!("review-contribution-membership-{i:020}.parquet");
        m.review_segment_contributions
            .insert(segment.clone(), vec![row.file.clone()]);
        m.segment_files.push(segment);
        m.membership_files
            .push(format!("membership-{i:020}.parquet"));
        projection.contribution_fragments.push(row);
    };
    for i in 0..16_384 {
        extend(&mut manifest, &mut review, i);
    }
    // The seed's empty exact index does not describe these synthetic rows.
    // Exercise the non-indexed lookup's distinct Bloom words across multiple
    // reader rotations even at the writer's largest page size.
    review.operation_id_index_file = None;
    review.partitions = (0..161)
        .map(|partition| crate::review_projection::ReviewPartition {
            partition,
            file: format!("operations-{partition}.parquet"),
            operation_index_file: format!("index-{partition}.parquet"),
            membership_file: format!("members-{partition}.parquet"),
            operation_count: 2048,
            open_operations: 0,
            bounds: Default::default(),
            operation_id_bloom: vec![u64::MAX - partition; 256],
            operation_sequences: None,
        })
        .collect();
    // Include a retained address bitmap and a final page too large for
    // the parallel buffers. Both must survive the same ordered decode.
    let mut live = vec![0; crate::review_state::REVIEW_PARTITION_SIZE as usize / 64];
    live[..32].fill(u64::MAX);
    review.partitions[80].operation_sequences = Some(live);
    review.partitions.last_mut().unwrap().operation_id_bloom = vec![u64::MAX; 32_768];
    let publish =
        |manifest: &mut UsageManifest, review: &ReviewProjectionDescriptor| -> Result<()> {
            let slot = ProjectionSlot::reserve(root, manifest)?;
            manifest.review_projection_file = Some(slot.write(root, review.clone())?);
            store.save_in_place(manifest)
        };
    publish(&mut manifest, &review)?;
    let first = UsageReader::open_at(root)?;
    assert_eq!(first.manifest(), &manifest);
    let lazy = UsageReader::open_review_at(root.to_owned())?;
    assert!(lazy.manifest().segment_files.is_empty());
    let file = lazy.manifest().review_projection_file.as_deref().unwrap();
    // A later page with a valid digest but a different schema must fail the
    // entire cold read. Reopening the original descriptor must still succeed.
    let mut bad_header: serde_json::Value =
        serde_json::from_slice(&fs::read(segment_path(root, file)?)?)?;
    let routing = bad_header["metadataPages"][1].as_array().unwrap();
    let directory = root.join(metadata_pages::REVIEW_PAGES);
    let small = directory.join(routing.first().unwrap().as_str().unwrap());
    let large = directory.join(routing.last().unwrap().as_str().unwrap());
    bad_header["metadataPages"][1][8] = bad_header["metadataPages"][0][0].clone();
    let wrong = "wrong-routing-page.json";
    fs::write(segment_path(root, wrong)?, serde_json::to_vec(&bad_header)?)?;
    assert!(matches!(
        metadata_pages::review_header(root, wrong),
        Err(crate::StorageError::Json(_))
    ));
    fs::remove_file(segment_path(root, wrong)?)?;
    let (mut eager, pages) = metadata_pages::review_header(root, file)?;
    eager.contribution_fragments = metadata_pages::review_fragments(root, &pages)?;
    assert_eq!(eager, review);
    // Even a valid JSON change on a warm cache hit must fail the digest
    // check, for both worker-sized and oversized pages.
    for path in [small, large] {
        let bytes = fs::read(&path)?;
        fs::write(&path, [bytes.as_slice(), b" "].concat())?;
        assert!(matches!(
            metadata_pages::review_header(root, file),
            Err(crate::StorageError::InvalidData(message)) if message == "usage page checksum mismatch"
        ));
        fs::write(path, bytes)?;
        assert_eq!(
            metadata_pages::review_header(root, file)?.0.partitions,
            review.partitions
        );
    }
    let initial = metadata_files(root)?;
    let prior = review.clone();
    extend(&mut manifest, &mut review, 16_384);
    let failure = store.save_with_writer(&manifest, |file, bytes| {
        file.write_all(&bytes[..bytes.len() / 2])?;
        Err(io::Error::from(io::ErrorKind::StorageFull))
    });
    assert!(
        matches!(failure, Err(crate::StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull)
    );
    assert_eq!(&store.load()?, first.manifest());
    let crash_page = root.join(metadata_pages::REVIEW_PAGES).join("0".repeat(64));
    fs::write(&crash_page, b"partial")?;
    publish(&mut manifest, &review)?;
    assert!(!crash_page.exists());
    let after = metadata_files(root)?;
    let added = after
        .keys()
        .filter(|name| !initial.contains_key(*name))
        .count();
    assert!(
        (1..=4).contains(&added),
        "unexpected number of new pages {added}"
    );
    assert!(added < initial.len() / 2);
    assert_eq!(load_review_projection(root, first.manifest())?, Some(prior));
    // The full listing is first requested *after* another publication and
    // page sweep, and must still describe the original snapshot.
    assert_eq!(
        lazy.raw_files()?,
        (
            first.manifest().segment_files.as_slice(),
            first.manifest().membership_files.as_slice()
        ),
    );
    drop(lazy);
    drop(first);
    // Interleave a freshly decoded page with unchanged cached pages.
    review.partitions[80].open_operations = 1;
    publish(&mut manifest, &review)?;
    let file = manifest.review_projection_file.as_deref().unwrap();
    assert_eq!(
        metadata_pages::review_header(root, file)?.0.partitions,
        review.partitions
    );
    assert_eq!(load_review_projection(root, &store.load()?)?, Some(review));
    let bytes = fs::read(store.path())?;
    let index: serde_json::Value = serde_json::from_slice(&bytes)?;
    // Neither the page directory nor any typed field can be shadowed by a
    // second key. Escaped keys are compared after JSON decoding.
    let text = std::str::from_utf8(&bytes).unwrap().trim_end();
    let fields = text.strip_suffix('}').unwrap();
    for malformed in [
        format!(r#"{fields},"metadata\u0050ages":[]}}"#),
        format!(r#"{fields},"formatVersion":4}}"#),
        format!("{text}{{}}"),
    ] {
        assert!(matches!(
            metadata_pages::decode_manifest(store.path(), malformed.as_bytes()),
            Err(crate::StorageError::Json(_))
        ));
    }
    let damaged = root.join("incomplete.json");
    let mut truncated = index.clone();
    let pages = truncated
        .as_object_mut()
        .unwrap()
        .remove("metadataPages")
        .unwrap();
    let missing = serde_json::to_string(&truncated)?;
    let fields = missing.strip_suffix('}').unwrap();
    let reordered = format!(r#"{fields},"metadataPages":{pages}}}"#);
    assert_eq!(
        metadata_pages::decode_manifest(store.path(), reordered.as_bytes())?.0,
        manifest
    );
    assert!(metadata_pages::decode_manifest(store.path(), missing.as_bytes()).is_err());
    fs::write(&damaged, missing)?;
    let directory = root.join(metadata_pages::MANIFEST_PAGES);
    let before = metadata_files(root)?;
    assert!(metadata_pages::sweep(&directory, std::slice::from_ref(&damaged)).is_err());
    truncated = index.clone();
    truncated["metadataPages"][0][0] = "f".repeat(64).into();
    fs::write(&damaged, serde_json::to_vec(&truncated)?)?;
    assert!(metadata_pages::sweep(&directory, &[damaged]).is_err());
    assert_eq!(metadata_files(root)?, before);
    let path = root
        .join(metadata_pages::MANIFEST_PAGES)
        .join(index["metadataPages"][0][0].as_str().unwrap());
    // Simulate fresh processes so the immutable metadata cache cannot mask
    // damaged data. Neither case may synthesize a default empty manifest.
    fs::write(&path, b"[]")?;
    assert!(metadata_pages::decode_manifest(store.path(), &bytes).is_err());
    fs::remove_file(path)?;
    let reopened = ManifestStore::new(root.join("reopened.json"));
    fs::write(reopened.path(), bytes)?;
    assert!(reopened.load().is_err());
    Ok(())
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires an isolated raw snapshot with at least 100,000 files"]
fn private_replay_bounds_raw_pages() -> Result<()> {
    use crate::RecordKind;
    use crate::TimeRange;
    use crate::UsageFilter;
    use crate::UsageReader;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    use std::time::Duration;
    use std::time::Instant;

    let root = private_replay_root();
    let private = || {
        fs::read_to_string("/proc/self/smaps_rollup")
            .unwrap()
            .lines()
            .filter(|line| line.starts_with("Private_"))
            .map(|line| {
                line.split_whitespace()
                    .nth(1)
                    .unwrap()
                    .parse::<u64>()
                    .unwrap()
            })
            .sum::<u64>()
    };
    let cold = private();
    let reader = UsageReader::open_at(&root)?;
    let manifest = reader.manifest();
    assert!(manifest.segment_files.len() >= 100_000);
    assert_eq!(manifest.watermark, reader.journal_watermark());
    let initial = private();
    let peak = AtomicU64::new(initial);
    let all = TimeRange::all();
    let filter = UsageFilter::default();
    let start = Instant::now();
    eprintln!(
        "Raw replay files={} coldKiB={cold} openedKiB={initial}",
        manifest.segment_files.len()
    );
    std::thread::scope(|scope| {
        let (done, check) = std::sync::mpsc::channel::<()>();
        let high = &peak;
        scope.spawn(move || {
            while matches!(
                check.recv_timeout(Duration::from_millis(100)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ) {
                high.fetch_max(private(), Ordering::Relaxed);
            }
        });
        let result = (|| -> Result<()> {
            // An abandoned reader must not pin the generation or block capture.
            let (started, ready) = std::sync::mpsc::channel();
            let pending_reader = &reader;
            let pending_filter = &filter;
            let (guard, work) = crate::cancellable_read(move || {
                started.send(()).unwrap();
                pending_reader.repositories(
                    all,
                    pending_filter,
                    /*after*/ None,
                    /*limit*/ 8,
                )
            });
            let pending = scope.spawn(work);
            ready.recv().unwrap();
            std::thread::sleep(Duration::from_secs(2));
            let journal = crate::UsageJournal::new(root.join("events.jsonl"));
            let position = journal.append_record(crate::UsageRecord::new_millis(
                "isolated-capture",
                manifest.watermark_at_ms.saturating_add(1),
                /*input_tokens*/ 1,
                /*output_tokens*/ 0,
            ))?;
            assert_eq!(position.sequence, manifest.watermark + 1);
            let stop = Instant::now();
            drop(guard);
            assert!(pending.join().unwrap().is_some_and(|r| r.is_err()));
            let cancellation = stop.elapsed();
            eprintln!(
                "Cancelled in {}ms privateKiB={} peakKiB={}",
                cancellation.as_millis(),
                private(),
                peak.load(Ordering::Relaxed)
            );
            assert!(cancellation < Duration::from_secs(5));
            for kind in [
                RecordKind::Threads,
                RecordKind::Processes,
                RecordKind::Agents,
                RecordKind::ActivitySpans,
                RecordKind::Classifications,
            ] {
                let at = Instant::now();
                let page =
                    reader.page(all, &filter, kind, /*after*/ None, /*limit*/ 50)?;
                assert!(!page.records.is_empty() && page.records.len() <= 50);
                assert!(page.records.windows(2).all(|rows| (
                    rows[0].effective_observed_at_ms(),
                    &rows[0].id
                ) < (
                    rows[1].effective_observed_at_ms(),
                    &rows[1].id
                )));
                eprintln!(
                    "Page {kind:?} rows={} ms={} privateKiB={} peakKiB={}",
                    page.records.len(),
                    at.elapsed().as_millis(),
                    private(),
                    peak.load(Ordering::Relaxed)
                );
            }
            let at = Instant::now();
            let page = reader.repositories(all, &filter, /*after*/ None, /*limit*/ 8)?;
            let expected = manifest.repository_totals.iter().take(9);
            assert_eq!(page.len(), expected.len());
            for (row, (id, totals)) in page.iter().zip(expected) {
                assert!(row.id == *id, "different repository order");
                assert_eq!(&row.totals, totals);
            }
            eprintln!(
                "Repositories rows={} ms={} privateKiB={} peakKiB={}",
                page.len(),
                at.elapsed().as_millis(),
                private(),
                peak.load(Ordering::Relaxed)
            );
            Ok(())
        })();
        drop(done);
        result
    })?;
    let peak = peak.into_inner();
    let additional = peak.saturating_sub(initial);
    let hwm = fs::read_to_string("/proc/self/status")?;
    let hwm = hwm.lines().find(|line| line.starts_with("VmHWM:")).unwrap();
    eprintln!(
        "Raw replay ms={} peakKiB={peak} additionalKiB={additional} finalKiB={} {hwm}",
        start.elapsed().as_millis(),
        private()
    );
    assert!(
        additional <= 128 * 1024,
        "raw scan working memory exceeded 128 MiB"
    );
    Ok(())
}
