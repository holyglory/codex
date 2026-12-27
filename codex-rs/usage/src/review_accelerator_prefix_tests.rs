use std::time::Duration;

use pretty_assertions::assert_eq;

use super::super::pins::Primaries;
use super::*;
use crate::metadata_pages;
use crate::review_operation_storage::write_operation_rows;
use crate::review_state::REVIEW_PARTITION_SIZE;
use crate::review_state::ReviewOperation;
use crate::review_state::invalid;

/// Only the .chat payloads and their markers live in this temporary store.
/// The immutable primary runs, typed runs and blocks remain on the live disk.
#[cfg(target_os = "linux")]
pub(in crate::review_accelerator) struct Replay {
    pub(super) source: std::path::PathBuf,
    pub(super) directory: tempfile::TempDir,
    pub(super) verified: std::sync::atomic::AtomicUsize,
}

#[cfg(target_os = "linux")]
pub(crate) struct LivePrefixes {
    replay: std::sync::Arc<Replay>,
    prefixes: std::collections::BTreeMap<String, ChatPrefix>,
}

#[cfg(target_os = "linux")]
impl LivePrefixes {
    fn pin_live(root: &Path) -> Result<super::super::PinnedIndex> {
        // The live writer can finish a new generation between load and
        // the first pin. Retry once from a fresh, complete published index.
        for _ in 0..2 {
            let Some(mut index) = storage::load(root) else {
                continue;
            };
            index.chat_prefixes.clear();
            if index.runs().count() + MAX_CHATS > super::super::MAX_PINS {
                return Err(invalid("live index exceeds candidate pin budget"));
            }
            if let Some(pinned) = super::super::PinnedIndex::retain(root, index, &Primaries::new())
            {
                return Ok(pinned);
            }
        }
        Err(invalid("missing or unstable live index"))
    }

    pub(crate) fn prepare(home: &Path) -> Result<Self> {
        // A newly published index may refer to a frontier beyond an
        // already opened descriptor. Pin the derived files first, then
        // reconcile them against a fresh canonical snapshot as usual.
        let root = home.join(crate::USAGE_DIRECTORY_NAME);
        let mut live = Self::pin_live(&root)?;
        let reader = crate::UsageReader::open_review_at(root)?;
        let manifest = reader.manifest();
        let file = manifest
            .review_projection_file
            .as_deref()
            .ok_or_else(|| invalid("missing live review projection"))?;
        let (descriptor, pages) = metadata_pages::review_header(&reader.root, file)?;
        if descriptor.watermark.sequence != manifest.watermark
            || descriptor.watermark.byte_offset != manifest.journal_byte_offset
        {
            return Err(invalid("live review frontier mismatch"));
        }
        let temporary = std::env::temp_dir().canonicalize()?;
        if temporary.starts_with(home.canonicalize()?) {
            return Err(invalid("candidate directory must be outside the live home"));
        }
        let replay = std::sync::Arc::new(Replay {
            source: reader.root.clone(),
            directory: tempfile::tempdir_in(temporary)?,
            verified: std::sync::atomic::AtomicUsize::new(0),
        });
        live.index.replay = Some(std::sync::Arc::clone(&replay));
        // Use the ordinary thresholds, ordering, serialization, quota and
        // publication. All writer operations target the private directory.
        let root = replay.directory.path();
        let mut writer = Writer::acquire(root)?.ok_or_else(|| invalid("busy candidate writer"))?;
        live.index.refresh_chat_prefixes(
            &mut writer,
            manifest,
            &descriptor,
            &pages,
            Instant::now() + crate::review_worker::TIME_LIMIT,
        )?;
        drop(writer);
        let prefixes = storage::load(root)
            .ok_or_else(|| invalid("missing candidate index"))?
            .chat_prefixes;
        assert_eq!(prefixes.len(), MAX_CHATS, "incomplete live candidate");
        Ok(Self { replay, prefixes })
    }

    /// Include fresh index I/O and every marker pin in the timed open.
    /// A concurrent append can still extend or invalidate this prefix.
    pub(crate) fn install(&self, reader: &crate::UsageReader) -> Result<()> {
        use super::super::pins;

        if reader.root != self.replay.source {
            return Err(invalid("candidate reader does not match the live source"));
        }
        let mut live = Self::pin_live(&reader.root)?;
        let budget = pins::inherited_limit()
            .map(pins::lease_budget)
            .ok_or_else(|| invalid("missing candidate descriptor limit"))?;
        for entry in self.prefixes.values() {
            let pin = entry
                .run
                .pin(self.replay.directory.path())
                .and_then(|pin| pins::admit(pin, budget))
                .ok_or_else(|| invalid("candidate prefix changed during pin"))?;
            live.pins.push(pin);
        }
        live.index.chat_prefixes.clone_from(&self.prefixes);
        live.index.replay = Some(std::sync::Arc::clone(&self.replay));
        reader
            .review_index
            .as_ref()
            .ok_or_else(|| invalid("missing live review index slot"))?
            .set(live)
            .map_err(|_| invalid("live review index already installed"))
    }

    pub(crate) fn verified(&self) -> usize {
        self.replay
            .verified
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Exercise just the optional prefix pass on a private replay store whose
/// primary runs have already been built by ordinary maintenance.
pub(crate) fn build_existing_chat_prefixes(root: &Path) -> Result<usize> {
    let deadline = Instant::now() + Duration::from_secs(/*secs*/ 30);
    let mut writer = Writer::acquire(root)?.ok_or_else(|| invalid("busy review writer"))?;
    let mut index = storage::load(root).ok_or_else(|| invalid("missing clustered review"))?;
    writer.sweep(&index)?;
    let (mut pin, manifest, _pages) = metadata_pages::RawPages::open(root)?;
    let file = manifest
        .value
        .review_projection_file
        .as_deref()
        .ok_or_else(|| invalid("missing review projection"))?;
    let (descriptor, pages) = metadata_pages::review_header(root, file)?;
    if descriptor.watermark.sequence != manifest.value.watermark
        || descriptor.watermark.byte_offset != manifest.value.journal_byte_offset
    {
        return Err(invalid("clustered review frontier mismatch"));
    }
    pin.release_projection();
    index.refresh_chat_prefixes(&mut writer, &manifest.value, &descriptor, &pages, deadline)?;
    Ok(index.chat_prefixes.len())
}

/// Leave a real, verified reduction in place for the caller's comparison
/// with the same report prepared without any accelerated inputs.
pub(in crate::review_accelerator) fn check_storage(
    root: &Path,
    descriptor: &Descriptor,
    pages: &[String],
    report: Option<(&crate::UsageReader, &Descriptor)>,
) -> Result<()> {
    let thread = "thread-1";
    let filter = UsageFilter::default().for_thread(thread);
    let select =
        || super::super::select_paged(root, descriptor, pages, TimeRange::all(), &filter).unwrap();
    let selected = select();
    let timelines = selected.timeline_files(&selected.operations).unwrap();
    let metrics = selected
        .measurement_files(&selected.contributions[..1])
        .unwrap();
    let mut writer = Writer::acquire(root)?.unwrap();
    let mut original = storage::load(root).unwrap();
    writer.sweep(&original)?;
    assert!(Inputs::prepare(root, &original, descriptor, pages).is_some());
    // Holding the previous runs open protects their bytes, but a
    // replacement in the newer snapshot must invalidate that prefix.
    let held =
        super::super::PinnedIndex::retain(root, original.clone(), &Primaries::new()).unwrap();
    let sources = held.index.operations[0].sources(root)?;
    let mut replaced = descriptor.clone();
    let part = replaced
        .partitions
        .iter_mut()
        .find(|part| part.file == sources[0])
        .unwrap();
    let segments = root.join("segments");
    let replacement = "replacement-operation-data.parquet";
    std::fs::copy(segments.join(&part.file), segments.join(replacement))?;
    part.file = replacement.into();
    assert!(Inputs::prepare(root, &held.index, &replaced, pages).is_none());
    drop(held);
    // A partition with both known and unknown starts can still contain a
    // late operation for the very first measurement in the candidate.
    let mut extended = descriptor.clone();
    let mut fresh = extended.partitions[0].clone();
    fresh.file = "fresh.parquet".into();
    fresh.bounds.unknown_start = true;
    fresh.bounds.min_started_at_ms = Some(original.contributions[0].last + RESPONSE_GAP_MS);
    extended.partitions.push(fresh);
    assert!(Inputs::prepare(root, &original, &extended, pages).is_none());
    let mut candidate = original.clone();
    // More than one stripe of immutable ranges, including a short tail.
    // Distinct contents detect an out-of-order assembly or repeated chunk.
    let mut payload = vec![0u8; (9 << 20) + 71];
    for (index, chunk) in payload.chunks_mut(1 << 20).enumerate() {
        chunk.fill(index as u8);
    }
    let payload = payload.as_slice();
    let mut files = [timelines.as_slice(), metrics.as_slice()].concat();
    let run = writer.write_chat_prefix(&mut files, payload)?.unwrap();
    let path = root.join("segments").join(&run.file);
    let pin = run.pin(root).unwrap();
    let entry = ChatPrefix {
        run,
        timelines: timelines.len(),
        measurements: metrics.len(),
        binding: binding(&selected, thread, &timelines, &metrics).unwrap(),
        checksum: blake3::hash(payload).to_hex().to_string(),
        alias_checks: None,
        retry: None,
    };
    candidate.chat_prefixes.insert(key(thread), entry);
    writer.publish(&mut candidate)?;
    let mut reopened = select();
    let mut appended = metrics.clone();
    appended.push("new-tail.parquet".into());
    assert_eq!(
        reopened.chat_prefix(root, thread, &timelines, &appended),
        Some((timelines.len(), metrics.len(), payload.to_vec()))
    );
    appended.reverse();
    assert_eq!(
        reopened.chat_prefix(root, thread, &timelines, &appended),
        None
    );
    assert_eq!(
        reopened.chat_prefix(root, "thread-0", &timelines, &metrics),
        None
    );
    let mut revised = descriptor.clone();
    revised
        .classification_files
        .push("correction.parquet".into());
    let revised =
        super::super::select_paged(root, &revised, pages, TimeRange::all(), &filter).unwrap();
    assert_eq!(
        revised.chat_prefix(root, thread, &timelines, &metrics),
        None
    );
    reopened
        .chat_prefixes
        .get_mut(&key(thread))
        .unwrap()
        .checksum
        .clear();
    assert_eq!(
        reopened.chat_prefix(root, thread, &timelines, &metrics),
        None
    );
    let intact = select();
    candidate.blocks.clear();
    writer.publish(&mut candidate)?;
    assert_eq!(
        select().chat_prefix(root, thread, &timelines, &metrics),
        None
    );
    std::fs::write(&path, b"incomplete")?;
    assert_eq!(intact.chat_prefix(root, thread, &timelines, &metrics), None);
    writer.publish(&mut original)?;
    writer.sweep(&original)?;
    assert!(path.exists());
    drop(pin);
    writer.sweep(&original)?;
    assert!(!path.exists());
    let built = crate::report_query::build_chat_prefix(
        root,
        &selected,
        descriptor,
        thread,
        &timelines,
        &metrics,
        /*expected*/ 4,
        Instant::now() + Duration::from_secs(/*secs*/ 30),
    )?
    .expect("fixture reduction");
    let payload = built.bytes;
    let run = writer.write_chat_prefix(&mut files, &payload)?.unwrap();
    original.chat_prefixes.insert(
        key(thread),
        ChatPrefix {
            run,
            timelines: timelines.len(),
            measurements: metrics.len(),
            binding: binding(&selected, thread, &timelines, &metrics).unwrap(),
            checksum: blake3::hash(&payload).to_hex().to_string(),
            alias_checks: None,
            retry: None,
        },
    );
    writer.publish(&mut original)?;
    // Pick up an existing plain checkpoint without replacing it. The next
    // pass must keep both its identity and the completed attempt unchanged.
    let mut manifest = crate::ManifestStore::new(root.join("manifest.json")).load()?;
    manifest.thread_totals.get_mut(thread).unwrap().records = 200_000;
    let id = key(thread);
    let prior = original.chat_prefixes[&id].run.file.clone();
    let deadline = Instant::now() + Duration::from_secs(/*secs*/ 30);
    original.refresh_chat_prefixes(&mut writer, &manifest, descriptor, pages, deadline)?;
    let mut original = storage::load(root).unwrap();
    let current = &original.chat_prefixes[&id];
    assert_eq!(current.run.file, prior);
    if report.is_some() {
        assert_eq!(built.aliases, [crate::id_hash("operation-1")]);
        let proof = &original.operation_proofs[0];
        let matches = current.exclusions(&built.aliases).unwrap();
        assert!(matches(proof));
        let mut changed = serde_json::to_value(proof)?;
        changed["pages"][0]["checksum"] = "damaged".into();
        assert!(!matches(&serde_json::from_value(changed)?));
        let mut changed = current.clone();
        changed.binding.clear();
        assert!(!changed.exclusions(&built.aliases).unwrap()(proof));
        assert!(!current
            .exclusions(&[crate::id_hash("operation-7")])
            .unwrap()(proof));
        // A live ID in the batch must leave the entire group unapproved.
        let mut blocked = original.chat_prefixes.clone();
        let mut batch = aliases::Batch::default();
        batch.include(
            &id,
            blocked.get_mut(&id).unwrap(),
            vec![crate::id_hash("operation-7")],
        );
        batch.finish(root, &original.operation_proofs, &mut blocked, deadline);
        assert_eq!(blocked[&id].alias_checks, Some(Vec::new()));
    } else {
        assert_eq!(current.alias_checks, Some(Vec::new()));
    }
    let unchanged = storage::digest(&original)?;
    original.refresh_chat_prefixes(&mut writer, &manifest, descriptor, pages, deadline)?;
    assert_eq!(storage::digest(&original)?, unchanged);
    check_late_completion(root, descriptor, pages, writer, original, report)
}

/// Extend the eight-partition fixture with a published merge from an
/// earlier writer. Partition 17 completes after 18 has become active.
fn check_late_completion(
    root: &Path,
    descriptor: &Descriptor,
    pages: &[String],
    mut writer: Writer<'_>,
    mut original: Index,
    report: Option<(&crate::UsageReader, &Descriptor)>,
) -> Result<()> {
    let thread = "thread-1";
    let mut before = descriptor.clone();
    before.watermark.sequence = 18 * REVIEW_PARTITION_SIZE + 1;
    let cutoff = original.contributions[0].last + RESPONSE_GAP_MS;
    let mut rows = Vec::new();
    for partition in 8..=18 {
        let start = cutoff + partition as i64;
        let mut fact = crate::UsageRecord::new_millis(
            format!("start-{partition}"),
            start,
            /*input_tokens*/ 0,
            /*output_tokens*/ 0,
        )
        .with_thread(thread)
        .with_operation(format!("late-{partition}"));
        fact.event = Some("model_request_started".into());
        fact.started_at_ms = Some(start);
        let row = ReviewOperation::from_fact(partition * REVIEW_PARTITION_SIZE + 1, &fact)?;
        let mut part = descriptor.partitions[0].clone();
        part.partition = partition;
        part.file = format!("late-{partition}.parquet");
        part.operation_index_file = format!("late-index-{partition}.parquet");
        part.open_operations = 1;
        part.bounds.min_started_at_ms = Some(start);
        part.bounds.max_ended_at_ms = None;
        part.bounds.unknown_end = true;
        let single = std::slice::from_ref(&row);
        write_operation_rows(root, &part.file, single)?;
        crate::review_storage::write_rows(
            root,
            &part.operation_index_file,
            single,
            crate::review_storage::OPERATION_INDEX_COLUMNS,
        )?;
        before.partitions.push(part);
        rows.push(row);
    }

    let mut previous = original.clone();
    let mut merged = before.partitions[8..18]
        .iter()
        .map(|p| p.file.clone())
        .collect::<Vec<_>>();
    let run = writer.write_run(
        storage::Contents::Parquet,
        &mut merged,
        /*rows*/ 10,
        cutoff + 8,
        i64::MAX,
        |path| {
            write_operation_rows(
                root,
                path.file_name().unwrap().to_str().unwrap(),
                &rows[..10],
            )
        },
    )?;
    let retired = root.join("segments").join(&run.file);
    previous.operations.push(run);
    let budget = Duration::from_secs(/*secs*/ 30);
    assert!(!previous.refresh_timelines(&mut writer, Instant::now(), budget)?);
    assert!(!previous.refresh_blocks(&mut writer, Instant::now(), budget)?);
    writer.publish(&mut previous)?;
    let held =
        super::super::PinnedIndex::retain(root, previous.clone(), &Primaries::new()).unwrap();

    let mut after = before.clone();
    after.watermark.sequence += 1;
    let mut finish = crate::UsageRecord::new_millis(
        "finish-17",
        cutoff + 100,
        /*input_tokens*/ 0,
        /*output_tokens*/ 0,
    )
    .with_thread(thread)
    .with_operation("late-17");
    finish.event = Some("model_request_finished".into());
    finish.ended_at_ms = Some(cutoff + 100);
    rows[9].merge(after.watermark.sequence, &finish)?;
    let completed = &mut after.partitions[17];
    completed.file = "completed-17.parquet".into();
    completed.open_operations = 0;
    completed.bounds.unknown_end = false;
    completed.bounds.max_ended_at_ms = finish.ended_at_ms;
    write_operation_rows(root, &completed.file, &rows[9..10])?;

    // Both the still-valid old merge and its newly invalidated successor
    // can reuse only the first timeline and measurement. Scan every row
    // outside that prefix using the caller's own snapshot.
    let verify = |index: &Index, snapshot: &Descriptor, eligible: usize| -> Result<()> {
        let inputs = Inputs::prepare(root, index, snapshot, pages).unwrap();
        assert_eq!(
            (inputs.timelines.len(), inputs.measurements.len()),
            (eligible, 1)
        );
        let selected = inputs.selected;
        let files = &selected.operations;
        let packed = files.partition_point(|file| storage::valid_name(file));
        let timelines = selected.timeline_files(&files[..packed]).unwrap();
        let (covered, metrics, _) = selected
            .chat_prefix(root, thread, &timelines, &inputs.measurements)
            .unwrap();
        assert_eq!((covered, metrics), (1, 1));
        let mut actual = Vec::new();
        crate::report_query::timeline_scan::scan(
            root,
            &files[covered..],
            &timelines[covered..],
            &crate::UsageFilter::default().for_thread(thread),
            &HashSet::new(),
            TimeRange::all(),
            |row| {
                actual.push((row.operation_id.to_owned(), row.terminal_observed));
                Ok(())
            },
        )?;
        let expected = snapshot.partitions[8..]
            .iter()
            .map(|part| {
                (
                    format!("late-{}", part.partition),
                    part.open_operations == 0,
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        Ok(())
    };
    verify(&held.index, &before, /*eligible*/ 1)?;
    verify(&held.index, &after, /*eligible*/ 1)?;

    // The merged run extends only the operations. Include a canonical
    // partition after it, with no uncovered measurement blocks. A direct
    // chat and an explicit singleton must both visit all three inputs once.
    if let Some((reader, base)) = report {
        let mut snapshot = base.clone();
        snapshot.partitions.clone_from(&before.partitions);
        let range = TimeRange::all();
        for filter in [
            UsageFilter::default().for_thread(thread),
            UsageFilter::default().for_threads([thread.to_owned()]),
        ] {
            let select = || {
                previous
                    .clone()
                    .select(root, &snapshot, &[], range, &filter)
                    .unwrap()
            };
            let prepare = |selected| {
                let db = crate::duckdb_connection::open_read_in_memory(
                    crate::duckdb_connection::ReadBudget::Report,
                )
                .map_err(crate::review_storage::query_error)?;
                crate::report_query::ReportQuery::from_sources(
                    reader,
                    range,
                    &filter,
                    db,
                    crate::report_query::Materialization::Foreground,
                    /*background_cancellation*/ None,
                    crate::report_sources::Sources {
                        descriptor: Some(std::sync::Arc::new(snapshot.clone())),
                        clustered: Some(selected),
                        ..Default::default()
                    },
                )
            };
            let mut ordinary = select();
            ordinary.timelines = super::super::timeline::Inputs::default();
            let expected = reader.review_from_query(range, &filter, &prepare(ordinary)?)?;
            let resumed = prepare(select())?;
            let timeline = resumed.timeline.as_ref().unwrap();
            assert_eq!(
                (timeline.reused_measurements, timeline.detail_count),
                (1, 15)
            );
            assert_eq!(
                reader.review_from_query(range, &filter, &resumed)?,
                expected
            );
            // A valid binding alone cannot authorize skipping any rows.
            let mut stale = select();
            stale
                .chat_prefixes
                .get_mut(&key(thread))
                .unwrap()
                .checksum
                .clear();
            let restarted = prepare(stale)?;
            assert_eq!(restarted.timeline.as_ref().unwrap().reused_measurements, 0);
            assert_eq!(
                reader.review_from_query(range, &filter, &restarted)?,
                expected
            );
        }
    }

    // A surviving peer of the replaced file still constrains the metric
    // frontier. A temporary preparation miss must leave the old payload
    // available for a reader whose own bindings still validate.
    let mut early = after.clone();
    early.partitions[8].bounds.min_started_at_ms = Some(cutoff);
    assert!(Inputs::prepare(root, &held.index, &early, pages).is_none());
    let store = crate::ManifestStore::new(root.join("manifest.json"));
    let saved = store.load()?;
    let mut manifest = saved.clone();
    manifest.thread_totals.get_mut(thread).unwrap().records = 200_000;
    previous.refresh_chat_prefixes(
        &mut writer,
        &manifest,
        &early,
        pages,
        Instant::now() + budget,
    )?;
    assert_eq!(storage::digest(&previous)?, storage::digest(&held.index)?);
    drop(writer);

    // Publish the replacement with the same operation address. Keep the
    // previous generation complete until the rebuilt copies are ready.
    let file = "late-review.json";
    let mut update = after.clone();
    update.contribution_fragments = metadata_pages::review_fragments(root, pages)?;
    std::fs::write(
        root.join("segments").join(file),
        metadata_pages::encode_review(root, update)?,
    )?;
    manifest.review_projection_file = Some(file.into());
    manifest.watermark = after.watermark.sequence;
    store.save(&manifest)?;
    let expected = storage::digest(&held.index)?;
    let path = root.to_path_buf();
    super::super::tests::AFTER_PRIMARY.set(Some(Box::new(move || {
        assert_eq!(storage::digest(&storage::load(&path).unwrap())?, expected);
        Ok(())
    })));
    assert!(!super::super::maintain(root)?);
    let repaired = storage::load(root).unwrap();
    assert_eq!(repaired.operations.len(), 2);
    let mut stable = after.partitions[8..16]
        .iter()
        .map(|p| p.file.clone())
        .collect::<Vec<_>>();
    stable.sort_unstable();
    assert_eq!(repaired.operations[1].sources(root)?, stable);
    verify(&held.index, &before, /*eligible*/ 1)?;
    // Both runs can now be checkpointed, while the existing reduction
    // still covers just one. The second must be scanned exactly once.
    verify(&repaired, &after, /*eligible*/ 2)?;
    assert!(retired.exists());
    // Make the same eight stable partitions individually addressable. This
    // crosses the refresh threshold without moving the correction frontier.
    let mut writer = Writer::acquire(root)?.unwrap();
    writer.sweep(&repaired)?;
    let mut extended = original.clone();
    for (part, row) in after.partitions[8..16].iter().zip(&rows) {
        let run = writer.write_run(
            storage::Contents::Parquet,
            &mut [part.file.clone()],
            /*rows*/ 1,
            part.bounds.min_started_at_ms.unwrap(),
            i64::MAX,
            |path| {
                write_operation_rows(
                    root,
                    path.file_name().unwrap().to_str().unwrap(),
                    std::slice::from_ref(row),
                )
            },
        )?;
        extended.operations.push(run);
    }
    assert!(!extended.refresh_timelines(&mut writer, Instant::now(), budget)?);
    assert!(!extended.refresh_blocks(&mut writer, Instant::now(), budget)?);
    writer.publish(&mut extended)?;
    let inputs = Inputs::prepare(root, &extended, &after, pages).unwrap();
    assert_eq!((inputs.timelines.len(), inputs.measurements.len()), (9, 1));
    let blocks = inputs
        .selected
        .blocks
        .identities(&inputs.timelines)
        .unwrap();
    let file = root.join("segments").join(&blocks.last().unwrap().file);
    let unavailable = file.with_extension("unavailable");
    drop(inputs);
    let id = key(thread);
    let first = &original.chat_prefixes[&id].run.file;
    let refresh = |index: &mut Index, writer: &mut Writer<'_>| {
        index.refresh_chat_prefixes(writer, &manifest, &after, pages, Instant::now() + budget)
    };

    // Failure in a new block must preserve the older working checkpoint.
    std::fs::rename(&file, &unavailable)?;
    refresh(&mut extended, &mut writer)?;
    std::fs::rename(&unavailable, &file)?;
    let mut recovered = storage::load(root).unwrap();
    let prior = recovered.chat_prefixes.get_mut(&id).unwrap();
    assert_eq!(&prior.run.file, first);
    let retry = prior
        .retry
        .as_mut()
        .expect("persisted retry after a failed expansion");
    let due = retry.after_ms;
    assert!(retry.deferred(&retry.binding, Some(due - 1)));
    assert!(!retry.deferred(&retry.binding, Some(due)));
    assert!(!retry.deferred(&retry.binding, Some(due - ADVANCE_MAX_BACKOFF_MS - 1)));
    assert!(!retry.deferred("different input", Some(due - 1)));
    retry.after_ms = 0;
    refresh(&mut recovered, &mut writer)?;
    let mut advanced = storage::load(root).unwrap();
    let entry = &advanced.chat_prefixes[&id];
    assert_ne!(&entry.run.file, first);
    assert!(entry.retry.is_none());
    if report.is_some() {
        assert!(
            entry
                .alias_checks
                .as_ref()
                .is_some_and(|checks| !checks.is_empty())
        );
    }
    let current = Inputs::prepare(root, &advanced, &after, pages).unwrap();
    let (n, m, _) = current
        .selected
        .chat_prefix(root, thread, &current.timelines, &current.measurements)
        .expect("readable advanced prefix");
    assert_eq!((n, m), (9, 1));
    drop(current);
    let unchanged = storage::digest(&advanced)?;
    refresh(&mut advanced, &mut writer)?;
    assert_eq!(storage::digest(&advanced)?, unchanged);
    // The sweep cannot remove the old checkpoint while this earlier
    // generation is open, even though its replacement is on disk.
    verify(&held.index, &before, /*eligible*/ 1)?;
    drop(held);

    // Restore the original input for the remaining corruption checks.
    store.save(&saved)?;
    writer.publish(&mut original)?;
    writer.sweep(&original)?;
    assert!(!retired.exists());
    Ok(())
}
