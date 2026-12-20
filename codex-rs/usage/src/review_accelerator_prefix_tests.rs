use std::time::Duration;

use pretty_assertions::assert_eq;

use super::*;
use crate::metadata_pages;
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
            if let Some(pinned) = super::super::PinnedIndex::retain(root, index) {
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
        if reader.root != self.replay.source {
            return Err(invalid("candidate reader does not match the live source"));
        }
        let mut live = Self::pin_live(&reader.root)?;
        for entry in self.prefixes.values() {
            let pin = entry
                .run
                .pin(self.replay.directory.path())
                .ok_or_else(|| invalid("candidate prefix changed during pin"))?;
            live.pins.push(std::sync::Arc::new(pin));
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
    let held = super::super::PinnedIndex::retain(root, original.clone()).unwrap();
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
    let payload = b"serialized chat reduction";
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
    let payload = crate::report_query::build_chat_prefix(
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
    let run = writer.write_chat_prefix(&mut files, &payload)?.unwrap();
    original.chat_prefixes.insert(
        key(thread),
        ChatPrefix {
            run,
            timelines: timelines.len(),
            measurements: metrics.len(),
            binding: binding(&selected, thread, &timelines, &metrics).unwrap(),
            checksum: blake3::hash(&payload).to_hex().to_string(),
        },
    );
    writer.publish(&mut original)?;
    Ok(())
}
