use std::time::Duration;

use pretty_assertions::assert_eq;

use super::*;
use crate::metadata_pages;
use crate::review_state::invalid;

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
