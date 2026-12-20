//! Decode large arrays of Bloom filter words in parallel on a cold read.
//! Only the calling thread reads files, checks digests and commits results.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;

use super::verified_page;
use crate::Result;
use crate::read_cancel::check;
use crate::review_accelerator::read_ordered;
use crate::review_projection::ReviewPartition;

type Page = Arc<Vec<ReviewPartition>>;
type Pages = BTreeMap<String, Page>;

const MAX_BATCH_BYTES: usize = 4 << 20;
const MAX_BATCH_PAGES: usize = 64;
const MIN_PARALLEL_BYTES: usize = 256 << 10;
const GROUP: usize = 4;

fn decode(
    batch: &[(&str, Vec<u8>)],
    size: usize,
    append: &mut impl FnMut(&str, usize, Page),
) -> Result<()> {
    if batch.len() <= GROUP || size < MIN_PARALLEL_BYTES {
        for (name, bytes) in batch {
            check()?;
            append(name, bytes.len(), Arc::new(serde_json::from_slice(bytes)?));
        }
        return Ok(());
    }

    let check_request = crate::read_cancel::scoped_check();
    let groups = batch.chunks(GROUP).collect::<Vec<_>>();
    read_ordered(
        &groups,
        |&group, emit| {
            let mut parsed = Vec::with_capacity(group.len());
            for (name, bytes) in group {
                check_request()?;
                parsed.push((*name, bytes.len(), Arc::new(serde_json::from_slice(bytes)?)));
            }
            emit(parsed)
        },
        |parsed| {
            for (name, size, rows) in parsed {
                check()?;
                append(name, size, rows);
            }
            Ok(())
        },
    )
}

/// Recheck every digest, including cache hits. Keep only the last snapshot's
/// parsed pages, with no cache lock held during file access or decoding.
pub(super) fn load(directory: &Path, names: &[String]) -> Result<Vec<ReviewPartition>> {
    static CACHE: LazyLock<Mutex<Arc<Pages>>> =
        LazyLock::new(|| Mutex::new(Arc::new(Pages::new())));
    const MAX_BYTES: usize = 32 << 20;
    let previous = CACHE.lock().ok().map(|cache| Arc::clone(&cache));
    let mut next = Pages::new();
    let mut total = 0_usize;
    let mut result = Vec::new();
    let mut append = |name: &str, size: usize, rows: Page| {
        result.extend(rows.iter().cloned());
        total = total.saturating_add(size);
        if total <= MAX_BYTES && next.len() < 512 {
            next.insert(name.to_owned(), rows);
        }
    };

    // Keep at most one bounded batch of verified bytes in addition to the
    // current file. Flush before a hit to preserve exact descriptor order.
    let mut batch = Vec::new();
    let mut size = 0_usize;
    for name in names {
        let bytes = verified_page(directory, name)?;
        let cached = previous.as_ref().and_then(|pages| pages.get(name));
        if !batch.is_empty()
            && (cached.is_some()
                || batch.len() == MAX_BATCH_PAGES
                || size.saturating_add(bytes.len()) > MAX_BATCH_BYTES)
        {
            decode(&batch, size, &mut append)?;
            batch.clear();
            size = 0;
        }
        if let Some(rows) = cached {
            append(name, bytes.len(), Arc::clone(rows));
        } else if names.len() <= GROUP || bytes.len() > MAX_BATCH_BYTES {
            check()?;
            append(name, bytes.len(), Arc::new(serde_json::from_slice(&bytes)?));
        } else {
            size += bytes.len();
            batch.push((name.as_str(), bytes));
        }
    }
    decode(&batch, size, &mut append)?;
    check()?;
    if let Ok(mut cache) = CACHE.lock() {
        *cache = Arc::new(next);
    }
    Ok(result)
}
