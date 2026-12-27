//! Verify and decode independent routing pages in one bounded pass. Only
//! the caller commits pages, in the order of the pinned descriptor.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::Mutex;

use super::verified_page;
use super::verified_page_up_to;
use crate::Result;
use crate::read_cancel::check;
use crate::review_accelerator::read_ordered;
use crate::review_projection::ReviewPartition;

type Page = Arc<Vec<ReviewPartition>>;
type Pages = BTreeMap<String, Page>;

// Drop the wire bytes before sending a page. Eight active readers together
// hold at most 4 MiB of input, even while decoded pages wait for the caller.
const MAX_PARALLEL_PAGE: usize = 512 << 10;
const MAX_CACHE_BYTES: usize = 32 << 20;
const MAX_CACHE_PAGES: usize = 512;

fn retained_bytes(rows: &Page) -> usize {
    // Include spare capacity, not the length of the decimal JSON encoding.
    // Allow space for the 64-byte key, tree node, Arc and Vec headers.
    let mut bytes = 512 + rows.capacity() * size_of::<ReviewPartition>();
    for row in rows.iter() {
        bytes += row.file.capacity()
            + row.operation_index_file.capacity()
            + row.membership_file.capacity()
            + row.operation_id_bloom.capacity() * size_of::<u64>()
            + row.operation_sequences.as_ref().map_or(0, Vec::capacity) * size_of::<u64>();
    }
    bytes
}

/// Recheck every digest, including cache hits. Keep only the last snapshot's
/// parsed pages, with no cache lock held during file access or decoding.
pub(super) fn load(directory: &Path, names: &[String]) -> Result<Vec<ReviewPartition>> {
    static CACHE: LazyLock<Mutex<Arc<Pages>>> =
        LazyLock::new(|| Mutex::new(Arc::new(Pages::new())));
    static PARALLEL: Mutex<()> = Mutex::new(());
    let previous = CACHE.lock().ok().map(|cache| Arc::clone(&cache));
    let check_request = crate::read_cancel::scoped_check();
    let decode = |name: &str, bytes: &[u8]| -> Result<Page> {
        check_request()?;
        if let Some(page) = previous.as_ref().and_then(|pages| pages.get(name)) {
            return Ok(Arc::clone(page));
        }
        Ok(Arc::new(serde_json::from_slice(bytes)?))
    };
    let mut next = Pages::new();
    let mut remaining = MAX_CACHE_BYTES;
    let mut result = Vec::new();
    let mut append = |name: String, page: Option<Page>| -> Result<()> {
        check()?;
        let rows = match page {
            Some(page) => page,
            None => decode(&name, &verified_page(directory, &name)?)?,
        };
        check()?;
        result.extend(rows.iter().cloned());
        if next.len() < MAX_CACHE_PAGES
            && let Some(left) = remaining.checked_sub(retained_bytes(&rows))
        {
            remaining = left;
            next.insert(name, rows);
        }
        Ok(())
    };

    // A concurrent pass can stream directly without waiting for the pool.
    if names.len() > 4
        && let Ok(_permit) = PARALLEL.try_lock()
    {
        read_ordered(
            names,
            |name, emit| {
                check_request()?;
                let page = verified_page_up_to(directory, name, MAX_PARALLEL_PAGE)?
                    .map(|bytes| decode(name, &bytes))
                    .transpose()?;
                check_request()?;
                emit((name.clone(), page))
            },
            |(name, page)| append(name, page),
        )?;
    } else {
        for name in names {
            append(name.clone(), None)?;
        }
    }
    check()?;
    if let Ok(mut cache) = CACHE.lock() {
        *cache = Arc::new(next);
    }
    Ok(result)
}
