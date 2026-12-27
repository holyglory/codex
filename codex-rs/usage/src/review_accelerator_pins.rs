//! Share only the lifetime of a verified marker lock. No caller reads a
//! shared file offset, and the registry itself keeps no descriptor open.
use std::collections::BTreeMap;
use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
#[cfg(unix)]
use std::sync::Mutex;
#[cfg(unix)]
use std::sync::Weak;

use super::Index;
use super::MAX_PINS;
use super::PinnedIndex;
use super::Run;
use super::blocks::read_markers;
use crate::review_state::invalid;

const MAX_SHARED_PINS: usize = 2_048;
pub(super) type Pin = Arc<Marker>;
pub(super) type Primaries = BTreeMap<String, Pin>;

pub(super) struct Marker {
    _file: File,
    #[cfg(unix)]
    key: (u64, u64),
}

#[cfg(unix)]
static LIVE: Mutex<BTreeMap<(u64, u64), Weak<Marker>>> = Mutex::new(BTreeMap::new());

#[cfg(unix)]
impl Drop for Marker {
    fn drop(&mut self) {
        // A new reader can replace a dead weak reference before this drop
        // acquires the mutex. Never remove the replacement's registration.
        if let Ok(mut live) = LIVE.lock()
            && let Some(entry) = live.get(&self.key)
            && std::ptr::eq(entry.as_ptr(), self)
        {
            live.remove(&self.key);
        }
    }
}

// Active queries may use the room reserved for transient work. When a
// query becomes a lease, count *all* live locks against the tighter limit.
pub(super) fn share(file: File) -> Option<Pin> {
    admit(file, MAX_SHARED_PINS)
}

// Use the same bounded readers for the primary runs, the lifetime of a
// lease, and its lazy supplements. Only verified pins can enter a batch.
// Losing even the last marker releases the entire batch before fallback.
pub(super) fn collect<T: Sync>(
    runs: &[T],
    pin: impl Fn(&T) -> Option<Pin> + Sync,
) -> Option<Vec<Pin>> {
    let mut pins = Vec::with_capacity(runs.len());
    read_markers(
        runs,
        |run| pin(run).ok_or_else(|| invalid("unavailable review marker")),
        |pin| {
            pins.push(pin);
            Ok(())
        },
    )
    .ok()?;
    Some(pins)
}

pub(super) fn supplement(root: &Path, source: &str, run: &Run) -> Option<Pin> {
    let (pin, sources) = run.pin_sources(root)?;
    (sources == [source]).then_some(pin)
}

pub(super) fn supplements(root: &Path, runs: &BTreeMap<String, Run>) -> Option<Vec<Pin>> {
    let inputs = runs.iter().collect::<Vec<_>>();
    collect(&inputs, |(source, run)| supplement(root, source, run))
}

#[cfg(unix)]
pub(super) fn admit(file: File, budget: usize) -> Option<Pin> {
    // Both stamps and the shared lock were checked on a fresh open. Use
    // the open file's identity so a reused path never revives an old pin.
    let metadata = file.metadata().ok()?;
    let key = (metadata.dev(), metadata.ino());
    let mut live = LIVE.lock().ok()?;
    if live.len() > budget {
        return None;
    }
    if let Some(existing) = live.get(&key).and_then(Weak::upgrade) {
        return Some(existing);
    }
    if live.len() == budget && !live.contains_key(&key) {
        return None;
    }
    let pin = Arc::new(Marker { _file: file, key });
    live.insert(key, Arc::downgrade(&pin));
    Some(pin)
}

#[cfg(not(unix))]
fn admit(file: File, _budget: usize) -> Option<Pin> {
    Some(Arc::new(Marker { _file: file }))
}

#[cfg(unix)]
pub(super) fn inherited_limit() -> Option<usize> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes the current limits into our stack value.
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit) } == -1 {
        return None;
    }
    Some(usize::try_from(limit.rlim_cur).unwrap_or(usize::MAX))
}

#[cfg(unix)]
pub(super) fn lease_budget(soft: usize) -> usize {
    // A complete index now shares its primary and lazy pins with queries.
    // Allow one full generation when 256 descriptors remain for data files,
    // temporary opens and IPC. Preserve the half-limit on smaller systems.
    let half = soft / 2;
    if soft >= MAX_PINS + 256 {
        half.clamp(MAX_PINS, MAX_SHARED_PINS)
    } else {
        half
    }
}

impl PinnedIndex {
    pub(super) fn retain(root: &Path, index: Index, selected: &Primaries) -> Option<Self> {
        #[cfg(unix)]
        let budget = lease_budget(inherited_limit()?);
        #[cfg(not(unix))]
        let budget = MAX_PINS;
        Self::retain_with_budget(root, index, selected, budget)
    }

    fn retain_with_budget(
        root: &Path,
        index: Index,
        selected: &Primaries,
        budget: usize,
    ) -> Option<Self> {
        let count = index.runs().count();
        if count > MAX_PINS.min(budget) {
            return None;
        }
        // Only the selection just made from this exact index can provide
        // verified pins. File names are unique in a validated index. Later
        // requests still reopen and check every selected primary.
        let pins = collect(&index.runs().collect::<Vec<_>>(), |run| {
            selected
                .get(&run.file)
                .cloned()
                .or_else(|| admit(run.pin(root)?, budget))
        })?;
        // A lease consisting entirely of reused pins never called admit.
        #[cfg(unix)]
        if LIVE.lock().ok()?.len() > budget {
            return None;
        }
        Some(Self { index, pins })
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "review_accelerator_pins_tests.rs"]
mod tests;
