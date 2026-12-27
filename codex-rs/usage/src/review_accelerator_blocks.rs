//! Optional thread-local blocks for a single immutable run. A reader must
//! pin the original selection, any typed supplement and the whole block
//! file. Never mix two generations.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs::File;
use std::io::BufWriter;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use super::Index;
use super::Pin;
use super::Run;
use super::Selection;
use super::storage;
use super::storage::Contents;
use super::storage::Writer;
use crate::Result;
use crate::read_cancel::check;
use crate::report_query::packed_metrics;
use crate::report_query::packed_operations;
use crate::review_state::invalid;

#[path = "review_accelerator_block_codec.rs"]
mod codec;
#[path = "review_accelerator_block_reads.rs"]
mod reads;

pub(crate) const MAX_BLOCK_BYTES: usize = 4 << 20;
const MAX_DIRECTORY: usize = 4 << 20;
const MAX_THREAD: usize = 4096;
pub(super) const TRAILER: u64 = 36;
const KEY_BYTES: usize = 16;
const RECORD: usize = KEY_BYTES + 4 + 4 + 32;
const READERS: usize = 8;

pub(super) fn thread_key(thread: &str) -> [u8; KEY_BYTES] {
    let mut key = [0; KEY_BYTES];
    key.copy_from_slice(&blake3::hash(thread.as_bytes()).as_bytes()[..KEY_BYTES]);
    key
}

pub(crate) struct ThreadWriter {
    file: BufWriter<File>,
    compressor: zstd::bulk::Compressor<'static>,
    directory: Vec<[u8; RECORD]>,
    length: u64,
    limit: u64,
}

impl ThreadWriter {
    pub(super) fn write(path: &Path, pack: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        Self::write_bounded(path, storage::MAX_OUTPUT, pack)
    }

    pub(super) fn write_bounded(
        path: &Path,
        limit: u64,
        pack: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<()> {
        let mut sink = Self {
            file: BufWriter::new(crate::storage_file::create_new(path)?),
            compressor: zstd::bulk::Compressor::new(/*level*/ 1)?,
            directory: Vec::new(),
            length: 0,
            limit: limit.min(storage::MAX_OUTPUT),
        };
        pack(&mut sink)?;
        sink.finish()
    }

    pub(crate) fn append(&mut self, thread: &str, payload: &[u8]) -> Result<()> {
        check()?;
        let (header, payload) = codec::encode(&mut self.compressor, thread, payload)?;
        let size = thread.len() + header.len() + payload.len();
        let next = self.length.saturating_add(size as u64);
        let directory = (self.directory.len() + 1) * RECORD;
        if directory > MAX_DIRECTORY || next.saturating_add(directory as u64 + TRAILER) > self.limit
        {
            return Err(invalid("thread block exceeds storage budget"));
        }
        let mut record = [0; RECORD];
        record[..KEY_BYTES].copy_from_slice(&thread_key(thread));
        record[16..20].copy_from_slice(&(self.length as u32).to_le_bytes());
        record[20..24].copy_from_slice(&(size as u32).to_le_bytes());
        let mut digest = blake3::Hasher::new();
        for part in [&header[..], thread.as_bytes(), payload.as_ref()] {
            digest.update(part);
            self.file.write_all(part)?;
        }
        record[24..].copy_from_slice(digest.finalize().as_bytes());
        self.directory.push(record);
        self.length = next;
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        self.directory
            .sort_by(|a, b| a[..KEY_BYTES].cmp(&b[..KEY_BYTES]));
        let directory = self.directory.as_flattened();
        self.file.write_all(directory)?;
        self.file.write_all(blake3::hash(directory).as_bytes())?;
        self.file
            .write_all(&(directory.len() as u32).to_le_bytes())?;
        self.file.flush()?;
        Ok(())
    }
}

fn read_size(bytes: &[u8]) -> usize {
    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize
}

/// Stripe files across a fixed number of readers. Each sends its results
/// followed by an end-of-file marker, including for an empty match. Draining
/// the channels in turn preserves both file order and order within a file.
/// Each channel queues one result, either a block or a bounded batch.
/// Callers bound their own read buffers and retained results separately.
pub(crate) fn read_ordered<T: Sync, U: Send>(
    files: &[T],
    read: impl Fn(&T, &mut dyn FnMut(U) -> Result<()>) -> Result<()> + Sync,
    mut visit: impl FnMut(U) -> Result<()>,
) -> Result<()> {
    check()?;
    if let [file] = files {
        read(file, &mut |value| {
            check()?;
            visit(value)
        })?;
        return check();
    }

    let count = files.len().min(READERS);
    std::thread::scope(|scope| {
        let mut receivers = Vec::with_capacity(count);
        for offset in 0..count {
            let (send, receive) = mpsc::sync_channel(/*bound*/ 1);
            let read = &read;
            std::thread::Builder::new()
                .name("usage-review-block".into())
                .spawn_scoped(scope, move || {
                    for file in files[offset..].iter().step_by(count) {
                        let result = read(file, &mut |value| {
                            send.send(Ok(Some(value)))
                                .map_err(|_| invalid("review block reader stopped"))
                        });
                        let failed = result.is_err();
                        if send.send(result.map(|()| None)).is_err() || failed {
                            break;
                        }
                    }
                })?;
            receivers.push(receive);
        }
        // Cancellation is local to the caller. Dropping every receiver on
        // early return unblocks all sends before the scoped threads join.
        for receiver in receivers.iter().cycle().take(files.len()) {
            loop {
                check()?;
                match receiver.recv_timeout(Duration::from_millis(10)) {
                    Ok(result) => {
                        let Some(value) = result? else { break };
                        check()?;
                        visit(value)?;
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        return Err(invalid("review block reader exited early"));
                    }
                }
            }
        }
        check()
    })
}

/// Batch only small marker results such as pins. Eight readers can each
/// prepare one group while the caller drains another in selection order.
/// Keep block payloads on the per-file streaming path in `read_ordered`.
pub(super) fn read_markers<'a, T: Sync, U: Send>(
    items: &'a [T],
    read: impl Fn(&'a T) -> Result<U> + Sync,
    mut visit: impl FnMut(U) -> Result<()>,
) -> Result<()> {
    if items.len() <= 2 {
        for item in items {
            check()?;
            let value = read(item)?;
            check()?;
            visit(value)?;
        }
        return check();
    }
    let check_request = crate::read_cancel::scoped_check();
    // Keep short lists of operation markers spread across readers instead
    // of queuing an entire group behind its first cold read.
    let group = items.len().div_ceil(READERS).min(8);
    let groups = items.chunks(group).collect::<Vec<_>>();
    read_ordered(
        &groups,
        |&group, emit| {
            let mut values = Vec::with_capacity(group.len());
            for item in group {
                check_request()?;
                values.push(read(item)?);
            }
            emit(values)
        },
        |values| {
            for value in values {
                check()?;
                visit(value)?;
            }
            Ok(())
        },
    )
}

pub(crate) struct Blocks<'a> {
    root: &'a Path,
    thread: &'a str,
    files: Vec<(&'a Run, Pin)>,
}

pub(super) fn scope_keys<'a>(
    thread: &'a str,
    members: Option<&'a BTreeSet<String>>,
) -> Vec<(&'a str, [u8; KEY_BYTES])> {
    let mut keys = vec![(thread, thread_key(thread))];
    if let Some(members) = members {
        keys.extend(
            members
                .iter()
                .filter(|id| id.as_str() != thread)
                .map(|id| (id.as_str(), thread_key(id))),
        );
    }
    keys
}

impl Blocks<'_> {
    pub(crate) fn visit(&self, mut visit: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        self.visit_scope(
            /*members*/ None,
            /*covered*/ 0,
            |_, block| visit(block),
        )
    }

    /// Open each file and validate its directory once for the entire scope.
    /// A checkpoint covers only its own thread, never the other members.
    pub(crate) fn visit_scope(
        &self,
        members: Option<&BTreeSet<String>>,
        covered: usize,
        mut visit: impl FnMut(&str, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let keys = scope_keys(self.thread, members);
        let files = self.files.iter().enumerate().collect::<Vec<_>>();
        let check_request = crate::read_cancel::scoped_check();
        read_ordered(
            &files,
            |&(index, (run, _pin)), emit| {
                let skip = usize::from(index < covered);
                reads::read_blocks(
                    self.root,
                    run,
                    &keys[skip..],
                    &check_request,
                    /*stats*/ None,
                    &mut |batch| {
                        emit(batch)?;
                        Ok(std::ops::ControlFlow::Continue(()))
                    },
                )
            },
            |batch| {
                for (thread, block) in batch {
                    check()?;
                    visit(thread, &block)?;
                }
                Ok(())
            },
        )
    }
}

// Read the trailer and usually the entire directory in one I/O. Small
// measurement runs have much shorter directories than large timelines.
pub(super) fn directory_tail(bytes: u64) -> u64 {
    bytes.min(if bytes <= 8 << 20 {
        16 << 10
    } else {
        128 << 10
    })
}

pub(super) struct Directory {
    buffer: Vec<u8>,
    skip: usize,
    start: u64,
}

/// Maintenance starts with just the trailer and charges every read before
/// allocation. Foreground reads keep the usual single tail read.
pub(super) fn read_directory(
    file: &mut File,
    bytes: u64,
    tail: u64,
    mut reserve: impl FnMut(u64) -> Result<()>,
) -> Result<Directory> {
    if tail < TRAILER || tail > bytes || file.seek(SeekFrom::End(-(tail as i64)))? != bytes - tail {
        return Err(invalid("invalid review thread directory"));
    }
    reserve(tail)?;
    let mut buffer = vec![0; tail as usize];
    file.read_exact(&mut buffer)?;
    let mut trailer = [0; TRAILER as usize];
    let suffix = (tail - TRAILER) as usize;
    trailer.copy_from_slice(&buffer[suffix..]);
    buffer.truncate(suffix);
    let length = read_size(&trailer[32..]);
    let end = bytes - TRAILER;
    if length > MAX_DIRECTORY || length as u64 > end || !length.is_multiple_of(RECORD) {
        return Err(invalid("invalid review thread directory"));
    }
    let start = end - length as u64;
    if length > suffix {
        reserve((length - suffix) as u64)?;
        let mut extended = vec![0; length];
        let (prefix, rest) = extended.split_at_mut(length - suffix);
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(prefix)?;
        rest.copy_from_slice(&buffer);
        buffer = extended;
    }
    let skip = buffer.len() - length;
    if blake3::hash(&buffer[skip..]).as_bytes() != &trailer[..32] {
        return Err(invalid("damaged review thread directory"));
    }
    Ok(Directory {
        buffer,
        skip,
        start,
    })
}

impl Directory {
    pub(super) fn visit(
        &self,
        key: &[u8],
        mut visit: impl FnMut(Range<u64>, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let (records, _) = self.buffer[self.skip..].as_chunks::<RECORD>();
        let lower = records.partition_point(|record| &record[..KEY_BYTES] < key);
        for record in records[lower..]
            .iter()
            .take_while(|record| &record[..KEY_BYTES] == key)
        {
            let offset = read_size(&record[16..20]) as u64;
            let size = read_size(&record[20..24]);
            let end = offset + size as u64;
            if !(5..=MAX_BLOCK_BYTES + MAX_THREAD + 4).contains(&size) || end > self.start {
                return Err(invalid("invalid review thread address"));
            }
            visit(offset..end, &record[24..])?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Kind {
    Operations,
    Metrics,
}

impl Kind {
    fn key(self, run: &Run) -> Result<String> {
        let (name, version) = match self {
            Self::Operations => ("operations", packed_operations::VERSION),
            Self::Metrics => ("measurements", packed_metrics::VERSION),
        };
        storage::digest(&("thread-block-v1", name, version, run))
    }
}

impl Index {
    /// Advisory order only. Timelines contain the scattered operation
    /// blocks, so put them ahead of the more numerous measurement runs.
    #[cfg(any(target_os = "linux", target_os = "android", target_os = "freebsd"))]
    pub(super) fn hint_runs(&self, limit: usize) -> impl Iterator<Item = (&Run, &Run)> {
        [
            (Kind::Operations, &self.timelines),
            (Kind::Metrics, &self.measurements),
        ]
        .into_iter()
        .flat_map(|(kind, sources)| sources.values().map(move |run| (kind, run)))
        .take(limit)
        .filter_map(move |(kind, source)| Some((source, self.blocks.get(&kind.key(source).ok()?)?)))
    }

    pub(super) fn refresh_blocks(
        &mut self,
        writer: &mut Writer<'_>,
        started: Instant,
        budget: Duration,
    ) -> Result<bool> {
        let mut old = std::mem::take(&mut self.blocks);
        let mut pending = Vec::new();
        for (kind, sources) in [
            (Kind::Operations, &self.timelines),
            (Kind::Metrics, &self.measurements),
        ] {
            for source in sources.values() {
                let key = kind.key(source)?;
                if let Some(run) = old.remove(&key)
                    && run.rows == source.rows
                    && run
                        .pin_sources(writer.root)
                        .is_some_and(|(_pin, sources)| sources == [source.file.as_str()])
                {
                    self.blocks.insert(key, run);
                } else {
                    pending.push((kind, key, source));
                }
            }
        }
        for (kind, key, source) in pending {
            if writer.full() {
                return Ok(false);
            }
            if started.elapsed() >= budget {
                return Ok(true);
            }
            let input = writer.root.join("segments").join(&source.file);
            let run = writer.write_run(
                Contents::Blocks,
                &mut [source.file.clone()],
                source.rows,
                source.first,
                source.last,
                |path| {
                    ThreadWriter::write(path, |sink| match kind {
                        Kind::Operations => packed_operations::pack(&input, sink),
                        Kind::Metrics => packed_metrics::pack(&input, sink),
                    })
                },
            )?;
            self.blocks.insert(key, run);
        }
        Ok(false)
    }
}

#[derive(Default)]
pub(super) struct Inputs(BTreeMap<String, Run>);

impl Inputs {
    pub(super) fn identities(&self, files: &[String]) -> Option<Vec<&Run>> {
        files.iter().map(|file| self.0.get(file)).collect()
    }

    pub(super) fn new(index: &mut Index) -> Self {
        let mut blocks = Self::default();
        for (kind, sources) in [
            (Kind::Operations, &index.timelines),
            (Kind::Metrics, &index.measurements),
        ] {
            for source in sources.values() {
                if let Ok(key) = kind.key(source)
                    && let Some(run) = index.blocks.remove(&key)
                    && run.rows == source.rows
                    && run.first == source.first
                    && run.last == source.last
                {
                    blocks.0.insert(source.file.clone(), run);
                }
            }
        }
        blocks
    }
}

impl Selection {
    /// Files are the exact ordered supplements already validated and pinned
    /// by the selection, never an untrusted file list received from a caller.
    pub(crate) fn blocks<'a>(
        &'a self,
        root: &'a Path,
        thread: &'a str,
        files: &[String],
    ) -> Option<Blocks<'a>> {
        Blocks::open(root, thread, files, &self.blocks.0)
    }
}

impl<'a> Blocks<'a> {
    pub(super) fn open(
        root: &'a Path,
        thread: &'a str,
        files: &[String],
        available: &'a BTreeMap<String, Run>,
    ) -> Option<Self> {
        if files.is_empty() {
            return None;
        }
        let mut pinned = Vec::with_capacity(files.len());
        read_markers(
            files,
            |file| {
                let run = available
                    .get(file)
                    .ok_or_else(|| invalid("missing review block"))?;
                let (pin, sources) = run
                    .pin_sources(root)
                    .ok_or_else(|| invalid("unavailable review block"))?;
                if sources != [file.as_str()] {
                    return Err(invalid("invalid review block source"));
                }
                Ok((run, pin))
            },
            |entry| {
                pinned.push(entry);
                Ok(())
            },
        )
        .ok()?;
        Some(Blocks {
            root,
            thread,
            files: pinned,
        })
    }
}
