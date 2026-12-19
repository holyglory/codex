//! Optional thread-local blocks for a single immutable timeline or
//! measurement run. A reader must pin the original selection, its typed
//! supplement and this whole block file. Never mix two generations.
use std::collections::BTreeMap;
use std::fs::File;
use std::io::BufWriter;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::path::Path;
use std::sync::mpsc;
use std::time::Duration;
use std::time::Instant;

use super::Index;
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

pub(crate) const MAX_BLOCK_BYTES: usize = 4 << 20;
const MAX_DIRECTORY: usize = 4 << 20;
const MAX_THREAD: usize = 4096;
const TRAILER: u64 = 36;
const KEY_BYTES: usize = 16;
const RECORD: usize = KEY_BYTES + 4 + 4 + 32;

pub(crate) struct ThreadWriter {
    file: BufWriter<File>,
    directory: Vec<[u8; RECORD]>,
    length: u64,
}

impl ThreadWriter {
    pub(crate) fn append(&mut self, thread: &str, payload: &[u8]) -> Result<()> {
        check()?;
        let size = thread.len().saturating_add(4).saturating_add(payload.len());
        let next = self.length.saturating_add(size as u64);
        let directory = (self.directory.len() + 1) * RECORD;
        if thread.len() > MAX_THREAD
            || payload.is_empty()
            || payload.len() > MAX_BLOCK_BYTES
            || directory > MAX_DIRECTORY
            || next.saturating_add(directory as u64 + TRAILER) > storage::MAX_OUTPUT
        {
            return Err(invalid("thread block exceeds storage budget"));
        }
        let mut record = [0; RECORD];
        record[..KEY_BYTES]
            .copy_from_slice(&blake3::hash(thread.as_bytes()).as_bytes()[..KEY_BYTES]);
        record[16..20].copy_from_slice(&(self.length as u32).to_le_bytes());
        record[20..24].copy_from_slice(&(size as u32).to_le_bytes());
        let header = (thread.len() as u32).to_le_bytes();
        let mut digest = blake3::Hasher::new();
        for part in [&header[..], thread.as_bytes(), payload] {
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
/// A reader holds at most one directory, one queued block and one in progress.
pub(super) fn read_ordered<T: Sync, U: Send>(
    files: &[T],
    read: impl Fn(&T, &mut dyn FnMut(U) -> Result<()>) -> Result<()> + Sync,
    mut visit: impl FnMut(U) -> Result<()>,
) -> Result<()> {
    const READERS: usize = 8;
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

pub(crate) struct Blocks<'a> {
    root: &'a Path,
    thread: &'a str,
    files: Vec<(&'a Run, File)>,
}

impl Blocks<'_> {
    pub(crate) fn visit(&self, mut visit: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        let hash = blake3::hash(self.thread.as_bytes());
        let key = &hash.as_bytes()[..KEY_BYTES];
        read_ordered(
            &self.files,
            |(run, _pin), emit| read_blocks(self.root, run, key, emit),
            |block| {
                let length = read_size(&block[..4]);
                if length > MAX_THREAD || length + 4 >= block.len() {
                    return Err(invalid("invalid review thread identity"));
                }
                // A hash collision is a candidate only, never a match.
                if &block[4..4 + length] == self.thread.as_bytes() {
                    visit(&block[4 + length..])?;
                }
                Ok(())
            },
        )
    }
}

fn read_blocks(
    root: &Path,
    run: &Run,
    key: &[u8],
    emit: &mut dyn FnMut(Vec<u8>) -> Result<()>,
) -> Result<()> {
    let mut file = File::open(root.join("segments").join(&run.file))?;
    // Read the trailer and usually the entire directory in one I/O. Small
    // measurement runs have much shorter directories than large timelines.
    let bytes = run.data_bytes();
    let tail = bytes.min(if bytes <= 8 << 20 {
        16 << 10
    } else {
        128 << 10
    });
    if tail < TRAILER || file.seek(SeekFrom::End(-(tail as i64)))? != bytes - tail {
        return Err(invalid("invalid review thread directory"));
    }
    let mut buffer = vec![0; tail as usize];
    file.read_exact(&mut buffer)?;
    let (suffix, trailer) = buffer.split_at((tail - TRAILER) as usize);
    let length = read_size(&trailer[32..]);
    let end = bytes - TRAILER;
    if length > MAX_DIRECTORY || length as u64 > end || !length.is_multiple_of(RECORD) {
        return Err(invalid("invalid review thread directory"));
    }
    let start = end - length as u64;
    let mut extended;
    let directory = if length <= suffix.len() {
        &suffix[suffix.len() - length..]
    } else {
        extended = vec![0; length];
        let (prefix, rest) = extended.split_at_mut(length - suffix.len());
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(prefix)?;
        rest.copy_from_slice(suffix);
        &extended[..]
    };
    if blake3::hash(directory).as_bytes() != &trailer[..32] {
        return Err(invalid("damaged review thread directory"));
    }
    let (records, _) = directory.as_chunks::<RECORD>();
    let lower = records.partition_point(|record| &record[..KEY_BYTES] < key);
    for record in records[lower..]
        .iter()
        .take_while(|record| &record[..KEY_BYTES] == key)
    {
        let offset = read_size(&record[16..20]) as u64;
        let size = read_size(&record[20..24]);
        if !(5..=MAX_BLOCK_BYTES + MAX_THREAD + 4).contains(&size) || offset + size as u64 > start {
            return Err(invalid("invalid review thread address"));
        }
        file.seek(SeekFrom::Start(offset))?;
        let mut block = vec![0; size];
        file.read_exact(&mut block)?;
        if blake3::hash(&block).as_bytes() != &record[24..] {
            return Err(invalid("damaged review thread block"));
        }
        emit(block)?;
    }
    Ok(())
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
                    && run.pin(writer.root).is_some()
                    && run
                        .sources(writer.root)
                        .is_ok_and(|v| v == [source.file.as_str()])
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
                    let mut sink = ThreadWriter {
                        file: BufWriter::new(crate::storage_file::create_new(path)?),
                        directory: Vec::new(),
                        length: 0,
                    };
                    match kind {
                        Kind::Operations => packed_operations::pack(&input, &mut sink)?,
                        Kind::Metrics => packed_metrics::pack(&input, &mut sink)?,
                    }
                    sink.finish()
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
        if files.is_empty() {
            return None;
        }
        let mut pinned = Vec::with_capacity(files.len());
        let available = &self.blocks.0;
        read_ordered(
            files,
            |file, emit| {
                let run = available
                    .get(file)
                    .ok_or_else(|| invalid("missing review block"))?;
                let pin = run
                    .pin(root)
                    .ok_or_else(|| invalid("unavailable review block"))?;
                if run.sources(root)? != [file.as_str()] {
                    return Err(invalid("invalid review block source"));
                }
                emit((run, pin))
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
