//! A tree can touch hundreds of tiny, neighboring blocks in one run.
//! Seek in physical order and verify each selected block independently.
use std::fs::File;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::ops::Range;
use std::path::Path;

use super::KEY_BYTES;
use super::MAX_BLOCK_BYTES;
use super::MAX_DIRECTORY;
use super::RECORD;
use super::Run;
use super::codec;
use super::directory_tail;
use super::read_directory;
use crate::Result;
use crate::review_state::invalid;

struct Address<'a> {
    thread: &'a str,
    range: Range<u64>,
    checksum: [u8; 32],
}

type Batch<'a> = Vec<(&'a str, bytes::Bytes)>;

pub(super) fn read_blocks<'a>(
    root: &Path,
    run: &Run,
    keys: &[(&'a str, [u8; KEY_BYTES])],
    check: &impl Fn() -> Result<()>,
    emit: &mut dyn FnMut(Batch<'a>) -> Result<()>,
) -> Result<()> {
    check()?;
    let mut file = File::open(root.join("segments").join(&run.file))?;
    let bytes = run.data_bytes();
    let directory = read_directory(&mut file, bytes, directory_tail(bytes), |_| Ok(()))?;
    let mut addresses = Vec::new();
    for &(thread, key) in keys {
        directory.visit(&key, |range, checksum| {
            if addresses.len() >= MAX_DIRECTORY / RECORD {
                return Err(invalid("too many review thread addresses"));
            }
            addresses.push(Address {
                thread,
                range,
                checksum: checksum.try_into().map_err(|_| invalid("invalid block digest"))?,
            });
            Ok(())
        })?;
    }
    if keys.len() > 1 {
        addresses.sort_unstable_by_key(|row| row.range.start);
    }

    // Bound both the largest span and the total extra input per file.
    // Never parse or return the contents of a gap between selected ranges.
    let mut gaps = 256 << 10;
    let mut pending = addresses.as_slice();
    let mut batch = Vec::new();
    let mut queued = 0;
    while let Some(first) = pending.first() {
        check()?;
        let start = first.range.start;
        let mut end = first.range.end;
        let mut count = 1;
        for next in &pending[1..] {
            let gap = next.range.start.saturating_sub(end);
            if keys.len() == 1 || gap > gaps || gap > 64 << 10 || next.range.end > start + (2 << 20) {
                break;
            }
            end = end.max(next.range.end);
            gaps -= gap;
            count += 1;
        }
        let (group, rest) = pending.split_at(count);
        pending = rest;
        // The trailer read often already includes the last few payloads.
        let buffered = directory.start - directory.skip as u64;
        let mut span = if start >= buffered {
            directory.buffer[(start - buffered) as usize..(end - buffered) as usize].to_vec()
        } else {
            file.seek(SeekFrom::Start(start))?;
            let mut span = vec![0; (end - start) as usize];
            file.read_exact(&mut span)?;
            span
        };
        for address in group {
            check()?;
            let range = &address.range;
            let block = if count == 1 {
                std::mem::take(&mut span)
            } else {
                span[(range.start - start) as usize..(range.end - start) as usize].to_vec()
            };
            if blake3::hash(&block).as_bytes() != &address.checksum {
                return Err(invalid("damaged review thread block"));
            }
            let Some(payload) = codec::decode(block, address.thread)? else { continue };
            if keys.len() == 1 {
                emit(vec![(address.thread, payload)])?;
                continue;
            }
            // A reader must be able to fetch the rest of a sparse run while
            // the caller drains an earlier file. Charge decompressed bytes.
            if !batch.is_empty() && (queued + payload.len() > MAX_BLOCK_BYTES || batch.len() >= 128) {
                emit(std::mem::take(&mut batch))?;
                queued = 0;
            }
            queued += payload.len();
            batch.push((address.thread, payload));
        }
    }
    if !batch.is_empty() {
        emit(batch)?;
    }
    Ok(())
}
