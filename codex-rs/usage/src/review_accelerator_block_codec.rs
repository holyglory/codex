//! One independently readable payload per thread block. The checked
//! header carries the codec bit and the full thread length. The frame
//! carries its own decoded length, so small raw blocks do not grow.
use std::borrow::Cow;

use bytes::Bytes;
use zstd::bulk::Compressor;
use zstd::bulk::Decompressor;
use zstd::zstd_safe;

use super::MAX_BLOCK_BYTES;
use super::MAX_THREAD;
use crate::Result;
use crate::review_state::invalid;

const ZSTD: u32 = 1 << 31;

pub(super) fn encode<'a>(
    compressor: &mut Compressor<'_>,
    thread: &str,
    payload: &'a [u8],
) -> Result<([u8; 4], Cow<'a, [u8]>)> {
    if thread.len() > MAX_THREAD || !(1..=MAX_BLOCK_BYTES).contains(&payload.len()) {
        return Err(invalid("thread block exceeds storage budget"));
    }
    let length = thread.len() as u32;
    if payload.len() >= 256 {
        let frame = compressor.compress(payload)?;
        if frame.len() < payload.len() {
            return Ok(((length | ZSTD).to_le_bytes(), Cow::Owned(frame)));
        }
    }
    Ok((length.to_le_bytes(), Cow::Borrowed(payload)))
}

pub(super) fn decode(block: Vec<u8>, thread: &str) -> Result<Option<Bytes>> {
    let malformed = || invalid("invalid review thread block");
    let header = u32::from_le_bytes(*block.first_chunk().ok_or_else(malformed)?);
    let length = (header & !ZSTD) as usize;
    if length > MAX_THREAD || length + 4 >= block.len() {
        return Err(malformed());
    }
    let start = 4 + length;
    // A hash collision is a candidate only, never a match.
    if &block[4..start] != thread.as_bytes() {
        return Ok(None);
    }
    let payload = &block[start..];
    if payload.len() > MAX_BLOCK_BYTES {
        return Err(malformed());
    }
    if header & ZSTD == 0 {
        return Ok(Some(Bytes::from(block).slice(start..)));
    }
    // Reject oversized or unknown lengths before allocating, and reject
    // extra frames even when their combined output would fit.
    let size = zstd_safe::get_frame_content_size(payload)
        .ok()
        .flatten()
        .and_then(|size| usize::try_from(size).ok())
        .filter(|size| (1..=MAX_BLOCK_BYTES).contains(size))
        .ok_or_else(malformed)?;
    if zstd_safe::find_frame_compressed_size(payload) != Ok(payload.len()) {
        return Err(malformed());
    }
    let mut decoder = Decompressor::new()?;
    decoder.window_log_max(MAX_BLOCK_BYTES.ilog2())?;
    let decoded = decoder.decompress(payload, size)?;
    if decoded.len() != size {
        return Err(malformed());
    }
    Ok(Some(Bytes::from(decoded)))
}

#[cfg(test)]
#[path = "review_accelerator_block_codec_tests.rs"]
mod tests;
