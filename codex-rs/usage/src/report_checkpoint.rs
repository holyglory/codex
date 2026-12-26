//! Length-delimited private sections for a single verified chat prefix.
//! The outer storage layer authenticates the complete file before decoding.
use crate::Result;
use crate::read_cancel::check;
use crate::review_state::invalid;

pub(crate) const MAX_BYTES: usize = 64 << 20;

pub(crate) fn put(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    check()?;
    if bytes.len().saturating_add(4) > MAX_BYTES.saturating_sub(out.len()) {
        return Err(invalid("review checkpoint too large"));
    }
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn take<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    check()?;
    let (length, rest) = input
        .split_first_chunk::<4>()
        .ok_or_else(|| invalid("missing review checkpoint section"))?;
    let length = u32::from_le_bytes(*length) as usize;
    if input.len() > MAX_BYTES || length > rest.len() {
        return Err(invalid("invalid review checkpoint length"));
    }
    let (section, rest) = rest.split_at(length);
    *input = rest;
    Ok(section)
}

pub(crate) fn put_json<T: serde::Serialize + ?Sized>(out: &mut Vec<u8>, value: &T) -> Result<()> {
    // Stream straight into the bounded output, reserving the length first.
    use std::io::Write;
    let offset = out.len();
    put(out, &[])?;
    struct Limited<'a>(&'a mut Vec<u8>);
    impl Write for Limited<'_> {
        fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
            if data.len() > MAX_BYTES.saturating_sub(self.0.len()) {
                return Err(std::io::Error::other("review checkpoint too large"));
            }
            self.0.extend_from_slice(data);
            Ok(data.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Limited(out), value)?;
    let length = out.len() - offset - 4;
    out[offset..offset + 4].copy_from_slice(&(length as u32).to_le_bytes());
    Ok(())
}

pub(crate) fn take_json<T: serde::de::DeserializeOwned>(input: &mut &[u8]) -> Result<T> {
    Ok(serde_json::from_slice(take(input)?)?)
}
