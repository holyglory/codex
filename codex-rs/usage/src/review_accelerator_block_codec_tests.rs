use pretty_assertions::assert_eq;

use super::*;

#[test]
fn each_frame_has_a_bounded_exact_length_and_one_identity() -> Result<()> {
    let thread = "checkout";
    let mut compressor = Compressor::new(/*level*/ 1)?;
    let payload = vec![b'x'; MAX_BLOCK_BYTES];
    let (header, frame) = encode(&mut compressor, thread, &payload)?;
    assert!(frame.len() < payload.len());
    let block = |bytes: &[u8]| [&header[..], thread.as_bytes(), bytes].concat();
    assert_eq!(decode(block(&frame), thread)?.unwrap().as_ref(), payload);
    assert_eq!(decode(block(&frame), "other")?, None);
    assert!(decode(block(&frame[1..]), thread).is_err());
    assert!(decode(block(&[&frame[..], &frame[..]].concat()), thread).is_err());

    // A genuine frame can claim an oversized result even when the file is tiny.
    let oversized = vec![0; MAX_BLOCK_BYTES + 1];
    assert!(encode(&mut compressor, thread, &oversized).is_err());
    assert!(decode(block(&compressor.compress(&oversized)?), thread).is_err());
    let mut incompressible = [0; 1_024];
    blake3::Hasher::new()
        .finalize_xof()
        .fill(&mut incompressible);
    let (header, raw) = encode(&mut compressor, thread, &incompressible)?;
    assert!(matches!(raw, Cow::Borrowed(_)));
    let bytes = [&header[..], thread.as_bytes(), raw.as_ref()].concat();
    assert_eq!(decode(bytes, thread)?.unwrap().as_ref(), incompressible);
    Ok(())
}
