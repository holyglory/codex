use pretty_assertions::assert_eq;

use super::*;
use crate::Result;
use crate::review_accelerator::storage;

#[test]
fn hints_stop_at_the_byte_budget_and_skip_replaced_files() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    let mut writer = storage::Writer::acquire(root)?.unwrap();
    let run = writer.write_run(
        storage::Contents::IdFilter,
        &mut ["source.parquet".into()],
        /*rows*/ 1,
        /*first*/ 1,
        /*last*/ 1,
        |path| {
            crate::storage_file::create_new(path)?.set_len(3 * CHUNK_BYTES)?;
            Ok(())
        },
    )?;
    drop(writer);

    // Record requested ranges without making any assumptions about how
    // much data a particular filesystem decides to keep in cache.
    let hints = |deadline| {
        let mut observed = Vec::new();
        advise(
            root,
            std::iter::once((&run, CHUNK_BYTES..run.data_bytes())),
            CHUNK_BYTES + 7,
            deadline,
            |_, offset, len| {
                observed.push((offset, len.get()));
                Ok(())
            },
        );
        observed
    };
    assert!(hints(Instant::now()).is_empty());
    let deadline = Instant::now() + Duration::from_secs(/*secs*/ 30);
    assert_eq!(
        hints(deadline),
        [
            (0, MARKER_BYTES.get()),
            (CHUNK_BYTES, CHUNK_BYTES),
            (2 * CHUNK_BYTES, 7),
        ]
    );
    std::fs::write(root.join("segments").join(&run.file), b"replaced")?;
    assert!(hints(deadline).is_empty());
    Ok(())
}
