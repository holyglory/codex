use super::*;

// This boundary is independent of the host filesystem's actual capacity.
#[test]
fn space_for_the_replacement_manifest_must_remain_after_the_descriptor_write() {
    let slot = ProjectionSlot {
        name: "unpublished".into(),
        manifest_bytes: 95_000_000,
    };
    let available = FREE_RESERVE + 95_000_000 + 94_820_000;
    slot.check_space(available, /*bytes*/ 94_820_000)
        .expect("exact fit");
    assert!(matches!(slot.check_space(available, /*bytes*/ 94_820_001),
        Err(crate::StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull));
}
