use pretty_assertions::assert_eq;

use super::*;

#[test]
fn exact_ids_survive_fingerprint_collisions_and_growth() -> Result<()> {
    let mut ids = Ids::new(/*expected*/ 0);
    let first = ids.intern("")?;
    // Exercise the same probe with an intentionally identical fingerprint.
    // Randomly generated collisions would make this check nondeterministic.
    let hash = ids.hashes.hash_one("") as u32;
    let distinct = ids.position("α", hash);
    assert_eq!(ids.slots[distinct].id, EMPTY);

    let names = (0..512).map(|id| format!("α-{id}")).collect::<Vec<_>>();
    for (index, name) in names.iter().enumerate() {
        assert_eq!(ids.intern(name)?, index as u32 + 1);
    }
    let mut saved = Vec::new();
    ids.save(&mut saved)?;
    let mut input = saved.as_slice();
    let mut ids = Ids::restore(&mut input, names.len() + 1)?;
    assert!(input.is_empty());
    // Growth after restore must move only the appended slots. The empty
    // string and multibyte names keep their original indices.
    for i in 0..512 {
        assert_eq!(ids.intern(&format!("new-{i}"))?, 513 + i);
    }
    assert_eq!(ids.get(""), Some(first));
    for (index, name) in names.iter().enumerate().rev() {
        let id = index as u32 + 1;
        assert_eq!(ids.intern(name)?, id);
        assert_eq!(ids.get(name), Some(id));
        assert_eq!(ids.name(id), name);
    }
    // Reject an out-of-range order index, even with well-formed lengths.
    let last = saved.len() - 4;
    saved[last..].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(Ids::restore(&mut saved.as_slice(), names.len() + 1).is_err());
    Ok(())
}
