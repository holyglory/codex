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
    assert_eq!(ids.get(""), Some(first));
    for (index, name) in names.iter().enumerate().rev() {
        let id = index as u32 + 1;
        assert_eq!(ids.intern(name)?, id);
        assert_eq!(ids.get(name), Some(id));
        assert_eq!(ids.name(id), name);
    }
    Ok(())
}
