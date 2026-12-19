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
    let mut resaved = Vec::new();
    ids.save(&mut resaved)?;
    assert_eq!(resaved, saved);
    // Both restored and appended names keep their original indices when
    // the shared table grows, including empty and multibyte identifiers.
    for i in 0..4096 {
        assert_eq!(ids.intern(&format!("new-{i}"))?, 513 + i);
    }
    for i in 0..4096 {
        assert_eq!(ids.get(&format!("new-{i}")), Some(513 + i));
    }
    assert_eq!(ids.get(""), Some(first));
    for (index, name) in names.iter().enumerate().rev() {
        let id = index as u32 + 1;
        assert_eq!(ids.intern(name)?, id);
        assert_eq!(ids.get(name), Some(id));
        assert_eq!(ids.name(id), name);
        assert_eq!(ids.byte_len(id), name.len());
    }
    // A valid section length does not guarantee distinct IDs, valid UTF-8
    // boundaries or full consumption of the text.
    for (text, ends) in [
        ("αα", [2_u32, 4]),
        ("αβ", [1, 4]),
        ("abc", [2, 1]),
        ("abc", [1, 2]),
        ("abc", [1, u32::MAX]),
    ] {
        let mut malformed = Vec::new();
        put(&mut malformed, text.as_bytes())?;
        put(&mut malformed, ends.map(u32::to_le_bytes).as_flattened())?;
        assert!(Ids::restore(&mut malformed.as_slice(), ends.len()).is_err());
    }
    Ok(())
}
