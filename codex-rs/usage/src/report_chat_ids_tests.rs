use pretty_assertions::assert_eq;

use super::*;

#[test]
fn exact_ids_survive_fingerprint_collisions_and_growth() -> Result<()> {
    let mut ids = Ids::new(/*expected*/ 0);
    let first = ids.intern("")?;
    // Exercise the same probe with an intentionally identical fingerprint.
    // Randomly generated collisions would make this check nondeterministic.
    let hash = ids.tail.hashes.hash_one("") as u32;
    let distinct = ids.tail.position("α", hash);
    assert_eq!(ids.tail.slots[distinct].id, EMPTY);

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
    // The restored table spans four regions. With more entries than their
    // combined buffer capacity, at least one must flush before the end.
    let appended = 4 * BUFFER_SLOTS as u32;
    for i in 0..appended {
        assert_eq!(ids.intern(&format!("new-{i}"))?, 513 + i);
        assert_eq!(ids.get(&format!("new-{i}")), Some(513 + i));
    }
    let mut independent = Ids::restore(&mut saved.as_slice(), names.len() + 1)?;
    assert_eq!(independent.get("new-0"), None);
    assert_eq!(independent.intern("other")?, 513);
    assert_eq!(ids.get("other"), None);
    let mut extended = Vec::new();
    ids.save(&mut extended)?;
    let count = names.len() + 1 + appended as usize;
    let mut ids = Ids::restore(&mut extended.as_slice(), count)?;
    let mut round_trip = Vec::new();
    ids.save(&mut round_trip)?;
    assert_eq!(round_trip, extended);
    for i in 0..appended {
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
    // A final empty name duplicates ID zero, even after earlier flushes.
    let prefix = ids.prefix.as_ref().unwrap();
    let mut ends = prefix.offsets[1..].to_vec();
    ends.push((prefix.text.len() as u32).to_le_bytes());
    assert!(Index::decode(prefix.text.as_bytes(), &ends).is_err());

    // Force a probe across the last slot of a region. Different strings
    // with an identical fingerprint survive, including across flushes.
    let hash = (REGION_SLOTS - 1) as u32;
    let mut collision = Index::with_capacity(count, /*text_bytes*/ 3);
    collision.text.push_str("aba");
    collision
        .offsets
        .extend([1_u32, 2, 3].map(u32::to_le_bytes));
    let mut buffer = vec![Slot { hash, id: 0 }, Slot { hash, id: 1 }];
    collision.flush(&mut buffer)?;
    assert_eq!(collision.position("b", hash), REGION_SLOTS);
    buffer.push(Slot { hash, id: 2 });
    assert!(collision.flush(&mut buffer).is_err());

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

#[test]
fn reuse_requires_exact_names_and_boundaries_and_never_waits_for_readers() -> Result<()> {
    let cache = IndexCache::default();
    let ends = [2_u32, 4].map(u32::to_le_bytes);
    let first = Index::load(&cache, b"abcd", &ends)?;
    assert!(Arc::ptr_eq(&first, &Index::load(&cache, b"abcd", &ends)?));
    // Same text with a different split, then different text with the same
    // split. Each dictionary must still give the original IDs to its reader.
    let split = [1_u32, 4].map(u32::to_le_bytes);
    let other = Index::load(&cache, b"abcd", &split)?;
    let next = Index::load(&cache, b"axcd", &split)?;
    assert_eq!(
        (first.get("ab"), other.get("bcd"), next.get("xcd")),
        (Some(0), Some(1), Some(1))
    );
    assert_eq!(
        (first.get("a"), other.get("xcd"), next.get("bcd")),
        (None, None, None)
    );
    assert!(Index::load(&cache, "αβ".as_bytes(), &split).is_err());
    assert!(Index::load(&cache, b"abab", &ends).is_err());
    assert!(Arc::ptr_eq(&next, &Index::load(&cache, b"axcd", &split)?));
    {
        let _busy = cache.lock().unwrap();
        let bypass = Index::load(&cache, b"axcd", &split)?;
        assert_eq!(bypass.get("xcd"), Some(1));
        assert!(!Arc::ptr_eq(&next, &bypass));
    }
    for len in 1..=MAX_INDEXES {
        Index::load(&cache, &vec![b'a'; len], &[(len as u32).to_le_bytes()])?;
    }
    assert_eq!(cache.lock().unwrap().len(), MAX_INDEXES);
    assert_eq!(next.get("xcd"), Some(1));
    assert!(!Arc::ptr_eq(&next, &Index::load(&cache, b"axcd", &split)?));
    Ok(())
}
