use pretty_assertions::assert_eq;

use super::*;

fn point() -> BorrowedOperation<'static> {
    BorrowedOperation {
        thread_id: Some("thread"),
        kind: "tool",
        repository_id: Some("repo"),
        tool: Some("read"),
        phase: Some("testing"),
        activity: Some("verification"),
        classification: Some("agent_declared"),
        outcome: Some("completed"),
        agent_id: Some("agent"),
        work_native_project_id: Some("project"),
        workstream_id: Some("stream"),
        work_outcome_id: Some("outcome"),
        operation_id: "at-start",
        response_id: None,
        started_at_ms: Some(100),
        ended_at_ms: Some(100),
        terminal_observed: true,
        attempt_number: None,
        retry_of_operation_id: None,
        rework_of_operation_id: None,
    }
}

fn encode(rows: &[(u64, BorrowedOperation<'_>)]) -> Result<Vec<(String, Vec<u8>)>> {
    let mut blocks = Vec::new();
    let mut append = |thread: &str, bytes: &[u8]| {
        blocks.push((thread.to_owned(), bytes.to_vec()));
        Ok(())
    };
    let mut block = Block::default();
    for (sequence, row) in rows {
        block.push(&mut append, *sequence, *row)?;
    }
    block.flush(&mut append)?;
    Ok(blocks)
}

#[test]
fn repeated_groups_and_wide_addresses_preserve_rows_and_replacements() -> Result<()> {
    let rows = [
        (7, point()),
        (
            8,
            BorrowedOperation {
                operation_id: "open",
                started_at_ms: Some(101),
                ended_at_ms: None,
                terminal_observed: false,
                ..point()
            },
        ),
        (
            u64::MAX,
            BorrowedOperation {
                kind: "model_request",
                operation_id: "request",
                tool: None,
                agent_id: None,
                phase: Some(""),
                activity: None,
                response_id: Some("réponse"),
                retry_of_operation_id: Some("previous"),
                rework_of_operation_id: Some("repeated"),
                started_at_ms: Some(i64::MIN),
                ended_at_ms: Some(i64::MAX),
                attempt_number: Some(u64::MAX),
                ..point()
            },
        ),
        (
            6,
            BorrowedOperation {
                operation_id: "ends-at-start",
                started_at_ms: None,
                ..point()
            },
        ),
    ];
    let blocks = encode(&rows)?;
    assert_eq!(blocks.len(), 1);
    let (thread, bytes) = &blocks[0];
    let mut expected = rows.iter();
    decode(
        bytes,
        thread,
        &HashSet::new(),
        TimeRange::all(),
        &mut |row| {
            assert_eq!(Some(row), expected.next().map(|(_, row)| *row));
            Ok(())
        },
    )?;
    assert_eq!(expected.next(), None);
    let range = TimeRange::from_millis(/*start_ms*/ 100, /*end_ms*/ 200)?;
    let mut observed = Vec::new();
    decode(
        bytes,
        thread,
        &HashSet::from([8, u64::MAX]),
        range,
        &mut |row| {
            observed.push(row.operation_id.to_owned());
            Ok(())
        },
    )?;
    assert_eq!(observed, ["at-start"]);
    Ok(())
}

#[test]
fn blocks_split_at_size_and_thread_boundaries_and_reset_the_dictionary() -> Result<()> {
    let id = "x".repeat(MAX_BLOCK_BYTES / 2);
    let large = BorrowedOperation {
        operation_id: &id,
        ..point()
    };
    let second = BorrowedOperation {
        thread_id: Some("other"),
        ..point()
    };
    let rows = [(1, large), (2, large), (3, second)];
    let blocks = encode(&rows)?;
    assert_eq!(blocks.len(), rows.len());
    for ((thread, bytes), (_, expected)) in blocks.iter().zip(rows) {
        let mut count = 0;
        decode(
            bytes,
            thread,
            &HashSet::new(),
            TimeRange::all(),
            &mut |row| {
                assert_eq!(row, expected);
                count += 1;
                Ok(())
            },
        )?;
        assert_eq!(count, 1);
    }
    Ok(())
}

#[test]
fn malformed_blocks_reject_truncation_overflow_and_invalid_labels() -> Result<()> {
    let next = BorrowedOperation {
        started_at_ms: Some(101),
        ended_at_ms: Some(102),
        ..point()
    };
    let blocks = encode(&[(7, point()), (8, next)])?;
    let bytes = &blocks[0].1;
    let rejects = |input: &[u8]| {
        decode(
            input,
            "thread",
            &HashSet::new(),
            TimeRange::all(),
            &mut |_| Ok(()),
        )
        .is_err()
    };
    for end in 0..bytes.len() {
        assert!(rejects(&bytes[..end]));
    }
    let mut damaged = bytes.clone();
    damaged.push(0);
    assert!(rejects(&damaged));
    damaged.clone_from(bytes);
    damaged[10..18].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(rejects(&damaged));
    damaged.clone_from(bytes);
    damaged[18..26].copy_from_slice(&i64::MAX.to_le_bytes());
    assert!(rejects(&damaged));
    damaged.clone_from(bytes);
    damaged[26..28].copy_from_slice(&u16::MAX.to_le_bytes());
    assert!(rejects(&damaged));
    damaged.clone_from(bytes);
    damaged[36] = 0xff;
    assert!(rejects(&damaged));
    Ok(())
}
