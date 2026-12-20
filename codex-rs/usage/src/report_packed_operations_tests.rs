use pretty_assertions::assert_eq;

use super::*;
use crate::report::ReportProfile;
use crate::report_facets::OperationFacets;
use crate::report_metrics::IntervalAccumulator;
use crate::report_query::chat_facets::Totals;
use crate::report_query::chat_operations::GroupCache;
use crate::report_query::chat_operations::Operations;
use crate::review_storage::query_error;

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
    let mut positions = Vec::new();
    decode(
        bytes,
        thread,
        &HashSet::new(),
        TimeRange::all(),
        &mut |_, row, position: &mut usize| {
            assert_eq!(Some(row), expected.next().map(|(_, row)| row));
            positions.push(*position);
            *position += 1;
            Ok(())
        },
    )?;
    assert_eq!(expected.next(), None);
    assert_eq!(positions, [0, 1, 0, 2]);
    let range = TimeRange::from_millis(/*start_ms*/ 100, /*end_ms*/ 200)?;
    let mut observed = Vec::new();
    decode(
        bytes,
        thread,
        &HashSet::from([8, u64::MAX]),
        range,
        &mut |_, row, _: &mut ()| {
            observed.push(row.operation_id.to_owned());
            Ok(())
        },
    )?;
    assert_eq!(observed, ["at-start"]);
    let retry = rows[2].1;

    // The correction in the middle must neither reuse nor replace the
    // cached group. The adjacent reverse-ordered and touching spans form
    // one union, while the other agent contributes independent active time.
    let span = |operation_id: &'static str, start, end| BorrowedOperation {
        operation_id,
        started_at_ms: Some(start),
        ended_at_ms: Some(end),
        ..point()
    };
    let rows = [
        (1, span("first", 105, 145)),
        (
            2,
            BorrowedOperation {
                response_id: Some("response-α"),
                ..span("corrected", 115, 131)
            },
        ),
        (3, span("last", 163, 210)),
        (4, span("earlier", 142, 163)),
        (8, span("nested", 160, 169)),
        (
            5,
            BorrowedOperation {
                agent_id: Some("second-agent"),
                ..span("parallel", 130, 150)
            },
        ),
        (
            6,
            BorrowedOperation {
                kind: "wait",
                ..span("wait", 90, 115)
            },
        ),
        (
            7,
            BorrowedOperation {
                operation_id: "unfinished",
                started_at_ms: Some(197),
                ended_at_ms: None,
                terminal_observed: false,
                ..point()
            },
        ),
        (
            9,
            BorrowedOperation {
                repository_id: None,
                classification: None,
                workstream_id: None,
                work_outcome_id: None,
                started_at_ms: Some(110),
                ended_at_ms: Some(110),
                ..retry
            },
        ),
        (
            10,
            BorrowedOperation {
                operation_id: "unknown",
                tool: None,
                activity: None,
                outcome: None,
                work_outcome_id: None,
                ..point()
            },
        ),
    ];
    let db =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(query_error)?;
    db.execute_batch(
        "CREATE TABLE selected_classifications AS
         SELECT 'corrected' operation_id, NULL::VARCHAR phase,
                'debugging' activity, 'agent_corrected' classification
         UNION ALL SELECT 'outside', 'planning', 'research', 'agent_corrected';
         CREATE SCHEMA report_slice;
         CREATE TABLE report_slice.token_metrics AS
         SELECT operation_id, response_id, 'thread' thread_id, 150::BIGINT observed_at_ms,
                false review_rollup, 1::UBIGINT provider_total_tokens, 1::UBIGINT observation_count,
                0::UBIGINT provider_total_unknowns, NULL::VARCHAR work_native_project_id,
                NULL::VARCHAR workstream_id, NULL::VARCHAR work_outcome_id,
                NULL::VARCHAR phase, NULL::VARCHAR activity, NULL::VARCHAR classification
         FROM (VALUES ('corrected', NULL), ('outside', NULL), (NULL, 'response-α'))
              AS refs(operation_id, response_id)",
    )
    .map_err(query_error)?;
    let mut operations = Operations::new(&db, range, rows.len() as u64)?;
    let mut packed = Operations::new(&db, range, rows.len() as u64)?;
    let mut intervals = IntervalAccumulator::new(range, /*cancellation*/ None);
    for (thread, bytes) in encode(&rows)? {
        decode(
            &bytes,
            &thread,
            &HashSet::new(),
            range,
            &mut |_, row, cache: &mut GroupCache<_>| {
                packed.observe(row, &mut GroupCache::<()>::default(), |_, _| Ok(()))?;
                operations.observe(row, cache, |op, timing| {
                    intervals.observe_grouped(op.interval(), timing)
                })
            },
        )?;
    }
    // An override for an out-of-window ID supplies classification, but it
    // cannot satisfy a missing reference or claim another operation's work.
    let mut missing = Vec::new();
    let uncovered = operations.finish(&db, |ids| {
        missing.append(ids);
        Ok(false)
    })?;
    assert_eq!(uncovered, Some(1));
    assert_eq!(missing, ["outside"]);
    let links: (u64, u64) = db
        .query_row(
            "SELECT count(*) FILTER (WHERE activity='debugging' AND work_operation_id='corrected'),
                count(*) FILTER (WHERE activity='research' AND work_operation_id IS NULL)
         FROM report_slice.token_links",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(query_error)?;
    assert_eq!(links, (2, 1));
    let stats: (u64, u64, u64, u64) = db
        .query_row(
            "SELECT operation_count,interval_sum_ms,unknown_intervals,unfinished
         FROM selected_operation_statistics WHERE kind='tool' AND activity='verification'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .map_err(query_error)?;
    assert_eq!(stats, (6, 127, 1, 1));
    // Both routes saw the same corrected, clipped operations. Compare the
    // entire ordered output, including missing dimensions and retry counts.
    let (missing_totals, groups) = packed.finish_tokens(|_| Ok(false))?.unwrap();
    assert_eq!(Some(missing_totals), uncovered);
    let facets = Totals::default().finish(groups, "thread")?;
    assert_eq!(
        facets.operation_facets()?,
        OperationFacets::from_sql(
            &db,
            "SELECT * FROM selected_operation_statistics",
            &ReportProfile::preparation(),
        )?
    );
    let work = facets.bound_work_effort()?;
    let rows_by_work = work
        .iter()
        .map(|row| {
            let effort = &row.effort;
            (
                row.context.workstream_id.as_deref(),
                row.context.outcome_id.as_deref(),
                effort.operations,
                effort.retry_operations,
                effort.rework_operations,
                effort.execution_interval_sum_ms,
                effort.unknown_execution_intervals,
                effort.recorded_wait_ms,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rows_by_work,
        [
            (Some("stream"), Some("outcome"), 7, 0, 0, 143, 1, 15),
            (Some("stream"), None, 1, 0, 0, 0, 0, 0),
            (None, None, 1, 1, 1, 0, 0, 0),
        ]
    );
    let report = intervals.finish()?;
    let total = &report.outcomes["totals"];
    assert_eq!(
        (total.active_ms, total.elapsed_ms, total.wait_ms),
        (115, 95, 15)
    );
    assert_eq!(
        total.unknown_reasons,
        std::collections::BTreeMap::from([("tool:missing_end".into(), 1)])
    );
    assert_eq!(
        (total.first_started_at_ms, total.last_ended_at_ms),
        (Some(90), Some(210))
    );
    assert_eq!(report.facets[r#"["testing","debugging"]"#].active_ms, 16);
    // Both an initially reserved ID and a newly inserted ID must reject
    // a second occurrence and request the complete fallback.
    for (_, duplicate) in &rows[..2] {
        let mut operations = Operations::new(&db, range, /*expected_operations*/ 0)?;
        let mut cache = GroupCache::<()>::default();
        for _ in 0..2 {
            operations.observe(duplicate, &mut cache, |_, _| Ok(()))?;
        }
        assert_eq!(operations.finish_tokens(|_| Ok(false))?, None);
    }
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
            &mut |_, row, seen: &mut bool| {
                assert_eq!(row, &expected);
                assert!(!*seen);
                *seen = true;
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
            &mut |_, _, _: &mut ()| Ok(()),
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
