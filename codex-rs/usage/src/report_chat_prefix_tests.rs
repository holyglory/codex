use pretty_assertions::assert_eq;

use super::*;
use crate::reader_query::query_error;
use crate::report_query::chat_facets::Totals;
use crate::report_query::chat_operations::GroupCache;
use crate::report_query::timeline_scan::BorrowedOperation;

#[test]
fn restored_links_preserve_coverage_and_reject_late_aliases_or_changed_corrections() -> Result<()> {
    let db =
        crate::duckdb_connection::open_read_in_memory(crate::duckdb_connection::ReadBudget::Report)
            .map_err(query_error)?;
    db.execute_batch(
        "CREATE TABLE selected_classifications AS
         SELECT * FROM (VALUES
            ('b', 'missing', 2, 10, 'planning', 'research', 'agent_corrected'),
            ('a', 'direct', 1, 10, NULL, 'verification', 'agent_corrected')
         ) c(record_id, operation_id, source_sequence, observed_at_ms, phase, activity, classification)",
    ).map_err(query_error)?;
    let range = TimeRange::all();
    // Cross the cold index worker threshold with ordinary, unpriced tool
    // operations. Repeated responses and both reserved corrections must
    // still contribute exactly their original byte charges.
    let tools = 1_u64 << 16;
    let mut prefix = Operations::for_prefix(&db, range, tools + 6)?;
    let add = |ops: &mut Operations, kind: &str, operation_id: &str, response_id: &str| {
        let row = BorrowedOperation {
            operation_id,
            response_id: Some(response_id),
            kind,
            thread_id: Some("thread"),
            repository_id: None,
            tool: None,
            phase: Some("implementation"),
            activity: Some("coding"),
            classification: None,
            outcome: None,
            agent_id: None,
            work_native_project_id: Some("project"),
            workstream_id: None,
            work_outcome_id: None,
            started_at_ms: Some(10),
            ended_at_ms: Some(20),
            terminal_observed: true,
            attempt_number: None,
            retry_of_operation_id: None,
            rework_of_operation_id: None,
        };
        ops.observe(&row, &mut GroupCache::<()>::default(), |_, _| Ok(()))
    };
    add(&mut prefix, "model_request", "direct", "first")?;
    add(&mut prefix, "model_request", "alias", "second")?;
    add(&mut prefix, "tool", "read-α", "tool-response")?;
    add(&mut prefix, "model_request", "collision-a", "shared")?;
    add(&mut prefix, "model_request", "collision-b", "shared")?;
    add(&mut prefix, "model_request", "later", "later-response")?;
    for i in 0..tools {
        add(&mut prefix, "tool", &format!("bulk-{i}"), "tool-response")?;
    }
    let token = BorrowedMetric {
        record_id: "r",
        observed_at_ms: 20,
        operation_id: Some("direct"),
        response_id: Some("second"),
        event: Some("token_observation"),
        coverage: None,
        phase: None,
        activity: None,
        classification: None,
        work_native_project_id: None,
        workstream_id: None,
        work_outcome_id: None,
        input_tokens: None,
        cached_input_tokens: None,
        output_tokens: None,
        reasoning_output_tokens: None,
        provider_total_tokens: Some(0),
        cache_write_input_tokens: None,
        missing_observations: None,
        observation_count: None,
        provider_total_unknowns: None,
        cache_write_unknowns: None,
        missing_observations_sum: None,
        actual_billing_micros: None,
        context: [None; 5],
        window_class: None,
        has_provenance: false,
        identity: [None; 14],
        charges: [None; 6],
        unknowns: [None; 7],
    };
    prefix.observe_token(&token, |d| {
        assert_eq!(
            (d.activity, d.work_native_project_id),
            ("verification", None)
        );
        Ok(())
    })?;
    prefix.observe_token(
        &BorrowedMetric {
            operation_id: None,
            response_id: Some("shared"),
            ..token
        },
        |d| {
            assert_eq!(d.activity, "unknown");
            Ok(())
        },
    )?;
    prefix.observe_token(
        &BorrowedMetric {
            operation_id: Some("missing"),
            response_id: Some("absent"),
            ..token
        },
        |d| {
            assert_eq!(d.activity, "research");
            Ok(())
        },
    )?;
    prefix.observe_token(
        &BorrowedMetric {
            operation_id: Some("late-missing"),
            response_id: None,
            ..token
        },
        |_| Ok(()),
    )?;
    prefix.track_metric(&BorrowedMetric {
        operation_id: Some("gap"),
        response_id: Some("gap-response"),
        event: Some("coverage_gap"),
        provider_total_tokens: None,
        ..token
    })?;
    let mut saved = Vec::new();
    prefix.save_prefix(&mut saved)?;
    db.execute_batch(
        "CREATE OR REPLACE TABLE selected_classifications AS
         SELECT * FROM selected_classifications ORDER BY operation_id",
    )
    .map_err(query_error)?;
    let restore = || {
        let mut input = saved.as_slice();
        let (ops, ()) = Operations::restore_prefix(&db, range, &mut input, |_| Ok(()))?;
        assert!(input.is_empty());
        Ok::<_, crate::StorageError>(ops)
    };
    for (operation, response) in [
        ("missing", "new"),
        ("gap", "new"),
        ("new", "second"),
        ("new", "shared"),
        ("new", "absent"),
        ("new", "gap-response"),
    ] {
        let mut restored = restore()?;
        assert_eq!(restored.take_prefix_aliases().len(), 2);
        add(&mut restored, "model_request", operation, response)?;
        assert!(restored.prefix_invalid());
    }
    let mut restored = restore()?;
    add(&mut restored, "model_request", "tail", "tail-response")?;
    assert!(!restored.prefix_invalid());
    // Two requests can share the same historical dictionaries while seeing
    // different names and response links in their appended rows.
    let mut other = restore()?;
    assert_eq!(other.operation_ids.get("tail"), None);
    assert_eq!(other.response_ids.get("tail-response"), None);
    add(&mut other, "tool", "other-tail", "tail-response")?;
    assert!(!other.prefix_invalid());
    assert_eq!(restored.operation_ids.get("other-tail"), None);
    assert_eq!(
        other.bytes,
        prefix.bytes + "other-tail".len() + "tail-response".len()
    );
    // The early check owns only the two saved aliases. A suffix of the
    // same cardinality, including a repeated ID, must still be checked.
    let mut aliases = other.take_prefix_aliases();
    aliases.sort_unstable();
    let mut expected = ["missing", "late-missing"].map(crate::id_hash);
    expected.sort_unstable();
    assert_eq!(aliases, expected);
    for id in ["missing", "new-alias"] {
        other.observe_token(
            &BorrowedMetric {
                operation_id: Some(id),
                response_id: None,
                ..token
            },
            |_| Ok(()),
        )?;
    }
    assert!(
        other
            .finish_tokens(|ids| {
                ids.sort_unstable();
                assert_eq!(ids.as_slice(), ["missing", "new-alias"]);
                Ok(true)
            })?
            .is_none()
    );
    restored.observe_token(
        &BorrowedMetric {
            operation_id: None,
            response_id: Some("later-response"),
            ..token
        },
        |d| {
            assert_eq!(
                (d.activity, d.work_native_project_id),
                ("coding", Some("project"))
            );
            Ok(())
        },
    )?;
    let mut missing = Vec::new();
    let (uncovered, groups) = restored
        .finish_tokens(|ids| {
            missing.append(ids);
            Ok(false)
        })?
        .expect("complete operation coverage proof");
    missing.sort_unstable();
    assert_eq!(missing, ["late-missing", "missing"]);
    assert_eq!(uncovered, 1);
    let facets = Totals::default().finish(groups)?;
    let report = facets.operation_facets()?;
    assert_eq!(report.operation_counts["operations"], tools + 7);
    assert_eq!(report.operation_counts["interval_sum_ms"], (tools + 7) * 10);
    // A changed final ID defeats the warm cache, and the worker must
    // reject the duplicate even if every numeric link has validated.
    let mut duplicate = saved.clone();
    let last = format!("bulk-{}", tools - 1);
    let offset = duplicate
        .windows(last.len())
        .rposition(|name| name == last.as_bytes())
        .unwrap();
    duplicate[offset + last.len() - 1] -= 1;
    assert!(Operations::restore_prefix(&db, range, &mut duplicate.as_slice(), |_| Ok(())).is_err());
    assert_eq!(restore()?.bytes, prefix.bytes);
    assert!(
        Operations::restore_prefix(&db, range, &mut &saved[..saved.len() - 1], |_| Ok(())).is_err()
    );
    // The independently decoded tail begins exactly after both dictionaries.
    // A valid (even cached) name index cannot hide a truncated tail.
    let mut joined = saved.clone();
    put(&mut joined, b"intervals")?;
    let mut input = joined.as_slice();
    let (_, tail) = Operations::restore_prefix(&db, range, &mut input, take)?;
    assert_eq!((tail, input), (&b"intervals"[..], &b""[..]));
    joined.pop();
    assert!(Operations::restore_prefix(&db, range, &mut joined.as_slice(), take).is_err());
    db.execute_batch(
        "UPDATE selected_classifications SET source_sequence=3 WHERE operation_id='direct'",
    )
    .map_err(query_error)?;
    assert!(restore().is_err());
    Ok(())
}
