use pretty_assertions::assert_eq;

use super::*;
use crate::TimeRange;
use crate::reader_query::query_error;

#[test]
fn restored_facets_extend_existing_work_preserving_costs_and_unknowns() -> Result<()> {
    let db = crate::duckdb_connection::open_maintenance().map_err(query_error)?;
    db.execute_batch("CREATE TABLE selected_classifications (operation_id VARCHAR)")
        .map_err(query_error)?;
    let mut operations = Operations::new(&db, TimeRange::all(), /*expected_operations*/ 0)?;
    let priced = BorrowedMetric {
        record_id: "priced",
        observed_at_ms: 10,
        operation_id: None,
        response_id: None,
        event: Some("token_observation"),
        coverage: Some("recorded"),
        phase: Some("implementation"),
        activity: Some("coding"),
        classification: Some("declared"),
        work_native_project_id: Some("project"),
        workstream_id: Some("stream"),
        work_outcome_id: Some("α"),
        input_tokens: Some(12),
        cached_input_tokens: Some(7),
        output_tokens: Some(6),
        reasoning_output_tokens: Some(2),
        provider_total_tokens: Some(18),
        cache_write_input_tokens: Some(1),
        missing_observations: None,
        observation_count: None,
        provider_total_unknowns: None,
        cache_write_unknowns: None,
        missing_observations_sum: None,
        actual_billing_micros: Some(8),
        context: [Some(12), Some(20), Some(7), Some(0), Some(1024)],
        window_class: Some("standard"),
        has_provenance: true,
        identity: std::array::from_fn(|i| Some(crate::cost_rollup::IDENTITY[i])),
        charges: [10, 1, 2, 3, 4, 0].map(Some),
        unknowns: [Some(0); 7],
    };
    let gap = BorrowedMetric {
        record_id: "gap",
        event: Some("coverage_gap"),
        coverage: Some("missing"),
        phase: Some("testing"),
        activity: Some("integration_testing"),
        work_outcome_id: Some("β"),
        observation_count: Some(3),
        provider_total_tokens: None,
        cache_write_input_tokens: None,
        actual_billing_micros: None,
        missing_observations_sum: Some(2),
        has_provenance: false,
        identity: [None; 14],
        charges: [None; 6],
        unknowns: [None; 7],
        ..priced
    };
    let mut fresh = Totals::default();
    for metric in [priced, gap] {
        fresh.observe(&mut operations, "thread", metric)?;
    }
    let mut saved = Vec::new();
    fresh.save_prefix(&mut saved)?;
    assert!(Totals::restore_prefix(&mut &saved[..saved.len() - 1], "thread").is_err());
    saved.extend_from_slice(b"next");
    let mut input = saved.as_slice();
    let mut restored = Totals::restore_prefix(&mut input, "thread")?;
    assert_eq!(input, b"next");
    assert_eq!(restored.work.bytes, fresh.work.bytes);
    let mut limited = Totals::default();
    limited.work.bytes = MAX_FACET_TEXT - "projectstreamα".len();
    assert!(limited.observe(&mut operations, "thread", priced).is_err());
    for totals in [&mut fresh, &mut restored] {
        for (thread, metric) in [("child", gap), ("thread", priced)] {
            totals.observe(&mut operations, thread, metric)?;
        }
    }
    assert_eq!(restored.work.rows, fresh.work.rows);
    let expected = fresh.finish(Vec::new())?;
    let actual = restored.finish(Vec::new())?;
    assert_eq!(
        actual.costs["totals"].value()["rateCardRefs"],
        json!(["rateCard@rateCardVersion"])
    );
    let work = actual.bound_work_effort()?;
    assert_eq!(
        work.iter()
            .map(|row| (
                row.context.outcome_id.as_deref(),
                row.context.thread_id.as_deref(),
                row.effort.provider_total_tokens,
                row.effort.token_observations,
                row.effort.unknown_token_observations,
            ))
            .collect::<Vec<_>>(),
        [
            (Some("α"), Some("thread"), 36, 2, 0),
            (Some("β"), None, 0, 6, 6),
        ]
    );
    assert_eq!(actual, expected);
    Ok(())
}
