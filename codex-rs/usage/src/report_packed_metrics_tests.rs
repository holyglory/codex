use pretty_assertions::assert_eq;

use super::*;

#[test]
fn packed_and_fresh_measurements_preserve_every_component_and_coverage_gap() -> Result<()> {
    let db = crate::duckdb_connection::open_maintenance().map_err(query_error)?;
    let identity = crate::cost_rollup::IDENTITY
        .iter()
        .map(|field| format!("{field} := '{field}'"))
        .collect::<Vec<_>>()
        .join(",");
    // Duplicate observations straddle a coverage gap which clears the price
    // and some dimensions. Distinguish missing, empty, zero and full-width values.
    let rows = format!(
        "WITH events AS (SELECT i, i = 2 AS gap FROM range(5) r(i))
         SELECT IF(i = 4, NULL, 'thread') AS thread_id, 'r-α' AS record_id, -9 AS observed_at_ms,
             'op' AS operation_id, IF(gap, NULL, 'reply') AS response_id,
             IF(gap, 'coverage_gap', 'token_observation') AS event, 'partial' AS coverage,
             'implementation' AS phase, IF(gap, '', 'coding') AS activity,
             NULL::VARCHAR AS classification, 'project' AS work_native_project_id,
             'stream' AS workstream_id, 'outcome' AS work_outcome_id,
             65535 AS input_tokens, 0 AS cached_input_tokens, 65536 AS output_tokens,
             3 AS reasoning_output_tokens, 131071 AS provider_total_tokens,
             NULL AS cache_write_input_tokens, IF(gap, 7, NULL) AS missing_observations,
             8 AS observation_count, 9 AS provider_total_unknowns, 10 AS cache_write_unknowns,
             11 AS missing_observations_sum, '18446744073709551615'::UBIGINT AS actual_billing_micros,
             struct_pack(promptTokens := 12, contextTokens := 13, cacheTokens := 14,
                compactionCount := 15, contextWindowTokens := 16, windowClass := 'long') AS context_size,
             CASE WHEN NOT gap THEN struct_pack({identity},
                estimatedApiEquivalentCostMicros := 17, inputCostMicros := 18,
                cachedInputCostMicros := 19, cacheWriteCostMicros := 20,
                outputCostMicros := 21, reasoningCostMicros := 22,
                costCoverage := struct_pack(estimatedUnknown := 23, inputCostUnknown := 24,
                   cachedInputCostUnknown := 25, cacheWriteCostUnknown := 26,
                   outputCostUnknown := 27, reasoningCostUnknown := 28, componentUnknown := 29))
             END AS cost_provenance FROM events ORDER BY i"
    );

    let mut block = Block::new();
    arrow::stream(&db, &rows, |thread, row| {
        assert_eq!(thread, "thread");
        assert!(block.push(&row));
        Ok(())
    })?;
    for packed in [false, true] {
        let mut count = 0;
        let mut visit = |metric: BorrowedMetric<'_>| {
            let gap = count == 2;
            assert_eq!(
                metric,
                BorrowedMetric {
                    record_id: "r-α",
                    observed_at_ms: -9,
                    operation_id: Some("op"),
                    response_id: (!gap).then_some("reply"),
                    event: Some(if gap {
                        "coverage_gap"
                    } else {
                        "token_observation"
                    }),
                    coverage: Some("partial"),
                    phase: Some("implementation"),
                    activity: Some(if gap { "" } else { "coding" }),
                    classification: None,
                    work_native_project_id: Some("project"),
                    workstream_id: Some("stream"),
                    work_outcome_id: Some("outcome"),
                    input_tokens: Some(65535),
                    cached_input_tokens: Some(0),
                    output_tokens: Some(65536),
                    reasoning_output_tokens: Some(3),
                    provider_total_tokens: Some(131071),
                    cache_write_input_tokens: None,
                    missing_observations: gap.then_some(7),
                    observation_count: Some(8),
                    provider_total_unknowns: Some(9),
                    cache_write_unknowns: Some(10),
                    missing_observations_sum: Some(11),
                    actual_billing_micros: Some(u64::MAX),
                    context: [12, 13, 14, 15, 16].map(Some),
                    window_class: Some("long"),
                    has_provenance: !gap,
                    identity: std::array::from_fn(
                        |i| (!gap).then_some(crate::cost_rollup::IDENTITY[i])
                    ),
                    charges: [17, 18, 19, 20, 21, 22].map(|n| (!gap).then_some(n)),
                    unknowns: [23, 24, 25, 26, 27, 28, 29].map(|n| (!gap).then_some(n)),
                }
            );
            count += 1;
            Ok(())
        };
        if packed {
            decode(block.payload(), &mut visit)?;
        } else {
            fresh(&db, &rows, &mut visit)?;
        }
        assert_eq!(count, 4);
    }

    let payload = block.payload();
    for end in 0..payload.len() {
        assert!(decode(&payload[..end], &mut |_| Ok(())).is_err());
    }
    let mut corrupt = payload.to_vec();
    corrupt.push(0);
    assert!(decode(&corrupt, &mut |_| Ok(())).is_err());
    corrupt.pop();
    corrupt[HEADER + 8 + 4 + 8 + 4] = 0xff;
    assert!(decode(&corrupt, &mut |_| Ok(())).is_err());
    Ok(())
}
