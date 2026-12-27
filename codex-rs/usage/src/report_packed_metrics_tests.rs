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
    arrow::stream(&db, &rows, arrow::Input::OrderedBlocks, |thread, row| {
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
            fresh(&db, &rows, &mut |thread, row| {
                assert_eq!(thread, "thread");
                visit(row)
            })?;
        }
        assert_eq!(count, 4);
    }

    // A volatile filter counts actual evaluations of this one-row source.
    // An independent count query would evaluate it a second time.
    let one = format!("SELECT * FROM ({rows}) LIMIT 1");
    db.execute_batch("CREATE SEQUENCE fresh_reads")
        .map_err(query_error)?;
    let measured = format!("SELECT * FROM ({one}) WHERE nextval('fresh_reads') > 0");
    let mut visited = 0;
    fresh(&db, &measured, &mut |_, _| {
        visited += 1;
        Ok(())
    })?;
    let reads: u64 = db
        .query_row("SELECT currval('fresh_reads')", [], |row| row.get(0))
        .map_err(query_error)?;
    assert_eq!((visited, reads), (1, 1));

    // A limit-sized result cannot prove it reached EOF. Both it and the
    // larger append must take the streaming path without counting the probe.
    let limit = arrow::BUFFER_ROWS;
    for size in [0, limit - 1, limit, limit + 1] {
        let repeated = format!("SELECT s.* FROM ({one}) s CROSS JOIN range({size})");
        let mut count = 0;
        fresh(&db, &repeated, &mut |_, metric| {
            assert_eq!(metric.record_id, "r-α");
            count += 1;
            Ok(())
        })?;
        assert_eq!(count, size);
    }

    // The last label alone exceeds the byte limit. No earlier row may
    // reach the visitor until the full append has passed the size check.
    let chars = arrow::ROW_TEXT_BYTES / 2 + 1;
    let wide = format!(
        "SELECT s.* REPLACE (IF(i=2,repeat('λ',{chars}),record_id) AS record_id)
         FROM ({one}) s CROSS JOIN range(3) r(i)"
    );
    let mut ids = Vec::new();
    fresh(&db, &wide, &mut |_, metric| {
        ids.push(metric.record_id.to_owned());
        Ok(())
    })?;
    ids.sort();
    assert_eq!(ids, ["r-α".to_owned(), "r-α".to_owned(), "λ".repeat(chars)]);
    // A missing first Arrow batch must not pass as an empty result.
    assert!(arrow::consume(/*expected*/ 1, std::iter::empty(), |_, _| Ok(())).is_err());

    // Compare the captured representation against every field of a normal
    // resolved row, including context, independent billing and provenance.
    let at = 1_796_947_200_000;
    let mut record = crate::UsageRecord::new_millis(
        "current", at, /*input_tokens*/ 10_000, /*output_tokens*/ 1_000,
    )
    .with_thread("thread")
    .with_operation("op")
    .with_activity("coding", "implementation");
    record.event = Some("token_observation".into());
    record.response_id = Some("reply".into());
    record.cached_input_tokens = 2_000;
    record.reasoning_output_tokens = 400;
    record.cache_write_input_tokens = Some(0);
    record.provider_total_tokens = Some(11_000);
    record.actual_billing_micros = Some(u64::MAX);
    record.context_size = Some(crate::UsageContextSize {
        prompt_tokens: Some(8_000),
        context_tokens: Some(10_000),
        cache_tokens: Some(2_000),
        compaction_count: Some(0),
        context_window_tokens: Some(128_000),
        window_class: Some("window-β".into()),
    });
    record.cost_provenance = Some(crate::price_observation(
        crate::PricingRequest {
            model: "openai.gpt-6.3-astra",
            provider_name: "OpenAI",
            provider: crate::PricingProvider::OpenAiDirect,
            service_tier: Some("standard"),
            region: Some("global"),
            input_tokens: 10_000,
            cached_tokens: 2_000,
            write_tokens: 0,
            output_tokens: 1_000,
            reasoning_tokens: 400,
            observed_at_ms: at,
        },
        /*metadata*/ None,
    ));
    let raw = crate::reader_query::values_source(
        &[crate::review_state::ReviewContribution::from_fact(
            /*sequence*/ 1, &record,
        )],
        &crate::report_query::sql_columns(crate::review_storage::CONTRIBUTION_COLUMNS),
    )?;
    let resolved = crate::report_metrics::resolve_fresh_measurements(
        &crate::report_metrics::decode_metrics(&raw),
    );
    let mut reference = Block::new();
    arrow::stream(&db, &resolved, arrow::Input::Fresh, |_, row| {
        assert!(reference.push(&row));
        Ok(())
    })?;
    // A published fragment and a journal can come from different builds.
    // Generate both writer orders independently of this build's Value map.
    fn encodings(value: &impl serde::Serialize) -> Result<[String; 2]> {
        let direct = serde_json::to_string(value)?;
        let fields: std::collections::BTreeMap<String, serde_json::Value> =
            serde_json::from_str(&direct)?;
        let sorted = serde_json::to_string(&fields)?;
        assert_ne!(direct, sorted);
        Ok([quoted(&direct), quoted(&sorted)])
    }
    let prices = encodings(&record.cost_provenance)?;
    let mut variants = Vec::new();
    for context in encodings(&record.context_size)? {
        for price in &prices {
            variants.push(format!(
                "SELECT * REPLACE ({context} AS context_size, {price} AS cost_provenance) FROM ({raw})"
            ));
        }
    }
    let combined = variants.join(" UNION ALL ");
    let mut seen = 0;
    assert!(captured::read(&db, &combined, &mut |thread, actual| {
        assert_eq!(thread, "thread");
        decode(reference.payload(), &mut |expected| {
            assert_eq!(actual, expected);
            seen += 1;
            Ok(())
        })
    })?);
    assert_eq!(seen, 4);
    let full = format!(
        "SELECT * FROM ({raw}) CROSS JOIN range({})",
        arrow::BUFFER_ROWS / 2
    );
    assert!(!captured::read(&db, &full, &mut |_, _| panic!(
        "unproven EOF"
    ))?);
    // A single incompatible final row must send both observations to the
    // normal resolver, with no callbacks from the discarded probe.
    for replacement in [
        "replace(cost_provenance,'token-components-v2','old') AS cost_provenance",
        "json_merge_patch(cost_provenance,'{\"rateCard\":null,\"estimatedApiEquivalentCostMicros\":null,\"unavailableReason\":\"rate_card_missing\"}')::VARCHAR AS cost_provenance",
        "json_merge_patch(cost_provenance,'{\"costCoverage\":{\"estimatedUnknown\":1}}')::VARCHAR AS cost_provenance",
        r#"concat('{"promptTokens":8000,', substring(context_size,2)) AS context_size"#,
        r#"'{"windowClass":"window-β","cacheTokens":2000,"compactionCount":0,"contextTokens":10000,"contextWindowTokens":128000,"promptTokens":8000}' AS context_size"#,
        "concat(' ',cost_provenance) AS cost_provenance",
        "'malformed' AS context_size",
        "2::UBIGINT AS observation_count",
        "repeat('λ',2200) AS activity",
    ] {
        let mixed = format!(
            "SELECT * FROM ({raw}) UNION ALL SELECT * REPLACE ('late' AS record_id, {replacement}) FROM ({raw})"
        );
        assert!(!captured::read(&db, &mixed, &mut |_, _| panic!(
            "partial append"
        ))?);
        let mut ids = Vec::new();
        fresh_append(&db, &mixed, &mut |_, row| {
            ids.push(row.record_id.to_owned());
            Ok(())
        })?;
        ids.sort();
        assert_eq!(ids, ["current", "late"]);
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
