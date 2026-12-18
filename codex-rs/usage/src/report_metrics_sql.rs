//! Aggregate complete metric sources before returning bounded report detail.

#[cfg(test)]
fn interval_rows_query(operations: &str, start_ms: i64, end_ms: i64) -> String {
    format!(
        "SELECT timing_group, observation_weight, COALESCE(kind, 'unknown') kind, started_at_ms, ended_at_ms,
                COALESCE(agent_id, thread_id) AS interval_owner,
                greatest(started_at_ms::HUGEINT, {start_ms}) clipped_start,
                least(ended_at_ms::HUGEINT, {end_ms}) clipped_end,
                CASE WHEN retired_interval THEN 'retired_interval'
                     WHEN started_at_ms IS NULL THEN 'missing_start'
                     WHEN ended_at_ms IS NULL THEN 'missing_end'
                     WHEN ended_at_ms < started_at_ms THEN 'invalid_interval' END reason
            FROM ({operations})"
    )
}

#[cfg(test)]
pub(super) fn grouped_interval_query(operations: &str, start_ms: i64, end_ms: i64) -> String {
    let intervals = interval_rows_query(operations, start_ms, end_ms);
    format!(
        "WITH intervals AS MATERIALIZED ({intervals}), valid_intervals AS (
            SELECT * FROM intervals WHERE reason IS NULL AND clipped_start < clipped_end
        ), spans AS (
            SELECT timing_group, 'wait' metric, '' AS interval_owner, clipped_start, clipped_end
                FROM valid_intervals WHERE kind = 'wait'
            UNION ALL
            SELECT timing_group, 'elapsed', '', clipped_start, clipped_end FROM valid_intervals WHERE kind <> 'wait'
            UNION ALL
            SELECT timing_group, 'active', interval_owner, clipped_start, clipped_end
                FROM valid_intervals WHERE kind <> 'wait' AND interval_owner IS NOT NULL
        ), covered AS (
            SELECT *, max(clipped_end) OVER (
                PARTITION BY timing_group, metric, interval_owner ORDER BY clipped_start, clipped_end
                ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ) covered_end FROM spans
        ), measured AS (
            SELECT timing_group, metric,
                sum(greatest(clipped_end - greatest(clipped_start,
                    COALESCE(covered_end, clipped_start)), 0))::UBIGINT ms
            FROM covered GROUP BY timing_group, metric
        ), unknowns AS (
            SELECT timing_group, kind || ':' || reason AS reason_key, sum(observation_weight)::UBIGINT observations FROM (
                SELECT timing_group, kind, reason, observation_weight FROM intervals WHERE reason IS NOT NULL
                UNION ALL
                SELECT timing_group, kind, 'missing_active_owner', observation_weight FROM valid_intervals
                    WHERE kind <> 'wait' AND interval_owner IS NULL
            ) GROUP BY ALL
        ), summaries AS (
        SELECT timing_group, sum(observation_weight)::UBIGINT operations,
            COALESCE(sum(observation_weight) FILTER (WHERE kind <> 'wait'),0)::UBIGINT execution_observations,
            COALESCE(sum(observation_weight) FILTER (WHERE kind = 'wait'),0)::UBIGINT wait_observations,
            min(started_at_ms) FILTER (WHERE reason IS NULL) first_started_at_ms,
            max(ended_at_ms) FILTER (WHERE reason IS NULL) last_ended_at_ms,
            COALESCE(sum(observation_weight) FILTER (WHERE kind = 'wait' AND reason IS NOT NULL),0)::UBIGINT wait_unknown,
            COALESCE(sum(observation_weight) FILTER (WHERE kind <> 'wait' AND (reason IS NOT NULL OR
                (interval_owner IS NULL AND clipped_start < clipped_end))),0)::UBIGINT elapsed_unknown,
            COALESCE(sum(observation_weight) FILTER (WHERE kind <> 'wait' AND (reason IS NOT NULL OR
                (interval_owner IS NULL AND clipped_start < clipped_end))),0)::UBIGINT active_unknown
        FROM intervals GROUP BY timing_group
        ), measurements AS (
            SELECT timing_group,
                COALESCE(sum(ms) FILTER (WHERE metric='active'),0)::UBIGINT active_ms,
                COALESCE(sum(ms) FILTER (WHERE metric='elapsed'),0)::UBIGINT elapsed_ms,
                COALESCE(sum(ms) FILTER (WHERE metric='wait'),0)::UBIGINT wait_ms
            FROM measured GROUP BY timing_group
        ), reasons AS (
            SELECT timing_group, json_group_object(reason_key,observations) unknown_reasons
            FROM unknowns GROUP BY timing_group
        )
        SELECT summaries.*, COALESCE(active_ms,0)::UBIGINT active_ms,
            COALESCE(elapsed_ms,0)::UBIGINT elapsed_ms, COALESCE(wait_ms,0)::UBIGINT wait_ms,
            COALESCE(unknown_reasons,'{{}}'::JSON) unknown_reasons
        FROM summaries LEFT JOIN measurements USING(timing_group) LEFT JOIN reasons USING(timing_group)"
    )
}

const CONTEXT_TYPE: &str =
    "STRUCT(promptTokens UBIGINT, contextTokens UBIGINT, cacheTokens UBIGINT,
    compactionCount UBIGINT, contextWindowTokens UBIGINT, windowClass VARCHAR)";

/// Keep the predicate identical across canonical inputs, clustered row
/// groups and post-correction filtering. A delta can turn a zero into a
/// measurement (or vice versa), so the stored flag is only a direct-read hint.
pub(crate) fn evidence_predicate() -> String {
    format!(
        "({}) OR event='coverage_gap' OR missing_observations IS NOT NULL \
         OR missing_observations_sum IS NOT NULL",
        crate::review_aggregate::TOKEN_PREDICATE,
    )
}

/// Keep the captured fields separately for corrections, including those
/// that make a previously empty observation count as a measurement.
fn metric_projection() -> String {
    format!(
        "TRY_CAST(TRY_CAST(context_size AS JSON) AS {CONTEXT_TYPE}) metric_context, \
         {} metric_provenance, COALESCE({}, false) has_measurement",
        crate::cost_rollup::parsed_provenance(),
        evidence_predicate(),
    )
}

/// Price only evidence rows. A join can reorder its input, so sort each
/// branch once, after pricing, then concatenate evidence before lifecycle
/// rows. The larger lifecycle sort never carries the resolved price struct.
pub(crate) fn clustered_measurements(source: &str) -> String {
    let evidence = evidence_predicate();
    let prices = crate::cost_rollup::typed_rollup(&format!(
        "(SELECT * RENAME (cost_provenance AS captured_cost), \
                {} AS cost_provenance FROM cluster_input WHERE {evidence})",
        crate::cost_rollup::parsed_provenance(),
    ));
    format!(
        "WITH cluster_input AS NOT MATERIALIZED ({source})
         SELECT *, {} FROM (
            (SELECT * EXCLUDE(observations) RENAME (captured_cost AS cost_provenance,
                 provenance AS metric_price) FROM ({prices}) ORDER BY thread_id, observed_at_ms)
            UNION ALL BY NAME
            (SELECT * FROM cluster_input WHERE NOT COALESCE({evidence},false)
                 ORDER BY thread_id, observed_at_ms)
         )",
        metric_projection(),
    )
}

pub(crate) fn decode_metrics(contributions: &str) -> String {
    format!(
        "SELECT * EXCLUDE(metric_context,metric_provenance) \
                REPLACE (metric_context AS context_size,metric_provenance AS cost_provenance), \
                false AS price_ready \
         FROM (SELECT *, {} FROM ({contributions}))",
        metric_projection(),
    )
}

/// Price the scoped, decoded append before combining it by name with
/// already priced clusters. Coverage gaps remain part of the evidence.
pub(crate) fn resolve_fresh_measurements(rows: &str) -> String {
    let prices = crate::cost_rollup::typed_rollup(&format!(
        "(SELECT * FROM ({rows}) WHERE has_measurement)"
    ));
    format!(
        "SELECT * EXCLUDE(observations,provenance,price_ready),
                provenance AS cost_provenance,true AS price_ready FROM ({prices})"
    )
}

pub(crate) fn context_rows_query(contributions: &str) -> String {
    typed_context_rows_query(&decode_metrics(contributions), MetricPrices::Captured)
}

pub(crate) enum MetricPrices {
    Captured,
    Resolved,
    Mixed,
}

pub(crate) fn typed_context_rows_query(contributions: &str, prices: MetricPrices) -> String {
    metric_projection_query(contributions, prices, "")
}

/// A view has no implicit row ID. Carry the immutable evidence source's key
/// through token filtering so attribution and pricing join the same row.
pub(crate) fn resolved_metric_view(key: &str) -> String {
    metric_projection_query(
        &format!("SELECT {key} AS rowid,* FROM report_slice.evidence"),
        MetricPrices::Resolved,
        "rowid AS rowid,",
    )
}

fn metric_projection_query(contributions: &str, prices: MetricPrices, identity: &str) -> String {
    let predicate = crate::review_aggregate::TOKEN_PREDICATE;
    let tokens = format!("FROM ({contributions}) WHERE ({predicate})");
    let captured =
        |scope: &str| crate::cost_rollup::typed_rollup(&format!("(SELECT * {tokens} {scope})"));
    let resolved = |scope: &str| {
        format!(
            "SELECT * EXCLUDE(cost_provenance), COALESCE(observation_count,1)::UBIGINT observations,
                    cost_provenance AS provenance {tokens} {scope}"
        )
    };
    let source = match prices {
        MetricPrices::Captured => captured(""),
        MetricPrices::Resolved => resolved(""),
        MetricPrices::Mixed => format!(
            "{} UNION ALL ({})",
            resolved("AND price_ready"),
            captured("AND NOT price_ready"),
        ),
    };
    format!(
        "SELECT {identity}observed_at_ms,operation_id,response_id,phase,activity,classification,
                thread_id,starts_with(record_id,'review-rollup:') AS review_rollup,
                work_native_project_id,workstream_id,work_outcome_id,event,
                provider_total_unknowns,cache_write_unknowns,observation_count,
                observations,input_tokens,cached_input_tokens,cache_write_input_tokens,output_tokens,
                reasoning_output_tokens,provider_total_tokens,actual_billing_micros,provenance,
                CASE WHEN observations = 1 THEN context_size END context
            FROM ({source})"
    )
}

pub(super) fn context_query(rows: &str) -> String {
    let mut aggregates = vec![sum("observations", "observations")];
    for (field, measured, unknown) in [
        ("promptTokens", "prompt_tokens", "prompt_unknown"),
        ("contextTokens", "context_tokens", "context_unknown"),
        (
            "contextWindowTokens",
            "context_window_tokens",
            "context_window_unknown",
        ),
        ("cacheTokens", "cache_tokens", "cache_unknown"),
        ("compactionCount", "compaction_count", "compaction_unknown"),
    ] {
        aggregates.push(sum(&format!("context.{field}"), measured));
        aggregates.push(sum(
            &format!("CASE WHEN context.{field} IS NULL THEN observations ELSE 0 END"),
            unknown,
        ));
    }
    aggregates.push(sum(
        "CASE WHEN context.windowClass IS NULL THEN observations ELSE 0 END",
        "window_unknown",
    ));
    let aggregates = aggregates.join(", ");
    format!(
        "WITH token_rows AS (SELECT observations,context FROM ({rows})), windows AS (
            SELECT context.windowClass AS window_class, sum(observations)::UBIGINT observations
            FROM token_rows WHERE context.windowClass IS NOT NULL GROUP BY ALL
        ) SELECT {aggregates},
            COALESCE((SELECT to_json(list(struct_pack(\"class\" := window_class, observations := observations)
                ORDER BY window_class)) FROM windows), '[]'::JSON) window_classes,
            0 window_classes_omitted, 0 window_class_observations_omitted FROM token_rows"
    )
}

pub(super) enum CostSource<'a> {
    Measurements(&'a str),
    Subtotals(&'a str),
}

/// Price and count individual observations before expanding the report groups.
/// Only additive subtotals cross that expansion. In particular, a missing
/// estimate or actual charge must not mark an entire subtotal as unknown.
pub(super) fn cost_query(source: CostSource<'_>) -> String {
    let identity = crate::cost_rollup::IDENTITY
        .iter()
        .map(|field| format!("provenance.{field}"))
        .collect::<Vec<_>>()
        .join(", ");
    let charges = crate::cost_rollup::aggregated_provenance();
    let estimate_unknown =
        crate::cost_rollup::unknown("estimatedApiEquivalentCostMicros", "estimated");
    let mut aggregates = vec![
        sum("observations","observations"),
        sum("actual","actual"),
        sum("actual_unknown","actual_unknown"),
        sum("unknown_tokens","unknown_tokens"),
        sum("unknown_token_observations","unknown_token_observations"),
        sum("unknown_writes","unknown_writes"),
        "COALESCE(sum(input_tokens-cached_input_tokens-COALESCE(cache_write_input_tokens,0)),0)::BIGINT uncached_input_tokens".into(),
    ];
    for (source, alias) in [
        ("input_tokens", "input_tokens"),
        ("cached_input_tokens", "cached_input_tokens"),
        ("output_tokens", "output_tokens"),
        ("reasoning_output_tokens", "reasoning_tokens"),
    ] {
        aggregates.push(format!(
            "COALESCE(sum({source}::HUGEINT),0)::BIGINT {alias}"
        ));
    }
    for (source, alias) in [
        ("cache_write_input_tokens", "cache_write_tokens"),
        ("provider_total_tokens", "provider_total_tokens"),
        ("provenance.estimatedApiEquivalentCostMicros", "estimated"),
        ("provenance.inputCostMicros", "input_cost"),
        ("provenance.cachedInputCostMicros", "cached_input_cost"),
        ("provenance.cacheWriteCostMicros", "cache_write_cost"),
        ("provenance.outputCostMicros", "output_cost"),
        ("provenance.reasoningCostMicros", "reasoning_cost"),
    ] {
        aggregates.push(sum(source, alias));
    }
    aggregates.push(sum(&estimate_unknown, "estimated_unknown"));
    for (field, counter, alias) in [
        ("inputCostMicros", "inputCost", "input_cost_unknown"),
        (
            "cachedInputCostMicros",
            "cachedInputCost",
            "cached_input_cost_unknown",
        ),
        (
            "cacheWriteCostMicros",
            "cacheWriteCost",
            "cache_write_cost_unknown",
        ),
        ("outputCostMicros", "outputCost", "output_cost_unknown"),
        (
            "reasoningCostMicros",
            "reasoningCost",
            "reasoning_cost_unknown",
        ),
    ] {
        aggregates.push(sum(&crate::cost_rollup::unknown(field, counter), alias));
    }
    aggregates.push(sum(
        &format!("observations - ({estimate_unknown})"),
        "priced_observations",
    ));
    aggregates.push(sum("COALESCE(provenance.costCoverage.componentUnknown, CASE WHEN provenance.inputCostMicros IS NULL OR provenance.cachedInputCostMicros IS NULL OR provenance.cacheWriteCostMicros IS NULL OR provenance.outputCostMicros IS NULL THEN observations ELSE 0 END)", "component_unknown"));
    aggregates.push("CASE WHEN count(*)=0 OR count(provenance.serviceTier)=0 THEN 'unknown' WHEN count(*)!=count(provenance.serviceTier) OR count(DISTINCT provenance.serviceTier)>1 THEN 'mixed' ELSE any_value(provenance.serviceTier) END processing_tier".into());
    let aggregates = aggregates.join(", ");
    let subtotals = match source {
        CostSource::Subtotals(rows) => rows.to_owned(),
        CostSource::Measurements(rows) => format!(
            "SELECT bucket,phase,activity,sum(observations)::UBIGINT observations,
                sum(input_tokens::HUGEINT) input_tokens, sum(cached_input_tokens::HUGEINT) cached_input_tokens,
                sum(cache_write_input_tokens::HUGEINT) cache_write_input_tokens,
                sum(output_tokens::HUGEINT) output_tokens, sum(reasoning_output_tokens::HUGEINT) reasoning_output_tokens,
                sum(provider_total_tokens::HUGEINT) provider_total_tokens,
                sum(COALESCE(provider_total_unknowns,IF(provider_total_tokens IS NULL,observations,0))) unknown_token_observations,
                sum(COALESCE(cache_write_unknowns,IF(cache_write_input_tokens IS NULL,observations,0))) unknown_writes,
                sum(IF(({estimate_unknown})>0,provider_total_tokens,0)::HUGEINT) unknown_tokens,
                sum(actual_billing_micros::HUGEINT) actual,
                sum(IF(observations <> 1 OR actual_billing_micros IS NULL,observations,0)) actual_unknown,
                CASE WHEN count(provenance)>0 THEN {charges} END provenance
            FROM ({rows}) GROUP BY bucket,phase,activity,{identity}"
        ),
    };
    format!(
        "WITH subtotals AS MATERIALIZED ({subtotals}), expanded AS (
            SELECT unnest(list_filter([
                    'totals', IF(bucket='unattributed','unattributed','attributed'),
                    NULLIF(bucket,'unattributed'),
                    'activity:' || to_json([phase,activity])::VARCHAR,
                    'membership:' || to_json([bucket,activity])::VARCHAR
                ], lambda k: k IS NOT NULL)) cost_group,* FROM subtotals
        ), priced AS MATERIALIZED (
            SELECT cost_group,sum(observations)::UBIGINT observations,
                sum(input_tokens) input_tokens, sum(cached_input_tokens) cached_input_tokens,
                sum(cache_write_input_tokens) cache_write_input_tokens,
                sum(output_tokens) output_tokens, sum(reasoning_output_tokens) reasoning_output_tokens,
                sum(provider_total_tokens) provider_total_tokens,
                sum(unknown_token_observations) unknown_token_observations,
                sum(unknown_writes) unknown_writes, sum(unknown_tokens) unknown_tokens,
                sum(actual) actual, sum(actual_unknown) actual_unknown,
                CASE WHEN count(provenance)>0 THEN {charges} END provenance
            FROM expanded GROUP BY cost_group,{identity}
        ), totals AS (
            SELECT cost_group,{aggregates},
                COALESCE(to_json(list(struct_update(provenance,observations := observations)
                    ORDER BY to_json(provenance)) FILTER (WHERE provenance IS NOT NULL)), '[]'::JSON) AS details,
                COALESCE(to_json(list(DISTINCT reference ORDER BY reference)
                    FILTER (WHERE reference IS NOT NULL)), '[]'::JSON) rate_card_refs
            FROM (SELECT *, CASE WHEN provenance.rateCardVersion IS NULL THEN provenance.rateCard
                    ELSE provenance.rateCard || '@' || provenance.rateCardVersion END reference FROM priced)
            GROUP BY cost_group
        ), reasons AS (
            SELECT cost_group,json_group_object(reason,n) cost_reasons FROM (
                SELECT cost_group,COALESCE(provenance.unavailableReason, 'rate_card_missing') reason,
                    sum({estimate_unknown})::UBIGINT n FROM priced WHERE ({estimate_unknown})>0 GROUP BY ALL
            ) GROUP BY cost_group
        )
        SELECT totals.* EXCLUDE(details), details AS provenance, COALESCE(cost_reasons,'{{}}'::JSON) cost_reasons
        FROM totals LEFT JOIN reasons USING(cost_group)"
    )
}

fn sum(expression: &str, alias: &str) -> String {
    format!("COALESCE(sum({expression}), 0)::UBIGINT {alias}")
}
