//! Bounded context, cost, and interval metrics used by performance reports.
use std::collections::BTreeMap;
use std::sync::Arc;

use duckdb::Connection;
use serde::Deserialize;
use serde_json::Value;
use serde_json::json;

use crate::Result;
use crate::report_query::ReportQuery;
use crate::review_storage::query_rows;

#[path = "report_chat_costs.rs"]
mod chat_costs;
pub(crate) use chat_costs::Costs;
#[path = "report_metrics_sql.rs"]
mod sql;
pub(crate) use sql::MetricPrices;
pub(crate) use sql::clustered_measurements;
pub(crate) use sql::context_rows_query;
pub(crate) use sql::decode_metrics;
pub(crate) use sql::evidence_predicate;
pub(crate) use sql::resolve_fresh_measurements;
pub(crate) use sql::resolved_metric_view;
pub(crate) use sql::typed_context_rows_query;

#[path = "report_intervals.rs"]
mod intervals;
pub(crate) use intervals::IntervalAccumulator;
pub(crate) use intervals::IntervalGroup;
pub(crate) use intervals::IntervalObservation;
pub(crate) use intervals::IntervalReport;
pub(crate) use intervals::interval_metrics;

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, serde::Serialize)]
pub(crate) struct IntervalMetrics {
    pub active_ms: u64,
    pub elapsed_ms: u64,
    pub wait_ms: u64,
    pub active_unknown: u64,
    pub elapsed_unknown: u64,
    pub wait_unknown: u64,
    pub unknown_reasons: BTreeMap<String, u64>,
    pub first_started_at_ms: Option<i64>,
    pub last_ended_at_ms: Option<i64>,
    pub operations: u64,
    execution_observations: u64,
    wait_observations: u64,
}

impl IntervalMetrics {
    pub(crate) fn value(&self) -> Value {
        json!({
            "activeMs": measurement(self.active_ms, self.active_unknown, self.execution_observations),
            "elapsedMs": measurement(self.elapsed_ms, self.elapsed_unknown, self.execution_observations),
            "wallTimeMs": measurement(self.elapsed_ms, self.elapsed_unknown, self.execution_observations),
            "waitMs": measurement(self.wait_ms, self.wait_unknown, self.wait_observations),
            "unknownReasons": self.unknown_reasons,
            "coverage": if self.operations == 0 { "unobserved" } else if self.active_unknown != 0 || self.elapsed_unknown != 0 || self.wait_unknown != 0 { "partial" } else { "recorded" },
        })
    }

    pub(crate) fn lifecycle_value(&self) -> Value {
        json!({
            "firstStartedAtMs": self.first_started_at_ms,
            "lastEndedAtMs": self.last_ended_at_ms,
            "wallTimeMs": measurement(self.elapsed_ms, self.elapsed_unknown, self.execution_observations),
            "unknownReasons": self.unknown_reasons,
            "coverage": if self.operations == 0 { "unobserved" } else if self.unknown_reasons.is_empty() { "recorded" } else { "partial" },
        })
    }
}

/// Independent SQL reference for the streamed unions.
#[cfg(test)]
pub(crate) fn grouped_interval_metrics(
    connection: &Connection,
    operations: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<BTreeMap<String, IntervalMetrics>> {
    #[derive(Deserialize)]
    struct Group {
        timing_group: String,
        #[serde(flatten)]
        metrics: IntervalMetrics,
    }
    Ok(query_rows::<Group>(
        connection,
        &sql::grouped_interval_query(operations, start_ms, end_ms),
        /*max_rows*/ 16_643,
    )?
    .into_iter()
    .map(|row| (row.timing_group, row.metrics))
    .collect())
}

/// An observed zero is exact; an empty selection remains unobserved.
fn measurement(measured: u64, unknown: u64, observations: u64) -> Value {
    json!({
        "measured": measured,
        "exact": (unknown == 0 && observations > 0).then_some(measured),
        "unknown": unknown,
    })
}

/// Preserve the per-category unknown counts even for weighted observations.
/// Only query provider evidence. Missing measurements remain distinct from zero.
pub(crate) fn token_counts(query: &ReportQuery, exact: bool) -> Result<(Value, Vec<Value>)> {
    let categories = [
        (
            "total_tokens",
            "provider_total_tokens",
            "provider_total_unknowns",
        ),
        ("input_tokens", "input_tokens", "NULL"),
        ("cached_input_tokens", "cached_input_tokens", "NULL"),
        ("output_tokens", "output_tokens", "NULL"),
        ("reasoning_output_tokens", "reasoning_output_tokens", "NULL"),
        (
            "cache_write_input_tokens",
            "cache_write_input_tokens",
            "cache_write_unknowns",
        ),
    ];
    let mut sql = String::from(
        "SELECT COALESCE(sum(COALESCE(observation_count,1)),0)::UBIGINT observations,
                COALESCE(sum(CASE WHEN coverage IS DISTINCT FROM 'recorded' THEN COALESCE(observation_count,1) ELSE 0 END),0)::UBIGINT incomplete",
    );
    for (name, column, unknowns) in categories {
        sql.push_str(&format!(
            ",COALESCE(sum({column}),0)::BIGINT AS {name},
            COALESCE(sum(COALESCE({unknowns}, CASE WHEN {column} IS NULL THEN COALESCE(observation_count,1) ELSE 0 END)),0)::UBIGINT AS missing_{name}"
        ));
    }
    sql.push_str(&format!(
        " FROM ({}) WHERE {}",
        query.contributions,
        crate::review_aggregate::TOKEN_PREDICATE,
    ));
    let mut counts = if let Some(facets) = query.chat_facets() {
        facets.tokens.clone()
    } else {
        query_rows::<Value>(&query.connection, &sql, /*max_rows*/ 1)?.remove(0)
    };
    counts["provider_total"] = counts["total_tokens"].clone();
    counts["unknown_totals"] = counts["missing_total_tokens"].clone();
    let observations = &counts["observations"];
    let tokens = categories.iter().map(|(name, _, _)| {
        let measured = &counts[*name];
        let unknown = &counts[format!("missing_{name}")];
        json!({"category":name, "provenance":"provider_reported",
            "measuredTokens":measured, "exactTokens":(exact && *unknown == 0 && *observations != 0).then_some(measured),
            "observations":observations, "unknownObservations":unknown})
    }).collect();
    Ok((counts, tokens))
}

/// Keep the same parsed, signed token inputs for small windows and the
/// batched, disk-backed report. Bindings are applied after capture.
pub(crate) fn metric_rows(query: &ReportQuery) -> String {
    if query.compressed_metrics {
        "SELECT * FROM report_slice.token_metrics".to_owned()
    } else {
        context_rows_query(&query.contributions)
    }
}

pub(crate) fn context_metrics(query: &ReportQuery) -> Result<Value> {
    if let Some(facets) = query.chat_facets() {
        return Ok(serde_json::from_value::<ContextTotals>(facets.context.clone())?.value());
    }
    let totals = query_rows::<ContextTotals>(
        &query.connection,
        &sql::context_query(&metric_rows(query)),
        /*max_rows*/ 1,
    )?
    .remove(0);
    Ok(totals.value())
}

/// A selection can feed both the report and a subsequent outcome query.
/// Keep its checked, immutable totals typed until a consumer needs JSON.
pub(crate) type CostGroups = Arc<BTreeMap<String, CostTotals>>;

pub(crate) fn grouped_costs(connection: &Connection, rows: &str) -> Result<CostGroups> {
    #[derive(Deserialize)]
    struct Group {
        cost_group: String,
        #[serde(flatten)]
        cost: CostTotals,
    }
    let groups = query_rows::<Group>(
        connection,
        &sql::cost_query(rows),
        /*max_rows*/ 262_144,
    )?;
    Ok(Arc::new(
        groups
            .into_iter()
            .map(|group| (group.cost_group, group.cost))
            .collect(),
    ))
}

pub(crate) fn empty_cost() -> Value {
    CostTotals {
        processing_tier: "unknown".into(),
        ..Default::default()
    }
    .value()
}

#[derive(Deserialize)]
struct ContextTotals {
    observations: u64,
    prompt_tokens: u64,
    context_tokens: u64,
    context_window_tokens: u64,
    cache_tokens: u64,
    compaction_count: u64,
    prompt_unknown: u64,
    context_unknown: u64,
    context_window_unknown: u64,
    cache_unknown: u64,
    compaction_unknown: u64,
    window_classes: Vec<Value>,
    window_classes_omitted: u64,
    window_class_observations_omitted: u64,
    window_unknown: u64,
}

impl ContextTotals {
    fn value(&self) -> Value {
        json!({
            "coverage": if self.observations == 0 { "unobserved" } else if self.prompt_unknown != 0 || self.context_unknown != 0 || self.cache_unknown != 0 || self.compaction_unknown != 0 || self.context_window_unknown != 0 || self.window_unknown != 0 { "partial" } else { "recorded" },
            "observations": self.observations,
            "promptTokens": measurement(self.prompt_tokens, self.prompt_unknown, self.observations),
            "contextTokens": measurement(self.context_tokens, self.context_unknown, self.observations),
            "contextWindowTokens": measurement(self.context_window_tokens, self.context_window_unknown, self.observations),
            "cacheTokens": measurement(self.cache_tokens, self.cache_unknown, self.observations),
            "compactionCount": measurement(self.compaction_count, self.compaction_unknown, self.observations),
            "windowClasses": self.window_classes,
            "windowClassesOmitted": self.window_classes_omitted,
            "windowClassObservationsOmitted": self.window_class_observations_omitted,
            "unknownWindowClass": self.window_unknown,
        })
    }
}

#[derive(Debug, Default, Deserialize, PartialEq)]
pub(crate) struct CostTotals {
    uncached_input_tokens: i64,
    pub(crate) unknown_token_observations: u64,
    unknown_tokens: u64,
    unknown_writes: u64,
    observations: u64,
    estimated: u64,
    actual: u64,
    estimated_unknown: u64,
    component_unknown: u64,
    input_cost_unknown: u64,
    cached_input_cost_unknown: u64,
    cache_write_cost_unknown: u64,
    output_cost_unknown: u64,
    reasoning_cost_unknown: u64,
    processing_tier: String,
    cost_reasons: BTreeMap<String, u64>,
    actual_unknown: u64,
    provenance: Vec<Value>,
    input_tokens: i64,
    cached_input_tokens: i64,
    cache_write_tokens: u64,
    output_tokens: i64,
    reasoning_tokens: i64,
    input_cost: u64,
    cached_input_cost: u64,
    cache_write_cost: u64,
    output_cost: u64,
    reasoning_cost: u64,
    pub(crate) provider_total_tokens: u64,
    priced_observations: u64,
    rate_card_refs: Vec<String>,
}

impl CostTotals {
    pub(crate) fn value(&self) -> Value {
        let has_estimate = self.priced_observations > 0;
        // A provider total does not supply the component prices required by
        // consumers for complete cost coverage. Preserve the known estimate,
        // including zero, without inventing an input/output price breakdown.
        let status = if has_estimate
            && self.estimated_unknown == 0
            && self.component_unknown == 0
            && self.unknown_writes == 0
        {
            "complete"
        } else if has_estimate {
            "partial"
        } else {
            "unavailable"
        };
        let mut unavailable_reasons = self.cost_reasons.clone();
        if self.observations == 0 {
            unavailable_reasons.insert("no_token_observations".to_string(), 1);
        }
        if self.unknown_writes > 0 {
            unavailable_reasons.insert("cache_write_tokens_unknown".into(), self.unknown_writes);
        }
        if self.component_unknown > 0 {
            unavailable_reasons.insert(
                "component_cost_breakdown_unavailable".to_string(),
                self.component_unknown,
            );
        }
        let estimated_usd = has_estimate.then(|| {
            format!(
                "{}.{:06}",
                self.estimated / 1_000_000,
                self.estimated % 1_000_000
            )
        });
        json!({
            "status": status,
            "basis": "api_equivalent",
            "currency": "USD",
            "processingTier": self.processing_tier,
            "estimatedUsd": estimated_usd,
            "estimatedUsdMicros": has_estimate.then_some(self.estimated),
            "inputUsdMicros": (self.input_cost_unknown < self.observations).then_some(self.input_cost),
            "cachedInputUsdMicros": (self.cached_input_cost_unknown < self.observations).then_some(self.cached_input_cost),
            "cacheWriteUsdMicros": (self.cache_write_cost_unknown < self.observations).then_some(self.cache_write_cost),
            "outputUsdMicros": (self.output_cost_unknown < self.observations).then_some(self.output_cost),
            "reasoningUsdMicros": (self.reasoning_cost_unknown < self.observations).then_some(self.reasoning_cost),
            "componentCoverage": {
                "input": measurement(self.input_cost,self.input_cost_unknown,self.observations),
                "cachedInput": measurement(self.cached_input_cost,self.cached_input_cost_unknown,self.observations),
                "cacheWrite": measurement(self.cache_write_cost,self.cache_write_cost_unknown,self.observations),
                "output": measurement(self.output_cost,self.output_cost_unknown,self.observations),
                "reasoning": measurement(self.reasoning_cost,self.reasoning_cost_unknown,self.observations)
            },
            "inputTokens": self.input_tokens,
            "cachedInputTokens": self.cached_input_tokens,
            "cacheWriteTokens": self.cache_write_tokens,
            "uncachedInputTokens": self.uncached_input_tokens,
            "cacheWriteUnknownObservations": self.unknown_writes,
            "unknownTokenObservations": self.unknown_token_observations,
            "observations": self.observations,
            "outputTokens": self.output_tokens,
            "reasoningTokens": self.reasoning_tokens,
            "providerTotalTokens": self.provider_total_tokens,
            "pricedObservations": self.priced_observations,
            "unknownObservations": self.estimated_unknown,
            "unknownRequests": Value::Null,
            "unknownTokens": self.unknown_tokens,
            "rateCardRefs": self.rate_card_refs,
            "rateCardRefsOmitted": 0,
            "rateCardObservationsOmitted": 0,
            "unavailableReasons": unavailable_reasons,
            "pricingBasis": "api_equivalent",
            "estimatedApiEquivalentCostMicros": measurement(self.estimated, self.estimated_unknown, self.observations),
            "actualBillingMicros": measurement(self.actual, self.actual_unknown, self.observations),
            "provenance": self.provenance,
            "provenanceOmitted": 0,
            "provenanceObservationsOmitted": 0,
        })
    }
}
