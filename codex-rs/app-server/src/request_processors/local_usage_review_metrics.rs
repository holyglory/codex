//! Keep the review projection's cost contract distinct from source provenance.
use serde_json::Value;
use serde_json::json;

use std::collections::BTreeMap;

use super::count;
use super::rows;

/// Translate only after the actual workstream and exceptional assignments
/// have been applied. Request counts belong to the scope that measured them.
pub(super) fn apply_costs(review: &mut Value, source: &Value, workstream: Option<&str>) {
    let requests = review["totals"]["model_requests"].clone();
    review["totals"]["cost"] = source_cost(source, &requests);
    let outcomes = &mut review["outcomes"];
    let adapt = |effort: &mut Value, requests: &Value| {
        let cost = &effort["cost"];
        effort["cost"] = if cost["observations"].as_u64().is_some_and(|n| n > 0) {
            source_cost(cost, requests)
        } else {
            unavailable_cost(effort, "no_token_observations")
        };
    };
    if workstream.is_none() {
        outcomes["totals"]["cost"] = source_cost(source, &requests);
    } else {
        adapt(&mut outcomes["totals"], &Value::Null);
    }
    for key in ["attributed", "unattributed"] {
        adapt(&mut outcomes[key], &Value::Null);
    }
    if let Some(rows) = outcomes["rows"].as_array_mut() {
        for row in rows {
            adapt(&mut row["effort"], &Value::Null);
        }
    }
}

#[derive(Default)]
struct Activity {
    measured: u64,
    provenance: BTreeMap<String, u64>,
    operations: u64,
    cost: Option<Value>,
}

pub(super) fn activities(facts: &Value) -> Vec<Value> {
    let mut groups = BTreeMap::<(String, String), Activity>::new();
    let key = |row: &Value| {
        (
            row["phase"].as_str().unwrap_or("unknown").to_owned(),
            row["activity"].as_str().unwrap_or("unknown").to_owned(),
        )
    };
    for row in rows(&facts["tokensByActivity"]) {
        let group = groups.entry(key(row)).or_default();
        let measured = count(&row["measuredTokens"]);
        group.measured += measured;
        let provenance = row["provenance"].as_str().unwrap_or("unknown").to_owned();
        *group.provenance.entry(provenance).or_default() += measured;
    }
    for row in rows(&facts["operationsByActivity"]) {
        groups.entry(key(row)).or_default().operations += count(&row["count"]);
    }
    for row in rows(&facts["costsByActivity"]) {
        groups.entry(key(row)).or_default().cost = Some(source_cost(&row["cost"], &Value::Null));
    }
    for row in rows(&facts["timingByActivity"]) {
        groups.entry(key(row)).or_default();
    }
    groups.into_iter().map(|((phase,activity),group)| {
        let cost = group.cost.unwrap_or_else(||unavailable_cost(&Value::Null, "no_token_observations"));
        json!({"phase":phase,"activity":activity,"total_tokens":group.measured,
            "share":Value::Null,"operations":group.operations,"provenance":group.provenance,"cost":cost})
    }).collect()
}

fn source_cost(source: &Value, model_requests: &Value) -> Value {
    let writes_known = count(&source["cacheWriteUnknownObservations"]) == 0;
    json!({
        "status": source["status"], "basis": source["basis"], "currency": source["currency"],
        "processing_tier": source["processingTier"], "estimated_usd": source["estimatedUsd"],
        "estimated_usd_micros": source["estimatedUsdMicros"],
        "input_usd_micros": source["inputUsdMicros"],
        "cached_input_usd_micros": source["cachedInputUsdMicros"],
        "cache_write_usd_micros": source["cacheWriteUsdMicros"],
        "output_usd_micros": source["outputUsdMicros"],
        "reasoning_usd_micros": source["reasoningUsdMicros"],
        "input_tokens": source["inputTokens"], "cached_input_tokens": source["cachedInputTokens"],
        "cache_write_tokens": writes_known.then_some(&source["cacheWriteTokens"]),
        "uncached_input_tokens": writes_known.then_some(&source["uncachedInputTokens"]),
        "output_tokens": source["outputTokens"], "reasoning_tokens": source["reasoningTokens"],
        // A priced observation does not prove a distinct priced model request.
        "unknown_requests": Value::Null, "unknown_tokens": source["unknownTokens"],
        "unknown_observations": source["unknownObservations"],
        "priced_observations": source["pricedObservations"],
        "rate_card_ref": source["rateCardRefs"].as_array().and_then(|refs| refs.first()),
        "rate_card_refs": source["rateCardRefs"], "matched_rate_cards": [],
        "model_requests": model_requests, "priced_requests": Value::Null,
        "unavailable_reasons": source["unavailableReasons"],
    })
}

fn unavailable_cost(effort: &Value, reason: &str) -> Value {
    // Operation counts do not identify how many model requests or price
    // observations belong to this group. Keep their missing cost explicit.
    json!({
        "status":"unavailable", "basis":"api_equivalent", "currency":"USD",
        "processing_tier":"unknown", "estimated_usd":null, "estimated_usd_micros":null,
        "input_usd_micros":null, "cached_input_usd_micros":null,
        "cache_write_usd_micros":null, "output_usd_micros":null,
        "input_tokens":null, "cached_input_tokens":null, "cache_write_tokens":null,
        "uncached_input_tokens":null, "output_tokens":null, "reasoning_tokens":null,
        "unknown_requests":null, "unknown_tokens":count(&effort["providerTotalTokens"]["measured"]),
        "unknown_observations":null, "priced_observations":null, "rate_card_ref":null, "rate_card_refs":[],
        "matched_rate_cards":[], "model_requests":null, "priced_requests":null,
        "unavailable_reasons":{reason:1},
    })
}
