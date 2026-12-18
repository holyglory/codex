//! Additive cost counters shared by live reports and retention.
const COMPONENTS: &[(&str, &str)] = &[
    ("estimatedApiEquivalentCostMicros", "estimated"),
    ("inputCostMicros", "inputCost"),
    ("cachedInputCostMicros", "cachedInputCost"),
    ("cacheWriteCostMicros", "cacheWriteCost"),
    ("outputCostMicros", "outputCost"),
    ("reasoningCostMicros", "reasoningCost"),
];

pub(crate) fn provenance_type() -> &'static str {
    "STRUCT(model VARCHAR, provider VARCHAR, serviceTier VARCHAR, contextClass VARCHAR, rateContextClass VARCHAR,
    region VARCHAR, rateCard VARCHAR, rateCardVersion VARCHAR, pricingBasis VARCHAR, pricingCalculation VARCHAR,
    rateSourceUrl VARCHAR, rateSourceSha256 VARCHAR, pricedModel VARCHAR, unavailableReason VARCHAR,
    estimatedApiEquivalentCostMicros UBIGINT,inputCostMicros UBIGINT,cachedInputCostMicros UBIGINT,
    cacheWriteCostMicros UBIGINT,outputCostMicros UBIGINT,reasoningCostMicros UBIGINT,
    costCoverage STRUCT(estimatedUnknown UBIGINT,inputCostUnknown UBIGINT,cachedInputCostUnknown UBIGINT,
    cacheWriteCostUnknown UBIGINT,outputCostUnknown UBIGINT,reasoningCostUnknown UBIGINT,componentUnknown UBIGINT))"
}

pub(crate) fn parsed_provenance() -> String {
    format!(
        "TRY_CAST(TRY_CAST(cost_provenance AS JSON) AS {})",
        provenance_type()
    )
}

pub(crate) fn unknown(field: &str, counter: &str) -> String {
    format!(
        "COALESCE(provenance.costCoverage.{counter}Unknown,
        CASE WHEN provenance.{field} IS NULL THEN observations ELSE 0 END)"
    )
}

/// Corrections change the inputs to a per-request valuation. Remove that
/// valuation before live aggregation or retirement. A net-zero correction
/// keeps the original estimate. The independent provider bill is untouched.
pub(crate) fn corrected_provenance(fact: &str) -> String {
    corrected_price(fact, "VARCHAR")
}

pub(crate) fn corrected_typed_provenance(fact: &str) -> String {
    corrected_price(fact, provenance_type())
}

fn corrected_price(fact: &str, data_type: &str) -> String {
    let mut patch = serde_json::json!({
        "unavailableReason":"token_components_corrected",
        "rateCard":null, "rateCardVersion":null, "rateContextClass":null,
        "rateSourceUrl":null, "rateSourceSha256":null, "costCoverage":null
    });
    for (field, _) in COMPONENTS {
        patch[*field] = serde_json::Value::Null;
    }
    format!(
        "CASE WHEN d.i<>0 OR d.c<>0 OR d.o<>0 OR d.r<>0
              THEN TRY_CAST(json_merge_patch(COALESCE(TRY_CAST({fact}.cost_provenance AS JSON),'{{}}'),
                   '{patch}') AS {data_type}) ELSE {fact}.cost_provenance END"
    )
}

/// Resolve an unpriced response only where the direct-provider resolver
/// recorded every pricing input. Never apply per-request thresholds or rounding
/// to an aggregate, assume a write lifetime, or modify the capture journal.
pub(crate) fn rollup(source: &str) -> String {
    typed_rollup(&format!(
        "(SELECT * REPLACE ({} AS cost_provenance) FROM {source})",
        parsed_provenance()
    ))
}

/// A clustered run stores captured pricing inputs only. Look up applicable
/// rate cards here, after applying any corrections, even on a warm read.
pub(crate) fn typed_rollup(source: &str) -> String {
    use crate::reader_query::quoted;
    let rates = crate::rate_card::astra_rates()
        .map(|rate| {
            let until = rate
                .valid_until_ms
                .map_or("NULL".into(), |end| end.to_string());
            let id = format!(
                "{}:gpt-6.3-astra:{}:{}",
                rate.version, rate.tier, rate.context
            );
            format!(
                "({},{},{},{}::BIGINT,{},{},{},{},{},{},{},{})",
                quoted(rate.tier),
                quoted(rate.context),
                rate.valid_from_ms,
                until,
                rate.input,
                rate.cached,
                rate.output,
                rate.threshold,
                quoted(&id),
                quoted(rate.version),
                quoted(rate.source_url),
                quoted(rate.source_sha256)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    // Match price_observation's integer, per-component rounding. Leave
    // impossible or corrected token components unavailable.
    let charge = |tokens: &str, rate: &str| {
        format!("((({tokens})::HUGEINT * {rate} + 500000) // 1000000)::UBIGINT")
    };
    let input = charge(
        "input_tokens::HUGEINT-cached_input_tokens::HUGEINT",
        "r.ordinary",
    );
    let cached = charge("cached_input_tokens", "r.cached");
    let output = charge("output_tokens", "r.generated");
    let reasoning = charge("reasoning_output_tokens", "r.generated");
    format!(
        "WITH rates(tier,ctx,starts_at,ends_at,ordinary,cached,generated,threshold,card,ver,url,digest)
          AS (VALUES {rates}), parsed AS (
             SELECT * EXCLUDE(cost_provenance), COALESCE(observation_count,1)::UBIGINT observations,
                cost_provenance p FROM {source}
          )
          SELECT f.* EXCLUDE(p),
            CASE WHEN p.pricingBasis='provider_api_equivalent'
                 OR (p.pricingBasis='api_equivalent_rate_card' AND p.pricingCalculation IS DISTINCT FROM 'token-components-v2')
                 OR (observations<>1 AND p.costCoverage IS NULL) THEN NULL
                 WHEN r.card IS NULL THEN p
                 ELSE struct_update(p, rateCard := r.card, rateCardVersion := r.ver,
                    rateSourceUrl := r.url, rateSourceSha256 := r.digest, unavailableReason := NULL::VARCHAR,
                    pricingBasis := 'api_equivalent_rate_card_reconstructed',
                    inputCostMicros := {input}, cachedInputCostMicros := {cached},
                    cacheWriteCostMicros := 0::UBIGINT,outputCostMicros := {output},
                    reasoningCostMicros := {reasoning},
                    estimatedApiEquivalentCostMicros := {input}+{cached}+{output}) END provenance
          FROM parsed f LEFT JOIN rates r ON p.serviceTier=r.tier AND p.contextClass=r.ctx
             AND p.rateContextClass=r.ctx AND p.pricedModel='gpt-6.3-astra'
             AND p.model IN ('gpt-6.3-astra','openai.gpt-6.3-astra')
             AND p.provider='OpenAI' AND COALESCE(p.region,'') IN ('','global')
             AND p.pricingBasis='api_equivalent_rate_card' AND p.pricingCalculation='token-components-v2'
             AND p.unavailableReason='rate_card_missing' AND p.rateCard IS NULL
             AND p.estimatedApiEquivalentCostMicros IS NULL AND p.costCoverage IS NULL
             AND f.observations=1 AND f.event='token_observation'
             AND f.observed_at_ms>=r.starts_at AND (r.ends_at IS NULL OR f.observed_at_ms<r.ends_at)
             AND f.cache_write_input_tokens=0 AND COALESCE(f.cache_write_unknowns,0)=0
             AND f.input_tokens>=f.cached_input_tokens AND f.cached_input_tokens>=0
             AND f.output_tokens>=f.reasoning_output_tokens AND f.reasoning_output_tokens>=0
             AND f.input_tokens::HUGEINT+f.output_tokens::HUGEINT=f.provider_total_tokens
             AND r.ctx=IF(f.input_tokens>r.threshold,'long','short')"
    )
}

pub(crate) const IDENTITY: &[&str] = &[
    "model",
    "provider",
    "serviceTier",
    "contextClass",
    "rateContextClass",
    "region",
    "rateCard",
    "rateCardVersion",
    "pricingBasis",
    "pricingCalculation",
    "rateSourceUrl",
    "rateSourceSha256",
    "pricedModel",
    "unavailableReason",
];

pub(crate) fn aggregated_json() -> String {
    format!("to_json({})::VARCHAR", aggregated_provenance())
}

/// Preserve one price identity per group, summing charges instead of making
/// every different token count a separate entry in the price catalog.
pub(crate) fn aggregated_provenance() -> String {
    let mut fields = IDENTITY
        .iter()
        .map(|name| format!("{name} := provenance.{name}"))
        .collect::<Vec<_>>();
    let mut counters = Vec::new();
    for (field, counter) in COMPONENTS {
        fields.push(format!(
            "{field} := sum(provenance.{field}::HUGEINT)::UBIGINT"
        ));
        counters.push(format!(
            "{counter}Unknown := sum({})::UBIGINT",
            unknown(field, counter)
        ));
    }
    counters.push("componentUnknown := sum(COALESCE(provenance.costCoverage.componentUnknown, CASE WHEN provenance.inputCostMicros IS NULL OR provenance.cachedInputCostMicros IS NULL OR provenance.cacheWriteCostMicros IS NULL OR provenance.outputCostMicros IS NULL THEN observations ELSE 0 END))::UBIGINT".into());
    fields.push(format!(
        "costCoverage := struct_pack({})",
        counters.join(",")
    ));
    format!("struct_pack({})", fields.join(","))
}
