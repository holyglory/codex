use super::*;
use pretty_assertions::assert_eq;
use serde_json::json;

fn request() -> PricingRequest<'static> {
    PricingRequest {
        model: "gpt-6.1-sol",
        provider_name: "OpenAI",
        provider: PricingProvider::OpenAiDirect,
        service_tier: Some("standard"),
        region: None,
        input_tokens: 10_000,
        cached_tokens: 2_000,
        write_tokens: 0,
        output_tokens: 1_000,
        reasoning_tokens: 400,
        observed_at_ms: 1_795_000_000_000,
    }
}

#[test]
fn price_components_are_disjoint_and_reasoning_is_an_output_subset() {
    let result = price_observation(request(), None);
    assert_eq!(
        (
            result.input_cost_micros,
            result.cached_input_cost_micros,
            result.cache_write_cost_micros,
            result.output_cost_micros,
            result.reasoning_cost_micros,
            result.estimated_api_equivalent_cost_micros
        ),
        (
            Some(16_000),
            Some(200),
            Some(0),
            Some(10_000),
            Some(4_000),
            Some(26_200)
        )
    );
    let details = json!({"input_tokens_details":{"cache_write_tokens_details":{"ttl_30m_tokens":3000,"ttl_12h_tokens":4000}}});
    let result = price_observation(
        PricingRequest {
            input_tokens: 12000,
            cached_tokens: 4000,
            write_tokens: 7000,
            ..request()
        },
        Some(&details),
    );
    assert_eq!(
        (
            result.input_cost_micros,
            result.cached_input_cost_micros,
            result.cache_write_cost_micros,
            result.output_cost_micros,
            result.estimated_api_equivalent_cost_micros
        ),
        (
            Some(2_000),
            Some(400),
            Some(27_500),
            Some(10_000),
            Some(39_900)
        )
    );
}

#[test]
fn actual_context_threshold_and_served_model_and_tier_determine_rate() {
    for (input, context, price) in [(272_000, "short", 544_000), (272_001, "long", 1_088_004)] {
        let result = price_observation(
            PricingRequest {
                input_tokens: input,
                cached_tokens: 0,
                output_tokens: 0,
                reasoning_tokens: 0,
                ..request()
            },
            None,
        );
        assert_eq!(
            (
                result.rate_context_class.as_deref(),
                result.input_cost_micros
            ),
            (Some(context), Some(price))
        );
    }
    let observed =
        json!({"codex_observed_response":{"model":"gpt-6-astra","service_tier":"priority"}});
    let result = price_observation(request(), Some(&observed));
    assert_eq!(
        (
            result.model.as_deref(),
            result.service_tier.as_deref(),
            result.estimated_api_equivalent_cost_micros
        ),
        (Some("gpt-6-astra"), Some("fast"), Some(264_000))
    );
    for (tier, total) in [
        ("default", 26_200),
        ("priority", 52_400),
        ("flex", 13_100),
        ("batch", 13_100),
        ("ultrafast", 157_200),
    ] {
        assert_eq!(
            price_observation(
                PricingRequest {
                    service_tier: Some(tier),
                    ..request()
                },
                None
            )
            .estimated_api_equivalent_cost_micros,
            Some(total)
        );
    }
}

#[test]
fn gpt_6_3_astra_acceptance_fixture_preserves_all_cost_components() {
    let details = json!({
        "input_tokens_details": {
            "cache_write_tokens_details": {
                "ttl_30m_tokens": 1_000,
                "ttl_12h_tokens": 1_000
            }
        }
    });
    let result = price_observation(
        PricingRequest {
            model: "gpt-6.3-astra",
            input_tokens: 10_000,
            cached_tokens: 2_000,
            write_tokens: 2_000,
            output_tokens: 1_000,
            reasoning_tokens: 200,
            observed_at_ms: 1_796_947_200_000,
            ..request()
        },
        Some(&details),
    );
    assert_eq!(
        (
            result.input_cost_micros,
            result.cached_input_cost_micros,
            result.cache_write_cost_micros,
            result.output_cost_micros,
            result.reasoning_cost_micros,
            result.estimated_api_equivalent_cost_micros,
            result.rate_card_version.as_deref(),
            result.rate_source_sha256.as_deref(),
        ),
        (
            Some(48_000),
            Some(800),
            Some(30_000),
            Some(40_000),
            Some(8_000),
            Some(118_800),
            Some("openai-api-2026-12-11-v1"),
            Some("a8d6b654e36f1ef0d56afee52e32c0805fecd9fb09ea1a45834b6fb830bfb262"),
        )
    );
}

#[test]
fn gpt_6_3_astra_rates_cover_all_supported_tiers_and_contexts() {
    let rates: Vec<_> = astra_rates().collect();
    assert_eq!(rates.len(), 6);
    assert!(rates.iter().all(|rate| {
        rate.threshold == 272_000
            && rate.version == "openai-api-2026-12-11-v1"
            && rate.source_url == "https://developers.openai.com/api/docs/pricing.md"
            && rate.source_sha256
                == "a8d6b654e36f1ef0d56afee52e32c0805fecd9fb09ea1a45834b6fb830bfb262"
    }));
    assert_eq!(
        rates
            .iter()
            .map(|rate| {
                (
                    rate.tier.to_string(),
                    rate.context.to_string(),
                    rate.valid_from_ms,
                    rate.valid_until_ms,
                    rate.input,
                    rate.cached,
                    rate.output,
                )
            })
            .collect::<Vec<_>>(),
        vec![
            (
                "standard".to_string(),
                "short".to_string(),
                1_796_947_200_000,
                None,
                8_000_000,
                400_000,
                40_000_000,
            ),
            (
                "standard".to_string(),
                "long".to_string(),
                1_796_947_200_000,
                None,
                16_000_000,
                800_000,
                60_000_000,
            ),
            (
                "fast".to_string(),
                "short".to_string(),
                1_796_947_200_000,
                None,
                16_000_000,
                800_000,
                80_000_000,
            ),
            (
                "fast".to_string(),
                "long".to_string(),
                1_796_947_200_000,
                None,
                32_000_000,
                1_600_000,
                120_000_000,
            ),
            (
                "batch".to_string(),
                "short".to_string(),
                1_796_947_200_000,
                None,
                4_000_000,
                200_000,
                20_000_000,
            ),
            (
                "batch".to_string(),
                "long".to_string(),
                1_796_947_200_000,
                None,
                8_000_000,
                400_000,
                30_000_000,
            ),
        ]
    );
}

#[test]
fn gpt_6_3_astra_effective_date_is_an_exact_boundary() {
    let before = price_observation(
        PricingRequest {
            model: "gpt-6.3-astra",
            observed_at_ms: 1_796_947_199_999,
            ..request()
        },
        None,
    );
    assert_eq!(
        before.unavailable_reason.as_deref(),
        Some("rate_card_outside_validity")
    );
    let at = price_observation(
        PricingRequest {
            model: "gpt-6.3-astra",
            observed_at_ms: 1_796_947_200_000,
            ..request()
        },
        None,
    );
    assert_eq!(
        (
            at.unavailable_reason.as_deref(),
            at.rate_context_class.as_deref(),
            at.input_cost_micros,
            at.rate_card_version.as_deref(),
        ),
        (
            None,
            Some("short"),
            Some(64_000),
            Some("openai-api-2026-12-11-v1")
        )
    );
}

#[test]
fn unavailable_and_invalid_prices_never_become_saturated_or_zero_estimates() {
    let cases = [
        (
            PricingRequest {
                model: "made-up",
                ..request()
            },
            "rate_card_missing",
        ),
        (
            PricingRequest {
                provider: PricingProvider::Other,
                ..request()
            },
            "unsupported_provider",
        ),
        (
            PricingRequest {
                service_tier: Some("auto"),
                ..request()
            },
            "unknown_service_tier",
        ),
        (
            PricingRequest {
                cached_tokens: 10001,
                ..request()
            },
            "invalid_token_components",
        ),
        (
            PricingRequest {
                reasoning_tokens: 1001,
                ..request()
            },
            "invalid_token_components",
        ),
        (
            PricingRequest {
                input_tokens: -1,
                ..request()
            },
            "invalid_token_components",
        ),
        (
            PricingRequest {
                write_tokens: 1,
                ..request()
            },
            "cache_write_duration_missing",
        ),
        (
            PricingRequest {
                model: "gpt-5.6-sol",
                observed_at_ms: 1_796_112_000_000,
                ..request()
            },
            "rate_card_outside_validity",
        ),
        (
            PricingRequest {
                model: "gpt-6-astra",
                input_tokens: i64::MAX,
                output_tokens: i64::MAX,
                ..request()
            },
            "cost_overflow",
        ),
    ];
    for (input, reason) in cases {
        let result = price_observation(input, None);
        assert_eq!(
            (
                result.estimated_api_equivalent_cost_micros,
                result.unavailable_reason.as_deref()
            ),
            (None, Some(reason))
        );
    }
}

#[test]
fn zero_rounding_and_verified_rates_preserve_historical_provenance() {
    let zero = price_observation(
        PricingRequest {
            input_tokens: 0,
            cached_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            ..request()
        },
        None,
    );
    assert_eq!(zero.estimated_api_equivalent_cost_micros, Some(0));
    let tiny = price_observation(
        PricingRequest {
            model: "gpt-6-luna",
            input_tokens: 6,
            cached_tokens: 0,
            output_tokens: 0,
            reasoning_tokens: 0,
            ..request()
        },
        None,
    );
    assert_eq!(tiny.input_cost_micros, Some(1));
    let metadata = json!({"rateCard":"provider-card","rateCardVersion":"1","pricingBasis":"api_equivalent",
        "estimatedApiEquivalentCostMicros":7,"inputCostMicros":1,"cachedInputCostMicros":1,"cacheWriteCostMicros":1,"outputCostMicros":4});
    let supplied = price_observation(request(), Some(&metadata));
    assert_eq!(
        (
            supplied.rate_card.as_deref(),
            supplied.rate_card_version.as_deref(),
            supplied.rate_source_sha256.as_deref(),
            supplied.estimated_api_equivalent_cost_micros,
        ),
        (
            Some("openai-api-2026-11-18-v2:gpt-6.1-sol:standard:short"),
            Some("openai-api-2026-11-18-v2"),
            Some("427698a0c4f1cf4abb2569cb0f9a4ca7fcacfa2f45d61a75f221f0b590ac5114"),
            Some(26_200),
        )
    );
    assert_eq!(
        supplied.rate_source_url.as_deref(),
        Some("https://developers.openai.com/api/docs/pricing.md")
    );
    let mismatch = json!({"estimatedApiEquivalentCostMicros":7});
    assert_eq!(
        price_observation(request(), Some(&mismatch)).estimated_api_equivalent_cost_micros,
        Some(26_200)
    );
    let unsupported = price_observation(
        PricingRequest {
            model: "made-up",
            ..request()
        },
        Some(&metadata),
    );
    assert_eq!(
        (
            unsupported.estimated_api_equivalent_cost_micros,
            unsupported.unavailable_reason.as_deref()
        ),
        (None, Some("rate_card_missing"))
    );
}
