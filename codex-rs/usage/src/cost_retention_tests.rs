use crate::*;
use pretty_assertions::assert_eq;
use serde_json::json;

#[test]
fn component_costs_survive_real_journal_publication_retention_and_restart() -> Result<()> {
    let home = tempfile::tempdir()?;
    let root = home.path().join(USAGE_DIRECTORY_NAME);
    let journal = UsageJournal::new(root.join("events.jsonl"));
    let at = 1_796_947_200_000i64;
    let pricing = |id: &str, input: i64| {
        let mut record = UsageRecord::new_millis(id, at, input as u64, 1000).with_thread("priced");
        record.cached_input_tokens = 2000;
        record.reasoning_output_tokens = 400;
        record.cache_write_input_tokens = Some(0);
        record.event = Some("token_observation".into());
        record.provider_total_tokens = Some(input as u64 + 1000);
        record.cost_provenance = Some(price_observation(
            PricingRequest {
                model: "gpt-6.1-sol",
                provider_name: "OpenAI",
                provider: PricingProvider::OpenAiDirect,
                service_tier: Some("priority"),
                region: None,
                input_tokens: input,
                cached_tokens: 2000,
                write_tokens: 0,
                output_tokens: 1000,
                reasoning_tokens: 400,
                observed_at_ms: at,
            },
            None,
        ));
        record
    };
    journal.append_record(pricing("a", 10000))?;
    journal.append_record(pricing("b", 12000))?;
    // The deployed collector recorded an exact response but had no rate card.
    // Reconstruct eligible direct-provider rows before per-request detail retires.
    let mut prior = UsageRecord::new_millis("astra", at, 147382, 329)
        .with_thread("astra")
        .with_activity("coding", "implementation");
    prior.event = Some("token_observation".into());
    prior.provider_total_tokens = Some(147711);
    prior.cached_input_tokens = 147002;
    prior.cache_write_input_tokens = Some(0);
    prior.reasoning_output_tokens = 85;
    prior.cost_provenance = Some(UsageCostProvenance {
        model: Some("gpt-6.3-astra".into()),
        priced_model: Some("gpt-6.3-astra".into()),
        service_tier: Some("standard".into()),
        provider: Some("OpenAI".into()),
        context_class: Some("short".into()),
        rate_context_class: Some("short".into()),
        pricing_basis: Some("api_equivalent_rate_card".into()),
        pricing_calculation: Some("token-components-v2".into()),
        unavailable_reason: Some("rate_card_missing".into()),
        ..Default::default()
    });
    journal.append_record(prior.clone())?;
    prior.id = "too-early".into();
    prior.observed_at_ms = Some(at - 1);
    prior.observed_at = (at - 1) / 1000;
    journal.append_record(prior.clone())?;
    prior.id = "unknown-write-ttl".into();
    prior.observed_at_ms = Some(at + 1);
    prior.observed_at = at / 1000;
    prior.cache_write_input_tokens = Some(1);
    journal.append_record(prior)?;
    let astra = || -> Result<()> {
        let report = UsageReader::open_at(&root)?.performance_review(
            TimeRange::all(),
            &UsageFilter::default().for_thread("astra"),
        )?;
        let cost = &report["cost"];
        assert_eq!(
            json!({"status":cost["status"],"priced":cost["pricedObservations"],
            "unknown":cost["unknownObservations"],"unknownTokens":cost["unknownTokens"],
            "total":cost["estimatedUsdMicros"],"rate":cost["rateCardRefs"],
            "components":[cost["inputUsdMicros"],cost["cachedInputUsdMicros"],cost["cacheWriteUsdMicros"],
            cost["outputUsdMicros"],cost["reasoningUsdMicros"]]}),
            json!({"status":"partial","priced":1,"unknown":2,"unknownTokens":295422,"total":75001,
                "rate":["openai-api-2026-12-11-v1:gpt-6.3-astra:standard:short@openai-api-2026-12-11-v1"],
                "components":[3040,58801,0,13160,3400]})
        );
        assert_eq!(report["outcomes"]["unattributed"]["cost"], *cost);
        assert_eq!(report["costsByActivity"][0]["cost"], *cost);
        Ok(())
    };
    UsagePublisher::open_at(&root)?.publish_batch(JournalReadLimits {
        max_bytes: 1024 * 1024,
        max_entries: 32,
    })?;
    let filter = UsageFilter::default().for_thread("priced");
    let before = UsageReader::open_at(&root)?.performance_review(TimeRange::all(), &filter)?;
    astra()?;
    let mut maintenance = Default::default();
    for _ in 0..8 {
        crate::retention::maintain(
            &root,
            RetentionPolicy::default(),
            at + 12 * 86_400_000,
            &mut maintenance,
        )?;
    }
    astra()?;
    let after = UsageReader::open_at(&root)?.performance_review(TimeRange::all(), &filter)?;
    for report in [&before, &after] {
        assert_eq!(
            json!({"total":report["cost"]["estimatedUsdMicros"],"input":report["cost"]["inputUsdMicros"],
            "cached":report["cost"]["cachedInputUsdMicros"],"output":report["cost"]["outputUsdMicros"],
            "write":report["cost"]["cacheWriteUsdMicros"],"tier":report["cost"]["processingTier"],
            "unknown":report["cost"]["unknownObservations"],"priced":report["cost"]["pricedObservations"],"status":report["cost"]["status"]}),
            json!({"total":112800,"input":72000,"cached":800,"output":40000,"write":0,"tier":"fast","unknown":0,"priced":2,"status":"complete"})
        );
    }
    let mut invalid = pricing("old-invalid-v12", 10000);
    invalid.observed_at_ms = Some(at + 13 * 86_400_000);
    invalid.observed_at = (at + 13 * 86_400_000) / 1000;
    invalid
        .cost_provenance
        .as_mut()
        .unwrap()
        .pricing_calculation = None;
    journal.append_record(invalid)?;
    UsagePublisher::open_at(&root)?.publish_batch(JournalReadLimits {
        max_bytes: 1024 * 1024,
        max_entries: 32,
    })?;
    let mixed = UsageReader::open_at(&root)?.performance_review(TimeRange::all(), &filter)?;
    assert_eq!(
        (
            mixed["cost"]["estimatedUsdMicros"].clone(),
            mixed["cost"]["unknownObservations"].clone(),
            mixed["cost"]["status"].clone()
        ),
        (json!(112800), json!(1), json!("partial"))
    );
    Ok(())
}
