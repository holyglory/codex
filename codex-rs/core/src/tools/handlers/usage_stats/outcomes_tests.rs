use super::*;
use pretty_assertions::assert_eq;

const SNAPSHOT: &str = "0123456789abcdef0123456789abcdef";

fn report(rows: Vec<Value>) -> Value {
    json!({
        "kind":"performanceReview", "snapshotGeneration":7, "counts":{"operations":23},
        "outcomes":{"coverage":"fixture_only", "totalRows":rows.len(), "rows":rows,
            "nextCursor":null, "totals":{"operations":23}},
    })
}

#[test]
fn outcome_pages_respect_count_and_bytes_without_skipping_rows() {
    let rows = (0..53)
        .map(|index| json!({"id":format!("fixture-{index}"),"label":"x".repeat(/*n*/ 1_800)}))
        .collect::<Vec<_>>();
    let original = report(rows.clone());
    let review = Review::new(original.clone()).expect("review");
    let mut collected = Vec::new();
    let mut offset = 0;
    loop {
        let page = review
            .page(SNAPSHOT, offset, /*limit*/ 50)
            .expect("bounded outcome page");
        let current = page["outcomes"]["rows"].as_array().expect("rows");
        assert!(!current.is_empty() && current.len() < 50);
        assert!(serde_json::to_vec(&page).expect("response").len() <= MAX_OUTPUT_BYTES);
        let mut rest = page.clone();
        let mut original_rest = original.clone();
        for value in [&mut rest, &mut original_rest] {
            value["outcomes"]
                .as_object_mut()
                .expect("outcomes")
                .remove("rows");
            value["outcomes"]
                .as_object_mut()
                .expect("outcomes")
                .remove("nextCursor");
        }
        assert_eq!(rest, original_rest);
        collected.extend_from_slice(current);
        let Some(next) = page["outcomes"]["nextCursor"].as_str() else {
            break;
        };
        let (snapshot, next_offset) = cursor(next).expect("continuation");
        assert_eq!(snapshot, SNAPSHOT);
        assert_eq!(next_offset, collected.len());
        offset = next_offset;
    }
    assert_eq!(collected, rows);
    let small = report(vec![json!({"id":"one"}), json!({"id":"two"})]);
    assert_eq!(
        Review::new(small)
            .expect("small review")
            .page(SNAPSHOT, /*offset*/ 0, /*limit*/ 1)
            .expect("one row")["outcomes"]["rows"],
        json!([{"id":"one"}])
    );
    let mut exact = report(vec![json!({"id":"only","label":""})]);
    let room = MAX_OUTPUT_BYTES - serde_json::to_vec(&exact).expect("envelope").len();
    exact["outcomes"]["rows"][0]["label"] = json!("x".repeat(room));
    assert_eq!(
        Review::new(exact.clone())
            .expect("fits exactly")
            .page(SNAPSHOT, /*offset*/ 0, /*limit*/ 1)
            .expect("no continuation overhead"),
        exact
    );
}

#[test]
fn malformed_outcome_cursors_and_unavailable_offsets_are_rejected() {
    for value in [
        "",
        "usage-v1:other:1",
        "usage-outcomes-v1:bad:1",
        "usage-outcomes-v1:0123456789abcdef0123456789abcdef:0",
        "usage-outcomes-v1:0123456789abcdef0123456789abcdef:01",
        "usage-outcomes-v1:0123456789abcdef0123456789abcdef:-1",
        "usage-outcomes-v1:0123456789abcdef0123456789abcdef:18446744073709551616",
    ] {
        assert!(cursor(value).is_err(), "invalid cursor: {value}");
    }
    assert!(
        Review::new(report(vec![json!({"id":"one"})]))
            .expect("single row")
            .page(SNAPSHOT, /*offset*/ 1, /*limit*/ 1)
            .is_err()
    );
}

#[test]
fn nested_sections_and_utf8_strings_reassemble_at_absolute_row_indices() {
    // The native writer bounds individual IDs. Exercise the wire format with
    // larger values and nested collections than a native fixture can produce.
    let text = "\n\0🙂".repeat(/*n*/ 4_000);
    let mut original = report(vec![
        json!({"id":"first"}),
        json!({"id":"second","cost":{"rate/card~refs":[text,["x".repeat(MAX_OUTPUT_BYTES)],null]}}),
        json!({"id":"third","title":text}),
    ]);
    original["cost"] = json!({"estimatedUsdMicros":null,"provenance":[{"model":text}]});
    original["outcomes"]["cost"] = original["cost"].clone();
    let review = Review::new(original.clone()).expect("nested review");
    let first = review
        .page(SNAPSHOT, /*offset*/ 0, /*limit*/ 1)
        .expect("first row");
    assert_eq!(first["outcomes"]["rows"], json!([{"id":"first"}]));
    let collected = crate::tools::handlers::usage_stats::tests::collect_review(first, |next| {
        let (_, offset) = cursor(next).expect("continuation");
        review
            .page(SNAPSHOT, offset, /*limit*/ 2)
            .expect("bounded page")
    });
    assert_eq!(collected, original);
    let oversized = report(vec![json!({"label":"x".repeat(MAX_SNAPSHOT_BYTES)})]);
    assert!(Review::new(oversized).is_err());
}
