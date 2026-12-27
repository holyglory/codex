//! A bounded probe of the scoped, uncorrected raw append. Pass through only
//! single observations whose captured price the report resolver cannot change.
use duckdb::Connection;
use duckdb::arrow::array::Array;
use duckdb::arrow::array::Int64Array;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::array::UInt64Array;

use super::BorrowedMetric;
use super::Row;
use super::arrow::BUFFER_ROWS;
use super::arrow::Projection;
use super::arrow::RAW_COUNTERS;
use super::arrow::RAW_STRINGS;
use super::arrow::column;
use super::arrow::fresh;
use super::arrow::project_rows;
use super::arrow::small_append;
use crate::Result;
use crate::UsageContextSize;
use crate::UsageCostProvenance;
use crate::read_cancel::check;
use crate::review_state::invalid;

/// Read ordinary single observations without binding the historical rate
/// join. A miss hands the entire original scope to the usual SQL resolver.
pub(crate) fn fresh_append(
    connection: &Connection,
    rows: &str,
    visit: &mut impl FnMut(&str, BorrowedMetric<'_>) -> Result<()>,
) -> Result<()> {
    if read(connection, rows, visit)? {
        return Ok(());
    }
    crate::report::ReportProfile::preparation().stage("measurement_resolution", || {
        let decoded = crate::report_metrics::decode_metrics(rows);
        let resolved = crate::report_metrics::resolve_fresh_measurements(&decoded);
        fresh(connection, &resolved, visit)
    })
}

// Both write_rows and TailTables serialize through Value. Builds with
// preserve_order emit struct order, others sort keys. Compare the original
// bytes against both typed encodings so ignored or duplicate fields, type
// coercions and alternate spellings still go to the ordinary SQL resolver.
fn canonical<T: serde::de::DeserializeOwned + serde::Serialize + Default>(
    cell: Option<&str>,
) -> Option<T> {
    let Some(text) = cell else {
        return Some(T::default());
    };
    let value = serde_json::from_str(text).ok()?;
    if serde_json::to_string(&value).ok()? == text {
        return Some(value);
    }
    let mut sorted = serde_json::to_value(&value).ok()?;
    sorted.sort_all_objects();
    (serde_json::to_string(&sorted).ok()? == text).then_some(value)
}

pub(super) fn read(
    connection: &Connection,
    rows: &str,
    visit: &mut impl FnMut(&str, BorrowedMetric<'_>) -> Result<()>,
) -> Result<bool> {
    check()?;
    let source = format!(
        "FROM ({rows}) WHERE thread_id IS NOT NULL AND ({})",
        crate::report_metrics::evidence_predicate()
    );
    let (query, schema) = project_rows(&source, Projection::Captured);
    // Reserve half the ordinary text budget for decoded context and price
    // strings. Release the entire probe before retrying the original scope.
    let Some((expected, batches)) = small_append(connection, &query, &schema, BUFFER_ROWS / 2)?
    else {
        return Ok(false);
    };
    let mut accepted = Vec::with_capacity(expected);
    for batch in &batches {
        check()?;
        let times = column::<Int64Array>(batch, /*index*/ 0)?;
        let first_counter = 1 + RAW_STRINGS + 2;
        let strings = (1..first_counter)
            .map(|index| column::<StringArray>(batch, index))
            .collect::<Result<Vec<_>>>()?;
        let counters = (first_counter..first_counter + RAW_COUNTERS)
            .map(|index| column::<UInt64Array>(batch, index))
            .collect::<Result<Vec<_>>>()?;
        for i in 0..batch.num_rows() {
            if i.is_multiple_of(64) {
                check()?;
            }
            let text = |index: usize| {
                let column = strings[index];
                column.is_valid(i).then(|| column.value(i))
            };
            let number = |index: usize| {
                let column = counters[index];
                column.is_valid(i).then(|| column.value(i))
            };
            let (Some(thread), Some(record_id)) = (text(0), text(1)) else {
                return Ok(false);
            };
            if times.is_null(i) || number(7).unwrap_or(1) != 1 {
                return Ok(false);
            }
            let Some(context) = canonical::<UsageContextSize>(text(RAW_STRINGS)) else {
                return Ok(false);
            };
            let provenance = text(RAW_STRINGS + 1);
            let Some(price) = canonical::<UsageCostProvenance>(provenance) else {
                return Ok(false);
            };
            // typed_rollup rejects outdated calculations and can reconstruct
            // a missing card. A null price stays null. Never reprice in Rust.
            let has_provenance = provenance.is_some();
            if has_provenance
                && (price.pricing_basis.as_deref() != Some("api_equivalent_rate_card")
                    || price.pricing_calculation.as_deref() != Some("token-components-v2")
                    || price.rate_card.as_deref().is_none_or(str::is_empty)
                    || price.unavailable_reason.is_some())
            {
                return Ok(false);
            }
            let row = Row {
                recorded: times.value(i),
                record_id,
                operation_id: text(2),
                response_id: text(3),
                labels: std::array::from_fn(|n| {
                    if 4 + n < RAW_STRINGS {
                        text(4 + n)
                    } else {
                        None
                    }
                }),
                numbers: std::array::from_fn(|n| if n < RAW_COUNTERS { number(n) } else { None }),
                has_provenance,
            };
            accepted.push((thread, row, context, price));
        }
    }
    if accepted.len() != expected {
        return Err(invalid("incomplete captured measurement stream"));
    }
    // Only now can any callback mutate the operation coverage and totals.
    for (thread, row, context, price) in accepted {
        check()?;
        let mut metric = row.metric();
        metric.context = [
            context.prompt_tokens,
            context.context_tokens,
            context.cache_tokens,
            context.compaction_count,
            context.context_window_tokens,
        ];
        metric.window_class = context.window_class.as_deref();
        metric.identity = [
            price.model.as_deref(),
            price.provider.as_deref(),
            price.service_tier.as_deref(),
            price.context_class.as_deref(),
            price.rate_context_class.as_deref(),
            price.region.as_deref(),
            price.rate_card.as_deref(),
            price.rate_card_version.as_deref(),
            price.pricing_basis.as_deref(),
            price.pricing_calculation.as_deref(),
            price.rate_source_url.as_deref(),
            price.rate_source_sha256.as_deref(),
            price.priced_model.as_deref(),
            price.unavailable_reason.as_deref(),
        ];
        metric.charges = [
            price.estimated_api_equivalent_cost_micros,
            price.input_cost_micros,
            price.cached_input_cost_micros,
            price.cache_write_cost_micros,
            price.output_cost_micros,
            price.reasoning_cost_micros,
        ];
        visit(thread, metric)?;
    }
    Ok(true)
}
