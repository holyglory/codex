//! Flatten each typed measurement once. The stored supplement and fresh
//! evidence already contain resolved prices; no estimates are recomputed here.
use std::sync::Arc;

use duckdb::Connection;
use duckdb::arrow::array::Array;
use duckdb::arrow::array::BooleanArray;
use duckdb::arrow::array::Int64Array;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::array::UInt64Array;
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::datatypes::Field;
use duckdb::arrow::datatypes::Schema;
use duckdb::arrow::record_batch::RecordBatch;

use super::BorrowedMetric;
use super::LABELS;
use super::NUMBERS;
use super::Row;
use crate::Result;
use crate::read_cancel::check;
use crate::review_state::invalid;
use crate::review_storage::query_error;

const STRINGS: [&str; 13] = [
    "thread_id",
    "record_id",
    "operation_id",
    "response_id",
    "event",
    "coverage",
    "phase",
    "activity",
    "classification",
    "work_native_project_id",
    "workstream_id",
    "work_outcome_id",
    "context_size.windowClass",
];
const COUNTERS: [&str; NUMBERS] = [
    "input_tokens",
    "cached_input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
    "provider_total_tokens",
    "cache_write_input_tokens",
    "missing_observations",
    "observation_count",
    "provider_total_unknowns",
    "cache_write_unknowns",
    "missing_observations_sum",
    "actual_billing_micros",
    "context_size.promptTokens",
    "context_size.contextTokens",
    "context_size.cacheTokens",
    "context_size.compactionCount",
    "context_size.contextWindowTokens",
    "cost_provenance.estimatedApiEquivalentCostMicros",
    "cost_provenance.inputCostMicros",
    "cost_provenance.cachedInputCostMicros",
    "cost_provenance.cacheWriteCostMicros",
    "cost_provenance.outputCostMicros",
    "cost_provenance.reasoningCostMicros",
    "cost_provenance.costCoverage.estimatedUnknown",
    "cost_provenance.costCoverage.inputCostUnknown",
    "cost_provenance.costCoverage.cachedInputCostUnknown",
    "cost_provenance.costCoverage.cacheWriteCostUnknown",
    "cost_provenance.costCoverage.outputCostUnknown",
    "cost_provenance.costCoverage.reasoningCostUnknown",
    "cost_provenance.costCoverage.componentUnknown",
];

/// The caller selects an uncorrected, already priced single-thread append,
/// including coverage evidence. The token predicate belongs to aggregation.
pub(crate) fn fresh(
    connection: &Connection,
    rows: &str,
    visit: &mut impl FnMut(BorrowedMetric<'_>) -> Result<()>,
) -> Result<()> {
    // A UNION of fresh and immutable batches can restart DuckDB's batch
    // indices. An order-preserving Arrow collector assumes monotonic indices.
    // These measurements are added by identity, in any arrival order. Only
    // the separate block writer below needs the input's thread ordering.
    let ordered: bool = connection
        .query_row(
            "SELECT current_setting('preserve_insertion_order')",
            [],
            |row| row.get(0),
        )
        .map_err(query_error)?;
    if ordered {
        connection
            .execute_batch("SET preserve_insertion_order=false")
            .map_err(query_error)?;
    }
    let result = stream(connection, rows, |_, row| visit(row.metric()));
    if ordered {
        connection
            .execute_batch("SET preserve_insertion_order=true")
            .map_err(query_error)?;
    }
    result
}

pub(super) fn stream(
    connection: &Connection,
    rows: &str,
    mut visit: impl FnMut(&str, Row<'_>) -> Result<()>,
) -> Result<()> {
    check()?;
    // A failed Arrow fetch can look like EOF. Verify the same immutable
    // slice independently, before accepting any block as complete.
    let source = format!("FROM ({rows}) WHERE thread_id IS NOT NULL");
    let expected: usize = connection
        .query_row(&format!("SELECT count(*) {source}"), [], |row| row.get(0))
        .map_err(query_error)?;
    let mut fields = Vec::new();
    let mut projections = Vec::new();
    let mut project = |expression: &str, data_type| {
        let name = format!("c{}", fields.len());
        projections.push(format!("{expression} AS {name}"));
        fields.push(Field::new(name, data_type, /*nullable*/ true));
    };
    project("observed_at_ms::BIGINT", DataType::Int64);
    project("cost_provenance IS NOT NULL", DataType::Boolean);
    for field in STRINGS {
        project(&format!("{field}::VARCHAR"), DataType::Utf8);
    }
    for field in crate::cost_rollup::IDENTITY {
        project(&format!("cost_provenance.{field}::VARCHAR"), DataType::Utf8);
    }
    for field in COUNTERS {
        project(&format!("{field}::UBIGINT"), DataType::UInt64);
    }
    let schema = Arc::new(Schema::new(fields));
    let projection = projections.join(",");
    let mut statement = connection
        .prepare(&format!("SELECT {projection} {source}"))
        .map_err(query_error)?;
    let mut consumed = 0;
    for batch in statement.stream_arrow([], schema).map_err(query_error)? {
        check()?;
        if batch.num_rows() > expected - consumed {
            return Err(invalid("unexpected measurement stream rows"));
        }
        consumed += batch.num_rows();
        let times = column::<Int64Array>(&batch, /*index*/ 0)?;
        let prices = column::<BooleanArray>(&batch, /*index*/ 1)?;
        let strings = (2..2 + 4 + LABELS)
            .map(|index| column::<StringArray>(&batch, index))
            .collect::<Result<Vec<_>>>()?;
        let counters = (2 + strings.len()..batch.num_columns())
            .map(|index| column::<UInt64Array>(&batch, index))
            .collect::<Result<Vec<_>>>()?;
        if counters.len() != NUMBERS {
            return Err(invalid("invalid measurement counter columns"));
        }
        for i in 0..batch.num_rows() {
            if times.is_null(i)
                || prices.is_null(i)
                || strings[0].is_null(i)
                || strings[1].is_null(i)
            {
                return Err(invalid("missing required measurement field"));
            }
            let text = |index: usize| {
                let column = strings[index];
                column.is_valid(i).then(|| column.value(i))
            };
            visit(
                strings[0].value(i),
                Row {
                    recorded: times.value(i),
                    has_provenance: prices.value(i),
                    record_id: strings[1].value(i),
                    operation_id: text(2),
                    response_id: text(3),
                    labels: std::array::from_fn(|index| text(4 + index)),
                    numbers: std::array::from_fn(|index| {
                        let column = counters[index];
                        column.is_valid(i).then(|| column.value(i))
                    }),
                },
            )?;
        }
    }
    check()?;
    if consumed != expected {
        return Err(invalid("incomplete measurement stream"));
    }
    Ok(())
}

fn column<T: 'static>(batch: &RecordBatch, index: usize) -> Result<&T> {
    batch
        .columns()
        .get(index)
        .and_then(|column| column.as_any().downcast_ref())
        .ok_or_else(|| invalid("invalid typed measurement column"))
}
