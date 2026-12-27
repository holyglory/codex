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

// Raw rows carry context and pricing as two JSON strings after the shared
// identity and dimension columns. The structured counters follow on decode.
pub(super) const RAW_STRINGS: usize = STRINGS.len() - 1;
pub(super) const RAW_COUNTERS: usize = 12;

pub(super) enum Input {
    OrderedBlocks,
    Fresh,
}

// Bound the result to 2,048 rows and 8 MiB of text. A larger append costs one
// extra bounded query, then uses the original streaming path.
pub(super) const BUFFER_ROWS: usize = 2_048;
pub(super) const ROW_TEXT_BYTES: usize = 4_096;

/// The caller selects an uncorrected, already priced append in scope,
/// including coverage evidence. The token predicate belongs to aggregation.
pub(crate) fn fresh(
    connection: &Connection,
    rows: &str,
    visit: &mut impl FnMut(&str, BorrowedMetric<'_>) -> Result<()>,
) -> Result<()> {
    check()?;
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
    let result = stream(connection, rows, Input::Fresh, |thread, row| {
        visit(thread, row.metric())
    });
    if ordered {
        connection
            .execute_batch("SET preserve_insertion_order=true")
            .map_err(query_error)?;
    }
    result
}

pub(super) enum Projection {
    Captured,
    Resolved,
}

pub(super) fn project_rows(source: &str, projection: Projection) -> (String, Arc<Schema>) {
    let mut fields = Vec::new();
    let mut projections = Vec::new();
    let mut project = |expression: &str, data_type| {
        let name = format!("c{}", fields.len());
        projections.push(format!("{expression} AS {name}"));
        fields.push(Field::new(name, data_type, /*nullable*/ true));
    };
    project("observed_at_ms::BIGINT", DataType::Int64);
    let counters = match projection {
        Projection::Captured => {
            for field in STRINGS[..RAW_STRINGS]
                .iter()
                .copied()
                .chain(["context_size", "cost_provenance"])
            {
                project(&format!("{field}::VARCHAR"), DataType::Utf8);
            }
            &COUNTERS[..RAW_COUNTERS]
        }
        Projection::Resolved => {
            project("cost_provenance IS NOT NULL", DataType::Boolean);
            for field in STRINGS {
                project(&format!("{field}::VARCHAR"), DataType::Utf8);
            }
            for field in crate::cost_rollup::IDENTITY {
                project(&format!("cost_provenance.{field}::VARCHAR"), DataType::Utf8);
            }
            &COUNTERS[..]
        }
    };
    for field in counters {
        project(&format!("{field}::UBIGINT"), DataType::UInt64);
    }
    let schema = Arc::new(Schema::new(fields));
    let projection = projections.join(",");
    (format!("SELECT {projection} {source}"), schema)
}

pub(super) fn stream(
    connection: &Connection,
    rows: &str,
    input: Input,
    visit: impl FnMut(&str, Row<'_>) -> Result<()>,
) -> Result<()> {
    check()?;
    let source = format!("FROM ({rows}) WHERE thread_id IS NOT NULL");
    let (query, schema) = project_rows(&source, Projection::Resolved);
    if matches!(input, Input::Fresh)
        && let Some((expected, batches)) = small_append(connection, &query, &schema, BUFFER_ROWS)?
    {
        return consume(expected, batches, visit);
    }

    // Streaming fetch errors can look like EOF. Count the pinned input
    // independently when writing ordered blocks or reading a large append.
    check()?;
    let expected: usize = connection
        .query_row(&format!("SELECT count(*) {source}"), [], |row| row.get(0))
        .map_err(query_error)?;
    check()?;
    let mut statement = connection.prepare(&query).map_err(query_error)?;
    let batches = statement.stream_arrow([], schema).map_err(query_error)?;
    consume(expected, batches, visit)
}

/// Avoid scanning and pricing the same small append twice. Mask every text
/// column of a wide row before DuckDB buffers its result. Discard the whole
/// probe on overflow, before any callback can count a partial or masked row.
pub(super) fn small_append(
    connection: &Connection,
    query: &str,
    schema: &Schema,
    limit: usize,
) -> Result<Option<(usize, Vec<RecordBatch>)>> {
    let strings = schema
        .fields()
        .iter()
        .filter(|field| field.data_type() == &DataType::Utf8)
        .map(|field| field.name());
    let bytes = strings
        .clone()
        .map(|name| format!("coalesce(strlen({name}),0)"))
        .collect::<Vec<_>>()
        .join("+");
    let masked = strings
        .map(|name| format!("if(too_wide,NULL,{name}) AS {name}"))
        .collect::<Vec<_>>()
        .join(",");
    let mut statement = connection
        .prepare(&format!(
            "SELECT * REPLACE ({masked}) FROM (
                SELECT *, ({bytes}) > {ROW_TEXT_BYTES} AS too_wide
                FROM ({query} LIMIT {limit})
             )"
        ))
        .map_err(query_error)?;
    check()?;
    // execute() completes a materialized Arrow result. Its return value
    // counts changed rows, so read the actual cardinality before any fetch.
    statement.execute([]).map_err(query_error)?;
    check()?;
    let expected = statement.row_count();
    if expected >= limit {
        return Ok(None);
    }
    let mut batches = Vec::new();
    let marker = schema.fields().len();
    let mut remaining = expected;
    while let Some(array) = statement.step() {
        check()?;
        let mut batch = RecordBatch::from(&array);
        if batch.num_rows() == 0 || batch.num_rows() > remaining {
            return Err(invalid("unexpected buffered measurement rows"));
        }
        remaining -= batch.num_rows();
        let too_wide = column::<BooleanArray>(&batch, marker)?;
        if too_wide.null_count() != 0 {
            return Err(invalid("missing measurement size flag"));
        }
        if too_wide.true_count() != 0 {
            return Ok(None);
        }
        batch.remove_column(marker);
        batches.push(batch);
    }
    Ok(Some((expected, batches)))
}

pub(super) fn consume(
    expected: usize,
    batches: impl IntoIterator<Item = RecordBatch>,
    mut visit: impl FnMut(&str, Row<'_>) -> Result<()>,
) -> Result<()> {
    let mut consumed = 0;
    for batch in batches {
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

pub(super) fn column<T: 'static>(batch: &RecordBatch, index: usize) -> Result<&T> {
    batch
        .columns()
        .get(index)
        .and_then(|column| column.as_any().downcast_ref())
        .ok_or_else(|| invalid("invalid typed measurement column"))
}
