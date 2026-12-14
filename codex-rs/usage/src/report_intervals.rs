//! Exact interval unions over bounded streams of sorted endpoints.
use std::collections::BTreeMap;
use std::sync::Arc;

use duckdb::Connection;
use duckdb::arrow::array::Int64Array;
use duckdb::arrow::array::StringArray;
use duckdb::arrow::datatypes::DataType;
use duckdb::arrow::datatypes::Field;
use duckdb::arrow::datatypes::Schema;
use serde::Deserialize;

use super::IntervalMetrics;
use super::sql::interval_rows_query;
use crate::Result;
use crate::global_review_cancel::GlobalReviewCancellation;
use crate::review_state::invalid;
use crate::review_storage::query_error;
use crate::review_storage::query_rows;

pub(crate) fn background_grouped_interval_metrics(
    connection: &Connection,
    operations: &str,
    start_ms: i64,
    end_ms: i64,
    cancellation: Option<&GlobalReviewCancellation>,
) -> Result<BTreeMap<String, IntervalMetrics>> {
    let check = || cancellation.map_or(Ok(()), GlobalReviewCancellation::check_stage);
    check()?;
    let projection = interval_rows_query(operations, start_ms, end_ms);
    connection.execute_batch(&format!(
        "DROP TABLE IF EXISTS background_interval_spans; DROP TABLE IF EXISTS background_intervals; \
         CREATE TABLE background_intervals AS {projection}"
    )).map_err(|error| query_error_at("persist_intervals", error))?;
    check()?;
    let mut metrics = interval_summaries(
        connection,
        "(SELECT *, interval_owner IS NULL AND clipped_start<clipped_end missing_owner FROM background_intervals)",
    )?;
    check()?;
    connection.execute_batch(
        "CREATE TABLE background_interval_spans AS
            SELECT timing_group,'wait' metric,'' interval_owner,clipped_start::BIGINT span_start,clipped_end::BIGINT span_end
                FROM background_intervals WHERE reason IS NULL AND clipped_start<clipped_end AND kind='wait'
            UNION ALL
            SELECT timing_group,'elapsed','',clipped_start::BIGINT,clipped_end::BIGINT
                FROM background_intervals WHERE reason IS NULL AND clipped_start<clipped_end AND kind<>'wait'
            UNION ALL
            SELECT timing_group,'active',interval_owner,clipped_start::BIGINT,clipped_end::BIGINT
                FROM background_intervals WHERE reason IS NULL AND clipped_start<clipped_end AND kind<>'wait'
                    AND interval_owner IS NOT NULL"
    ).map_err(|error| query_error_at("persist_spans", error))?;
    check()?;
    background_spans(connection, &mut metrics, || {
        cancellation.map_or(Ok(()), GlobalReviewCancellation::check)
    })?;
    Ok(metrics)
}

fn interval_summaries(
    connection: &Connection,
    table: &str,
) -> Result<BTreeMap<String, IntervalMetrics>> {
    #[derive(Deserialize)]
    struct Group {
        timing_group: String,
        #[serde(flatten)]
        metrics: IntervalMetrics,
    }
    let summary = format!("WITH summaries AS (
        SELECT timing_group,sum(observation_weight)::UBIGINT operations,
            COALESCE(sum(observation_weight) FILTER (WHERE kind<>'wait'),0)::UBIGINT execution_observations,
            COALESCE(sum(observation_weight) FILTER (WHERE kind='wait'),0)::UBIGINT wait_observations,
            min(started_at_ms) FILTER (WHERE reason IS NULL) first_started_at_ms,
            max(ended_at_ms) FILTER (WHERE reason IS NULL) last_ended_at_ms,
            COALESCE(sum(observation_weight) FILTER (WHERE kind='wait' AND reason IS NOT NULL),0)::UBIGINT wait_unknown,
            COALESCE(sum(observation_weight) FILTER (WHERE kind<>'wait' AND (reason IS NOT NULL OR missing_owner)),0)::UBIGINT elapsed_unknown,
            COALESCE(sum(observation_weight) FILTER (WHERE kind<>'wait' AND (reason IS NOT NULL OR missing_owner)),0)::UBIGINT active_unknown
        FROM {table} GROUP BY timing_group
        ), unknowns AS (
            SELECT timing_group,kind || ':' || COALESCE(reason,'missing_active_owner') reason_key,
                sum(observation_weight)::UBIGINT observations
            FROM {table} WHERE reason IS NOT NULL OR
                (kind<>'wait' AND missing_owner) GROUP BY ALL
        ), reasons AS (
            SELECT timing_group,json_group_object(reason_key,observations) unknown_reasons
                FROM unknowns GROUP BY timing_group
        ) SELECT summaries.*,0::UBIGINT active_ms,0::UBIGINT elapsed_ms,0::UBIGINT wait_ms,
            COALESCE(unknown_reasons,'{{}}'::JSON) unknown_reasons
        FROM summaries LEFT JOIN reasons USING(timing_group)");
    Ok(
        query_rows::<Group>(connection, &summary, /*max_rows*/ 16_643)?
            .into_iter()
            .map(|row| (row.timing_group, row.metrics))
            .collect(),
    )
}

fn background_spans(
    connection: &Connection,
    metrics: &mut BTreeMap<String, IntervalMetrics>,
    check: impl Fn() -> Result<()>,
) -> Result<()> {
    let expected: u64 = connection
        .query_row(
            "SELECT count(*)::UBIGINT FROM background_interval_spans",
            [],
            |row| row.get(0),
        )
        .map_err(|error| query_error_at("span_count", error))?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("timing_group", DataType::Utf8, /*nullable*/ false),
        Field::new("metric", DataType::Utf8, /*nullable*/ false),
        Field::new("interval_owner", DataType::Utf8, /*nullable*/ false),
        Field::new("span_start", DataType::Int64, /*nullable*/ false),
        Field::new("span_end", DataType::Int64, /*nullable*/ false),
    ]));
    let mut statement = connection.prepare(
        "SELECT timing_group,metric,interval_owner,span_start,span_end FROM background_interval_spans \
         ORDER BY timing_group,metric,interval_owner,span_start,span_end"
    ).map_err(|error| query_error_at("sort_prepare", error))?;
    check()?;
    let stream = statement
        .stream_arrow([], schema)
        .map_err(|error| query_error_at("sort_start", error))?;
    let mut current: Option<(String, String, String, i64)> = None;
    let mut consumed = 0_u64;
    for batch in stream {
        let group = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| invalid("invalid background interval group column"))?;
        let metric = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| invalid("invalid background interval metric column"))?;
        let owner = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| invalid("invalid background interval owner column"))?;
        let start = batch
            .column(3)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| invalid("invalid background interval start column"))?;
        let end = batch
            .column(4)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| invalid("invalid background interval end column"))?;
        for index in 0..batch.num_rows() {
            if consumed.is_multiple_of(4096) {
                check()?;
            }
            let (group, metric, owner, start, end) = (
                group.value(index),
                metric.value(index),
                owner.value(index),
                start.value(index),
                end.value(index),
            );
            let covered = if let Some((prior_group, prior_metric, prior_owner, prior_end)) =
                &current
                && (
                    prior_group.as_str(),
                    prior_metric.as_str(),
                    prior_owner.as_str(),
                ) == (group, metric, owner)
            {
                start.max(*prior_end)
            } else {
                start
            };
            let added = u64::try_from((i128::from(end) - i128::from(covered)).max(0))
                .map_err(|_| invalid("background interval duration overflow"))?;
            let row = metrics
                .get_mut(group)
                .ok_or_else(|| invalid("background interval group missing its summary"))?;
            let measured = match metric {
                "active" => &mut row.active_ms,
                "elapsed" => &mut row.elapsed_ms,
                "wait" => &mut row.wait_ms,
                _ => return Err(invalid("invalid background interval metric")),
            };
            *measured = measured
                .checked_add(added)
                .ok_or_else(|| invalid("background interval duration overflow"))?;
            if let Some((prior_group, prior_metric, prior_owner, prior_end)) = &mut current
                && (
                    prior_group.as_str(),
                    prior_metric.as_str(),
                    prior_owner.as_str(),
                ) == (group, metric, owner)
            {
                *prior_end = (*prior_end).max(end);
            } else {
                current = Some((group.to_owned(), metric.to_owned(), owner.to_owned(), end));
            }
            consumed = consumed
                .checked_add(1)
                .ok_or_else(|| invalid("background interval row count overflow"))?;
        }
    }
    check()?;
    // DuckDB's Arrow stream exposes end-of-stream without a fetch error. An
    // interrupted or incomplete result must never become a completed union.
    if consumed != expected {
        return Err(invalid(
            "background interval stream ended before its exact source count",
        ));
    }
    Ok(())
}

fn query_error_at(stage: &str, error: duckdb::Error) -> crate::StorageError {
    crate::StorageError::Columnar(format!(
        "background interval stage {stage}: {}",
        query_error(error)
    ))
}

/// Keep one numeric span per valid operation. Counts and unknown reasons can
/// be grouped before expanding the independent outcome sets. Durations cannot
/// be added across sets, so merge the same span into each applicable union.
pub(crate) fn finite_interval_metrics(
    connection: &Connection,
    operations: &str,
    start_ms: i64,
    end_ms: i64,
) -> Result<BTreeMap<String, IntervalMetrics>> {
    let rows = interval_rows_query(operations, start_ms, end_ms);
    let drop_tables = "DROP TABLE IF EXISTS timing_summary;
        DROP TABLE IF EXISTS timing_dimensions; DROP TABLE IF EXISTS timing_spans";
    connection.execute_batch(drop_tables).map_err(query_error)?;
    let result = finite_intervals(connection, &rows);
    let cleanup = connection.execute_batch(drop_tables).map_err(query_error);
    let metrics = result?;
    cleanup?;
    Ok(metrics)
}

fn finite_intervals(
    connection: &Connection,
    rows: &str,
) -> Result<BTreeMap<String, IntervalMetrics>> {
    let profile = crate::report::ReportProfile::preparation();
    let summary = format!(
        "CREATE TEMP TABLE timing_summary AS
            SELECT unnest(CASE WHEN timing_group='unattributed' THEN ['totals','unattributed']
                ELSE ['totals','attributed',timing_group] END) timing_group, * EXCLUDE (timing_group)
            FROM (SELECT timing_group,kind,reason,
                interval_owner IS NULL AND clipped_start<clipped_end missing_owner,
                min(started_at_ms) started_at_ms, max(ended_at_ms) ended_at_ms,
                sum(observation_weight)::UBIGINT observation_weight
                FROM ({rows}) GROUP BY ALL)"
    );
    let mut metrics = profile.stage("timing_summary", || {
        connection.execute_batch(&summary).map_err(query_error)?;
        interval_summaries(connection, "timing_summary")
    })?;
    if metrics.is_empty() {
        return Ok(metrics);
    }
    // Rank complete strings, including owners shared across several work
    // bindings. No hash or inferred identity participates in the union.
    let valid = format!(
        "SELECT timing_group,CASE WHEN kind<>'wait' THEN interval_owner END span_owner,
                kind='wait' is_wait,clipped_start::BIGINT span_start,clipped_end::BIGINT span_end
         FROM ({rows}) WHERE reason IS NULL AND clipped_start<clipped_end"
    );
    let dimensions = format!(
        "CREATE TEMP TABLE timing_dimensions AS
            SELECT *,dense_rank() OVER (ORDER BY timing_group) group_number,
                     dense_rank() OVER (ORDER BY span_owner) owner_number
            FROM (SELECT DISTINCT timing_group,span_owner FROM ({valid}))"
    );
    profile.stage("timing_dimensions", || {
        connection.execute_batch(&dimensions).map_err(query_error)
    })?;
    let spans = format!(
        "CREATE TEMP TABLE timing_spans AS
            SELECT d.group_number::BIGINT group_number,
                CASE WHEN v.is_wait THEN -1 WHEN v.span_owner IS NULL THEN 0
                     ELSE d.owner_number END::BIGINT owner_number,
                v.span_start,v.span_end FROM ({valid}) v JOIN timing_dimensions d
                ON v.timing_group=d.timing_group AND v.span_owner IS NOT DISTINCT FROM d.span_owner"
    );
    profile.stage("timing_spans", || {
        connection.execute_batch(&spans).map_err(query_error)
    })?;
    #[derive(Deserialize)]
    struct Group {
        group_number: usize,
        timing_group: String,
    }
    let mut labels = query_rows::<Group>(
        connection,
        "SELECT DISTINCT group_number,timing_group FROM timing_dimensions",
        /*max_rows*/ 16_643,
    )?;
    labels.sort_unstable_by_key(|label| label.group_number);
    if labels
        .iter()
        .enumerate()
        .any(|(index, label)| label.group_number != index + 1)
    {
        return Err(invalid("non-contiguous timing group ranks"));
    }
    connection
        .execute_batch("DROP TABLE timing_summary; DROP TABLE timing_dimensions")
        .map_err(query_error)?;
    let (all, active): (u64, u64) = connection
        .query_row(
            "SELECT count(*),count(*) FILTER (WHERE owner_number>0) FROM timing_spans",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(query_error)?;
    // Position zero is unused by dense_rank. Keep totals and attribution
    // independent of the per-outcome union, even for overlapping intervals.
    let mut groups = vec![Union::default(); labels.len() + 1];
    let mut total = Union::default();
    let mut attributed = Union::default();
    for (order, expected, by_owner) in [
        ("ORDER BY span_start", all, false),
        (
            "WHERE owner_number>0 ORDER BY owner_number,span_start",
            active,
            true,
        ),
    ] {
        if expected == 0 {
            continue;
        }
        let stage = if by_owner {
            "timing_active"
        } else {
            "timing_elapsed_wait"
        };
        profile.stage(stage, || {
            let schema = Arc::new(Schema::new(
                ["group_number", "owner_number", "span_start", "span_end"]
                    .map(|column| Field::new(column, DataType::Int64, /*nullable*/ false))
                    .to_vec(),
            ));
            let mut statement = connection
                .prepare(&format!(
                    "SELECT group_number,owner_number,span_start,span_end FROM timing_spans {order}"
                ))
                .map_err(query_error)?;
            let stream = statement.stream_arrow([], schema).map_err(query_error)?;
            let mut consumed = 0u64;
            for batch in stream {
                let column = |index| {
                    batch
                        .column(index)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| invalid("invalid numeric timing column"))
                };
                let (group, owner, start, end) = (column(0)?, column(1)?, column(2)?, column(3)?);
                for index in 0..batch.num_rows() {
                    let key = usize::try_from(group.value(index))
                        .ok()
                        .filter(|&value| value > 0 && value < groups.len())
                        .ok_or_else(|| invalid("unknown timing group"))?;
                    let span = Span {
                        owner: owner.value(index),
                        start: start.value(index),
                        end: end.value(index),
                        by_owner,
                    };
                    total.extend(span)?;
                    groups[key].extend(span)?;
                    if labels[key - 1].timing_group != "unattributed" {
                        attributed.extend(span)?;
                    }
                    consumed = consumed
                        .checked_add(1)
                        .ok_or_else(|| invalid("timing stream count overflow"))?;
                }
            }
            // The Arrow stream reports both failed and successful fetches as EOF.
            if consumed != expected {
                return Err(invalid("timing stream ended before its exact source count"));
            }
            Ok(())
        })?;
    }
    total.apply(
        metrics
            .get_mut("totals")
            .ok_or_else(|| invalid("missing timing totals"))?,
    );
    if let Some(row) = metrics.get_mut("attributed") {
        attributed.apply(row);
    }
    for (label, union) in labels.into_iter().zip(groups.into_iter().skip(1)) {
        union.apply(
            metrics
                .get_mut(&label.timing_group)
                .ok_or_else(|| invalid("missing timing summary"))?,
        );
    }
    Ok(metrics)
}

#[derive(Clone, Copy)]
struct Span {
    owner: i64,
    start: i64,
    end: i64,
    by_owner: bool,
}

#[derive(Clone, Default)]
struct Union {
    owner: i64,
    elapsed: Coverage,
    wait: Coverage,
    active: Coverage,
}

impl Union {
    fn extend(&mut self, span: Span) -> Result<()> {
        let metric = if span.by_owner {
            if self.owner != span.owner {
                self.owner = span.owner;
                self.active.end = None;
            }
            &mut self.active
        } else if span.owner < 0 {
            &mut self.wait
        } else {
            &mut self.elapsed
        };
        let start = span.start.max(metric.end.unwrap_or(span.start));
        let added = span.end.max(start).abs_diff(start);
        metric.duration = metric
            .duration
            .checked_add(added)
            .ok_or_else(|| invalid("timing duration overflow"))?;
        metric.end = Some(span.end.max(start));
        Ok(())
    }

    fn apply(self, target: &mut IntervalMetrics) {
        target.active_ms = self.active.duration;
        target.elapsed_ms = self.elapsed.duration;
        target.wait_ms = self.wait.duration;
    }
}

#[derive(Clone, Default)]
struct Coverage {
    end: Option<i64>,
    duration: u64,
}
