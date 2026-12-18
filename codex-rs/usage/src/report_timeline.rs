//! Read an optional compact timeline from a complete, pinned chat selection.
//! Only individual request and link rows need a wide projection. Tools and
//! waits keep an integer reference to shared dimensions until a report uses
//! them. Raw operation pages always read the original operation descriptions.
use std::collections::BTreeMap;
use std::path::Path;

use duckdb::Connection;

use super::selection::OPERATION_FACTS;
use crate::Result;
use crate::TimeRange;
use crate::reader_query::query_error;
use crate::review_accelerator::Selection;
use crate::review_accelerator::is_clustered_file;
use crate::review_storage::parquet_source;

pub(super) struct Timeline {
    source: String,
    detail: String,
    interval: String,
}

impl Timeline {
    pub(super) fn select(
        root: &Path,
        selected: &Selection,
        files: &[String],
        dimension: &str,
        range: TimeRange,
        replacements: &BTreeMap<&str, Vec<u64>>,
        fresh: impl FnOnce(&[String]) -> Result<String>,
    ) -> Result<Option<Self>> {
        let prefix = files.partition_point(|file| is_clustered_file(file));
        let (clusters, rest) = files.split_at(prefix);
        let Some(timelines) = selected.timeline_files(clusters) else {
            return Ok(None);
        };
        let input = parquet_source(root, &timelines)?;
        let source = format!("SELECT * FROM {input} AS r WHERE {dimension}");
        let mut interval = format!(
            "(started_at_ms IS NULL OR started_at_ms < {end})
             AND (ended_at_ms IS NULL OR ended_at_ms > {start}
                OR (ended_at_ms = started_at_ms AND ended_at_ms = {start}))",
            start = range.start_ms(),
            end = range.end_ms()
        );
        // Each operation has one globally unique first address, including
        // after identifier reuse. The journal wins even outside the range.
        if !replacements.is_empty() {
            let replaced = replacements
                .values()
                .flatten()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join(",");
            interval.push_str(&format!(" AND first_sequence NOT IN ({replaced})"));
        }
        let fresh = fresh(rest)?;
        let detail = format!(
            "WITH facts AS (
                 SELECT * FROM report_slice.timeline WHERE intervals IS NULL AND {interval}
             ), corrected AS (
                 SELECT r.* EXCLUDE (phase,activity,classification),
                        COALESCE(c.phase,r.phase) phase,COALESCE(c.activity,r.activity) activity,
                        COALESCE(c.classification,r.classification) classification
                 FROM facts r LEFT JOIN selected_classifications c USING (operation_id)
             ) SELECT first_sequence,{OPERATION_FACTS} FROM corrected
             UNION ALL SELECT first_sequence,{OPERATION_FACTS} FROM ({fresh})"
        );
        Ok(Some(Self {
            source,
            detail,
            interval,
        }))
    }

    pub(super) fn materialize(&self, db: &Connection) -> Result<()> {
        let source = &self.source;
        let detail = &self.detail;
        let interval = &self.interval;
        db.execute_batch(&format!(
            "CREATE TABLE report_slice.timeline AS {source};
             CREATE TABLE report_slice.scoped_operations AS {detail};
             CREATE TABLE report_slice.spans AS
             WITH expanded AS (
                 SELECT rowid AS dimension_id,unnest(operation_ids) AS operation_id,
                        unnest(intervals) AS span FROM report_slice.timeline WHERE intervals IS NOT NULL
             ), points AS (
                 SELECT dimension_id,operation_id,span.* FROM expanded
             ) SELECT p.*,c.phase,c.activity,c.classification
               FROM points p LEFT JOIN selected_classifications c USING (operation_id)
               WHERE {interval};
             CREATE VIEW grouped_operations AS
             SELECT p.first_sequence,d.kind,d.thread_id,d.repository_id,d.tool,
                 COALESCE(p.phase,d.phase) phase,COALESCE(p.activity,d.activity) activity,
                 COALESCE(p.classification,d.classification) classification,d.outcome,d.agent_id,
                 d.work_native_project_id,d.workstream_id,d.work_outcome_id,p.operation_id,
                 NULL::VARCHAR response_id,p.started_at_ms,p.ended_at_ms,p.terminal_observed,
                 p.attempt_number,NULL::VARCHAR retry_of_operation_id,NULL::VARCHAR rework_of_operation_id
             FROM report_slice.spans p JOIN report_slice.timeline d ON p.dimension_id=d.rowid;
             CREATE VIEW all_selected_operations AS
                 SELECT * FROM report_slice.scoped_operations UNION ALL SELECT * FROM grouped_operations"
        )).map_err(query_error)
    }

    /// The omitted rows have no response, retry or rework links. They can
    /// affect a token only through an exact direct ID. Keep ordinary facts
    /// available for exceptional declarations, intervals and operation counts.
    pub(super) fn select_links(db: &Connection) -> Result<()> {
        db.execute_batch(
            "CREATE TABLE selected_operations AS
                 SELECT * FROM report_slice.scoped_operations
                 UNION ALL
                 SELECT * FROM grouped_operations SEMI JOIN
                    (SELECT operation_id FROM report_slice.token_metrics WHERE operation_id IS NOT NULL)
                    USING (operation_id)"
        ).map_err(query_error)
    }
}
