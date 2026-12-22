//! One prepared, immutable report view shared by a finite request.

use std::collections::BTreeSet;

use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::BoundOperationEffort;
use crate::BoundWorkEffort;
use crate::OperationPage;
use crate::OperationSelection;
use crate::RecordCursor;
use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::report_query::ReportQuery;

/// Reuse one canonical selection for a pinned reader, range, and scope.
/// This view owns only temporary query tables; it never publishes accounting.
pub struct UsageWindow<'a> {
    reader: &'a UsageReader,
    range: TimeRange,
    filter: &'a UsageFilter,
    query: ReportQuery,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all(serialize = "camelCase"))]
struct WorktreeRow {
    worktree_key: Option<String>,
    repository_key: Option<String>,
    label: Option<String>,
    operation_count: u64,
    model_request_count: u64,
    tool_count: u64,
    total_tokens: Option<u64>,
    unknown_token_observations: u64,
    #[serde(skip_serializing)]
    observations: u64,
}

impl UsageReader {
    pub(crate) fn exact_token_window(&self, range: TimeRange) -> bool {
        self.manifest.unapplied_retention_corrections == 0
            && self.manifest.unapplied_retention_records == 0
            && (range == TimeRange::all() || self.manifest.retired_review_contributions == 0)
    }

    /// Prepare one immutable report view for related finite-window reads.
    pub fn prepare_window<'a>(
        &'a self,
        range: TimeRange,
        filter: &'a UsageFilter,
    ) -> Result<UsageWindow<'a>> {
        Ok(UsageWindow {
            reader: self,
            range,
            filter,
            query: ReportQuery::new(self, range, filter)?,
        })
    }
}

impl UsageWindow<'_> {
    /// Measure independently selected outcome sets using this prepared view.
    pub fn outcome_timings(
        &self,
        overrides: &std::collections::BTreeMap<String, crate::OutcomeTimingContext>,
        workstream: Option<&str>,
    ) -> Result<crate::OutcomeTimings> {
        crate::outcome_timing::from_query(&self.query, self.range, overrides, workstream)
    }

    /// Read exact totals and canonical counts from this prepared selection.
    pub fn summary(&self) -> Result<Value> {
        self.reader
            .summary_from_query(self.range, self.filter, &self.query)
    }

    /// Read performance and coverage without preparing another selection.
    pub fn performance_review(&self) -> Result<Value> {
        self.reader
            .review_from_query(self.range, self.filter, &self.query)
    }

    /// Attach checkout counts to finite repository and checkout reports.
    /// Use the same selected operations and corrected measurements as the
    /// report, including the weights of retained aggregates.
    pub fn add_worktree_summary(&self, report: &mut Value) -> Result<()> {
        if self.filter.repository_id.is_none() && !self.filter.filters_worktrees() {
            return Ok(());
        }
        let operations = &self.query.operation_statistics;
        let contributions = &self.query.contributions;
        let token = crate::review_aggregate::TOKEN_PREDICATE;
        let exact = self.reader.exact_token_window(self.range);
        let sql = format!(
            "WITH facts AS (
                SELECT repository_id,worktree_key,kind,operation_count,
                       0::UBIGINT observations,NULL::UBIGINT tokens,0::UBIGINT unknowns
                FROM ({operations}) WHERE kind <> 'wait'
                UNION ALL
                SELECT repository_id,worktree_key,NULL,0,COALESCE(observation_count,1),
                       provider_total_tokens,COALESCE(provider_total_unknowns,
                           IF(provider_total_tokens IS NULL,COALESCE(observation_count,1),0))
                FROM ({contributions}) WHERE {token}
            )
            SELECT worktree_key,
                   IF(worktree_key IS NULL, NULL, repository_id) AS repository_key,
                   'Checkout ' || right(worktree_key, 8) AS label,
                   sum(operation_count)::UBIGINT AS operation_count,
                   sum(IF(kind='model_request',operation_count,0))::UBIGINT AS model_request_count,
                   sum(IF(kind='tool',operation_count,0))::UBIGINT AS tool_count,
                   IF({exact} AND sum(unknowns)=0, sum(tokens)::UBIGINT, NULL) AS total_tokens,
                   sum(unknowns)::UBIGINT AS unknown_token_observations,
                   sum(observations)::UBIGINT AS observations
            FROM facts GROUP BY ALL ORDER BY worktree_key"
        );
        let rows = crate::review_storage::query_rows::<WorktreeRow>(
            &self.query.connection,
            &sql,
            /*max_rows*/ 4096,
        )?;
        let mut assigned = Vec::new();
        let mut operations = [0_u64; 2];
        let mut observations = [0_u64; 2];
        for row in rows {
            let has_key = row.worktree_key.is_some();
            let index = usize::from(has_key);
            operations[index] += row.operation_count;
            observations[index] += row.observations;
            if has_key {
                assigned.push(row);
            }
        }
        report["worktrees"] = serde_json::to_value(assigned)?;
        report["worktreeCoverage"] = json!({
            "assignedOperationCount":operations[1],"unassignedOperationCount":operations[0],
            "assignedTokenObservationCount":observations[1],"unassignedTokenObservationCount":observations[0]
        });
        Ok(())
    }

    /// Read sparse work assignments, preserving exceptional declarations.
    pub fn bound_work_effort(
        &self,
        exceptional: &BTreeSet<String>,
    ) -> Result<Vec<BoundWorkEffort>> {
        crate::work_binding_report::bound_work_effort_from_query(
            &self.query,
            self.range,
            exceptional,
        )
    }

    /// Read evidence for the same bounded exceptional operation identities.
    pub fn bound_operation_effort(
        &self,
        operation_ids: &BTreeSet<String>,
    ) -> Result<Vec<BoundOperationEffort>> {
        self.reader
            .bound_effort_from_query(self.range, operation_ids, &self.query)
    }

    /// Page canonical operations from this exact prepared selection.
    pub fn operation_page(
        &self,
        selection: OperationSelection,
        after: Option<&RecordCursor>,
        limit: usize,
    ) -> Result<OperationPage> {
        self.reader
            .operation_page_from_query(selection, after, limit, &self.query)
    }
}
