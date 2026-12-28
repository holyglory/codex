//! Exact late operation addresses participate in the work join only.
//! Activity, timing, provider coverage and operation counts retain their
//! original in-window scopes, as in report_links::projection.
use super::BorrowedMetric;
use super::Operations;
use crate::Result;
use crate::read_cancel::check;
use crate::review_state::ReviewOperation;

#[derive(Default)]
pub(super) struct Links {
    pub(super) response_match: bool,
    pub(super) rows: Vec<ReviewOperation>,
}

impl Operations {
    /// Called only after a complete scan with no saved measurement prefix.
    /// A late response can resolve or invalidate a link on another token.
    /// Recompute all token facets in that case, preserving the original
    /// operations and their idempotent provider-total coverage flags.
    pub(in crate::report_query) fn resolve_late(
        &mut self,
        lookup: impl FnOnce(Vec<String>) -> Result<Option<Vec<ReviewOperation>>>,
        measure: impl FnOnce(&mut Self) -> Result<()>,
    ) -> Result<Option<Vec<ReviewOperation>>> {
        check()?;
        if self.fallback {
            return Ok(None);
        }
        if self.missing.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let Some(rows) = lookup(self.missing.drain().collect())? else {
            return Ok(None);
        };
        // A late operation without work cannot affect a work tuple unless
        // a unique in-window response could have supplied one. Keep even
        // these rows for explicit operation overrides on deferred detail.
        if rows.is_empty()
            || (!self.late.response_match
                && rows.iter().all(|row| {
                    row.work_native_project_id.is_none()
                        && row.workstream_id.is_none()
                        && row.work_outcome_id.is_none()
                        && row
                            .response_id
                            .as_deref()
                            .is_none_or(|id| self.response_ids.get(id).is_none())
                }))
        {
            return Ok(Some(rows));
        }
        let expected = std::mem::take(&mut self.metrics);
        self.late.rows = rows;
        measure(self)?;
        check()?;
        if self.fallback || self.metrics != expected {
            return Ok(None);
        }
        Ok(Some(std::mem::take(&mut self.late.rows)))
    }

    /// Match work_contribution_source over the selected operations plus
    /// the distinct late rows. Count response uniqueness over their union.
    pub(super) fn late_work(&self, token: &BorrowedMetric<'_>) -> [Option<&str>; 3] {
        let late = &self.late.rows;
        let scoped = |id: &str| {
            let index = self.operation_ids.get(id)?;
            let op = &self.direct[index as usize];
            op.observed.then_some(op)
        };
        let direct = token
            .operation_id
            .filter(|id| scoped(id).is_some() || late.iter().any(|row| row.operation_id == *id));
        let response = token.response_id.and_then(|id| {
            let local = self.response_ids.get(id);
            let mut other = late
                .iter()
                .filter(|row| row.response_id.as_deref() == Some(id));
            match (local, other.next()) {
                (Some(index), None) => self.responses[index as usize]
                    .unique
                    .map(|key| self.operation_ids.name(key)),
                (None, Some(row)) if other.next().is_none() => Some(row.operation_id.as_str()),
                _ => None,
            }
        });
        if direct.zip(response).is_some_and(|(a, b)| a != b) {
            return [None; 3];
        }
        let Some(id) = direct.or(response) else {
            return [None; 3];
        };
        if let Some(op) = scoped(id) {
            let fields = &self.statistics.groups[op.group as usize].dimensions;
            [
                fields[8].as_deref(),
                fields[9].as_deref(),
                fields[10].as_deref(),
            ]
        } else if let Some(row) = late.iter().find(|row| row.operation_id == id) {
            [
                row.work_native_project_id.as_deref(),
                row.workstream_id.as_deref(),
                row.work_outcome_id.as_deref(),
            ]
        } else {
            [None; 3]
        }
    }
}
