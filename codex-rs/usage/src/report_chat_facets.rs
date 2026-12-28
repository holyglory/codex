//! Exact additive facets for uncorrected, full-history chat measurements.
//! Per-observation identities are resolved before aggregation. Explicit
//! overrides still use the original pinned operation and token detail.
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::hash::BuildHasher;

use serde_json::Value;
use serde_json::json;

use super::chat_operations::Group;
use super::chat_operations::Operations;
use super::chat_operations::TokenDimensions;
use super::packed_metrics::BorrowedMetric;
use crate::Result;
use crate::report_metrics::Costs;
use crate::report_query::checkpoint::put_json;
use crate::report_query::checkpoint::take_json;
use crate::review_state::invalid;

#[path = "report_chat_statistics.rs"]
mod statistics;

#[derive(Default, serde::Deserialize, serde::Serialize)]
pub(super) struct Totals {
    all: [u64; 4],
    measured: [u64; 6],
    unknown: [u64; 6],
    incomplete: u64,
    observations: u64,
    context: [u64; 5],
    context_unknown: [u64; 5],
    windows: BTreeMap<String, u64>,
    missing_window: u64,
    gaps: BTreeMap<String, [u64; 2]>,
    activities: FacetIndex<2>,
    work: FacetIndex<3>,
    // Every saved prefix belongs to one thread. Reconstruct the origin on
    // restore, then clear it if another member contributes to the same job.
    #[serde(skip)]
    work_threads: Vec<Option<String>>,
    #[serde(skip)]
    pub(super) hours: Option<crate::report_facets::TokenHours>,
    costs: Costs,
}

type Labels = [Option<String>; 3];
const MAX_FACET_TEXT: usize = 64 << 20;

/// Adjacent measurements often share an activity or assignment. Keep the
/// original strings once per key and compare every hash hit for equality.
#[derive(Default, serde::Deserialize, serde::Serialize)]
#[serde(bound(
    serialize = "[u64; N]: serde::Serialize",
    deserialize = "[u64; N]: serde::Deserialize<'de>"
))]
struct FacetIndex<const N: usize> {
    #[serde(skip)]
    buckets: HashMap<u64, Vec<usize>>,
    rows: Vec<(Labels, [u64; N])>,
    #[serde(skip)]
    recent: usize,
    #[serde(skip)]
    bytes: usize,
}

impl<const N: usize> FacetIndex<N> {
    fn lookup(&mut self, labels: [Option<&str>; 3]) -> Result<&mut [u64; N]> {
        let matches =
            |(names, _): &(Labels, [u64; N])| names.each_ref().map(Option::as_deref) == labels;
        if !self.rows.get(self.recent).is_some_and(matches) {
            let hash = self.buckets.hasher().hash_one(labels);
            let bucket = self.buckets.entry(hash).or_default();
            if let Some(&id) = bucket.iter().find(|&&id| matches(&self.rows[id])) {
                self.recent = id;
            } else {
                self.bytes += labels
                    .iter()
                    .flatten()
                    .map(|name| name.len())
                    .sum::<usize>();
                if self.rows.len() >= 16_384 || self.bytes > MAX_FACET_TEXT {
                    return Err(invalid("chat facet capacity exceeded"));
                }
                self.recent = self.rows.len();
                self.rows
                    .push((labels.map(|name| name.map(str::to_owned)), [0; N]));
                bucket.push(self.recent);
            }
        }
        Ok(&mut self.rows[self.recent].1)
    }

    fn sorted(mut self) -> impl Iterator<Item = (Labels, [u64; N])> {
        self.rows.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.rows.into_iter()
    }

    fn rebuild_prefix(&mut self) -> Result<()> {
        // Reuse the same label limits and collision checks as a fresh row.
        for (index, (labels, values)) in std::mem::take(&mut self.rows).into_iter().enumerate() {
            if index.is_multiple_of(256) {
                crate::read_cancel::check()?;
            }
            *self.lookup(labels.each_ref().map(Option::as_deref))? = values;
            if self.recent != index {
                return Err(invalid("duplicate saved chat facet"));
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
pub(crate) struct Facets {
    groups: Vec<Group>,
    work: Vec<(Labels, [u64; 3])>,
    work_threads: Vec<Option<String>>,
    pub(crate) totals: [i64; 4],
    pub(crate) tokens: Value,
    pub(crate) context: Value,
    pub(crate) gaps: Vec<Value>,
    pub(crate) activities: Vec<Value>,
    pub(crate) hours: Option<Vec<Value>>,
    pub(crate) costs: crate::report_metrics::CostGroups,
}

fn add(destination: &mut u64, value: u64) -> Result<()> {
    *destination = destination
        .checked_add(value)
        .ok_or_else(|| invalid("chat measurement overflow"))?;
    Ok(())
}

fn count(labels: &mut BTreeMap<String, u64>, key: &str, n: u64) -> Result<()> {
    if let Some(value) = labels.get_mut(key) {
        return add(value, n);
    }
    if labels.len() >= 16_384 {
        return Err(invalid("too many context classes"));
    }
    labels.insert(key.to_owned(), n);
    Ok(())
}

impl Totals {
    fn record_work_origin(&mut self, thread: &str) -> Result<()> {
        // Retained origins share the work label budget, including IDs
        // from the fresh tail that never passed through the block writer.
        self.work.bytes = self
            .work
            .bytes
            .checked_add(thread.len())
            .filter(|&bytes| bytes <= MAX_FACET_TEXT)
            .ok_or_else(|| invalid("chat facet capacity exceeded"))?;
        self.work_threads.push(Some(thread.to_owned()));
        Ok(())
    }

    pub(super) fn save_prefix(&self, out: &mut Vec<u8>) -> Result<()> {
        crate::read_cancel::check()?;
        put_json(out, self)
    }

    pub(super) fn restore_prefix(input: &mut &[u8], thread: &str) -> Result<Self> {
        crate::read_cancel::check()?;
        let mut totals: Self = take_json(input)?;
        if totals.windows.len() > 16_384
            || totals.gaps.len() > 32
            || totals.incomplete > totals.observations
            || totals.missing_window > totals.observations
        {
            return Err(invalid("invalid saved chat measurement counts"));
        }
        totals.activities.rebuild_prefix()?;
        totals.work.rebuild_prefix()?;
        for _ in 0..totals.work.rows.len() {
            totals.record_work_origin(thread)?;
        }
        totals.costs.rebuild_prefix()?;
        Ok(totals)
    }

    pub(super) fn observe(
        &mut self,
        operations: &mut Operations,
        thread: &str,
        row: BorrowedMetric<'_>,
    ) -> Result<()> {
        let tokens = [
            row.provider_total_tokens,
            row.input_tokens,
            row.cached_input_tokens,
            row.output_tokens,
            row.reasoning_output_tokens,
            row.cache_write_input_tokens,
        ];
        let n = row.observation_count.unwrap_or(1);
        for (sum, value) in self.all.iter_mut().zip(&tokens[1..5]) {
            add(sum, value.unwrap_or_default())?;
        }
        if row.event == Some("coverage_gap")
            || row.missing_observations_sum.is_some()
            || row.missing_observations.is_some()
        {
            let measures = self
                .gaps
                .entry(row.coverage.unwrap_or("unknown").to_owned())
                .or_default();
            add(&mut measures[0], n)?;
            add(
                &mut measures[1],
                row.missing_observations_sum
                    .or(row.missing_observations)
                    .unwrap_or_default(),
            )?;
            if self.gaps.len() > 32 {
                return Err(invalid("too many chat coverage groups"));
            }
        }
        // Match review_aggregate::TOKEN_PREDICATE, including an observed
        // provider zero and token observations with entirely absent usage.
        if row.event != Some("token_observation")
            && row.provider_total_tokens.is_none()
            && tokens.iter().all(|n| n.unwrap_or_default() == 0)
        {
            return Ok(());
        }
        add(&mut self.observations, n)?;
        if row.coverage != Some("recorded") {
            add(&mut self.incomplete, n)?;
        }
        for (index, value) in tokens.into_iter().enumerate() {
            let supplied = match index {
                0 => row.provider_total_unknowns,
                5 => row.cache_write_unknowns,
                _ => None,
            };
            add(&mut self.measured[index], value.unwrap_or_default())?;
            add(
                &mut self.unknown[index],
                supplied.unwrap_or_else(|| if value.is_some() { 0 } else { n }),
            )?;
        }
        for (index, value) in row.context.into_iter().enumerate() {
            if n == 1
                && let Some(measured) = value
            {
                add(&mut self.context[index], measured)?;
            } else {
                add(&mut self.context_unknown[index], n)?;
            }
        }
        if n == 1
            && let Some(class) = row.window_class
        {
            count(&mut self.windows, class, n)?;
        } else {
            add(&mut self.missing_window, n)?;
        }
        operations.observe_token(&row, |dimensions| {
            self.attributed(thread, &row, &dimensions, n)
        })
    }

    fn attributed(
        &mut self,
        thread: &str,
        row: &BorrowedMetric<'_>,
        d: &TokenDimensions<'_>,
        n: u64,
    ) -> Result<()> {
        self.costs.observe(row, d)?;
        let measured = row.provider_total_tokens.unwrap_or_default();
        let unknown = row.provider_total_unknowns.unwrap_or_else(|| {
            if row.provider_total_tokens.is_none() {
                n
            } else {
                0
            }
        });
        let activity = self
            .activities
            .lookup([d.phase, d.activity, d.classification].map(Some))?;
        add(&mut activity[0], measured)?;
        add(&mut activity[1], unknown)?;
        if let Some(hours) = &mut self.hours {
            hours.observe(
                row.observed_at_ms,
                d.phase,
                row.provider_total_tokens,
                n,
                unknown,
            )?;
        }
        if d.work_native_project_id.is_some() {
            let work =
                self.work
                    .lookup([d.work_native_project_id, d.workstream_id, d.work_outcome_id])?;
            add(&mut work[0], measured)?;
            add(&mut work[1], unknown)?;
            add(&mut work[2], n)?;
            let index = self.work.recent;
            if index == self.work_threads.len() {
                self.record_work_origin(thread)?;
            } else if self.work_threads[index].as_deref() != Some(thread) {
                self.work_threads[index] = None;
            }
        }
        Ok(())
    }

    pub(super) fn finish(self, groups: Vec<Group>) -> Result<Facets> {
        crate::read_cancel::check()?;
        let costs = self.costs.finish()?;
        let totals = self.all.map(i64::try_from);
        let [a, b, c, d] = totals;
        let signed = |error: std::num::TryFromIntError| invalid(&error.to_string());
        let totals = [
            a.map_err(signed)?,
            b.map_err(signed)?,
            c.map_err(signed)?,
            d.map_err(signed)?,
        ];
        let mut tokens = json!({"observations":self.observations,"incomplete":self.incomplete});
        for (index, name) in [
            "total_tokens",
            "input_tokens",
            "cached_input_tokens",
            "output_tokens",
            "reasoning_output_tokens",
            "cache_write_input_tokens",
        ]
        .iter()
        .enumerate()
        {
            tokens[*name] = json!(i64::try_from(self.measured[index]).map_err(signed)?);
            tokens[format!("missing_{name}")] = json!(self.unknown[index]);
        }
        let classes = self
            .windows
            .into_iter()
            .map(|(name, n)| json!({"class":name,"observations":n}))
            .collect::<Vec<_>>();
        let mut context = json!({"observations":self.observations,"window_unknown":self.missing_window,
            "window_classes":classes,"window_classes_omitted":0,"window_class_observations_omitted":0});
        for (index, (name, unknown)) in [
            ("prompt_tokens", "prompt_unknown"),
            ("context_tokens", "context_unknown"),
            ("cache_tokens", "cache_unknown"),
            ("compaction_count", "compaction_unknown"),
            ("context_window_tokens", "context_window_unknown"),
        ]
        .into_iter()
        .enumerate()
        {
            context[name] = json!(self.context[index]);
            context[unknown] = json!(self.context_unknown[index]);
        }
        let gaps=self.gaps.into_iter().map(|(state,[n,missing])|json!({"state":state,"count":n,"missingObservations":missing})).collect();
        let activities=self.activities.sorted().map(|([phase,activity,provenance],[measured,unknown])|json!({
            "phase":phase,"activity":activity,"provenance":provenance,"measuredTokens":measured,"unknownObservations":unknown
        })).collect();
        Ok(Facets {
            groups,
            work: self.work.rows,
            work_threads: self.work_threads,
            totals,
            tokens,
            context,
            gaps,
            activities,
            hours: self.hours.map(crate::report_facets::TokenHours::into_rows),
            costs,
        })
    }
}

#[cfg(test)]
#[path = "report_chat_facets_tests.rs"]
mod tests;
