//! Fold prepriced measurements at the same grain as cost_query's first
//! aggregation. Only these subtotals cross into the shared report groups.
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::hash::BuildHasher;

use serde_json::Value;
use serde_json::json;
use std::collections::BTreeSet;

use super::CostGroups;
use super::CostTotals;
use crate::Result;
use crate::cost_rollup::IDENTITY;
use crate::read_cancel::check;
use crate::report_query::TokenDimensions;
use crate::report_query::packed_metrics::BorrowedMetric;
use crate::review_state::invalid;

const MAX_GROUPS: usize = 65_536;
const MAX_TEXT: usize = 64 << 20;
const DIMENSIONS: usize = 5 + IDENTITY.len();

#[derive(Default, serde::Deserialize, serde::Serialize)]
pub(crate) struct Costs {
    #[serde(skip)]
    buckets: HashMap<u64, Vec<usize>>,
    rows: Vec<Subtotal>,
    #[serde(skip)]
    recent: usize,
    #[serde(skip)]
    text: usize,
}

#[derive(Default, serde::Deserialize, serde::Serialize)]
struct Subtotal {
    // Work, phase, activity, followed by every pricing identity column.
    labels: [Option<Box<str>>; DIMENSIONS],
    observations: u64,
    // Keep SQL's NULL when every input is missing. In particular, the
    // uncached calculation depends on both gross input and cached input.
    tokens: [Option<u64>; 6],
    unknown_token_observations: u64,
    unknown_writes: u64,
    unknown_tokens: u64,
    actual: u64,
    actual_unknown: u64,
    has_provenance: bool,
    charges: [Option<u64>; 6],
    unknowns: [u64; 7],
}

fn add(sum: &mut u64, amount: u64) -> Result<()> {
    *sum = sum
        .checked_add(amount)
        .ok_or_else(|| invalid("chat cost subtotal overflow"))?;
    Ok(())
}

fn add_present(sum: &mut Option<u64>, amount: Option<u64>) -> Result<()> {
    if let Some(amount) = amount {
        add(sum.get_or_insert(0), amount)?;
    }
    Ok(())
}

impl Subtotal {
    fn observe(&mut self, token: &BorrowedMetric<'_>) -> Result<()> {
        let count = token.observation_count.unwrap_or(1);
        add(&mut self.observations, count)?;
        let values = [
            token.input_tokens,
            token.cached_input_tokens,
            token.cache_write_input_tokens,
            token.output_tokens,
            token.reasoning_output_tokens,
            token.provider_total_tokens,
        ];
        for (sum, value) in self.tokens.iter_mut().zip(values) {
            add_present(sum, value)?;
        }
        let unknown = |amount: Option<u64>| if amount.is_none() { count } else { 0 };
        add(
            &mut self.unknown_token_observations,
            token
                .provider_total_unknowns
                .unwrap_or_else(|| unknown(token.provider_total_tokens)),
        )?;
        add(
            &mut self.unknown_writes,
            token
                .cache_write_unknowns
                .unwrap_or_else(|| unknown(token.cache_write_input_tokens)),
        )?;
        add(
            &mut self.actual,
            token.actual_billing_micros.unwrap_or_default(),
        )?;
        if count != 1 || token.actual_billing_micros.is_none() {
            add(&mut self.actual_unknown, count)?;
        }

        // A null struct and a present struct with all-null identity fields
        // share a group. Even the null row contributes its unknown counts.
        self.has_provenance |= token.has_provenance;
        let charges = if token.has_provenance {
            token.charges
        } else {
            [None; 6]
        };
        let unknowns = if token.has_provenance {
            token.unknowns
        } else {
            [None; 7]
        };
        for (index, amount) in charges.into_iter().enumerate() {
            add_present(&mut self.charges[index], amount)?;
            let missing = unknowns[index].unwrap_or_else(|| unknown(amount));
            add(&mut self.unknowns[index], missing)?;
            if index == 0 && missing > 0 {
                add(
                    &mut self.unknown_tokens,
                    token.provider_total_tokens.unwrap_or_default(),
                )?;
            }
        }
        // Reasoning is a subset of output and is not a fifth billed component.
        let component_unknown = unknowns[6].unwrap_or_else(|| {
            if charges[1..=4].contains(&None) {
                count
            } else {
                0
            }
        });
        add(&mut self.unknowns[6], component_unknown)
    }

    fn merge(&mut self, row: &Self) -> Result<()> {
        self.has_provenance |= row.has_provenance;
        add(&mut self.observations, row.observations)?;
        add(
            &mut self.unknown_token_observations,
            row.unknown_token_observations,
        )?;
        add(&mut self.unknown_writes, row.unknown_writes)?;
        add(&mut self.unknown_tokens, row.unknown_tokens)?;
        add(&mut self.actual, row.actual)?;
        add(&mut self.actual_unknown, row.actual_unknown)?;
        for (sum, value) in self.tokens.iter_mut().zip(row.tokens) {
            add_present(sum, value)?;
        }
        for (sum, value) in self.charges.iter_mut().zip(row.charges) {
            add_present(sum, value)?;
        }
        for (sum, value) in self.unknowns.iter_mut().zip(row.unknowns) {
            add(sum, value)?;
        }
        Ok(())
    }

    fn provenance(&self, identity: [Option<&str>; IDENTITY.len()]) -> Value {
        let mut provenance = json!({
            "observations": self.observations,
            "estimatedApiEquivalentCostMicros": self.charges[0],
            "inputCostMicros": self.charges[1],
            "cachedInputCostMicros": self.charges[2],
            "cacheWriteCostMicros": self.charges[3],
            "outputCostMicros": self.charges[4],
            "reasoningCostMicros": self.charges[5],
            "costCoverage": {
                "estimatedUnknown": self.unknowns[0],
                "inputCostUnknown": self.unknowns[1],
                "cachedInputCostUnknown": self.unknowns[2],
                "cacheWriteCostUnknown": self.unknowns[3],
                "outputCostUnknown": self.unknowns[4],
                "reasoningCostUnknown": self.unknowns[5],
                "componentUnknown": self.unknowns[6]
            }
        });
        for (&field, value) in IDENTITY.iter().zip(identity) {
            provenance[field] = json!(value);
        }
        provenance
    }
}

impl Costs {
    /// Cost identities persist verbatim. Bucket hashes use this process's
    /// seed and the text budget is charged again from the restored labels.
    pub(crate) fn rebuild_prefix(&mut self) -> Result<()> {
        if self.rows.len() > MAX_GROUPS {
            return Err(invalid("too many saved chat cost groups"));
        }
        self.buckets.clear();
        self.text = 0;
        self.recent = 0;
        for (index, row) in self.rows.iter().enumerate() {
            if index.is_multiple_of(256) {
                check()?;
            }
            let labels = row.labels.each_ref().map(Option::as_deref);
            self.text = labels
                .iter()
                .flatten()
                .try_fold(self.text, |bytes, label| bytes.checked_add(label.len()))
                .ok_or_else(|| invalid("saved chat cost text overflow"))?;
            if self.text > MAX_TEXT
                || labels[3].is_none()
                || labels[4].is_none()
                || (labels[2].is_none() && labels[..2].iter().any(Option::is_some))
                || (!row.has_provenance && labels[5..].iter().any(Option::is_some))
            {
                return Err(invalid("invalid saved chat cost labels"));
            }
            let hash = self.buckets.hasher().hash_one(labels);
            let bucket = self.buckets.entry(hash).or_default();
            if bucket.iter().any(|&id| self.rows[id].labels == row.labels) {
                return Err(invalid("duplicate saved chat cost labels"));
            }
            bucket.push(index);
        }
        Ok(())
    }

    pub(crate) fn observe(
        &mut self,
        token: &BorrowedMetric<'_>,
        dimensions: &TokenDimensions<'_>,
    ) -> Result<()> {
        let mut labels = [None; DIMENSIONS];
        if dimensions.work_outcome_id.is_some() {
            labels[0] = dimensions.work_native_project_id;
            labels[1] = dimensions.workstream_id;
            labels[2] = dimensions.work_outcome_id;
        }
        labels[3] = Some(dimensions.phase);
        labels[4] = Some(dimensions.activity);
        if token.has_provenance {
            labels[5..].copy_from_slice(&token.identity);
        }
        let matches = |row: &Subtotal| row.labels.each_ref().map(Option::as_deref) == labels;
        if !self.rows.get(self.recent).is_some_and(matches) {
            let hash = self.buckets.hasher().hash_one(labels);
            let bucket = self.buckets.entry(hash).or_default();
            if let Some(&id) = bucket.iter().find(|&&id| matches(&self.rows[id])) {
                self.recent = id;
            } else {
                self.text += labels
                    .iter()
                    .flatten()
                    .map(|name| name.len())
                    .sum::<usize>();
                if self.rows.len() >= MAX_GROUPS || self.text > MAX_TEXT {
                    return Err(invalid("chat cost subtotals exceed bounded capacity"));
                }
                self.recent = self.rows.len();
                self.rows.push(Subtotal {
                    labels: labels.map(|label| label.map(Box::from)),
                    ..Default::default()
                });
                bucket.push(self.recent);
            }
        }
        self.rows[self.recent].observe(token)
    }

    // Group already priced rows by immutable rate identity. Prefixes use
    // DuckDB's struct field order for ORDER BY to_json(provenance); every
    // identity is unique inside a group so charges never break a tie.
    pub(crate) fn finish(self) -> Result<CostGroups> {
        let mut groups =
            BTreeMap::<String, BTreeMap<[Option<&str>; IDENTITY.len()], Subtotal>>::new();
        let mut bytes = MAX_TEXT;
        for (index, row) in self.rows.iter().enumerate() {
            if index.is_multiple_of(256) {
                check()?;
            }
            let labels = row.labels.each_ref().map(Option::as_deref);
            let activity = labels[4];
            let work = labels[2]
                .is_some()
                .then(|| serde_json::to_string(&labels[..3]))
                .transpose()?
                .map(|key| format!("group:{key}"));
            let bucket = work.as_deref().unwrap_or("unattributed");
            let identity = std::array::from_fn(|i| labels[i + 5]);
            let keys = [
                Some(String::from("totals")),
                Some(String::from(if work.is_some() {
                    "attributed"
                } else {
                    "unattributed"
                })),
                Some(format!(
                    "activity:{}",
                    serde_json::to_string(&labels[3..5])?
                )),
                Some(format!(
                    "membership:{}",
                    serde_json::to_string(&[Some(bucket), activity])?
                )),
                work,
            ];
            for key in keys.into_iter().flatten() {
                bytes = bytes
                    .checked_sub(key.len())
                    .ok_or_else(|| invalid("too many priced chat groups"))?;
                let subtotal = groups.entry(key).or_default().entry(identity).or_default();
                subtotal.merge(row)?;
            }
        }
        if groups.len() > 262_144 {
            return Err(invalid("too many priced chat groups"));
        }
        let mut costs = BTreeMap::new();
        for (key, rows) in groups {
            check()?;
            let mut sum = Subtotal::default();
            let mut total = CostTotals::default();
            let mut tiers = BTreeSet::new();
            let mut refs = BTreeSet::new();
            let mut provenance = Vec::new();
            let mut uncached = 0i128;
            for (identity, row) in rows {
                sum.merge(&row)?;
                if let [Some(input), Some(cached), writes, ..] = row.tokens {
                    uncached += i128::from(input)
                        - i128::from(cached)
                        - i128::from(writes.unwrap_or_default());
                }
                let [_, _, tier, _, _, _, card, version, _, _, _, _, _, reason] = identity;
                tiers.insert(tier);
                if let Some(card) = card {
                    refs.insert(match version {
                        Some(version) => format!("{card}@{version}"),
                        None => card.to_owned(),
                    });
                }
                if row.unknowns[0] > 0 {
                    add(
                        total
                            .cost_reasons
                            .entry(reason.unwrap_or("rate_card_missing").to_owned())
                            .or_default(),
                        row.unknowns[0],
                    )?;
                }
                if row.has_provenance {
                    let sort_key = serde_json::to_string(&identity)?;
                    bytes = bytes
                        .checked_sub(sort_key.len())
                        .ok_or_else(|| invalid("chat cost provenance exceeds capacity"))?;
                    provenance.push((sort_key, row.provenance(identity)));
                }
            }
            total.processing_tier = if tiers.len() > 1 {
                "mixed".into()
            } else {
                tiers
                    .first()
                    .copied()
                    .flatten()
                    .unwrap_or("unknown")
                    .to_owned()
            };
            provenance.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            total.provenance = provenance.into_iter().map(|(_, item)| item).collect();
            total.rate_card_refs = refs.into_iter().collect();
            total.actual = sum.actual;
            total.actual_unknown = sum.actual_unknown;
            total.observations = sum.observations;
            total.unknown_tokens = sum.unknown_tokens;
            total.unknown_writes = sum.unknown_writes;
            total.unknown_token_observations = sum.unknown_token_observations;
            let signed =
                |n: i128| i64::try_from(n).map_err(|_| invalid("signed chat token count overflow"));
            let [input, cached, writes, output, reasoning, provider] =
                sum.tokens.map(Option::unwrap_or_default);
            total.input_tokens = signed(input.into())?;
            total.cached_input_tokens = signed(cached.into())?;
            total.cache_write_tokens = writes;
            total.uncached_input_tokens = signed(uncached)?;
            total.output_tokens = signed(output.into())?;
            total.reasoning_tokens = signed(reasoning.into())?;
            total.provider_total_tokens = provider;
            [
                total.estimated,
                total.input_cost,
                total.cached_input_cost,
                total.cache_write_cost,
                total.output_cost,
                total.reasoning_cost,
            ] = sum.charges.map(Option::unwrap_or_default);
            [
                total.estimated_unknown,
                total.input_cost_unknown,
                total.cached_input_cost_unknown,
                total.cache_write_cost_unknown,
                total.output_cost_unknown,
                total.reasoning_cost_unknown,
                total.component_unknown,
            ] = sum.unknowns;
            total.priced_observations = sum
                .observations
                .checked_sub(total.estimated_unknown)
                .ok_or_else(|| invalid("invalid priced chat coverage"))?;
            costs.insert(key, total);
        }
        Ok(std::sync::Arc::new(costs))
    }
}
