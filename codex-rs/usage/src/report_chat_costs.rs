//! Fold prepriced measurements at the same grain as cost_query's first
//! aggregation. Only these subtotals cross into the shared report groups.
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::hash::BuildHasher;

use duckdb::Connection;
use serde_json::Value;
use serde_json::json;

use super::chat_operations::TokenDimensions;
use super::packed_metrics::BorrowedMetric;
use crate::Result;
use crate::cost_rollup::IDENTITY;
use crate::read_cancel::check;
use crate::reader_query::query_error;
use crate::review_state::invalid;

const MAX_GROUPS: usize = 65_536;
const MAX_TEXT: usize = 64 << 20;
const DIMENSIONS: usize = 5 + IDENTITY.len();

#[derive(Default)]
pub(super) struct Costs {
    buckets: HashMap<u64, Vec<usize>>,
    rows: Vec<Subtotal>,
    recent: usize,
    text: usize,
}

#[derive(Default)]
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

    fn provenance(&self) -> Result<Option<String>> {
        if !self.has_provenance {
            return Ok(None);
        }
        let mut provenance = json!({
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
        for (&field, value) in IDENTITY.iter().zip(&self.labels[5..]) {
            provenance[field] = json!(value);
        }
        Ok(Some(serde_json::to_string(&provenance)?))
    }
}

impl Costs {
    pub(super) fn observe(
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

    pub(super) fn finish(self, connection: &Connection) -> Result<BTreeMap<String, Value>> {
        check()?;
        if self.rows.is_empty() {
            return Ok(BTreeMap::new());
        }
        connection
            .execute_batch(
                "CREATE TEMP TABLE chat_cost_subtotals (
                    native_project_id VARCHAR,workstream_id VARCHAR,outcome_id VARCHAR,phase VARCHAR,activity VARCHAR,
                    observations UBIGINT,input_tokens HUGEINT,cached_input_tokens HUGEINT,
                    cache_write_input_tokens HUGEINT,output_tokens HUGEINT,reasoning_output_tokens HUGEINT,
                    provider_total_tokens HUGEINT,unknown_token_observations HUGEINT,unknown_writes HUGEINT,
                    unknown_tokens HUGEINT,actual HUGEINT,actual_unknown HUGEINT,provenance VARCHAR)",
            )
            .map_err(query_error)?;
        {
            let mut writer = connection
                .appender_to_catalog_and_db("chat_cost_subtotals", "temp", "main")
                .map_err(query_error)?;
            for (index, row) in self.rows.iter().enumerate() {
                if index.is_multiple_of(256) {
                    check()?;
                }
                let labels = &row.labels;
                let tokens = row.tokens.map(|value| value.map(i128::from));
                let provenance = row.provenance()?;
                writer
                    .append_row(duckdb::params![
                        labels[0].as_deref(),
                        labels[1].as_deref(),
                        labels[2].as_deref(),
                        labels[3].as_deref(),
                        labels[4].as_deref(),
                        row.observations,
                        tokens[0],
                        tokens[1],
                        tokens[2],
                        tokens[3],
                        tokens[4],
                        tokens[5],
                        i128::from(row.unknown_token_observations),
                        i128::from(row.unknown_writes),
                        i128::from(row.unknown_tokens),
                        i128::from(row.actual),
                        i128::from(row.actual_unknown),
                        provenance
                    ])
                    .map_err(query_error)?;
            }
            writer.flush().map_err(query_error)?;
        }
        check()?;
        let written: usize = connection
            .query_row("SELECT count(*) FROM chat_cost_subtotals", [], |row| {
                row.get(0)
            })
            .map_err(query_error)?;
        if written != self.rows.len() {
            return Err(invalid("incomplete chat cost subtotals"));
        }
        drop(self);
        let source = format!(
            "SELECT CASE WHEN outcome_id IS NOT NULL
                    THEN 'group:' || to_json([native_project_id,workstream_id,outcome_id])::VARCHAR
                    ELSE 'unattributed' END bucket,
                    * EXCLUDE(native_project_id,workstream_id,outcome_id,provenance),
                    CAST(provenance::JSON AS {}) provenance
             FROM chat_cost_subtotals",
            crate::cost_rollup::provenance_type(),
        );
        let costs = crate::report_metrics::grouped_cost_subtotals(connection, &source);
        connection
            .execute_batch("DROP TABLE chat_cost_subtotals")
            .map_err(query_error)?;
        costs
    }
}
