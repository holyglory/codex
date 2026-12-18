//! Merge exact signed subtotals while retaining at most one repository page.
use std::collections::BTreeMap;

use super::CORRECTION_COLUMNS;
use super::SnapshotQuery;
use super::key_windows;
use super::parquet_batches;
use super::parquet_source;
use super::query_error;
use super::quoted;
use crate::RepositoryUsage;
use crate::Result;
use crate::StorageError;
use crate::UsageCorrection;
use crate::UsageTotals;

enum Group<'a> {
    All,
    Repositories {
        after: Option<&'a str>,
        limit: usize,
    },
}

enum Contribution {
    Raw,
    Corrected,
    AdditionalDeltas,
}

struct Amounts {
    first: i64,
    last: i64,
    tokens: [i128; 4],
    records: u64,
}

impl SnapshotQuery<'_> {
    pub(crate) fn totals(&self) -> Result<UsageTotals> {
        Ok(self
            .aggregate(Group::All)?
            .pop()
            .map(|row| row.totals)
            .unwrap_or_default())
    }

    pub(crate) fn repositories(
        &self,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RepositoryUsage>> {
        self.aggregate(Group::Repositories { after, limit })
    }

    fn aggregate(&self, group: Group<'_>) -> Result<Vec<RepositoryUsage>> {
        let (key, predicate, limit) = match group {
            Group::All => ("''::VARCHAR", "true".to_string(), 1),
            Group::Repositories { after, limit } => (
                "repository_id",
                after.map_or_else(
                    || "repository_id IS NOT NULL".to_string(),
                    |id| format!("repository_id > {}", quoted(id)),
                ),
                limit,
            ),
        };
        let mut page = BTreeMap::<String, Amounts>::new();
        let mut merge = |source: &str| -> Result<()> {
            // Every final page ID ranks within the local first 'limit' keys
            // of each contributing batch. Apply the cursor before either limit.
            let sql = format!(
                "SELECT {key}, min(first_at_ms), max(last_at_ms), \
                 sum(input_tokens::HUGEINT), sum(cached_input_tokens::HUGEINT), \
                 sum(output_tokens::HUGEINT), sum(reasoning_output_tokens::HUGEINT), \
                 sum(records)::UBIGINT FROM ({source}) WHERE {predicate} \
                 GROUP BY 1 ORDER BY 1 LIMIT {limit}"
            );
            let mut statement = self.connection.prepare(&sql).map_err(query_error)?;
            let rows = statement
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        Amounts {
                            first: row.get(1)?,
                            last: row.get(2)?,
                            tokens: [row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?],
                            records: row.get(7)?,
                        },
                    ))
                })
                .map_err(query_error)?;
            for row in rows {
                let (id, delta) = row.map_err(query_error)?;
                let total = page.entry(id).or_insert(Amounts {
                    first: delta.first,
                    last: delta.last,
                    tokens: [0; 4],
                    records: 0,
                });
                total.first = total.first.min(delta.first);
                total.last = total.last.max(delta.last);
                for (value, add) in total.tokens.iter_mut().zip(delta.tokens) {
                    *value += add;
                }
                total.records = total
                    .records
                    .checked_add(delta.records)
                    .ok_or_else(overflow)?;
                if page.len() > limit {
                    page.pop_last();
                }
            }
            Ok(())
        };

        // A correction belongs to its target record's time, scope and
        // repository. Later key windows contribute only additional deltas.
        self.corrections(|contribution| {
            let join = match contribution {
                Contribution::Raw => "",
                Contribution::Corrected => "LEFT JOIN deltas c ON r.id = c.record_id",
                Contribution::AdditionalDeltas => "JOIN deltas c ON r.id = c.record_id",
            };
            let first = !matches!(contribution, Contribution::AdditionalDeltas);
            let tokens = [
                "input_tokens",
                "cached_input_tokens",
                "output_tokens",
                "reasoning_output_tokens",
            ]
            .map(|column| {
                let base = if first {
                    format!("r.{column}::HUGEINT")
                } else {
                    "0".into()
                };
                if !matches!(contribution, Contribution::Raw) {
                    format!("{base} + coalesce(c.{column}, 0) AS {column}")
                } else {
                    format!("{base} AS {column}")
                }
            })
            .join(", ");
            self.scan(|_, source| {
                merge(&format!(
                    "SELECT repository_id, effective_observed_at_ms AS first_at_ms, \
                     effective_observed_at_ms AS last_at_ms, {tokens}, {} AS records \
                     FROM ({source}) r {join}",
                    u8::from(first)
                ))
            })
        })?;
        let reader = self.reader;
        if !reader.manifest.token_rollup_files.is_empty() {
            for files in parquet_batches(
                &reader.root,
                &reader.manifest.token_rollup_files,
                crate::read_cancel::check,
            )? {
                crate::read_cancel::check()?;
                merge(&crate::token_rollup::source(
                    reader,
                    files,
                    self.range,
                    self.filter,
                )?)?;
            }
        }

        page.into_iter()
            .map(|(id, item)| {
                let [input, cached, output, reasoning] = item.tokens;
                Ok(RepositoryUsage {
                    id,
                    first_observed_at: item.first.div_euclid(1_000),
                    first_observed_at_ms: item.first,
                    last_observed_at: item.last.div_euclid(1_000),
                    last_observed_at_ms: item.last,
                    totals: UsageTotals {
                        input_tokens: input.try_into().map_err(|_| overflow())?,
                        cached_input_tokens: cached.try_into().map_err(|_| overflow())?,
                        output_tokens: output.try_into().map_err(|_| overflow())?,
                        reasoning_output_tokens: reasoning.try_into().map_err(|_| overflow())?,
                        records: item.records,
                    },
                })
            })
            .collect()
    }

    fn corrections(&self, mut visit: impl FnMut(Contribution) -> Result<()>) -> Result<()> {
        let reader = self.reader;
        let files = &reader.manifest.correction_files;
        if files.is_empty() && reader.corrections.is_empty() {
            return visit(Contribution::Raw);
        }
        let batches = parquet_batches(&reader.root, files, crate::read_cancel::check)?;
        let mut contribution = Contribution::Corrected;
        key_windows(
            |window| {
                let mut add = |correction: UsageCorrection| {
                    if !reader
                        .manifest
                        .expired_correction_ids
                        .contains(&correction.id)
                    {
                        let bytes = correction.id.capacity()
                            + correction.record_id.capacity()
                            + correction.reason.capacity();
                        window.insert(correction.id.clone(), correction, bytes, |old, new| {
                            new.observed_at < old.observed_at
                        });
                    }
                };
                for files in &batches {
                    crate::read_cancel::check()?;
                    let sql =
                        parquet_source(&reader.root.join("segments"), files, CORRECTION_COLUMNS)?;
                    let mut statement = self.connection.prepare(&sql).map_err(query_error)?;
                    let rows = statement
                        .query_map([], |row| {
                            Ok(UsageCorrection {
                                id: row.get(0)?,
                                record_id: row.get(1)?,
                                observed_at: row.get(2)?,
                                input_tokens_delta: row.get(3)?,
                                cached_input_tokens_delta: row.get(4)?,
                                output_tokens_delta: row.get(5)?,
                                reasoning_output_tokens_delta: row.get(6)?,
                                reason: String::new(),
                            })
                        })
                        .map_err(query_error)?;
                    for (index, row) in rows.enumerate() {
                        if index % 1024 == 0 {
                            crate::read_cancel::check()?;
                        }
                        add(row.map_err(query_error)?);
                    }
                }
                for correction in &reader.corrections {
                    add(correction.clone());
                }
                Ok(())
            },
            |winners| {
                if winners.is_empty() {
                    return visit(Contribution::Raw);
                }
                let rows = winners
                    .into_values()
                    .map(|(row, _)| row)
                    .collect::<Vec<_>>();
                let source = crate::report_query::foreground_tail(
                    &self.connection,
                    "raw_corrections",
                    CORRECTION_COLUMNS,
                    &rows,
                )?;
                drop(rows);
                crate::read_cancel::check()?;
                self.connection.execute_batch(&format!(
                    "CREATE TEMP TABLE deltas AS SELECT record_id, sum(input_tokens_delta) input_tokens, \
                     sum(cached_input_tokens_delta) cached_input_tokens, sum(output_tokens_delta) output_tokens, \
                     sum(reasoning_output_tokens_delta) reasoning_output_tokens FROM ({source}) \
                     GROUP BY record_id; DROP TABLE raw_corrections"
                )).map_err(query_error)?;
                visit(std::mem::replace(
                    &mut contribution,
                    Contribution::AdditionalDeltas,
                ))?;
                self.connection
                    .execute_batch("DROP TABLE deltas")
                    .map_err(query_error)?;
                Ok(())
            },
        )
    }
}

fn overflow() -> StorageError {
    StorageError::InvalidData("usage aggregate exceeds the supported range".into())
}
