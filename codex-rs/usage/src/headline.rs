//! A small published token snapshot, independent of operation/review metadata.
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;

use serde::Deserialize;
use serde::Serialize;

use crate::Freshness;
use crate::JournalCheckpoint;
use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageJournal;
use crate::review_storage::query_error;
use crate::review_storage::quoted;
use crate::storage_file;

pub(crate) const METRICS: &[&str] = &[
    "input_tokens",
    "cached_input_tokens",
    "output_tokens",
    "reasoning_output_tokens",
    "token_observations",
    "known_provider_total_tokens",
    "provider_total_unknowns",
    "known_cache_write_input_tokens",
    "cache_write_unknowns",
    "missing_observations",
];
pub(crate) const DESCRIPTOR_VERSION: u32 = 2;
const HOUR_MS: i64 = crate::HOUR_SECONDS * 1_000;
const MAX_HOURLY_RANGE_MS: i64 = 112 * 24 * HOUR_MS;

/// Exact source prefix of an immutable, published-only token projection.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageHeadlineSnapshot {
    pub snapshot_id: String,
    pub source_snapshot_generation: u64,
    pub source_watermark: JournalCheckpoint,
    pub source_watermark_at_ms: i64,
    pub source_freshness: Freshness,
    pub published_at_ms: i64,
    pub pending_corrections: u64,
    pub retired_observations: u64,
    pub raw_admission_cutoff_at_ms: Option<i64>,
    pub unapplied_retention_records: u64,
    pub unapplied_retention_corrections: u64,
    /// Observed at reader admission; newer entries are not overlaid on the index.
    pub latest_journal_watermark: u64,
    pub pending_entries: u64,
    pub freshness: Freshness,
}

/// Observed component sums and explicit provider coverage. Components may overlap.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UsageHeadlineTotals {
    pub input_tokens: i64,
    pub cached_input_tokens: i64,
    pub output_tokens: i64,
    pub reasoning_output_tokens: i64,
    pub token_observations: u64,
    pub known_provider_total_tokens: u64,
    pub provider_total_unknowns: u64,
    pub known_cache_write_input_tokens: u64,
    pub cache_write_unknowns: u64,
    pub missing_observations: u64,
    /// None when any included token observation lacks this provider value.
    pub provider_total_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
}

/// Provider observations for one UTC hour, clipped to the requested end.
#[derive(Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageHeadlineHour {
    pub start_ms: i64,
    pub measured_tokens: u64,
    pub observation_count: u64,
    pub unknown_observations: u64,
}

/// Totals and any provable hourly measurements from the same publication.
#[derive(Debug, Eq, PartialEq)]
pub struct UsageHeadlineReport {
    pub totals: UsageHeadlineTotals,
    pub provider_token_hours: Option<Vec<UsageHeadlineHour>>,
}

#[derive(Debug, Deserialize, Serialize)]
pub(crate) struct Descriptor {
    pub version: u32,
    pub data_file: String,
    pub source_manifest_identity: String,
    pub snapshot: UsageHeadlineSnapshot,
}

pub(crate) fn descriptor(root: &Path) -> Result<Option<Descriptor>> {
    let file = match File::open(root.join("headline.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let mut bytes = Vec::new();
    file.take(65_537).read_to_end(&mut bytes)?;
    if bytes.len() > 65_536 {
        return Err(StorageError::InvalidData(
            "oversized token headline descriptor".into(),
        ));
    }
    let descriptor: Descriptor = serde_json::from_slice(&bytes)?;
    if descriptor.version != DESCRIPTOR_VERSION || !descriptor.data_file.starts_with("headline-") {
        return Err(StorageError::InvalidData(
            "invalid token headline descriptor".into(),
        ));
    }
    data_path(root, &descriptor.data_file)?;
    Ok(Some(descriptor))
}

/// Pins only the small headline descriptor and its immutable token projection.
/// Each query owns its bounded connection, so this reader can be shared safely.
#[derive(Debug)]
pub struct UsageHeadlineReader {
    _pin: File,
    root: PathBuf,
    descriptor: Descriptor,
}

impl UsageHeadlineReader {
    /// Missing publication is explicit; opening never starts a build or rich read.
    pub fn open_at(root: impl Into<PathBuf>) -> Result<Option<Self>> {
        let root = root.into();
        let admission = storage_file::open_read_write(&root.join(".headline-readers.lock"))?;
        crate::read_cancel::lock_shared(&admission)?;
        let Some(mut descriptor) = descriptor(&root)? else {
            return Ok(None);
        };
        let pin = storage_file::open_read_write(
            &data_path(&root, &descriptor.data_file)?.with_extension("pin"),
        )?;
        crate::read_cancel::lock_shared(&pin)?;
        drop(admission);
        let latest = UsageJournal::new(root.join("events.jsonl")).checkpoint()?;
        let snapshot = &mut descriptor.snapshot;
        snapshot.latest_journal_watermark = latest.sequence;
        snapshot.pending_entries = latest
            .sequence
            .checked_sub(snapshot.source_watermark.sequence)
            .ok_or_else(|| {
                StorageError::InvalidData("headline source exceeds journal frontier".into())
            })?;
        snapshot.freshness = if snapshot.pending_entries != 0 || snapshot.pending_corrections != 0 {
            Freshness::Stale
        } else {
            snapshot.source_freshness
        };
        Ok(Some(Self {
            _pin: pin,
            root,
            descriptor,
        }))
    }

    pub fn snapshot(&self) -> &UsageHeadlineSnapshot {
        &self.descriptor.snapshot
    }

    /// None means a requested millisecond boundary bisects retired aggregate data.
    /// Such a request cannot receive an exact total from the retained source.
    pub fn totals(
        &self,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Result<Option<UsageHeadlineTotals>> {
        Ok(self.report(range, filter)?.map(|report| report.totals))
    }

    /// One scan returns the exact selection and sparse hourly observations.
    /// A retained aggregate spanning hours can still prove a whole-range sum.
    pub fn report(
        &self,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Result<Option<UsageHeadlineReport>> {
        let start = range.start_ms();
        let end = range.end_ms();
        if start == end {
            return Ok(Some(UsageHeadlineReport {
                totals: UsageHeadlineTotals {
                    provider_total_tokens: Some(0),
                    cache_write_input_tokens: Some(0),
                    ..UsageHeadlineTotals::default()
                },
                provider_token_hours: None,
            }));
        }
        let hourly = start % HOUR_MS == 0
            && end != i64::MAX
            && end.saturating_sub(start) <= MAX_HOURLY_RANGE_MS;
        let mut provider_token_hours = hourly.then(Vec::new);
        let connection = crate::duckdb_connection::open_read_in_memory(
            crate::duckdb_connection::ReadBudget::TokenHeadline,
        )
        .map_err(query_error)?;
        let _registration = crate::read_cancel::register(&connection)?;
        let path = data_path(&self.root, &self.descriptor.data_file)?;
        let mut predicates = Vec::new();
        for (column, value) in [
            ("account_id", &filter.account_id),
            ("thread_id", &filter.thread_id),
            ("repository_id", &filter.repository_id),
            ("model", &filter.model),
        ] {
            if let Some(value) = value {
                predicates.push(format!("{column} = {}", quoted(value)));
            }
        }
        if let Some(threads) = &filter.thread_ids {
            predicates.push(if threads.is_empty() {
                "false".into()
            } else {
                format!(
                    "thread_id IN ({})",
                    threads
                        .iter()
                        .map(|id| quoted(id))
                        .collect::<Vec<_>>()
                        .join(",")
                )
            });
        }
        predicates.push(format!("last_at_ms >= {start} AND first_at_ms < {end}"));
        let source = format!(
            "read_parquet({}) WHERE {}",
            quoted(&path.to_string_lossy()),
            predicates.join(" AND ")
        );
        // Keep sums wide until the final conversion. Signed corrections in
        // different hours can offset one another in the exact period total.
        let sums = METRICS
            .iter()
            .map(|name| format!("COALESCE(sum({name}::HUGEINT),0)"))
            .collect::<Vec<_>>()
            .join(",");
        let select = format!(
            "SELECT {sums}, COALESCE(bool_or(first_at_ms < {start} OR last_at_ms >= {end}),false)"
        );
        // The empty grouping set always produces a total, even for an empty
        // scope. Clamp overlapping inputs so the other set has at most 2688
        // keys. The boundary check still rejects any clipped aggregate.
        let query = if hourly {
            format!(
                "{select}, hour_index, max(last_at_ms) FROM \
                 (SELECT *, (greatest(first_at_ms,{start}) - {start}) // {HOUR_MS} AS hour_index FROM {source}) \
                 GROUP BY GROUPING SETS ((hour_index), ())"
            )
        } else {
            format!("{select}, NULL::BIGINT FROM {source}")
        };
        let mut statement = connection.prepare(&query).map_err(query_error)?;
        let mut rows = statement.query([]).map_err(query_error)?;
        let mut totals = None;
        while let Some(row) = rows.next().map_err(query_error)? {
            if row.get::<_, bool>(10).map_err(query_error)? {
                return Ok(None);
            }
            if let Some(index) = row.get::<_, Option<i64>>(11).map_err(query_error)? {
                let start_ms = start + index * HOUR_MS;
                let last_ms = row.get::<_, i64>(12).map_err(query_error)?;
                let observation_count = row.get::<_, u64>(4).map_err(query_error)?;
                if last_ms.div_euclid(HOUR_MS) != start_ms.div_euclid(HOUR_MS) {
                    provider_token_hours = None;
                } else if observation_count > 0
                    && let Some(hours) = &mut provider_token_hours
                {
                    hours.push(UsageHeadlineHour {
                        start_ms,
                        measured_tokens: row.get(5).map_err(query_error)?,
                        observation_count,
                        unknown_observations: row.get(6).map_err(query_error)?,
                    });
                }
            } else {
                totals = Some(UsageHeadlineTotals::from_row(row).map_err(query_error)?);
            }
        }
        if let Some(hours) = &mut provider_token_hours {
            hours.sort_unstable_by_key(|hour| hour.start_ms);
        }
        let totals =
            totals.ok_or_else(|| StorageError::InvalidData("missing headline total".into()))?;
        // Never attach a partial series to an otherwise exact period total.
        let provider_token_hours = provider_token_hours.filter(|hours| {
            let sums = hours.iter().try_fold(
                (0_u64, 0_u64, 0_u64),
                |(measured, observed, unknown), hour| {
                    Some((
                        measured.checked_add(hour.measured_tokens)?,
                        observed.checked_add(hour.observation_count)?,
                        unknown.checked_add(hour.unknown_observations)?,
                    ))
                },
            );
            sums == Some((
                totals.known_provider_total_tokens,
                totals.token_observations,
                totals.provider_total_unknowns,
            ))
        });
        Ok(Some(UsageHeadlineReport {
            totals,
            provider_token_hours,
        }))
    }
}

impl UsageHeadlineTotals {
    fn from_row(row: &duckdb::Row<'_>) -> duckdb::Result<Self> {
        let mut totals = Self {
            input_tokens: row.get(0)?,
            cached_input_tokens: row.get(1)?,
            output_tokens: row.get(2)?,
            reasoning_output_tokens: row.get(3)?,
            token_observations: row.get(4)?,
            known_provider_total_tokens: row.get(5)?,
            provider_total_unknowns: row.get(6)?,
            known_cache_write_input_tokens: row.get(7)?,
            cache_write_unknowns: row.get(8)?,
            missing_observations: row.get(9)?,
            ..Self::default()
        };
        totals.provider_total_tokens =
            (totals.provider_total_unknowns == 0).then_some(totals.known_provider_total_tokens);
        totals.cache_write_input_tokens =
            (totals.cache_write_unknowns == 0).then_some(totals.known_cache_write_input_tokens);
        Ok(totals)
    }
}

pub(crate) fn data_path(root: &Path, file: &str) -> Result<PathBuf> {
    if Path::new(file).file_name().and_then(|name| name.to_str()) != Some(file)
        || !file.starts_with("headline-")
        || !file.ends_with(".parquet")
    {
        return Err(StorageError::InvalidData(
            "invalid token headline data file".into(),
        ));
    }
    Ok(root.join("headline-segments").join(file))
}

#[cfg(test)]
#[path = "headline_tests.rs"]
mod tests;
