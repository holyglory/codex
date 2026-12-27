use std::path::PathBuf;
use std::sync::OnceLock;

use crate::Freshness;
use crate::JournalCheckpoint;
use crate::JournalPayload;
use crate::Result;
use crate::StorageError;
use crate::TimeRange;
use crate::USAGE_DIRECTORY_NAME;
use crate::UsageCorrection;
use crate::UsageFilter;
use crate::UsageJournal;
use crate::UsageManifest;
use crate::UsageRecord;
use crate::UsageTotals;
use crate::journal::JournalReadLimits;
use crate::journal::JournalTailRead;
use crate::reader_query::SnapshotQuery;

/// Maximum journal work a foreground reader may perform. A larger backlog is
/// left to the publisher; the last consistent snapshot remains available.
pub(crate) const REPORT_TAIL_LIMITS: JournalReadLimits = JournalReadLimits {
    max_bytes: 8 * 1024 * 1024,
    max_entries: 4096,
};

/// An immutable report view pinned to one published generation and journal end.
/// Opening never decodes historical Parquet rows or acquires the publisher lock.
#[derive(Debug)]
pub struct UsageReader {
    _pin: crate::reclamation::SnapshotPin,
    pub(crate) root: PathBuf,
    pub(crate) manifest: std::sync::Arc<UsageManifest>,
    pub(crate) review_index: Option<OnceLock<crate::review_accelerator::PinnedIndex>>,
    raw_pages: Option<crate::metadata_pages::RawPages>,
    pub(crate) metadata_revision: u64,
    pub(crate) metadata_identity: Option<crate::metadata_cache::Identity>,
    pub(crate) records: Vec<UsageRecord>,
    pub(crate) record_sequences: std::collections::BTreeMap<String, u64>,
    pub(crate) corrections: Vec<UsageCorrection>,
    pending_entries: u64,
    freshness: Freshness,
    journal_watermark: u64,
    work_binding_snapshot: crate::work_binding_snapshot::WorkBindingSnapshot,
}

/// Optional row restriction applied inside DuckDB before paging.
#[derive(Clone, Copy, Debug, Default)]
pub enum RecordKind {
    /// All recorded observations.
    #[default]
    All,
    /// Observations associated with a tool.
    Tool,
    /// Observations with an activity classification.
    Activity,
    /// Provider observations, without counting lifecycle rows as tokens.
    Tokens,
    /// Thread creation and terminal facts.
    Threads,
    /// Turn creation and terminal facts.
    Turns,
    /// Append-only declarations and classification corrections.
    Classifications,
    /// Latest lifecycle snapshot of each activated activity span.
    ActivitySpans,
    /// Explicit gaps in observation coverage.
    Coverage,
    /// Process/thread/turn/activity lifecycle facts.
    Lifecycle,
    /// Explicit repository identity or attribution observations.
    Repositories,
    /// Opaque validated repository identities.
    RepositoryIdentities,
    /// Actual operation-to-repository observations, including unresolved attribution.
    RepositoryAttributions,
    /// Repository seen events, separate from identity and attribution rows.
    RepositoryEvents,
    /// Tool approval observations when an approval producer is connected.
    Approvals,
    /// Process lifecycle observations without operating-system identifiers.
    Processes,
    /// Recorded agent lifecycle observations.
    Agents,
    /// Versioned taxonomy observations.
    Taxonomies,
}

/// Stable keyset position in a record query, preserving exact UTC milliseconds.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordCursor {
    /// Millisecond timestamp of the last returned observation.
    pub observed_at_ms: i64,
    /// Stable ID of the last returned observation.
    pub id: String,
}

impl RecordCursor {
    /// Construct a continuation from an exact millisecond timestamp.
    pub fn from_millis(observed_at_ms: i64, id: impl Into<String>) -> Self {
        Self {
            observed_at_ms,
            id: id.into(),
        }
    }
}

/// A bounded page. The cursor identifies the last returned row, never a
/// lookahead row; following it therefore cannot skip an observation.
#[derive(Clone, Debug)]
pub struct RecordPage {
    /// At most the requested number of records.
    pub records: Vec<UsageRecord>,
    /// Continuation when another matching record exists.
    pub next: Option<RecordCursor>,
}

/// Aggregate and observed interval for one repository identity.
#[derive(Clone, Debug)]
pub struct RepositoryUsage {
    /// Local repository identity, without a raw path or remote.
    pub id: String,
    /// Earliest matching observation in Unix seconds.
    pub first_observed_at: i64,
    /// Exact earliest matching observation in UTC milliseconds.
    pub first_observed_at_ms: i64,
    /// Latest matching observation in Unix seconds.
    pub last_observed_at: i64,
    /// Exact latest matching observation in UTC milliseconds.
    pub last_observed_at_ms: i64,
    /// Mergeable token and observation totals.
    pub totals: UsageTotals,
}

impl UsageReader {
    /// Open the new analytics store without touching retired usage databases.
    pub fn open(codex_home: impl Into<PathBuf>) -> Result<Self> {
        Self::open_at(codex_home.into().join(USAGE_DIRECTORY_NAME))
    }

    /// Pin a report snapshot. Its manifest exposes the summary metadata,
    /// with paged raw filenames resolved separately by detail queries.
    pub fn open_for_review(codex_home: impl Into<PathBuf>) -> Result<Self> {
        Self::open_review_at(codex_home.into().join(USAGE_DIRECTORY_NAME))
    }

    pub(crate) fn open_review_at(root: PathBuf) -> Result<Self> {
        let mut reader = Self::open_paged_snapshot(root)?;
        reader.review_index = Some(OnceLock::new());
        Ok(reader)
    }

    /// Pin a single report whose completed result is frozen for pagination.
    /// Its query pins all selected inputs, without taking a second lease on
    /// every unused accelerator for possible future queries.
    pub fn open_for_single_review(codex_home: impl Into<PathBuf>) -> Result<Self> {
        Self::open_paged_snapshot(codex_home.into().join(USAGE_DIRECTORY_NAME))
    }

    fn open_paged_snapshot(root: PathBuf) -> Result<Self> {
        crate::read_cancel::check()?;
        let (pin, parsed, pages) = crate::metadata_pages::RawPages::open(&root)?;
        Self::from_snapshot(root, pin, parsed, pages)
    }

    /// Pin published metadata and a bounded, complete journal tail.
    pub fn open_at(root: impl Into<PathBuf>) -> Result<Self> {
        crate::read_cancel::check()?;
        let root = root.into();
        let (pin, parsed) = crate::reclamation::SnapshotPin::load(&root)?;
        Self::from_snapshot(root, pin, parsed, /*raw_pages*/ None)
    }

    fn from_snapshot(
        root: PathBuf,
        pin: crate::reclamation::SnapshotPin,
        parsed: crate::metadata_cache::Parsed<UsageManifest>,
        raw_pages: Option<crate::metadata_pages::RawPages>,
    ) -> Result<Self> {
        let metadata_revision = parsed.revision;
        let metadata_identity = parsed.identity;
        let manifest = parsed.value;
        if manifest.format_version != crate::MANIFEST_FORMAT_VERSION {
            return Err(StorageError::InvalidData(format!(
                "unsupported usage manifest version {}",
                manifest.format_version
            )));
        }
        let after = JournalCheckpoint {
            sequence: manifest.watermark,
            byte_offset: manifest.journal_byte_offset,
        };
        let tail =
            UsageJournal::new(root.join("events.jsonl")).read_tail(after, REPORT_TAIL_LIMITS)?;
        let mut records = Vec::new();
        let mut record_sequences = std::collections::BTreeMap::new();
        let mut corrections = Vec::new();
        let mut correction_ids = std::collections::BTreeSet::new();
        let mut expired_tail = false;
        let (mut pending_entries, mut freshness, mut journal_watermark) = match tail {
            JournalTailRead::Complete(batch) => {
                for entry in batch.entries {
                    match entry.payload {
                        JournalPayload::Record(record) => {
                            if manifest
                                .raw_admission_cutoff_at_ms
                                .is_some_and(|cutoff| record.effective_observed_at_ms() < cutoff)
                            {
                                expired_tail = true;
                                continue;
                            }
                            if !record_sequences.contains_key(&record.id) {
                                record_sequences.insert(record.id.clone(), entry.sequence);
                                records.push(record);
                            }
                        }
                        JournalPayload::Correction(correction) => {
                            if manifest.raw_admission_cutoff_at_ms.is_some_and(|cutoff| {
                                correction.observed_at.saturating_mul(1_000) < cutoff
                            }) {
                                expired_tail = true;
                                continue;
                            }
                            if !manifest.applied_correction_ids.contains(&correction.id)
                                && !manifest.pending_corrections.contains(&correction.id)
                                && !manifest.expired_correction_ids.contains(&correction.id)
                                && correction_ids.insert(correction.id.clone())
                            {
                                corrections.push(correction);
                            }
                        }
                    }
                }
                let freshness = if manifest.pending_corrections.is_empty() {
                    Freshness::Fresh
                } else {
                    Freshness::Stale
                };
                (0, freshness, batch.target.sequence)
            }
            JournalTailRead::Deferred {
                pending_entries, ..
            } => (pending_entries, Freshness::Stale, manifest.watermark),
        };
        if !records.is_empty() && manifest.snapshot_totals.records != 0 {
            // A sequence after the snapshot can still repeat an older record
            // id. Bound both fence bytes and page routing before accepting a
            // foreground overlay. Larger work belongs to the publisher.
            let ids = record_sequences.keys().cloned().collect();
            let canonical = crate::load_id_index(&root, manifest.id_index_file.as_deref(), after)
                .ok()
                .filter(|index| {
                    index.complete_from_sequence == 1
                        && record_sequences.len().saturating_mul(index.runs.len()) <= 256
                        && index
                            .runs
                            .iter()
                            .try_fold(0u64, |bytes, run| {
                                bytes.checked_add(run.fence_count.checked_mul(16)?)
                            })
                            .is_some_and(|bytes| bytes <= 8 * 1024 * 1024)
                })
                .and_then(|index| crate::lookup_ids(&root, &index, &ids).ok());
            if let Some(canonical) = canonical {
                records.retain(|record| !canonical.found.contains_key(&record.id));
                record_sequences.retain(|id, _| !canonical.found.contains_key(id));
            } else {
                pending_entries = journal_watermark.saturating_sub(manifest.watermark);
                journal_watermark = manifest.watermark;
                freshness = Freshness::Stale;
                records.clear();
                record_sequences.clear();
                corrections.clear();
            }
        }
        if expired_tail || (!corrections.is_empty() && manifest.retired_observations != 0) {
            // The publisher resolves whether a correction's target has been
            // retired. Preserve one consistent prefix until that decision is
            // published instead of adjusting only some aggregate dimensions.
            pending_entries = journal_watermark.saturating_sub(manifest.watermark);
            journal_watermark = manifest.watermark;
            freshness = Freshness::Stale;
            records.clear();
            record_sequences.clear();
            corrections.clear();
        }
        let work_binding_snapshot = crate::work_binding_snapshot::WorkBindingSnapshot::pin(&root);
        Ok(Self {
            _pin: pin,
            raw_pages,
            root,
            manifest,
            review_index: None,
            metadata_revision,
            metadata_identity,
            records,
            record_sequences,
            corrections,
            pending_entries,
            freshness,
            journal_watermark,
            work_binding_snapshot,
        })
    }

    /// Metadata of the immutable generation used by this reader.
    pub fn manifest(&self) -> &UsageManifest {
        &self.manifest
    }

    pub(crate) fn raw_files(&self) -> Result<(&[String], &[String])> {
        if let Some(pages) = &self.raw_pages {
            return pages.files(&self.root);
        }
        let memberships = if self.manifest.membership_files.is_empty() {
            self.manifest.membership_file.as_slice()
        } else {
            &self.manifest.membership_files
        };
        Ok((&self.manifest.segment_files, memberships))
    }

    /// Entries beyond the complete view, awaiting independent publication.
    pub fn pending_entries(&self) -> u64 {
        self.pending_entries
    }

    /// Whether the view includes the complete captured journal prefix.
    pub fn freshness(&self) -> Freshness {
        self.freshness
    }

    /// Last journal fact represented by this consistent snapshot plus tail.
    pub fn journal_watermark(&self) -> u64 {
        self.journal_watermark
    }

    /// Explicit assignment events pinned with this immutable report view.
    pub fn work_binding_transitions(&self) -> &[crate::WorkBindingTransition] {
        self.work_binding_snapshot.transitions()
    }

    /// Attribution availability, independent of token and operation measurements.
    pub fn work_binding_coverage(&self) -> &'static str {
        self.work_binding_snapshot.coverage()
    }

    /// Resolve trusted descendants from this generation and its bounded tail.
    pub fn thread_scope(
        &self,
        root_thread_id: &str,
        scope: crate::ThreadLineageScope,
    ) -> Result<Vec<String>> {
        crate::read_descendant_threads(
            &self.root,
            &self.manifest,
            root_thread_id,
            scope,
            &self.records,
        )
    }

    /// Whether all-time single-scope summaries can use only published metadata
    /// and the bounded pinned tail, without a historical correction query.
    pub fn can_read_metadata_summary(&self, filter: &UsageFilter) -> bool {
        self.corrections.is_empty()
            && (self.manifest.correction_files.is_empty()
                || self.manifest.summaries_include_corrections)
            && filter.model.is_none()
            && !filter.filters_worktrees()
            && filter.thread_ids.is_none()
            && [&filter.account_id, &filter.repository_id, &filter.thread_id]
                .into_iter()
                .filter(|id| id.is_some())
                .count()
                <= 1
    }

    /// Read exact totals; callers requiring metadata-only work must first check
    /// `can_read_metadata_summary` for an all-time single-scope request.
    /// Historical windows include only aggregate buckets wholly contained in
    /// the window; coverage discloses partial retention.
    pub fn totals(&self, range: TimeRange, filter: &UsageFilter) -> Result<UsageTotals> {
        crate::read_cancel::check()?;
        if range == TimeRange::all()
            && self.corrections.is_empty()
            && (self.manifest.correction_files.is_empty()
                || self.manifest.summaries_include_corrections)
            && filter.model.is_none()
            && !filter.filters_worktrees()
        {
            let totals = if let Some(threads) = &filter.thread_ids {
                if filter.account_id.is_none()
                    && filter.repository_id.is_none()
                    && filter.thread_id.is_none()
                {
                    Some(
                        threads
                            .iter()
                            .filter_map(|thread| self.manifest.thread_totals.get(thread))
                            .fold(UsageTotals::default(), |mut total, delta| {
                                total.add_assign(delta);
                                total
                            }),
                    )
                } else {
                    None
                }
            } else {
                match (&filter.account_id, &filter.thread_id, &filter.repository_id) {
                    (None, None, None) => Some(self.manifest.snapshot_totals.clone()),
                    (Some(id), None, None) => Some(
                        self.manifest
                            .account_totals
                            .get(id)
                            .cloned()
                            .unwrap_or_default(),
                    ),
                    (None, Some(id), None) => Some(
                        self.manifest
                            .thread_totals
                            .get(id)
                            .cloned()
                            .unwrap_or_default(),
                    ),
                    (None, None, Some(id)) => Some(
                        self.manifest
                            .repository_totals
                            .get(id)
                            .cloned()
                            .unwrap_or_default(),
                    ),
                    _ => None,
                }
            };
            if let Some(mut totals) = totals {
                // The pinned tail has already been reconciled with published IDs.
                for record in &self.records {
                    if filter.matches(record) {
                        totals.add_assign(&record.totals());
                    }
                }
                return Ok(totals);
            }
        }
        SnapshotQuery::new(self, range, filter)?.totals()
    }

    /// Merge a stable, bounded page across the pinned file groups and journal.
    pub fn page(
        &self,
        range: TimeRange,
        filter: &UsageFilter,
        kind: RecordKind,
        after: Option<&RecordCursor>,
        limit: usize,
    ) -> Result<RecordPage> {
        if !(1..=50).contains(&limit) {
            return Err(StorageError::InvalidData(
                "page limit must be between 1 and 50".into(),
            ));
        }
        let mut records =
            SnapshotQuery::new(self, range, filter)?.records(kind, after, limit + 1)?;
        let has_more = records.len() > limit;
        records.truncate(limit);
        let next = has_more.then(|| records.last()).flatten().map(|record| {
            RecordCursor::from_millis(record.effective_observed_at_ms(), record.id.clone())
        });
        Ok(RecordPage { records, next })
    }

    /// Group repository totals in the query engine before limiting the result.
    /// Returns one lookahead row so callers can expose a lossless cursor.
    pub fn repositories(
        &self,
        range: TimeRange,
        filter: &UsageFilter,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<RepositoryUsage>> {
        if !(1..=50).contains(&limit) {
            return Err(StorageError::InvalidData(
                "page limit must be between 1 and 50".into(),
            ));
        }
        SnapshotQuery::new(self, range, filter)?.repositories(after, limit + 1)
    }
}
