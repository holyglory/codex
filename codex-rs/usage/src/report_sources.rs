//! Resolve a reader's immutable inputs before building any query. Derived
//! files are usable only when their original sources are still in this view.
use std::collections::BTreeSet;
use std::sync::Arc;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::review_accelerator::Selection;
use crate::review_projection::OperationLookup;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_projection::load_review_projection_shared;
use crate::review_state::invalid;

#[derive(Default)]
pub(crate) struct Sources {
    pub(crate) descriptor: Option<Arc<ReviewProjectionDescriptor>>,
    pub(crate) clustered: Option<Selection>,
    pub(crate) planned: Option<GlobalInputs>,
}

/// Retain the publisher's choices through execution. In particular a new
/// compaction or optional measurement index cannot change the admitted files.
#[derive(Default)]
pub(crate) struct GlobalInputs {
    pub(crate) journal: Option<OperationLookup>,
    pub(crate) fallback_contributions: Option<Vec<String>>,
    pub(crate) exact_record_ids: bool,
    pub(crate) record_count: Option<u64>,
    pub(crate) measurement_files: Option<Vec<String>>,
}

/// The pinned reader has already reconciled duplicate IDs in its bounded tail.
pub(crate) fn journal_operation_ids(reader: &UsageReader) -> BTreeSet<String> {
    reader
        .records
        .iter()
        .filter(|row| crate::review_state::lifecycle(row).is_some())
        .filter_map(|row| row.operation_id.clone())
        .collect()
}

/// One statement for a single-thread selection where statistics prune row
/// groups. Global scans may need every row in a cluster, so stream a few
/// files at a time. Even an empty selection can have a journal overlay.
pub(crate) fn cluster_batches<'a>(files: &'a [String], filter: &UsageFilter) -> Vec<&'a [String]> {
    let batch = if filter.thread_id.is_some() {
        crate::review_storage::MAX_PARQUET_FILES
    } else {
        3
    };
    if files.is_empty() {
        vec![files]
    } else {
        files.chunks(batch).collect()
    }
}

impl Sources {
    pub(crate) fn complete_contributions(&self, reader: &UsageReader) -> bool {
        reader.manifest.retired_review_contributions == 0
            && self.descriptor.as_ref().is_some_and(|value| {
                value.complete_from_sequence == 1
                    && value.retired_contribution_rows == 0
                    && value.contribution_rollup_files.is_empty()
            })
    }

    pub(crate) fn exact_record_ids(&self, reader: &UsageReader, range: TimeRange) -> bool {
        reader.manifest.retired_observations == 0
            || reader
                .manifest
                .raw_admission_cutoff_at_ms
                .is_some_and(|cutoff| range.start_ms() >= cutoff)
            || self.clustered.as_ref().is_some_and(|selected| {
                crate::review_accelerator::exact_record_ids(reader, selected)
            })
    }

    pub(crate) fn for_window(
        reader: &UsageReader,
        range: TimeRange,
        filter: &UsageFilter,
    ) -> Result<Self> {
        let root = &reader.root;
        let manifest = &reader.manifest;
        let Some(file) = &manifest.review_projection_file else {
            return Ok(Self::default());
        };
        if !root.join("clustered-review.json").is_file() {
            return Ok(Self {
                descriptor: load_review_projection_shared(root, manifest)?,
                ..Self::default()
            });
        }
        let (mut projection, pages) = crate::metadata_pages::review_header(root, file)?;
        if projection.watermark.sequence != manifest.watermark
            || projection.watermark.byte_offset != manifest.journal_byte_offset
        {
            return Err(invalid("review projection and manifest frontiers disagree"));
        }
        let mut clustered =
            crate::review_accelerator::for_reader(reader, &projection, &pages, range, filter);
        if clustered.is_none() && !pages.is_empty() {
            projection.contribution_fragments =
                crate::metadata_pages::review_fragments(root, &pages)?;
            clustered = crate::review_accelerator::selection(root, &projection, range, filter);
        }
        Ok(Self {
            descriptor: Some(Arc::new(projection)),
            clustered,
            ..Self::default()
        })
    }
}
