//! Resolve a reader's immutable inputs before building any query. Derived
//! files are usable only when their original sources are still in this view.
use std::sync::Arc;

use crate::Result;
use crate::TimeRange;
use crate::UsageFilter;
use crate::UsageReader;
use crate::review_accelerator::Selection;
use crate::review_projection::ReviewProjectionDescriptor;
use crate::review_projection::load_review_projection_shared;
use crate::review_state::invalid;

#[derive(Default)]
pub(crate) struct Sources {
    pub(crate) descriptor: Option<Arc<ReviewProjectionDescriptor>>,
    pub(crate) clustered: Option<Selection>,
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
                clustered: None,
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
        })
    }
}
