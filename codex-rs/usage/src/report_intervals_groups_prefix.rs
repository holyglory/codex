//! Restore numeric group IDs before any interval starts indexing them.
use super::*;
use crate::report_query::checkpoint::put_json;
use crate::report_query::checkpoint::take_json;

impl Dictionary {
    pub(in crate::report_metrics::intervals) fn from_labels(names: Vec<String>) -> Result<Self> {
        let mut dictionary = Self::default();
        for (index, name) in names.into_iter().enumerate() {
            if dictionary.intern(&name)?.id as usize != index {
                return Err(invalid("duplicate interval label"));
            }
        }
        Ok(dictionary)
    }
}

// Use pairs for tuple keys. Each ID indexes the same metrics row before
// and after a restart, independently of the hash seed or iteration order.
type StoredGroups = (
    Vec<String>,
    Vec<([Option<u32>; 3], u16)>,
    Vec<((u32, Option<u32>), u16)>,
    Vec<(u16, u32)>,
    Vec<IntervalMetrics>,
);

impl Groups {
    pub(in crate::report_metrics::intervals) fn save_prefix(
        &self,
        out: &mut Vec<u8>,
    ) -> Result<()> {
        put_json(
            out,
            &(
                self.names.labels(),
                self.outcomes.iter().collect::<Vec<_>>(),
                self.facets.iter().collect::<Vec<_>>(),
                &self.activities,
                &self.metrics,
            ),
        )
    }

    pub(in crate::report_metrics::intervals) fn restore_prefix(
        input: &mut &[u8],
        memberships: impl Iterator<Item = Membership>,
    ) -> Result<Self> {
        let (names, outcomes, facets, activities, metrics): StoredGroups = take_json(input)?;
        if outcomes.len() > MAX_GROUPS
            || facets.len() > MAX_GROUPS
            || activities.len() > MAX_MEMBERSHIPS
            || metrics.len() != 3 + outcomes.len() + facets.len()
        {
            return Err(invalid("invalid interval prefix group count"));
        }
        let mut groups = Groups {
            names: Dictionary::from_labels(names)?,
            metrics,
            ..Self::new()
        };
        let names = groups.names.len();
        let mut buckets = HashSet::from([UNATTRIBUTED]);
        let mut by_index = vec![None; groups.metrics.len()];
        for (work, id) in outcomes {
            if work[2].is_none()
                || work.iter().flatten().any(|&v| v as usize >= names)
                || id <= UNATTRIBUTED
                || id as usize >= by_index.len()
                || !buckets.insert(id)
                || groups.outcomes.insert(work, id).is_some()
            {
                return Err(invalid("invalid interval prefix outcome"));
            }
        }
        for (key @ (phase, activity), id) in facets {
            if phase as usize >= names
                || activity.is_some_and(|v| v as usize >= names)
                || id <= UNATTRIBUTED
                || id as usize >= by_index.len()
                || buckets.contains(&id)
                || by_index[id as usize].replace(key).is_some()
                || groups.facets.insert(key, id).is_some()
            {
                return Err(invalid("invalid interval prefix facet"));
            }
        }
        for (bucket, activity) in activities {
            if !buckets.contains(&bucket)
                || activity as usize >= names
                || !groups.activities.insert((bucket, activity))
            {
                return Err(invalid("invalid interval prefix activity"));
            }
        }
        for membership in memberships {
            let Some(&Some((phase, Some(activity)))) = by_index.get(membership.activity as usize)
            else {
                return Err(invalid("invalid interval prefix activity index"));
            };
            if groups.facets.get(&(phase, None)) != Some(&membership.phase)
                || !groups.activities.contains(&(membership.outcome, activity))
            {
                return Err(invalid("inconsistent interval prefix membership"));
            }
        }
        Ok(groups)
    }
}
