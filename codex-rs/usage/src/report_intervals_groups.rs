//! Exact, request-local keys for overlapping review groups.
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::Hash;
use std::mem;
use std::sync::Arc;

use super::IntervalMetrics;
use crate::Result;
use crate::review_state::invalid;

#[path = "report_intervals_groups_prefix.rs"]
mod prefix;

// Preserve the independent result bounds of the outcome and facet queries.
const MAX_GROUPS: usize = 16_643;
pub(super) const MAX_MEMBERSHIPS: usize = 262_144;
pub(super) const MAX_LABEL_BYTES: usize = 64 * 1024 * 1024;
const _: () = assert!(2 * MAX_GROUPS + 3 <= u16::MAX as usize);
const TOTALS: u16 = 0;
const ATTRIBUTED: u16 = 1;
const UNATTRIBUTED: u16 = 2;

#[derive(Default)]
pub(super) struct Dictionary {
    ids: HashMap<Arc<str>, u32>,
    bytes: usize,
}

// Keep only shared references to the last row's interned labels. Rows can
// come from different batches, or from a callback reusing a decode buffer.
pub(super) struct Label {
    pub(super) name: Arc<str>,
    pub(super) id: u32,
}

impl Dictionary {
    pub(super) fn intern(&mut self, value: &str) -> Result<Label> {
        if let Some((name, &id)) = self.ids.get_key_value(value) {
            return Ok(Label {
                name: Arc::clone(name),
                id,
            });
        }
        self.bytes = self.bytes.saturating_add(value.len());
        if self.ids.len() >= 1_048_576 || self.bytes > MAX_LABEL_BYTES {
            return Err(invalid("review interval dictionary exceeds its capacity"));
        }
        let id = self.ids.len() as u32;
        let name = Arc::<str>::from(value);
        self.ids.insert(Arc::clone(&name), id);
        Ok(Label { name, id })
    }

    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }

    pub(super) fn labels(&self) -> Vec<&str> {
        let mut names = vec![""; self.len()];
        for (name, &id) in &self.ids {
            names[id as usize] = name;
        }
        names
    }
}

#[derive(Clone, Copy, Eq, Hash, PartialEq, serde::Deserialize, serde::Serialize)]
pub(super) struct Membership {
    outcome: u16,
    phase: u16,
    activity: u16,
}

impl Membership {
    pub(super) fn indices(self) -> impl Iterator<Item = usize> {
        [TOTALS, self.outcome, self.phase, self.activity]
            .into_iter()
            .chain((self.outcome != UNATTRIBUTED).then_some(ATTRIBUTED))
            .map(usize::from)
    }
}

pub(super) struct Groups {
    names: Dictionary,
    outcomes: HashMap<[Option<u32>; 3], u16>,
    facets: HashMap<(u32, Option<u32>), u16>,
    activities: HashSet<(u16, u32)>,
    previous: Option<Previous>,
    pub(super) metrics: Vec<IntervalMetrics>,
}

struct Previous {
    work: [Option<Label>; 3],
    phase: Label,
    activity: Label,
    membership: Membership,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct IntervalReport {
    pub(crate) outcomes: BTreeMap<String, IntervalMetrics>,
    pub(crate) facets: BTreeMap<String, IntervalMetrics>,
    pub(crate) activities: BTreeMap<String, Vec<String>>,
}

impl Groups {
    pub(super) fn new() -> Self {
        Self {
            names: Dictionary::default(),
            outcomes: HashMap::new(),
            facets: HashMap::new(),
            activities: HashSet::new(),
            previous: None,
            metrics: vec![IntervalMetrics::default(); 3],
        }
    }

    pub(super) fn resolve(
        &mut self,
        work: [Option<&str>; 3],
        phase: &str,
        activity: &str,
    ) -> Result<Membership> {
        // All rows without an outcome contribute to the same unattributed
        // bucket. Never retain their otherwise unused project/stream labels.
        let work = if work[2].is_some() { work } else { [None; 3] };
        if let Some(previous) = &self.previous
            && previous.phase.name.as_ref() == phase
            && previous.activity.name.as_ref() == activity
            && previous
                .work
                .each_ref()
                .map(|field| field.as_ref().map(|label| label.name.as_ref()))
                == work
        {
            return Ok(previous.membership);
        }
        let (work, outcome) = if work[2].is_some() {
            let [project, stream, outcome] =
                work.map(|field| field.map(|value| self.names.intern(value)).transpose());
            let work = [project?, stream?, outcome?];
            let id = index(
                &mut self.metrics,
                &mut self.outcomes,
                work.each_ref()
                    .map(|field| field.as_ref().map(|label| label.id)),
            )?;
            (work, id)
        } else {
            ([None, None, None], UNATTRIBUTED)
        };
        let phase = self.names.intern(phase)?;
        let activity = self.names.intern(activity)?;
        self.activities.insert((outcome, activity.id));
        if self.activities.len() > MAX_MEMBERSHIPS {
            return Err(invalid("review row selection exceeds its bounded capacity"));
        }
        let membership = Membership {
            outcome,
            phase: index(&mut self.metrics, &mut self.facets, (phase.id, None))?,
            activity: index(
                &mut self.metrics,
                &mut self.facets,
                (phase.id, Some(activity.id)),
            )?,
        };
        self.previous = Some(Previous {
            work,
            phase,
            activity,
            membership,
        });
        Ok(membership)
    }

    // Encode only final labels, not one JSON array per operation. Keep the
    // existing string keys and ordering used by the report and its cursors.
    pub(super) fn finish(mut self) -> Result<IntervalReport> {
        let mut report = IntervalReport::default();
        let names = self.names.labels();
        let name = |id: u32| names[id as usize];
        // A single interned label may occur in many output keys.
        let mut remaining = MAX_LABEL_BYTES;
        let mut charge = |bytes: usize| -> Result<()> {
            remaining = remaining
                .checked_sub(bytes)
                .ok_or_else(|| invalid("review interval labels exceed their capacity"))?;
            Ok(())
        };
        let mut activities = HashMap::<u16, Vec<String>>::new();
        for (bucket, activity) in self.activities {
            charge(name(activity).len())?;
            activities
                .entry(bucket)
                .or_default()
                .push(name(activity).to_owned());
        }
        let mut emit = |id: u16, label: String| {
            let metrics = mem::take(&mut self.metrics[usize::from(id)]);
            if metrics.operations != 0 {
                if let Some(rows) = activities.remove(&id) {
                    report.activities.insert(label.clone(), rows);
                }
                report.outcomes.insert(label, metrics);
            }
        };
        emit(TOTALS, "totals".into());
        emit(ATTRIBUTED, "attributed".into());
        emit(UNATTRIBUTED, "unattributed".into());
        for (work, id) in self.outcomes {
            let values = work.map(|field| field.map(name));
            let key = format!("group:{}", serde_json::to_string(&values)?);
            charge(key.len())?;
            emit(id, key);
        }
        for ((phase, activity), id) in self.facets {
            let phase = name(phase);
            let key = match activity {
                Some(activity) => serde_json::to_string(&[phase, name(activity)])?,
                None => serde_json::to_string(&[phase])?,
            };
            charge(key.len())?;
            report
                .facets
                .insert(key, mem::take(&mut self.metrics[usize::from(id)]));
        }
        Ok(report)
    }
}

fn index<K: Eq + Hash>(
    metrics: &mut Vec<IntervalMetrics>,
    labels: &mut HashMap<K, u16>,
    key: K,
) -> Result<u16> {
    let id = *labels.entry(key).or_insert_with(|| {
        let id = metrics.len() as u16;
        metrics.push(IntervalMetrics::default());
        id
    });
    if labels.len() > MAX_GROUPS {
        return Err(invalid("review row selection exceeds its bounded capacity"));
    }
    Ok(id)
}
