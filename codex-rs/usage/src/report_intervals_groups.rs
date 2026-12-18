//! Exact, request-local keys for overlapping review groups.
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::Hash;
use std::mem;

use super::IntervalMetrics;
use crate::Result;
use crate::review_state::invalid;

// Preserve the independent result bounds of the outcome and facet queries.
const MAX_GROUPS: usize = 16_643;
const MAX_MEMBERSHIPS: usize = 262_144;
const MAX_LABEL_BYTES: usize = 64 * 1024 * 1024;
const _: () = assert!(2 * MAX_GROUPS + 3 <= u16::MAX as usize);
const TOTALS: u16 = 0;
const ATTRIBUTED: u16 = 1;
const UNATTRIBUTED: u16 = 2;

#[derive(Default)]
pub(super) struct Dictionary {
    ids: HashMap<String, u32>,
    bytes: usize,
}

impl Dictionary {
    pub(super) fn id(&mut self, value: &str) -> Result<u32> {
        if let Some(&id) = self.ids.get(value) {
            return Ok(id);
        }
        self.bytes = self.bytes.saturating_add(value.len());
        if self.ids.len() >= 1_048_576 || self.bytes > MAX_LABEL_BYTES {
            return Err(invalid("review interval dictionary exceeds its capacity"));
        }
        let id = self.ids.len() as u32;
        self.ids.insert(value.to_owned(), id);
        Ok(id)
    }

    pub(super) fn len(&self) -> usize {
        self.ids.len()
    }
}

#[derive(Clone, Copy)]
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
    pub(super) metrics: Vec<IntervalMetrics>,
}

#[derive(Debug, Default)]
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
            metrics: vec![IntervalMetrics::default(); 3],
        }
    }

    pub(super) fn resolve(
        &mut self,
        work: [Option<&str>; 3],
        phase: &str,
        activity: &str,
    ) -> Result<Membership> {
        let outcome = if work[2].is_some() {
            let [project, stream, outcome] =
                work.map(|field| field.map(|value| self.names.id(value)).transpose());
            index(
                &mut self.metrics,
                &mut self.outcomes,
                [project?, stream?, outcome?],
            )?
        } else {
            UNATTRIBUTED
        };
        let phase_name = self.names.id(phase)?;
        let activity_name = self.names.id(activity)?;
        self.activities.insert((outcome, activity_name));
        if self.activities.len() > MAX_MEMBERSHIPS {
            return Err(invalid("review row selection exceeds its bounded capacity"));
        }
        let phase = index(&mut self.metrics, &mut self.facets, (phase_name, None))?;
        let activity = index(
            &mut self.metrics,
            &mut self.facets,
            (phase_name, Some(activity_name)),
        )?;
        Ok(Membership {
            outcome,
            phase,
            activity,
        })
    }

    // Encode only final labels, not one JSON array per operation. Keep the
    // existing string keys and ordering used by the report and its cursors.
    pub(super) fn finish(mut self) -> Result<IntervalReport> {
        let mut report = IntervalReport::default();
        let mut names = vec![""; self.names.len()];
        for (name, &id) in &self.names.ids {
            names[id as usize] = name;
        }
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
