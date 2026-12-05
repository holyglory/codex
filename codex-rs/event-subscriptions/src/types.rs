use std::collections::BTreeMap;
use std::collections::BTreeSet;

use codex_protocol::ThreadId;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use uuid::Uuid;

use crate::MAX_EVENT_TYPES;
use crate::MAX_LABELS;

const MAX_SOURCE_CHARS: usize = 128;
const MAX_EVENT_TYPE_CHARS: usize = 128;
const MAX_EVENT_ID_CHARS: usize = 128;
const MAX_CURSOR_CHARS: usize = 512;
const MAX_LABEL_KEY_CHARS: usize = 64;
const MAX_LABEL_VALUE_CHARS: usize = 256;
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SourceCursor {
    pub sequence: u64,
    pub value: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct EventFilter {
    pub source: String,
    pub event_types: BTreeSet<String>,
    pub labels: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Subscription {
    pub id: Uuid,
    pub thread_id: ThreadId,
    pub filter: Option<EventFilter>,
    pub source_cursor: Option<SourceCursor>,
    pub heartbeat_interval_ms: Option<i64>,
    pub next_heartbeat_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PublishedEvent {
    pub id: String,
    pub source: String,
    pub event_type: String,
    pub cursor: SourceCursor,
    pub labels: BTreeMap<String, String>,
    pub occurred_at_ms: i64,
}

#[derive(Clone, Debug, Error, Eq, PartialEq)]
pub enum ValidationError {
    #[error("{field} must not be empty")]
    Empty { field: &'static str },
    #[error("{field} exceeds the maximum length of {max_chars} characters")]
    TooLong {
        field: &'static str,
        max_chars: usize,
    },
    #[error("{field} contains control characters")]
    ControlCharacter { field: &'static str },
    #[error("event filter must contain between 1 and {MAX_EVENT_TYPES} event types")]
    EventTypeCount,
    #[error("event metadata must contain at most {MAX_LABELS} labels")]
    LabelCount,
}

impl SourceCursor {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(value) = &self.value {
            validate_text(
                value,
                "cursor.value",
                MAX_CURSOR_CHARS,
                /*allow_empty*/ false,
            )?;
        }
        Ok(())
    }
}

impl EventFilter {
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_text(
            &self.source,
            "filter.source",
            MAX_SOURCE_CHARS,
            /*allow_empty*/ false,
        )?;
        if self.event_types.is_empty() || self.event_types.len() > MAX_EVENT_TYPES {
            return Err(ValidationError::EventTypeCount);
        }
        for event_type in &self.event_types {
            validate_text(
                event_type,
                "filter.eventTypes",
                MAX_EVENT_TYPE_CHARS,
                /*allow_empty*/ false,
            )?;
        }
        validate_labels(&self.labels, "filter.labels")
    }

    pub fn matches(&self, event: &PublishedEvent) -> bool {
        self.source == event.source
            && self.event_types.contains(&event.event_type)
            && self
                .labels
                .iter()
                .all(|(key, value)| event.labels.get(key) == Some(value))
    }
}

impl PublishedEvent {
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_text(
            &self.id,
            "event.id",
            MAX_EVENT_ID_CHARS,
            /*allow_empty*/ false,
        )?;
        validate_text(
            &self.source,
            "event.source",
            MAX_SOURCE_CHARS,
            /*allow_empty*/ false,
        )?;
        validate_text(
            &self.event_type,
            "event.eventType",
            MAX_EVENT_TYPE_CHARS,
            /*allow_empty*/ false,
        )?;
        self.cursor.validate()?;
        validate_labels(&self.labels, "event.labels")
    }
}

fn validate_labels(
    labels: &BTreeMap<String, String>,
    field: &'static str,
) -> Result<(), ValidationError> {
    if labels.len() > MAX_LABELS {
        return Err(ValidationError::LabelCount);
    }
    for (key, value) in labels {
        validate_text(key, field, MAX_LABEL_KEY_CHARS, /*allow_empty*/ false)?;
        validate_text(
            value,
            field,
            MAX_LABEL_VALUE_CHARS,
            /*allow_empty*/ true,
        )?;
    }
    Ok(())
}

fn validate_text(
    value: &str,
    field: &'static str,
    max_chars: usize,
    allow_empty: bool,
) -> Result<(), ValidationError> {
    if !allow_empty && value.is_empty() {
        return Err(ValidationError::Empty { field });
    }
    if value.chars().count() > max_chars {
        return Err(ValidationError::TooLong { field, max_chars });
    }
    if value.chars().any(char::is_control) {
        return Err(ValidationError::ControlCharacter { field });
    }
    Ok(())
}
