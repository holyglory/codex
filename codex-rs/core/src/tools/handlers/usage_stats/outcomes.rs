//! Freeze one review. The cursor counts outcome rows followed by ordered report sections.
use super::*;
use std::collections::VecDeque;

const PREFIX: &str = "usage-outcomes-v1:";
// Admit a full usage-v2 global publication plus the tool's snapshot metadata.
const MAX_SNAPSHOT_BYTES: usize = 32 * 1024 * 1024 + 64 * 1024;
// Also bound the space used by JSON pointers, offsets and part indices.
pub(super) const MAX_RETAINED_BYTES: usize = 2 * MAX_SNAPSHOT_BYTES;
const MAX_CURSOR_BYTES: usize = 96;
const HEADLINE_BYTES: usize = 6 * 1024;

pub(super) fn cursor(value: &str) -> Result<(String, usize), FunctionCallError> {
    let invalid = || tool_error("performance review outcome cursor is invalid");
    if value.len() > MAX_CURSOR_BYTES {
        return Err(invalid());
    }
    let (snapshot, offset) = value
        .strip_prefix(PREFIX)
        .and_then(|value| value.split_once(':'))
        .ok_or_else(invalid)?;
    if snapshot.len() != 32 || !snapshot.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return Err(invalid());
    }
    let index = offset.parse::<usize>().map_err(|_| invalid())?;
    if index == 0 || index.to_string() != offset {
        return Err(invalid());
    }
    Ok((snapshot.to_string(), index))
}

/// Split once, before admission to the cursor cache. A continuation copies only
/// the fixed headline and the parts that fit in this response.
pub(super) struct Review {
    headline: Value,
    capacity: usize,
    row_count: usize,
    parts: Vec<Box<[u8]>>,
    pub(super) retained_bytes: usize,
}

impl Review {
    pub(super) fn new(mut headline: Value, page_bytes: usize) -> Result<Self, FunctionCallError> {
        let total = bytes(&headline)?;
        let rows = std::mem::take(
            headline
                .pointer_mut("/outcomes/rows")
                .and_then(Value::as_array_mut)
                .ok_or_else(storage_error)?,
        );
        let row_count = rows.len();
        let rows = rows
            .into_iter()
            .map(|row| Ok((bytes(&row)?, row)))
            .collect::<Result<Vec<_>, FunctionCallError>>()?;
        // A single, complete response needs no space for a continuation.
        let cursor = if total > page_bytes || row_count > 1 {
            MAX_CURSOR_BYTES
        } else {
            0
        };
        let base = bytes(&headline)? + cursor;
        let mut pending = VecDeque::new();
        // Keep the normal wire shape when row pagination alone works. Also
        // compact very large results whose repeated header crowds out the rows.
        if base > page_bytes
            || rows.iter().any(|(size, _)| base + size > page_bytes)
            || (total > 2 * page_bytes && base > page_bytes / 2)
        {
            headline["reportSections"] = json!([]);
            fit(
                &mut headline,
                "",
                HEADLINE_BYTES.min(page_bytes / 2),
                &mut pending,
            )?;
        }

        let mut retained_bytes = bytes(&headline)?;
        let capacity = page_bytes
            .checked_sub(retained_bytes + cursor)
            .ok_or_else(page_budget_error)?;
        // Keep only encoded fragments for the lifetime of the lease. A large
        // review can contain many small maps whose parsed form is much larger.
        let mut parts = Vec::new();
        let mut add = |part: Value| -> Result<(), FunctionCallError> {
            let part = serde_json::to_vec(&part)
                .map_err(|_| storage_error())?
                .into_boxed_slice();
            if part.len() > capacity {
                return Err(page_budget_error());
            }
            retained_bytes += part.len() + std::mem::size_of_val(&part);
            if retained_bytes > MAX_RETAINED_BYTES {
                return Err(snapshot_error());
            }
            parts.push(part);
            Ok(())
        };
        for (index, (size, mut row)) in rows.into_iter().enumerate() {
            if size > capacity {
                fit(
                    &mut row,
                    &format!("/outcomes/rows/{index}"),
                    capacity,
                    &mut pending,
                )?;
            }
            add(row)?;
        }
        while let Some((path, value)) = pending.pop_front() {
            // Size the wrapper at the largest possible source offset. Children
            // of a split element go to the back so their parent arrives first.
            let overhead = bytes(
                &json!({"path":path, "offset":MAX_SNAPSHOT_BYTES, "total":MAX_SNAPSHOT_BYTES, "items":[]}),
            )?;
            let budget = capacity
                .checked_sub(overhead + 2)
                .filter(|n| *n >= 24)
                .ok_or_else(page_budget_error)?;
            match value {
                Value::Array(values) => {
                    let total = values.len();
                    let mut offset = 0;
                    let mut used = 0;
                    let mut items = Vec::new();
                    for (index, mut item) in values.into_iter().enumerate() {
                        let mut size = bytes(&item)? + 1;
                        if size > budget {
                            fit(
                                &mut item,
                                &format!("{path}/{index}"),
                                budget - 1,
                                &mut pending,
                            )?;
                            size = bytes(&item)? + 1;
                        }
                        if used + size > budget {
                            add(
                                json!({"path":path, "offset":offset, "total":total, "items":items}),
                            )?;
                            offset = index;
                            items.clear();
                            used = 0;
                        }
                        items.push(item);
                        used += size;
                    }
                    add(json!({"path":path, "offset":offset, "total":total, "items":items}))?;
                }
                Value::String(text) if bytes(&text)? > budget => {
                    // A control byte may need six JSON bytes. Chunk only on
                    // UTF-8 boundaries and publish offsets in unescaped bytes.
                    let total = text.len();
                    let mut offset = 0;
                    while offset < total {
                        let end = text.floor_char_boundary(offset + budget / 6);
                        add(
                            json!({"path":path, "offset":offset, "total":total, "text":&text[offset..end]}),
                        )?;
                        offset = end;
                    }
                }
                mut value => {
                    fit(&mut value, &path, budget, &mut pending)?;
                    add(json!({"path":path, "value":value}))?;
                }
            }
        }
        Ok(Self {
            headline,
            capacity,
            row_count,
            parts,
            retained_bytes,
        })
    }

    pub(super) fn page(
        &self,
        snapshot: &str,
        offset: usize,
        limit: usize,
    ) -> Result<Value, FunctionCallError> {
        if offset != 0 && offset >= self.parts.len() {
            return Err(tool_error("performance review outcome cursor is invalid"));
        }
        let mut page = self.headline.clone();
        let mut remaining = self.capacity;
        let mut end = offset;
        for part in &self.parts[offset..] {
            // Commas separate adjacent parts only within the same array.
            let size = part.len() + usize::from(end > offset && end != self.row_count);
            if size > remaining || (end < self.row_count && end - offset >= limit) {
                break;
            }
            let target = if end < self.row_count {
                &mut page["outcomes"]["rows"]
            } else {
                &mut page["reportSections"]
            };
            target
                .as_array_mut()
                .ok_or_else(storage_error)?
                .push(serde_json::from_slice(part).map_err(|_| storage_error())?);
            remaining -= size;
            end += 1;
        }
        if end < self.parts.len() {
            if end == offset {
                return Err(storage_error());
            }
            page["outcomes"]["nextCursor"] = json!(format!("{PREFIX}{snapshot}:{end}"));
        }
        Ok(page)
    }
}

/// Remove entire fields until an object fits. Children are addressed by JSON
/// Pointer in the original document, independent of the requested page size.
fn fit(
    value: &mut Value,
    path: &str,
    budget: usize,
    pending: &mut VecDeque<(String, Value)>,
) -> Result<(), FunctionCallError> {
    let mut size = bytes(value)?;
    if size <= budget {
        return Ok(());
    }
    // Array elements must keep their absolute index. A nested array or
    // string element is filled by appending its own sections at that index.
    if value.is_string() || value.is_array() {
        let empty = if value.is_string() {
            json!("")
        } else {
            json!([])
        };
        pending.push_back((path.to_owned(), std::mem::replace(value, empty)));
        return Ok(());
    }

    let mut candidates = Vec::new();
    for parent in ["", "/cost", "/outcomes"] {
        if !path.is_empty() && !parent.is_empty() {
            continue;
        }
        let Some(fields) = value.pointer(parent).and_then(Value::as_object) else {
            continue;
        };
        for (key, field) in fields {
            let priority = if path.is_empty() {
                match (parent, key.as_str()) {
                    ("", "outcomes" | "cost" | "reportSections")
                    | ("/outcomes", "rows" | "nextCursor" | "totalRows") => {
                        continue;
                    }
                    ("", "window" | "retention") | ("/outcomes", "totals" | "coverage") => 3,
                    ("", "counts" | "tokens") => 2,
                    ("", _) if !field.is_object() && !field.is_array() && bytes(field)? < 512 => {
                        continue;
                    }
                    ("/cost", _) if !field.is_object() && !field.is_array() => 2,
                    ("/outcomes", "attributed" | "unattributed" | "unattributedReasons")
                    | ("", "timing" | "coverage") => 1,
                    _ => 0,
                }
            } else {
                0
            };
            let saved = bytes(key)? + 1 + bytes(field)?;
            candidates.push((priority, std::cmp::Reverse(saved), parent, key.clone()));
        }
    }
    candidates.sort_unstable();
    for (_, std::cmp::Reverse(saved), parent, key) in candidates {
        let fields = value
            .pointer_mut(parent)
            .and_then(Value::as_object_mut)
            .ok_or_else(storage_error)?;
        let field = fields.remove(&key).ok_or_else(storage_error)?;
        let escaped = key.replace('~', "~0").replace('/', "~1");
        pending.push_back((format!("{path}{parent}/{escaped}"), field));
        size -= saved + usize::from(!fields.is_empty());
        if size <= budget {
            return Ok(());
        }
    }
    Err(page_budget_error())
}

fn page_budget_error() -> FunctionCallError {
    tool_error(
        "A complete performance review page cannot fit the tool output budget. Increase the budget or narrow the scope.",
    )
}

fn snapshot_error() -> FunctionCallError {
    tool_error(
        "The performance review snapshot exceeds the cache budget. Narrow the scope or time range.",
    )
}

fn bytes(value: &impl serde::Serialize) -> Result<usize, FunctionCallError> {
    let mut bound = SnapshotBound { bytes: 0 };
    serde_json::to_writer(&mut bound, value).map_err(|_| snapshot_error())?;
    Ok(bound.bytes)
}

// Count serialization bytes without allocating an oversized serialized copy.
struct SnapshotBound {
    bytes: usize,
}

impl std::io::Write for SnapshotBound {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > MAX_SNAPSHOT_BYTES.saturating_sub(self.bytes) {
            return Err(std::io::Error::other("outcome snapshot exceeds its bound"));
        }
        self.bytes += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "outcomes_tests.rs"]
mod tests;
