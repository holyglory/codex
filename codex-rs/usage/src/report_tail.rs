//! Load the bounded journal overlay once as typed rows for one report.
use duckdb::Connection;
use duckdb::appender_params_from_iter;
use duckdb::types::Value as DuckValue;
use serde::Serialize;
use serde_json::Value;

use super::Materialization;
use crate::Result;
use crate::global_review_cancel::GlobalReviewCancellation;
use crate::reader_query::empty_source;
use crate::reader_query::query_error;

pub(super) struct TailTables<'a> {
    pub(super) connection: &'a Connection,
    pub(super) materialization: Materialization,
    pub(super) cancellation: Option<&'a GlobalReviewCancellation>,
}

impl TailTables<'_> {
    pub(super) fn write<T: Serialize>(
        &self,
        name: &str,
        columns: &[(&str, &str)],
        rows: &[T],
    ) -> Result<String> {
        let empty = empty_source(columns);
        if rows.is_empty() {
            return Ok(empty);
        }
        if let Some(cancellation) = self.cancellation {
            cancellation.check()?;
        }
        self.connection
            .execute_batch(&format!(
                "CREATE {} {name} AS {empty}",
                self.materialization.table()
            ))
            .map_err(query_error)?;
        let mut appender = match self.materialization {
            Materialization::Foreground => self
                .connection
                .appender_to_catalog_and_db(name, "temp", "main"),
            Materialization::Background => self.connection.appender(name),
        }
        .map_err(query_error)?;
        for chunk in rows.chunks(256) {
            crate::read_cancel::check()?;
            if let Some(cancellation) = self.cancellation {
                cancellation.check()?;
            }
            for row in chunk {
                let row = serde_json::to_value(row)?;
                let cells = columns
                    .iter()
                    .map(|(name, _)| {
                        let value = &row[*name];
                        Ok(match value {
                            Value::Null => DuckValue::Null,
                            Value::Bool(value) => DuckValue::Boolean(*value),
                            Value::Number(value) => {
                                if let Some(value) = value.as_u64() {
                                    DuckValue::UBigInt(value)
                                } else if let Some(value) = value.as_i64() {
                                    DuckValue::BigInt(value)
                                } else {
                                    DuckValue::Text(value.to_string())
                                }
                            }
                            Value::String(value) => DuckValue::Text(value.clone()),
                            Value::Array(_) | Value::Object(_) => {
                                DuckValue::Text(serde_json::to_string(value)?)
                            }
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                appender
                    .append_row(appender_params_from_iter(cells))
                    .map_err(query_error)?;
            }
        }
        appender.flush().map_err(query_error)?;
        Ok(format!("SELECT * FROM {name}"))
    }
}
