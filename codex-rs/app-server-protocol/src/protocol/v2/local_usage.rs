use crate::JsonSchema;
use crate::TS;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageAccountingCapability {
    pub version: u32,
    #[serde(default)]
    pub supported_versions: Vec<u32>,
    #[serde(default)]
    pub methods: Vec<String>,
    #[serde(default)]
    pub storage: String,
    /// Accepts explicit read-only workContextBindings supplied on each request.
    #[serde(default)]
    pub supports_work_context_bindings: bool,
    #[serde(default)]
    pub supports_workstream_outcomes: bool,
    /// Omitting review and detail pages reads only the published token projection.
    #[serde(default)]
    pub supports_token_headlines: bool,
    /// Version 1 accepts opaque checkout keys and explicit unassigned history.
    #[serde(default)]
    pub worktree_attribution_version: u32,
    #[serde(default)]
    pub snapshot_retention_ms: u32,
}

/// Read one consistent usage-v2 snapshot. No legacy usage database is opened.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageSummaryParams {
    /// Omission selects version 1; unsupported versions are rejected.
    #[serde(default, alias = "schemaVersion")]
    #[ts(optional = nullable)]
    pub contract_version: Option<u32>,
    #[serde(default, alias = "fromAt")]
    #[ts(optional = nullable)]
    pub from_at_ms: Option<i64>,
    #[serde(default, alias = "toAt")]
    #[ts(optional = nullable)]
    pub to_at_ms: Option<i64>,
    #[serde(default)]
    #[ts(optional = nullable)]
    pub account_id: Option<String>,
    #[serde(default, alias = "repositoryKey")]
    #[ts(optional = nullable)]
    pub repository_id: Option<String>,
    #[serde(default)]
    #[ts(optional = nullable)]
    pub thread_id: Option<String>,
    /// Select outcome accounting only. Repository report/totals retain scope.
    #[serde(default)]
    #[ts(optional = nullable)]
    pub workstream_id: Option<String>,
    /// Explicit authority declarations; at most 256, never persisted by this RPC.
    #[ts(optional = nullable)]
    pub work_context_bindings: Option<Vec<LocalUsageWorkContextBinding>>,
    /// A set of opaque keys from repositoryIdentity. An empty set selects no checkouts.
    #[ts(optional = nullable)]
    pub worktree_keys: Option<Vec<String>>,
    /// Include observations with no recorded checkout. Defaults to true when
    /// worktreeKeys is omitted and false when a set is supplied.
    #[ts(optional = nullable)]
    pub include_unassigned: Option<bool>,
    #[serde(default)]
    /// False with no detail pages selects exact published token headlines;
    /// counts, costs, timing, lifecycle, context, and work attribution are deferred.
    pub include_review: bool,
    /// Zero/omission excludes detail; a requested page is limited to 50 rows.
    #[serde(default)]
    pub record_limit: u32,
    #[serde(default)]
    pub operation_limit: u32,
    #[serde(default)]
    #[ts(optional = nullable)]
    pub records_after: Option<LocalUsageCursor>,
    #[serde(default)]
    #[ts(optional = nullable)]
    pub operations_after: Option<LocalUsageCursor>,
    /// Required with a continuation, so paging never silently mixes snapshots.
    #[serde(default)]
    #[ts(optional = nullable)]
    pub expected_snapshot: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageCursor {
    pub observed_at_ms: i64,
    pub id: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageSnapshot {
    pub source_watermark: String,
    pub generated_at: u64,
    pub generation: u64,
    pub watermark: u64,
    pub journal_watermark: u64,
    pub watermark_at_ms: i64,
    pub updated_at_ms: i64,
    pub freshness: String,
    pub pending_entries: u64,
    pub pending_corrections: u64,
    pub refresh_id: Option<String>,
}

/// Only explicitly captured bindings may populate this versioned extension.
/// Repository/thread identity or operation completion never implies a binding.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[ts(export_to = "v2/")]
pub struct LocalUsageWorkContext {
    #[serde(alias = "schema_version")]
    pub schema_version: u32,
    pub id: String,
    #[serde(alias = "repository_id")]
    pub repository_id: Option<String>,
    #[serde(alias = "projectId", alias = "project_id", alias = "native_project_id")]
    pub native_project_id: Option<String>,
    #[serde(alias = "workstream_id")]
    pub workstream_id: Option<String>,
    #[serde(alias = "outcome_id")]
    pub outcome_id: Option<String>,
    #[serde(alias = "thread_id")]
    pub thread_id: Option<String>,
    #[serde(alias = "turn_id")]
    pub turn_id: Option<String>,
    #[serde(alias = "experiment_ref")]
    pub experiment_ref: Option<String>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[ts(export_to = "v2/")]
pub struct LocalUsageWorkContextBinding {
    #[serde(alias = "schema_version")]
    pub schema_version: u32,
    #[serde(alias = "operation_id")]
    pub operation_id: String,
    #[serde(alias = "captured_at_ms")]
    pub captured_at_ms: i64,
    #[serde(alias = "work_context")]
    pub work_context: LocalUsageWorkContext,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Default, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageRepositoryIdentityParams {
    #[serde(default)]
    #[ts(optional = nullable)]
    pub contract_version: Option<u32>,
    /// Private local input; never echoed in the response or error.
    pub path: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageRepositoryIdentityResponse {
    pub contract_version: u32,
    pub source: String,
    pub repository_id: Option<String>,
    pub format_version: u32,
    /// Identifies a verified local checkout independently of branch or HEAD.
    pub worktree_key: Option<String>,
    #[serde(default)]
    pub worktree_attribution_version: u32,
}

/// Out-of-band assignment control. Send only on an explicit job switch.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[ts(export_to = "v2/")]
pub struct LocalUsageBindingTransitionParams {
    pub version: u32,
    /// Null or omission explicitly clears work; workstream and outcome must then be null.
    #[ts(optional = nullable)]
    pub native_project_id: Option<String>,
    pub thread_id: String,
    #[ts(optional = nullable)]
    pub workstream_id: Option<String>,
    #[ts(optional = nullable)]
    pub outcome_id: Option<String>,
    /// Revision returned by status or the previous receipt. Zero before any declaration.
    pub expected_revision: u64,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageBindingTransitionResponse {
    pub version: u32,
    pub effective_capture_sequence: u64,
    /// Actual persisted revision, including an unchanged or idempotent declaration.
    pub revision: u64,
    pub captured_at_ms: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[ts(export_to = "v2/")]
pub struct LocalUsageBindingStatusParams {
    /// Omission selects version 1; unsupported versions are rejected.
    #[ts(optional = nullable)]
    pub version: Option<u32>,
    pub thread_id: String,
}

/// The most recent explicit declaration, including a clear with a null project.
/// Source and authority describe stored declaration provenance, not verified delivery.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageBindingSnapshot {
    pub thread_id: String,
    pub native_project_id: Option<String>,
    pub workstream_id: Option<String>,
    pub outcome_id: Option<String>,
    pub effective_capture_sequence: u64,
    pub captured_at_ms: i64,
    pub source: String,
    pub authority: String,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageBindingStatusResponse {
    pub version: u32,
    pub revision: u64,
    /// Explicit null and revision zero mean no declaration has been captured.
    pub transition: Option<LocalUsageBindingSnapshot>,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageOperationBinding {
    pub schema_version: u32,
    pub operation_id: String,
    pub work_context_id: String,
    pub captured_at_ms: i64,
}

/// Content-free summary with opt-in finite diagnostics. `report` preserves the
/// existing localUsage/summary envelope; `summary` is the native usage-v2 view.
#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, JsonSchema, TS)]
#[serde(rename_all = "camelCase")]
#[ts(export_to = "v2/")]
pub struct LocalUsageSummaryResponse {
    pub contract_version: u32,
    pub source: String,
    pub generated_at: u64,
    pub snapshot: LocalUsageSnapshot,
    pub report: Value,
    pub summary: Value,
    pub review: Option<Value>,
    pub observations: Option<Vec<Value>>,
    pub next_records_cursor: Option<LocalUsageCursor>,
    pub operations: Option<Vec<Value>>,
    pub next_operations_cursor: Option<LocalUsageCursor>,
    pub work_contexts: Vec<LocalUsageWorkContext>,
    pub operation_bindings: Vec<LocalUsageOperationBinding>,
    /// Context-size measurements from the bounded report, when available.
    #[serde(default)]
    pub context_size: Option<Value>,
    /// Cost provenance and API-equivalent estimate, when available.
    #[serde(default)]
    pub cost_provenance: Option<Value>,
    /// Lifecycle timestamps and coverage for the selected report.
    #[serde(default)]
    pub lifecycle: Option<Value>,
    /// Union-safe elapsed, active, and wait measurements.
    #[serde(default)]
    pub timing: Option<Value>,
}

#[cfg(test)]
#[path = "local_usage_tests.rs"]
mod tests;
