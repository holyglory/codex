use crate::function_tool::FunctionCallError;
use crate::tools::context::FunctionToolOutput;
use crate::tools::context::ToolInvocation;
use crate::tools::context::ToolOutput;
use crate::tools::context::ToolPayload;
use crate::tools::context::boxed_tool_output;
use crate::tools::registry::CoreToolRuntime;
use crate::tools::registry::ToolExecutor;
use codex_code_mode::CodeModeToolResult;
use codex_protocol::models::ResponseInputItem;
use codex_tools::JsonSchema;
use codex_tools::ResponsesApiTool;
use codex_tools::ToolName;
use codex_tools::ToolSpec;
use codex_usage::RecordCursor;
use codex_usage::RecordKind;
use codex_usage::TimeRange;
use codex_usage::UsageFilter;
use codex_usage::UsageReader;
use codex_utils_output_truncation::TruncationPolicy;
use codex_utils_string::approx_bytes_for_tokens;
use serde::Deserialize;
use serde_json::Value;
use serde_json::json;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

mod global_review;
mod outcomes;
mod presentation;
mod query_filters;
mod snapshots;
mod spec;

const TOOL_NAME: &str = "usage_stats";
// The handler lock is local to one chat. Bound simultaneous raw scans across
// chats as well, without making summary or review pages wait in this queue.
static RAW_READS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
// Use the same estimate as history truncation, leaving headroom for dense JSON.
// This bounds each model-visible page independently of the size of the review.
const MAX_OUTPUT_BYTES: usize = approx_bytes_for_tokens(/*tokens*/ 6_000);

#[derive(Default)]
pub struct UsageStatsHandler {
    query_lock: Arc<tokio::sync::Mutex<()>>,
}

#[derive(Clone, Copy, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum UsageStatsAction {
    Summary,
    TaskTreeSummary,
    PerformanceReview,
    Repositories,
    Tools,
    Activities,
    Events,
    Details,
}

#[derive(Clone, Copy, Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
enum UsageStatsScope {
    All,
    CurrentChat,
    CurrentRepository,
    Repository,
}

#[derive(Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
struct UsageStatsArgs {
    action: UsageStatsAction,
    scope: Option<UsageStatsScope>,
    repository: Option<String>,
    account: Option<String>,
    thread_id: Option<String>,
    root_thread_id: Option<String>,
    include_descendants: Option<bool>,
    agent_id: Option<String>,
    detail: Option<String>,
    from_at_ms: Option<i64>,
    to_at_ms: Option<i64>,
    limit: Option<u32>,
    cursor_sort_value: Option<i64>,
    cursor_id: Option<String>,
    outcome_cursor: Option<String>,
    outcome_limit: Option<u32>,
}

struct UsageStatsContext {
    codex_home: PathBuf,
    thread_id: String,
    cwd: PathBuf,
    page_bytes: usize,
}

impl UsageStatsContext {
    fn from_invocation(invocation: &ToolInvocation) -> Result<Self, FunctionCallError> {
        Ok(Self {
            codex_home: invocation.step_context.turn.config.codex_home.to_path_buf(),
            thread_id: invocation.session.thread_id().to_string(),
            cwd: invocation.step_context.turn.config.cwd.to_path_buf(),
            page_bytes: TruncationPolicy::from(
                invocation
                    .step_context
                    .settings
                    .model_info
                    .truncation_policy,
            )
            .byte_budget()
            .min(MAX_OUTPUT_BYTES),
        })
    }
}

struct UsageStatsOutput {
    value: Value,
    serialized_bytes: usize,
}

impl ToolOutput for UsageStatsOutput {
    fn log_output(&self) -> String {
        "content-free local usage operation".to_string()
    }

    fn success_for_logging(&self) -> bool {
        true
    }

    fn fallback_token_limit_override(&self) -> Option<usize> {
        // The handler already bounds complete JSON; generic middle truncation would
        // corrupt both the report and its pagination cursor.
        Some(TruncationPolicy::Bytes(self.serialized_bytes).token_budget())
    }

    fn to_response_item(&self, call_id: &str, payload: &ToolPayload) -> ResponseInputItem {
        FunctionToolOutput::from_text(self.value.to_string(), Some(true))
            .to_response_item(call_id, payload)
    }

    fn code_mode_result(&self, _payload: &ToolPayload) -> CodeModeToolResult {
        CodeModeToolResult::from(self.value.clone())
    }

    fn into_code_mode_result(self: Box<Self>, _payload: &ToolPayload) -> CodeModeToolResult {
        CodeModeToolResult::from(self.value)
    }
}

impl ToolExecutor<ToolInvocation> for UsageStatsHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain(TOOL_NAME)
    }

    fn spec(&self) -> ToolSpec {
        spec::usage_stats_spec()
    }

    fn supports_parallel_tool_calls(&self) -> bool {
        true
    }

    fn handle<'a>(&'a self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'a> {
        let until = std::time::Instant::now() + codex_usage::review_worker::TIME_LIMIT;
        Box::pin(async move {
            let ToolPayload::Function { arguments } = &invocation.payload else {
                return Err(tool_error("usage_stats requires a function payload"));
            };
            let args: UsageStatsArgs = serde_json::from_str(arguments)
                .map_err(|_| tool_error("usage_stats arguments are invalid"))?;
            let context = UsageStatsContext::from_invocation(&invocation)?;
            let page_bytes = context.page_bytes;
            if matches!(args.action, UsageStatsAction::PerformanceReview)
                && codex_usage::review_worker::enabled()
            {
                // Admission to the isolated process is independent of long raw
                // scans in this chat. Dropping this future interrupts the owner.
                let review = async move {
                    static ACTIVE: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);
                    let permit = ACTIVE.acquire().await.map_err(|_| storage_error())?;
                    let (_cancel, read) = codex_usage::cancellable_read(move || {
                        let _permit = permit;
                        let request = (
                            context.codex_home.into_os_string(),
                            context.cwd.into_os_string(),
                            context.thread_id,
                            page_bytes,
                            args,
                        );
                        codex_usage::review_worker::ReviewWorker::Tool
                            .request::<Result<Value, String>>(&request, until)
                    });
                    tokio::task::spawn_blocking(read)
                        .await
                        .map_err(|_| storage_error())?
                        .ok_or_else(storage_error)?
                        .map_err(|_| {
                            tool_error(
                                "performance review worker stopped or reached its resource limit",
                            )
                        })?
                        .map_err(FunctionCallError::RespondToModel)
                };
                let value = tokio::time::timeout_at(until.into(), review)
                    .await
                    .map_err(|_| {
                        tool_error("performance review exceeded its 60-second deadline")
                    })??;
                return Ok(boxed_tool_output(bounded_output(value, page_bytes)?));
            }
            // Review continuations only read a frozen result. Serialize storage
            // queries with each other, independently of unrelated tool calls.
            let guard = if args.outcome_cursor.is_some() {
                None
            } else {
                Some(Arc::clone(&self.query_lock).lock_owned().await)
            };
            let raw = match args.action {
                UsageStatsAction::Repositories
                | UsageStatsAction::Events
                | UsageStatsAction::Details
                | UsageStatsAction::Tools
                | UsageStatsAction::Activities => {
                    Some(RAW_READS.acquire().await.map_err(|_| storage_error())?)
                }
                UsageStatsAction::Summary
                | UsageStatsAction::PerformanceReview
                | UsageStatsAction::TaskTreeSummary => None,
            };
            // The async owner interrupts a detached blocking scan on drop.
            // Keep the storage permit on the worker until it has really stopped.
            let (_cancel, read) = codex_usage::cancellable_read(move || {
                let _guards = (guard, raw);
                snapshots::execute_request(&context, args)
            });
            let value = tokio::task::spawn_blocking(read)
                .await
                .map_err(|_| storage_error())?
                .ok_or_else(storage_error)??;
            Ok(boxed_tool_output(bounded_output(value, page_bytes)?))
        })
    }
}

/// Handle one private pipe request in a resource-limited worker. Keep the
/// frozen report and cursor validation in the same process on every page.
pub fn run_usage_review(request: &[u8]) -> std::io::Result<Vec<u8>> {
    let (home, cwd, thread_id, page_bytes, args): (
        OsString,
        OsString,
        String,
        usize,
        UsageStatsArgs,
    ) = serde_json::from_slice(request)?;
    if page_bytes > MAX_OUTPUT_BYTES || !matches!(args.action, UsageStatsAction::PerformanceReview)
    {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    let context = UsageStatsContext {
        codex_home: home.into(),
        cwd: cwd.into(),
        thread_id,
        page_bytes,
    };
    let result = snapshots::execute_request(&context, args).map_err(|error| error.to_string());
    Ok(serde_json::to_vec(&result)?)
}

fn bounded_output(value: Value, page_bytes: usize) -> Result<UsageStatsOutput, FunctionCallError> {
    let serialized_bytes = serde_json::to_vec(&value)
        .map_err(|_| storage_error())?
        .len();
    if serialized_bytes > page_bytes {
        return Err(tool_error(
            "usage_stats result exceeds the tool output budget. Restart pagination with the current budget or narrow the scope or time range.",
        ));
    }
    Ok(UsageStatsOutput {
        value,
        serialized_bytes,
    })
}

fn execute(
    store: &UsageReader,
    context: &UsageStatsContext,
    args: UsageStatsArgs,
    mut filter: UsageFilter,
) -> Result<Value, FunctionCallError> {
    let start = args.from_at_ms.unwrap_or(i64::MIN);
    let end = args.to_at_ms.unwrap_or(i64::MAX);
    let range = TimeRange::from_millis(start, end)
        .map_err(|_| tool_error("usage_stats time range is invalid"))?;
    // Only summary has a current-chat default. List/detail actions are global
    // unless they carry an explicit thread, repository, or account filter.
    let scope = if matches!(args.action, UsageStatsAction::Summary) {
        args.scope.unwrap_or(UsageStatsScope::CurrentChat)
    } else {
        args.scope.unwrap_or(UsageStatsScope::All)
    };
    let limit = usize::try_from(args.limit.unwrap_or(50))
        .map_err(|_| tool_error("limit must be between 1 and 50"))?;
    if !(1..=50).contains(&limit) {
        return Err(tool_error("limit must be between 1 and 50"));
    }
    filter = presentation::agent_filter(filter, args.agent_id.as_deref())?;
    let metadata = snapshot_metadata(store, range);
    let value = match args.action {
        UsageStatsAction::Summary => {
            let mut summary = store.summary(range, &filter).map_err(|_| storage_error())?;
            summary["scope"] = json!(scope_name(scope));
            summary
        }
        UsageStatsAction::Repositories => {
            let mut rows = store
                .repositories(range, &filter, args.cursor_id.as_deref(), limit)
                .map_err(|_| storage_error())?;
            let has_more = rows.len() > limit;
            rows.truncate(limit);
            let cursor = if has_more {
                rows.last().map(|row| json!({"id": row.id, "sortValue": 0}))
            } else {
                None
            };
            let data = rows.into_iter().map(|row| json!({
                "repositoryId": row.id,
                "createdAtMs": row.first_observed_at_ms,
                "updatedAtMs": row.last_observed_at_ms,
                "records": row.totals.records,
                "inputTokens": row.totals.input_tokens, "outputTokens": row.totals.output_tokens,
            })).collect::<Vec<_>>();
            json!({"schemaVersion": 1, "kind": "usageRepositories", "data": data, "nextCursor": cursor})
        }
        UsageStatsAction::TaskTreeSummary => {
            let root = args
                .root_thread_id
                .as_deref()
                .filter(|id| *id != "current")
                .unwrap_or(&context.thread_id);
            let include_descendants = args.include_descendants.unwrap_or(true);
            let scope = if include_descendants {
                codex_usage::ThreadLineageScope::Descendants
            } else {
                codex_usage::ThreadLineageScope::RootOnly
            };
            let threads = store
                .thread_scope(root, scope)
                .map_err(|_| storage_error())?;
            let tree_filter = presentation::agent_filter(
                filter.for_threads(threads.iter().cloned()),
                args.agent_id.as_deref(),
            )?;
            let threads = tree_filter.thread_ids.as_ref().ok_or_else(storage_error)?;
            let totals = store
                .totals(range, &tree_filter)
                .map_err(|_| storage_error())?;
            let after = args.cursor_id.as_deref();
            let mut page = threads
                .iter()
                .filter(|id| after.is_none_or(|after| id.as_str() > after))
                .take(limit + 1)
                .cloned()
                .collect::<Vec<_>>();
            let has_more = page.len() > limit;
            page.truncate(limit);
            let cursor = if has_more {
                page.last().map(|id| json!({"id": id, "sortValue": 0}))
            } else {
                None
            };
            json!({
                "schemaVersion": 1, "kind": "taskTreeSummary", "rootThreadId": root,
                "includeDescendants": include_descendants, "counts": {"threads": threads.len()},
                "threadIds": page, "nextCursor": cursor,
                "data": [{"threadId": root, "records": totals.records,
                    "inputTokens": totals.input_tokens, "outputTokens": totals.output_tokens}],
            })
        }
        UsageStatsAction::PerformanceReview => {
            let outcome_limit = args.outcome_limit.unwrap_or(8);
            if !(1..=50).contains(&outcome_limit) {
                return Err(tool_error("outcome_limit must be between 1 and 50"));
            }
            if args.include_descendants.unwrap_or(false)
                && let Some(root) = filter.thread_id.as_deref()
            {
                let threads = store
                    .thread_scope(root, codex_usage::ThreadLineageScope::Descendants)
                    .map_err(|_| storage_error())?;
                filter = presentation::agent_filter(
                    filter.for_threads(threads),
                    args.agent_id.as_deref(),
                )?;
            }
            let mut report = store
                .performance_review(range, &filter)
                .map_err(|_| storage_error())?;
            report["includeDescendants"] = json!(args.include_descendants.unwrap_or(false));
            report
        }
        UsageStatsAction::Events
        | UsageStatsAction::Details
        | UsageStatsAction::Tools
        | UsageStatsAction::Activities => {
            presentation::record_page(store, range, &filter, &args, limit, context.page_bytes)?
        }
    };
    Ok(with_metadata(value, &metadata))
}

fn scope_name(scope: UsageStatsScope) -> &'static str {
    match scope {
        UsageStatsScope::All => "all",
        UsageStatsScope::CurrentChat => "current_chat",
        UsageStatsScope::CurrentRepository => "current_repository",
        UsageStatsScope::Repository => "repository",
    }
}

fn with_metadata(mut value: Value, metadata: &serde_json::Map<String, Value>) -> Value {
    if let Some(object) = value.as_object_mut() {
        object.extend(metadata.clone());
    }
    value
}

fn record_fields(record: &codex_usage::UsageRecord) -> Value {
    json!({
        "id": record.id,
        "observedAtMs": record.effective_observed_at_ms(),
        "accountId": record.account_id,
        "operationId": record.operation_id,
        "threadId": record.thread_id,
        "parentThreadId": record.parent_thread_id,
        "turnId": record.turn_id,
        "responseId": record.response_id,
        "outcome": record.outcome,
        "durationMs": record.duration_ms,
        "attemptNumber": record.attempt_number,
        "providerTotalTokens": record.provider_total_tokens,
        "cacheWriteInputTokens": record.cache_write_input_tokens,
        "missingObservations": record.missing_observations,
        "reworkOfOperationId": record.rework_of_operation_id,
        "retryOfOperationId": record.retry_of_operation_id,
        "processId": record.process_id,
        "agentId": record.agent_id,
        "approvalDecision": record.approval_decision,
        "approvalSource": record.approval_source,
        "taxonomyVersion": record.taxonomy_version,
        "heartbeatCount": record.heartbeat_count,
        "repositoryId": record.repository_id,
        "model": record.model,
        "tool": record.tool,
        "activity": record.activity,
        "phase": record.phase,
        "classification": record.classification,
        "event": record.event,
        "coverage": record.coverage,
        "startedAtMs": record.effective_started_at_ms(),
        "endedAtMs": record.effective_ended_at_ms(),
        "inputTokens": record.input_tokens,
        "cachedInputTokens": record.cached_input_tokens,
        "outputTokens": record.output_tokens,
        "reasoningOutputTokens": record.reasoning_output_tokens,
        "contextSize": record.context_size,
        "costProvenance": record.cost_provenance,
        "actualBillingMicros": record.actual_billing_micros,
    })
}

fn snapshot_metadata(store: &UsageReader, range: TimeRange) -> serde_json::Map<String, Value> {
    let manifest = store.manifest();
    serde_json::Map::from_iter([
        (
            "snapshotGeneration".to_string(),
            json!(manifest.snapshot_generation),
        ),
        ("watermarkAtMs".to_string(), json!(manifest.watermark_at_ms)),
        (
            "retention".to_string(),
            json!({
                "rolledUpObservations": manifest.retired_observations,
                "unappliedCorrections": manifest.unapplied_retention_corrections,
                "unappliedObservations": manifest.unapplied_retention_records,
                "retiredReviewOperations": manifest.retired_review_operations,
                "retiredReviewContributions": manifest.retired_review_contributions,
                "totalsCoverage": if manifest.unapplied_retention_corrections != 0
                    || manifest.unapplied_retention_records != 0
                    || (range != TimeRange::all() && manifest.retired_observations != 0) {
                    "partial_retention"
                } else { "recorded" },
                "historicalWindowCoverage": if manifest.retired_observations == 0 {
                    "rawObservations"
                } else { "wholeAggregateBuckets" },
            }),
        ),
        ("pendingEntries".to_string(), json!(store.pending_entries())),
        (
            "journalWatermark".to_string(),
            json!(store.journal_watermark()),
        ),
        (
            "freshness".to_string(),
            serde_json::to_value(store.freshness()).unwrap_or_else(|_| json!("unknown")),
        ),
        (
            "pendingCorrections".to_string(),
            json!(manifest.pending_corrections.len()),
        ),
    ])
}

impl CoreToolRuntime for UsageStatsHandler {
    fn is_builtin_control_tool(&self) -> bool {
        true
    }
}

fn tool_error(message: &str) -> FunctionCallError {
    FunctionCallError::RespondToModel(message.to_string())
}

fn storage_error() -> FunctionCallError {
    tool_error("local usage storage is unavailable")
}

#[cfg(test)]
#[path = "usage_stats_tests.rs"]
mod tests;
