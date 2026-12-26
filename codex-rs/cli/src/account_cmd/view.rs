use std::cmp::Ordering;
use std::collections::HashMap;

use codex_account_registry::AccountAlias;
use codex_account_registry::AccountId;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;
use codex_account_registry::AccountTurnCounts;
use codex_account_registry::RegistryStore;
use codex_core::config::Config;
use codex_login::ProfileAuthStorage;
use codex_protocol::account::PlanType as AccountPlan;
use codex_protocol::auth::AuthMode;
use codex_protocol::auth::PlanType;
use serde::Serialize;

use super::AccountCommandError;
use super::AccountErrorKind;
use super::JSON_SCHEMA_VERSION;
use super::limits;
use super::limits::AccountLimitsJson;
use super::read_or_empty;
use super::read_registry;
use super::resolve_account;

mod credits;
mod health;
mod table;

pub(super) use health::info;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountView {
    id: AccountId,
    alias: AccountAlias,
    auth_mode: AuthMode,
    email: Option<String>,
    plan_type: Option<PlanType>,
    #[serde(skip)]
    token_plan: Option<AccountPlan>,
    enabled: bool,
    authenticated: bool,
    priority: u32,
    credit_usage_enabled: bool,
    created_at: String,
    last_used_at: Option<String>,
    note: Option<String>,
    current: bool,
}

impl AccountView {
    fn load(
        config: &Config,
        registry: &AccountRegistry,
        account: &AccountMetadata,
    ) -> Result<Self, AccountCommandError> {
        let profile = ProfileAuthStorage::new(
            &config.codex_home,
            account.id.clone(),
            config.cli_auth_credentials_store_mode,
            config.auth_keyring_backend_kind(),
        )
        .map_err(|_| AccountCommandError::new(AccountErrorKind::CredentialStore))?;
        let auth = profile
            .load()
            .map_err(|_| AccountCommandError::new(AccountErrorKind::CredentialStore))?;
        let authenticated = auth.is_some();
        if auth
            .as_ref()
            .is_some_and(|auth| auth.resolved_mode() != account.auth_mode)
        {
            return Err(AccountCommandError::new(AccountErrorKind::Integrity));
        }
        Ok(Self {
            id: account.id.clone(),
            alias: account.alias.clone(),
            auth_mode: account.auth_mode,
            email: account.email.clone(),
            plan_type: account.plan_type.clone(),
            token_plan: auth
                .and_then(|auth| auth.tokens)
                .and_then(|tokens| tokens.id_token.chatgpt_plan_type)
                .map(AccountPlan::from),
            enabled: account.enabled,
            authenticated,
            priority: account.priority,
            credit_usage_enabled: account.credit_usage_enabled,
            created_at: account.created_at.to_rfc3339(),
            last_used_at: account.last_used_at.map(|value| value.to_rfc3339()),
            note: account.note.clone(),
            current: registry.default_account_id.as_ref() == Some(&account.id),
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountListJson<'a> {
    schema_version: u32,
    generation: u64,
    active_account: Option<AccountAlias>,
    priority_order: &'static str,
    accounts: Vec<AccountListEntry<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountListEntry<'a> {
    #[serde(flatten)]
    account: AccountView,
    #[serde(skip_serializing_if = "Option::is_none")]
    limits: Option<&'a AccountLimitsJson>,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_success_rate: Option<TurnSuccessRate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    health: Option<health::RollingHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    penalties: Option<Vec<codex_login::AccountPenalty>>,
}

#[derive(Serialize)]
struct TurnSuccessRate {
    success: u64,
    total: u64,
    percentage: Option<f64>,
}

impl From<AccountTurnCounts> for TurnSuccessRate {
    fn from(counts: AccountTurnCounts) -> Self {
        let success = counts.success;
        let total = success + counts.server_overloaded;
        let percentage =
            (total > 0).then(|| (success as f64 * 1000.0 / total as f64).round() / 10.0);
        Self {
            success,
            total,
            percentage,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountJson {
    schema_version: u32,
    generation: u64,
    account: AccountView,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MutationJson {
    schema_version: u32,
    generation: u64,
    action: &'static str,
    changed: bool,
    account: AccountView,
}

pub(super) fn list(
    config: &Config,
    store: &RegistryStore,
    json: bool,
) -> Result<(), AccountCommandError> {
    let registry = read_or_empty(store)?;
    render_list(config, &registry, json, &[], /*counts*/ None)
}

pub(super) async fn list_with_limits(
    config: &Config,
    store: &RegistryStore,
    json: bool,
) -> Result<(), AccountCommandError> {
    let registry = read_or_empty(store)?;
    let (limits, counts) = tokio::join!(
        limits::fetch_all(config, &registry.accounts),
        store.turn_outcome_counts(&config.sqlite),
    );
    let limits = limits.unwrap_or_else(|_| {
        registry
            .accounts
            .iter()
            .map(|account| limits::unknown(account, "credentialUnavailable"))
            .collect()
    });
    if let Err(error) = &counts {
        tracing::warn!(%error, "Could not read account turn success rates");
    }
    render_list(config, &registry, json, &limits, counts.as_ref().ok())
}

fn render_list(
    config: &Config,
    registry: &AccountRegistry,
    json: bool,
    limits: &[AccountLimitsJson],
    counts: Option<&HashMap<AccountId, AccountTurnCounts>>,
) -> Result<(), AccountCommandError> {
    let mut accounts = registry.accounts.iter().collect::<Vec<_>>();
    accounts.sort_by(|left, right| {
        right
            .priority
            .cmp(&left.priority)
            .then_with(|| left.alias.cmp(&right.alias))
            .then_with(|| left.id.cmp(&right.id))
    });
    let now = chrono::Utc::now().timestamp();
    let health = codex_account_registry::AccountHealthStore::new(config.codex_home.as_path());
    let mut penalties = if limits.is_empty() {
        None
    } else {
        codex_login::account_penalties(config.codex_home.as_path(), now).ok()
    };
    let views = accounts
        .into_iter()
        .map(|account| -> Result<_, AccountCommandError> {
            Ok(AccountListEntry {
                account: AccountView::load(config, registry, account)?,
                limits: limits
                    .iter()
                    .find(|limit| limit.id == account.id.to_string()),
                health: if limits.is_empty() {
                    None
                } else {
                    health
                        .summary(&account.id, now)
                        .ok()
                        .map(health::RollingHealth::from)
                },
                penalties: penalties
                    .as_mut()
                    .map(|map| map.remove(&account.id).unwrap_or_default()),
                turn_success_rate: counts
                    .map(|counts| counts.get(&account.id).copied().unwrap_or_default().into()),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let active_account = registry
        .default_account_id
        .as_ref()
        .and_then(|id| registry.accounts.iter().find(|account| &account.id == id))
        .map(|account| account.alias.clone());
    if json {
        print_json(&AccountListJson {
            schema_version: JSON_SCHEMA_VERSION,
            generation: registry.generation,
            active_account,
            priority_order: "higherFirst",
            accounts: views,
        })
    } else {
        table::print(views);
        Ok(())
    }
}

fn compare_human_accounts(left: &AccountListEntry<'_>, right: &AccountListEntry<'_>) -> Ordering {
    let left_usage = left.limits.and_then(limits::codex_usage_percent);
    let right_usage = right.limits.and_then(limits::codex_usage_percent);
    let left_group = usage_group(left_usage);
    let right_group = usage_group(right_usage);
    left.account
        .priority
        .cmp(&right.account.priority)
        .then_with(|| left_group.cmp(&right_group))
        .then_with(|| {
            if left_group == 0 {
                left_usage
                    .unwrap_or(100.0)
                    .total_cmp(&right_usage.unwrap_or(100.0))
            } else {
                Ordering::Equal
            }
        })
        .then_with(|| {
            if left_group == 1 {
                banked_count(right).cmp(&banked_count(left))
            } else {
                Ordering::Equal
            }
        })
        .then_with(|| reset_at(left).cmp(&reset_at(right)))
        .then_with(|| left.account.alias.cmp(&right.account.alias))
        .then_with(|| left.account.id.cmp(&right.account.id))
}

fn usage_group(usage: Option<f64>) -> u8 {
    match usage {
        Some(percent) if percent < 100.0 => 0,
        Some(_) => 1,
        None => 2,
    }
}

fn banked_count(entry: &AccountListEntry<'_>) -> i64 {
    entry
        .limits
        .and_then(|limits| limits.banked_resets.as_ref())
        .map_or(-1, |resets| resets.available_count)
}

fn reset_at(entry: &AccountListEntry<'_>) -> i64 {
    entry
        .limits
        .and_then(|limits| limits.next_reset_at)
        .unwrap_or(i64::MAX)
}

pub(super) fn current(
    config: &Config,
    store: &RegistryStore,
    json: bool,
) -> Result<(), AccountCommandError> {
    let registry = read_registry(store)?;
    let id = registry
        .default_account_id
        .as_ref()
        .ok_or_else(|| AccountCommandError::new(AccountErrorKind::UnknownAccount))?;
    let account = registry
        .accounts
        .iter()
        .find(|account| &account.id == id)
        .ok_or_else(|| AccountCommandError::new(AccountErrorKind::Integrity))?;
    output_account(config, &registry, account, json)
}

pub(super) fn show(
    config: &Config,
    store: &RegistryStore,
    reference: &str,
    json: bool,
) -> Result<(), AccountCommandError> {
    let registry = read_registry(store)?;
    let account = resolve_account(&registry, reference)?;
    output_account(config, &registry, account, json)
}

fn output_account(
    config: &Config,
    registry: &AccountRegistry,
    account: &AccountMetadata,
    json: bool,
) -> Result<(), AccountCommandError> {
    let view = AccountView::load(config, registry, account)?;
    if json {
        print_json(&AccountJson {
            schema_version: JSON_SCHEMA_VERSION,
            generation: registry.generation,
            account: view,
        })
    } else {
        println!("Account: {}", view.alias);
        println!(
            "Status: {}",
            if view.enabled { "enabled" } else { "disabled" }
        );
        println!(
            "Authenticated: {}",
            if view.authenticated { "yes" } else { "no" }
        );
        println!("Authentication: {}", auth_mode_label(view.auth_mode));
        println!("Priority: {}", view.priority);
        println!(
            "Credit use (automatic): {}",
            if view.credit_usage_enabled {
                "enabled"
            } else {
                "disabled"
            }
        );
        if let Some(email) = view.email {
            println!("Email: {}", safe_human_text(&email));
        }
        if let Some(note) = view.note {
            println!("Note: {}", safe_human_text(&note));
        }
        Ok(())
    }
}

pub(super) fn mutation(
    config: &Config,
    registry: &AccountRegistry,
    id: &AccountId,
    action: &'static str,
    changed: bool,
    json: bool,
) -> Result<(), AccountCommandError> {
    let account = registry
        .accounts
        .iter()
        .find(|account| &account.id == id)
        .ok_or_else(|| AccountCommandError::new(AccountErrorKind::Integrity))?;
    let view = AccountView::load(config, registry, account)?;
    if json {
        print_json(&MutationJson {
            schema_version: JSON_SCHEMA_VERSION,
            generation: registry.generation,
            action,
            changed,
            account: view,
        })
    } else {
        println!(
            "Account {} {}.",
            view.alias,
            if changed {
                "updated"
            } else {
                "was already unchanged"
            }
        );
        Ok(())
    }
}

fn auth_mode_label(mode: AuthMode) -> &'static str {
    match mode {
        AuthMode::ApiKey => "api-key",
        AuthMode::Chatgpt => "chatgpt",
        AuthMode::ChatgptAuthTokens => "external-chatgpt",
        AuthMode::Headers => "headers",
        AuthMode::AgentIdentity => "agent-identity",
        AuthMode::PersonalAccessToken => "personal-access-token",
        AuthMode::BedrockApiKey => "bedrock-api-key",
        AuthMode::BedrockAccessKeys => "bedrock-access-keys",
    }
}

pub(super) fn safe_human_text(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if character.is_control() {
                '�'
            } else {
                character
            }
        })
        .collect()
}

pub(super) fn print_json(value: &impl Serialize) -> Result<(), AccountCommandError> {
    let encoded = serde_json::to_string_pretty(value)
        .map_err(|_| AccountCommandError::new(AccountErrorKind::Output))?;
    println!("{encoded}");
    Ok(())
}
