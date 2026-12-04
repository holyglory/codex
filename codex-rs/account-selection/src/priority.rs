use std::cmp::Reverse;

use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;

use super::AccountLimitCache;
use super::AutomaticCapacity;
use super::DEFAULT_LIMIT_ID;
use super::SelectionConstraints;
use super::SelectionRequest;
use super::supports_automatic_selection;

const MIN_RESET_ADVANTAGE_SECONDS: i64 = 10 * 60;

pub(super) fn select_by_priority<'a>(
    registry: &'a AccountRegistry,
    cache: &AccountLimitCache,
    request: &SelectionRequest<'_>,
    constraints: SelectionConstraints<'_>,
) -> Option<&'a AccountMetadata> {
    let limit_id = request.relevant_limit_id.unwrap_or(DEFAULT_LIMIT_ID);
    let pool_is_full = constraints.max_accounts.is_some_and(|max_accounts| {
        constraints
            .assigned_account_ids
            .is_some_and(|assigned| max_accounts > 0 && assigned.len() >= max_accounts)
    });
    let candidates = registry
        .accounts
        .iter()
        .filter(|account| {
            account.enabled
                && request.authenticated_accounts.contains(&account.id)
                && supports_automatic_selection(account.auth_mode)
                && (!pool_is_full
                    || constraints
                        .assigned_account_ids
                        .is_some_and(|assigned| assigned.contains(&account.id)))
                && !(constraints
                    .usage_threshold_percent
                    .zip(constraints.running_turns)
                    .is_some_and(|(threshold, running)| {
                        running.get(&account.id).copied().unwrap_or_default() > 0
                            && cache.usage_above_threshold(
                                &account.id,
                                request.relevant_limit_id,
                                request.now,
                                request.max_limit_age_seconds,
                                threshold,
                            )
                    }))
        })
        .map(|account| {
            (
                account,
                cache.automatic_capacity(
                    account,
                    request.relevant_limit_id,
                    request.now,
                    request.max_limit_age_seconds,
                ),
            )
        })
        .collect::<Vec<_>>();
    let mut current = None;
    let (selected, penalty, included, reset, running) = candidates
        .iter()
        .filter(|(account, capacity)| match capacity {
            AutomaticCapacity::Included => true,
            AutomaticCapacity::Credits => !candidates.iter().any(|(peer, capacity)| {
                peer.priority == account.priority
                    && matches!(capacity, AutomaticCapacity::Unknown(_))
            }),
            AutomaticCapacity::Reached(_) | AutomaticCapacity::Unknown(_) => false,
        })
        .map(|(account, capacity)| {
            let account = *account;
            let penalty = constraints
                .penalty_counts
                .and_then(|counts| counts.get(&account.id).copied())
                .unwrap_or_default();
            let included = *capacity == AutomaticCapacity::Included;
            let running = constraints
                .running_turns
                .and_then(|running| running.get(&account.id).copied())
                .unwrap_or_default();
            let reset = cache
                .entries
                .get(&account.id)
                .and_then(|cached| {
                    cached
                        .snapshots
                        .iter()
                        .find(|snapshot| snapshot.limit_id.as_deref() == Some(limit_id))
                })
                .and_then(|snapshot| {
                    // For eligible accounts, used windows determine the next reset before
                    // unused windows. Missing reset evidence must not select a healthier window.
                    let windows = [
                        snapshot
                            .primary
                            .as_ref()
                            .map(|window| (window.used_percent > 0.0, window.resets_at)),
                        snapshot
                            .secondary
                            .as_ref()
                            .map(|window| (window.used_percent > 0.0, window.resets_at)),
                        snapshot
                            .individual_limit
                            .as_ref()
                            .map(|limit| (limit.remaining_percent < 100, Some(limit.resets_at))),
                    ];
                    let used = windows.iter().flatten().any(|(used, _)| *used);
                    windows
                        .into_iter()
                        .flatten()
                        .filter(|(is_used, _)| *is_used == used)
                        .filter_map(|(_, reset)| reset)
                        .filter(|reset| *reset > request.now)
                        .min()
                });
            if request.current_account_id == Some(&account.id) {
                current = Some((account, penalty, included, reset, running));
            }
            (account, penalty, included, reset, running)
        })
        .max_by_key(|(account, penalty, included, reset, running)| {
            (
                Reverse(*penalty),
                account.priority,
                *included,
                Reverse(*running),
                *reset,
                request.current_account_id == Some(&account.id),
                Reverse(&account.id),
            )
        })?;
    if let Some((current, current_penalty, current_included, Some(current_reset), current_running)) =
        current
        && current_penalty == penalty
        && current.priority == selected.priority
        && current_included == included
        && current_running <= running
        && let Some(reset) = reset
        && reset.saturating_sub(current_reset) < MIN_RESET_ADVANTAGE_SECONDS
    {
        return Some(current);
    }
    Some(selected)
}
