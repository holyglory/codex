use std::cmp::Reverse;
use std::collections::HashSet;

use codex_account_registry::AccountId;
use codex_account_registry::AccountMetadata;
use codex_account_registry::AccountRegistry;

use super::AccountLimitCache;
use super::AutomaticCapacity;
use super::DEFAULT_LIMIT_ID;
use super::SelectionConstraints;
use super::SelectionRequest;
use super::supports_automatic_selection;

const HOURLY_PERCENT: f64 = 0.55;

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Affinity {
    General,
    Repository,
    Parent,
    Assigned,
}

#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Rank {
    affinity: Affinity,
    priority: u32,
    included: bool,
    under_hourly_limit: bool,
    rate: Option<Reverse<u64>>,
    running: Reverse<usize>,
    used: Option<Reverse<u64>>,
    reset_in: Option<i64>,
    current: bool,
}

struct Candidate<'a> {
    account: &'a AccountMetadata,
    capacity: AutomaticCapacity,
    rank: Rank,
}

impl Candidate<'_> {
    fn eligible(&self, candidates: &[Candidate<'_>]) -> bool {
        match self.capacity {
            AutomaticCapacity::Included => true,
            // Never authorize spending if included quota might still be available in this tier.
            AutomaticCapacity::Credits => !candidates.iter().any(|peer| {
                peer.account.priority == self.account.priority
                    && matches!(
                        peer.capacity,
                        AutomaticCapacity::Included | AutomaticCapacity::Unknown(_)
                    )
            }),
            AutomaticCapacity::Reached(_) | AutomaticCapacity::Unknown(_) => false,
        }
    }
}

pub(super) fn select_by_priority<'a>(
    registry: &'a AccountRegistry,
    cache: &AccountLimitCache,
    request: &SelectionRequest<'_>,
    constraints: SelectionConstraints<'_>,
) -> Option<&'a AccountMetadata> {
    let candidates = candidates(registry, cache, request, constraints);
    candidates
        .iter()
        .filter(|candidate| candidate.eligible(&candidates))
        .max_by_key(|candidate| (candidate.rank, Reverse(&candidate.account.id)))
        .map(|candidate| candidate.account)
}

/// Probe an unknown assignment first. Once its capacity is confirmed, unrelated profiles
/// cannot displace it. A better affinity can outrank priority for an unassigned chat.
pub fn next_probe_target(
    registry: &AccountRegistry,
    cache: &AccountLimitCache,
    request: &SelectionRequest<'_>,
    constraints: SelectionConstraints<'_>,
    attempted: &HashSet<AccountId>,
) -> Option<AccountId> {
    let candidates = candidates(registry, cache, request, constraints);
    let best = candidates
        .iter()
        .filter(|candidate| candidate.eligible(&candidates))
        .map(|candidate| (candidate.rank.affinity, candidate.rank.priority))
        .max();
    candidates
        .iter()
        .filter(|candidate| {
            matches!(candidate.capacity, AutomaticCapacity::Unknown(_))
                && !attempted.contains(&candidate.account.id)
                && best
                    .is_none_or(|best| (candidate.rank.affinity, candidate.rank.priority) >= best)
        })
        .max_by_key(|candidate| {
            (
                candidate.rank.affinity,
                candidate.account.priority,
                candidate.rank.current,
                Reverse(&candidate.account.id),
            )
        })
        .map(|candidate| candidate.account.id.clone())
}

// Nonnegative finite percentages sort by their bit representation. A missing measurement
// sorts after every real value, including a measured zero.
fn consumption(value: f64) -> Option<Reverse<u64>> {
    (value.is_finite() && value >= 0.0).then(|| Reverse(value.abs().to_bits()))
}

fn candidates<'a>(
    registry: &'a AccountRegistry,
    cache: &AccountLimitCache,
    request: &SelectionRequest<'_>,
    constraints: SelectionConstraints<'_>,
) -> Vec<Candidate<'a>> {
    registry
        .accounts
        .iter()
        .filter(|account| {
            account.enabled
                && request.authenticated_accounts.contains(&account.id)
                && supports_automatic_selection(account.auth_mode)
                && constraints
                    .penalized_until
                    .and_then(|blocked| blocked.get(&account.id))
                    .is_none_or(|until| *until <= request.now)
        })
        .map(|account| {
            let id = &account.id;
            let usage = constraints.weekly_usage.and_then(|usage| usage.get(id));
            let hour = usage.and_then(|usage| usage.last_hour_percent);
            let under_hourly_limit =
                hour.is_some_and(|value| (0.0..HOURLY_PERCENT).contains(&value));
            let affinity = if constraints.assigned_account_id == Some(id) {
                Affinity::Assigned
            } else if under_hourly_limit && constraints.parent_account_id == Some(id) {
                Affinity::Parent
            } else if under_hourly_limit
                && constraints
                    .repository_accounts
                    .is_some_and(|accounts| accounts.contains(id))
            {
                Affinity::Repository
            } else {
                Affinity::General
            };
            let rate = if matches!(affinity, Affinity::Repository | Affinity::Parent) {
                hour
            } else {
                usage.and_then(|usage| usage.average_hour_percent)
            };
            let capacity = cache.automatic_capacity(
                account,
                request.relevant_limit_id,
                request.now,
                request.max_limit_age_seconds,
            );
            let rank = Rank {
                affinity,
                priority: account.priority,
                included: capacity == AutomaticCapacity::Included,
                under_hourly_limit,
                rate: rate.and_then(consumption),
                running: Reverse(
                    constraints
                        .running_turns
                        .and_then(|counts| counts.get(id).copied())
                        .unwrap_or_default(),
                ),
                used: cache
                    .peak_usage(
                        id,
                        request.relevant_limit_id,
                        request.now,
                        request.max_limit_age_seconds,
                    )
                    .and_then(consumption),
                reset_in: reset_in(cache, id, request),
                current: request.current_account_id == Some(id),
            };
            Candidate {
                account,
                capacity,
                rank,
            }
        })
        .collect()
}

fn reset_in(
    cache: &AccountLimitCache,
    account_id: &AccountId,
    request: &SelectionRequest<'_>,
) -> Option<i64> {
    let cached = cache.entries.get(account_id)?;
    let limit_id = request.relevant_limit_id.unwrap_or(DEFAULT_LIMIT_ID);
    let snapshot = cached
        .snapshots
        .iter()
        .find(|snapshot| snapshot.limit_id.as_deref() == Some(limit_id))?;
    // Match the CLI's next reset: exhausted windows first, then used, then unused.
    let windows = snapshot
        .primary
        .iter()
        .chain(snapshot.secondary.iter())
        .map(|window| (window.used_percent, window.resets_at))
        .chain(snapshot.individual_limit.iter().map(|limit| {
            (
                100.0 - f64::from(limit.remaining_percent),
                Some(limit.resets_at),
            )
        }));
    let class = |used: f64| (used >= 100.0, used > 0.0);
    let preferred = windows.clone().map(|(used, _)| class(used)).max()?;
    let reset = windows
        .filter(|(used, _)| class(*used) == preferred)
        .filter_map(|(_, reset)| reset)
        .filter(|reset| *reset > request.now)
        .min()?;
    Some(reset.saturating_sub(request.now))
}
