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
use super::snapshot_observed_at;
use super::supports_automatic_selection;

const WEEK_SECONDS: i64 = 7 * 24 * 60 * 60;
const FULL_WEEK_THRESHOLD: i64 = WEEK_SECONDS - 60;

/// Only accounts in the same tier compete on concurrent load.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
struct Tier {
    unblocked: bool,
    penalty: Reverse<usize>,
    busy_usage: Reverse<u64>,
    full_week: bool,
    priority: u32,
    included: bool,
}

struct Candidate<'a> {
    account: &'a AccountMetadata,
    capacity: AutomaticCapacity,
    tier: Tier,
    reset_in: Option<i64>,
    running: usize,
}

impl Candidate<'_> {
    fn eligible(&self, candidates: &[Candidate<'_>]) -> bool {
        match self.capacity {
            AutomaticCapacity::Included => true,
            AutomaticCapacity::Credits => !candidates.iter().any(|peer| {
                (peer.tier.unblocked || !self.tier.unblocked)
                    && peer.account.priority == self.account.priority
                    && matches!(peer.capacity, AutomaticCapacity::Unknown(_))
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
    let mut eligible = candidates
        .iter()
        .filter(|candidate| candidate.eligible(&candidates))
        .collect::<Vec<_>>();

    // Neither existing leases nor a saved assignment may displace a better ranked account.
    eligible.sort_unstable_by_key(|candidate| {
        (
            Reverse(candidate.tier),
            Reverse(candidate.reset_in),
            &candidate.account.id,
        )
    });
    let best = eligible.first()?.tier;
    eligible
        .into_iter()
        .take(
            constraints
                .max_accounts
                .filter(|limit| *limit != 0)
                .unwrap_or(usize::MAX),
        )
        .take_while(|candidate| candidate.tier == best)
        .min_by_key(|candidate| {
            let id = &candidate.account.id;
            let assigned = constraints.assigned_account_id == Some(id)
                && best.included
                && best.penalty == Reverse(0);
            (
                !assigned,
                candidate.running,
                Reverse(candidate.reset_in),
                request.current_account_id != Some(id),
            )
        })
        .map(|candidate| candidate.account)
}

/// Choose an unobserved account that could still win, even if a chat has a saved assignment.
/// A probe can reveal a full week of included capacity at any ordinary priority.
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
        .map(|candidate| candidate.tier)
        .max();
    candidates
        .iter()
        .filter(|candidate| {
            // A fresh probe can change the relative headroom of busy peers. Only
            // consider those probes once there is no verified unblocked choice.
            let possible = Tier {
                busy_usage: Reverse(0),
                full_week: true,
                included: true,
                ..candidate.tier
            };
            matches!(candidate.capacity, AutomaticCapacity::Unknown(_))
                && !attempted.contains(&candidate.account.id)
                && best.is_none_or(|best| possible >= best)
        })
        .max_by_key(|candidate| {
            (
                candidate.tier.unblocked,
                request.current_account_id == Some(&candidate.account.id),
                candidate.account.priority,
                Reverse(&candidate.account.id),
            )
        })
        .map(|candidate| candidate.account.id.clone())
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
        })
        .map(|account| {
            let running = constraints
                .running_turns
                .and_then(|counts| counts.get(&account.id).copied())
                .unwrap_or_default();
            let busy_usage = constraints
                .usage_threshold_percent
                .filter(|_| running > 0)
                .and_then(|threshold| {
                    cache
                        .peak_usage(
                            &account.id,
                            request.relevant_limit_id,
                            request.now,
                            request.max_limit_age_seconds,
                        )
                        .filter(|used| *used >= f64::from(threshold))
                });
            let penalty = constraints
                .penalty_counts
                .and_then(|counts| counts.get(&account.id).copied())
                .unwrap_or_default();
            let capacity = cache.automatic_capacity(
                account,
                request.relevant_limit_id,
                request.now,
                request.max_limit_age_seconds,
            );
            let included = capacity == AutomaticCapacity::Included;
            let reset_in = match capacity {
                AutomaticCapacity::Included | AutomaticCapacity::Credits => {
                    reset_in(cache, &account.id, request)
                }
                AutomaticCapacity::Reached(_) | AutomaticCapacity::Unknown(_) => None,
            };
            Candidate {
                account,
                capacity,
                tier: Tier {
                    unblocked: busy_usage.is_none(),
                    penalty: Reverse(penalty),
                    // Validated nonnegative percentages sort by their bits, including fractions.
                    busy_usage: Reverse(busy_usage.unwrap_or_default().abs().to_bits()),
                    full_week: included
                        && request.relevant_limit_id.unwrap_or(DEFAULT_LIMIT_ID)
                            == DEFAULT_LIMIT_ID
                        && reset_in.is_some_and(|seconds| seconds >= FULL_WEEK_THRESHOLD),
                    priority: account.priority,
                    included,
                },
                reset_in,
                running,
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
    // An unused moving week advertises the same duration on every probe. Rank equal
    // observations together for their cache lifetime, without extending a used window.
    let observed_at = snapshot_observed_at(cached, request.relevant_limit_id)?;
    if preferred == class(0.0) && reset.checked_sub(observed_at) == Some(WEEK_SECONDS) {
        return Some(WEEK_SECONDS);
    }
    Some(reset.saturating_sub(request.now))
}
