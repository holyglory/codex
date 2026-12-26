use std::io::IsTerminal;
use std::io::Read;
use std::io::Write;
use std::ops::ControlFlow;

use codex_protocol::ThreadId;
use codex_protocol::shell_environment::CODEX_THREAD_ID_ENV_VAR;
use codex_protocol::shell_environment::CODEX_TOOL_CALL_ID_ENV_VAR;

use super::*;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PendingRemovalJson {
    schema_version: u32,
    generation: u64,
    pending_removal: AccountAlias,
    credentials_removed: bool,
}

// A tool cannot wait for the turn that is waiting for its own output. The thread
// assignment may already have changed while that turn retains its original lease.
fn invoked_from_turn(config: &Config, account: &AccountId) -> bool {
    if std::env::var_os(CODEX_TOOL_CALL_ID_ENV_VAR).is_some_and(|id| !id.is_empty()) {
        return true;
    }
    let Some(thread) = std::env::var(CODEX_THREAD_ID_ENV_VAR)
        .ok()
        .and_then(|value| ThreadId::from_string(&value).ok())
    else {
        return false;
    };
    let path = config
        .codex_home
        .join("thread-account-assignments")
        .join(thread.to_string());
    let mut assignment = String::new();
    let assigned = std::fs::File::open(path)
        .and_then(|file| file.take(/*limit*/ 64).read_to_string(&mut assignment))
        .ok()
        .and_then(|_| assignment.parse::<AccountId>().ok());
    assigned.as_ref() == Some(account)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RemovalJson {
    schema_version: u32,
    generation: u64,
    removed_account: AccountAlias,
    credentials_removed: bool,
    active_account: Option<AccountAlias>,
}

pub(super) fn run(
    config: &Config,
    store: &RegistryStore,
    args: RemoveArgs,
    json: bool,
) -> Result<(), AccountCommandError> {
    let initial = read_registry(store)?;
    let account = resolve_account(&initial, &args.account)?;
    if args
        .expected_generation
        .is_some_and(|expected| initial.generation != expected)
    {
        return Err(AccountCommandError::new(
            AccountErrorKind::GenerationConflict,
        ));
    }
    let alias = account.alias.clone();
    if !args.yes {
        if json || !std::io::stdin().is_terminal() || !std::io::stderr().is_terminal() {
            return Err(AccountCommandError::new(
                AccountErrorKind::ConfirmationRequired,
            ));
        }
        eprint!("Remove account {alias} and permanently delete its credentials? [y/N]: ");
        std::io::stderr()
            .flush()
            .map_err(|_| AccountCommandError::new(AccountErrorKind::Output))?;
        let mut answer = String::new();
        std::io::stdin()
            .read_line(&mut answer)
            .map_err(|_| AccountCommandError::new(AccountErrorKind::Output))?;
        if !confirmation_accepted(&answer) {
            println!("Removal cancelled.");
            return Ok(());
        }
    }

    let outcome = ProfileAuthRouter::remove_persistent_account_when_idle(
        &config.auth_config(),
        account,
        // Before confirmation there may be no stable service identity (e.g. API
        // keys). Reject a concurrent reauthorization. Later unrelated writes are
        // preserved by finalizing against the latest registry under its lock.
        Some(initial.generation),
        || {
            if invoked_from_turn(config, &account.id) {
                return ControlFlow::Break(());
            }
            if !json {
                eprintln!("Waiting for current work on account {alias} to finish...");
            }
            ControlFlow::Continue(())
        },
    )
    .map_err(map_router_error)?;
    let updated = read_registry(store)?;
    let Some(outcome) = outcome else {
        if json {
            return view::print_json(&PendingRemovalJson {
                schema_version: JSON_SCHEMA_VERSION,
                generation: updated.generation,
                pending_removal: alias,
                credentials_removed: false,
            });
        }
        println!("Account {alias} will be removed when its current work finishes.");
        return Ok(());
    };
    let active_account = outcome.default_account_id.as_ref().and_then(|id| {
        updated
            .accounts
            .iter()
            .find(|account| &account.id == id)
            .map(|account| account.alias.clone())
    });
    if json {
        view::print_json(&RemovalJson {
            schema_version: JSON_SCHEMA_VERSION,
            generation: outcome.generation,
            removed_account: alias,
            credentials_removed: outcome.credentials_removed,
            active_account,
        })
    } else {
        if outcome.credentials_removed {
            println!("Removed account {alias} and its stored credentials.");
        } else {
            println!("Removed account {alias}; no stored credentials were present.");
        }
        Ok(())
    }
}
