//! Regression coverage for overrides split across CLI command boundaries.

use super::try_parse_from;
use crate::MultitoolCli;
use crate::Subcommand;
use crate::mcp_cmd::McpSubcommand;
use clap::Parser;
use clap::error::ErrorKind;
use pretty_assertions::assert_eq;

#[test]
fn retired_command_names_require_an_explicit_root_prompt() {
    for name in ["cloud", "cloud-tasks", "apply", "a"] {
        for args in [
            vec!["codex", name],
            vec!["codex", name, "--help"],
            vec!["codex", name, "exec", "work"],
            vec!["codex", "--remote", "cloud", name, "exec", "--help"],
        ] {
            assert_eq!(
                try_parse_from(args).unwrap_err().kind(),
                clap::error::ErrorKind::InvalidSubcommand,
            );
        }
        let cli =
            try_parse_from(["codex", "--remote", "cloud", "--", name]).expect("explicit prompt");
        assert_eq!(cli.interactive.prompt.as_deref(), Some(name));
    }
}

#[test]
fn preserves_scoped_overrides_and_forwarded_arguments() {
    let mut cli = try_parse_from([
        "codex",
        "--config=features.unified_exec=true",
        "--disable",
        "unified_exec",
        "mcp",
        "-cmodel=example",
        "add",
        "example",
        "-c",
        "features.unified_exec=true",
        "--",
        "program",
        "-c",
        "payload",
    ])
    .expect("parse");
    assert_eq!(
        cli.config_overrides.raw_overrides,
        [
            "features.unified_exec=true",
            "model=example",
            "features.unified_exec=true"
        ]
    );
    super::expand_flags(&mut cli).expect("expand");
    let Some(Subcommand::Mcp(mut mcp)) = cli.subcommand else {
        panic!("expected mcp");
    };
    crate::prepend_config_flags(&mut mcp.config_overrides, cli.config_overrides);
    assert_eq!(
        mcp.config_overrides.raw_overrides,
        [
            "features.unified_exec=true",
            "model=example",
            "features.unified_exec=true",
            "features.unified_exec=false",
            "features.unified_exec=true"
        ]
    );
    let McpSubcommand::Add(add) = mcp.subcommand else {
        panic!("expected add");
    };
    assert_eq!(
        add.transport_args.stdio.expect("stdio transport").command,
        ["program", "-c", "payload"],
    );

    let cli = try_parse_from(["codex", "exec", "--", "--credit-usage"])
        .expect("credit option text remains an exec prompt");
    let Some(Subcommand::Exec(exec)) = cli.subcommand else {
        panic!("expected exec");
    };
    assert_eq!(exec.prompt.as_deref(), Some("--credit-usage"));
}

#[test]
fn credit_only_account_edits_preserve_scoped_overrides_and_json() {
    let cli = try_parse_from([
        "codex",
        "-c",
        "a=1",
        "account",
        "edit",
        "alpha",
        "--credit-usage=disabled",
        "--json",
        "-c",
        "b=2",
    ])
    .expect("credit-only edit with config overrides");
    assert_eq!(cli.config_overrides.raw_overrides, ["a=1", "b=2"]);
    let Some(Subcommand::Account(account)) = cli.subcommand else {
        panic!("expected account");
    };
    assert!(account.json);
}

#[test]
fn account_edit_errors_retain_installed_golden_bytes() {
    let change = "<--priority <N>|--credit-usage <CREDIT_USAGE>|--note <TEXT>|--clear-note>";
    for json in [false, true] {
        let mut args = vec!["codex", "account", "edit", "alpha"];
        let json_usage = if json {
            args.push("--json");
            "--json "
        } else {
            ""
        };
        let missing =
            try_parse_from(args.iter().copied()).expect_err("a metadata change is required");
        assert_eq!(
            (missing.kind(), missing.to_string()),
            (
                ErrorKind::MissingRequiredArgument,
                format!(
                    "error: the following required arguments were not provided:\n  {change}\n\nUsage: codex account edit {json_usage}{change} <ACCOUNT>\n\nFor more information, try '--help'.\n"
                ),
            )
        );
        args.extend(["--note", "x", "--clear-note"]);
        let conflict = try_parse_from(args.iter().copied()).expect_err("conflicting note changes");
        assert_eq!(
            (conflict.kind(), conflict.to_string()),
            (
                ErrorKind::ArgumentConflict,
                format!(
                    "error: the argument '--note <TEXT>' cannot be used with '--clear-note'\n\nUsage: codex account edit {json_usage}{change} <ACCOUNT>\n\nFor more information, try '--help'.\n"
                ),
            )
        );
    }
}

#[test]
fn credit_edit_preserves_clap_errors_for_invalid_commands() {
    for args in [
        vec!["codex", "account", "edit", "--credit-usage", "enabled"],
        vec![
            "codex",
            "account",
            "edit",
            "alpha",
            "--credit-usage",
            "true",
        ],
        vec![
            "codex",
            "account",
            "edit",
            "alpha",
            "--credit-usage",
            "enabled",
            "--priority",
            "invalid",
        ],
        vec![
            "codex",
            "account",
            "edit",
            "alpha",
            "--credit-usage",
            "enabled",
            "--note",
            "x",
            "--clear-note",
        ],
        vec!["codex", "exec", "--model", "--credit-usage"],
    ] {
        let original =
            MultitoolCli::try_parse_from(args.iter().copied()).expect_err("invalid command");
        let actual =
            try_parse_from(args.iter().copied()).expect_err("retry cannot accept invalid commands");
        assert_eq!(
            (actual.kind(), actual.to_string()),
            (original.kind(), original.to_string()),
        );
    }
}

#[test]
fn fork_keeps_explicit_overrides_in_a_single_prefix_for_usage_counting() {
    let mut cli = try_parse_from([
        "codex",
        "--disable",
        "unified_exec",
        "fork",
        "--last",
        "-c",
        "model=example",
    ])
    .expect("parse");
    cli.interactive.shared.override_usage =
        codex_utils_cli::OverrideUsage::capture(&cli.config_overrides).expect("capture");
    super::expand_flags(&mut cli).expect("expand");
    let Some(Subcommand::Fork(fork)) = cli.subcommand else {
        panic!("expected fork");
    };
    let tui = crate::finalize_fork_interactive(
        cli.interactive,
        cli.config_overrides,
        fork.session_id,
        fork.last,
        fork.all,
        fork.config_overrides.0,
    );
    assert_eq!(tui.shared.override_usage.explicit_entries(), 1);
    assert_eq!(
        tui.config_overrides.raw_overrides,
        ["model=example", "features.unified_exec=false"]
    );
}
