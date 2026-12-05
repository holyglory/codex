# Upstream Baseline

- Repository: `https://github.com/openai/codex.git`
- Remote name: `upstream`
- Release tag: `rust-v0.173.0`
- Annotated tag object: `1920a2494b8717bb64337a9b49a3fac4af586109`
- Peeled commit: `fcff6f6317b59220fa4a928b10c8f75cc706960d`
- Selected: 2026-12-04
- Prior downstream archive: `archive-multi6-before-rust-v0.173.0-squash-20261204` (`a81b4c96ba13c6234607a81cf531acd3afff4036`)
- Downstream Rust version: `0.173.0+multi.2`
- Downstream npm version: `0.173.0-multi.2`

The stable tag is the reproducible source boundary. The tag object and peeled
commit must be recorded before the candidate is built.

## Stable update procedure

1. Fetch the newest explicitly approved annotated stable tag from `upstream` and
   record its tag object and peeled commit here.
2. Preserve the old downstream head with an immutable archive tag before any
   branch rewrite.
3. Use an isolated worktree and the branch name
   `codex/rebase-rust-v<stable-version>-multi`. The stable version belongs in
   the branch name; the downstream counter does not. For example, a rebase onto
   `rust-v0.173.0` uses `codex/rebase-rust-v0.173.0-multi` and starts the new
   downstream identity at `0.173.0+multi.1`.
   For later candidates on that base, check the existing `v`, `local-v`, and
   `npm-v` release tags and the published npm versions. Choose the next unused
   downstream counter above the highest reserved or published counter. An
   unpublished tag still reserves its counter. Retry a tagged candidate only
   with its original product commit.
4. An aggregate squash is allowed when it produces one candidate commit whose
   sole parent is the selected stable commit and whose tree contains the complete
   downstream behavior. Preserve the archive tag and do not reuse the previous
   release branch name for the candidate.
5. Update every release identity and governed local check from the previous base
   and counter to the new base and counter. This includes Cargo/npm versions,
   package/deployment script names and paths, Coordinator check names, and local
   package proof expectations.
6. Start with the stable Cargo dependency pins and carry forward the fork’s
   required additions. Regenerate the Bazel lockfile and the stable and
   experimental app-server exports from that source. Run both
   `just write-app-server-schema` and `just write-app-server-schema --experimental`;
   Bazel generates its own bundles and does not prove that Cargo's checked-in
   experimental bundle is current. Run `just bazel-lock-check`,
   check that Bazel resolves the native build rules against the locked crates,
   and compile the native test fixtures before reserving the npm product tag.
7. Run focused compile/tests, the complete Rust test pass, complete Bazel
   validation, local Linux packaging, and the six-platform candidate workflow.
   Include the reminder integration test on the packaged executable. With two
   independent chats, it must deliver an overdue review and a delivery alarm to
   their owner after an app-server restart and handle the next live escalation.
   Verify bound shell and MCP clients register with the current Coordinator
   protocol and fall back when native delivery is unavailable.
8. Push the exact tested candidate only after validation. Update any stable
   product branch with a freshly observed `--force-with-lease` value. Keep the
   archive tag and candidate branch until the new identity is verified.

No stable update step creates a release, publishes npm packages, installs a
binary, or deploys a running service unless that action is separately requested.

For an authorized npm publication, use a commit-specific validation ref for
hosted native jobs. After local acceptance and all six native checks pass,
create the annotated `npm-v<downstream npm version>` tag at the tested product
commit. Use that tag for final npm candidate verification and protected staging.
