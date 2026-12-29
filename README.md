# CodexMulti

**Manage multiple ChatGPT accounts from one terminal.** Keep each chat on its account, route new work by quota and priority, and see which tasks used your tokens.

CodexMulti keeps the `codex` command. Give `work` and `studio` equal priority, keep `backup` in reserve, or pin a session to one profile. If automatic routing switches accounts, the chat keeps its local history and completed tool results.

[Install with npm](#install-with-npm) · [Set up routing](#set-up-routing) · [Read the numbers](#read-the-numbers) · [DevCoordinator Console](#works-best-with-devcoordinator)

![Three example profiles in codex account list, with plans, limits, usage rates, turn success and overload counts](https://raw.githubusercontent.com/holyglory/codex/0bc4d0efcc09dd17ea37c5c431a936ebcb4fbdba/.github/readme/accounts.png)

_Screenshots use example accounts and sample projects. The asterisk marks the default profile, which can differ from the account serving a chat._

## Install with npm

Use a supported Node.js LTS release with npm. Install in the environment where you run your commands, including inside WSL if you develop there. npm picks the native package for Linux, macOS or Windows on x64 or ARM64.

```sh
npm install -g @holyglory/codex@latest
codex --version
codex account --help
```

Look for `+multi.` in the version and `list`, `info` and `auto` in the account help. To update, run the same install command again.

**Already have a `codex` command?** Run `type -a codex` in Bash or `Get-Command codex -All` in PowerShell. If another installation comes first, put npm’s global executable directory first on your `PATH` and reopen the terminal. Keep your Codex home directory so you retain your local history.

## Set up routing

### 1. Sign in once per account

Choose short names for the accounts you’re authorized to use. Complete each sign-in before starting the next one. The first account is enough to get started.

```sh
codex account add work
codex account add studio
codex account add backup
codex account use work
codex account list
```

For a remote shell, use `codex account add work --device-auth` instead of the first command. Already signed in? Run `codex account list` first and substitute your aliases.

### 2. Choose a default, a pool or a single account

| What you want                             | What to run              |
| ----------------------------------------- | ------------------------ |
| Start a chat with the current settings    | `codex`                  |
| Choose the default for manual use         | `codex account use work` |
| Keep one invocation on a specific profile | `codex --account work`   |
| Resume the most recent local session      | `codex resume --last`    |
| Return to manual selection                | `codex account auto off` |

Automatic selection is opt-in and applies only to locally managed ChatGPT sign-ins. A switch may send project context to another eligible account. **Only enable profiles that may receive the same project data.** Pin a session with `--account` when you need to keep it on one profile.

### 3. Give new chats a preferred pool

```sh
codex account priority set work 2000
codex account priority set studio 2000
codex account priority set backup 1000
codex account auto on
codex account auto status
codex
```

![Current account and priority list showing work and studio at 2000, with backup at 1000](https://raw.githubusercontent.com/holyglory/codex/0bc4d0efcc09dd17ea37c5c431a936ebcb4fbdba/.github/readme/priorities.png)

### How CodexMulti picks an account

1. An existing chat keeps its eligible account, even if a higher-priority profile becomes available. The router considers all eligible profiles and uses the actual quota limit.
2. A new subagent working in the same repository prefers its parent’s account if that account consumed less than **0.55 percentage points** of its weekly quota in the last hour. Next it looks for other accounts with active work in that repository below the same threshold.
3. For an independent chat, higher priority comes first. Within a tier, CodexMulti favors accounts below the hourly threshold and a lower measured rate of weekly quota consumption. Here, `backup` is the fallback.
4. If a limit or a qualifying rejection makes a profile ineligible, automatic selection can move work to another eligible profile. If all otherwise eligible profiles have a penalty, the chat can wait for the first one to expire.

Use `codex account priority list` to see the priority order. Inside the terminal interface, open `/account` to manage profiles, or type `/account use work` or `/account limits work` directly.

## Read the numbers

Start with `codex account list` for a comparison. Use `codex account info work` to investigate one row or `codex account info` for the full set.

![Detailed account report for work with quota windows, sample coverage, diagnostic results and retry delays](https://raw.githubusercontent.com/holyglory/codex/0bc4d0efcc09dd17ea37c5c431a936ebcb4fbdba/.github/readme/account-info.png)

In this example, **124 of 125 turns succeeded** and **3 of 512 requests were overloaded**. One turn can make several requests, retry an overloaded request and still succeed.

| Field                            | How to use it                                                                                                                                                                      |
| -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Plan**                         | Shows the subscription reported by the service. A saved value is marked when live data is unavailable.                                                                             |
| **Limits** and **Reset in**      | Check quota used and the next relevant reset. `codex account limits --all` shows the individual windows.                                                                           |
| **Usage hour(day)**              | `0.3%(7.2%)` means an average of 0.3 percentage points of weekly quota per hour and 7.2 points consumed over the observed day. The detailed report shows the last hour separately. |
| **Turn success**                 | Successful turns divided by recorded turns for this account. A successful retry on the same account takes precedence for that turn.                                                |
| **WAV** and **Safety buffering** | See how often Astra’s separate audio check passed and how often the response confirmed the buffering header. These signals cannot identify the backend model.                      |
| **Overloaded** and **Penalty**   | Check overloaded requests and any temporary exclusion. The detailed report shows suggested retry delays, including the median and 95th percentile.                                 |

Weekly samples are collected about once a minute while the app-server runs. The average uses the observed part of the last 24 hours. You can start routing immediately. Check **Coverage** before comparing a new profile with an established one. `n/a` means there is no usable measurement yet.

<details>
<summary>Adjust health checks and credit use</summary>

For eligible managed Astra profiles, the WAV check sends an independent empty audio request. After a successful check, active profiles are checked again in 15–25 minutes. Idle profiles wait until they’re used. A failed compatibility check or a missing previously confirmed safety-buffering marker can exclude the account for 12 hours.

To change the defaults, edit `[account_routing]` in `~/.codex/config.toml` or the `config.toml` under your custom `CODEX_HOME`. Keep a single copy of that section.

```toml
[account_routing]
wav_diagnostic = true
overload_retry_threshold_seconds = 100
overload_penalty_seconds = 3600
```

Set `wav_diagnostic = false` to turn off the separate request. With these defaults, an overload advising a delay **over 100 seconds** excludes the profile for an hour.

Automatic credit fallback is off by default. `codex account edit work --credit-usage enabled` allows the router to spend credits once the included quota at that priority is exhausted. Run `codex account edit work --credit-usage disabled` to turn it off. Banked resets are separate. `codex account reset work` **spends one available reset immediately**.

</details>

## Find out what a task used

In a chat with the built-in `usage_stats` tool, try either prompt.

> Show this chat’s usage, including its subagents. Separate model requests, tool calls, active time and recorded waits. Flag missing data.

> Compare coding and testing in this repository over the last 24 hours. Show cached input, uncached input, cache writes, output and estimated API cost by activity.

The local collector keeps counts and timing separate from chat history. Its accounting records exclude prompts, model replies and tool payloads. Reports cover work observed on this installation and flag missing measurements or prices. API-equivalent costs estimate what the measured tokens would cost at published API rates. Check your account for actual charges and quota.

## Works best with DevCoordinator

Use [DevCoordinator2](https://github.com/holyglory/DevCoordinator2) alongside CodexMulti when several chats, worktrees or agents contribute to one project. CodexMulti records local usage. DevCoordinator connects those measurements to project tasks, tests and deployments. Account routing and local reports also work without DevCoordinator.

1. Follow the [DevCoordinator installation guide](https://github.com/holyglory/DevCoordinator2#installation) and [connect the CodexMulti usage source](https://github.com/holyglory/DevCoordinator2/blob/main/docs/codex-usage-consumer.md). The Console is a separate application.
2. In the Console, choose a project and open **Codex Usage**. Pick a period and worktree scope, then select a model to inspect its token counts and pricing coverage.
3. Open **Performance** to compare activities and assigned outcomes. Work without an explicit assignment stays unattributed. Use **Progress** to compare completed work with incoming tasks.

### Codex Usage

In the sample day below, 97.2% of input tokens came from cache. The model ledger separates priced requests from usage with no known rate.

![DevCoordinator Console showing a 24-hour work-phase chart, cache efficiency, requests and model costs](https://raw.githubusercontent.com/holyglory/codex/0bc4d0efcc09dd17ea37c5c431a936ebcb4fbdba/.github/readme/console-usage.png)

### Performance

In this separate seven-day example, integration testing used 2.5 million tokens. Open **Exact values** to see the breakdown behind the rounded totals.

![DevCoordinator Console showing how coding and integration testing contribute to token use and estimated cost](https://raw.githubusercontent.com/holyglory/codex/0bc4d0efcc09dd17ea37c5c431a936ebcb4fbdba/.github/readme/console-performance.png)

<details>
<summary>See release progress and the work behind the forecast</summary>

![DevCoordinator Console showing daily tasks completed and created, forecast confidence and open release work](https://raw.githubusercontent.com/holyglory/codex/0bc4d0efcc09dd17ea37c5c431a936ebcb4fbdba/.github/readme/console-progress.png)

</details>

## Troubleshooting

| Symptom                                       | First check                                                                                                                                               |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A chat still uses a lower-priority profile    | Check `codex account info` for existing assignments, running turns and penalties. Check `codex account auto status` and whether the invocation is pinned. |
| A profile is unavailable                      | Run `codex account doctor` and `codex account limits work`. An unknown limit is different from zero usage.                                                |
| You want to pause one account                 | Run `codex account disable work`. Restore it with `codex account enable work`.                                                                            |
| You want to delete a profile                  | `codex account remove work` asks for confirmation, lets current work finish and removes the local credentials.                                            |
| An installation is missing its native package | Reinstall with `npm install -g --include=optional @holyglory/codex@latest` in the environment where you run it.                                           |

For scripts, use `codex account list --json` or `codex account info work --json`. Review the output for account and chat identifiers before sharing it.

[CodexMulti on npm](https://www.npmjs.com/package/@holyglory/codex) · [Source and release tags](https://github.com/holyglory/codex/tags) · [Apache 2.0 license](https://github.com/holyglory/codex/blob/main/LICENSE) · [Notices](https://github.com/holyglory/codex/blob/main/NOTICE)

CodexMulti is an independent fork of [OpenAI Codex](https://github.com/openai/codex).
