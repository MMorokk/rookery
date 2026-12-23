# Rookery guides

Rookery is a local daemon and CLI that coordinates several coding agents (Claude Code, Codex, Antigravity, Qwen Code, opencode) on one project. Each agent works in its own Git workspace and isolated runtime. Rookery plans the work, routes each task to a suitable model, supervises the agents, and keeps you in control of accounts, spend and data.

These guides are task-oriented. Read them in order the first time.

1. [Getting started](01-getting-started.md): build rookery, try it without any provider account, and open the dashboards.
2. [Configuration](02-configuration.md): the two config files, profiles, model routes, projects and team presets.
3. [Running work](03-running-work.md): plans, runs, watching and steering agents, stopping, cleaning up, and moving a workspace to another machine.
4. [Resilience, account pools and usage caps](04-resilience-and-accounts.md): what happens when an account runs out, and how to recover parked work.
5. [Troubleshooting](05-troubleshooting.md): diagnosing problems and getting stuck work moving again.

## Before you start

- **This is a development build for Linux.** No release has been published. Many behaviours are tested against fake providers, but not yet against live accounts. [The verification report](../verification-report.md) lists exactly what has and has not been checked live.
- **Rookery never stores your provider credentials.** You log in to each provider with its own CLI, inside the runtime that will run the agent. Rookery's config only holds opaque labels such as `account_ref = "personal-claude"`.
- **Everything is loopback-only.** The daemon and dashboards listen on `127.0.0.1`, and the operator token travels in headers, never in URLs.
- **Agent output is untrusted.** Messages between agents, plans and tool output are treated as data. Only you, through the CLI or dashboard, and the daemon's policy engine grant permissions.

## Command cheat sheet

| I want to… | Command |
|---|---|
| Set up starter config | `rookery init` |
| Check my machine | `rookery doctor`, `rookery deps plan` |
| Start or stop the daemon | `rookery daemon start` / `rookery daemon stop` |
| See what a run would do, without running it | `rookery run --project P --team T --goal "…" --dry-run` |
| Plan first, then run | `rookery plan create …` → `plan show` → `plan approve` → `rookery run --plan ID` |
| Run directly | `rookery run --project P --team T --goal "…"` |
| Watch a run | `rookery status RUN`, `rookery logs RUN`, `rookery dashboard --web` |
| Talk to an agent | `rookery message RUN AGENT "text"` |
| Pause, resume or stop | `rookery pause RUN`, `rookery resume RUN`, `rookery stop RUN` |
| See spend and usage | `rookery usage RUN --by task` |
| See account and route health | `rookery routes health`, `rookery pools show` |
| Get parked work moving | `rookery recovery status RUN`, `rookery recovery resume RUN TASK` |

Add `--json` to any command for machine-readable output.
