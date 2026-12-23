# Getting started

This guide builds rookery, runs it once with a fake provider so you can see it work without any account, and opens the dashboards.

## 1. Build

Rookery builds inside the repository's Nix development shell, which provides Rust, Node and the other tools. You do not need to install anything system-wide.

From the repository root:

```sh
nix-shell --run './dashboard/build.sh && CARGO_BUILD_JOBS=3 cargo build --locked -p rookery-cli --features rookery-server/embed-dashboard'
```

This builds the web dashboard and the `rookery` binary, with the dashboard embedded, at `target/debug/rookery`. `CARGO_BUILD_JOBS=3` keeps memory use reasonable; raise it to at most 6 if you have room.

To install a release build into `~/.local/bin`, see [installation and rollback](../installation.md).

## 2. Watch a run with a fake provider

This test starts the daemon against a disposable Git repository and a fake Claude Code. It shows a task being dispatched, completed and its usage recorded, with no account involved:

```sh
nix-shell --run 'CARGO_BUILD_JOBS=3 cargo test --locked -p rookery-server --test scheduler_e2e e2e_claude_fake_driver_completes_task_and_records_usage'
```

## 3. A throwaway session

To try the CLI without touching your real configuration, point rookery at temporary directories. Run this inside `nix-shell`:

```sh
export ROOKERY_CONFIG_DIR="$(mktemp -d)"     # trusted machine config
export ROOKERY_STATE_DIR="$(mktemp -d)"      # daemon database, sockets, logs
export ROOKERY_WORKSPACE_DIR="$(mktemp -d)"  # portable project files

target/debug/rookery init              # writes starter config and team presets
target/debug/rookery daemon start
target/debug/rookery daemon status
target/debug/rookery profiles list
target/debug/rookery run --project demo --team feature --goal "Add a health endpoint" --dry-run
target/debug/rookery daemon stop
```

The dry run prints which profile and route each role of the `feature` team would use, plus any policy warnings. It never calls a model.

Without the environment variables, rookery uses its normal locations:

| What | Default | Override |
|---|---|---|
| Trusted machine config | `~/.config/rookery` | `--config-dir`, `ROOKERY_CONFIG_DIR` |
| Daemon state | `~/.local/state/rookery` | `--state-dir`, `ROOKERY_STATE_DIR` |
| Portable workspace (project manifests, team presets) | current directory | `--workspace-dir`, `ROOKERY_WORKSPACE_DIR` |
| Daemon address | ephemeral loopback port | `--endpoint`, `ROOKERY_DAEMON_BIND` (loopback only) |

## 4. The dashboards

With the daemon running:

```sh
rookery dashboard --web        # prints a local address and a one-time code
rookery dashboard --terminal   # full-screen terminal UI (needs a real terminal)
```

For the web dashboard, open the printed `127.0.0.1` address and type the one-time code into the page. Never put the code in the URL, and don't share it. The code is exchanged for a session cookie and cannot be reused.

The terminal dashboard follows the newest run. Both dashboards show runs, tasks, agents, approvals, questions, usage, and the recovery view (route health, pools and parked work).

## 5. Check your machine

Before connecting real accounts:

```sh
rookery doctor       # environment, pinned tools, config files, daemon health
rookery deps plan    # compares installed tools with dependencies.lock.toml; changes nothing
```

`rookery deps install` only previews and verifies installation steps from the lockfile. Read anything it suggests before running it yourself.

## Next

Go on to [configuration](02-configuration.md) to connect your own accounts and projects.
