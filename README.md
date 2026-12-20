# rookery

Rookery is a Rust daemon and CLI for coordinating coding agents in separate Git workspaces. This development build targets Linux. Provider logins, inference servers and isolated runtimes are provisioned separately.

## Try it without provider credentials

Run these commands from the repository root in the Nix development shell. The first builds the dashboard and binary. The second runs a disposable Git fixture through the daemon with a fake provider.

```sh
nix-shell --run './dashboard/build.sh && CARGO_BUILD_JOBS=3 cargo build --locked -p rookery-cli --features rookery-server/embed-dashboard'
nix-shell --run 'CARGO_BUILD_JOBS=3 cargo test --locked -p rookery-server --test scheduler_e2e e2e_claude_fake_driver_completes_task_and_records_usage'
```

For an isolated local session, enter `nix-shell` at the repository root and run the following in that shell.

```sh
export ROOKERY_CONFIG_DIR="$(mktemp -d)"
export ROOKERY_STATE_DIR="$(mktemp -d)"
export ROOKERY_WORKSPACE_DIR="$(mktemp -d)"
target/debug/rookery init
target/debug/rookery daemon start
target/debug/rookery --json daemon status
target/debug/rookery profiles list
target/debug/rookery dashboard --web
target/debug/rookery daemon stop
```

Open the loopback address while the daemon is running. Enter the one-time code in the browser. Keep the code private and out of the URL. A build without the dashboard feature returns build instructions at the web root. The terminal dashboard uses the newest run and requires a TTY.

## Configure a project

By default, `rookery init` creates a trusted `~/.config/rookery/machine.toml`, portable `config/workspace.toml`, dependency lock and swarm presets. Edit the example paths, account aliases, model identifiers and runtime definitions before starting the daemon. Keep the machine configuration and state outside worker-writable repositories. Run `rookery doctor` and `rookery deps plan` to check prerequisites. Review any installation instructions before using them.

Use `rookery run --project demo --team feature --dry-run` to inspect policy and route warnings. A version probe cannot identify the account or establish billing. Only after personally witnessing a successful task and broker call with the intended account, model, runtime and billing mode, use `rookery profiles verify NAME --attest-calibration` and `rookery catalog verify ROUTE --attest-calibration`. Route calibration is held in memory and needs renewal after restart. Each attestation records one successful calibration sample. Never pass provider credentials to these commands.

Use `rookery status RUN_ID`, `rookery logs RUN_ID` and `rookery usage RUN_ID` to inspect a run. Use `rookery pause RUN_ID`, `rookery resume RUN_ID` or `rookery stop RUN_ID` to control it. Inspect retained patches before cleanup. For a portable copy use `rookery export --output workspace.tar.gz` and check it with `rookery import workspace.tar.gz --dry-run` before importing and rebinding local profiles.

See [installation and rollback](docs/installation.md), [operator API](docs/contracts/operator-api.md) and [verification results and limitations](docs/verification-report.md).
