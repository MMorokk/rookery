# rookery

Rookery is a Rust daemon and CLI for coordinating coding agents in separate Git workspaces. This development build targets Linux. Provider logins, inference servers and isolated runtimes are provisioned separately.

**New here? Read the [user guides](docs/guides/README.md)**: getting started, configuration, running work, resilience and troubleshooting.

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

## Resilience and account pools (opt-in)

Resilience is off by default (`resilience.enabled = false`): a quota or provider failure pauses the task and nothing falls back. Turn it on per project in the trusted machine config. When a route fails, a task is checkpointed and recovered in this order: the same pool's next account, the closest qualified route, then a visible block. Content refusals are never retried or failed over. Local-only projects never leave their local routes, and a strict pin never switches.

**What changes even with resilience off.** "Off" covers quota and pause routing only: a failed route still pauses its task without fallback. These default-path behaviours changed in this release whatever `resilience.enabled` says:

- **Checkpoint stop hands work over (R28).** `rookery daemon stop` and `rookery stop` (default mode `checkpoint`) checkpoint every live writer through the fenced recovery transaction, and `rookery resume` continues it with the checkpoint and a handoff note. A checkpoint that holds a high-confidence credential shape, or is larger than the scan caps, quarantines the task (`Waiting { Clarification }`). The operator exits are `rookery recovery resume RUN TASK --continue-in-place` (the same worktree, nothing persisted) and `--discard-work` (fresh from the base); see ADR 0018.
- **High and Critical tasks get an automatic independent review (R37)**, with or without an efficiency policy.
- **Metered spend is estimated (R31, R33).** A metered turn that reports no cost is charged an `Estimated` spend (tokens times the verified price, or the hold). Spend (recorded plus still held) above the project's API spend limit rejects metered (API) routes; subscription and local routes keep routing.
- **Usage caps block.** A binding with a `usage_cap` blocks its account when usage is unknown, which it always is with the shipped adapters (see below).
- **A configured pool rotates (R21).** With an `[account_pools.*]` section, a pooled account that runs out moves its task to another member of the same pool on the same model (tier 2), never to another provider or model.

Account pools are absent unless you define `[account_pools.NAME]` in the machine config, and you must set `terms_acknowledged` after checking that pooling complies with the provider's terms. An account `usage_cap` is an operator limit: no new turn starts on an account past its cap, **but no shipped harness reports account usage** (Claude Code, Codex, Qwen Code and opencode do not expose it; live gate unverified), and tier 1, the only other measurement, is dormant. A cap therefore cannot be enforced today: without `allow_unknown_usage` it blocks its account for good (with resilience off the task waits in `Waiting(Quota)` forever); with `allow_unknown_usage = true` it is never enforced. The daemon logs a warning at startup for each capped binding, and `rookery routes health` marks the cap unenforceable. A workspace manifest can only tighten limits, never loosen them or raise a cap.

**Partial `[resilience]` sections in a manifest.** A manifest `[projects.NAME.resilience]` section that is present takes serde defaults for every field it omits, including `enabled = false`. It does not inherit the machine's values. A manifest section must restate `enabled` and any non-default machine values, or resilience is switched off for that project.

**Tier 1 is dormant.** In-session account switching through the loopback account proxy (tier 1) applies only to harnesses marked proxy-compatible. Every harness is currently `ProxyCompat::Unverified`, so tier 1 does nothing. Route switching (tiers 2 and 3) is the active path: a task moves at its checkpoint to another pooled account's route with a new session. See [the account proxy contract](docs/contracts/account-proxy.md) for the Step 0 findings and the live verification checklist, and [the resilience contract](docs/contracts/resilience.md).

Inspect and steer with `rookery routes health`, `rookery recovery ...`, `rookery pools show`, `rookery usage RUN_ID --by ...` and `rookery task resume`. Live gates (a real provider quota, two accounts of one provider, the proxy against a real API) are unverified: see [verification results](docs/verification-report.md).

See [installation and rollback](docs/installation.md), [operator API](docs/contracts/operator-api.md) and [verification results and limitations](docs/verification-report.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT), at your option. Unless you explicitly state otherwise, any contribution you intentionally submit for inclusion in this project, as defined in the Apache-2.0 license, is dual licensed as above, without any additional terms or conditions.
