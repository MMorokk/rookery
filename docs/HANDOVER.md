# Handover — rookery (2026-12-20)

## What this is

`rookery` (formerly called `swarmctl` in the spec) is a portable Rust AI-agent
orchestration daemon. The binding spec is `docs/development-plan.md`. It is
broken into 11 dispatchable tasks in `docs/swarm-tasks.md`, which also holds
the **Global Constraints** that bind every task. Read that file first.

## Current state

The core, store, adapters, runtime, daemon, CLI and both dashboard clients are integrated on the local `rookery` branch. Nothing has
been pushed. Use this branch for the next wave. The task worktrees are
historical snapshots and do not include all integration fixes.

| Work | Commit on task branch | Integration notes |
| --- | --- | --- |
| SQLite store | 43b1243 | Embedded migrations, WAL recovery, durable messages, reservations, approvals and online backup. See ADR 0014. |
| Routing | bea6c2c | See docs/contracts/routing.md. Integration commit 4007149 adds dispatch-time accounting. |
| Planning and authorization | 87b741a | Revalidate exact revision approvals and scope at dispatch and after restart. |
| Runtime | 19f2894 | Linux procfs and process groups. See docs/contracts/runtime.md and ADR 0011. |
| Adapters | e4ace51 | Five fake harnesses. See docs/contracts/adapters.md for protocol and verification limits. |

## Integration invariants

- Use Router::ceiling and Router::quota_window with SqliteStore::reserve_route.
  Record observed usage before settling estimates. Stop on unreconciled overrun.
- Read task and message events from the store. Avoid duplicating events that
  the store already writes in the same transaction as the state change.
- The daemon must enforce the project, profile, model, review, approval,
  operator identity, network and local-only checks at dispatch. Never infer
  permission from plan output. Load scopes from trusted local storage.
- Provision the per-worker broker with Manager::bind_broker and serve the
  authenticated protocol. Verify guest paths and network policy independently.
- All five adapters currently report automatic=false for identity. Require
  attended verification. Codex per-turn usage is unknown. Live provider,
  multi-account, OCI, VM and cross-runtime networking gates are unverified.
  Do not assume Linux process supervision works on other platforms.

## Environment

- Everything runs through the nix dev shell: `nix-shell --run '<cmd>'` from
  the repo or worktree root (`shell.nix`, `allowUnfree = true`).
- Provides cargo/rustc 1.99, clippy, rustfmt, sqlite, node 24, python 3.14,
  git, tmux, and the agent CLIs: codex 0.174.0, agy 1.5.21 (Antigravity),
  qwen 0.28.7, opencode 2.5.0, ollama 0.40.21.
- `gemini-cli` was removed because it's deprecated in nixpkgs in favor of `agy`.
- Logins: **codex (ChatGPT) and agy are logged in** by the user. Claude Code
  is on the host. One account per provider, so the "two accounts same
  provider" gate can't be verified.
- Ollama runs at `localhost:11434`. **`qwen3.5:4b` emits correct tool
  calls** (verified). Use it for local live gates; fall back to `qwen3.5:9b`
  if 4b is too weak.
- 13 GB RAM. With several agents building in parallel, use
  `CARGO_BUILD_JOBS=2` and one cargo command at a time per agent.

## Finished: Task 1, foundation (commits `39c34e9..7f431f3`)

- **Gate:** `cargo fmt --all --check` OK; `cargo clippy --workspace
  --all-targets -- -D warnings` clean; `cargo test --workspace --locked`
  104 passed.
- **Reviews:** one full Opus review plus two fix rounds; final re-review
  approved with 0 open findings.

Contents:
- Cargo workspace with seven crates: `rookery-cli` (binary `rookery`),
  `rookery-core`, `rookery-store`, `rookery-adapters`, `rookery-runtime`,
  `rookery-server`, `rookery-tui`. At this checkpoint the non-core crates were placeholders.
- `rookery-core`:
  - Typed IDs and domain types.
  - State machines with typed transition errors.
  - Traits `Store`, `ProviderAdapter`, `RuntimeManager` and `Clock`
    (async-trait, object-safe).
  - Versioned TOML config: workspace manifest plus trusted machine config,
    with a validator and fail-closed `authorize`.
  - `PolicyEngine`, shared with `authorize` via `config/access.rs`.
  - Operator and worker API DTOs.
  - Redaction helper with canary tests.
  - Error types and exit codes.
  - Canonical plan digests.
  - Constants `APP_NAME = "rookery"` and `ENV_PREFIX = "ROOKERY_"`.
- Example configs and presets: `config/*.example.toml`,
  `config/dependencies.lock.toml` (tool pins), and presets in `swarms/`.
- Docs: `AGENTS.md`, ADRs `docs/decisions/0001`–`0008`, and
  `docs/contracts/{core-contracts,operator-api,worker-api}.md`.
- `.github/workflows/ci.yml`, never run on GitHub.

**Contract map:** `docs/handover/task-1-report.md` is the implementer's
report. Its contract map and appended fix reports describe the public API
later tasks build on. Read the code too; the fix rounds changed some
signatures.

## Decisions already made (keep them)

- Product name is **rookery**: binary `rookery`, crates `rookery-*`, dirs
  `~/.config/rookery` and `~/.local/state/rookery`, env prefix `ROOKERY_`.
- `ProviderKind` is claude / codex / google / local. Qwen Code and OpenCode
  are *harnesses* on the local provider (ADR 0004).
- Adapters do **not** supervise processes. They build a `CommandSpec`, and
  `RuntimeManager` spawns it and hands back a stdio handle (ADR 0008).
- Rules Task 2 (store) must implement:
  - Message dedup keyed on (run, sender, idempotency key); the same key with
    different content returns `Conflict`.
  - A requeued message gets a fresh, higher sequence number.
  - Local inference slots are counted per local model across **all** runs.
  - `BudgetLimits::admits` is the reference rule: USD-only spend.
- Workers can only send `PeerMessageKind` (direct / question / answer). The
  operator and system kinds can't be forged by a worker.
- A route counts as local only if `route_is_local` says so, and that is the
  same predicate the policy engine uses. The router must use it.
- Tasks 2–6 and 7–10 may run in parallel worktrees. Each task owns its crate.
  Edits to `rookery-core` after Task 1 must be additive only.

## Findings from the original Task 1 review

- Binding's `allowed_projects` for a profile's default local model is never
  checked. Fix when wiring the policy in Task 7.
- `PolicyEngine::check_provider` is still public; callers should use
  `check_route`.
- Redaction over-masks and under-masks in places.
- The integrated operator API now constructs a restricted team for single-profile requests.
- Two possible sources of truth for profiles.
- `Ack::default()` contradicts its doc comment.
- Omitted manifest fields take defaults instead of the machine's values.
- CI's rustup channel 1.99 is untested on GitHub runners.

Full text of the deferred findings is in `docs/handover/ledger.md` and
`docs/handover/task-1-rereview-1.md`.

## What's next

The daemon and CLI are integrated in the root checkout. Use the root branch for new work. See [getting started](../README.md) for the disposable fixture, and [verification results](verification-report.md) for coverage and remaining work. Keep Cargo commands serialized and run all three workspace checks before committing.

Live-test rules (spec section 8):
- Real accounts only for tiny, authorized checks.
- Never change login state.
- Mark any gate that wasn't actually run as unverified. Never claim it passed.

## Files

- `docs/development-plan.md`: the spec.
- `docs/swarm-tasks.md`: the task breakdown and Global Constraints.
- `docs/handover/ledger.md`: the full decision and review log.
- `docs/handover/task-1-report.md`: the Task 1 report and contract map.
- `docs/handover/task-1-rereview-1.md`: the last detailed review.
- `.superpowers/sdd/swarm-tasks/`: gitignored scratch. Per-task briefs
  (`task-N-brief.md`) with the Global Constraints prepended, plus review
  diffs.

## Session handover (2026-12-20)

### Integrated state

The working tree was clean after commit `abe8359` (`Connect daemon scheduling, planning and worker APIs to the CLI and dashboards`). No changes were pushed. The commit integrates Tasks 1–11, including the daemon/worker/operator APIs, CLI, Ratatui terminal client, React dashboard, acceptance fixture, CI and Linux release packaging. Task 11 also adds two additive `rookery-core` changes: a durable task-result submission event carrying the submitted commit and a `Debate::questions()` accessor used to keep operator clarification IDs aligned with debate state.

### Verification actually completed

- `nix-shell --run 'cargo fmt --all --check'` passed.
- `nix-shell --run 'cargo clippy --workspace --all-targets -- -D warnings'` passed.
- `nix-shell --run 'cargo test --workspace --locked'` passed, 195 tests. Two opt-in live tests are ignored by default.
- Dashboard build and Vitest passed, 19 tests. Embedded dashboard API tests passed, 7 tests.
- Disposable CLI/daemon and browser smoke checks passed, including one-time browser bootstrap, authenticated status, and rejection of bootstrap-code replay.
- The stdio MCP handshake test passed.
- The opt-in installed-version probe passed for Claude Code, Codex, Antigravity, Qwen Code, and OpenCode.
- The opt-in Qwen Code turn against local Ollama (`qwen3.5:4b`) passed with `LOCAL_OK`. It did not test tool use or block public egress.

The full commands, evidence and caveats are in `docs/verification-report.md`.

### Follow-up work

Do not treat the repository as production-release verified. GitHub CI/release jobs and a production release build were not run. Live multi-provider collaboration, two accounts for one provider, OCI/VM isolation, cross-runtime networking, independent review of a deliberately defective commit, and guest cancellation remain unverified. Dependency installation reports reviewed commands for the operator and does not run them automatically.

The old “Findings from the original Task 1 review” section below is historical. Check each item against current code before taking it on. In particular, single-profile run authorization has since been wired through a restricted synthesized team. Start any follow-up from the root `rookery` checkout and re-run the required checks before committing. Never push from the agent.
