# Handover — rookery (2026-12-20)

## What this is

`rookery` (formerly called `swarmctl` in the spec) is a portable Rust AI-agent
orchestration daemon. The binding spec is `docs/development-plan.md`. It is
broken into 11 dispatchable tasks in `docs/swarm-tasks.md`, which also holds
the **Global Constraints** that bind every task. Read that file first.

## Current state

Tasks 1–11 are integrated on the local `rookery` branch, at commit `abe8359`
(`Connect daemon scheduling, planning and worker APIs to the CLI and
dashboards`). This includes the core, store, adapters, runtime, the
daemon/worker/operator APIs, CLI, Ratatui terminal client, React dashboard,
acceptance fixture, CI and Linux release packaging. Nothing has been pushed.
`main` holds only the pre-integration history; all new work starts from the
`rookery` branch in the root checkout.

Task 11 also made two additive `rookery-core` changes: a durable task-result
submission event carrying the submitted commit, and a `Debate::questions()`
accessor that keeps operator clarification IDs aligned with debate state.

| Task | Work | Delivered by | Notes |
| --- | --- | --- | --- |
| 1 | Foundation | `39c34e9..7f431f3` | Historical summary below. |
| 2 | SQLite store | `43b1243` | Embedded migrations, WAL recovery, durable messages, reservations, approvals and online backup. See ADR 0014. |
| 3 | Routing | `bea6c2c` | See docs/contracts/routing.md. Integration commit `4007149` adds dispatch-time accounting. |
| 4 | Planning and authorization | `87b741a` | Revalidates exact revision approvals and scope at dispatch and after restart. See docs/contracts/planning-and-scope.md. |
| 5 | Runtime | `19f2894` | Linux procfs and process groups. See docs/contracts/runtime.md and ADR 0011. |
| 6 | Adapters | `e4ace51`, `ef25e4a` | Five fake harnesses. See docs/contracts/adapters.md for protocol and verification limits. |
| 7 | Daemon, APIs, MCP, scheduler | `abe8359` | No standalone task commit; integrated directly. See ADR 0015. |
| 8 | CLI | `abe8359` | No standalone task commit; integrated directly. |
| 9 | Terminal dashboard | `695d6db`, `a607ee2` | `a607ee2` connects it to the loopback operator API. |
| 10 | Web dashboard | `e67bac4` | See docs/contracts/dashboard-embedding.md. |
| 11 | Integration, packaging, verification | `242a8cb`, `1b10d8c`, `abe8359` | See docs/verification-report.md. |

### Task worktrees

`.worktrees/task2` … `.worktrees/task11` are historical snapshots. They lack
integration fixes; don't build on them. Before pruning:

- `task7` and `task8` hold **uncommitted** server and CLI drafts. The
  integrated versions in `abe8359` differ from them, so compare before
  discarding anything.
- The `task-7` branch has two commits not on `rookery` (`9966eba`, `fbf5215`).
  They have the same titles as the integrated `87b741a` and `e67bac4`, but the
  content differs.

### Verification actually completed (2026-12-20)

- `nix-shell --run 'cargo fmt --all --check'` passed.
- `nix-shell --run 'cargo clippy --workspace --all-targets -- -D warnings'` passed.
- `nix-shell --run 'cargo test --workspace --locked'` passed, 195 tests. Two
  opt-in live tests are ignored by default.
- Dashboard build and Vitest passed, 19 tests. Embedded dashboard API tests
  passed, 7 tests.
- Disposable CLI/daemon and browser smoke checks passed, including one-time
  browser bootstrap, authenticated status, and rejection of bootstrap-code
  replay.
- The stdio MCP handshake test passed.
- The opt-in installed-version probe passed for Claude Code, Codex,
  Antigravity, Qwen Code, and OpenCode.
- The opt-in Qwen Code turn against local Ollama (`qwen3.5:4b`) passed with
  `LOCAL_OK`. It did not test tool use or block public egress.

The full commands, evidence and caveats are in `docs/verification-report.md`.

### Resilience and account pooling (branch `resilience`, Tasks 1-13)

The resilience plan (`docs/superpowers/plans/2026-12-20-resilience-and-account-pooling.md`; spec
`docs/computer-use-and-resilience-plan.md`) is implemented on the `resilience`
branch, not yet merged and never pushed. Typed incidents feed a persisted
health registry; a fenced recovery transaction (drain, checkpoint, reserve,
restore) replaces the old "pause the account" branch; lead and reviewer
replacement, usage settlement, efficiency profiles and the criteria ledger
build on it. See ADR 0016 and 0017, `docs/contracts/resilience.md` and
`docs/contracts/account-proxy.md`.

- `resilience.enabled` defaults to false. With it off, quota and pause
  routing is unchanged (a failed route pauses its task, nothing falls back),
  but these default-path behaviours did change (see the README):
  - checkpoint stop hands every live writer over through the fenced recovery
    transaction and resumes it on `rookery resume`; a credential-shaped or
    over-cap checkpoint quarantines the task, with the operator exits
    `recovery resume --continue-in-place` and `--discard-work` (R28, ADR 0018);
  - High and Critical tasks get an automatic independent review (R37);
  - metered turns without a reported cost are charged an estimated spend, and
    spend over the API limit rejects metered routes (R31, R33);
  - a `usage_cap` blocks its account while usage is unknown, which it always
    is with the shipped adapters (or is never enforced with
    `allow_unknown_usage`); a startup warning names each such binding;
  - a configured pool rotates within the pool on the same model (tier 2, R21).
  Account pools exist only when defined in trusted machine config.
- **Tier 1 is dormant.** Every harness is `ProxyCompat::Unverified`, so
  in-session switching through the loopback account proxy never engages.
  Route switching (tiers 2 and 3) is the active path. The Step 0 findings and
  the attended live checklist are in `docs/contracts/account-proxy.md`.
- **Carry 1.** A partial `[resilience]` section in a manifest takes serde
  defaults (`enabled = false`), not the machine's values. It must restate
  `enabled` and any non-default machine values. Documented in the README and
  `config/machine.example.toml`; the behaviour itself is unchanged.
- Verification status is in `docs/verification-report.md` ("Resilience and
  account pooling"). Live gates are unverified: no live request was
  authorized, there is one account per provider, and no harness is verified for
  the proxy. `rf10_long_run_restart_restore` was added in Task 13.
- Known load-sensitive tests (fail once under a full parallel run, pass alone):
  see the gate record in the verification report.

### Not verified

Do not treat the repository as production-release verified. These were not
run: GitHub CI and release jobs, a production release build, live
multi-provider collaboration, two accounts for one provider, OCI/VM
isolation, cross-runtime networking, independent review of a deliberately
defective commit, and guest cancellation. Dependency installation reports
reviewed commands to the operator; it does not run them automatically.

## What's next

Start new work from the root `rookery` checkout. See
[getting started](../README.md) for the disposable fixture and
[verification results](verification-report.md) for coverage and remaining
work. Keep Cargo commands serialized and run all three workspace checks before
committing. Never push from an agent.

Live-test rules (spec section 8):
- Real accounts only for tiny, authorized checks.
- Never change login state.
- Mark any gate that wasn't actually run as unverified. Never claim it passed.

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
  the repo root (`shell.nix`, `allowUnfree = true`).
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
- 13 GB RAM. AGENTS.md caps `CARGO_BUILD_JOBS` at 6. Use 3 for a single
  agent (as in the verification run) and 2 when several agents build in
  parallel, with one cargo command at a time per agent.

## Decisions already made (keep them)

- Product name is **rookery**: binary `rookery`, crates `rookery-*`, dirs
  `~/.config/rookery` and `~/.local/state/rookery`, env prefix `ROOKERY_`.
- `ProviderKind` is claude / codex / google / local. Qwen Code and OpenCode
  are *harnesses* on the local provider (ADR 0004).
- Adapters do **not** supervise processes. They build a `CommandSpec`, and
  `RuntimeManager` spawns it and hands back a stdio handle (ADR 0008).
- Store rules:
  - Message dedup keyed on (run, sender, idempotency key); the same key with
    different content returns `Conflict`.
  - A requeued message gets a fresh, higher sequence number.
  - Local inference slots are counted per local model across **all** runs.
  - `BudgetLimits::admits` is the reference rule: USD-only spend.
- Workers can only send `PeerMessageKind` (direct / question / answer). The
  operator and system kinds can't be forged by a worker.
- A route counts as local only if `route_is_local` says so, and that is the
  same predicate the policy engine uses. The router must use it.
- Edits to `rookery-core` must be additive only (see AGENTS.md).

## Open findings from the Task 1 review

These come from the original Task 1 review. Check each against current code
before taking it on.

| Finding | Status (2026-12-20) |
| --- | --- |
| Binding's `allowed_projects` for a profile's default local model is never checked | Not rechecked |
| `PolicyEngine::check_provider` is still public; callers should use `check_route` | Open: still `pub` at `crates/rookery-core/src/policy.rs:156` |
| Redaction over-masks and under-masks in places | Not rechecked |
| Two possible sources of truth for profiles | Not rechecked |
| `Ack::default()` contradicts its "Always true" doc comment | Open: `Ack` still derives `Default` (so `ok: false`) at `crates/rookery-core/src/api/mod.rs:55` |
| Omitted manifest fields take defaults instead of the machine's values | Not rechecked |
| CI's rustup channel 1.99 is untested on GitHub runners | Open: CI has not run |
| Single-profile run authorization | Resolved: the operator API builds a restricted synthesized team for single-profile requests |

Full text of the deferred findings is in `docs/handover/ledger.md` and
`docs/handover/task-1-rereview-1.md`.

## History: Task 1, foundation (commits `39c34e9..7f431f3`)

At that checkpoint the gate passed with 104 tests, after one full Opus review,
two fix rounds and a final re-review with 0 open findings. It delivered:

- Cargo workspace with seven crates: `rookery-cli` (binary `rookery`),
  `rookery-core`, `rookery-store`, `rookery-adapters`, `rookery-runtime`,
  `rookery-server`, `rookery-tui`. The non-core crates were placeholders then.
- `rookery-core`: typed IDs and domain types; state machines with typed
  transition errors; traits `Store`, `ProviderAdapter`, `RuntimeManager` and
  `Clock` (async-trait, object-safe); versioned TOML config (workspace
  manifest plus trusted machine config) with a validator and fail-closed
  `authorize`; `PolicyEngine`, shared with `authorize` via
  `config/access.rs`; operator and worker API DTOs; redaction helper with
  canary tests; error types and exit codes; canonical plan digests; constants
  `APP_NAME = "rookery"` and `ENV_PREFIX = "ROOKERY_"`.
- Example configs and presets: `config/*.example.toml`,
  `config/dependencies.lock.toml` (tool pins), and presets in `swarms/`.
- Docs: `AGENTS.md`, ADRs `docs/decisions/0001`–`0008`, and
  `docs/contracts/{core-contracts,operator-api,worker-api}.md`.
- `.github/workflows/ci.yml`, never run on GitHub.

`docs/handover/task-1-report.md` is the implementer's report; its contract map
describes the public API later tasks built on. The fix rounds and later
integration changed some signatures, so read the code too.

## Files

- `docs/development-plan.md`: the spec.
- `docs/swarm-tasks.md`: the task breakdown and Global Constraints.
- `docs/verification-report.md`: integrated verification evidence.
- `docs/contracts/`, `docs/decisions/`: accepted interfaces and ADRs.
- `docs/handover/ledger.md`: the full decision and review log.
- `docs/handover/task-1-report.md`: the Task 1 report and contract map.
- `docs/handover/task-1-rereview-1.md`: the last detailed Task 1 review.
- `.superpowers/sdd/swarm-tasks/`: gitignored scratch. Per-task briefs
  (`task-N-brief.md`) with the Global Constraints prepended, plus review
  diffs.
