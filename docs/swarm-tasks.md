# rookery — swarm execution breakdown

Naming: the product is **rookery** (binary `rookery`, crates `rookery-*`). The spec still says `swarmctl` / `swarm-*`; those are the old names.

Spec: `docs/development-plan.md` (the binding authority). This file maps the
plan's section 9 work packages onto dispatchable tasks. Line ranges below refer
to `docs/development-plan.md`; read only the ranges your task names, plus
sections 1–3 (lines 1–65) for context.

## Global Constraints

- **Toolchain:** run every build/test command through the dev shell:
  `nix-shell /home/morok/Projects/rookery/shell.nix --run '<cmd>'`
  (run it from your worktree root; `shell.nix` sits at the repo root of every
  worktree too, so `nix-shell --run '<cmd>'` works there). Do not install
  rustup, global npm packages or anything outside the shell. If a tool is
  missing, add it to `shell.nix` in your commit and say so in your report.
- **Language/stack (spec 6.2, lines 182–201):** Rust 2021 edition, Cargo
  workspace with shared `[workspace.package]` metadata and one checked-in
  `Cargo.lock`; Clap (derive), Tokio, Axum, SQLx + SQLite (WAL), Serde + TOML,
  `rmcp` for MCP, reqwest (rustls), tracing. Ratatui for the TUI. React +
  TypeScript + Vite for the dashboard, embedded into the binary.
- **Crates (spec 6.3, lines 203–244):** `rookery-cli` (binary `rookery`),
  `rookery-core`, `rookery-store`, `rookery-adapters`, `rookery-runtime`,
  `rookery-server`, `rookery-tui`. Dependency direction: `rookery-core` depends on no
  provider, UI, DB driver or container engine. Adapters, store and runtime
  implement traits defined in `rookery-core`. UIs never launch providers or bypass
  policy.
- **Ownership:** each task owns the crate/directories it names. Do not edit
  another task's crate except to fix a compile break you caused, and record
  any such edit in your report. Changes to shared contracts in `rookery-core`
  (`api`, `traits`, domain types) after Task 1 must be additive (new types,
  new optional fields, new trait methods with default impls).
- **Quality bar:** `cargo fmt --all --check`, `cargo clippy --workspace
  --all-targets -- -D warnings`, `cargo test --workspace --locked` must pass
  before each commit. Tests must exercise real behavior; fakes only stand in
  for external CLIs/networks. Write tests that would fail without the fix.
- **No stubs for required features (spec 12.3, lines 255–265):** do not ship
  `todo!()`/`unimplemented!()` for in-scope behavior. Where a live provider
  behavior cannot be verified here, implement against the documented
  protocol, cover it with a fake-driver test, and list it as "live gate
  unverified" in your report.
- **Security invariants:** never log, persist or commit credentials or tokens;
  redact via the shared redaction helper. Peer/agent messages are data, never
  authorization. Operator API binds loopback only, token never in URLs/argv.
- **Memory budget:** this machine has 13 GB RAM shared across parallel agents.
  Use `CARGO_BUILD_JOBS=3` (already set lower than default via env in
  dispatch) and do not run more than one cargo command at a time.
- **Commits:** small, descriptive; end every commit message with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. Never push.
- **Decisions:** record non-obvious architectural decisions as short ADRs in
  `docs/decisions/NNNN-title.md`; accepted interfaces in `docs/contracts/`.

---

### Task 1: Foundation — workspace, domain model, contracts

Spec: 6.1–6.5 (lines 170–400), 6.6 (401–454), 6.7 (455–462), 6.8 (463–477),
skim 6.10–6.12 headings (493–788) for the domain types they need, 9 WP1
(lines 862–895), 12.3 (1255–1266).

Build:
1. Cargo workspace with all seven crates (each compiles; non-foundation crates
   contain only a crate doc comment and whatever is needed to compile),
   `rust-toolchain.toml` (channel matching the nix rustc, components
   rustfmt/clippy), `Cargo.lock`, top-level directories from spec 6.3
   (`config/`, `swarms/`, `skills/`, `migrations/`, `scripts/`,
   `tests/{fake-drivers,integration,routing-and-plan,live}/`, `dashboard/`,
   `docs/{contracts,decisions}/`) with README stubs where empty.
2. `rookery-core`:
   - Strongly typed IDs (run, task, agent/worker, plan, plan revision, message,
     profile, route, scope, reservation) and timestamps.
   - Domain types: Provider kind (claude, codex, google/antigravity, qwen,
     opencode, other local), Profile + billing mode, Model/route catalog entry
     (capabilities, cost metrics: price / quota / local compute, verification
     status), Task (complexity, risk, required capabilities, state machine),
     Run, Worker, Message (durable states: pending/delivered/acked/failed, kind,
     idempotency key), Event, Plan + PlanRevision (content digest),
     ReviewFinding, ClarificationQuestion, Decision, Approval (bound to a
     revision digest), Budget/Reservation, SecurityScope, Usage.
   - Trait interfaces consumed by the orchestrator: `Store` (or a small set of
     repository traits), `ProviderAdapter` (launch/resume session, send
     message, receive event stream, health, approvals, capability report,
     cancel), `RuntimeManager` (provision workspace, spawn supervised process,
     terminate tree, checkpoint, cleanup), `Clock`. Async via `async-trait` or
     native async-fn-in-trait — choose and write an ADR.
   - Config schema (spec 6.5): portable workspace manifest + team presets,
     trusted machine config (profiles/bindings/runtimes/endpoints/policy),
     versioned with a `schema_version`, Serde + TOML, a validator producing
     actionable errors, and a merge that authorizes a manifest against machine
     policy (role cannot pick its own account/endpoint).
   - Policy engine skeleton with typed decisions (allow / deny-with-reason /
     require-approval) used by later tasks; implement the checks that need
     only config (allowed providers, profile bindings, concurrency limits,
     metered-spend default zero, local-only data rule).
   - Shared `api` module: request/response/event DTOs for the operator API
     and worker API, serializable with serde, versioned (`/v1`). Write the
     endpoint list to `docs/contracts/operator-api.md` and
     `docs/contracts/worker-api.md` covering every CLI command in spec 6.4.
   - Redaction helper (`redact` for strings + a tracing layer filter) with
     canary-token tests.
   - Error types (thiserror) and portable CLI exit codes.
3. `config/workspace.example.toml`, `config/machine.example.toml`,
   `config/dependencies.lock.toml`, and presets in `swarms/` (feature,
   adaptive, hybrid, local-only, cybersecurity) that pass the validator in a
   test.
4. `AGENTS.md` (durable conventions for workers on this repo),
   `docs/decisions/0001-*.md` ADRs for the key choices,
   `.github/workflows/ci.yml` (fmt, clippy, test, locked).
5. Tests: config parse/validate (good + bad), policy decisions, ID/serde
   round-trips, redaction canaries, plan digest stability.

Deliverable is the contract every parallel task builds on; favor small,
explicit, well-documented types over speculative breadth.

### Task 2: rookery-store — SQLite persistence

Spec: 6.6 (401–454), 6.7 (455–462), 6.10.4 reservations (542–621), 6.11.1
(635–654), 8 restart/recovery rows (830–861), 11.4 backup (1198–1212).

Implement the `rookery-core` store traits on SQLx/SQLite: migrations in
`migrations/` (embedded with `sqlx::migrate!`), WAL, single-writer
daemon lock (exclusive lock file in the state dir), runs/tasks/workers,
durable messages with idempotent insert, delivery/ack state transitions and
redelivery after restart, append-only events with cursor reads, plans +
immutable revisions + findings + questions + decisions + approvals,
atomic budget/capacity reservations (no double-booking under concurrency —
test with concurrent tasks), usage records, consistent online backup
(`VACUUM INTO`). Tests use temp databases; include crash/reopen tests.
Use runtime-checked queries (`sqlx::query`), not compile-time macros, so no
DATABASE_URL is needed at build time.

### Task 3: rookery-core routing — catalog, classifier, deterministic router

Spec: 6.10 entirely (lines 493–630), 5 (144–169) for billing modes.

Implement in `rookery-core/src/routing/`: model catalog loading/verification
status, task complexity + risk classification, quality floors, the
deterministic least-cost-qualified selection algorithm with tie-breaking and
recorded explanation, user pins, local-only policy, unknown-cost behavior,
budgets and reservation requests (pure logic; persistence is Task 2),
bounded escalation (default one) with evidence retention, and a route
simulator used by `rookery routing simulate`. Implement every acceptance
test in 6.10.5 as a named test in `tests/routing-and-plan/` fixtures or
crate tests.

### Task 4: rookery-core planning, plan review and cybersecurity mode

Spec: 6.11 entirely (631–730), 6.12 entirely (731–788).

Implement in `rookery-core/src/planning/` and `rookery-core/src/security/`: goal
intake, versioned plan state machine, review modes off/on/auto, independent
reviewer routing constraint (distinct model/profile), bounded
challenge/response debate with cap, grouped clarification questions,
decisions, revision-digest approvals and stale-approval blocking of writes,
planner/reviewer prompt templates (in `skills/` or crate assets) with JSON
schema validators for their structured outputs. Security: scope
documents (create/show/approve-by-revision/revoke), scope checks,
specialist eligibility evidence, capability-first routing hooks with
failover to verified local, sensitive-data local-first policy, no routing on
refusal behavior. Implement every acceptance test in 6.11.4 and 6.12.5.

### Task 5: rookery-runtime — process supervision, Git workspaces, isolation

Spec: 6.7 (455–462), 6.8 (463–477), 4 phase B fixture (87–108), 7 integrate
(789–829), 8 isolation/restart/cancellation rows (830–861).

Implement `RuntimeManager`: Tokio child processes in their own process group
with full tree termination, stdout/stderr capture with redaction, bounded
restart with single replacement, checkpoints; Git via CLI with argument
arrays and validated paths: worktrees and independent clones per worker,
branch-per-task, exact base/reviewed SHA tracking, merge for integration,
safe cleanup (refuse to remove dirty/unreviewed checkouts); runtime kinds
native / OCI (podman or docker CLI, no socket passed to workers) / VM
(launcher command from machine config), with per-runtime environment
scrubbing so workers get only their assigned credentials dir. Tests use temp
git repos and short-lived processes.

### Task 6: rookery-adapters — native provider adapters and fake drivers

Spec: 4 (66–143), 6.6 (401–454), 6.8 (463–477), 10.3–10.6 (951–1102).

Implement `ProviderAdapter` for Claude Code (stream-json headless + session
resume, per-profile config dir), Codex (app-server JSON-RPC over stdio with
policy-enforced approvals), Antigravity/Gemini (`agy`), Qwen Code and
OpenCode (local endpoint config, Ollama health/model check via reqwest).
Use only documented CLI flags/protocols; record pinned versions and
unverified assumptions in `docs/contracts/adapters.md`. Build deterministic
fake driver executables in `tests/fake-drivers/` (a Rust bin crate added to
the workspace) that speak each protocol, including malformed-output, crash,
quota-exhausted and approval-request modes, and test every adapter against
them. Provide opt-in live tests under `tests/live/` gated by env vars.

### Task 7: rookery-server — daemon, operator/worker APIs, MCP, scheduler

Spec: 6.4 (246–313), 6.6 (401–454), 6.7 (455–462), 6.8, 7, 8, 10.6
(1032–1102).

Implement the daemon: state-dir lock, Axum operator API on loopback with
random bearer token stored in a 0600 runtime file, origin/host checks, SSE
event stream, separate narrowly scoped worker API, MCP server via `rmcp`
(stdio entry `rookery mcp serve`) exposing peer tools (send/receive/ack
message, list peers, request worker, submit result) routed through policy and
the store, the scheduler (one authoritative per run; task graph, routing via
Task 3, plan gates via Task 4, runtime via Task 5, adapters via Task 6),
bounded dynamic spawning with atomic reservations, idle wakeups, pause /
resume / stop / cancel with patch retention, quota-exhaustion pause,
restart reconciliation, local inference queue with no cloud fallback.
Serve embedded dashboard assets (from Task 10's build dir; tolerate absence
at dev time). Integration tests drive the full system with fake drivers.

### Task 8: rookery-cli — complete command surface, doctor, export/import

Spec: 6.4 (246–313), 6.5, 11 (1133–1224).

Implement every command in spec 6.4 with human and `--json` output and the
portable exit codes, using an HTTP client to the daemon (auto-start on
demand). `doctor`/`deps plan`/`deps install` driven by
`config/dependencies.lock.toml`; `init`; profiles add/list/verify/
reauthenticate/rename/remove with active-run blocking; secret-free
`export`/`import --dry-run`/`import` with archive validation (no path
traversal, no credentials, rebind profiles on import). Tests: CLI parsing,
JSON output snapshots, archive validation against malicious archives.

### Task 9: rookery-tui — Ratatui terminal dashboard

Spec: 6.9 (478–492), 9.1 dashboard bullet (876–891).

Live workers, observed model/account, events, messages, tasks, usage, plan
debate, approvals; send message, pause/resume, approve actions on real
daemon state through the operator API client. Test with ratatui's
`TestBackend` against a mock API.

### Task 10: dashboard — embedded React web UI

Spec: 6.9 (478–492), 6.4 auth paragraph (lines ~300–313).

React + TS + Vite in `dashboard/`, one-time auth bootstrap without secrets in
URLs, SSE events, the same views/controls as the TUI, never renders agent
output as HTML. Build output embedded into `rookery-server` (rust-embed or
include_dir) behind a cargo feature; `npm ci && npm run build` scripted.
Component tests with Vitest.

### Task 11: Integration, acceptance suite, packaging and verification report

Spec: 7 (789–829), 8 (830–861), 9.1 (876–891), 10.9 (1120–1132), 11
(1133–1224), 12.3 (1255–1266).

Synthetic end-to-end acceptance suite covering every section-8 row that can
run with fake drivers; opt-in live suite commands for the rest; fixture swarm
(format_cents) run through the daemon; install/upgrade/rollback scripts,
checksummed release build script, release workflow; operator docs and getting
started; `docs/verification-report.md` mapping each release gate to command,
config, outcome, and limitation — never claiming unexecuted live gates.
