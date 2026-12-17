# Task 1 report — Foundation: workspace, domain model, contracts

Status: DONE_WITH_CONCERNS (concerns are design notes for later tasks, not failures)

## Commits (branch `swarmctl`, not pushed)
- `b39f7f4` Add Cargo workspace, swarm-core contracts and swarmctl skeleton
- `c2f4c65` Rename crates and binary to rookery; reject profile-less fixed roles
- `2d9d15f` Add ADRs, API contracts, AGENTS.md, CI workflow and directory stubs

The lead's `f5b229b` renamed the product mid-task (binary `rookery`, crates
`rookery-*`). I applied that rename to everything I created (`c2f4c65`); ADR
0001 records it. `swarms/` keeps its spec name.

## What was implemented
1. **Workspace**: 7 crates (`rookery-{cli,core,store,adapters,runtime,server,tui}`),
   `[workspace.package]`, `[workspace.dependencies]`, `[workspace.lints]`,
   `rust-toolchain.toml` (channel 1.99, rustfmt + clippy), and a checked-in
   `Cargo.lock`. Versions for later tasks' crates (axum 0.8.9, sqlx 0.9.1,
   rmcp 3.15.0, reqwest 0.13.5, ratatui 0.30.2, clap 4.6.10, rust-embed,
   tower, tower-http, tempfile, assert_cmd, anyhow, futures, crossterm) are
   declared in the root with no features. Tasks add features in their own
   `Cargo.toml`, so the root rarely needs editing. Non-core crates are
   doc-comment stubs that depend on `rookery-core`. `rookery-cli` builds the
   `rookery` binary (`--version`, `--help`, `--json`).
2. **rookery-core**: IDs, timestamps, digests, domain, config, policy, traits,
   API DTOs, redaction and errors. See the contract map below.
3. **Config**: `config/{workspace,machine}.example.toml`,
   `config/dependencies.lock.toml` (claude 2.1.337, opencode 2.5.0, ollama
   0.40.21, git 2.56.1, podman 6.2.1 observed locally. codex, agy and qwen are
   unpinned because they are not installed here. All are `verified = false`).
   Presets `swarms/{feature,adaptive,hybrid,local-only,cybersecurity}.toml`.
   Every preset authorizes against the example machine config in a test.
4. **Docs**: `AGENTS.md`; ADRs 0001–0008 plus an index in `docs/decisions/`;
   `docs/contracts/{operator-api,worker-api,core-contracts}.md`;
   `.github/workflows/ci.yml` (fmt, clippy `--locked`, test `--locked`).
   README stubs in `skills/ migrations/ scripts/ dashboard/ tests/*`.

## Public contract map (`rookery_core`)
- `ids`
  - Generated IDs are UUIDv7 rendered as `prefix-uuid`. Parsing requires the
    prefix. `RunId`(run), `TaskId`(task), `WorkerId`(agent), `PlanId`(plan),
    `MessageId`(msg), `CorrelationId`(corr), `ScopeId`(scope),
    `ReservationId`(rsv), `FindingId`, `QuestionId`, `DecisionId`,
    `ApprovalId`, `WorkspaceId`(ws), `ProcessId`(proc), `ProviderRequestId`(preq).
  - Validated names: `ProfileName`, `RouteId`, `ProjectId`, `TeamName`,
    `RoleName`, `RuntimeLabel`, `AccountRef`, `LocalModelRef`, `TaskKey`
    (a plan-local task key).
  - Also: `RevisionNumber(u32)`, `SessionId`, `IdempotencyKey`, `CommitSha`.
- `timestamp::Timestamp`: UTC, millisecond precision, RFC 3339 serde.
  `unix_millis()` / `from_unix_millis()` for SQLite storage.
- `digest::{ContentDigest, canonical_json}`: `sha256:` over canonical JSON
  with sorted keys.
- `domain::*`
  - Provider and classification enums: `ProviderKind{claude,codex,google,local}`,
    `HarnessKind{claude-code,codex,antigravity,qwen-code,opencode}`,
    `BillingMode`, `DataPolicy`, `ModelCapability`, `QualityTier`,
    `ComplexityBand`, `RiskLevel`, `Actor{Operator,Daemon,Worker(id)}`.
  - `StateMachine` trait (`can_transition_to`, `transition`, `is_terminal`).
    It is implemented by `TaskState` (with `WaitReason`), `RunState`,
    `WorkerState`, `MessageState` and `PlanState`.
  - Records:
    - Runs and tasks: `Run`, `RunMode`, `Task`, `Worker`, `RoleKind`.
    - Messages and events: `Message`, `NewMessage`, `MessageKind`,
      `KnowledgeEntry`, `Event`, `NewEvent`, `EventKind`.
    - Plans and reviews: `Plan`, `PlanRevision` (with `compute_digest` and
      `verify_digest`), `PlanBasis`, `PlanContent`, `PlanTask`,
      `PlanReviewMode`, `ReviewFinding`, `FindingDisposition`,
      `ClarificationQuestion`, `Answer`, `Decision`, `CodeReview`.
    - Approvals and scopes: `Approval` (with
      `authorizes(&ContentDigest)`), `ApprovalSubject`, `SecurityScope`,
      `ScopeDocument`, `ScopeRef`.
    - Budget and usage: `Money` (integer micros with `Currency`),
      `Reservation`, `ReservationKind`, `BudgetLimits`, `UsageRecord`,
      `Provenance`.
    - Catalog and profiles: `RouteEntry`, `ModelSelector`, `CostInfo`,
      `RouteDecision`, `CandidateEvaluation`, `Profile`,
      `VerificationStatus`, `ObservedIdentity`.
- `config`
  - Files: `WorkspaceManifest` (with `from_toml_str`, `validate` and
    `merge_preset`), `MachineConfig` (with `from_toml_str`, `validate`,
    `route_entry(id, VerificationStatus)` and `route_provider`) and
    `DependencyLock`.
  - `authorize(&manifest, &machine, &project, &team) -> Result<EffectivePolicy, ConfigError>`.
    `EffectivePolicy` contains `limits`, `roles` (each a `ResolvedRole`
    holding a `RouteSelection::{Fixed{profile,route}, Auto{candidates}}`),
    `routing`, `plan_review`, `security` and `version` (a digest).
  - Errors: `ConfigError::{Parse, UnsupportedSchema, Invalid{issues: Vec<ConfigIssue{path,message}>}}`.
- `policy`
  - `PolicyEngine::new(&EffectivePolicy, &MachineConfig)` with these checks:
    `check_profile`, `check_provider`, `check_route`, `check_billing_mode`,
    `check_spawn(active)`, `check_spend(mode, estimate, reserved)`,
    `check_data_destination`, `check_operation(Push|Deploy|AutoEscalation)`
    and `check_run_mode(mode, has_scope)`.
  - Results are `PolicyDecision::{Allow, Deny(DenyReason{code: DenyCode, message}), RequireApproval{reason}}`
    and combine with `.and()`.
- `traits` (async-trait, object safe, `Send + Sync`)
  - `Clock`, with `SystemClock` and `ManualClock`.
  - `store`:
    - Repository traits: `RunStore`, `TaskStore`, `WorkerStore`,
      `MessageStore`, `EventStore`, `PlanStore`, `ApprovalStore`,
      `BudgetStore`, `ProfileStore`, `ScopeStore`, `KnowledgeStore`,
      `RuntimeRecordStore` and `StoreMaintenance`. `Store` combines them
      through a blanket impl.
    - Errors: `StoreError::{NotFound, Conflict, Transition, CapacityExceeded, Locked, Backend}`.
    - Supporting types: `ReservationRequest`, `ProcessRecord`, `RunFilter`.
    - All state changes are compare-and-set on the expected state. Message
      enqueue is idempotent on `(run, idempotency_key)`. `reserve` is atomic
      against `BudgetLimits`.
  - `adapter`:
    - `ProviderAdapter` methods: `harness`, `declared_capabilities`,
      `probe(&dyn ProcessLauncher, &Path)`,
      `verify_profile(&dyn ProcessLauncher, &WorkerAssignment)`,
      `start(LaunchRequest, Arc<dyn ProcessLauncher>) -> AgentSession{control: Arc<dyn SessionControl>, events: AdapterEventStream}`,
      and `discover_models`, which has a default impl.
    - `SessionControl` methods: `submit_turn`, `deliver_message ->
      DeliveryOutcome`, `respond_approval`, `health`, `cancel_turn`,
      `shutdown`.
    - Supporting types: `AdapterEvent` (non-exhaustive, including
      `Unknown{kind}`), `AdapterCapabilities`, and
      `FailureClass::permitted_action()`, which implements the spec 6.12.3
      table.
  - `runtime`:
    - `RuntimeManager` methods: `provision`, `spawn`, `wait`,
      `terminate_tree`, `reconcile(&ProcessIdentity) -> ProcessLiveness`,
      `checkpoint` and `cleanup(mode)`.
    - `ProcessLauncher` and `BoundLauncher` (a launcher bound to one
      workspace).
    - Types: `CommandSpec` (its `Debug` hides env values), `Workspace`,
      `WorkspaceRequest`, `SupervisedProcess` (with tokio `AsyncRead` and
      `AsyncWrite` pipes), `TerminationReport`.
- `api`
  - Constants: `API_VERSION="v1"`, `OPERATOR_PREFIX="/v1"`,
    `WORKER_PREFIX="/worker/v1"`. Also `ApiError{code,message,details}`,
    `Page`, `Ack`.
  - `operator::{paths, *}` has one DTO group per CLI command.
  - `worker::{paths, tools, *}` mirrors the MCP tools, including the strict
    reviewer schema `SubmitPlanReviewRequest`.
- `redact`: `redact(&str) -> Cow<str>`, `register_secret`,
  `unregister_secret` and `RedactingMakeWriter`, which wraps a tracing
  `MakeWriter`.
- `error`: `Error`, `ErrorCode` (with `http_status` and `exit_code`),
  `ExitCode` (0–10 and 130) and `InvalidTransition`.

## Tests
Command: `CARGO_BUILD_JOBS=6 nix-shell --run 'cargo fmt --all --check && cargo clippy --workspace --all-targets --locked -- -D warnings && cargo test --workspace --locked'`.

Result: fmt OK, clippy clean, and 90 tests passed with 0 failures.
- 44 unit tests in core: IDs, timestamps, state machines, digests, approvals,
  adapter failure policy, worker reviewer schema and redaction.
- 22 config tests. Good cases: all examples and presets, plus deterministic
  policy versions. Bad cases include:
  - schema version and unknown fields; a role trying to set
    `account_ref`/`endpoint`/`runtime`;
  - loopback bind; bindings; private-endpoint rules; placeholder routes
    marked verified; local-model capability overreach;
  - local-only projects with cloud profiles; looser manifest limits; unknown
    project or team; team size above `max_agents`; cybersecurity without
    permission; a pinned route on the wrong profile; profile-less fixed
    roles.
- 9 policy tests: profiles, routes, concurrency, metered spend defaulting to
  zero, budget, the unknown-cost approval, the local-only rule, push/deploy,
  cybersecurity scope, and decision combination.
- 5 plan-digest tests. The golden digest was cross-checked independently with
  Python's `json.dumps(sort_keys=True)`. The others check that every
  substantive field changes the digest, that author and time do not, and that
  tampering is detected.
- 3 serde round-trip tests (records, `RouteEntry` from config, API DTOs) and
  2 redaction canary tests (tracing output and JSON/env dumps).
- 3 CLI tests plus 1 doc test plus 1 clap debug-assert test.

## Files changed
New: `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `crates/*` (7 crates),
`config/*.toml` (3), `swarms/*.toml` (5), `AGENTS.md`,
`.github/workflows/ci.yml`, `docs/decisions/*` (index plus 8 ADRs),
`docs/contracts/*` (3), and README stubs. I did not edit `shell.nix`, the spec
or the task files.

## Decisions (ADRs)
- **0004 (provider vs harness)**: this departs from the brief's literal
  "provider kind" list. `qwen`, `opencode` and "other local" are harnesses or
  backends under provider `local`. `google` accepts the `antigravity` and
  `gemini` aliases.
- **0002**: async-trait everywhere, because these traits are used as
  `Arc<dyn …>`.
- **0008**: adapters spawn processes only through a `ProcessLauncher`. This
  covers both per-turn harnesses (Qwen) and persistent ones (Codex, Claude).
- **0005**: authorization errors and never silently clamps looser requests.
  The one exception is plan-review rounds/seconds, which are bounded by the
  project limits. The config flag `verified = true` is not proof.
- Plan tasks use a plan-local `TaskKey`; scheduled tasks get a `TaskId`.
  Reviewer-local finding and question IDs (such as `finding-1`) are kept in
  `NewFinding.id`, and the daemon assigns `FindingId`/`QuestionId`.
- The default `plan_approval` is `manual`, which is the tightest setting.
  `data_policy` is required, with no default.

## Self-review findings
- The store contract is large: 13 traits and about 60 methods. That is
  deliberate, because Task 2 must persist everything Tasks 3, 4 and 7 need in
  parallel. Task 2 can share one SQLite transaction helper across them.
- `RunState::Running → Canceled` is illegal. Runs stop via `Stopping` (the
  same applies to workers), so the scheduler must go through `Stopping`.
- `MessageStore::inbox` returns pending and delivered (unacked) messages. The
  server is responsible for marking returned messages as delivered.
- The Fixed-role profile check in `authorize` silently dropped roles. This
  was fixed with a failing-first test.
- YAGNI trims: no generic event bus, no routing algorithm and no plan state
  logic beyond transitions (these belong to Tasks 3 and 4).

## Concerns
1. The mid-task rename to rookery: any parallel briefs that still say
   `swarm-*`/`swarmctl` paths should point at `crates/rookery-*` and
   `rookery_core`.
2. `#[non_exhaustive]` on growing enums means downstream matches need
   wildcard arms. This is intended, per ADR 0001.
3. External tool versions in `dependencies.lock.toml` are observed, not
   conformance-verified. codex, agy and qwen are unpinned because they are
   not installed here (Task 6/8 live gate).
4. The CI workflow relies on rustup resolving channel `1.99`. It is
   unverified on GitHub runners.
5. `RoleKind` has no security-specific role. Task 4 can add one additively,
   since the enum is non-exhaustive.

## Addendum — rename to rookery (lead message)
The rename was already applied in `c2f4c65` (crates `crates/rookery-*`, `rookery_core`,
binary `rookery`, docs/contracts, help text, image names). `b400c0c` adds
`rookery_core::{APP_NAME = "rookery", ENV_PREFIX = "ROOKERY_"}` and records the
config/state dirs (`~/.config/rookery`, `~/.local/state/rookery`) and env prefix in
ADR 0001 and AGENTS.md. No `swarmctl`/`swarm-*` names remain outside the spec files
(only ADR 0001's note that they are the old names). Gate re-run: 90 passed, 0 failed.

---

# Fix round 1 (review `task-1-review.md`, commit 85fd6af)

## Important

**#1 Local-only policy rule weaker than `authorize`.**
- Change: new `config/access.rs`. It holds one source of truth:
  - `MachineConfig::profile_is_local` and `route_is_local`: true only when the provider is local *and* the local model has `local_inference_only = true`.
  - `profile_access_problems` and `route_access_problems`, which check the allowlist, binding, billing mode, the route and local-model `allowed_projects`, and local-only.
- `authorize::Ctx` and `PolicyEngine::check_profile` / `check_route` now both delegate to these.
- `check_data_destination` now takes a `&RouteId` (breaking, but it is Task 1). `check_provider` is documented as a coarse pre-filter only.
- `validate_project` rejects non-local profiles and routes in local-only projects.
- `RouteEntry` gains `local_inference_only`; `is_local()` requires it.
- Tests (`tests/policy.rs`):
  - `local_only_project_cannot_list_a_remote_local_route`
  - `engine_local_only_rule_matches_authorize_for_remote_local_routes`: a remote endpoint with `local_inference_only=false` in `private-demo`; checks the engine, router entry and authorize.
  - `engine_enforces_route_and_local_model_project_allowlists`
  - `local_only_rule` is adjusted.

**#2 Message dedup.**
- Dedup is now on `(run_id, sender, idempotency_key)`. The same key with a different recipient, task, correlation, kind or body returns `StoreError::Conflict`.
- New helpers: `NewMessage::dedup_key()` and `Message::matches_request()`.
- Docs updated: `MessageStore::enqueue_message`, the store module docs, `domain::message`, and `worker-api.md`.
- Test: `domain::message::tests::dedup_is_sender_scoped_and_content_checked`.

**#3 Workers labelling messages operator/system.**
- `SendMessageRequest.kind` is now `Option<PeerMessageKind>` (`direct|question|answer`, with `From` into `MessageKind`), so `operator` and `system` fail to deserialize (400).
- Documented in `worker-api.md`.
- Test: `serde_roundtrip::workers_cannot_send_operator_or_system_messages`.

**#4 Inference pools are machine-wide.**
- `ReservationKind::InferenceSlot.pool` is now a `LocalModelRef`.
- `BudgetLimits.max_inference_per_pool` is replaced by `inference_pools: BTreeMap<LocalModelRef, u32>` (from the new `MachineConfig::inference_pool_limits()` = `max_concurrent`).
- `BudgetLimits::admits(held_all_runs, run, kind)` is the reference rule: worker slots and spend are counted per run, inference slots per pool across all runs, and an unknown pool admits nothing.
- The `BudgetStore::reserve` contract now requires these semantics.
- Tests (new `tests/budget.rs`): `inference_pool_is_shared_across_runs`, `worker_slots_and_spend_are_per_run`.

## Minor

**M1 tool pins.**
- Verified with `nix-shell --run 'codex --version; agy --version; qwen --version; opencode --version'` → `codex-cli 0.174.0`, `1.5.21`, `0.28.7`, `opencode v2.5.0`.
- Pinned codex 0.174.0, antigravity 1.5.21 and qwen-code 0.28.7; opencode was already 2.5.0. All remain `verified = false`.
- `DependencyLock` validation now requires every harness tool to pin a version.
- Correction to the original report: these tools *are* installed in the nix shell. "Unpinned because not installed" was wrong.
- Tests: `config::examples_and_dependency_lock_validate` (asserts the pins), `config::harness_tools_must_pin_a_version`.

**M2 digest stability.**
- Canonical JSON omits object members that are `null`, `[]`, or objects made only of such members. Adding `Option`/collection fields therefore no longer changes existing digests.
- `PlanRevision` and `SecurityScope` gain `digest_schema` (serde default 1); `verify_digest` refuses unknown schemas. `SecurityScope::verify_digest` is new. Adds `SCOPE_DIGEST_SCHEMA`.
- The rule is documented in ADR 0005 §7, `AGENTS.md` and `core-contracts.md`.
- The plan golden was re-baselined to `sha256:58a9b0e4…9e19`, before any revision was persisted. It was cross-checked with an independent Python implementation, which gave an identical value.
- Tests: `digest::tests::added_optional_or_empty_members_do_not_change_the_digest`, `plan_digest::additive_fields_do_not_change_existing_digests` (old record without `digest_schema` verifies; unknown schema fails), and the golden test.

**M5 inbox cursor vs redelivery.**
- A requeue now assigns a fresh, higher per-recipient sequence while keeping the `MessageId`. `Message::requeued(next_sequence)` is the reference.
- Documented in `requeue_unacked`, `inbox`, `Message.sequence` and `worker-api.md`.
- Test: `domain::message::tests::requeue_moves_message_past_cursor`.

**M8 bootstrap code endpoint.**
- Adds `paths::AUTH_BOOTSTRAP_CODE = "/v1/auth/bootstrap-code"`: operator bearer token only, no cookies.
- Adds `BootstrapCodeResponse { code, expires_at }` (its `Debug` hides the code) and `BOOTSTRAP_CODE_TTL_SECS = 60`.
- `operator-api.md` updated.
- Test: `serde_roundtrip::bootstrap_code_endpoint_exists_and_hides_code`.

**M9 Stopping → Interrupted.**
- Transition added.
- Test: `domain::run::tests::lifecycle` asserts it.

Not addressed, per instructions: M3, M4, M6, M7, M10, M11.

## Gate
`CARGO_BUILD_JOBS=3 nix-shell --run 'cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace --locked'`
- fmt: OK
- clippy: `Finished`, no warnings
- tests: 102 passed, 0 failed (per-binary counts: 1, 3, 47, 2, 23, 6, 12, 2, 5, 1; all others 0).

---

# Fix round 2 (re-review `task-1-rereview-1.md` N1–N4, commit 7f431f3)

- **N1:**
  - Change: `MachineConfig::route_is_local` now requires `profile_is_local(&r.profile)`. It used to accept any non-cloud provider. `RouteEntry::is_local()` and `PolicyEngine::check_route` now agree.
  - Test: `policy::router_local_predicate_matches_engine_for_mixed_routes`. It uses a route with a local model under a profile whose default model is remote; `is_local()` is false and the engine denies the route with `LocalOnlyViolation`.
- **N2:**
  - Change: `BudgetLimits::admits` refuses non-USD `Spend` requests ("convert the estimate first") and sums only USD holds. This matches `check_spend`.
  - Test: `budget::spend_admission_is_usd_only`.
- **N3:** `worker-api.md` now says forbidden kinds get `400 bad_request`: the server maps JSON deserialization rejections to `ApiError`, never Axum's default 422.
- **N4:** `PeerMessageKind` is now `#[non_exhaustive]`.

Gate: `CARGO_BUILD_JOBS=3 nix-shell --run 'cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace --locked'`
- fmt: OK
- clippy: Finished, no warnings
- tests: 104 passed, 0 failed
