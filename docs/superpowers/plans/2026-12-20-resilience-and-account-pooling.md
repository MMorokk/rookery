# Resilience, Account Pooling and Token Economy Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** When an account, model or provider runs out or fails, Rookery keeps the run going. It switches within an operator-authorized account pool first (in-session where possible), then to the closest qualified route, and blocks visibly when nothing qualifies. Every run budgets and measures its token use without lowering the quality floor.

**Architecture:** Typed incidents flow from adapters into a persisted health registry (cooldowns per quota bucket). The existing `Router` gains a failover selection mode that excludes cooled-down buckets and ranks per spec §7.2, preferring same-pool accounts. The scheduler replaces today's "pause account" branch with a fenced recovery transaction: drain, checkpoint, reserve, restore. A daemon-owned loopback account proxy gives tier-1 in-session switching for verified harnesses. Token-economy features (preflight, settlement, efficiency profiles, criteria ledger) build on the same usage ledger.

**Tech Stack:** Rust 1.99 workspace (tokio, axum 0.8, reqwest 0.13, rusqlite via rookery-store, serde/TOML, `time` 0.3 for HTTP-date parsing, `sha2` for digests; add `proptest` to `[workspace.dependencies]` as a dev-dependency for Tasks 5 and 7), nix-shell.

**Spec:** `docs/computer-use-and-resilience-plan.md` (Revision 5): §1, §7 (including §7.7 account pooling), §8 intro, §8.1, §8.2, §9 packages A and F, §10 RF-*, AP-*, EC-*. The baseline is `docs/development-plan.md`. A companion plan, `docs/superpowers/plans/2026-12-20-computer-use.md`, covers packages B–E and depends on Tasks 4 and 7 here.

## Global Constraints

- Every command runs as `nix-shell --run '<cmd>'` from the repo root. `CARGO_BUILD_JOBS` ≤ 6 (use 3), one cargo command at a time.
- Before every commit: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace --locked`.
- `rookery-core` changes are additive only: new types, `#[serde(default)]` optional fields, trait methods with default impls. Match `#[non_exhaustive]` enums with a wildcard arm. `FailureAction`, `TaskState` and `WaitReason` are exhaustive: do not add variants to them.
- New fields on digested types (`EffectivePolicy` inputs, plan basis, scope documents) use `skip_serializing_if` so existing digests stay byte-identical (ADR 0005 §7).
- Never log, persist, commit, export, or put in argv/URLs any credential or token. Run provider text through `rookery_core::redact::redact`. Tracing uses `RedactingMakeWriter`.
- Local-only projects never send data to cloud routes, never use the account proxy, and never fall back to cloud.
- Workers spawn only through `ProcessLauncher`. External commands use argument arrays.
- Never retry or fail over a `ContentRefusal` (spec §7.1).
- Resilience defaults: `max_failovers_per_task = 2`, `max_failovers_per_run = 8`, `max_transient_retries = 2`, `retry_initial_ms = 1000`, `retry_max_ms = 30000`, `min_cooldown_seconds = 60`, `recheck_capacity_seconds = 60`. Pool `switch_threshold = 0.98`.
- Efficiency profile ceilings: Economy 2, Balanced 4 (default), Quality 8 concurrent model turns. `context_target_percent = 70` and `warn_budget_percent = 80`, both in 1..=100.
- `resilience.enabled` defaults to **false** in this release. With it off, existing behaviour (pause without fallback) is unchanged. Account pools are absent unless configured in trusted machine config.
- Live gates that cannot run here (two accounts with one provider, real provider quota, proxy against a real API) are implemented against documented protocol, covered by fake-driver tests, and marked "live gate unverified".
- Migrations are numbered: this plan owns `migrations/0002_resilience.sql`. The computer-use plan uses `0003`.

## Review Focus

1. **Restart mid-recovery.** If the daemon restarts while a task is between draining and restoring, it must resume or quarantine that task, never launch a second writer and never debit twice. Pinned by `recovery_resumes_after_restart_in_each_state` (Task 7).
2. **Credential leakage through the proxy.** Error bodies, panics, debug logs and SSE events from the account proxy must never contain a token. Pinned by `proxy_never_emits_credentials` (Task 9), which seeds a canary token and greps every sink.
3. **Expired pooled credentials.** A pooled account whose stored access token has expired must not be refreshed by the proxy. It drops to tier 2 instead. Pinned by `expired_member_falls_back_to_route_switch` (Task 9).
4. **Retry-After that is in the past, malformed, or larger than the run deadline.** A retry time in the past or malformed is treated as unknown. If it is beyond the deadline, the task expires. Pinned by `retry_after_edge_cases` (Task 1) and `deadline_before_reset_expires` (Task 7).
5. **Pool switch on a local-only or strict-pinned task.** The task must block with a visible reason. It must never switch. Pinned by `pool_switch_respects_local_only_and_strict_pin` (Task 5).

## File Structure

| File | Responsibility |
| --- | --- |
| `crates/rookery-core/src/resilience/mod.rs` (new) | `IncidentReport`, `QuotaBucket`, `CooldownRecord`, `RecoveryState`, `RecoveryRecord`, `AttemptRecord`, `parse_retry_after` |
| `crates/rookery-core/src/resilience/checkpoint.rs` (new) | `CheckpointManifest` and digest |
| `crates/rookery-core/src/config/resilience.rs` (new) | `ResiliencePolicy`, `EfficiencyPolicy`, `EfficiencyProfile`, `AccountPool`, validation |
| `crates/rookery-core/src/traits/adapter.rs` | New `FailureClass` variants, `AdapterEvent::Incident`, `UsageReport` optional fields |
| `crates/rookery-core/src/routing/failover.rs` (new) | Failover selection and §7.2 ranking |
| `crates/rookery-core/src/budget/preflight.rs` (new, or `domain/budget.rs` if that module is the convention) | Preflight estimate and protected verification reserve |
| `crates/rookery-adapters/src/wire.rs` | Typed classification and Retry-After extraction |
| `tests/fake-drivers/src/main.rs` | New fake modes |
| `migrations/0002_resilience.sql` | Indexes for incidents, cooldowns, attempts, usage idempotency, criteria |
| `crates/rookery-store/src/lib.rs` | New store methods |
| `crates/rookery-runtime/src/git.rs`, `checkpoint.rs` (new) | Manifest capture and restore |
| `crates/rookery-server/src/recovery.rs` (new) | Recovery transaction driver, called by the scheduler |
| `crates/rookery-server/src/health.rs` (new) | Health registry and capacity wake timers |
| `crates/rookery-server/src/account_proxy/` (new) | Loopback proxy, credential source, switch logic |
| `crates/rookery-server/src/scheduler.rs` | Wire recovery, efficiency ceilings, lead/reviewer replacement |
| `crates/rookery-cli/src/cli.rs`, `commands.rs`, `output.rs` | `usage --by`, `routes health`, `recovery …`, `pools show` |
| `docs/decisions/0016-resilience-and-account-pooling.md` | ADR |
| `docs/contracts/resilience.md` | Incident, recovery and pool contracts |

---

### Task 1: Incident contract, Retry-After parsing and ADR

**Files:**
- Create: `crates/rookery-core/src/resilience/mod.rs`, `docs/decisions/0016-resilience-and-account-pooling.md`, `docs/contracts/resilience.md`
- Modify: `crates/rookery-core/src/lib.rs` (add `pub mod resilience;`), `crates/rookery-core/src/traits/adapter.rs`, `docs/decisions/README.md`
- Test: `crates/rookery-core/tests/resilience.rs`

**Interfaces:**
- Produces:
  - `FailureClass::{RateLimited, ApiBudgetExhausted, ModelRetired}` (new variants). `permitted_action`: `RateLimited → RetryThenFallback`, `ApiBudgetExhausted → PauseAccount`, `ModelRetired → Reroute`. The existing mappings are unchanged.
  - `pub struct QuotaBucket { pub provider: ProviderKind, pub account: Option<AccountRef>, pub model: Option<String>, pub scope: BucketScope }`, with `pub enum BucketScope { Account, Model, Organization }` (`#[non_exhaustive]`). Derives `Ord, Hash, Serialize, Deserialize`.
  - `pub enum ResetSource { ProviderHeader, ProviderBody, Unknown }`
  - `pub struct IncidentReport { pub class: FailureClass, pub bucket: Option<QuotaBucket>, pub observed_at: Timestamp, pub retry_after: Option<Timestamp>, pub reset_source: ResetSource, pub confidence: Confidence, pub evidence: String /* redacted, ≤ 512 bytes */ }`, with `pub enum Confidence { Typed, Heuristic }`
  - `AdapterEvent::Incident(IncidentReport)`. This is a new variant, emitted immediately before the matching `AdapterEvent::Error`.
  - `pub fn parse_retry_after(value: &str, now: Timestamp) -> Option<Timestamp>`. Accepts delay-seconds and IMF-fixdate HTTP-date (RFC 9110 §10.2.3). Returns `None` for malformed values, past dates, or delays above 7 days.

- [ ] **Step 1: Write failing tests** in `crates/rookery-core/tests/resilience.rs`:
  - `retry_after_seconds`: `parse_retry_after("120", t0) == Some(t0 + 120s)`
  - `retry_after_http_date`: `parse_retry_after("Sun, 20 Dec 2026 10:00:00 GMT", 09:59:00Z) == Some(10:00:00Z)`
  - `retry_after_edge_cases`: `"-5"`, `"abc"`, a date before `now`, and `"999999999"` all return `None`
  - `new_classes_map_to_existing_actions`: asserts the three mappings above, and that `QuotaExhausted` still maps to `PauseAccount`
  - `incident_report_redacts_evidence`: constructing via `IncidentReport::new(..., evidence)` passes the evidence through `redact` and truncates it to 512 bytes (use the existing canary from the redaction tests)
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-core --test resilience'`. Expected: FAIL (module missing).
- [ ] **Step 3:** Implement the types and `parse_retry_after` (parse IMF-fixdate with the workspace `time` crate; no new dependency). Add the variants and the `permitted_action` arms.
- [ ] **Step 4:** Run the tests again, then the full gate. Expected: PASS, with no other test changes.
- [ ] **Step 5:** Write ADR 0016, covering:
  1. Quota exhaustion may now move work, but only when `resilience.enabled` is on or the account is in a pool. It supersedes the "quota never moves" lines in `docs/development-plan.md` and `docs/contracts/routing.md` for that case.
  2. Account pools require trusted machine config and the operator's terms acknowledgement.
  3. The account proxy holds credentials in memory only, read from each harness's login store, and never refreshes unverified tokens.
  4. `FailureAction` stays exhaustive. Failover is a scheduler path, not an escalation.
  5. Recovery states live in a `RecoveryRecord`, not in `TaskState`.

  Write `docs/contracts/resilience.md` with the types above. Add the ADR to the index.
- [ ] **Step 6:** Commit: `Add typed incident contract, Retry-After parsing and resilience ADR`.

### Task 2: Adapter classification and fake-driver modes

**Files:**
- Modify: `crates/rookery-adapters/src/wire.rs` (`classify` at :5–38), the per-harness parsers that call it, `tests/fake-drivers/src/main.rs` (modes at :80–104)
- Test: `tests/fake-drivers/tests/protocols.rs`, `crates/rookery-adapters/tests/` (existing classification tests)

**Interfaces:**
- Consumes: Task 1 types.
- Produces: `pub fn classify_error(harness: HarnessKind, payload: &serde_json::Value, now: Timestamp) -> (FailureClass, Option<IncidentReport>)`. The old `classify` becomes a thin wrapper, or is replaced at its call sites. Structured fields (status code, error type/code, `retry_after`/`Retry-After`, reset fields) produce `Confidence::Typed`. Substring fallback produces `Confidence::Heuristic` and **never** sets `retry_after`. A bare `429` with no typed detail produces `RateLimited` (not `QuotaExhausted`), per spec §7.6.
- Fake-driver modes (new `--mode` values): `ratelimit-seconds`, `ratelimit-date`, `quota-typed`, `context`, `refusal`, `outage`, `silent-exit` (exits mid-turn with no final event), `usage-threshold:<fraction>` (reports quota usage at that fraction of the limit on each turn, for pool tests).

- [ ] **Step 1: Write failing tests:**
  - `ratelimit_seconds_is_typed_rate_limit`: class `RateLimited`, `retry_after == now+30s`, `Typed`
  - `ratelimit_date_parses_http_date`
  - `quota_typed_sets_bucket`: class `QuotaExhausted`, bucket account = the fake's account label
  - `bare_429_is_rate_limit_without_reset`: `RateLimited`, `retry_after == None`, `Heuristic`
  - `refusal_is_content_refusal`; `context_is_context_overflow`; `outage_is_transport`
  - `silent_exit_is_crashed_without_final_event`
  - `unknown_error_stays_ambiguous`
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-adapters && cargo test -p rookery-fake-drivers'`. Expected: the new tests FAIL.
- [ ] **Step 3:** Implement the per-harness structured parsing, using the fields documented in `docs/contracts/adapters.md`. Where a harness's real error shape is undocumented, implement against the fake fixture and add "live gate unverified" in the contracts doc.
- [ ] **Step 4:** Tests and the full gate PASS. The existing protocol tests are unchanged.
- [ ] **Step 5:** Commit: `Classify provider limits from typed fields and add resilience fake modes`.

### Task 3: Resilience, efficiency and account-pool config

**Files:**
- Create: `crates/rookery-core/src/config/resilience.rs`
- Modify: `config/mod.rs`, `config/workspace.rs` (`ProjectPolicy`, `TeamPreset`), `config/machine.rs` (`MachineConfig`), `config/authorize.rs` (tighten rules near :294–355), `config/*.example.toml`
- Test: `crates/rookery-core/tests/config.rs`

**Interfaces:**
- Produces:
  - `pub struct ResiliencePolicy { enabled: bool /*false*/, strategy: FailoverStrategy /*ClosestQualified*/, allow_cross_provider: bool /*true*/, allow_local_fallback: bool /*true*/, respect_strict_pins: bool /*true*/, max_failovers_per_task: u32 /*2*/, max_failovers_per_run: u32 /*8*/, max_transient_retries: u32 /*2*/, retry_initial_ms: u64 /*1000*/, retry_max_ms: u64 /*30000*/, min_cooldown_seconds: u64 /*60*/, recheck_capacity_seconds: u64 /*60*/, resume_blocked_on_capacity: bool /*true*/ }`. All fields are `pub` with `#[serde(default = ...)]` and `deny_unknown_fields`.
  - `ProjectPolicy.resilience: Option<ResiliencePolicy>` (`#[serde(default, skip_serializing_if = "Option::is_none")]`)
  - `pub enum EfficiencyProfile { Economy, Balanced, Quality }`, with `fn ceiling(self) -> u32` returning 2/4/8
  - `pub struct EfficiencyPolicy { profile: EfficiencyProfile /*Balanced*/, event_driven: bool /*true*/, max_repeated_calls_without_progress: u32 /*2*/, context_target_percent: u8 /*70*/, warn_budget_percent: u8 /*80*/, local_embeddings: bool /*false*/, max_parallel_turns: Option<u32> }`, with `fn effective_ceiling(&self) -> u32` = `min(profile.ceiling(), max_parallel_turns.unwrap_or(u32::MAX))`
  - `TeamPreset.efficiency: Option<EfficiencyPolicy>` (skip if none)
  - `pub struct AccountPool { provider: ProviderKind, members: Vec<ProfileName> /*priority order*/, switch_threshold: f64 /*0.98*/, in_session: bool /*true*/, terms_acknowledged: bool }`
  - `MachineConfig.account_pools: BTreeMap<PoolName, AccountPool>` (`#[serde(default, skip_serializing_if = "BTreeMap::is_empty")]`). Add `PoolName` to `ids.rs` using the existing newtype macro.
  - Spec §7.8: `ProfileBinding.usage_cap: Option<UsageCap>` (`#[serde(default, skip_serializing_if = "Option::is_none")]`), where `pub struct UsageCap { pub max_fraction: f64, #[serde(default)] pub allow_unknown_usage: bool /*false*/ }`. There is also `fn ProfileBinding::effective_cap(&self) -> f64`, which returns `max_fraction`, or 1.0 when no cap is set. A pool member's effective switch point is `min(pool.switch_threshold, binding.effective_cap())`. Expose that as `fn AccountPool::switch_point(&self, binding: &ProfileBinding) -> f64`.
- Validation (`ConfigError` with the existing style):
  - `usage_cap.max_fraction` must be finite and in (0, 1]. It is rejected on local bindings, because they have no provider quota.
  - percents must be in 1..=100
  - `retry_initial_ms ≤ retry_max_ms`
  - `switch_threshold` must be finite and in (0, 1]
  - each pool needs ≥ 2 members
  - every member must exist in `bindings`, have the pool's provider, and be a cloud (non-local) binding
  - a profile belongs to at most one pool
  - `terms_acknowledged` must be `true`
- Authorize: a workspace manifest may tighten `ResiliencePolicy` (lower caps, set `enabled=false`, `allow_cross_provider=false`) but never loosen beyond the machine policy. The manifest has no pool field, so pools are machine-only by construction.

- [ ] **Step 1: Write failing tests** in `crates/rookery-core/tests/config.rs`:
  - `resilience_defaults_match_spec` (every default above)
  - `efficiency_effective_ceiling_takes_min`: Quality + override 3 gives 3; Economy + override 6 gives 2
  - `invalid_percent_rejected` (0 and 101)
  - `pool_validation`: rejects one member, mixed providers, a local binding, a duplicate membership, and an unacknowledged pool. Each case asserts the error message names the field.
  - `manifest_cannot_loosen_resilience`: machine `max_failovers_per_task=1`, manifest 5, so the effective value is 1
  - `usage_cap_validation_and_switch_point`:
    - rejects 0, 1.5 and NaN, and rejects a cap on a local binding
    - `effective_cap()` is 1.0 with no cap
    - a pool with threshold 0.98 and a member capped at 0.9 gives a switch point of 0.9
    - with a cap of 0.99, the switch point is 0.98
  - `existing_binding_digest_unchanged_without_cap`: a binding with no cap serializes byte-identically to HEAD.
  - `existing_policy_digest_unchanged`: compute the `EffectivePolicy` digest for each `config/*.example.toml` with no new sections and assert it equals the digest computed at HEAD before this task. Record the literal values in the test.
  - `example_configs_still_parse` (the existing fixture test keeps passing, plus a new `config/machine.example.toml` pool example commented as opt-in)
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-core --test config'`. Expected: FAIL.
- [ ] **Step 3:** Implement the types, validation and tighten rules.
- [ ] **Step 4:** Tests and the full gate PASS.
- [ ] **Step 5:** Commit: `Add resilience, efficiency and account-pool configuration`.

### Task 4: Store — health registry, recovery records, attempts, usage idempotency

**Files:**
- Create: `migrations/0002_resilience.sql`
- Modify: `crates/rookery-core/src/resilience/mod.rs` (record types), `crates/rookery-core/src/traits/store.rs` (new methods with default impls returning `StoreError::Backend("unsupported by this store".into())`), `crates/rookery-store/src/lib.rs`, `migrations/README.md`
- Test: `crates/rookery-store/tests/resilience.rs`

**Interfaces:**
- Produces (core types):
  - `pub struct CooldownRecord { bucket: QuotaBucket, state: BucketState, until: Option<Timestamp>, reset_source: ResetSource, last_incident: IncidentReport, consecutive_failures: u32 }`, with `pub enum BucketState { Healthy, CoolingDown, Exhausted, CircuitOpen }`
  - `pub enum RecoveryState { Draining, Checkpointed, Reserved, Restoring, Waiting { wake_at: Option<Timestamp>, reason: RecoveryWait }, NeedsReview { reason: String }, Done }`, with `pub enum RecoveryWait { Capacity, Permission, Budget, Identity, Review, OperatorPause, UnknownEffect, Deadline }`
  - `pub struct RecoveryRecord { task: TaskId, run: RunId, generation: u64, state: RecoveryState, incident: IncidentReport, from_route: RouteId, to_route: Option<RouteId>, tier: SwitchTier, checkpoint: Option<String /*manifest digest*/>, updated_at: Timestamp }`, with `pub enum SwitchTier { InSession, PoolRoute, Provider, SameRoute }`
  - `pub struct AttemptRecord { attempt: AttemptId, task: TaskId, generation: u64, route: RouteId, intent_committed_at: Timestamp, launched: bool }`
  - `pub struct FailoverCounters { per_task: BTreeMap<TaskId, u32>, per_run: u32, retries: BTreeMap<TaskId, u32> }`
- Produces (`Store` trait, default impls):
  - `upsert_cooldown(&self, rec: &CooldownRecord) -> StoreResult<()>`; `list_cooldowns(&self) -> StoreResult<Vec<CooldownRecord>>`
  - `begin_recovery(&self, rec: &RecoveryRecord, expected_generation: u64) -> StoreResult<()>`: a CAS that fails with `Conflict` if the task's current generation ≠ expected. It bumps the generation by 1 and writes the record in one transaction.
  - `advance_recovery(&self, task: TaskId, generation: u64, from: &RecoveryState, to: &RecoveryState) -> StoreResult<()>` (CAS)
  - `commit_dispatch_intent(&self, attempt: &AttemptRecord, holds: &[ReservationRequest], counters_delta: FailoverDelta) -> StoreResult<()>`: reservation holds, the attempt row and counter increments in one transaction. A unique index on `(task, generation)` makes a replay after a crash a no-op that returns the existing attempt.
  - `failover_counters(&self, run: RunId) -> StoreResult<FailoverCounters>`
  - `record_usage_once(&self, usage: &UsageRecord, key: &UsageKey) -> StoreResult<bool>`: `UsageKey { attempt: AttemptId, provider_event: String }`, with a unique index. Returns `false` for a duplicate.
  - `record_effect_intent(&self, intent: &EffectIntent) -> StoreResult<EffectIntent>`: spec §7.5 deduplicates effects across providers. `EffectIntent { op: OperationId, task: TaskId, kind: EffectKind, payload_digest: String, state: EffectState, attempt: AttemptId }`, with `pub enum EffectKind { Shell, Submission, Publish, AdminChange, GuiAction }` and `pub enum EffectState { Intended, Dispatched, Confirmed, Unknown, Failed }`, both `#[non_exhaustive]`. `OperationId` is derived from the task plus the intended effect, independent of the attempt. An existing `op` with the same digest returns the stored record. A different digest returns `Conflict`. `set_effect_state(&self, op, from, to)` is a CAS. `list_unresolved_effects(&self, task) -> StoreResult<Vec<EffectIntent>>` returns the `Dispatched` and `Unknown` records.
- `Task` gains `#[serde(default)] pub generation: u64` (additive). Existing rows deserialize as 0.

- [ ] **Step 1: Write failing tests:**
  - `cooldown_round_trips_and_survives_reopen` (open, write, close, reopen the db file)
  - `begin_recovery_cas_only_one_winner`: two concurrent `begin_recovery` calls with the same expected generation give exactly one Ok, and the other gets `Conflict` (RF-11 at store level)
  - `dispatch_intent_replay_counts_once` (RF-13 counters)
  - `usage_idempotent_per_attempt_event` (EC-05)
  - `old_rows_load_with_generation_zero`
  - `effect_intent_same_digest_returns_existing_other_digest_conflicts`
- [ ] **Step 2:** Run `nix-shell --run 'cargo test -p rookery-store --test resilience'`. Expected: FAIL.
- [ ] **Step 3:** Write migration 0002, following the generic `records` and partial-unique-index pattern in `0001_store.sql`. Implement the methods. Every string passes the existing `encode()` redaction guard.
- [ ] **Step 4:** Tests and the full gate PASS. The upgrade test (0001 db then 0002) passes.
- [ ] **Step 5:** Commit: `Persist health registry, recovery records and idempotent dispatch intents`.

### Task 5: Router failover selection and pool ordering

**Files:**
- Create: `crates/rookery-core/src/routing/failover.rs`
- Modify: `crates/rookery-core/src/routing/mod.rs` (`qualify` :346–458 learns about cooldowns. `CandidateEvaluation` gains `#[serde(default)] pub code: Option<RejectCode>`)
- Test: `crates/rookery-core/tests/failover.rs`

**Interfaces:**
- Consumes: Task 1 `QuotaBucket`, Task 3 `AccountPool`/`ResiliencePolicy`, Task 4 `CooldownRecord`.
- Produces:
  - `pub enum RejectCode { CoolingDown, Exhausted, NotAuthorized, LocalOnly, StrictPin, QualityBelowFloor, Capability, Context, Budget, ReviewIndependence, Capacity, OperatorCap, CapUnenforceable }` (`#[non_exhaustive]`)
  - `pub struct FailoverRequest<'a> { task: &'a Task, requirements: Requirements, previous: &'a RouteId, previous_quality: Option<QualityEvidence>, tried: &'a BTreeSet<RouteId>, cooldowns: &'a [CooldownRecord], pools: &'a BTreeMap<PoolName, AccountPool>, policy: &'a ResiliencePolicy }`
  - `pub struct FailoverDecision { pub selected: Option<RouteId>, pub tier: SwitchTier, pub explanation: RouteDecision /*existing, with codes*/ }`
  - `impl Router<'_> { pub fn select_failover(&self, req: &FailoverRequest) -> FailoverDecision }`
- Algorithm (fixed by spec §7.2 and §7.7):
  1. Apply all existing hard filters plus: exclude any route whose bucket is `CoolingDown`/`Exhausted`/`CircuitOpen`. Exclude `tried`. A strict pin (with `respect_strict_pins`) gives `selected=None` and `StrictPin`.
  2. **Tier PoolRoute:** if the previous route's profile is in a pool, the candidates are routes on the *same model* bound to other pool members. Order them by verified headroom descending, then pool priority order, then `RouteId`. If any qualify, return the first. Headroom is measured against the cap (spec §7.8): `switch_point − used_fraction`, where `switch_point = AccountPool::switch_point(binding)`. A member with headroom ≤ 0 gets `RejectCode::OperatorCap`. A capped member with unknown usage and `allow_unknown_usage = false` gets `RejectCode::CapUnenforceable`. Both codes also apply to any capped route at every tier, pooled or not.
  3. **Tier Provider:** only if `allow_cross_provider` (or the candidate is local and `allow_local_fallback`) holds. Group by quality band ≥ the previous band. Inside the group: smallest shortfall versus the previous measured success rate (only if every member has evidence on the same benchmark version; otherwise skip this key and mark `limited_confidence`), then optional-tool coverage, then the configured cost/latency strategy, then `RouteId`. A lower band requires `requirements.downgrade_authorized`.
  4. The decision records every rejection with its `RejectCode`.

- [ ] **Step 1: Write failing tests:**
  - `failover_prefers_higher_success_over_cheaper`: previous success 92%, candidates 93% (cost 10) and 88% (cost 1), so 93% wins (the spec §7.2 example)
  - `failover_excludes_cooling_buckets`
  - `pool_member_with_more_headroom_wins` (remaining 0.4 beats 0.1, regardless of priority)
  - `headroom_measured_against_cap`: member A has used 0.5 with cap 0.6 (headroom 0.1), member B has used 0.7 with no cap (headroom 0.28 against the 0.98 threshold). B wins.
  - `capped_account_at_cap_rejected_operator_cap` (pooled and unpooled routes)
  - `capped_unknown_usage_rejected_unless_allowed` (AP-06)
  - `pool_exhausted_falls_to_provider_tier`
  - `no_pool_never_selects_same_provider_other_account` (AP-01)
  - `pool_switch_respects_local_only_and_strict_pin` (Review Focus 5)
  - `disallowed_destination_never_ranked`
  - `failover_is_order_independent`: a proptest that shuffles catalog insertion order and cooldown order, with the same `selected` and the same rejection set (RF-14)
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-core --test failover'`. Expected: FAIL.
- [ ] **Step 3:** Implement. `escalation_gate` stays unchanged. Failover does not go through it.
- [ ] **Step 4:** PASS. Run the full gate. Existing routing tests are unchanged.
- [ ] **Step 5:** Commit: `Select closest qualified failover routes with pool-first ordering`.

### Task 6: Checkpoint manifest and restore

**Files:**
- Create: `crates/rookery-core/src/resilience/checkpoint.rs`, `crates/rookery-runtime/src/checkpoint.rs`
- Modify: `crates/rookery-runtime/src/git.rs` (:267–311, where binary diffs currently fail), `crates/rookery-core/src/traits/runtime.rs` (new `RuntimeManager` methods with default impls)
- Test: `crates/rookery-runtime/tests/checkpoint.rs`

**Interfaces:**
- Produces:
  - `pub struct CheckpointManifest { version: u32 /*1*/, task: TaskId, generation: u64, base: String, head: String, staged_patch: ArtifactRef, unstaged_patch: ArtifactRef, untracked: Vec<FileEntry>, deletions: Vec<PathBuf>, plan_revision: Option<u32>, scope_revision: Option<u32>, message_cursor: Option<u64>, pending_questions: Vec<String>, created_at: Timestamp }`
  - `pub struct FileEntry { path: PathBuf, sha256: String, mode: u32, symlink_target: Option<PathBuf> }`
  - `pub struct ArtifactRef { path: PathBuf, sha256: String }`
  - `fn digest(&self) -> String` (sha256 of canonical JSON)
  - `RuntimeManager::capture_checkpoint(&self, slot, task, generation) -> Result<CheckpointManifest, RuntimeError>`
  - `RuntimeManager::restore_checkpoint(&self, slot, manifest: &CheckpointManifest) -> Result<(), RuntimeError>`: restores into a fresh worktree, then verifies that the tree and index match the manifest.
- Rules: patches use `git diff --binary`. Symlinks are recorded, never followed outside the checkout. Writes are atomic (temp file + rename). A hash mismatch returns `RuntimeError::CorruptCheckpoint` and leaves the source workspace untouched. Artifacts are written under the run's state dir with 0600 permissions.

- [ ] **Step 1: Write failing tests:**
  - `restores_staged_unstaged_binary_deleted_untracked_modes` (RF-12): build a repo with each kind of change, capture, restore into a new slot, and assert `git status --porcelain=v2` and file hashes are identical
  - `symlink_outside_checkout_not_followed`
  - `corrupt_manifest_blocks_restore_and_preserves_source`
  - `capture_after_silent_exit`: capture works from the workspace alone, with no worker cooperation
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-runtime --test checkpoint'`. Expected: FAIL.
- [ ] **Step 3:** Implement with `git` through argument arrays.
- [ ] **Step 4:** PASS. Run the full gate.
- [ ] **Step 5:** Commit: `Capture and restore verified checkpoint manifests`.

### Task 7: Scheduler recovery transaction and capacity wake

**Files:**
- Create: `crates/rookery-server/src/recovery.rs`, `crates/rookery-server/src/health.rs`
- Modify: `crates/rookery-server/src/scheduler.rs` (`handle_worker_failure` :2183–2420, `paused_accounts` :139/:1006/:2235/:2611, dispatch filter :830–833, `reconcile_on_startup` :2884–2966, settlement :3151, restart release :~2952)
- Test: `crates/rookery-server/tests/resilience_e2e.rs` (new), `crates/rookery-server/tests/scheduler_e2e.rs`

**Interfaces:**
- Consumes: Tasks 1, 3, 4, 5, 6.
- Produces:
  - `health::Registry` (persisted through the store): `fn record(&self, incident: &IncidentReport)` computes `until`. A provider `retry_after` wins if it is later than `now + min_cooldown_seconds`. Otherwise the local exponential backoff `retry_initial_ms * 2^n` with ±20% jitter applies, capped at `retry_max_ms` for rate limits. Exhausted buckets with an unknown reset stay `Exhausted` until the recheck. `fn is_available(&self, bucket) -> bool`. `fn next_wake(&self) -> Option<Timestamp>`.
  - `recovery::Driver::run(&self, task, incident) -> Result<RecoveryOutcome, ServerError>` drives the §7.5 states. Each transition goes through `advance_recovery`. Process stop is verified through `RuntimeManager` before `Checkpointed`. If that is uncertain, the result is `NeedsReview` with the workspace quarantined.
  - `paused_accounts` is deleted and replaced by `health::Registry`.
- Behaviour:
  - **`resilience.enabled == false` and no pool:** keep today's semantics exactly. The task goes to `Waiting(Quota)` and nothing switches. `e2e_quota_exhaustion_pauses_without_fallback` must still pass unchanged. The pause is now persisted.
  - **Enabled or pooled:** drain → checkpoint → `select_failover` → `commit_dispatch_intent` → launch → the worker acknowledges the plan revision, generation and manifest digest → active. With no candidate: `Waiting{Capacity, wake_at}`, holding no slots.
  - A wake timer (tokio, rescheduled from `next_wake()` and persisted wake times) re-evaluates waiting tasks: one health check per bucket, queued tasks staggered. Only `RecoveryWait::Capacity` auto-resumes. Cancellation, scope revocation and deadlines take precedence. A deadline that passes moves the recovery record to `Waiting { wake_at: None, reason: RecoveryWait::Deadline }`. The task is not failed. Only an operator extension through `recovery resume` re-enters recovery, after revalidation (spec §7.6).
  - `resume_run` no longer clears global pause state. It re-evaluates only that run's tasks.
  - Restart: in-flight `Held` reservations for attempts still marked `launched` without a settlement are kept, not released. Recovery records in non-terminal states resume from their recorded state.
  - Counters: a failover counts when `commit_dispatch_intent` succeeds. At the cap, the task blocks with operator options in the event.
  - Operator caps (spec §7.8): before every dispatch and on every usage event, compare the account's reported used fraction with `binding.effective_cap()`. At or above the cap, record a `CooldownRecord { state: Exhausted, reset_source: <provider reset if known>, last_incident: <IncidentReport with evidence "operator cap"> }` for that bucket. Stop starting new turns on it, and route new work per policy. A turn already running is not killed. Its overshoot (used − cap) goes into the run event so the operator sees it.
  - Unrelated tasks keep dispatching throughout.
  - Graceful handoff (spec §7.9):
    - `ResiliencePolicy` gains `#[serde(default = "0.95")] handoff_threshold: f64`. It is additive, validated finite in (0,1], and a manifest may only lower it.
    - Handoff point = `AccountPool::switch_point(binding)` when pooled, else `min(effective_cap, handoff_threshold)`.
    - At a usage event at or above the handoff point: start no new turn on that account, and let the running turn finish. Use `AdapterSession` graceful stop if the trait has one, else drain at turn end. Then run the recovery transaction with the reason "approaching limit".
    - Hard cut: build a handoff note from the attempt's recorded events since the last checkpoint. Redact it, cap it at 8 KiB, and wrap it as untrusted data. Store it with the recovery record (additive optional field) and pass it to the replacement with the plan and checkpoint.
    - All routes exhausted: every affected task is checkpointed in `Waiting{Capacity}` with its note, holds no slots, and the run is never failed. The wake timer resumes it on any eligible route, including another provider.

- [ ] **Step 1: Write failing e2e tests** (fake drivers):
  - `rf01_quota_mid_task_replaced_others_continue`
  - `rf04_all_cloud_exhausted_uses_authorized_local`
  - `rf05_all_unavailable_then_capacity_wakes_without_run_restart`
  - `rf06_local_only_and_unapproved_paid_never_selected`
  - `rf07_retry_after_honored_no_busy_loop` (assert the scheduler made ≤ 3 dispatch attempts in a 10 s virtual window, using the injectable `Clock`)
  - `rf08_refusal_and_ambiguous_denial_never_fail_over`
  - `rf11_racing_handlers_one_attempt`
  - `rf13_deadline_before_reset_expires` and `rf13_cancel_during_wake_not_resurrected`
  - `recovery_resumes_after_restart_in_each_state` (Review Focus 1: kill the daemon at each state, restart, and assert exactly one active writer and one debit)
  - `ap01_no_pool_no_rotation`, `ap03_pool_route_switch_counts_failover`, `ap04_pool_exhausted_switches_provider`, `ap06_cap_reached_mid_run_stops_new_turns_and_fails_over`, `ap06_overshoot_reported_not_hidden`
  - `resume_run_does_not_clear_other_runs_pauses`
  - `gh01_handoff_point_crossed_finishes_turn_then_fails_over` (fake mode `usage-threshold:<f>`, no 429 emitted)
  - `gh02_hard_cut_passes_redacted_capped_note_to_replacement`
  - `gh03_all_providers_exhausted_tasks_wait_checkpointed_then_resume_on_other_provider`
  - `rf15_crash_between_submission_and_receipt_needs_reconciliation`: an `Unknown` effect blocks handoff in `NeedsReview`. The replacement worker's identical intent returns the existing `op`, and no second dispatch happens. The driver also refuses handoff while `list_unresolved_effects` is non-empty (the GUI actions from the computer-use plan feed in through the same check).
  - existing `e2e_quota_exhaustion_pauses_without_fallback` stays unchanged and green
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-server --test resilience_e2e'`. Expected: FAIL.
- [ ] **Step 3:** Implement `health.rs`, `recovery.rs` and the scheduler wiring.
- [ ] **Step 4:** PASS. Run the full gate.
- [ ] **Step 5:** Commit: `Recover exhausted workers through fenced checkpoint and failover`.

### Task 8: Lead and reviewer replacement

**Files:**
- Modify: `crates/rookery-server/src/scheduler.rs` (planner dispatch :395–700, `planner_capacity_wait` :702), `crates/rookery-server/src/broker.rs` (review gate :527–560), `crates/rookery-core/src/planning/` (reuse `independent_reviewer`), `crates/rookery-core/src/domain/run.rs` (`#[serde(default)] coordinator_generation: u64`)
- Test: `crates/rookery-server/tests/resilience_e2e.rs`

**Interfaces:**
- Consumes: Tasks 4, 5 and 7 (`recovery::Driver`).
- Produces: `recovery::Driver::replace_lead(&self, run) -> Result<RecoveryOutcome, ServerError>` and `recovery::Driver::replace_reviewer(&self, task_or_plan, revision_or_sha) -> Result<RecoveryOutcome, ServerError>`. The replacement lead must acknowledge `(plan_id, revision, coordinator_generation)` before any new decomposition. Calls with a stale coordinator generation are rejected with `Conflict`. A replacement reviewer is chosen with `independent_reviewer` (it must not have authored the plan or change). A partial review never counts as approval.

- [ ] **Step 1: Write failing tests:**
  - `rf02_lead_exhausted_replacement_acks_revision_tasks_continue`
  - `rf02_stale_lead_token_rejected`
  - `rf03_reviewer_replaced_independent_same_sha`
  - `rf03_no_reviewer_blocks_merge_not_tests`
  - `ec09_corrected_requirement_survives_lead_replacement` (seed a summary that reverses the correction and assert the authoritative wording from the criteria ledger is used. This depends on Task 11's ledger, so mark it `#[ignore = "enabled in Task 11"]` until then and un-ignore it in Task 11)
- [ ] **Step 2:** Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS. Run the full gate.
- [ ] **Step 5:** Commit: `Replace exhausted leads and reviewers without losing plan state`.

### Task 9: Account proxy (tier 1 in-session switch)

**Files:**
- Create: `crates/rookery-server/src/account_proxy/{mod.rs,credentials.rs,switch.rs}`, `docs/contracts/account-proxy.md`
- Modify: `crates/rookery-adapters/src/command.rs` (when a pool member runs through the proxy, set the harness base-URL variable, e.g. `ANTHROPIC_BASE_URL`, to the per-worker loopback endpoint, and pass a per-worker proxy token through the existing secret-env mechanism, never argv), `crates/rookery-server/src/scheduler.rs` (bind the proxy per worker), `crates/rookery-server/Cargo.toml` (`reqwest` with rustls features via workspace)
- Test: `crates/rookery-server/tests/account_proxy.rs`

**Interfaces:**
- Consumes: Task 3 `AccountPool`, Task 4 `CooldownRecord`/`record_usage_once`, Task 1 `IncidentReport`.
- Produces:
  - `pub trait CredentialSource: Send + Sync { fn load(&self, profile: &ProfileName) -> Result<LoadedCredential, ProxyError>; }`, with `pub struct LoadedCredential { secret: SecretString /*zeroize on drop, Debug prints "[redacted]"*/, expires_at: Option<Timestamp> }`. The production implementation reads the harness login store inside that profile's `config_dir`. Its exact path and format must be verified in Step 0. Tests use `FakeCredentialSource`.
  - `pub struct ProxyHandle { pub endpoint: SocketAddr /*127.0.0.1:0*/, pub worker_token: SecretString }`, from `AccountProxy::bind_worker(&self, worker: WorkerId, pool: PoolName, upstream: Url) -> Result<ProxyHandle, ProxyError>`
  - `pub enum ProxyCompat { Verified, Unverified, Incompatible }` per `HarnessKind`, held in a const table in `account_proxy/mod.rs`. Only `Verified` harnesses use tier 1. Initially every harness is `Unverified` except where Step 0 proves otherwise, so tier 1 stays inactive until it is verified live.
- Switch rule (`switch.rs`, a pure function so it can be unit-tested): `fn choose_member(pool, current, usage: &BTreeMap<ProfileName, UsageFraction>, cooldowns, creds_valid: &BTreeSet<ProfileName>) -> MemberChoice`, with `MemberChoice::{Stay, SwitchTo(ProfileName), FallBackToRoute(Reason)}`.
  - Switch when the current member's reported fraction is ≥ `pool.switch_point(binding)` (the lower of `switch_threshold` and the member's operator cap, spec §7.8) or the response was a typed quota exhaustion.
  - The target is the eligible member with the most headroom. A member is eligible only if it is not cooling down and its credential has not expired (`expires_at > now + 60s`).
  - If no member is eligible, return `FallBackToRoute`. The scheduler then applies Task 7 tier 2/3 at the next checkpoint.
- Request handling:
  - Authenticate the worker token (constant-time compare).
  - Reject when the project is local-only.
  - Replace the upstream `Authorization`/API-key header with the chosen member's credential.
  - Stream the response through. Read the usage and quota fields from the response headers into the member's ledger and the `UsageFraction` map.
  - On a typed 429 quota response *before any response bytes are sent to the worker*, retry the same request once on the next member. Never retry after streaming has begun.
  - Never refresh tokens.
  - Never log request or response bodies, headers or credentials. Errors returned to the worker are generic.

- [ ] **Step 0: Verification spike (no code merged).** Record the findings in `docs/contracts/account-proxy.md`:
  - For Claude Code and Codex at their pinned versions: whether the harness honours a base-URL override for subscription (OAuth) login, which headers carry the credential, which response headers carry usage/limit information, where the login store lives under `CLAUDE_CONFIG_DIR`/`CODEX_HOME`, and whether the harness refreshes tokens on its own.
  - Use only documentation and a single attended tiny request on the one existing account. Do not change login state.
  - Anything not confirmed stays `Unverified` and is marked "live gate unverified".
- [ ] **Step 1: Write failing tests** (a fake upstream axum server and `FakeCredentialSource`):
  - `ap02_threshold_switches_member_same_session`: the upstream reports usage 0.985 for member A, so the next request carries member B's credential and the per-account usage is attributed correctly
  - `ap06_proxy_enforces_cap_per_request`: member A is capped at 0.9 and the upstream reports 0.9. The next request goes to member B, even though 0.9 is below the 0.98 threshold.
  - `typed_429_before_bytes_retries_once_on_next_member`
  - `no_retry_after_stream_started`
  - `expired_member_falls_back_to_route_switch` (Review Focus 3)
  - `ap05_rejects_missing_or_wrong_worker_token`; `ap05_rejects_local_only_project`
  - `proxy_binds_loopback_only`
  - `proxy_never_emits_credentials` (Review Focus 2): seed the canary credential, run the success, 429, upstream-error and panic paths, then assert the canary is absent from tracing output (captured through `RedactingMakeWriter`), events, store, the error body, and `Debug` of every proxy type
  - `unverified_harness_never_uses_proxy`
- [ ] **Step 2:** `nix-shell --run 'cargo test -p rookery-server --test account_proxy'`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS. Run the full gate.
- [ ] **Step 5:** Commit: `Add loopback account proxy for in-session pool switching`.

### Task 10: Usage telemetry, settlement and preflight

**Files:**
- Create: `crates/rookery-core/src/budget/preflight.rs` (or under `domain/budget.rs`, following the existing layout)
- Modify: `crates/rookery-core/src/traits/adapter.rs` (`UsageReport`), `crates/rookery-core/src/domain/budget.rs` (`UsageRecord`), `crates/rookery-adapters/src/wire.rs` (:61–70), `crates/rookery-server/src/scheduler.rs` (`Requirements` hard-coded 1024/512 at :460/:885, `settle_completed_reservations` :3151, `Snapshot.overrun` :3122), `crates/rookery-server/src/operator_api.rs` (`build_dry_run_report` :1384)
- Test: `crates/rookery-core/tests/preflight.rs`, `crates/rookery-server/tests/resilience_e2e.rs`

**Interfaces:**
- Produces:
  - `UsageReport` / `UsageRecord` gain `#[serde(default)]` `cached_input_tokens: Option<u64>`, `image_units: Option<u64>`, `tool_calls: Option<u64>`, `quota_units: Option<u64>` and `cumulative: bool`. The settlement path converts cumulative reports to incremental ones and never double-counts cache hits that are already included in input.
  - `pub struct Preflight { pub low: UsageVector, pub high: UsageVector, pub recovery_allowance: UsageVector, pub unknown: Vec<String>, pub roles: Vec<RoleName>, pub omitted_optional: Vec<String> }`
  - `pub fn preflight(inputs: &PreflightInputs) -> Preflight`. This is pure: no inference, no network.
  - `pub fn protected_reserve(remaining: &UsageVector, liabilities: &UsageVector, mandatory: &UsageVector) -> ReserveDecision`, which decides whether optional work may spend.
  - Settlement: `Consume` for the observed amount up to the hold, and `Release` for the remainder, exactly once per attempt through `record_usage_once`.

- [ ] **Step 1: Write failing tests:**
  - `ec05_reservation_race_no_double_debit_across_restart`
  - `ec06_dry_run_makes_zero_inference_calls` (the fake driver invocation count is 0) and `ec06_unknown_quota_stays_unknown`
  - `ec13_optional_work_deferred_when_reserve_needed`: remaining 10 000, mandatory 7 000, optional 4 000, so the optional work is deferred (the spec §8.2 example)
  - `cumulative_usage_converted_once`
  - `settlement_consumes_observed_releases_rest`
- [ ] **Step 2:** Expected: FAIL.
- [ ] **Step 3:** Implement. The dry-run report includes the `Preflight` ranges.
- [ ] **Step 4:** PASS. Run the full gate.
- [ ] **Step 5:** Commit: `Settle usage once per attempt and project preflight usage`.

### Task 11: Quality baseline, criteria ledger and efficiency profiles

**Files:**
- Create: `crates/rookery-server/src/efficiency.rs`, `tests/fixtures/quality/` (held-out fixtures), `crates/rookery-server/tests/efficiency_e2e.rs`
- Modify: `crates/rookery-core/src/domain/task.rs` (`#[serde(default)] criteria: Vec<Criterion>` with stable IDs alongside the existing `acceptance`), `crates/rookery-server/src/scheduler.rs` (concurrency ceiling, event-driven lead wake, repeated-call breaker)

**Interfaces:**
- Produces:
  - `pub struct Criterion { pub id: CriterionId, pub text: String /*authoritative wording*/, pub status: CriterionStatus, pub evidence: Vec<String>, pub revision: Option<String> }`, with `pub enum CriterionStatus { Pending, Passed, Failed, Blocked, Unverified }`
  - A task completes only if every criterion is `Passed`. A change to source, plan or environment resets the affected criteria to `Pending`.
  - `efficiency::Governor`: `fn may_start_turn(&self, run) -> bool` (uses `EfficiencyPolicy::effective_ceiling` and counts lead, workers, reviewers and local helpers), `fn should_wake_lead(&self, event) -> bool` (only decisions, blockers, changed requirements and synthesis requests), `fn repeated_call(&mut self, worker, call_digest) -> CallVerdict` (blocks after `max_repeated_calls_without_progress` identical calls without new evidence)
  - `rookery recovery simulate --fixture quality-baseline` records the baseline call counts and pass rates for the fixtures into `docs/verification-report.md`. **Capture the baseline in Step 1 before enabling any optimization** (spec "Applying this revision").

- [ ] **Step 1:** Add the fixtures. Include: a small fix with a hidden cross-file dependency, a late user correction, a long log with a mid-log failure, a seeded review defect, and a forced lead replacement. Record the baseline with all optimizations off. Commit the baseline numbers.
- [ ] **Step 2: Write failing tests:**
  - `ec01_idle_interval_zero_model_calls`
  - `ec02_small_fix_single_worker_high_risk_keeps_review`
  - `ec09_corrected_requirement_survives_lead_replacement` (un-ignore the test from Task 8)
  - `ec11_truncated_log_success_banner_does_not_pass`
  - `ec12_reviews_not_deduplicated`
  - `ec16_explicit_retest_and_flaky_rerun_both_run`
  - `ec15_critical_regression_blocks_optimization` (the comparison harness rejects a change that fixes 2 easy fixtures and loses 1 critical fixture)
- [ ] **Step 3:** Expected: FAIL. Implement.
- [ ] **Step 4:** PASS. Run the full gate.
- [ ] **Step 5:** Commit: `Track acceptance criteria and govern turns by efficiency profile`.

### Task 12: Operator surfaces

**Files:**
- Modify: `crates/rookery-core/src/api/operator.rs` (paths and DTOs), `crates/rookery-server/src/operator_api.rs`, `crates/rookery-cli/src/cli.rs` (`Command` :47, `usage` :410), `crates/rookery-cli/src/commands.rs`, `crates/rookery-cli/src/output.rs`, `crates/rookery-tui/src/lib.rs`, `dashboard/src/api/client.ts` and a new `dashboard/src/components/RecoveryView.tsx`
- Test: `crates/rookery-cli/tests/cli.rs`, `crates/rookery-server/tests/` (operator API), `dashboard` Vitest

**Interfaces:**
- Produces:
  - Endpoints: `GET /v1/routes/health`, `GET /v1/runs/{id}/recovery`, `POST /v1/runs/{id}/tasks/{task}/recovery/resume`, `POST /v1/recovery/simulate` (synthetic fixtures only; asserts no adapter launch), `GET /v1/runs/{id}/usage?by=task|route|phase|account`, `GET /v1/pools` (labels, member order, threshold, per-member state; never credentials).
  - CLI: `rookery routes health [--json]`, `rookery recovery status RUN_ID`, `rookery recovery resume RUN_ID TASK_ID`, `rookery recovery simulate --fixture <quota-exhaustion|quota-and-budget|quality-baseline>`, `rookery usage RUN_ID --by task|route|account`, `rookery pools show [--json]`. Run summaries show `healthy | degraded | blocked-on-dependencies | waiting-user | completed`. A predicted reset is labelled "estimated"; an unknown reset shows "unknown".
  - The TUI and web show the same data, read-only, plus a resume button for capacity-blocked tasks.
  - Changing a pool through any UI is impossible. Pools come only from machine config.

- [ ] **Step 1: Write failing tests:**
  - `cli_recovery_simulate_makes_no_provider_calls`
  - `cli_usage_by_account_attributes_pool_members`
  - `routes_health_shows_unknown_reset_as_unknown`
  - `pools_endpoint_never_returns_secrets` (canary)
  - `routes_health_shows_cap_and_unenforced_flag`: shows each binding's cap, its used fraction, and "unenforced" when `allow_unknown_usage` is on and usage is unknown
  - `resume_endpoint_requires_operator_token`
  - A Vitest test: `RecoveryView renders blocked reason and wake time`
- [ ] **Step 2:** Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** PASS: the full gate, `./dashboard/build.sh`, and `cd dashboard && npm test` (inside nix-shell).
- [ ] **Step 5:** Commit: `Expose route health, recovery, pools and usage breakdowns to operators`.

### Task 13: Verification report and docs

**Files:**
- Modify: `docs/verification-report.md`, `docs/HANDOVER.md`, `README.md` (an operator section on pools and resilience), `config/machine.example.toml`

- [ ] **Step 1:** Add one row to the verification report for each of RF-01..RF-15, AP-01..AP-05 and EC-01..EC-16. Each row gives the test name, the result, and what remains live-unverified. RF-10 is a long parallel run with a quota event, restart and restored provider; run it as `rf10_long_run_restart_restore`, added to `resilience_e2e.rs` in this task.
- [ ] **Step 2:** Run an opt-in live check only if the operator authorizes it: one tiny Claude Code turn through the proxy on the single existing account, confirming pass-through (no switch). Mark the two-account switch as "live gate unverified (one account per provider)".
- [ ] **Step 3:** Run the full gate and record the counts.
- [ ] **Step 4:** Commit: `Record resilience and account-pool verification status`.

---

## Self-review notes

- Spec coverage:
  - §7.1 → Tasks 1–2
  - §7.2 → Task 5
  - §7.3 → Task 8
  - §7.4 → Task 3
  - §7.5 → Tasks 4, 6, 7
  - §7.6 → Task 7
  - §7.7 → Tasks 3, 5, 7, 9; §7.8 (usage caps) → Tasks 3, 5, 7, 9, 12
  - §8 persistence/CLI → Tasks 4, 12
  - §8.1 → Tasks 10–11
  - §8.2 → Task 11
  - Package A mapping → this plan plus the two mapping reports summarized in the File Structure line refs
  - GUI-specific failover (RF-09) is in the computer-use plan.
- Exhaustive enums (`FailureAction`, `TaskState`, `WaitReason`) are untouched. The new wait reasons live in `RecoveryWait`.
- Recommended order: 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8 → 10 → 11 → 9 → 12 → 13. Task 9 can run in parallel with Tasks 10–11 because it touches different files, except for the scheduler binding: land its scheduler hunk last.
