**Important #1: the local-only policy rule is weaker in the engine than in `authorize`. ADDRESSED.**
- One source of truth now exists in `crates/rookery-core/src/config/access.rs`.
  - `MachineConfig::profile_is_local` and `route_is_local` (access.rs:329–351) return true only when the provider is non-cloud *and* the local model has `local_inference_only = true`.
  - `profile_access_problems` and `route_access_problems` (access.rs:355–449) check the allowlist, binding, billing mode, the route's `allowed_projects`, the route's local-model `allowed_projects`, and local-only.
- Both callers now delegate to it:
  - `authorize::Ctx::check_profile` and `check_route` (authorize.rs, diff 503–610).
  - `PolicyEngine::check_profile` and `check_route` (policy.rs, diff 1630–1691).
- `check_data_destination` now takes `&RouteId` and delegates to `check_route` (diff 1718).
- `check_provider` is documented as a coarse pre-filter only (diff 1638).
- `validate_project` now rejects non-local profiles (machine.rs, diff 735–743) and non-local routes (diff 748–758) in local-only projects.
- `RouteEntry` gains `local_inference_only`, and `is_local()` requires it (catalog.rs, diff 1093–1106). It is populated from `route_is_local` (machine.rs, diff 713).
- Tests:
  - `tests/policy.rs::engine_local_only_rule_matches_authorize_for_remote_local_routes` (diff 2166). It sets up a remote endpoint with `local_inference_only = false` in `private-demo` and checks engine profile, route and destination, the router entry, and `authorize`.
  - `local_only_project_cannot_list_a_remote_local_route` (diff 2154).
  - `engine_enforces_route_and_local_model_project_allowlists` (diff 2225).
- Residual inconsistency, fail-closed: see new issue N1.

**Important #2: message deduplication is not scoped by sender, and a reused key with different content is silently accepted. ADDRESSED.**
- The dedup scope is now `(run_id, sender, idempotency_key)`. `NewMessage::dedup_key()` is at message.rs, diff 1197.
- `Message::matches_request` (diff 1221–1230) compares run, sender, key, recipient, task, correlation, kind and body.
- The store contract requires `StoreError::Conflict` on a content mismatch:
  - module doc in `traits/store.rs`, diff 1746–1748
  - `enqueue_message` doc, diff 1777–1781
- `worker-api.md` documents a 409 on mismatch (diff 2452–2456).
- Test: `domain::message::tests::dedup_is_sender_scoped_and_content_checked` (diff 1308) covers another sender, another body and another recipient.

**Important #3: workers can label their own messages as operator or daemon messages. ADDRESSED.**
- `SendMessageRequest.kind` is now `Option<PeerMessageKind>`, which allows only `direct`, `question` and `answer` (api/worker.rs, diff 244–284).
- The only conversion is `From<PeerMessageKind> for MessageKind`.
- Test: `serde_roundtrip::workers_cannot_send_operator_or_system_messages` (diff 2297) checks that `operator` and `system` fail to deserialize.
- The doc's status code is wrong: see new issue N3.

**Important #4: local inference reservations are counted per run, but the GPU pool is machine-wide. ADDRESSED.**
- `ReservationKind::InferenceSlot.pool` is now `LocalModelRef` (budget.rs, diff 963–967).
- `BudgetLimits.inference_pools` is `BTreeMap<LocalModelRef, u32>`. It is filled from `MachineConfig::inference_pool_limits()`, which reads each model's `max_concurrent` (machine.rs, diff 685–690).
- `BudgetLimits::admits` (diff 1017–1067) is the reference rule:
  - inference slots are counted across all runs for the pool;
  - an unknown pool admits nothing;
  - worker slots and spend are counted per run.
- The `BudgetStore::reserve` contract (diff 1841–1844) and the module doc (diff 1750–1753) require atomicity across all runs.
- Tests:
  - `tests/budget.rs::inference_pool_is_shared_across_runs` covers run A filling the pool so that run B is refused, released slots not counting, and an unknown pool being refused.
  - `worker_slots_and_spend_are_per_run`.
- The Task 2 contract test for two runs competing is still Task 2's job. `admits` gives it the reference rule.
- See new issue N2 (currency).

**M1: three required tools are unpinned, and the report's reason is wrong. ADDRESSED.**
- `config/dependencies.lock.toml` pins codex 0.174.0, antigravity 1.5.21 and qwen-code 0.28.7 (diff 128, 136, 144). All remain `verified = false`.
- `DependencyLock` validation now requires a version on every harness tool (deps.rs, diff 652–657).
- The fix report corrects the original wrong reason ("these tools *are* installed in the nix shell").
- Tests: `config::examples_and_dependency_lock_validate` asserts the pins (diff 1955–1962), and `config::harness_tools_must_pin_a_version` (diff 1966).

**M2: digests change whenever an optional field is added. ADDRESSED, by a different mechanism.**
- Instead of requiring `skip_serializing_if`, canonical JSON now omits object members that are `null`, `[]` or objects made only of such members (`digest.rs` `is_absent` and `write_canonical`, diff 862–875).
- `PlanRevision.digest_schema` (plan.rs, diff 1373–1375) and `SecurityScope.digest_schema` (security.rs, diff 1515–1517) default to 1. `verify_digest` rejects unknown schemas (diff 1419, 1532–1534).
- ADR 0005 §7, `AGENTS.md` and `core-contracts.md` document the rule.
- I checked every current digested type for null/`[]` ambiguities the new rule could collapse:
  - `ScopeDocument`, `PlanBasis`, `PlanContent`, and `VersionInput`/`ProjectPolicy`/`SecurityPresetConfig`.
  - None has an `Option<Vec>` or `Option<Map>` field.
  - No map has values that could be empty.
  - Bool fields are never omitted, so `SecurityPresetConfig` cannot collapse to absent.
  - No existing values collide.
- The golden value was re-baselined before anything was persisted, which is acceptable.
- Tests: `digest::tests::added_optional_or_empty_members_do_not_change_the_digest` and `plan_digest::additive_fields_do_not_change_existing_digests` (diff 2028).
- Remaining limitation, a minor note rather than a defect: `compute_digest` hard-codes the current schema. After a deliberate schema bump, older revisions are still refused rather than verified under their own schema. The docs say this explicitly ("never verifies").

**M5: the inbox cursor defeats redelivery. ADDRESSED.**
- `Message::requeued(next_sequence)` (message.rs, diff 1234–1249) moves a message from `Delivered` to `Pending` with a strictly higher sequence and keeps its `MessageId`.
- `requeue_unacked` must assign sequences the same way (store.rs, diff 1814–1817).
- Also documented on `inbox` (diff 1791) and in `worker-api.md` (diff 2461–2464).
- Test: `domain::message::tests::requeue_moves_message_past_cursor` (diff 1335).

**M8: no endpoint issues the web bootstrap code. ADDRESSED.**
- `paths::AUTH_BOOTSTRAP_CODE = "/v1/auth/bootstrap-code"` requires the operator bearer token; cookies are not accepted (operator.rs, diff 170–172).
- `BootstrapCodeResponse` has a `Debug` impl that hides the code (diff 202–217), and `BOOTSTRAP_CODE_TTL_SECS = 60` (diff 195).
- `operator-api.md` is updated (diff 2375–2381, 2402).
- Test: `serde_roundtrip::bootstrap_code_endpoint_exists_and_hides_code` (diff 2321).

**M9: a checkpoint stop can't finish in `Interrupted` from `Stopping`. ADDRESSED.**
- `(Stopping, Canceled | Failed | Interrupted)` (run.rs, diff 1448).
- Asserted in `domain::run::tests::lifecycle` (diff 1470–1473).
- The doc for `StopMode::Checkpoint` (operator.rs:174) now matches the transition table.

## Test evidence
- The fix report names a covering test for every finding (listed above).
- It shows the gate command with `CARGO_BUILD_JOBS=3`: fmt OK, clippy clean, 102 passed / 0 failed, with per-binary counts.
- I did not re-run anything. No specific doubt required a focused run.

## New issues in fix diff

Critical: none. Important: none.

**N1 (Minor): `RouteEntry::is_local()` / `route_is_local` ignore the profile's own local model, so the router's "local" can disagree with the policy engine (fail-closed).**
- **Where:**
  - `config/access.rs:341–351` (`route_is_local`)
  - `config/machine.rs` `route_entry` (diff 713)
  - `domain/catalog.rs` (diff 1093–1096)
- **What:**
  - Validation allows a route's `model_ref` to differ from its binding's `model_ref` (`machine.rs:503–523`).
  - `route_is_local` checks only the route's model.
  - `route_access_problems` additionally requires `profile_is_local` (via `profile_access_problems`).
- **Effect:**
  - Take a route whose model is `local_inference_only = true` under a profile whose default model is remote.
  - `RouteEntry::is_local()` is true, but `PolicyEngine::check_route` denies it with `LocalOnlyViolation`.
  - Data never leaks, because the engine is stricter. But the Task 3 router may offer local-only candidates that the policy then rejects.
  - The doc comments ("runs under a local profile", "Equals `route_is_local`") suggest a single predicate, which is not quite what the code does.
- **Fix:** Make `route_is_local` require `self.profile_is_local(&r.profile)` instead of only `!b.provider.is_cloud()`. Then the router predicate and the engine are identical.

**N2 (Minor): `BudgetLimits::admits` ignores currency for `Spend`.**
- **Where:** `domain/budget.rs`, `admits`, `Spend` arm (diff 1049–1063).
- **What:** It sums `amount.micros` for every held `Spend` reservation and compares the total with `max_spend_usd_micros`, without checking `Money.currency`.
- **Effect:**
  - A EUR (or other non-USD) estimate is counted as USD micros.
  - `PolicyEngine::check_spend` treats non-USD as `RequireApproval` (`policy.rs:248`), so this "reference rule" disagrees with the engine.
  - Task 2 would copy it into SQL.
- **Fix:** In `admits`, refuse a non-USD request (or return an error that tells the caller to convert it first), and sum only USD holds. Add a test case for this.

**N3 (Minor): `worker-api.md` promises "`400 validation`" for `operator`/`system` kinds, but no `validation` error code exists, and Axum's default `Json` rejection for this case is 422.**
- **Where:** `docs/contracts/worker-api.md` (diff 2457–2460), and the `ErrorCode` enum (`error.rs:80–101`: the code is `bad_request`).
- **Effect:** Task 7 may ship a 422 with a non-`ApiError` body, or invent a code.
- **Fix:** Say "`400 bad_request` (the server maps JSON deserialization rejections to `ApiError`)".

**N4 (Minor): `PeerMessageKind` is not `#[non_exhaustive]`, while `MessageKind` is (`domain/message.rs:61`).**
- **Where:** `api/worker.rs:126–136`.
- **Effect:** ADR 0001 says growing enums are `#[non_exhaustive]`. Adding a peer kind later would break downstream exhaustive matches.
- **Fix:** Add `#[non_exhaustive]`. The `From` impl is in-crate, so it is unaffected.

**Commit b400c0c (`APP_NAME`, `ENV_PREFIX`, directory conventions): no problems.**
- `lib.rs:32–37`, `AGENTS.md` and ADR 0001 are consistent.
- No `swarmctl` / `SWARM_` / `swarm-*` names remain outside the spec and ADR 0001's note on the old names.

## Out-of-Scope Observations
- `route_access_problems` checks `allowed_projects` only on the *route's* local model (access.rs:426–435). The *binding's* `model_ref` model allowlist is never checked, for either profiles or routes. This is the same as the old `authorize` behavior, so it is not a regression.
- `check_provider` stays public and its name reads like a decision. `tests/policy.rs::local_only_rule` still uses it for the cloud cases. Its doc now marks it as a pre-filter. Consider `pub(crate)` or a rename when Task 3 starts using the engine.
- Deferred Minors M3, M4, M6, M7, M10 and M11 are still open, as the instructions intended. M11 (build jobs) is partly moot because the fix-round gate ran with `CARGO_BUILD_JOBS=3`.

## Verdict
**Approved.** All four Important findings and the five targeted Minors are addressed, with tests and documentation. The four new issues (N1–N4) are Minor. Each is a small, additive change to core or docs that can be folded into the next touch of `rookery-core`. None of them lets data leave a local-only project or weakens authorization.
