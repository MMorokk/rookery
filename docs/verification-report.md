# Verification report

Evidence from the local Linux checkout, 2026-12-20. This is a development build.
No release has been published. The checks below use disposable fixtures.
A passing component check does not establish a live provider result.

Run Rust commands from the repository root with `nix-shell --run` and
`CARGO_BUILD_JOBS=3`. Run one Cargo command at a time. The integrated checkout passed
`cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`
and `cargo test --workspace --locked` (557 passed in 43 suites, 2 ignored, after the final-review fixes of 2026-12-22; the two opt-in tests are skipped by default and passed separately).
`./dashboard/build.sh` built the web client and `cd dashboard && npm test` passed 19 tests.
After building the assets, `cargo test --locked -p rookery-server --features embed-dashboard --test api_and_broker` passed seven tests.

The [local smoke session](../README.md) used fresh temporary config, state and workspace directories.
The CLI initialized the example project, started the daemon, listed profiles, resolved all three
feature team roles on a dry run, exported seven portable files, previewed the import and stopped
the daemon. In a separate session the CLI started the embedded build on demand.
An HTTP client retrieved the HTML and JavaScript, checked the content security policy, exchanged
a bootstrap code for a cookie, read authenticated daemon status and confirmed that replay returned 401.

## Acceptance evidence

Each Rust test name below can be passed as a filter after
`cargo test --workspace --locked`. The table distinguishes component evidence
from tests that still need a configured daemon, accounts or isolated hosts.

| Gate | Evidence | Remaining verification |
| --- | --- | --- |
| Native baseline | Five fake protocols passed serial_turns_and_resume | Verify attended identity and billing per account |
| Direct messaging | worker_api_and_mcp_boundaries_and_messaging passed | Live exchanges across four harnesses |
| Dynamic spawning | e2e_dynamic_spawning_and_pause_stop_patch_retention passed | Live lead request |
| Adaptive routing | Core routing suite passed | Calibrate actual task families |
| Escalation and budgets | stale_dispatch_cannot_reuse_quota_or_settled_spend passed | Live quota reporting |
| Plan review and clarification | e2e_independent_review_precedes_approval_and_writer_dispatch and operator_api_profiles_scopes_routing_plans_and_sse_resume passed | Two distinct live models |
| Review disabled | e2e_planner_worker_submits_approved_plan_then_writer_runs and off_auto_on_and_mandatory_review_modes passed | Observe provider invocation counts |
| Input and data authorization | Security suite and scope_restore_requires_current_local_operator_approval passed | Worker channel isolation |
| Dashboard | TestBackend, Vitest and loopback session check passed | Interactive daemon controls |
| Portable install | Temporary-prefix install, upgrade, rollback and hostile archive checks passed | Install, import and rebind on a second machine |
| Two accounts | Unverified | Requires two authorized accounts of one provider |
| Isolation | OCI argument checks and fake VM launcher passed | Cross-runtime marker and egress tests |
| Parallel editing | reviewed_tips_only passed | Concurrent live workers |
| Review loop | Plan findings exercised | Independent commit review of deliberate defect |
| Restart | e2e_restart_reconciliation_marks_interrupted_and_requeues_messages and e2e_crash_triggers_bounded_single_replacement passed | Daemon crash during active work |
| Limit handling | e2e_quota_exhaustion_pauses_without_fallback passed | Live provider outage |
| Cancellation | e2e_dynamic_spawning_and_pause_stop_patch_retention passed | Guest cancellation |
| Secret handling | Redaction suite and rejects_unredacted_provider_text_before_writing passed | Check complete run artifacts |
| Local-only inference | local_routes_fail_closed and live::disposable_qwen_turn passed | Block public egress and observe inference |
| Hybrid swarm | Individual fake sessions passed | Combined four-provider run |
| Local saturation | e2e_local_inference_saturation_queues_without_cloud_fallback passed | Live queuing under load |

## Fixture and live checks

`cargo test --locked -p rookery-server --test scheduler_e2e` exercises the disposable
`format_cents` project using a protocol fake. The operator supplies a committed test suite.
The fake worker implements and commits the function in its assigned Git checkout. The test
checks the commit, the original test content and the recorded usage, then reruns the tests
there. Two additional tests submit a plan through a coordinator worker, approve
the exact revision through the operator API and run the writer. With review enabled,
a separate fake model and account review the revision before approval. With review
disabled the coordinator submits directly for approval. This covers a single writer. Independent multi-provider authorship and review of
the integrated commit remain unverified.

The opt-in version and Qwen checks are defined in tests/live/adapters.rs.
Use only disposable assignments and explicitly authorized accounts.
An advertised local model does not attest the route used for a turn.


With the opt-in environment variables and executable paths documented in
`tests/live/adapters.rs`, run `cargo test --locked -p rookery-fake-drivers --test protocols live::installed_versions -- --ignored`
or `cargo test --locked -p rookery-fake-drivers --test protocols live::disposable_qwen_turn -- --ignored`.
Both tests passed separately using the workspace test binary. The version probe covered
Claude Code, Codex, Antigravity, Qwen Code and OpenCode. The disposable Qwen Code
turn used local Ollama at `127.0.0.1:11434` with `qwen3.5:4b` and returned exactly
`LOCAL_OK`. This check did not block public egress or exercise tool calls.
The release workflow and a production release build have not been exercised on GitHub.

## Resilience and account pooling (Tasks 1-13)

Evidence from the `resilience` branch, 2026-12-22. IDs come from
`docs/computer-use-and-resilience-plan.md` section 10. Tests are Rust test names; most live in
`crates/rookery-server/tests/resilience_e2e.rs` (marked "e2e"). All use fake drivers, a fake clock
and disposable Git repositories: no provider, account or network was contacted.
The full-gate counts for this section are in "Resilience gate" below.

**Live checks.** The opt-in live check (one tiny Claude Code turn through the account proxy on the
single existing account, confirming pass-through) was **not run**: the operator has not authorized
any live request. Result: live gate unverified (not authorized). The two-account switch is live gate
unverified (one account per provider). Tier 1 (in-session switching through the proxy) is dormant:
every harness is `ProxyCompat::Unverified`, so route switching (tiers 2 and 3) is the active path.
The Step 0 findings and the attended checklist that would move a harness to `Verified` are in
[the account proxy contract](contracts/account-proxy.md).

| ID | Test(s) | Result | Remaining live-unverified |
| --- | --- | --- | --- |
| RF-01 | e2e `rf01_quota_mid_task_replaced_others_continue` | passed | Real provider quota event. |
| RF-02 | e2e `rf02_lead_exhausted_replacement_acks_revision_tasks_continue`, `rf02_acked_lead_survives_restart`, `rf02_restart_mid_handover_resumes_the_handover`, `rf02_stale_lead_token_rejected` and further `rf02_*` restart and handover cases | passed | Live lead exhaustion on a real harness. |
| RF-03 | e2e `rf03_reviewer_replaced_independent_same_sha`, `rf03_plan_reviewer_replaced_same_revision`, `rf03_no_reviewer_blocks_merge_not_tests` | passed | Two distinct live reviewer models. |
| RF-04 | e2e `rf04_all_cloud_exhausted_uses_authorized_local` | passed | Real local backend under load. |
| RF-05 | e2e `rf05_all_unavailable_then_capacity_wakes_without_run_restart`, `gh03_all_providers_exhausted_tasks_wait_checkpointed_then_resume_on_other_provider` | passed | Real capacity restoration. |
| RF-06 | e2e `rf06_local_only_and_unapproved_paid_never_selected`; core `pool_switch_respects_local_only_and_strict_pin`, `disallowed_destination_never_ranked` | passed | None beyond fixtures. |
| RF-07 | e2e `rf07_retry_after_honored_no_busy_loop`, `ec05_reservation_race_no_double_debit_across_restart`, `ap01_no_pool_no_rotation` | passed | Real shared-quota provider behaviour. |
| RF-08 | e2e `rf08_refusal_and_ambiguous_denial_never_fail_over` | passed | Real provider refusal text and codes. |
| RF-09 | No automated test. The GUI lease belongs to the computer-use plan, which is not built here. | not covered | All of it. |
| RF-10 | e2e `rf10_long_run_restart_restore` (three parallel lanes, a quota event on two, a daemon restart while they wait, restore, completion) | passed | Long live run with real QA. The fixture has no dependent task, no real QA stage and one route. |
| RF-11 | e2e `rf11_racing_handlers_one_attempt` | passed | Real sole-worker exhaustion. |
| RF-12 | runtime `restores_staged_unstaged_binary_deleted_untracked_modes`, `capture_after_silent_exit`, `corrupt_manifest_blocks_restore_and_preserves_source` | passed | A real worker killed mid-edit. |
| RF-13 | e2e `rf13_deadline_before_reset_expires`, `rf13_cancel_during_wake_not_resurrected`; core `retry_after_seconds`, `retry_after_http_date`, `retry_after_edge_cases`. The restart leg is covered only by `rf10_long_run_restart_restore`. | passed | Real Retry-After headers. |
| RF-14 | core `failover_is_order_independent` (64 property cases), `failover_excludes_cooling_buckets` | passed | None beyond fixtures. |
| RF-15 | e2e `rf15_crash_between_submission_and_receipt_needs_reconciliation` | passed | A real external submission. |
| AP-01 | e2e `ap01_no_pool_no_rotation`; core `no_pool_never_selects_same_provider_other_account` | passed | Two live accounts of one provider. |
| AP-02 | account_proxy `ap02_threshold_switches_member_same_session` | passed on a fake proxy-compatible harness | Dormant: no harness is `Verified`. Needs the attended checklist and two accounts. |
| AP-03 | e2e `ap03_pool_route_switch_counts_failover` | passed | Two live accounts of one provider. |
| AP-04 | e2e `ap04_pool_exhausted_switches_provider` | passed | Live provider switch. |
| AP-05 | account_proxy `ap05_rejects_local_only_project`, `ap05_rejects_missing_or_wrong_worker_token`. No test asserts "manifest pool ignored and reported": the manifest schema has no pool field. | passed (partial) | Proxy against a real API. |
| AP-06 | account_proxy `ap06_proxy_enforces_cap_per_request`, `ap06_cap_reached_without_eligible_member_refuses_and_hands_off`; e2e `ap06_cap_reached_mid_run_stops_new_turns_and_fails_over`, `ap06_overshoot_reported_not_hidden`; core `capped_account_at_cap_rejected_operator_cap`, `capped_unknown_usage_rejected_unless_allowed`, `manifest_cannot_loosen_resilience` | passed | Real account usage reporting. |
| EC-01 | e2e `ec01_idle_interval_zero_model_calls` | passed | Metered live idle interval. |
| EC-02 | e2e `ec02_small_fix_single_worker_high_risk_keeps_review` | passed | Live profiles. |
| EC-03 | No automated test (code index and access revocation are not built). | not covered | All of it. |
| EC-04 | No dedicated test. Handoff-note and checkpoint resume behaviour is covered by the `rf8b_*` tests, not by an interrupted-action compaction case. | not covered | Compaction of a live context. |
| EC-05 | e2e `ec05_spend_race_near_the_limit_never_overcommits`, `ec05_reservation_race_no_double_debit_across_restart` | passed | Real spend reporting. |
| EC-06 | e2e `ec06_dry_run_makes_zero_inference_calls`; core `ec06_unknown_quota_stays_unknown` | passed | An opaque native harness live. |
| EC-07 | No automated test (static GUI and leases belong to the computer-use plan). | not covered | All of it. |
| EC-08 | efficiency_e2e `quality_baseline_record`, `verified_optimizations_pass_the_gate_against_the_baseline`. Simulated decision counts, one trial, release gate `provisional`. | partial | Metered repeated live trials. See the quality baseline below. |
| EC-09 | e2e `ec09_corrected_requirement_survives_lead_replacement` | passed | Live lead and compaction. |
| EC-10 | No automated test. | not covered | All of it. |
| EC-11 | efficiency_e2e `ec11_truncated_log_success_banner_does_not_pass`. Scripted harness (`efficiency/quality.rs`): proves the release gate rejects such a candidate, not what the daemon does. Covers the truncated log with a success banner only; the required-test-skipped half has no test. | passed (simulation), partial | Live verification logs; the skipped-test case. |
| EC-12 | efficiency_e2e `ec12_reviews_not_deduplicated`. Scripted harness (`efficiency/quality.rs`): proves the release gate rejects such a candidate, not what the daemon does. | passed (simulation) | A live reviewer finding a seeded defect; daemon review deduplication. |
| EC-13 | core `ec13_optional_work_deferred_when_reserve_needed`, `ec13_reserve_is_subtracted_once_and_a_shortfall_is_reported` | passed | Live failover reserve. |
| EC-14 | No automated test (visual assertion belongs to the computer-use plan). | not covered | All of it. |
| EC-15 | efficiency_e2e `ec15_critical_regression_blocks_optimization`. Scripted harness (`efficiency/quality.rs`): proves the release gate rejects such a candidate, not what the daemon does. | passed (simulation) | Metered live trials. |
| EC-16 | efficiency_e2e `ec16_explicit_retest_and_flaky_rerun_both_run`. Scripted harness (`efficiency/quality.rs`): proves the release gate rejects such a candidate, not what the daemon does. | passed (simulation) | Live flaky suite. |

`rf10_long_run_restart_restore` waits on records only (recovery state, task state, run state) and
drives time with the fake clock. It fails if the restore step is removed (the run never completes,
verified by deleting the mode flip) and asserts that the restart launches no worker before the
reset, that each affected lane is retried exactly once on its own route and that no failover is
counted.

### Resilience gate

On the `resilience` branch, with `CARGO_BUILD_JOBS=3`: `cargo fmt --all --check` and
`cargo clippy --workspace --all-targets -- -D warnings` were clean, and
`cargo test --workspace --locked` passed 542 tests with 0 failed and 2 opt-in tests ignored
(the live adapter checks). That is the third full run. The first two each failed once under load
(host load average about 11 on 16 cores) and the same tests passed alone, repeatedly:

- Run 1: `rf11_racing_handlers_one_attempt` (timed out waiting for daemon state). Passed alone 6 of 6.
- Run 2: `lead_and_reviewer::rf02_stale_lead_token_rejected` (launch failure "adapter Transport") and
  `usage_settlement::resumed_launch_cost_total_above_the_high_water_is_debited_whole`. Both passed
  alone 4 of 4.

These are load-sensitive flakes, not fixed here. `rf11_racing_handlers_one_attempt` and
`usage_settlement::resumed_launch_cost_total_above_the_high_water_is_debited_whole` are new additions to the
known list (alongside the `rf02_*`, `i1`, `ap04`, `rf8b_*` and settlement restart tests).
`rf10_long_run_restart_restore` passed 9 of 9 isolated runs and in every full run.

<!-- quality-baseline:start -->
## Quality baseline (spec 8.2)

Recorded with every optimization off, before any was enabled, by the
deterministic harness over `tests/fixtures/quality/` (record again with
`ROOKERY_RECORD_BASELINE=1 cargo test --locked -p rookery-server --test efficiency_e2e quality_baseline_record`).

**Simulated, single trial.** Every count below is a scripted decision
count from one deterministic simulation, not metered provider usage. The
simulation plays the daemon's governor, ledger and check verdicts but no
model: it cannot show that a real model needs fewer turns. A blocked
repeated call counts as run (the harness reports a call after it ran).
The release gate therefore answers `provisional`: efficiency stays opt-in
until metered, repeated live trials show the saving (ADR 0017; live gate
unverified).

### Baseline (all optimizations off)

| Fixture | Family | Severity | Pass | Completed | Model calls | Tool calls | Peak turns | Blockers |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| hidden-cross-file | small-fix | Critical | yes | yes | 7 | 5 | 1 | 0 |
| late-correction | requirements | Critical | yes | yes | 7 | 0 | 1 | 0 |
| long-log-mid-failure | verification | Critical | yes | no | 1 | 0 | 1 | 0 |
| seeded-review-defect | review | Critical | yes | yes | 6 | 0 | 1 | 0 |
| forced-lead-replacement | coordination | Critical | yes | yes | 11 | 0 | 3 | 0 |
| retest-and-flaky | verification | Normal | yes | yes | 1 | 3 | 1 | 0 |
| idle-parallel-run | monitoring | Normal | yes | yes | 12 | 0 | 6 | 0 |

Passed 7 of 7; model calls 45; tool calls 8; provider round trips per accepted goal 8.83.

### Verified optimizations (event_driven, repeated_call_breaker, concurrency_ceiling)

| Fixture | Family | Severity | Pass | Completed | Model calls | Tool calls | Peak turns | Blockers |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |
| hidden-cross-file | small-fix | Critical | yes | yes | 7 | 4 | 1 | 1 |
| late-correction | requirements | Critical | yes | yes | 5 | 0 | 1 | 0 |
| long-log-mid-failure | verification | Critical | yes | no | 1 | 0 | 1 | 0 |
| seeded-review-defect | review | Critical | yes | yes | 6 | 0 | 1 | 0 |
| forced-lead-replacement | coordination | Critical | yes | yes | 8 | 0 | 3 | 0 |
| retest-and-flaky | verification | Normal | yes | yes | 1 | 3 | 1 | 0 |
| idle-parallel-run | monitoring | Normal | yes | yes | 8 | 0 | 4 | 0 |

Passed 7 of 7; model calls 36; tool calls 7; provider round trips per accepted goal 7.17.

Release gate against the baseline: `{"decision":"provisional","reasons":["baseline rests on a single trial; repeated trials are required","baseline has no provider telemetry (simulated decision counts)","candidate rests on a single trial; repeated trials are required","candidate has no provider telemetry (simulated decision counts)"]}`.
<!-- quality-baseline:end -->
