# Verification report

Evidence from the local Linux checkout, 2026-12-20. This is a development build.
No release has been published. The checks below use disposable fixtures.
A passing component check does not establish a live provider result.

Run Rust commands from the repository root with `nix-shell --run` and
`CARGO_BUILD_JOBS=3`. Run one Cargo command at a time. The integrated checkout passed
`cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`
and `cargo test --workspace --locked` (195 passed, two opt-in tests skipped by default and passed separately).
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
