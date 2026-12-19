# Verification report

Evidence from the local Linux checkout, 2026-12-19. This is a development build.
No release has been published. The checks below use disposable fixtures.
A passing component check does not establish a live provider result.

Run Rust commands from the repository root with `nix-shell --run` and
`CARGO_BUILD_JOBS=3`. Run one Cargo command at a time. At a607ee2,
`cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`
and `cargo test --workspace --locked` passed (153 passed, two opt-in tests ignored).
On e67bac4, `npm test` in dashboard passed 19 tests and `npm run build` succeeded.

## Acceptance evidence

Each Rust test name below can be passed as a filter after
`cargo test --workspace --locked`. The table distinguishes component evidence
from tests that still need a configured daemon, accounts or isolated hosts.

| Gate | Evidence | Remaining verification |
| --- | --- | --- |
| Native baseline | Five fake protocols passed serial_turns_and_resume | Verify attended identity and billing per account |
| Direct messaging | durable_delivery_and_snapshot passed | Live exchanges across four harnesses |
| Dynamic spawning | bundle_rolls_back_and_task_cas_is_audited passed | Lead request through daemon and assigned checkout |
| Adaptive routing | Core routing suite passed | Calibrate actual task families |
| Escalation and budgets | stale_dispatch_cannot_reuse_quota_or_settled_spend passed | Live quota reporting |
| Plan review and clarification | Planning suite and immutable_revisions_invalidate_approvals passed | Two distinct live models |
| Review disabled | off_auto_on_and_mandatory_review_modes passed | Observe provider invocation counts |
| Input and data authorization | Security suite and scope_restore_requires_current_local_operator_approval passed | Worker channel isolation |
| Dashboard | TestBackend and Vitest passed | Interactive daemon controls |
| Portable install | Temporary-prefix install, upgrade and rollback passed | Install, import and rebind on a second machine |
| Two accounts | Unverified | Requires two authorized accounts of one provider |
| Isolation | OCI argument checks and fake VM launcher passed | Cross-runtime marker and egress tests |
| Parallel editing | reviewed_tips_only passed | Concurrent live workers |
| Review loop | Plan findings exercised | Independent commit review of deliberate defect |
| Restart | abrupt_exit_releases_lock_and_preserves_wal and scoped_launch_and_replacement passed | Daemon crash during active work |
| Limit handling | quota_refusal_and_unknown_denials_never_rotate_accounts passed | Daemon pause during provider outage |
| Cancellation | group_kill_is_concurrent_with_wait passed | Full run cancellation and patch retention |
| Secret handling | Redaction suite and rejects_unredacted_provider_text_before_writing passed | Check complete run artifacts |
| Local-only inference | local_routes_fail_closed passed | Block public egress and observe inference |
| Hybrid swarm | Individual fake sessions passed | Combined four-provider run |
| Local saturation | inference_pool_is_shared_across_runs passed | Live queuing under load |

The opt-in version and Qwen checks are defined in tests/live/adapters.rs.
Use only disposable assignments and explicitly authorized accounts.
An advertised local model does not attest the route used for a turn.
