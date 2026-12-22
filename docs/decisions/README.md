# Architecture decision records

Short, numbered records of non-obvious decisions (`NNNN-title.md`). Status is
`Accepted` unless superseded; supersede by adding a new ADR rather than
rewriting history.

| ADR | Decision |
| --- | --- |
| [0001](0001-workspace-and-crate-boundaries.md) | Seven-crate Cargo workspace; `rookery-core` owns all contracts |
| [0002](0002-async-trait-for-object-safe-contracts.md) | `async-trait` for adapter/runtime/store traits |
| [0003](0003-identifiers-and-timestamps.md) | Prefixed UUIDv7 IDs, validated names, millisecond UTC timestamps |
| [0004](0004-provider-harness-separation.md) | Provider (identity/inference) is separate from harness (CLI protocol) |
| [0005](0005-config-authorization-and-digests.md) | Conservative manifest authorization; canonical-JSON SHA-256 digests |
| [0006](0006-errors-and-exit-codes.md) | Typed errors, API error codes and portable exit codes |
| [0007](0007-redaction.md) | Pattern + registered-secret redaction, applied at the tracing writer |
| [0008](0008-adapters-spawn-through-runtime.md) | Adapters spawn processes only through a runtime-bound launcher |
| [0011](0011-runtime-boundaries.md) | Runtime ownership, isolated worker channels and restart reconciliation |
| [0014](0014-sqlite-store.md) | SQLite locking, transactions, record encoding and backup |
| [0015](0015-daemon-dispatch-and-events.md) | Daemon startup, worker process identity, calibration and durable SSE ordering |
| [0016](0016-resilience-and-account-pooling.md) | Quota failover within pools, typed incidents, recovery records outside `TaskState` |
| [0017](0017-efficiency-stays-opt-in.md) | Efficiency profiles stay opt-in; the release gate needs repeated metered trials |
| [0018](0018-checkpoint-credential-gate.md) | Checkpoint capture gates on a high-confidence credential detector (amends R17/R18), bounded scan, operator exits |
