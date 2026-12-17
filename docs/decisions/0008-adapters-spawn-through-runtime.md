# 0008 — Adapters spawn processes only through the runtime

Status: Accepted (Task 1)

## Context
Some harnesses keep one long-lived process per session (Codex app-server,
Claude stream-json); others run one process per turn (Qwen Code headless
first version). The runtime manager must track every process for whole-tree
termination, environment scrubbing and isolation.

## Decision
`ProviderAdapter::start` receives an `Arc<dyn ProcessLauncher>` bound to the
worker's workspace (`BoundLauncher` over the `RuntimeManager`). Adapters
build a `CommandSpec` (argument array, explicit env, cwd) and call
`launcher.spawn`; they never use `std::process`/`tokio::process` directly.
A session is split into `SessionControl` (`&self` methods) and an event
stream so control and consumption run concurrently. Approval requests are
surfaced as events and answered only after the policy engine/operator
decides.

## Consequences
Per-turn and persistent harnesses share one contract; restart reconciliation
uses `ProcessIdentity` (pid + start marker / container ID), never a bare PID.
