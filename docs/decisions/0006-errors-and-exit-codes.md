# 0006 — Errors, API error codes and exit codes

Status: Accepted (Task 1)

- Each contract has its own `thiserror` error: `ConfigError`, `StoreError`,
  `AdapterError` (with `FailureClass`), `RuntimeError`, `InvalidTransition`,
  `IdError`; `rookery_core::Error` aggregates them for orchestration code.
- Every error maps to an `ErrorCode` (API body `{"code","message","details"}`)
  which maps to an HTTP status and a portable CLI `ExitCode`:

| Exit | Meaning | ErrorCode(s) |
| ---: | --- | --- |
| 0 | success | — |
| 1 | failure | payload_too_large, rate_limited, internal |
| 2 | usage | bad_request |
| 3 | invalid configuration | invalid_config |
| 4 | denied by policy | forbidden |
| 5 | not found | not_found |
| 6 | conflict | conflict |
| 7 | daemon unavailable | (client-side) |
| 8 | unauthorized | unauthorized |
| 9 | approval/clarification required | approval_required |
| 10 | dependency missing/incompatible | dependency_unavailable |
| 130 | interrupted (SIGINT) | (client-side) |

- `FailureClass::permitted_action` encodes the spec 6.12.3 failure table so
  the scheduler cannot, for example, reroute a content-safety refusal.
