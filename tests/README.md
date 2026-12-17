# tests

- `fake-drivers/` — deterministic protocol fixture executables for every
  harness (Task 6).
- `integration/` — daemon-level synthetic end-to-end tests (Tasks 7, 11).
- `routing-and-plan/` — deterministic routing and plan/debate state-machine
  fixtures (Tasks 3, 4).
- `live/` — opt-in tests against real providers/local models, gated by
  environment variables; never run in CI.

Crate unit/integration tests live under each crate's own `tests/`.
