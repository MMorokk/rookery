# `format_cents` daemon acceptance fixture

This disposable Python project is the pilot repository for the Task 11
acceptance run. It provides the agreed integer-only formatting behavior and
standard-library regression cases. The daemon integration path is exercised by
`crates/rookery-server/tests/scheduler_e2e.rs::e2e_claude_fake_driver_completes_task_and_records_usage`:
that test creates a temporary Git repository, starts the real operator API and
scheduler, confirms an unattended route probe is insufficient, then verifies
the fake provider route through the attended calibration API. It starts a run
through `POST /v1/runs`, and checks the worker's committed implementation and
the recorded usage.

Run the fixture tests with `python3 -m unittest -v` from this directory. The
Rust daemon test uses a protocol fake driver and needs no credentials or network
access. The protocol fake deterministically implements the accepted task in the
worker checkout, commits it, and runs its regression tests. This exercises the
daemon dispatch and checkout lifecycle without claiming to test model-generated
code.
