# Routing contract

The daemon creates one routing::Router from the authorized team policy,
validated machine configuration, store snapshot, and current time. Populate
Status only from a trusted, current probe that verifies the exact account,
billing mode, model, tools and context. Capture binding_digest during that
probe. Invalidate probes on upgrades or expiry and rebuild before dispatch.
Calibrate on the relevant task family. Never infer verification from a
configuration flag. No benchmark or routing score incorporates refusal rates.

Use select for one queued task and simulate for independent hypothetical
tasks. Supply trusted risk signals and estimates alongside the untrusted task.
A pin narrows the candidate set. Either missing calibration or a failed
capability check blocks a route. A deterministic tool recommendation requests
no worker. Approval, independent review, dependency and data gates still apply.

Across all eligible candidates use estimated USD when comparable, otherwise
relative weights. Divide by the lower of success and tool reliability and
multiply by one plus resource pressure. Break ties by latency, quality and ID.
Balanced normalizes each cost and delay to the largest value and compares
weighted losses in thousandths. Missing metrics fall back to cost-first.
Only the direct per-attempt estimate is reserved. Recheck every retry.

Persist the decision and reserve the complete request batch transactionally.
Include all machine holds, settled run spend, and any unresolved overrun in
the snapshot. Recheck quota per account in the scheduler. Record actual
observations separately as usage. Retain the previous route on a queued
retry. Supply daemon-classified escalation evidence and checkpoint references
only after preserving artifacts and stopping the prior assignment. An ordinary
test failure does not authorize reassignment.

## Calibration gate

On each model or harness upgrade, run the same sanitized documentation,
bounded implementation and multi-system fixtures on authorized routes.
Compare completed acceptance checks per task, successful tool calls per
attempt, elapsed wall time and permitted reported costs by family and version.
Keep unknown metrics absent. Store sample count, date and measured permille
rates with the probe. Offline synthetic fixtures are not live calibration.

## Dispatch accounting

Pass the selected decision, its complete request batch, Router::ceiling(),
Router::quota_window(selected) and dispatch time to SqliteStore::reserve_route.
Use Router::limits() only for provisional calculations, as it already deducts
snapshot spending. The transaction checks the greater of recorded spend and
consumed estimates, plus current holds. Reconcile overages before dispatch.
Record actual usage before releasing or consuming its estimate. An overestimate
can conservatively reduce available capacity for the rest of the run.

Quota observations count calls, requests or messages. Refresh the observation
after a reset. All routes bound to the same provider account share the window,
including across runs. Unknown remaining quota gives no numerical guarantee.
Never retry a denied request under another account.
