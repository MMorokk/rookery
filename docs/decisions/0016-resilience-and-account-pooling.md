# 0016. Resilience and account pooling

Status: Accepted

## Context

Spec `docs/computer-use-and-resilience-plan.md` (section 7) requires runs to
survive account, model and provider exhaustion. The baseline plan and
`docs/contracts/routing.md` say quota exhaustion never moves work to another
route or identity. That rule stops runs that could safely continue.

## Decision

1. **Quota exhaustion may move work, within limits.** It may only do so when
   `resilience.enabled` is on or the account belongs to a configured pool.
   For that case this ADR supersedes the "quota never moves" lines in
   `docs/development-plan.md` and `docs/contracts/routing.md`. With
   resilience off and no pool configured, quota routing is unchanged: the
   account pauses. (This covers quota and pause routing only. Other
   default-path behaviour of this release applies with resilience off too:
   the checkpoint-stop handover and its quarantine (R28, ADR 0018), the
   automatic High/Critical review (R37), estimated spend and the API spend
   gate (R31, R33), usage caps blocking an account whose usage is unknown,
   and tier-2 rotation within a configured pool (R21).) Content
   refusals are never retried or moved. Local-only projects never fail over
   to cloud routes.
2. **Account pools require trusted machine config** and the operator's terms
   acknowledgement. Manifests and agent input cannot create or extend a pool.
3. **The account proxy holds credentials in memory only**, read from each
   harness's own login store. It never persists them and never refreshes
   tokens it has not verified; an expired member drops to a route switch.
4. **`FailureAction` stays exhaustive.** Failover is a scheduler path driven
   by typed incidents, not a new escalation action. New `FailureClass`
   variants map onto existing actions (`RateLimited` to
   `RetryThenFallback`, `ApiBudgetExhausted` to `PauseAccount`,
   `ModelRetired` to `Reroute`).
5. **Recovery states live in a `RecoveryRecord`, not in `TaskState`.**
   `TaskState` and `WaitReason` stay exhaustive and unchanged.

Adapters report failures as `AdapterEvent::Incident(IncidentReport)`, emitted
immediately before the matching `AdapterEvent::Error`. Evidence is redacted
and capped at 512 bytes. `Retry-After` values that are malformed, in the past
or above 7 days are treated as unknown.

## Consequences

Later tasks (store, router, scheduler, proxy) consume the contract in
`docs/contracts/resilience.md`. Live-provider behaviour that cannot be
verified here is marked "live gate unverified".
