# Resilience contract

Accepted by ADR 0016. Types live in `rookery_core::resilience` and
`rookery_core::traits::adapter`.

## FailureClass additions

| Class | `permitted_action` |
| --- | --- |
| `RateLimited` | `RetryThenFallback` |
| `ApiBudgetExhausted` | `PauseAccount` |
| `ModelRetired` | `Reroute` |

Existing mappings are unchanged (`QuotaExhausted` stays `PauseAccount`).
`FailureClass` is `#[non_exhaustive]`; match with a wildcard arm.

## QuotaBucket

`{ provider: ProviderKind, account: Option<AccountRef>, model: Option<String>,
scope: BucketScope }`. `BucketScope` (`#[non_exhaustive]`): `Account`,
`Model`, `Organization`. Derives `Ord`, `Hash`, `Serialize`, `Deserialize`.

## IncidentReport

`{ class, bucket: Option<QuotaBucket>, observed_at, retry_after:
Option<Timestamp>, reset_source: ResetSource, confidence: Confidence,
evidence: String }`.

- `ResetSource`: `ProviderHeader`, `ProviderBody`, `Unknown`.
- `Confidence`: `Typed`, `Heuristic`.
- `IncidentReport::new` redacts `evidence` with `rookery_core::redact::redact`
  and truncates it to 512 bytes on a character boundary.
- Adapters emit `AdapterEvent::Incident(report)` immediately before the
  matching `AdapterEvent::Error`. The `Error` variant is unchanged.

## parse_retry_after

`parse_retry_after(value: &str, now: Timestamp) -> Option<Timestamp>`
accepts delay-seconds and IMF-fixdate (RFC 9110 section 10.2.3). A delay of
`0` and a date equal to `now` both return `Some(now)`. It returns `None` for
malformed values, dates strictly before `now`, and delays above
`MAX_RETRY_AFTER` (7 days = 604800 s; 604801 is `None`). The obsolete RFC 850
and asctime date forms are not parsed and map to `None`. `None` means the
reset time is unknown.

## Constants and wire shape

- `MAX_EVIDENCE_BYTES = 512`, `MAX_RETRY_AFTER = 7 days`.
- `AdapterEvent` is internally tagged, so an incident serializes as
  `{"type":"incident","class":"rate_limited","bucket":null,
  "observed_at":"...","retry_after":null,"reset_source":"unknown",
  "confidence":"typed","evidence":"..."}`.
- `IncidentReport::new` is the only permitted constructor for
  adapter-produced reports. Deserialization does not redact or truncate, so
  persistence and SSE sinks must not rely on a deserialized report being
  redacted; they must redact again before emitting untrusted input.

## Store (migration 0002)

Methods on `RuntimeRecordStore` (so on `Store`); each defaults to
`StoreError::Backend("unsupported by this store")`, keeping existing implementors source compatible. (`Store` is a blanket-implemented marker, so the methods live on one of its supertraits.)

- `upsert_cooldown` / `list_cooldowns`: one `CooldownRecord` per `QuotaBucket`.
- `begin_recovery(rec, expected_generation)`: CAS on `Task.generation`
  (`Conflict` on mismatch); bumps it by one and stores `rec` stamped with the
  new generation. `advance_recovery(task, generation, from, to)` is a CAS on
  that generation and the current state. `get_recovery(task)` reads it.
  `update_task` does not copy `generation`, so a writer holding a pre-fence
  `Task` gets `Conflict`.
- `commit_dispatch_intent(attempt, holds, limits, delta) -> AttemptRecord`:
  holds, attempt and counters commit atomically; a second commit for the same
  `(task, generation)` changes nothing and returns the stored attempt.
  `limits` is needed to admit the holds.
- `record_usage_once(usage, key)`: `false` for a duplicate
  `(attempt, provider_event)`.
- `record_effect_intent`: same `op` and digest returns the stored record,
  another digest is `Conflict`; `EffectIntent::derive_op` derives `op` from
  task, kind and digest. `set_effect_state` is a CAS;
  `list_unresolved_effects` returns `Dispatched` and `Unknown`.

`commit_dispatch_intent` also enforces the fence: a first commit for a
generation other than the task's current `generation` is `Conflict` and
reserves and counts nothing. A replay of a generation that already has an
attempt returns the stored row even after the task moved on. Because the
returned attempt may differ from the one passed in, callers must compare the
returned `attempt` id with their own before launching a worker; only the
caller whose id came back owns the launch.

The migration adds no index for `list_unresolved_effects`; it reads the
task's `effect` rows through the owner index.
