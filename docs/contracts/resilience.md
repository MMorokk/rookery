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
accepts delay-seconds and IMF-fixdate (RFC 9110 section 10.2.3). It returns
`None` for malformed values, dates not after `now`, and delays above 7 days.
`None` means the reset time is unknown.
