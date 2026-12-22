//! Incident contract and Retry-After parsing (resilience plan, Task 1).

use std::time::Duration;

use rookery_core::redact::REDACTED;
use rookery_core::resilience::{parse_retry_after, Confidence, IncidentReport, ResetSource};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::adapter::{FailureAction, FailureClass};

fn ts(s: &str) -> Timestamp {
    Timestamp::parse_rfc3339(s).unwrap()
}

#[test]
fn retry_after_seconds() {
    let t0 = ts("2026-12-20T09:00:00Z");
    assert_eq!(
        parse_retry_after("120", t0),
        Some(t0.add(Duration::from_secs(120)))
    );
}

#[test]
fn retry_after_http_date() {
    let now = ts("2026-12-20T09:59:00Z");
    assert_eq!(
        parse_retry_after("Sun, 20 Dec 2026 10:00:00 GMT", now),
        Some(ts("2026-12-20T10:00:00Z"))
    );
}

#[test]
fn retry_after_edge_cases() {
    let now = ts("2026-12-20T10:00:00Z");
    assert_eq!(parse_retry_after("-5", now), None);
    assert_eq!(parse_retry_after("abc", now), None);
    assert_eq!(parse_retry_after("", now), None);
    assert_eq!(
        parse_retry_after("Sun, 20 Dec 2026 09:00:00 GMT", now),
        None
    );
    assert_eq!(parse_retry_after("999999999", now), None);
    // Date beyond 7 days is also unknown.
    assert_eq!(
        parse_retry_after("Sun, 03 Jan 2027 10:00:00 GMT", now),
        None
    );
}

#[test]
fn new_classes_map_to_existing_actions() {
    assert_eq!(
        FailureClass::RateLimited.permitted_action(),
        FailureAction::RetryThenFallback
    );
    assert_eq!(
        FailureClass::ApiBudgetExhausted.permitted_action(),
        FailureAction::PauseAccount
    );
    assert_eq!(
        FailureClass::ModelRetired.permitted_action(),
        FailureAction::Reroute
    );
    assert_eq!(
        FailureClass::QuotaExhausted.permitted_action(),
        FailureAction::PauseAccount
    );
}

#[test]
fn incident_report_redacts_evidence() {
    let canary = "sk-ant-api03-CANARYCANARYCANARY0123";
    let now = ts("2026-12-20T10:00:00Z");
    let r = IncidentReport::new(
        FailureClass::RateLimited,
        None,
        now,
        None,
        ResetSource::Unknown,
        Confidence::Typed,
        format!("429 key {canary}"),
    );
    assert!(!r.evidence.contains("CANARYCANARY"), "{}", r.evidence);
    assert!(r.evidence.contains(REDACTED));

    let long = IncidentReport::new(
        FailureClass::RateLimited,
        None,
        now,
        None,
        ResetSource::Unknown,
        Confidence::Heuristic,
        "é".repeat(600),
    );
    assert_eq!(long.evidence.len(), 512);

    // 3-byte chars: 512 is not a boundary, so truncation backs off to 510.
    let euro = IncidentReport::new(
        FailureClass::RateLimited,
        None,
        now,
        None,
        ResetSource::Unknown,
        Confidence::Heuristic,
        "€".repeat(200),
    );
    assert_eq!(euro.evidence.len(), 510);
}

#[test]
fn retry_after_zero_and_limits() {
    let now = ts("2026-12-20T10:00:00Z");
    assert_eq!(parse_retry_after("0", now), Some(now));
    assert_eq!(
        parse_retry_after("Sun, 20 Dec 2026 10:00:00 GMT", now),
        Some(now)
    );
    assert_eq!(
        parse_retry_after("604800", now),
        Some(now.add(Duration::from_secs(604_800)))
    );
    assert_eq!(parse_retry_after("604801", now), None);
    // Obsolete RFC 850 / asctime forms are unknown.
    assert_eq!(
        parse_retry_after("Sunday, 20-Dec-26 11:00:00 GMT", now),
        None
    );
    assert_eq!(parse_retry_after("Sun Dec 20 11:00:00 2026", now), None);
}
