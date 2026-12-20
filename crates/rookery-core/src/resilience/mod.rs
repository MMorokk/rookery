//! Typed incident contract for provider failures (spec 7.1, ADR 0016).
//!
//! Adapters classify a failure into an [`IncidentReport`]; the daemon decides
//! what to do with it. Reports carry only redacted, bounded evidence.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use time::macros::format_description;
use time::PrimitiveDateTime;

use crate::domain::provider::ProviderKind;
use crate::ids::AccountRef;
use crate::redact::redact;
use crate::timestamp::Timestamp;
use crate::traits::adapter::FailureClass;

/// Maximum bytes of evidence kept on an incident.
pub const MAX_EVIDENCE_BYTES: usize = 512;

/// Longest Retry-After delay accepted; anything larger is treated as unknown.
pub const MAX_RETRY_AFTER: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// What a quota bucket is scoped to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum BucketScope {
    /// All usage of one account.
    Account,
    /// One model on one account.
    Model,
    /// Shared across an organization.
    Organization,
}

/// The unit a provider rate/quota limit applies to.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct QuotaBucket {
    /// Provider serving the bucket.
    pub provider: ProviderKind,
    /// Account, when known.
    #[serde(default)]
    pub account: Option<AccountRef>,
    /// Model, when the limit is model-scoped.
    #[serde(default)]
    pub model: Option<String>,
    /// Scope of the limit.
    pub scope: BucketScope,
}

/// Where a reset time came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResetSource {
    /// A response header such as `Retry-After`.
    ProviderHeader,
    /// The structured error body.
    ProviderBody,
    /// No reset time was provided.
    Unknown,
}

/// How the classification was reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Confidence {
    /// A typed provider error code or status.
    Typed,
    /// Matched from message text.
    Heuristic,
}

/// A classified provider failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncidentReport {
    /// Failure classification.
    pub class: FailureClass,
    /// Affected quota bucket, when known.
    #[serde(default)]
    pub bucket: Option<QuotaBucket>,
    /// When the adapter observed the failure.
    pub observed_at: Timestamp,
    /// When the provider says capacity returns.
    #[serde(default)]
    pub retry_after: Option<Timestamp>,
    /// Origin of `retry_after`.
    pub reset_source: ResetSource,
    /// Classification confidence.
    pub confidence: Confidence,
    /// Redacted evidence, at most [`MAX_EVIDENCE_BYTES`] bytes.
    pub evidence: String,
}

impl IncidentReport {
    /// Build a report. `evidence` is redacted, then truncated on a character
    /// boundary to [`MAX_EVIDENCE_BYTES`].
    pub fn new(
        class: FailureClass,
        bucket: Option<QuotaBucket>,
        observed_at: Timestamp,
        retry_after: Option<Timestamp>,
        reset_source: ResetSource,
        confidence: Confidence,
        evidence: impl AsRef<str>,
    ) -> Self {
        let redacted = redact(evidence.as_ref());
        let mut end = redacted.len().min(MAX_EVIDENCE_BYTES);
        while !redacted.is_char_boundary(end) {
            end -= 1;
        }
        Self {
            class,
            bucket,
            observed_at,
            retry_after,
            reset_source,
            confidence,
            evidence: redacted[..end].to_owned(),
        }
    }
}

/// Parse an HTTP `Retry-After` value (RFC 9110 section 10.2.3) into an
/// absolute time. Accepts delay-seconds and IMF-fixdate. Malformed values,
/// dates not after `now`, and delays above 7 days yield `None` (unknown).
pub fn parse_retry_after(value: &str, now: Timestamp) -> Option<Timestamp> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    let delay = if value.bytes().all(|b| b.is_ascii_digit()) {
        Duration::from_secs(value.parse::<u64>().ok()?)
    } else {
        let fmt = format_description!(
            "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
        );
        let dt = PrimitiveDateTime::parse(value, &fmt).ok()?.assume_utc();
        let at = Timestamp::from_unix_millis((dt.unix_timestamp_nanos() / 1_000_000) as i64)?;
        if at <= now {
            return None;
        }
        at.since(now)
    };
    if delay > MAX_RETRY_AFTER {
        return None;
    }
    Some(now.add(delay))
}
