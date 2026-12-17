//! UTC timestamps.
//!
//! [`Timestamp`] is always UTC, has millisecond precision (so it round-trips
//! exactly through SQLite integer columns via [`Timestamp::unix_millis`]) and
//! serializes as RFC 3339, e.g. `"2026-12-17T10:00:00.123Z"`.

use std::fmt;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// A UTC instant with millisecond precision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Timestamp(OffsetDateTime);

impl Timestamp {
    /// Current wall-clock time. Prefer [`crate::traits::Clock::now`] in
    /// orchestration code so tests can control time.
    pub fn now_utc() -> Self {
        Self::from_unix_millis(
            (OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64,
        )
        .expect("current time is representable")
    }

    /// Build from milliseconds since the Unix epoch.
    pub fn from_unix_millis(millis: i64) -> Option<Self> {
        OffsetDateTime::from_unix_timestamp_nanos(i128::from(millis) * 1_000_000)
            .ok()
            .map(Self)
    }

    /// Milliseconds since the Unix epoch (storage representation).
    pub fn unix_millis(&self) -> i64 {
        (self.0.unix_timestamp_nanos() / 1_000_000) as i64
    }

    /// Parse RFC 3339; sub-millisecond precision is truncated.
    pub fn parse_rfc3339(s: &str) -> Option<Self> {
        let dt = OffsetDateTime::parse(s, &Rfc3339).ok()?;
        Self::from_unix_millis((dt.unix_timestamp_nanos() / 1_000_000) as i64)
    }

    /// Format as RFC 3339 in UTC.
    pub fn to_rfc3339(&self) -> String {
        self.0
            .format(&Rfc3339)
            .expect("UTC timestamps always format")
    }

    /// `self + duration` (saturating at millisecond precision).
    pub fn add(&self, duration: Duration) -> Self {
        let millis = i64::try_from(duration.as_millis()).unwrap_or(i64::MAX);
        Self::from_unix_millis(self.unix_millis().saturating_add(millis)).unwrap_or(*self)
    }

    /// Time elapsed from `earlier` to `self`, or zero if `earlier` is later.
    pub fn since(&self, earlier: Timestamp) -> Duration {
        Duration::from_millis(
            u64::try_from(self.unix_millis() - earlier.unix_millis()).unwrap_or(0),
        )
    }
}

impl fmt::Display for Timestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339())
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.to_rfc3339())
    }
}

impl<'de> Deserialize<'de> for Timestamp {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Self::parse_rfc3339(&s)
            .ok_or_else(|| serde::de::Error::custom(format!("invalid RFC 3339 timestamp `{s}`")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_through_millis_and_json() {
        let t = Timestamp::from_unix_millis(1_797_500_000_123).unwrap();
        assert_eq!(Timestamp::from_unix_millis(t.unix_millis()), Some(t));
        let json = serde_json::to_string(&t).unwrap();
        assert_eq!(json, "\"2026-12-17T09:33:20.123Z\"");
        assert_eq!(serde_json::from_str::<Timestamp>(&json).unwrap(), t);
    }

    #[test]
    fn truncates_sub_millisecond_input() {
        let t = Timestamp::parse_rfc3339("2026-12-17T09:33:20.123456Z").unwrap();
        assert_eq!(t.unix_millis(), 1_797_500_000_123);
    }

    #[test]
    fn arithmetic() {
        let t = Timestamp::from_unix_millis(1_000).unwrap();
        let later = t.add(Duration::from_millis(500));
        assert_eq!(later.since(t), Duration::from_millis(500));
        assert_eq!(t.since(later), Duration::ZERO);
    }

    #[test]
    fn rejects_garbage() {
        assert!(serde_json::from_str::<Timestamp>("\"yesterday\"").is_err());
    }
}
