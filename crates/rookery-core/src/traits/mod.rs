//! Trait interfaces implemented by other crates (ADR 0002).
//!
//! * [`store`] — persistence (implemented by `rookery-store`).
//! * [`adapter`] — native provider adapters (implemented by `rookery-adapters`).
//! * [`runtime`] — process/workspace supervision (implemented by `rookery-runtime`).
//! * [`Clock`] — injectable time.
//!
//! All async traits use `#[async_trait]` and are object safe so the daemon can
//! hold them as `Arc<dyn Trait>`. Every trait requires `Send + Sync`.

pub mod adapter;
pub mod runtime;
pub mod store;

use std::fmt::Debug;
use std::sync::Mutex;
use std::time::Duration;

use crate::timestamp::Timestamp;

/// Source of the current time.
pub trait Clock: Send + Sync + Debug {
    /// Current UTC time.
    fn now(&self) -> Timestamp;
}

/// Wall-clock [`Clock`].
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> Timestamp {
        Timestamp::now_utc()
    }
}

/// Manually controlled [`Clock`] for deterministic tests.
#[derive(Debug)]
pub struct ManualClock(Mutex<Timestamp>);

impl ManualClock {
    /// Start at `start`.
    pub fn new(start: Timestamp) -> Self {
        Self(Mutex::new(start))
    }

    /// Set the time.
    pub fn set(&self, t: Timestamp) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = t;
    }

    /// Advance the time.
    pub fn advance(&self, d: Duration) {
        let mut g = self.0.lock().unwrap_or_else(|e| e.into_inner());
        *g = g.add(d);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        *self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manual_clock_advances() {
        let c = ManualClock::new(Timestamp::from_unix_millis(0).unwrap());
        c.advance(Duration::from_secs(2));
        assert_eq!(c.now().unix_millis(), 2000);
        c.set(Timestamp::from_unix_millis(5).unwrap());
        assert_eq!(c.now().unix_millis(), 5);
        let dynclock: &dyn Clock = &SystemClock;
        assert!(dynclock.now().unix_millis() > 1_700_000_000_000);
    }
}
