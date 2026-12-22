//! Money, budgets, reservations and usage (spec 6.7, 6.10.4).
//!
//! Monetary amounts are integer micro-units with explicit currency. Estimates
//! and reported values are distinguished; subscription token counts are never
//! converted to money.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::domain::provider::BillingMode;
use crate::ids::{
    AttemptId, LocalModelRef, ReservationId, RouteId, RunId, SessionId, TaskId, WorkerId,
};
use crate::timestamp::Timestamp;

/// ISO 4217 currency code (three upper-case ASCII letters).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Currency(String);

impl Currency {
    /// Validate a currency code.
    pub fn new(code: impl Into<String>) -> Result<Self, String> {
        let code = code.into();
        if code.len() == 3 && code.bytes().all(|b| b.is_ascii_uppercase()) {
            Ok(Self(code))
        } else {
            Err(format!(
                "invalid currency code `{code}` (expected e.g. `USD`)"
            ))
        }
    }

    /// US dollars.
    pub fn usd() -> Self {
        Self("USD".to_owned())
    }

    /// Borrow the code.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Currency {
    type Error = String;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::new(s)
    }
}

impl From<Currency> for String {
    fn from(c: Currency) -> String {
        c.0
    }
}

impl fmt::Display for Currency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An amount of money in micro-units (1 USD = 1_000_000 micros).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Money {
    /// Currency.
    pub currency: Currency,
    /// Amount in micro-units.
    pub micros: u64,
}

impl Money {
    /// USD amount in micro-units.
    pub fn usd_micros(micros: u64) -> Self {
        Self {
            currency: Currency::usd(),
            micros,
        }
    }
}

/// Whether a figure is the daemon's estimate or a provider-reported value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Provenance {
    /// Daemon estimate (label as estimated in every UI).
    Estimated,
    /// Reported by the provider/harness.
    Reported,
    /// Reconciled against authoritative billing.
    Reconciled,
}

/// What a reservation holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReservationKind {
    /// A worker (agent process) slot counted against `max_agents`.
    WorkerSlot,
    /// An inference turn slot on a local model pool (distinct from worker
    /// slots). Pools are **machine-wide**: held slots of every run count.
    InferenceSlot {
        /// The local model (`[local_models.<ref>]`) whose GPU pool is used.
        pool: LocalModelRef,
    },
    /// Estimated metered spend.
    Spend {
        /// Estimated amount.
        amount: Money,
    },
    /// Subscription quota units.
    Quota {
        /// Units reserved.
        units: u64,
        /// Unit label.
        unit: String,
    },
}

/// Reservation lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReservationState {
    /// Held; counts against limits.
    Held,
    /// Converted into recorded usage.
    Consumed,
    /// Released without use (terminal task state, cancellation).
    Released,
}

/// A budget/capacity reservation made atomically before dispatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reservation {
    /// ID.
    pub id: ReservationId,
    /// Owning run.
    pub run_id: RunId,
    /// Task, if task-scoped.
    pub task_id: Option<TaskId>,
    /// Route the reservation is for, if any.
    pub route: Option<RouteId>,
    /// What is held.
    pub kind: ReservationKind,
    /// Lifecycle state.
    pub state: ReservationState,
    /// Creation time.
    pub created_at: Timestamp,
    /// Last state change.
    pub updated_at: Timestamp,
    /// For a metered spend hold: the verified price it was estimated at.
    /// Settlement estimates unreported cost at this price, not at whatever
    /// the configuration says by then.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub price: Option<crate::domain::catalog::ApiPrice>,
}

/// Limits a reservation request is checked against.
///
/// `max_workers` and `max_spend_usd_micros` are **per run** (effective
/// policy). `inference_pools` is **machine-wide**: each local model's
/// `max_concurrent` (see `MachineConfig::inference_pool_limits`), checked
/// against held `InferenceSlot` reservations of *all* runs (spec 6.10.4: the
/// local GPU pool is global and separate from account limits). A pool absent
/// from the map admits nothing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetLimits {
    /// Max concurrent worker slots for the run.
    pub max_workers: u32,
    /// Max estimated metered spend for the run, USD micros.
    pub max_spend_usd_micros: u64,
    /// Max concurrent inference turns per local model pool, across all runs.
    pub inference_pools: BTreeMap<LocalModelRef, u32>,
}

impl BudgetLimits {
    /// Reference admission rule every `BudgetStore::reserve` implements
    /// atomically. `held_all_runs` must contain the held reservations of
    /// **every** run (only `Held` ones are counted): worker slots and spend
    /// are counted for `request_run` only, inference slots for the pool across
    /// all runs. Spend must be in USD (non-USD requests are refused, matching
    /// `PolicyEngine::check_spend`; only USD holds are summed). Quota
    /// reservations are not limited here. Returns a message
    /// for `CapacityExceeded` on refusal.
    pub fn admits(
        &self,
        held_all_runs: &[Reservation],
        request_run: RunId,
        kind: &ReservationKind,
    ) -> Result<(), String> {
        let held = held_all_runs
            .iter()
            .filter(|r| r.state == ReservationState::Held);
        match kind {
            ReservationKind::WorkerSlot => {
                let n = held
                    .filter(|r| r.run_id == request_run && r.kind == ReservationKind::WorkerSlot)
                    .count() as u64;
                if n >= u64::from(self.max_workers) {
                    return Err(format!(
                        "run already holds {n} of {} worker slots",
                        self.max_workers
                    ));
                }
            }
            ReservationKind::InferenceSlot { pool } => {
                let limit = self.inference_pools.get(pool).copied().unwrap_or(0);
                let n = held
                    .filter(|r| matches!(&r.kind, ReservationKind::InferenceSlot { pool: p } if p == pool))
                    .count() as u64;
                if n >= u64::from(limit) {
                    return Err(format!(
                        "local model pool `{pool}` is at capacity ({n} of {limit} slots held machine-wide)"
                    ));
                }
            }
            ReservationKind::Spend { amount } => {
                if amount.currency != Currency::usd() {
                    return Err(format!(
                        "spend reservations must be in USD (got {}); convert the estimate first",
                        amount.currency.as_str()
                    ));
                }
                let reserved: u64 = held
                    .filter(|r| r.run_id == request_run)
                    .filter_map(|r| match &r.kind {
                        ReservationKind::Spend { amount } if amount.currency == Currency::usd() => {
                            Some(amount.micros)
                        }
                        _ => None,
                    })
                    .fold(0u64, u64::saturating_add);
                if reserved.saturating_add(amount.micros) > self.max_spend_usd_micros {
                    return Err(format!(
                        "estimated spend {} + reserved {reserved} exceeds {} USD micros",
                        amount.micros, self.max_spend_usd_micros
                    ));
                }
            }
            ReservationKind::Quota { .. } => {}
        }
        Ok(())
    }
}

/// Recorded usage. Unknown metrics stay `None` and are displayed as unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageRecord {
    /// Run.
    pub run_id: RunId,
    /// Task, if attributable.
    pub task_id: Option<TaskId>,
    /// Worker, if attributable.
    pub worker_id: Option<WorkerId>,
    /// Route used.
    pub route: Option<RouteId>,
    /// Billing mode of the route.
    pub billing_mode: BillingMode,
    /// Input tokens, if reported.
    pub input_tokens: Option<u64>,
    /// Output tokens, if reported.
    pub output_tokens: Option<u64>,
    /// Spend (API billing only), with provenance.
    pub spend: Option<(Money, Provenance)>,
    /// Wall-clock milliseconds.
    pub wall_ms: Option<u64>,
    /// Local inference milliseconds (local billing).
    pub local_compute_ms: Option<u64>,
    /// Whether this is a plan-review usage record (separate accounting).
    pub plan_review: bool,
    /// When recorded.
    pub recorded_at: Timestamp,
    /// Input tokens served from a prompt cache: a share of `input_tokens`,
    /// never added to it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    /// Image units, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image_units: Option<u64>,
    /// Tool calls, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<u64>,
    /// Subscription quota units, if reported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_units: Option<u64>,
    /// The record holds running totals rather than an increment. The daemon
    /// never writes one: it converts cumulative reports to increments first
    /// (`budget::incremental`), so ledger sums never double count.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cumulative: bool,
    /// Settlement key of the launch that produced the record (the recovery
    /// attempt, or the launch's process-derived key), so estimates can be
    /// reconciled per attempt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,
    /// Provider session the usage was reported in, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// The session's running totals as reported with this increment (the
    /// persisted high-water mark of a cumulative counter).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_totals: Option<crate::budget::UsageVector>,
    /// Growth of the serving account's reported quota window, in basis
    /// points, as the account proxy observed it (spec 7.7 tier 1). Its own
    /// dimension: never `quota_units`, never counted by preflight or
    /// quota holds. Approximate when several workers share the account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_quota_bp: Option<u64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn currency_validates() {
        assert!(Currency::new("USD").is_ok());
        assert!(Currency::new("usd").is_err());
        assert!(serde_json::from_str::<Currency>("\"DOLLARS\"").is_err());
    }

    #[test]
    fn reservation_kind_serde_shape() {
        let k = ReservationKind::Spend {
            amount: Money::usd_micros(1_500_000),
        };
        let json = serde_json::to_string(&k).unwrap();
        assert_eq!(
            json,
            r#"{"kind":"spend","amount":{"currency":"USD","micros":1500000}}"#
        );
        assert_eq!(serde_json::from_str::<ReservationKind>(&json).unwrap(), k);
    }
}
