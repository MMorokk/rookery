//! Usage measurement, settlement and preflight (spec 8.1, 8.2).
//!
//! Everything in this module is pure: no inference, no network, no store.
//! Usage is a vector of independent dimensions. A dimension is `None` when
//! it is unknown; unknown is never silently turned into zero, and a
//! subscription quota is never inferred from token counts.

mod preflight;
mod settlement;

pub use preflight::{
    preflight, protected_reserve, Preflight, PreflightInputs, PreflightRole, ReserveDecision,
};
pub use settlement::{
    estimate_cost, plan_settlement, plan_settlement_priced, verified_price, Settlement,
    SettlementStep, SETTLEMENT_EVENT,
};

use serde::{Deserialize, Serialize};

use crate::domain::budget::{Currency, UsageRecord};
use crate::traits::adapter::UsageReport;

/// Default per-turn input-token estimate when nothing was measured.
pub const DEFAULT_TURN_INPUT_TOKENS: u32 = 1024;
/// Default per-turn output-token estimate when nothing was measured.
pub const DEFAULT_TURN_OUTPUT_TOKENS: u32 = 512;

/// One measured budget dimension (spec 8.1 "maintain separate dimensions").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Dimension {
    /// Input tokens, including cached input.
    InputTokens,
    /// Output tokens.
    OutputTokens,
    /// Cached input tokens (a share of input).
    CachedInputTokens,
    /// Image units.
    ImageUnits,
    /// Tool calls.
    ToolCalls,
    /// Billed API cost, USD micros.
    CostUsdMicros,
    /// Reported subscription quota units.
    QuotaUnits,
    /// Local compute time, milliseconds.
    LocalComputeMs,
}

impl Dimension {
    /// Every dimension, in display order.
    pub const ALL: [Dimension; 8] = [
        Dimension::InputTokens,
        Dimension::OutputTokens,
        Dimension::CachedInputTokens,
        Dimension::ImageUnits,
        Dimension::ToolCalls,
        Dimension::CostUsdMicros,
        Dimension::QuotaUnits,
        Dimension::LocalComputeMs,
    ];

    /// Stable name (the `UsageVector` field name).
    pub fn name(self) -> &'static str {
        match self {
            Dimension::InputTokens => "input_tokens",
            Dimension::OutputTokens => "output_tokens",
            Dimension::CachedInputTokens => "cached_input_tokens",
            Dimension::ImageUnits => "image_units",
            Dimension::ToolCalls => "tool_calls",
            Dimension::CostUsdMicros => "cost_usd_micros",
            Dimension::QuotaUnits => "quota_units",
            Dimension::LocalComputeMs => "local_compute_ms",
        }
    }
}

/// Usage across every dimension. `None` is unknown.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UsageVector {
    /// Input tokens, including any cached input.
    #[serde(default)]
    pub input_tokens: Option<u64>,
    /// Output tokens.
    #[serde(default)]
    pub output_tokens: Option<u64>,
    /// Cached input tokens: a share of `input_tokens`.
    #[serde(default)]
    pub cached_input_tokens: Option<u64>,
    /// Image units.
    #[serde(default)]
    pub image_units: Option<u64>,
    /// Tool calls.
    #[serde(default)]
    pub tool_calls: Option<u64>,
    /// Billed API cost in USD micros (API billing only).
    #[serde(default)]
    pub cost_usd_micros: Option<u64>,
    /// Subscription quota units, as reported.
    #[serde(default)]
    pub quota_units: Option<u64>,
    /// Local compute milliseconds.
    #[serde(default)]
    pub local_compute_ms: Option<u64>,
}

impl UsageVector {
    /// Every dimension known and zero.
    pub fn zero() -> Self {
        Self::from_fn(|_| Some(0))
    }

    /// Build a vector dimension by dimension.
    pub fn from_fn(mut f: impl FnMut(Dimension) -> Option<u64>) -> Self {
        let mut v = Self::default();
        for d in Dimension::ALL {
            *v.slot(d) = f(d);
        }
        v
    }

    /// The value of one dimension.
    pub fn get(&self, d: Dimension) -> Option<u64> {
        match d {
            Dimension::InputTokens => self.input_tokens,
            Dimension::OutputTokens => self.output_tokens,
            Dimension::CachedInputTokens => self.cached_input_tokens,
            Dimension::ImageUnits => self.image_units,
            Dimension::ToolCalls => self.tool_calls,
            Dimension::CostUsdMicros => self.cost_usd_micros,
            Dimension::QuotaUnits => self.quota_units,
            Dimension::LocalComputeMs => self.local_compute_ms,
        }
    }

    fn slot(&mut self, d: Dimension) -> &mut Option<u64> {
        match d {
            Dimension::InputTokens => &mut self.input_tokens,
            Dimension::OutputTokens => &mut self.output_tokens,
            Dimension::CachedInputTokens => &mut self.cached_input_tokens,
            Dimension::ImageUnits => &mut self.image_units,
            Dimension::ToolCalls => &mut self.tool_calls,
            Dimension::CostUsdMicros => &mut self.cost_usd_micros,
            Dimension::QuotaUnits => &mut self.quota_units,
            Dimension::LocalComputeMs => &mut self.local_compute_ms,
        }
    }

    /// Set one dimension.
    pub fn set(&mut self, d: Dimension, value: Option<u64>) {
        *self.slot(d) = value;
    }

    fn zip(&self, other: &Self, f: impl Fn(Option<u64>, Option<u64>) -> Option<u64>) -> Self {
        Self::from_fn(|d| f(self.get(d), other.get(d)))
    }

    /// Sum for estimates: a dimension unknown on either side is unknown.
    pub fn plus(&self, other: &Self) -> Self {
        self.zip(other, |a, b| Some(a?.saturating_add(b?)))
    }

    /// Sum for observations: a dimension nobody reported stays unknown; one
    /// reported on either side is the sum of what was reported.
    pub fn plus_observed(&self, other: &Self) -> Self {
        self.zip(other, |a, b| match (a, b) {
            (None, None) => None,
            (a, b) => Some(a.unwrap_or(0).saturating_add(b.unwrap_or(0))),
        })
    }

    /// Multiply every known dimension by `n`.
    pub fn times(&self, n: u64) -> Self {
        Self::from_fn(|d| self.get(d).map(|x| x.saturating_mul(n)))
    }

    /// Larger of each dimension; unknown if either is unknown.
    pub fn max(&self, other: &Self) -> Self {
        self.zip(other, |a, b| Some(a?.max(b?)))
    }

    /// Billable tokens: input plus output. Cached input is a share of input
    /// and is never added again.
    pub fn billable_tokens(&self) -> Option<u64> {
        Some(self.input_tokens?.saturating_add(self.output_tokens?))
    }

    /// Names of the unknown dimensions, in display order.
    pub fn unknown_dimensions(&self) -> Vec<String> {
        Dimension::ALL
            .into_iter()
            .filter(|d| self.get(*d).is_none())
            .map(|d| d.name().to_owned())
            .collect()
    }

    /// Whether every known dimension is zero (or nothing is known).
    pub fn is_empty(&self) -> bool {
        Dimension::ALL
            .into_iter()
            .all(|d| self.get(d).is_none_or(|x| x == 0))
    }

    /// The dimensions a harness report carries. Cost is taken only when it
    /// is in USD; other currencies stay unknown here (never converted).
    pub fn from_report(r: &UsageReport) -> Self {
        Self {
            input_tokens: r.input_tokens,
            output_tokens: r.output_tokens,
            cached_input_tokens: r.cached_input_tokens,
            image_units: r.image_units,
            tool_calls: r.tool_calls,
            cost_usd_micros: r
                .cost
                .as_ref()
                .filter(|m| m.currency == Currency::usd())
                .map(|m| m.micros),
            quota_units: r.quota_units,
            local_compute_ms: None,
        }
    }

    /// The dimensions a ledger record carries (USD spend only).
    pub fn from_record(r: &UsageRecord) -> Self {
        Self {
            input_tokens: r.input_tokens,
            output_tokens: r.output_tokens,
            cached_input_tokens: r.cached_input_tokens,
            image_units: r.image_units,
            tool_calls: r.tool_calls,
            cost_usd_micros: r
                .spend
                .as_ref()
                .filter(|(m, _)| m.currency == Currency::usd())
                .map(|(m, _)| m.micros),
            quota_units: r.quota_units,
            local_compute_ms: r.local_compute_ms,
        }
    }

    /// Observed sum of incremental ledger records. Records marked
    /// `cumulative` are skipped: the daemon never writes them, and adding a
    /// running total to increments would double count.
    pub fn sum_records<'a>(records: impl IntoIterator<Item = &'a UsageRecord>) -> Self {
        records
            .into_iter()
            .filter(|r| !r.cumulative)
            .fold(Self::default(), |acc, r| {
                acc.plus_observed(&Self::from_record(r))
            })
    }
}

/// Convert a report to the increment that should be debited, given what the
/// ledger already holds for the same attempt (`recorded`).
///
/// An incremental report passes through unchanged. A cumulative report
/// debits only the growth over `recorded`, dimension by dimension (a
/// dimension it does not report stays unknown). `None` means there is
/// nothing new to debit: a replayed or stale cumulative total.
pub fn incremental(
    report: &UsageVector,
    cumulative: bool,
    recorded: &UsageVector,
) -> Option<UsageVector> {
    incremental_by(report, recorded, |_| cumulative).delta
}

/// The increment a report adds, dimension by dimension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Increment {
    /// What to debit; `None` when nothing is new (a replayed total).
    pub delta: Option<UsageVector>,
    /// A running total fell below what was already recorded: the counter
    /// restarted, so its new value is debited whole.
    pub reset: bool,
}

/// Like [`incremental`], with a per-dimension choice of which dimensions
/// are running totals (`cumulative(d)`) and with counter-reset detection.
/// `recorded` is the last running total seen for the session (or the sum
/// debited so far, which is the same thing for an unreset counter).
pub fn incremental_by(
    report: &UsageVector,
    recorded: &UsageVector,
    cumulative: impl Fn(Dimension) -> bool,
) -> Increment {
    let reset = Dimension::ALL.into_iter().any(|d| {
        cumulative(d) && matches!((report.get(d), recorded.get(d)), (Some(r), Some(p)) if r < p)
    });
    let delta = UsageVector::from_fn(|d| {
        let value = report.get(d)?;
        Some(if cumulative(d) && !reset {
            value.saturating_sub(recorded.get(d).unwrap_or(0))
        } else {
            value
        })
    });
    let any_cumulative = Dimension::ALL.into_iter().any(&cumulative);
    Increment {
        delta: (!any_cumulative || reset || !delta.is_empty()).then_some(delta),
        reset,
    }
}

/// The `UsageKey::provider_event` of a usage report. An incremental report
/// is keyed by its turn within the attempt. A cumulative report is keyed by
/// its provider session and running totals, so the same total replayed
/// (after a restart or by a harness) maps to the same key and is debited
/// once.
pub fn usage_event(
    turn: u64,
    report: &UsageVector,
    cumulative: bool,
    session: Option<&str>,
) -> String {
    if !cumulative {
        return format!("turn-{turn}");
    }
    let parts: Vec<String> = Dimension::ALL
        .into_iter()
        .map(|d| {
            report
                .get(d)
                .map_or_else(|| "-".to_owned(), |x| x.to_string())
        })
        .collect();
    format!("cumulative-{}-{}", session.unwrap_or("-"), parts.join("."))
}

/// Per-turn token estimate for sizing a metered hold (never the context
/// requirement): never below the defaults and never below the largest turn
/// measured so far, counting uncached input only (cache reads are billed
/// apart from fresh input). Clamped to `u32`.
pub fn turn_estimate(measured_turns: &[UsageVector]) -> (u32, u32) {
    let clamp = |x: u64| u32::try_from(x).unwrap_or(u32::MAX);
    let largest = |f: &dyn Fn(&UsageVector) -> Option<u64>, floor: u32| {
        measured_turns
            .iter()
            .filter_map(f)
            .map(clamp)
            .fold(floor, u32::max)
    };
    (
        largest(
            &|v| {
                v.input_tokens
                    .map(|i| i.saturating_sub(v.cached_input_tokens.unwrap_or(0)))
            },
            DEFAULT_TURN_INPUT_TOKENS,
        ),
        largest(&|v| v.output_tokens, DEFAULT_TURN_OUTPUT_TOKENS),
    )
}

/// Spend still held for a run's in-flight launches: each held USD spend
/// hold counts only what its launch has not yet recorded (`recorded(id)`),
/// so a launch whose spend is in the ledger before its hold settles is not
/// counted twice.
pub fn outstanding_spend(
    held: &[crate::domain::budget::Reservation],
    recorded: impl Fn(crate::ids::ReservationId) -> u64,
) -> u64 {
    held.iter()
        .filter(|r| r.state == crate::domain::budget::ReservationState::Held)
        .filter_map(|r| match &r.kind {
            crate::domain::budget::ReservationKind::Spend { amount }
                if amount.currency == Currency::usd() =>
            {
                Some(amount.micros.saturating_sub(recorded(r.id)))
            }
            _ => None,
        })
        .fold(0u64, u64::saturating_add)
}
