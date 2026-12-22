//! Settlement of an attempt's reservations against its observed usage
//! (spec 8.1 "Settle once per attempt and provider event").

use serde::{Deserialize, Serialize};

use super::UsageVector;
use crate::domain::budget::{Currency, Money, Reservation, ReservationKind, ReservationState};
use crate::domain::catalog::ApiPrice;
use crate::ids::ReservationId;

/// The `UsageKey::provider_event` that marks an attempt's settlement. A
/// second settlement of the same attempt is refused by the store.
pub const SETTLEMENT_EVENT: &str = "settlement";

/// What happens to one held reservation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SettlementStep {
    /// The held reservation.
    pub reservation: ReservationId,
    /// `Some`: the reservation becomes `Consumed` with this (observed)
    /// amount. `None`: it is `Released` whole.
    pub consumed: Option<ReservationKind>,
    /// The unused remainder of a partly consumed hold, recorded as a
    /// separate `Released` reservation. `None` when nothing remains.
    pub released: Option<ReservationKind>,
}

/// The settlement of one attempt.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Settlement {
    /// One step per reservation that was still held.
    pub steps: Vec<SettlementStep>,
    /// Spend whose amount nobody reported: the estimate stays charged (as an
    /// estimated usage record) until it is reconciled.
    pub unobserved_spend: Option<Money>,
    /// Observed spend beyond what was held, USD micros. Reported, never
    /// hidden (spec 7.8 overshoot).
    pub overshoot_usd_micros: u64,
}

/// Plan the settlement of an attempt's `holds` against the usage `observed`
/// for that attempt (the sum of its incremental ledger records).
///
/// - Worker and inference slots are released.
/// - A USD spend hold consumes the observed cost up to the hold and releases
///   the rest. Unknown cost consumes the whole estimate and charges it as
///   estimated spend: unknown is never treated as free.
/// - A quota hold consumes the reported quota units up to the hold. Unknown
///   units consume the whole hold.
/// - Holds that are no longer `Held` are skipped: never settled twice.
pub fn plan_settlement(holds: &[Reservation], observed: &UsageVector) -> Settlement {
    plan_settlement_priced(holds, observed, None)
}

/// [`plan_settlement`] for a metered route with a verified price. When no
/// cost was reported but the tokens were, the cost is estimated as tokens x
/// price (all input at the input price, cached included: conservative) and
/// charged as an estimate: consumed up to the hold, the rest released.
/// Only when the tokens are unknown too is the whole hold charged.
pub fn plan_settlement_priced(
    holds: &[Reservation],
    observed: &UsageVector,
    price: Option<&ApiPrice>,
) -> Settlement {
    let mut out = Settlement::default();
    let estimated = observed
        .cost_usd_micros
        .is_none()
        .then(|| estimate_cost(observed, price?))
        .flatten();
    let mut cost_left = observed.cost_usd_micros.or(estimated);
    let mut quota_left = observed.quota_units;
    let mut held_spend = 0u64;
    for r in holds.iter().filter(|r| r.state == ReservationState::Held) {
        let (consumed, released) = match &r.kind {
            ReservationKind::WorkerSlot | ReservationKind::InferenceSlot { .. } => (None, None),
            ReservationKind::Spend { amount } if amount.currency == Currency::usd() => {
                held_spend = held_spend.saturating_add(amount.micros);
                match cost_left.as_mut() {
                    Some(left) => {
                        let used = (*left).min(amount.micros);
                        *left -= used;
                        split(used, amount.micros, |micros| ReservationKind::Spend {
                            amount: Money {
                                currency: amount.currency.clone(),
                                micros,
                            },
                        })
                    }
                    None => {
                        let charged = out
                            .unobserved_spend
                            .get_or_insert_with(|| Money::usd_micros(0));
                        charged.micros = charged.micros.saturating_add(amount.micros);
                        (Some(r.kind.clone()), None)
                    }
                }
            }
            // A non-USD hold is never admitted; consume it unchanged.
            ReservationKind::Spend { .. } => (Some(r.kind.clone()), None),
            ReservationKind::Quota { units, unit } => match quota_left.as_mut() {
                Some(left) => {
                    let used = (*left).min(*units);
                    *left -= used;
                    split(used, *units, |units| ReservationKind::Quota {
                        units,
                        unit: unit.clone(),
                    })
                }
                None => (Some(r.kind.clone()), None),
            },
        };
        out.steps.push(SettlementStep {
            reservation: r.id,
            consumed,
            released,
        });
    }
    if let Some(cost) = observed.cost_usd_micros.or(estimated) {
        out.overshoot_usd_micros = cost.saturating_sub(held_spend);
    }
    if let Some(micros) = estimated.filter(|_| held_spend > 0) {
        out.unobserved_spend = Some(Money::usd_micros(micros));
    }
    out
}

/// The price if it is verified: it names its provenance and the date it was
/// observed. The router ranks and reserves only on such a price, and
/// settlement estimates only from one.
pub fn verified_price(price: Option<&ApiPrice>) -> Option<&ApiPrice> {
    price.filter(|p| !p.provenance.trim().is_empty() && !p.as_of.trim().is_empty())
}

/// Tokens x verified USD price, rounded up; `None` if either token count is
/// unknown, or the price is unverified or not in USD.
pub fn estimate_cost(observed: &UsageVector, price: &ApiPrice) -> Option<u64> {
    if price.currency != Currency::usd() || verified_price(Some(price)).is_none() {
        return None;
    }
    let total = u128::from(observed.input_tokens?) * u128::from(price.input_micros_per_mtok)
        + u128::from(observed.output_tokens?) * u128::from(price.output_micros_per_mtok);
    u64::try_from(total.div_ceil(1_000_000)).ok()
}

/// Consume `used` of a hold of `held`; the remainder is released.
fn split(
    used: u64,
    held: u64,
    kind: impl Fn(u64) -> ReservationKind,
) -> (Option<ReservationKind>, Option<ReservationKind>) {
    if used == 0 {
        return (None, None);
    }
    let rest = held - used;
    (Some(kind(used)), (rest > 0).then(|| kind(rest)))
}
