use super::*;
use std::cmp::Reverse;

/// Normalized balanced ranking weights, in cost, latency, quality order.
#[derive(Clone, Copy, Debug)]
pub struct Weights(pub u16, pub u16, pub u16);
impl Default for Weights {
    fn default() -> Self {
        Self(5, 2, 3)
    }
}

pub(super) fn estimate(entry: &RouteEntry, input: u32, output: u32) -> Option<Money> {
    if entry.billing_mode != BillingMode::Api || input == 0 || output == 0 {
        return None;
    }
    let p = entry.cost.api_price.as_ref()?;
    if p.provenance.trim().is_empty() || p.as_of.trim().is_empty() {
        return None;
    }
    let total = u128::from(input) * u128::from(p.input_micros_per_mtok)
        + u128::from(output) * u128::from(p.output_micros_per_mtok);
    Some(Money {
        currency: p.currency.clone(),
        micros: total.div_ceil(1_000_000).try_into().ok()?,
    })
}

pub(super) struct Candidate<'a> {
    pub entry: &'a RouteEntry,
    pub status: &'a Status,
    pub estimate: Option<Money>,
    pub requests: Vec<ReservationRequest>,
}
impl Candidate<'_> {
    fn quality(&self) -> u16 {
        let q = &self.status.quality;
        q.success_permille.min(q.tool_reliability_permille)
    }
    fn cost(&self, money: bool) -> Option<u128> {
        let base = if money {
            u128::from(self.estimate.as_ref()?.micros)
        } else {
            u128::from(self.entry.cost.relative_cost?)
        };
        // Compare expected completed work, allowing for retries and queue pressure.
        Some(
            (base * 1_000_000 * (1000 + u128::from(self.status.pressure_permille)))
                .div_ceil(u128::from(self.quality())),
        )
    }
}

/// Choose one cost basis for the entire candidate set. Switching bases in
/// pairwise comparisons could produce a non-transitive order.
pub(super) fn rank(
    candidates: &mut [Candidate<'_>],
    strategy: RoutingStrategy,
    weights: Weights,
) -> String {
    let money = candidates.iter().all(|c| c.estimate.is_some());
    let balanced = strategy == RoutingStrategy::Balanced
        && candidates
            .iter()
            .all(|c| c.cost(money).is_some() && c.status.latency_ms.is_some())
        && !matches!(weights, Weights(0, 0, 0));
    let max_cost = candidates
        .iter()
        .filter_map(|c| c.cost(money))
        .max()
        .unwrap_or(1)
        .max(1);
    let max_latency = candidates
        .iter()
        .filter_map(|c| c.status.latency_ms)
        .max()
        .unwrap_or(1)
        .max(1);
    candidates.sort_by_key(|c| {
        let cost = c.cost(money).unwrap_or(u128::MAX);
        let latency = c.status.latency_ms.unwrap_or(u64::MAX);
        let loss = u128::from(1000 - c.quality());
        let score = if balanced {
            cost * 1000 / max_cost * u128::from(weights.0)
                + u128::from(latency) * 1000 / u128::from(max_latency) * u128::from(weights.1)
                + loss * u128::from(weights.2)
        } else if strategy == RoutingStrategy::QualityFirst {
            loss
        } else {
            0
        };
        (
            score,
            cost,
            latency,
            Reverse(c.quality()),
            c.entry.id.clone(),
        )
    });
    let mode = if strategy == RoutingStrategy::Balanced && !balanced {
        "CostFirst (missing metrics or zero weights, reduced confidence)".to_owned()
    } else {
        format!("{strategy:?}")
    };
    format!(
        "{mode}, {}",
        if money {
            "estimated USD"
        } else {
            "relative policy weights, unknown last"
        }
    )
}
