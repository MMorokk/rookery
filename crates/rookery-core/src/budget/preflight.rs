//! Local preflight estimate and the protected verification reserve
//! (spec 8.1 "Estimate, reserve and settle usage", 8.2 "Recover quality
//! during a run" item 3). Pure: no inference, no discovery, no probing.

use serde::{Deserialize, Serialize};

use super::{Dimension, UsageVector};
use crate::domain::budget::Currency;
use crate::domain::catalog::ApiPrice;
use crate::domain::provider::BillingMode;
use crate::ids::RoleName;

/// One role the run would start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightRole {
    /// Role name.
    pub role: RoleName,
    /// Optional work (debate, extra checks) that may be omitted.
    pub optional: bool,
    /// Billing mode of the selected route; `None` when the route is not
    /// fixed and its candidates disagree (cost and quota stay unknown).
    pub billing: Option<BillingMode>,
    /// Verified metered price of the selected route (API billing).
    pub price: Option<ApiPrice>,
}

/// Everything the preflight looks at. Gathered from trusted config and the
/// local usage ledger only.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreflightInputs {
    /// Roles the run would start.
    pub roles: Vec<PreflightRole>,
    /// Whether optional roles are planned. When not, they are listed in
    /// `Preflight::omitted_optional` and cost nothing.
    pub include_optional: bool,
    /// Measured input size per turn (context setup), when known.
    pub context_tokens: Option<u64>,
    /// Per-turn usage measured on comparable prior work.
    pub prior_turns: Vec<UsageVector>,
    /// Turns per role: (low, high).
    pub turns: (u32, u32),
    /// Likely retries per role, added to the high end.
    pub likely_retries: u32,
    /// Turns set aside for recovery (failover, replacement), reported
    /// separately from the range.
    pub recovery_turns: u32,
}

impl Default for PreflightInputs {
    fn default() -> Self {
        Self {
            roles: Vec::new(),
            include_optional: false,
            context_tokens: None,
            prior_turns: Vec::new(),
            turns: (1, 3),
            likely_retries: 0,
            recovery_turns: 0,
        }
    }
}

/// The projected usage range of a run (spec 8.1 "Show uncertainty and
/// missing measurements").
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Preflight {
    /// Low end: mandatory roles, fewest turns, smallest measured turn.
    pub low: UsageVector,
    /// High end: every planned role, most turns plus likely retries,
    /// largest measured turn.
    pub high: UsageVector,
    /// Separately labelled allowance for recovery.
    pub recovery_allowance: UsageVector,
    /// Dimensions the estimate cannot know (missing measurements).
    pub unknown: Vec<String>,
    /// Roles included in the estimate.
    pub roles: Vec<RoleName>,
    /// Optional roles left out.
    pub omitted_optional: Vec<String>,
}

/// Per-turn (low, high) usage of one role on its route.
fn per_turn(inputs: &PreflightInputs, role: &PreflightRole) -> (UsageVector, UsageVector) {
    let measured = |pick: fn(u64, u64) -> u64| {
        UsageVector::from_fn(|d| {
            inputs
                .prior_turns
                .iter()
                .filter_map(|t| t.get(d))
                .reduce(pick)
        })
    };
    let (mut low, mut high) = (measured(u64::min), measured(u64::max));
    if inputs.prior_turns.is_empty() {
        low.input_tokens = inputs.context_tokens;
        high.input_tokens = inputs.context_tokens;
    }
    for v in [&mut low, &mut high] {
        let billing = role.billing;
        // Money only for metered routes, from a verified USD price.
        v.cost_usd_micros = match billing {
            Some(BillingMode::Api) => role
                .price
                .as_ref()
                .filter(|p| p.currency == Currency::usd())
                .and_then(|p| {
                    let input = u128::from(v.input_tokens?) * u128::from(p.input_micros_per_mtok);
                    let output =
                        u128::from(v.output_tokens?) * u128::from(p.output_micros_per_mtok);
                    u64::try_from((input + output).div_ceil(1_000_000)).ok()
                }),
            Some(_) => Some(0),
            None => None,
        };
        // Quota only from measured quota reports, never from tokens.
        v.quota_units = match billing {
            Some(BillingMode::Subscription) => v.quota_units,
            Some(_) => Some(0),
            None => None,
        };
        v.local_compute_ms = match billing {
            Some(BillingMode::Local) => v.local_compute_ms,
            Some(_) => Some(0),
            None => None,
        };
    }
    (low, high)
}

/// Project a run's usage. Pure: no inference, no network.
pub fn preflight(inputs: &PreflightInputs) -> Preflight {
    let (turns_low, turns_high) = inputs.turns;
    let high_turns = u64::from(turns_high.max(turns_low)) + u64::from(inputs.likely_retries);
    let mut low = UsageVector::zero();
    let mut high = UsageVector::zero();
    let mut recovery_turn: Option<UsageVector> = None;
    let mut roles = Vec::new();
    let mut omitted_optional = Vec::new();
    for role in &inputs.roles {
        if role.optional && !inputs.include_optional {
            omitted_optional.push(role.role.to_string());
            continue;
        }
        let (turn_low, turn_high) = per_turn(inputs, role);
        if !role.optional {
            low = low.plus(&turn_low.times(u64::from(turns_low)));
        }
        high = high.plus(&turn_high.times(high_turns));
        recovery_turn = Some(match recovery_turn {
            Some(r) => r.max(&turn_high),
            None => turn_high,
        });
        roles.push(role.role.clone());
    }
    let recovery_allowance = recovery_turn
        .unwrap_or_else(UsageVector::zero)
        .times(u64::from(inputs.recovery_turns));
    let mut unknown = high.unknown_dimensions();
    for d in low.unknown_dimensions() {
        if !unknown.contains(&d) {
            unknown.push(d);
        }
    }
    Preflight {
        low,
        high,
        recovery_allowance,
        unknown,
        roles,
        omitted_optional,
    }
}

/// Whether optional work may spend (spec 8.2 item 3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReserveDecision {
    /// What optional work may still spend per dimension, after outstanding
    /// liabilities and mandatory work were subtracted once. `None`: the
    /// remaining budget is unknown, so there is no verified pressure.
    pub allowance: UsageVector,
    /// Dimensions where the remaining budget cannot fund mandatory work and
    /// the liabilities. Required checks there must be checkpointed and the
    /// shortfall shown.
    pub shortfall: Vec<String>,
    /// Dimensions whose remaining budget, liabilities or mandatory estimate
    /// is unknown.
    pub unknown: Vec<String>,
}

impl ReserveDecision {
    /// Whether the mandatory work and liabilities fit.
    pub fn mandatory_funded(&self) -> bool {
        self.shortfall.is_empty()
    }

    /// Whether optional work estimated at `optional` may start. Under a
    /// known allowance it must fit, and an unknown optional estimate does
    /// not fit. An unknown remaining budget is not verified pressure.
    pub fn may_spend(&self, optional: &UsageVector) -> bool {
        self.mandatory_funded()
            && Dimension::ALL
                .into_iter()
                .all(|d| match self.allowance.get(d) {
                    None => true,
                    Some(allowance) => optional.get(d).is_some_and(|o| o <= allowance),
                })
    }
}

/// Protect the capacity needed for required verification: subtract the
/// outstanding `liabilities` and the estimated `mandatory` work once from
/// `remaining`, per dimension, and leave the rest to optional work.
///
/// A dimension with an unknown remaining budget imposes no limit (and is
/// reported). A dimension with a known budget but unknown liabilities or
/// mandatory estimate leaves optional work nothing: what must be protected
/// cannot be measured.
///
/// For a subscription account, `remaining` must be measured against the
/// operator cap (`ProfileBinding::effective_cap()`, spec 7.8), never against
/// the provider limit.
pub fn protected_reserve(
    remaining: &UsageVector,
    liabilities: &UsageVector,
    mandatory: &UsageVector,
) -> ReserveDecision {
    let mut allowance = UsageVector::default();
    let mut shortfall = Vec::new();
    let mut unknown = Vec::new();
    for d in Dimension::ALL {
        let Some(left) = remaining.get(d) else {
            unknown.push(d.name().to_owned());
            continue;
        };
        let need = liabilities
            .get(d)
            .zip(mandatory.get(d))
            .map(|(l, m)| l.saturating_add(m));
        let value = match need {
            None => {
                unknown.push(d.name().to_owned());
                0
            }
            Some(need) if need > left => {
                shortfall.push(d.name().to_owned());
                0
            }
            Some(need) => left - need,
        };
        allowance.set(d, Some(value));
    }
    ReserveDecision {
        allowance,
        shortfall,
        unknown,
    }
}
