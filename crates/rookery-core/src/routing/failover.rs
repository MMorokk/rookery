//! Failover selection (spec 7.2, 7.7, 7.8). Pure and deterministic: every
//! input is read through sorted maps or order-free reductions, so the result
//! never depends on the order of the catalog, cooldowns or usage reports.
//!
//! Failover does not go through `escalation_gate`; the caller (the recovery
//! driver) owns failover limits and never fails over a content refusal.

use super::*;
use crate::config::{AccountPool, ResiliencePolicy};
use crate::resilience::{AccountUsage, BucketState, CooldownRecord, SwitchTier};
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, Reverse};

/// A typed rejection and its human-readable reason.
pub(super) type Rejection = (RejectCode, String);

/// Why a candidate route was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RejectCode {
    /// Its quota bucket is cooling down or its circuit is open.
    CoolingDown,
    /// Its quota bucket is exhausted.
    Exhausted,
    /// Outside the authorized role, team, project, pool or provider policy.
    NotAuthorized,
    /// The data must stay local and the route is not provably local.
    LocalOnly,
    /// A strict route pin blocks reassignment.
    StrictPin,
    /// Below the task floor, outside the ceiling, uncalibrated, or below the
    /// previous band without downgrade authorization.
    QualityBelowFloor,
    /// Unverified binding or a missing required capability.
    Capability,
    /// Insufficient verified context.
    Context,
    /// Spend or reservation limits.
    Budget,
    /// Excluded to keep review independent.
    ReviewIndependence,
    /// Not ready, already tried, or cannot meet the deadline.
    Capacity,
    /// Reported usage reached the operator cap or pool switch point.
    OperatorCap,
    /// The account is capped but its usage is unknown.
    CapUnenforceable,
}

/// Quality of a route on a task family, as compared during failover.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QualityEvidence {
    /// Verified quality band.
    pub band: QualityTier,
    /// Measured success rate in basis points, when measured.
    #[serde(default)]
    pub success_rate_bp: Option<u32>,
    /// Benchmark version the rate was measured on. `None` is the catalog's
    /// unversioned calibration suite; rates compare only on equal versions.
    #[serde(default)]
    pub benchmark_version: Option<u32>,
}

impl QualityEvidence {
    /// Evidence from catalog calibration.
    pub fn measured(band: QualityTier, quality: &MeasuredQuality) -> Self {
        Self {
            band,
            success_rate_bp: Some(u32::from(quality.success_permille) * 10),
            benchmark_version: None,
        }
    }
}

/// Inputs to one failover decision. Construct from trusted daemon state only.
#[derive(Debug, Clone)]
pub struct FailoverRequest<'a> {
    /// Task being recovered.
    pub task: &'a Task,
    /// Role the task runs under.
    pub role: &'a RoleName,
    /// Task requirements.
    pub requirements: Requirements,
    /// Route that failed.
    pub previous: &'a RouteId,
    /// Verified quality of the previous route; defaults to its catalog
    /// calibration.
    pub previous_quality: Option<QualityEvidence>,
    /// Routes already tried during this recovery.
    pub tried: &'a BTreeSet<RouteId>,
    /// Health of quota buckets.
    pub cooldowns: &'a [CooldownRecord],
    /// Operator-authorized account pools (machine config).
    pub pools: &'a BTreeMap<PoolName, AccountPool>,
    /// Effective resilience policy.
    pub policy: &'a ResiliencePolicy,
    /// Latest reported usage per profile. Missing means unknown.
    pub usage: &'a BTreeMap<ProfileName, AccountUsage>,
}

/// Outcome of failover selection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FailoverDecision {
    /// Replacement route; `None` blocks the task with the reason recorded.
    pub selected: Option<RouteId>,
    /// Tier of the switch. Without a selection: `SameRoute` under a strict
    /// pin, otherwise `Provider` (the last tier evaluated).
    pub tier: SwitchTier,
    /// Persistable explanation with a code for every rejection.
    pub explanation: RouteDecision,
    /// Provisional holds for the selected route.
    pub requests: Vec<ReservationRequest>,
}

/// The first acknowledged pool, in name order, holding `profile`.
fn pool_of<'p>(
    pools: &'p BTreeMap<PoolName, AccountPool>,
    profile: &ProfileName,
    provider: ProviderKind,
) -> Option<(&'p PoolName, &'p AccountPool)> {
    pools.iter().find(|(_, p)| {
        p.terms_acknowledged && p.provider == provider && p.members.contains(profile)
    })
}

fn model_key(model: &ModelSelector) -> &str {
    match model {
        ModelSelector::Provider { model_id } => model_id,
        ModelSelector::Local { model_ref } => model_ref.as_str(),
    }
}

impl Router<'_> {
    fn account(&self, entry: &RouteEntry) -> Option<&AccountRef> {
        self.machine
            .bindings
            .get(&entry.profile)?
            .account_ref
            .as_ref()
    }

    /// Active cooldown covering the route. Exhaustion wins over a cooldown,
    /// whatever the record order.
    fn cooldown(&self, entry: &RouteEntry, cooldowns: &[CooldownRecord]) -> Option<Rejection> {
        let account = self.account(entry);
        let model = model_key(&entry.model);
        let exhausted = cooldowns
            .iter()
            .filter(|c| {
                c.state != BucketState::Healthy
                    && c.until.is_none_or(|t| t > self.now)
                    && c.bucket.provider == entry.provider
                    && c.bucket.account.as_ref().is_none_or(|a| Some(a) == account)
                    && c.bucket.model.as_deref().is_none_or(|m| m == model)
            })
            .map(|c| c.state == BucketState::Exhausted)
            .max()?;
        Some(if exhausted {
            (RejectCode::Exhausted, "quota bucket exhausted".to_owned())
        } else {
            (
                RejectCode::CoolingDown,
                "quota bucket cooling down or circuit open".to_owned(),
            )
        })
    }

    /// Headroom against the cap or pool switch point (spec 7.8):
    /// `Some` when known, `None` when unknown or the route is neither capped
    /// nor pooled.
    fn headroom(
        &self,
        entry: &RouteEntry,
        req: &FailoverRequest<'_>,
    ) -> Result<Option<f64>, Rejection> {
        let Some(binding) = self.machine.bindings.get(&entry.profile) else {
            return Ok(None);
        };
        let pool = pool_of(req.pools, &entry.profile, entry.provider);
        let point = match (pool, binding.usage_cap) {
            (Some((_, p)), _) => p.switch_point(binding),
            (None, Some(cap)) => cap.max_fraction,
            (None, None) => return Ok(None),
        };
        let used = req
            .usage
            .get(&entry.profile)
            .and_then(|u| u.used_fraction)
            // Out-of-range or non-finite reports are unknown, never headroom.
            .filter(|f| (0.0..=1.0).contains(f));
        match used {
            Some(used) if point - used <= 0.0 => {
                let what = if binding.usage_cap.is_some_and(|c| c.max_fraction <= point) {
                    "operator cap"
                } else {
                    "pool switch threshold"
                };
                Err((
                    RejectCode::OperatorCap,
                    format!("{what} reached: used {used:.3} of {point:.3}"),
                ))
            }
            Some(used) => Ok(Some(point - used)),
            None if binding.usage_cap.is_some_and(|c| !c.allow_unknown_usage) => Err((
                RejectCode::CapUnenforceable,
                "usage unknown, operator cap cannot be enforced".to_owned(),
            )),
            None => Ok(None),
        }
    }

    /// Select the closest qualified replacement for a failed route: another
    /// account of the same pool on the same model first (spec 7.7 tier 2),
    /// then the spec 7.2 ranking across providers and local routes.
    pub fn select_failover(&self, req: &FailoverRequest<'_>) -> FailoverDecision {
        let task = req.task;
        let reqs = &req.requirements;
        let family = task.family.as_deref();
        let team = self.policy.routing.as_ref();
        let class = classify(
            &format!(
                "{} {} {}",
                task.title,
                task.description,
                task.acceptance.join(" ")
            ),
            reqs.signals,
            Some((task.complexity, task.risk)),
            team,
        );
        let strategy = team.map_or(RoutingStrategy::CostFirst, |p| p.strategy);
        let fixed = self
            .policy
            .roles
            .get(req.role)
            .and_then(|r| match &r.selection {
                RouteSelection::Fixed { route, .. } => Some(route),
                _ => None,
            });
        let pin = reqs
            .pin
            .as_ref()
            .or(fixed)
            .filter(|_| req.policy.respect_strict_pins);

        let previous = self.catalog.get(req.previous);
        let prev_profile = self
            .machine
            .model_routes
            .get(req.previous)
            .map(|r| &r.profile);
        let prev_binding = prev_profile.and_then(|p| self.machine.bindings.get(p));
        let prev_provider = prev_binding.map(|b| b.provider);
        let prev_account = prev_binding.and_then(|b| b.account_ref.as_ref());
        let pool = prev_profile
            .zip(prev_provider)
            .and_then(|(p, k)| pool_of(req.pools, p, k));
        let pool_routes: BTreeSet<&RouteId> = match (previous, pool) {
            (Some(prev), Some((_, pool))) => self
                .catalog
                .values()
                .filter(|e| {
                    e.profile != prev.profile
                        && e.provider == pool.provider
                        && e.model == prev.model
                        && pool.members.contains(&e.profile)
                })
                .map(|e| &e.id)
                .collect(),
            _ => BTreeSet::new(),
        };
        let prev_quality = req.previous_quality.or_else(|| {
            previous.and_then(|p| {
                p.measured
                    .as_ref()
                    .map(|m| QualityEvidence::measured(p.tier_for(family), m))
            })
        });
        // The band is configuration, not measurement. An unresolvable previous
        // route fails closed: nothing below the top band without authorization.
        let prev_band = req
            .previous_quality
            .map(|q| q.band)
            .or_else(|| previous.map(|p| p.tier_for(family)))
            .unwrap_or(QualityTier::Premium);

        let hook = |e: &RouteEntry| -> Result<(), Rejection> {
            if let Some(pin) = pin.filter(|p| **p != e.id) {
                return Err((
                    RejectCode::StrictPin,
                    format!("strict pin {pin} blocks reassignment"),
                ));
            }
            if let Some(rejection) = self.cooldown(e, req.cooldowns) {
                return Err(rejection);
            }
            if e.id == *req.previous || req.tried.contains(&e.id) {
                return Err((
                    RejectCode::Capacity,
                    "failed or already tried in this recovery".to_owned(),
                ));
            }
            self.headroom(e, req)?;
            if pool_routes.contains(&e.id) {
                return Ok(());
            }
            let not = |reason: &str| Err((RejectCode::NotAuthorized, reason.to_owned()));
            if !req.policy.enabled {
                // Pool-only rotation (ruling R21): tier 2 within the pool on
                // the same model, never another model, account or provider.
                return not("resilience off: only pool routes on the same model rotate");
            }
            if prev_provider.is_none() && !e.is_local() {
                // Without the previous binding AP-01 cannot be checked: fail closed.
                return not("previous route unresolved, cloud failover blocked");
            }
            if Some(e.provider) == prev_provider {
                let pooled = pool.is_some_and(|(_, p)| p.members.contains(&e.profile));
                if self.account(e) != prev_account && !pooled {
                    return not("another account of the provider outside an authorized pool");
                }
            } else if e.is_local() {
                if !req.policy.allow_local_fallback {
                    return not("local fallback disabled");
                }
            } else if !req.policy.allow_cross_provider {
                return not("cross-provider failover disabled");
            }
            Ok(())
        };

        let mut decision = RouteDecision {
            run_id: task.run_id,
            task_id: task.id,
            policy_version: self.policy.version.clone(),
            selected: None,
            reason: String::new(),
            candidates: Vec::new(),
            escalated_from: None,
            pinned: pin.is_some(),
            decided_at: self.now,
        };
        let mut pooled = Vec::new();
        let mut others = Vec::new();
        for entry in self.catalog.values() {
            let (hold_in, hold_out) = reqs.hold.unwrap_or((reqs.input, reqs.output));
            let amount = estimate(entry, hold_in, hold_out);
            let band = entry.tier_for(family);
            let rejection =
                match self.qualify(entry, task, req.role, reqs, class, amount.clone(), &hook) {
                    Ok(_) if band < prev_band && !reqs.downgrade_authorized => Some((
                        RejectCode::QualityBelowFloor,
                        "below the previous quality band, downgrade not authorized".to_owned(),
                    )),
                    Ok(c) if pool_routes.contains(&entry.id) => {
                        pooled.push(c);
                        None
                    }
                    Ok(c) => {
                        others.push(c);
                        None
                    }
                    Err(rejection) => Some(rejection),
                };
            let (code, rejected_reason) = rejection.unzip();
            decision.candidates.push(CandidateEvaluation {
                route: entry.id.clone(),
                tier: band,
                eligible: rejected_reason.is_none(),
                rejected_reason,
                estimated_cost: amount,
                relative_cost: entry.cost.relative_cost,
                code,
            });
        }

        let mut reason = format!(
            "failover from {}, {:?} {:?}, floor {:?}, previous band {prev_band:?}",
            req.previous, class.band, class.risk, class.floor
        );
        if let Some(pin) = pin {
            reason.push_str(&format!(", strict pin {pin}"));
        }
        let mut winner: Option<(&Candidate<'_>, SwitchTier)> = None;
        if !pooled.is_empty() {
            let (name, pool) = pool.expect("pooled candidates imply a pool");
            let priority = |c: &Candidate<'_>| {
                pool.members
                    .iter()
                    .position(|m| *m == c.entry.profile)
                    .unwrap_or(usize::MAX)
            };
            let headroom = |c: &Candidate<'_>| self.headroom(c.entry, req).ok().flatten();
            pooled.sort_by(|a, b| {
                let by_headroom = match (headroom(a), headroom(b)) {
                    (Some(x), Some(y)) => y.total_cmp(&x),
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (None, None) => Ordering::Equal,
                };
                by_headroom
                    .then(priority(a).cmp(&priority(b)))
                    .then_with(|| a.entry.id.cmp(&b.entry.id))
            });
            reason.push_str(&format!(", pool {name}, most verified headroom first"));
            for c in &pooled {
                match headroom(c) {
                    Some(h) => reason.push_str(&format!("; {} headroom {h:.3}", c.entry.id)),
                    None => reason.push_str(&format!("; {} headroom unknown", c.entry.id)),
                }
            }
            winner = pooled.first().map(|c| (c, SwitchTier::PoolRoute));
        } else if !others.is_empty() {
            let mode = rank(&mut others, strategy, self.snapshot.weights);
            let comparable = prev_quality.is_some_and(|p| {
                p.success_rate_bp.is_some()
                    && others.iter().all(|c| {
                        let q =
                            QualityEvidence::measured(c.entry.tier_for(family), &c.status.quality);
                        q.success_rate_bp.is_some() && q.benchmark_version == p.benchmark_version
                    })
            });
            let prev_bp = prev_quality.and_then(|p| p.success_rate_bp).unwrap_or(0);
            let prev_tools = previous.map(|p| &p.capabilities);
            // Stable sort: ties keep the strategy order from `rank`, whose
            // last key is the route ID.
            others.sort_by_key(|c| {
                let band = c.entry.tier_for(family).min(prev_band);
                let shortfall = if comparable {
                    prev_bp.saturating_sub(u32::from(c.status.quality.success_permille) * 10)
                } else {
                    0
                };
                let coverage =
                    prev_tools.map_or(0, |t| t.intersection(&c.entry.capabilities).count());
                (Reverse(band), shortfall, Reverse(coverage))
            });
            reason.push_str(&format!(", provider tier, {mode}"));
            if !comparable {
                reason.push_str(", limited confidence: success rates not comparable");
            }
            for c in &others {
                reason.push_str(&format!(
                    "; {} band {:?} success {}‰ tools {}‰ latency {:?} ms",
                    c.entry.id,
                    c.entry.tier_for(family),
                    c.status.quality.success_permille,
                    c.status.quality.tool_reliability_permille,
                    c.status.latency_ms,
                ));
            }
            winner = others.first().map(|c| (c, SwitchTier::Provider));
        }
        let (tier, requests) = match winner {
            Some((c, tier)) => {
                decision.selected = Some(c.entry.id.clone());
                reason.push_str(&format!(
                    ", selected {} ({}, {}, {:?})",
                    c.entry.id, c.entry.profile, c.entry.billing_mode, c.entry.model
                ));
                (tier, c.requests.clone())
            }
            None => {
                reason.push_str(if pin.is_some() {
                    ", strict pin blocks reassignment until approved"
                } else {
                    ", no qualified replacement"
                });
                let tier = if pin.is_some() {
                    SwitchTier::SameRoute
                } else {
                    SwitchTier::Provider
                };
                (tier, Vec::new())
            }
        };
        decision.reason = redact(&reason).into_owned();
        FailoverDecision {
            selected: decision.selected.clone(),
            tier,
            explanation: decision,
            requests,
        }
    }
}
