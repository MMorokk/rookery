//! Resilience, token-economy and account-pool configuration
//! (spec 7.4, 7.7, 7.8, 8.1).

use serde::{Deserialize, Serialize};

use super::machine::ProfileBinding;
use super::ConfigIssue;
use crate::domain::provider::ProviderKind;
use crate::ids::ProfileName;

/// How failover chooses a replacement route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum FailoverStrategy {
    /// Closest qualified route per spec 7.2 ranking.
    #[default]
    ClosestQualified,
}

/// Failover and retry policy. Disabled by default: with `enabled = false`
/// existing behaviour (pause without fallback) is unchanged.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResiliencePolicy {
    /// Master switch.
    #[serde(default)]
    pub enabled: bool,
    /// Replacement strategy.
    #[serde(default)]
    pub strategy: FailoverStrategy,
    /// Allow switching to another provider.
    #[serde(default = "yes")]
    pub allow_cross_provider: bool,
    /// Allow falling back to a qualified local route.
    #[serde(default = "yes")]
    pub allow_local_fallback: bool,
    /// Never override a strict route pin.
    #[serde(default = "yes")]
    pub respect_strict_pins: bool,
    /// Failovers per task.
    #[serde(default = "d2")]
    pub max_failovers_per_task: u32,
    /// Failovers per run.
    #[serde(default = "d8")]
    pub max_failovers_per_run: u32,
    /// Retries of transient errors.
    #[serde(default = "d2")]
    pub max_transient_retries: u32,
    /// First retry delay, milliseconds.
    #[serde(default = "d1000")]
    pub retry_initial_ms: u64,
    /// Retry delay ceiling, milliseconds.
    #[serde(default = "d30000")]
    pub retry_max_ms: u64,
    /// Minimum cooldown for a limited quota bucket, seconds.
    #[serde(default = "d60")]
    pub min_cooldown_seconds: u64,
    /// Interval between capacity re-checks of blocked work, seconds.
    #[serde(default = "d60")]
    pub recheck_capacity_seconds: u64,
    /// Resume blocked work automatically when capacity returns.
    #[serde(default = "yes")]
    pub resume_blocked_on_capacity: bool,
    /// Reported share of the quota window at which running work is handed
    /// over before the provider rejects it (spec 7.9), used when neither a
    /// pool switch point nor an operator cap is lower. In (0, 1]; a manifest
    /// may only lower it.
    #[serde(default = "d095", skip_serializing_if = "is_d095")]
    pub handoff_threshold: f64,
}

fn yes() -> bool {
    true
}
fn d2() -> u32 {
    2
}
fn d8() -> u32 {
    8
}
fn d1000() -> u64 {
    1000
}
fn d30000() -> u64 {
    30_000
}
fn d60() -> u64 {
    60
}
fn d095() -> f64 {
    0.95
}
fn is_d095(v: &f64) -> bool {
    (*v - 0.95).abs() < f64::EPSILON
}

// Validation rejects NaN, so equality is reflexive for any accepted config.
impl Eq for ResiliencePolicy {}

impl Default for ResiliencePolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            strategy: FailoverStrategy::default(),
            allow_cross_provider: true,
            allow_local_fallback: true,
            respect_strict_pins: true,
            max_failovers_per_task: 2,
            max_failovers_per_run: 8,
            max_transient_retries: 2,
            retry_initial_ms: 1000,
            retry_max_ms: 30_000,
            min_cooldown_seconds: 60,
            recheck_capacity_seconds: 60,
            resume_blocked_on_capacity: true,
            handoff_threshold: 0.95,
        }
    }
}

impl ResiliencePolicy {
    pub(crate) fn validate(&self, path: &str, issues: &mut Vec<ConfigIssue>) {
        if !(self.handoff_threshold.is_finite()
            && self.handoff_threshold > 0.0
            && self.handoff_threshold <= 1.0)
        {
            issues.push(ConfigIssue::new(
                format!("{path}.handoff_threshold"),
                format!(
                    "{} is invalid; must be a finite number in (0, 1]",
                    self.handoff_threshold
                ),
            ));
        }
        if self.retry_initial_ms > self.retry_max_ms {
            issues.push(ConfigIssue::new(
                format!("{path}.retry_initial_ms"),
                format!(
                    "{} exceeds retry_max_ms = {}; lower it or raise `retry_max_ms`",
                    self.retry_initial_ms, self.retry_max_ms
                ),
            ));
        }
    }

    /// Loosening problems when `self` (a manifest request) is compared with
    /// `max` (the machine policy). Empty when `self` is equal or tighter.
    pub(crate) fn loosening_vs(&self, max: &Self) -> Vec<(&'static str, String)> {
        let mut out = Vec::new();
        for (field, r, m) in [
            ("enabled", self.enabled, max.enabled),
            (
                "allow_cross_provider",
                self.allow_cross_provider,
                max.allow_cross_provider,
            ),
            (
                "allow_local_fallback",
                self.allow_local_fallback,
                max.allow_local_fallback,
            ),
            (
                "resume_blocked_on_capacity",
                self.resume_blocked_on_capacity,
                max.resume_blocked_on_capacity,
            ),
        ] {
            if r && !m {
                out.push((
                    field,
                    "requests `true` but the machine policy has `false`".to_owned(),
                ));
            }
        }
        if !self.respect_strict_pins && max.respect_strict_pins {
            out.push((
                "respect_strict_pins",
                "requests `false` but the machine policy has `true`".to_owned(),
            ));
        }
        for (field, r, m) in [
            (
                "max_failovers_per_task",
                self.max_failovers_per_task,
                max.max_failovers_per_task,
            ),
            (
                "max_failovers_per_run",
                self.max_failovers_per_run,
                max.max_failovers_per_run,
            ),
            (
                "max_transient_retries",
                self.max_transient_retries,
                max.max_transient_retries,
            ),
        ] {
            if r > m {
                out.push((
                    field,
                    format!("requests {r} but the machine maximum is {m}"),
                ));
            }
        }
        if self.handoff_threshold > max.handoff_threshold {
            out.push((
                "handoff_threshold",
                format!(
                    "requests {} but the machine maximum is {}; a manifest may only lower it",
                    self.handoff_threshold, max.handoff_threshold
                ),
            ));
        }
        for (field, r, m) in [
            (
                "min_cooldown_seconds",
                self.min_cooldown_seconds,
                max.min_cooldown_seconds,
            ),
            (
                "recheck_capacity_seconds",
                self.recheck_capacity_seconds,
                max.recheck_capacity_seconds,
            ),
            (
                "retry_initial_ms",
                self.retry_initial_ms,
                max.retry_initial_ms,
            ),
            ("retry_max_ms", self.retry_max_ms, max.retry_max_ms),
        ] {
            if r < m {
                out.push((
                    field,
                    format!("requests {r} but the machine minimum is {m}; a manifest may only raise timing fields"),
                ));
            }
        }
        out
    }
}

/// Token-economy profile: ceiling of concurrent model turns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EfficiencyProfile {
    /// 2 concurrent model turns.
    Economy,
    /// 4 concurrent model turns.
    #[default]
    Balanced,
    /// 8 concurrent model turns.
    Quality,
}

impl EfficiencyProfile {
    /// Concurrent model-turn ceiling.
    pub fn ceiling(self) -> u32 {
        match self {
            Self::Economy => 2,
            Self::Balanced => 4,
            Self::Quality => 8,
        }
    }
}

/// Per-team efficiency settings (spec 8.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EfficiencyPolicy {
    /// Profile.
    #[serde(default)]
    pub profile: EfficiencyProfile,
    /// Wake workers on events rather than polling.
    #[serde(default = "yes")]
    pub event_driven: bool,
    /// Identical calls tolerated without progress.
    #[serde(default = "d2")]
    pub max_repeated_calls_without_progress: u32,
    /// Context fill target, percent (1..=100).
    #[serde(default = "d70")]
    pub context_target_percent: u8,
    /// Budget warning threshold, percent (1..=100).
    #[serde(default = "d80")]
    pub warn_budget_percent: u8,
    /// Use local embeddings for retrieval.
    #[serde(default)]
    pub local_embeddings: bool,
    /// Optional tighter cap on concurrent model turns.
    #[serde(default)]
    pub max_parallel_turns: Option<u32>,
}

fn d70() -> u8 {
    70
}
fn d80() -> u8 {
    80
}

impl Default for EfficiencyPolicy {
    fn default() -> Self {
        Self {
            profile: EfficiencyProfile::default(),
            event_driven: true,
            max_repeated_calls_without_progress: 2,
            context_target_percent: 70,
            warn_budget_percent: 80,
            local_embeddings: false,
            max_parallel_turns: None,
        }
    }
}

impl EfficiencyPolicy {
    /// Effective ceiling: the profile ceiling, tightened by `max_parallel_turns`.
    pub fn effective_ceiling(&self) -> u32 {
        self.profile
            .ceiling()
            .min(self.max_parallel_turns.unwrap_or(u32::MAX))
    }

    pub(crate) fn validate(&self, path: &str, issues: &mut Vec<ConfigIssue>) {
        for (field, v) in [
            ("context_target_percent", self.context_target_percent),
            ("warn_budget_percent", self.warn_budget_percent),
        ] {
            if !(1..=100).contains(&v) {
                issues.push(ConfigIssue::new(
                    format!("{path}.{field}"),
                    format!("{v} is out of range; must be in 1..=100"),
                ));
            }
        }
        if self.max_parallel_turns == Some(0) {
            issues.push(ConfigIssue::new(
                format!("{path}.max_parallel_turns"),
                "must be at least 1",
            ));
        }
    }
}

/// Operator cap on how much of an account's quota rookery may use (spec 7.8).
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UsageCap {
    /// Fraction of the quota, in (0, 1].
    pub max_fraction: f64,
    /// Keep using the account when its usage cannot be measured.
    #[serde(default)]
    pub allow_unknown_usage: bool,
}

// Validation rejects NaN, so equality is reflexive for any accepted config.
impl Eq for UsageCap {}

impl UsageCap {
    /// Why this cap forbids a new turn at the reported `used` fraction, or
    /// `None` (spec 7.8): used at or over the cap, or usage unknown without
    /// `allow_unknown_usage`. An out-of-range or non-finite report counts as
    /// unknown. The one rule every launch path applies: the router's
    /// failover headroom filter and the daemon's dispatch, recovery, wake and
    /// launch checks all derive from it.
    pub fn blocks(&self, used: Option<f64>) -> Option<String> {
        match used.filter(|f| (0.0..=1.0).contains(f)) {
            Some(used) if used >= self.max_fraction => Some(format!(
                "operator cap reached: used {used:.3} of {:.3}",
                self.max_fraction
            )),
            Some(_) => None,
            None if self.allow_unknown_usage => None,
            None => Some("usage unknown, operator cap cannot be enforced".to_owned()),
        }
    }

    pub(crate) fn validate(&self, path: &str, issues: &mut Vec<ConfigIssue>) {
        if !(self.max_fraction.is_finite() && self.max_fraction > 0.0 && self.max_fraction <= 1.0) {
            issues.push(ConfigIssue::new(
                format!("{path}.max_fraction"),
                format!(
                    "{} is invalid; must be a finite number in (0, 1]",
                    self.max_fraction
                ),
            ));
        }
    }
}

impl ProfileBinding {
    /// Quota fraction rookery may use: the cap, or 1.0 when uncapped.
    pub fn effective_cap(&self) -> f64 {
        self.usage_cap.map_or(1.0, |c| c.max_fraction)
    }
}

/// An operator-authorized pool of interchangeable accounts of one provider
/// (spec 7.7). Machine config only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountPool {
    /// Provider shared by every member.
    pub provider: ProviderKind,
    /// Member profiles in priority order.
    pub members: Vec<ProfileName>,
    /// Usage fraction at which to switch.
    #[serde(default = "d098")]
    pub switch_threshold: f64,
    /// Allow in-session switching where the harness supports it.
    #[serde(default = "yes")]
    pub in_session: bool,
    /// The operator confirms pooling complies with the provider terms.
    #[serde(default)]
    pub terms_acknowledged: bool,
}

// Validation rejects NaN, so equality is reflexive for any accepted config.
impl Eq for AccountPool {}

fn d098() -> f64 {
    0.98
}

impl AccountPool {
    /// Usage fraction at which a member is left: the lower of the pool
    /// threshold and the member's own cap.
    pub fn switch_point(&self, binding: &ProfileBinding) -> f64 {
        self.switch_threshold.min(binding.effective_cap())
    }

    pub(crate) fn validate(
        &self,
        path: &str,
        bindings: &std::collections::BTreeMap<ProfileName, ProfileBinding>,
        issues: &mut Vec<ConfigIssue>,
    ) {
        if !(self.switch_threshold.is_finite()
            && self.switch_threshold > 0.0
            && self.switch_threshold <= 1.0)
        {
            issues.push(ConfigIssue::new(
                format!("{path}.switch_threshold"),
                format!(
                    "{} is invalid; must be a finite number in (0, 1]",
                    self.switch_threshold
                ),
            ));
        }
        if self.members.len() < 2 {
            issues.push(ConfigIssue::new(
                format!("{path}.members"),
                "a pool needs at least 2 members",
            ));
        }
        if !self.terms_acknowledged {
            issues.push(ConfigIssue::new(
                format!("{path}.terms_acknowledged"),
                "must be `true`: confirm that pooling these accounts complies with the provider terms",
            ));
        }
        for m in &self.members {
            let mpath = format!("{path}.members");
            match bindings.get(m) {
                None => issues.push(ConfigIssue::new(
                    &mpath,
                    format!("member `{m}` is not defined in `[bindings]`"),
                )),
                Some(b) => {
                    if !b.provider.is_cloud() {
                        issues.push(ConfigIssue::new(
                            &mpath,
                            format!(
                                "member `{m}` is a local binding; pools hold cloud accounts only"
                            ),
                        ));
                    }
                    if b.provider != self.provider {
                        issues.push(ConfigIssue::new(
                            &mpath,
                            format!(
                                "member `{m}` uses provider `{}`, not the pool's `{}`",
                                b.provider, self.provider
                            ),
                        ));
                    }
                }
            }
        }
    }
}
