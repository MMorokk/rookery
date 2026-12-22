//! The pool member switch rule (spec 7.7 tier 1, 7.8): a pure function, so
//! every case is unit-tested without a proxy.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use rookery_core::config::{AccountPool, ProfileBinding};
use rookery_core::ids::ProfileName;

/// Share of an account's provider quota window in use, in `[0, 1]`, as the
/// provider last reported it. A missing entry means unknown usage.
pub type UsageFraction = f64;

/// Why the proxy cannot serve a worker from the pool any more.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FallbackReason {
    /// Every other member is cooling down, at its switch point, capped with
    /// unknown usage, or holds an expired or unreadable credential.
    NoEligibleMember,
}

impl fmt::Display for FallbackReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoEligibleMember => "no eligible pool member",
        })
    }
}

/// Outcome of [`choose_member`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MemberChoice {
    /// Keep serving on the current member.
    Stay,
    /// Serve later requests on this member.
    SwitchTo(ProfileName),
    /// Tier 1 cannot continue: the scheduler applies the tier 2/3 route
    /// switch (Task 7) at the worker's next checkpoint.
    FallBackToRoute(FallbackReason),
}

fn known(usage: &BTreeMap<ProfileName, UsageFraction>, p: &ProfileName) -> Option<f64> {
    usage
        .get(p)
        .copied()
        .filter(|u| u.is_finite() && (0.0..=1.0).contains(u))
}

/// Whether a member may not be used automatically because its operator cap
/// cannot be enforced (spec 7.8: capped, usage unknown, no best-effort opt-in).
fn cap_unenforceable(binding: &ProfileBinding, used: Option<f64>) -> bool {
    used.is_none() && binding.usage_cap.is_some_and(|c| !c.allow_unknown_usage)
}

/// Pick the member that serves a worker's next request.
///
/// - The current member is left when the provider reported a typed quota
///   exhaustion (`exhausted`), when its reported usage reached
///   `pool.switch_point(binding)` (the lower of the pool threshold and its
///   operator cap), when it is cooling down, when its credential is not
///   valid, or when its cap cannot be enforced.
/// - The target is the eligible member with the most headroom
///   (`switch_point - used`); members with unknown usage rank after every
///   member with known headroom; ties keep pool priority order. A member is
///   eligible only if it is not cooling down, its credential is valid (the
///   caller checks `expires_at > now + 60 s`) and it has headroom.
/// - With no eligible member the answer is `FallBackToRoute`.
///
/// `current = None` (the first request) picks the best eligible member.
pub fn choose_member(
    pool: &AccountPool,
    bindings: &BTreeMap<ProfileName, ProfileBinding>,
    current: Option<&ProfileName>,
    exhausted: bool,
    usage: &BTreeMap<ProfileName, UsageFraction>,
    cooling: &BTreeSet<ProfileName>,
    creds_valid: &BTreeSet<ProfileName>,
) -> MemberChoice {
    if let Some(cur) = current {
        let keep = !exhausted
            && pool.members.contains(cur)
            && !cooling.contains(cur)
            && creds_valid.contains(cur)
            && bindings.get(cur).is_some_and(|b| {
                let used = known(usage, cur);
                !cap_unenforceable(b, used) && used.is_none_or(|u| u < pool.switch_point(b))
            });
        if keep {
            return MemberChoice::Stay;
        }
    }
    // (rank, headroom) per candidate: rank 0 = known headroom, 1 = unknown.
    let mut best: Option<(&ProfileName, u8, f64)> = None;
    for m in &pool.members {
        if Some(m) == current || cooling.contains(m) || !creds_valid.contains(m) {
            continue;
        }
        let Some(b) = bindings.get(m) else { continue };
        let used = known(usage, m);
        if cap_unenforceable(b, used) {
            continue;
        }
        let (rank, headroom) = match used {
            Some(u) => {
                let h = pool.switch_point(b) - u;
                if h <= 0.0 {
                    continue;
                }
                (0, h)
            }
            None => (1, 0.0),
        };
        let better = match best {
            None => true,
            Some((_, br, bh)) => rank < br || (rank == br && headroom > bh),
        };
        if better {
            best = Some((m, rank, headroom));
        }
    }
    match best {
        Some((m, _, _)) => MemberChoice::SwitchTo(m.clone()),
        None => MemberChoice::FallBackToRoute(FallbackReason::NoEligibleMember),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rookery_core::config::UsageCap;
    use rookery_core::domain::provider::{HarnessKind, ProviderKind};
    use rookery_core::ids::RuntimeLabel;

    fn p(s: &str) -> ProfileName {
        ProfileName::new(s).unwrap()
    }

    fn binding(cap: Option<f64>) -> ProfileBinding {
        ProfileBinding {
            provider: ProviderKind::Claude,
            harness: HarnessKind::ClaudeCode,
            runtime: RuntimeLabel::new("native").unwrap(),
            account_ref: None,
            model_ref: None,
            default_route: None,
            executable: None,
            usage_cap: cap.map(|max_fraction| UsageCap {
                max_fraction,
                allow_unknown_usage: false,
            }),
        }
    }

    fn pool(members: &[&str]) -> AccountPool {
        AccountPool {
            provider: ProviderKind::Claude,
            members: members.iter().map(|m| p(m)).collect(),
            switch_threshold: 0.98,
            in_session: true,
            terms_acknowledged: true,
        }
    }

    struct Case {
        pool: AccountPool,
        bindings: BTreeMap<ProfileName, ProfileBinding>,
        usage: BTreeMap<ProfileName, f64>,
        cooling: BTreeSet<ProfileName>,
        valid: BTreeSet<ProfileName>,
    }

    impl Case {
        fn new(members: &[&str]) -> Self {
            Self {
                pool: pool(members),
                bindings: members.iter().map(|m| (p(m), binding(None))).collect(),
                usage: BTreeMap::new(),
                cooling: BTreeSet::new(),
                valid: members.iter().map(|m| p(m)).collect(),
            }
        }
        fn choose(&self, current: Option<&str>, exhausted: bool) -> MemberChoice {
            let cur = current.map(p);
            choose_member(
                &self.pool,
                &self.bindings,
                cur.as_ref(),
                exhausted,
                &self.usage,
                &self.cooling,
                &self.valid,
            )
        }
    }

    #[test]
    fn stays_below_threshold_and_with_unknown_usage() {
        let mut c = Case::new(&["a", "b"]);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::Stay);
        c.usage.insert(p("a"), 0.979);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::Stay);
    }

    #[test]
    fn switches_at_threshold_to_most_headroom() {
        let mut c = Case::new(&["a", "b", "c"]);
        c.usage.insert(p("a"), 0.98);
        c.usage.insert(p("b"), 0.5);
        c.usage.insert(p("c"), 0.2);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::SwitchTo(p("c")));
    }

    #[test]
    fn cap_is_the_switch_point_when_lower() {
        let mut c = Case::new(&["a", "b"]);
        c.bindings.insert(p("a"), binding(Some(0.9)));
        c.usage.insert(p("a"), 0.9);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::SwitchTo(p("b")));
        c.usage.insert(p("a"), 0.89);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::Stay);
    }

    #[test]
    fn typed_exhaustion_switches_regardless_of_usage() {
        let c = Case::new(&["a", "b"]);
        assert_eq!(c.choose(Some("a"), true), MemberChoice::SwitchTo(p("b")));
    }

    #[test]
    fn cooling_expired_and_full_members_are_not_eligible() {
        let mut c = Case::new(&["a", "b", "c", "d"]);
        c.usage.insert(p("a"), 0.99);
        c.cooling.insert(p("b"));
        c.valid.remove(&p("c"));
        c.usage.insert(p("d"), 0.98);
        assert_eq!(
            c.choose(Some("a"), false),
            MemberChoice::FallBackToRoute(FallbackReason::NoEligibleMember)
        );
    }

    #[test]
    fn current_with_expired_credential_or_cooling_moves() {
        let mut c = Case::new(&["a", "b"]);
        c.valid.remove(&p("a"));
        assert_eq!(c.choose(Some("a"), false), MemberChoice::SwitchTo(p("b")));
        let mut c = Case::new(&["a", "b"]);
        c.cooling.insert(p("a"));
        assert_eq!(c.choose(Some("a"), false), MemberChoice::SwitchTo(p("b")));
    }

    #[test]
    fn unknown_usage_ranks_after_known_headroom_and_capped_unknown_is_excluded() {
        let mut c = Case::new(&["a", "b", "c"]);
        c.usage.insert(p("a"), 1.0);
        c.usage.insert(p("c"), 0.97);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::SwitchTo(p("c")));
        c.usage.insert(p("c"), 0.98);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::SwitchTo(p("b")));
        c.bindings.insert(p("b"), binding(Some(0.5)));
        assert_eq!(
            c.choose(Some("a"), false),
            MemberChoice::FallBackToRoute(FallbackReason::NoEligibleMember)
        );
    }

    #[test]
    fn first_request_picks_best_and_ties_keep_priority() {
        let c = Case::new(&["a", "b"]);
        assert_eq!(c.choose(None, false), MemberChoice::SwitchTo(p("a")));
        let mut c = Case::new(&["a", "b"]);
        c.usage.insert(p("a"), 0.3);
        c.usage.insert(p("b"), 0.3);
        assert_eq!(c.choose(None, false), MemberChoice::SwitchTo(p("a")));
    }

    #[test]
    fn out_of_range_usage_is_unknown() {
        let mut c = Case::new(&["a", "b"]);
        c.usage.insert(p("a"), f64::NAN);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::Stay);
        c.usage.insert(p("a"), 1.5);
        assert_eq!(c.choose(Some("a"), false), MemberChoice::Stay);
    }
}
