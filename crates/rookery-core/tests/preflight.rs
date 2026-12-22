//! Usage telemetry, settlement and preflight (spec 8.1, 8.2; EC-06, EC-13).
//! Everything here is pure: no inference, no network, no store.

use rookery_core::budget::{
    incremental, plan_settlement, preflight, protected_reserve, turn_estimate, Dimension,
    PreflightInputs, PreflightRole, UsageVector,
};
use rookery_core::domain::{
    ApiPrice, BillingMode, Currency, Money, Reservation, ReservationKind, ReservationState,
};
use rookery_core::ids::{ReservationId, RoleName, RunId};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::adapter::UsageReport;

fn tokens(input: u64, output: u64) -> UsageVector {
    UsageVector {
        input_tokens: Some(input),
        output_tokens: Some(output),
        ..Default::default()
    }
}

fn quota(units: u64) -> UsageVector {
    UsageVector {
        quota_units: Some(units),
        ..Default::default()
    }
}

// ---- EC-13: protected verification reserve ---------------------------------

#[test]
fn ec13_optional_work_deferred_when_reserve_needed() {
    // Spec 8.2 example: 10 000 remaining after outstanding reservations,
    // 7 000 needed for verification: an optional 4 000-unit debate waits.
    let d = protected_reserve(&quota(10_000), &quota(0), &quota(7_000));
    assert!(d.mandatory_funded());
    assert_eq!(d.allowance.quota_units, Some(3_000));
    assert!(
        !d.may_spend(&quota(4_000)),
        "optional debate must be deferred"
    );
    assert!(
        d.may_spend(&quota(3_000)),
        "work that fits the allowance runs"
    );
    // Optional work with an unknown cost in a pressured dimension waits too.
    assert!(!d.may_spend(&UsageVector::default()));
}

#[test]
fn ec13_reserve_is_subtracted_once_and_a_shortfall_is_reported() {
    // The required reviewer's hold is now an outstanding liability and no
    // longer mandatory work: subtracted once, not twice.
    let d = protected_reserve(&quota(10_000), &quota(7_000), &quota(0));
    assert_eq!(d.allowance.quota_units, Some(3_000));
    assert!(d.may_spend(&quota(3_000)));
    // Required verification that no longer fits is a shortfall: nothing
    // optional may spend and the dimension is named.
    let d = protected_reserve(&quota(10_000), &quota(4_000), &quota(7_000));
    assert!(!d.mandatory_funded());
    assert_eq!(d.shortfall, vec!["quota_units".to_owned()]);
    assert!(!d.may_spend(&quota(1)));
}

#[test]
fn unknown_remaining_is_not_verified_pressure() {
    // Spec 8.1.5: defer only under verified pressure. Unknown stays unknown
    // and is reported, never treated as zero or infinite silently.
    let d = protected_reserve(&UsageVector::default(), &quota(0), &quota(7_000));
    assert!(d.mandatory_funded());
    assert_eq!(d.allowance.quota_units, None);
    assert!(d.unknown.contains(&"quota_units".to_owned()));
    assert!(d.may_spend(&quota(4_000)));
}

// ---- Cumulative versus incremental reports ---------------------------------

#[test]
fn cumulative_usage_converted_once() {
    let mut ledger = UsageVector::default();
    let mut recorded = Vec::new();
    let cum = |i, o, c| UsageVector {
        input_tokens: Some(i),
        output_tokens: Some(o),
        cached_input_tokens: Some(c),
        ..Default::default()
    };
    // The same cumulative total arriving twice (a replay after a restart)
    // debits once; a later total debits only the difference.
    for report in [cum(100, 10, 60), cum(100, 10, 60), cum(250, 40, 200)] {
        if let Some(delta) = incremental(&report, true, &ledger) {
            ledger = ledger.plus_observed(&delta);
            recorded.push(delta);
        }
    }
    assert_eq!(recorded, vec![cum(100, 10, 60), cum(150, 30, 140)]);
    assert_eq!(ledger, cum(250, 40, 200));
    // Cache hits are a share of the input, never added on top of it.
    assert_eq!(ledger.billable_tokens(), Some(290));
    // An incremental report passes through unchanged, even when equal.
    assert_eq!(
        incremental(&tokens(5, 5), false, &ledger),
        Some(tokens(5, 5))
    );
    // A cumulative report that only knows some dimensions keeps the others
    // unknown, not zero.
    let partial = UsageVector {
        input_tokens: Some(300),
        ..Default::default()
    };
    let delta = incremental(&partial, true, &ledger).unwrap();
    assert_eq!(delta.input_tokens, Some(50));
    assert_eq!(delta.output_tokens, None);
}

#[test]
fn usage_report_fields_are_additive_and_absent_when_unset() {
    // Existing persisted reports (no new fields) still parse; a report with
    // no new fields serializes exactly as before.
    let old = r#"{"input_tokens":2,"output_tokens":null,"cost":null,"model":null}"#;
    let r: UsageReport = serde_json::from_str(old).unwrap();
    assert!(!r.cumulative);
    assert_eq!(r.cached_input_tokens, None);
    assert_eq!(serde_json::to_string(&r).unwrap(), old);
    let v = UsageVector::from_report(&UsageReport {
        input_tokens: Some(10),
        cached_input_tokens: Some(8),
        tool_calls: Some(2),
        quota_units: Some(1),
        ..Default::default()
    });
    assert_eq!(v.input_tokens, Some(10));
    assert_eq!(v.cached_input_tokens, Some(8));
    assert_eq!(v.tool_calls, Some(2));
    assert_eq!(v.quota_units, Some(1));
    assert_eq!(v.cost_usd_micros, None);
}

// ---- Settlement ------------------------------------------------------------

fn hold(kind: ReservationKind) -> Reservation {
    let t = Timestamp::from_unix_millis(0).unwrap();
    Reservation {
        price: None,
        id: ReservationId::new(),
        run_id: RunId::new(),
        task_id: None,
        route: None,
        kind,
        state: ReservationState::Held,
        created_at: t,
        updated_at: t,
    }
}

fn spend(micros: u64) -> ReservationKind {
    ReservationKind::Spend {
        amount: Money::usd_micros(micros),
    }
}

#[test]
fn settlement_plan_consumes_observed_and_releases_the_rest() {
    let slot = hold(ReservationKind::WorkerSlot);
    let money = hold(spend(2_000));
    let q = hold(ReservationKind::Quota {
        units: 3,
        unit: "requests".into(),
    });
    let observed = UsageVector {
        cost_usd_micros: Some(700),
        quota_units: Some(1),
        ..Default::default()
    };
    let s = plan_settlement(&[slot.clone(), money.clone(), q.clone()], &observed);
    assert_eq!(s.steps.len(), 3);
    let step = |id| s.steps.iter().find(|st| st.reservation == id).unwrap();
    assert_eq!(step(slot.id).consumed, None, "slots are released");
    assert_eq!(step(slot.id).released, None);
    assert_eq!(step(money.id).consumed, Some(spend(700)));
    assert_eq!(step(money.id).released, Some(spend(1_300)));
    assert_eq!(
        step(q.id).consumed,
        Some(ReservationKind::Quota {
            units: 1,
            unit: "requests".into()
        })
    );
    assert_eq!(s.unobserved_spend, None);
    assert_eq!(s.overshoot_usd_micros, 0);

    // Observed beyond the hold: the hold is consumed whole and the overshoot
    // is reported, not hidden.
    let s = plan_settlement(
        std::slice::from_ref(&money),
        &UsageVector {
            cost_usd_micros: Some(2_500),
            ..Default::default()
        },
    );
    assert_eq!(s.steps[0].consumed, Some(spend(2_000)));
    assert_eq!(s.steps[0].released, None);
    assert_eq!(s.overshoot_usd_micros, 500);

    // Unknown spend keeps the estimate charged until reconciled.
    let s = plan_settlement(std::slice::from_ref(&money), &UsageVector::default());
    assert_eq!(s.steps[0].consumed, Some(spend(2_000)));
    assert_eq!(s.unobserved_spend, Some(Money::usd_micros(2_000)));

    // Holds that are no longer held are never settled again.
    let mut done = money.clone();
    done.state = ReservationState::Released;
    assert!(plan_settlement(&[done], &observed).steps.is_empty());
}

// ---- Preflight -------------------------------------------------------------

fn role(name: &str, billing: Option<BillingMode>, optional: bool) -> PreflightRole {
    PreflightRole {
        role: RoleName::new(name).unwrap(),
        optional,
        billing,
        price: None,
    }
}

fn price() -> ApiPrice {
    ApiPrice {
        currency: Currency::usd(),
        input_micros_per_mtok: 1_000_000,
        output_micros_per_mtok: 4_000_000,
        as_of: "2026-12-01".into(),
        provenance: "test".into(),
    }
}

#[test]
fn ec06_unknown_quota_stays_unknown() {
    // A subscription route with token history but no quota telemetry: the
    // quota is unknown, never inferred from tokens and never zero.
    let inputs = PreflightInputs {
        roles: vec![role("developer", Some(BillingMode::Subscription), false)],
        prior_turns: vec![tokens(1_000, 200), tokens(3_000, 600)],
        ..Default::default()
    };
    let p = preflight(&inputs);
    assert_eq!(p.high.quota_units, None);
    assert_eq!(p.low.quota_units, None);
    assert!(p.unknown.contains(&"quota_units".to_owned()));
    // Subscription tokens are never converted to money.
    assert_eq!(p.high.cost_usd_micros, Some(0));
    // Token ranges come from the measured history.
    assert_eq!(p.low.input_tokens, Some(1_000));
    assert!(p.high.input_tokens.unwrap() >= 3_000);
    assert!(p.low.input_tokens <= p.high.input_tokens);
}

#[test]
fn preflight_ranges_roles_optional_work_and_recovery_allowance() {
    let mut dev = role("developer", Some(BillingMode::Api), false);
    dev.price = Some(price());
    let inputs = PreflightInputs {
        roles: vec![
            dev,
            role("reviewer", Some(BillingMode::Local), false),
            role("debate", Some(BillingMode::Subscription), true),
        ],
        include_optional: false,
        prior_turns: vec![
            UsageVector {
                quota_units: Some(1),
                ..tokens(1_000, 100)
            },
            UsageVector {
                quota_units: Some(1),
                ..tokens(2_000, 500)
            },
        ],
        turns: (1, 2),
        likely_retries: 1,
        recovery_turns: 2,
        ..Default::default()
    };
    let p = preflight(&inputs);
    let names: Vec<_> = p.roles.iter().map(ToString::to_string).collect();
    assert_eq!(names, vec!["developer", "reviewer"]);
    assert_eq!(p.omitted_optional, vec!["debate".to_owned()]);
    // Low: one turn each at the smallest measurement; high: two turns plus a
    // retry at the largest.
    assert_eq!(p.low.input_tokens, Some(2_000));
    assert_eq!(p.high.input_tokens, Some(2 * 3 * 2_000));
    // Metered cost: developer only. Low 1 000 in + 100 out at the price.
    assert_eq!(p.low.cost_usd_micros, Some(1_000 + 400));
    assert_eq!(p.high.cost_usd_micros, Some(3 * (2_000 + 2_000)));
    // The recovery allowance is separate from the range.
    assert_eq!(p.recovery_allowance.input_tokens, Some(2 * 2_000));
    assert!(p.recovery_allowance.cost_usd_micros.is_some());
    // Local compute was never measured: unknown, and listed.
    assert!(p.unknown.contains(&"local_compute_ms".to_owned()));

    // Including optional work adds it to the high end only.
    let p2 = preflight(&PreflightInputs {
        include_optional: true,
        ..inputs.clone()
    });
    assert_eq!(p2.omitted_optional, Vec::<String>::new());
    assert_eq!(p2.low, p.low);
    assert!(p2.high.input_tokens > p.high.input_tokens);
}

#[test]
fn cold_start_preflight_is_partial_and_says_so() {
    let p = preflight(&PreflightInputs {
        roles: vec![role("developer", None, false)],
        context_tokens: Some(5_000),
        ..Default::default()
    });
    assert_eq!(p.low.input_tokens, Some(5_000));
    assert_eq!(p.high.output_tokens, None);
    for d in ["output_tokens", "cost_usd_micros", "quota_units"] {
        assert!(p.unknown.contains(&d.to_owned()), "{d} must be unknown");
    }
    assert_eq!(Dimension::ALL.len(), 8);
}

#[test]
fn turn_estimate_never_undercuts_measured_turns() {
    assert_eq!(turn_estimate(&[]), (1024, 512));
    assert_eq!(turn_estimate(&[tokens(10, 10)]), (1024, 512));
    assert_eq!(
        turn_estimate(&[tokens(10, 10), tokens(9_000, 2_000)]),
        (9_000, 2_000)
    );
    assert_eq!(
        turn_estimate(&[tokens(u64::MAX, 1)]),
        (u32::MAX, 512),
        "clamped"
    );
}

// ---- Fix round 1 -----------------------------------------------------------

#[test]
fn unreported_cost_is_estimated_from_observed_tokens_and_price() {
    use rookery_core::budget::plan_settlement_priced;
    let money = hold(spend(2_048));
    let observed = tokens(1_000, 500);
    let s = plan_settlement_priced(std::slice::from_ref(&money), &observed, Some(&price()));
    // 1000 * 1 + 500 * 4 USD per million tokens.
    assert_eq!(s.unobserved_spend, Some(Money::usd_micros(3_000)));
    assert_eq!(s.steps[0].consumed, Some(spend(2_048)));
    assert_eq!(s.overshoot_usd_micros, 952);
    let s = plan_settlement_priced(
        std::slice::from_ref(&money),
        &tokens(100, 100),
        Some(&price()),
    );
    assert_eq!(s.unobserved_spend, Some(Money::usd_micros(500)));
    assert_eq!(s.steps[0].consumed, Some(spend(500)));
    assert_eq!(s.steps[0].released, Some(spend(1_548)));
    // Tokens unknown: the whole hold stays charged.
    let s = plan_settlement_priced(
        std::slice::from_ref(&money),
        &UsageVector::default(),
        Some(&price()),
    );
    assert_eq!(s.unobserved_spend, Some(Money::usd_micros(2_048)));
}

#[test]
fn cumulative_counter_reset_is_detected_and_debits_the_new_count() {
    use rookery_core::budget::incremental_by;
    let before = tokens(300, 30);
    let step = incremental_by(&tokens(50, 5), &before, |_| true);
    assert!(step.reset);
    assert_eq!(step.delta, Some(tokens(50, 5)));
    let step = incremental_by(&tokens(350, 35), &before, |_| true);
    assert!(!step.reset);
    assert_eq!(step.delta, Some(tokens(50, 5)));
    // Only the cost is a running total: tokens pass through.
    let report = UsageVector {
        cost_usd_micros: Some(900),
        ..tokens(10, 1)
    };
    let seen = UsageVector {
        cost_usd_micros: Some(600),
        ..Default::default()
    };
    let step = incremental_by(&report, &seen, |d| d == Dimension::CostUsdMicros);
    assert_eq!(
        step.delta,
        Some(UsageVector {
            cost_usd_micros: Some(300),
            ..tokens(10, 1)
        })
    );
}

#[test]
fn outstanding_spend_excludes_what_an_attempt_already_recorded() {
    use rookery_core::budget::outstanding_spend;
    let a = hold(spend(2_000));
    let b = hold(spend(1_000));
    let recorded = |id| if id == a.id { 1_500 } else { 0 };
    assert_eq!(
        outstanding_spend(&[a.clone(), b.clone()], recorded),
        500 + 1_000
    );
    assert_eq!(outstanding_spend(&[a], |_| 5_000), 0);
}

// ---- Fix round 2 -----------------------------------------------------------

#[test]
fn settlement_never_estimates_from_an_unverified_price() {
    use rookery_core::budget::{estimate_cost, plan_settlement_priced};
    let money = hold(spend(2_048));
    for unverified in [
        ApiPrice {
            provenance: " ".into(),
            ..price()
        },
        ApiPrice {
            as_of: String::new(),
            ..price()
        },
    ] {
        // The router would not rank on this price (no provenance or date),
        // so settlement must not estimate from it either: the hold stays
        // charged whole.
        assert_eq!(estimate_cost(&tokens(1_000, 500), &unverified), None);
        let s = plan_settlement_priced(
            std::slice::from_ref(&money),
            &tokens(1_000, 500),
            Some(&unverified),
        );
        assert_eq!(s.unobserved_spend, Some(Money::usd_micros(2_048)));
        assert_eq!(s.steps[0].consumed, Some(spend(2_048)));
    }
}
