//! Reservation admission (review finding #4): local inference pools are
//! machine-wide; worker slots and spend are per run.

mod common;

use common::*;
use rookery_core::domain::{BudgetLimits, Money, Reservation, ReservationKind, ReservationState};
use rookery_core::ids::{LocalModelRef, ReservationId, RunId};
use rookery_core::timestamp::Timestamp;

fn held(run: RunId, kind: ReservationKind) -> Reservation {
    Reservation {
        price: None,
        id: ReservationId::new(),
        run_id: run,
        task_id: None,
        route: None,
        kind,
        state: ReservationState::Held,
        created_at: Timestamp::from_unix_millis(0).unwrap(),
        updated_at: Timestamp::from_unix_millis(0).unwrap(),
    }
}

fn slot(pool: &LocalModelRef) -> ReservationKind {
    ReservationKind::InferenceSlot { pool: pool.clone() }
}

#[test]
fn inference_pool_is_shared_across_runs() {
    let m = machine();
    let pool: LocalModelRef = id("qwen-small");
    let limits = BudgetLimits {
        max_workers: 5,
        max_spend_usd_micros: 0,
        inference_pools: m.inference_pool_limits(),
    };
    assert_eq!(
        limits.inference_pools[&pool],
        m.local_models[&pool].max_concurrent
    );
    let cap = limits.inference_pools[&pool] as usize;

    let (run_a, run_b) = (RunId::new(), RunId::new());
    let all: Vec<_> = (0..cap).map(|_| held(run_a, slot(&pool))).collect();
    // Run B holds nothing itself, but run A has filled the machine-wide pool.
    assert!(limits.admits(&all, run_b, &slot(&pool)).is_err());
    // Released slots do not count.
    let mut freed = all.clone();
    freed[0].state = ReservationState::Released;
    assert!(limits.admits(&freed, run_b, &slot(&pool)).is_ok());
    // An unknown pool admits nothing.
    assert!(limits.admits(&[], run_b, &slot(&id("nope"))).is_err());
}

#[test]
fn worker_slots_and_spend_are_per_run() {
    let limits = BudgetLimits {
        max_workers: 1,
        max_spend_usd_micros: 100,
        inference_pools: Default::default(),
    };
    let (a, b) = (RunId::new(), RunId::new());
    let spend = |micros| ReservationKind::Spend {
        amount: Money::usd_micros(micros),
    };
    let all = vec![held(a, ReservationKind::WorkerSlot), held(a, spend(100))];
    assert!(limits
        .admits(&all, a, &ReservationKind::WorkerSlot)
        .is_err());
    assert!(limits.admits(&all, b, &ReservationKind::WorkerSlot).is_ok());
    assert!(limits.admits(&all, a, &spend(1)).is_err());
    assert!(limits.admits(&all, b, &spend(100)).is_ok());
}

/// Re-review N2: non-USD spend is refused and never summed as USD.
#[test]
fn spend_admission_is_usd_only() {
    use rookery_core::domain::Currency;
    let limits = BudgetLimits {
        max_workers: 1,
        max_spend_usd_micros: 100,
        inference_pools: Default::default(),
    };
    let run = RunId::new();
    let eur = |micros| ReservationKind::Spend {
        amount: Money {
            currency: Currency::new("EUR").unwrap(),
            micros,
        },
    };
    let usd = |micros| ReservationKind::Spend {
        amount: Money::usd_micros(micros),
    };
    let err = limits.admits(&[], run, &eur(1)).unwrap_err();
    assert!(err.contains("USD"), "{err}");
    // A (legacy) EUR hold is not counted against the USD limit.
    let all = vec![held(run, eur(100))];
    assert!(limits.admits(&all, run, &usd(100)).is_ok());
}
