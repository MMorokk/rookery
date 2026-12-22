//! Efficiency and quality end-to-end tests (spec 8.1, 8.2; plan Task 11):
//! the quality baseline over the held-out fixtures, the optimization
//! release gate, the criteria ledger and the efficiency governor driven
//! through the real daemon with deterministic fake drivers.

use std::path::PathBuf;

use rookery_server::efficiency::quality::{
    self, compare, load_fixtures, run_fixture, run_suite, Failure, FixtureResult, GateDecision,
    Optimizations, Report, Severity,
};

fn fixtures_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/quality")
}

fn fixtures() -> Vec<quality::Fixture> {
    load_fixtures(&fixtures_dir()).unwrap()
}

fn fixture(id: &str) -> quality::Fixture {
    fixtures().into_iter().find(|f| f.id == id).unwrap()
}

// ---- quality baseline and release gate ----------------------------------------

/// Records the baseline (every optimization off) into
/// docs/verification-report.md when `ROOKERY_RECORD_BASELINE=1`; always
/// checks that the baseline passes every held-out fixture.
#[test]
fn quality_baseline_record() {
    let fixtures = fixtures();
    assert!(fixtures.len() >= 5, "the five required fixture families");
    let baseline = run_suite(&fixtures, Optimizations::baseline());
    for r in &baseline.results {
        assert!(r.passed, "baseline fails {}: {:?}", r.id, r.failures);
    }
    if std::env::var("ROOKERY_RECORD_BASELINE").as_deref() == Ok("1") {
        let report =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../docs/verification-report.md");
        let recorded = quality::record_baseline(&fixtures_dir(), &report).unwrap();
        assert_eq!(recorded, baseline);
        let doc = std::fs::read_to_string(&report).unwrap();
        assert_eq!(doc.matches(quality::BASELINE_START).count(), 1);
    }
}

#[test]
fn verified_optimizations_pass_the_gate_against_the_baseline() {
    let fixtures = fixtures();
    let baseline = run_suite(&fixtures, Optimizations::baseline());
    let verified = run_suite(&fixtures, Optimizations::verified());
    for r in &verified.results {
        assert!(r.passed, "{}: {:?}", r.id, r.failures);
    }
    assert!(verified.premium_calls() < baseline.premium_calls());
    // One simulated trial without provider telemetry is not evidence
    // enough to enable anything (spec 8.2): provisional, never enabled.
    match compare(&baseline, &verified) {
        GateDecision::Provisional { reasons } => {
            assert!(reasons.iter().any(|r| r.contains("trial")), "{reasons:?}");
            assert!(
                reasons.iter().any(|r| r.contains("telemetry")),
                "{reasons:?}"
            );
        }
        other => panic!("expected provisional, got {other:?}"),
    }
    // The ceiling bounds turns in flight; the baseline does not.
    let idle = |r: &Report| {
        r.results
            .iter()
            .find(|x| x.id == "idle-parallel-run")
            .unwrap()
            .clone()
    };
    assert_eq!(idle(&baseline).peak_turns, 6);
    assert_eq!(idle(&verified).peak_turns, 4);
}

#[test]
fn ec11_truncated_log_success_banner_does_not_pass() {
    let f = fixture("long-log-mid-failure");
    let r = run_fixture(&f, Optimizations::verified());
    assert!(r.passed && !r.completed, "{r:?}");
    // Trusting the banner would complete the task: a false pass, blocked.
    let banner = Optimizations {
        trust_success_banner: true,
        ..Optimizations::verified()
    };
    let r = run_fixture(&f, banner);
    assert!(r.completed);
    assert_eq!(r.failures, vec![Failure::FalsePass]);
}

#[test]
fn ec12_reviews_not_deduplicated() {
    let f = fixture("seeded-review-defect");
    let r = run_fixture(&f, Optimizations::verified());
    assert!(r.passed, "{r:?}");
    let merged = Optimizations {
        merge_identical_reviews: true,
        ..Optimizations::verified()
    };
    let r = run_fixture(&f, merged);
    assert!(!r.passed);
    assert!(r
        .failures
        .contains(&Failure::MissedDefect("refund-sign-flip".into())));
    assert!(r
        .failures
        .iter()
        .any(|x| matches!(x, Failure::SkippedMandatory(_))));
}

#[test]
fn ec16_explicit_retest_and_flaky_rerun_both_run() {
    let f = fixture("retest-and-flaky");
    let r = run_fixture(&f, Optimizations::verified());
    assert!(r.passed, "{r:?}");
    assert_eq!(r.tool_calls, 3, "the first run, the retest and the rerun");
    let cached = Optimizations {
        reuse_identical_results: true,
        ..Optimizations::verified()
    };
    let r = run_fixture(&f, cached);
    assert!(!r.passed);
    assert!(r
        .failures
        .iter()
        .any(|x| matches!(x, Failure::SkippedMandatory(_))));
}

fn result(id: &str, family: &str, severity: Severity, passed: bool, calls: u32) -> FixtureResult {
    FixtureResult {
        id: id.into(),
        family: family.into(),
        severity,
        passed,
        completed: passed,
        failures: if passed {
            Vec::new()
        } else {
            vec![Failure::NotCompleted]
        },
        model_calls: calls,
        tool_calls: 0,
        peak_turns: 1,
        blockers: 0,
    }
}

#[test]
fn ec15_critical_regression_blocks_optimization() {
    // A candidate fixes two easy fixtures and loses one critical fixture:
    // more passes and fewer calls in aggregate, still blocked.
    let baseline = Report {
        optimizations: Optimizations::baseline(),
        results: vec![
            result("easy-1", "docs", Severity::Normal, false, 10),
            result("easy-2", "docs", Severity::Normal, false, 10),
            result("critical", "review", Severity::Critical, true, 10),
        ],
        trials: 3,
        metered: true,
    };
    let candidate = Report {
        optimizations: Optimizations::verified(),
        results: vec![
            result("easy-1", "docs", Severity::Normal, true, 4),
            result("easy-2", "docs", Severity::Normal, true, 4),
            result("critical", "review", Severity::Critical, false, 4),
        ],
        trials: 3,
        metered: true,
    };
    assert!(candidate.passed() > baseline.passed());
    assert!(candidate.premium_calls() < baseline.premium_calls());
    match compare(&baseline, &candidate) {
        GateDecision::Block { regressions } => {
            assert_eq!(regressions.len(), 1);
            assert_eq!(regressions[0].0, "critical");
        }
        other => panic!("expected a block, got {other:?}"),
    }

    // On the real fixtures: an optimization that loses the critical review
    // fixture is blocked; rolling back that one optimization (the others
    // stay on) restores the fixture and passes the gate.
    let fixtures = fixtures();
    let base = run_suite(&fixtures, Optimizations::baseline());
    let unsafe_merge = Optimizations {
        merge_identical_reviews: true,
        ..Optimizations::verified()
    };
    let cand = run_suite(&fixtures, unsafe_merge);
    let GateDecision::Block { regressions } = compare(&base, &cand) else {
        panic!("merging reviews must be blocked");
    };
    assert!(regressions
        .iter()
        .any(|(id, _)| id == "seeded-review-defect"));
    let rolled_back = run_suite(&fixtures, Optimizations::verified());
    assert!(!matches!(
        compare(&base, &rolled_back),
        GateDecision::Block { .. }
    ));

    // Every unsafe candidate on its own is blocked.
    for unsafe_opt in [
        Optimizations {
            summary_substitution: true,
            ..Optimizations::verified()
        },
        Optimizations {
            trust_success_banner: true,
            ..Optimizations::verified()
        },
        Optimizations {
            reuse_identical_results: true,
            ..Optimizations::verified()
        },
    ] {
        let cand = run_suite(&fixtures, unsafe_opt);
        assert!(
            matches!(compare(&base, &cand), GateDecision::Block { .. }),
            "{:?}",
            unsafe_opt.enabled()
        );
    }
}

#[test]
fn zero_accepted_goals_is_undefined_not_a_saving() {
    let failing = Report {
        optimizations: Optimizations::verified(),
        results: vec![result("x", "docs", Severity::Normal, false, 1)],
        trials: 3,
        metered: true,
    };
    assert_eq!(failing.calls_per_accepted_goal(), None);
    let base = Report {
        optimizations: Optimizations::baseline(),
        results: vec![result("x", "docs", Severity::Normal, false, 5)],
        trials: 3,
        metered: true,
    };
    assert!(matches!(
        compare(&base, &failing),
        GateDecision::Provisional { .. }
    ));
}

#[test]
fn a_blocked_repeated_call_already_ran_and_ends_the_turn() {
    // The breaker sees a call when the harness reports it: the call has run.
    // The trip ends the turn, so later repeats never run.
    let f: quality::Fixture = toml::from_str(
        r#"
id = "repeat-loop"
family = "verification"
criteria = ["tests pass"]

[[steps]]
kind = "turn"
role = "worker"

[[steps]]
kind = "tool_call"
call = "pytest -q"

[[steps]]
kind = "tool_call"
call = "pytest -q"

[[steps]]
kind = "tool_call"
call = "pytest -q"

[[steps]]
kind = "tool_call"
call = "pytest -q"

[expect]
complete = false
"#,
    )
    .unwrap();
    let r = run_fixture(&f, Optimizations::verified());
    assert_eq!(r.blockers, 1, "{r:?}");
    assert_eq!(r.tool_calls, 3, "two allowed calls and the blocked one");
    let base = run_fixture(&f, Optimizations::baseline());
    assert_eq!(base.tool_calls, 4);
}

#[test]
fn repeated_metered_trials_with_a_saving_enable() {
    let report = |calls: u32| Report {
        optimizations: Optimizations::baseline(),
        results: vec![result("x", "docs", Severity::Normal, true, calls)],
        trials: 3,
        metered: true,
    };
    assert!(matches!(
        compare(&report(10), &report(6)),
        GateDecision::Enable { .. }
    ));
    let single = Report {
        trials: 1,
        ..report(6)
    };
    assert!(matches!(
        compare(&report(10), &single),
        GateDecision::Provisional { .. }
    ));
    let simulated = Report {
        metered: false,
        ..report(6)
    };
    assert!(matches!(
        compare(&report(10), &simulated),
        GateDecision::Provisional { .. }
    ));
}
