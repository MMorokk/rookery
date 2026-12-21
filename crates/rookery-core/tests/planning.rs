mod common;
use common::*;
use rookery_core::{
    config::{authorize, EffectivePolicy},
    domain::*,
    ids::*,
    planning::*,
    timestamp::Timestamp,
};
use serde_json::json;

fn now() -> Timestamp {
    Timestamp::from_unix_millis(1000).unwrap()
}
fn draft(n: u32) -> serde_json::Value {
    json!({"based_on":n,"content":{"summary":"Prepare a retention setting","verification":["unit tests"],"rollback":["revert"],"estimated_workload":"one turn","tasks":[{"key":"docs","title":"Document retention","description":"Write retention guidance","deliverables":["guide"],"acceptance_checks":["check links"],"complexity":"simple","risk":"low","file_boundaries":["docs/"]}]}})
}
fn fixture(
    mode: PlanReviewMode,
    mandatory: bool,
) -> (Debate, WorkerId, PlanBasis, EffectivePolicy) {
    let mut p = authorize(
        &workspace_with_presets(),
        &machine(),
        &id("demo"),
        &id("adaptive"),
    )
    .unwrap();
    p.plan_review.mode = mode;
    let lead = WorkerId::new();
    let b = PlanBasis {
        goal: "Document retention".into(),
        constraints: vec![],
        base_commit: None,
        policy_version: p.version.clone(),
        review_mode: mode,
        scope: None,
    };
    (Debate::new(&p, lead, mandatory, 0, now()), lead, b, p)
}
fn grant(d: &Debate) -> Approval {
    let r = d.latest().unwrap();
    Approval {
        id: ApprovalId::new(),
        run_id: None,
        subject: ApprovalSubject::PlanRevision {
            plan_id: r.plan_id,
            revision: r.revision,
            digest: r.digest.clone(),
        },
        state: ApprovalState::Granted,
        requested_at: now(),
        resolved_by: Some(Actor::Operator),
        resolved_at: Some(now()),
        reason: None,
    }
}
#[test]
fn goal_intake_and_strict_dag_validation() {
    assert!(goal(None, false, None).is_err());
    assert_eq!(goal(None, true, None), Ok(None));
    assert!(goal(None, false, Some(PlanId::new())).is_ok());
    let mut doc = draft(0);
    let valid = |v: &serde_json::Value| planner_output(&v.to_string(), RevisionNumber(0)).is_ok();
    assert!(valid(&doc));
    doc["grant_permission"] = json!("push");
    assert!(!valid(&doc));
    doc = draft(0);
    doc["content"]["tasks"][0]["acceptance_checks"] = json!([]);
    assert!(!valid(&doc));
    for dep in ["docs", "unknown"] {
        doc = draft(0);
        doc["content"]["tasks"][0]["depends_on"] = json!([dep]);
        assert!(!valid(&doc));
    }
}
#[test]
fn off_auto_on_and_mandatory_review_modes() {
    for (mode, complexity, ambiguous, mandatory, required) in [
        (PlanReviewMode::Off, "simple", false, false, false),
        (PlanReviewMode::Off, "simple", false, true, true),
        (PlanReviewMode::Auto, "simple", false, false, false),
        (PlanReviewMode::Auto, "complex", false, false, true),
        (PlanReviewMode::Auto, "simple", true, false, true),
        (PlanReviewMode::On, "simple", false, false, true),
    ] {
        let (mut d, lead, b, p) = fixture(mode, mandatory);
        let mut doc = draft(0);
        doc["content"]["tasks"][0]["complexity"] = json!(complexity);
        d.propose(lead, &doc.to_string(), b.clone(), &p, ambiguous, now())
            .unwrap();
        assert_eq!(d.plan().state == PlanState::ReviewPending, required);
        let a = grant(&d);
        if required {
            assert!(d.approve(&b, &a, &p, now()).is_err());
            if mandatory {
                assert!(d.waive("skip", now()).is_err());
            }
            let worker = WorkerId::new();
            let input = d.begin(Some(worker), &p, 0, now()).unwrap();
            assert_eq!(input.revision.basis, b);
            assert!(input.revision.verify_digest());
            assert!(d.reviewer_allowed(
                worker,
                d.plan().id,
                RevisionNumber::FIRST,
                ReviewerAction::ReadPlan
            ));
            assert!(!d.reviewer_allowed(
                worker,
                PlanId::new(),
                RevisionNumber::FIRST,
                ReviewerAction::ReadPlan
            ));
            d.finish(
                worker,
                Some(r#"{"revision":1,"verdict":"approve"}"#),
                None,
                now(),
            )
            .unwrap();
        }
        d.approve(&b, &a, &p, now()).unwrap();
        d.check_writer(&b, &a, &p).unwrap();
    }
}
#[test]
fn blocking_review_answer_once_restart_revision_and_stale_baseline() {
    let (mut d, lead, mut b, p) = fixture(PlanReviewMode::On, false);
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    let old = grant(&d);
    let worker = WorkerId::new();
    let challenge = json!({"revision":1,"verdict":"revise","findings":[{"severity":"blocking","section_or_task":"docs","evidence":"No deletion limit","suggested_change":"Require explicit retention"}],"clarifications":[{"question":"How long?","why_needed":"Avoid data loss","blocking":true,"options":["Keep","Expire"]}]});
    d.begin(Some(worker), &p, 0, now()).unwrap();
    assert!(d
        .finish(lead, Some(&challenge.to_string()), None, now())
        .is_err());
    d.finish(worker, Some(&challenge.to_string()), None, now())
        .unwrap();
    assert!(d.check_writer(&b, &old, &p).is_err());
    let finding = d.findings()[0].id;
    d.respond(
        lead,
        finding,
        FindingDisposition::Rejected("Existing policy".into()),
        "Policy requires retention",
    )
    .unwrap();
    let q = d.blockers()[0].id;
    d.answer(q, "Keep", now()).unwrap();
    let mut d: Debate = serde_json::from_slice(&serde_json::to_vec(&d).unwrap()).unwrap();
    assert!(d.answer(q, "Expire", now()).is_err());
    assert!(d.blockers().is_empty());
    assert_eq!(d.decisions().len(), 1);
    b.constraints.push("Keep".into());
    d.propose(lead, &draft(1).to_string(), b.clone(), &p, false, now())
        .unwrap();
    d.begin(Some(worker), &p, 0, now()).unwrap();
    d.finish(
        worker,
        Some(r#"{"revision":2,"verdict":"approve"}"#),
        None,
        now(),
    )
    .unwrap();
    assert!(d.approve(&b, &old, &p, now()).is_err());
    let a = grant(&d);
    d.approve(&b, &a, &p, now()).unwrap();
    d.check_writer(&b, &a, &p).unwrap();
    b.base_commit = Some(CommitSha::new("a".repeat(40)).unwrap());
    assert!(d.check_writer(&b, &a, &p).is_err());
}
#[test]
fn read_only_output_budget_timeout_cancel_waiver_and_round_cap() {
    let (mut d, lead, b, p) = fixture(PlanReviewMode::On, false);
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    let worker = WorkerId::new();
    assert!(d.begin(None, &p, 0, now()).is_err());
    assert!(d.begin(Some(lead), &p, 0, now()).is_err());
    assert!(d.begin(Some(worker), &p, 1, now()).is_err());
    d.begin(Some(worker), &p, 0, now()).unwrap();
    assert!(d
        .finish(
            worker,
            Some(r#"{"revision":1,"verdict":"approve","grant_permission":"push"}"#),
            None,
            now()
        )
        .is_err());
    d.begin(Some(worker), &p, 0, now()).unwrap();
    assert!(d
        .finish(
            worker,
            None,
            None,
            now().add(std::time::Duration::from_secs(999))
        )
        .is_err());
    assert!(d.begin(Some(worker), &p, 0, now()).is_err());
    d.waive("operator accepted no optional review", now())
        .unwrap();
    d.cancel("operator rejected", now()).unwrap();
    assert!(d.approve(&b, &grant(&d), &p, now()).is_err());
}
#[test]
fn independence_rejects_same_model_or_same_profile() {
    let (_, _, _, p) = fixture(PlanReviewMode::On, false);
    let m = machine();
    let entry = |name| {
        m.route_entry(
            &id(name),
            VerificationStatus::Verified {
                at: now(),
                evidence: "fixture".into(),
            },
        )
        .unwrap()
    };
    let lead = entry("codex-premium");
    let mut peer = entry("claude-premium");
    peer.capabilities.insert(ModelCapability::Review);
    assert!(independent_reviewer(&lead, &[&peer], &p.plan_review).is_some());
    let mut same = peer.clone();
    same.model = lead.model.clone();
    peer.profile = lead.profile.clone();
    assert!(independent_reviewer(&lead, &[&same, &peer], &p.plan_review).is_none());
}

#[test]
fn repeated_disagreement_requires_an_operator_and_never_grants_write_access() {
    let (mut d, lead, b, p) = fixture(PlanReviewMode::On, true);
    let worker = WorkerId::new();
    for i in 0..2 {
        d.propose(lead, &draft(i).to_string(), b.clone(), &p, false, now())
            .unwrap();
        d.begin(Some(worker), &p, 0, now()).unwrap();
        assert!(d.request_review(now()).is_err());
        let report = json!({"revision":i+1,"verdict":"revise","findings":[{"severity":"blocking","section_or_task":"docs","evidence":"No verified retention period","suggested_change":"Ask operator"}]});
        d.finish(worker, Some(&report.to_string()), None, now())
            .unwrap();
        assert!(d.check_writer(&b, &grant(&d), &p).is_err());
    }
    assert_eq!(d.disagreements().len(), 1);
    d.request_review(now()).unwrap();
    assert!(d.begin(Some(worker), &p, 0, now()).is_err());
    assert!(d.waive("cannot skip mandatory review", now()).is_err());
}

#[test]
fn independent_risk_assessment_required_for_daemon_approval() {
    let (mut d, lead, b, mut p) = fixture(PlanReviewMode::Off, false);
    p.limits.plan_approval = rookery_core::config::PlanApproval::RiskBased;
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    let mut a = grant(&d);
    a.resolved_by = Some(Actor::Daemon);
    assert!(d.approve(&b, &a, &p, now()).is_err());
    d.classify_risk(RevisionNumber::FIRST, RiskLevel::Low)
        .unwrap();
    d.approve(&b, &a, &p, now()).unwrap();
    d.classify_risk(RevisionNumber::FIRST, RiskLevel::High)
        .unwrap();
    assert!(d.check_writer(&b, &a, &p).is_err());
}

// ---- Lead and reviewer replacement (spec 7.3, resilience Task 8) ----------

#[test]
fn replaced_lead_keeps_history_and_fences_the_old_lead() {
    let (mut d, lead, b, p) = fixture(PlanReviewMode::Off, false);
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    let revisions = d.latest().unwrap().clone();
    let next = WorkerId::new();
    assert!(
        d.replace_lead(lead).is_err(),
        "same worker is no replacement"
    );
    d.replace_lead(next).unwrap();
    assert_eq!(d.lead(), next);
    // Plan history survives the transition.
    assert_eq!(d.latest().unwrap(), &revisions);
    // The old lead can no longer propose; the replacement can.
    assert!(d
        .propose(lead, &draft(1).to_string(), b.clone(), &p, false, now())
        .is_err());
    d.propose(next, &draft(1).to_string(), b, &p, false, now())
        .unwrap();
    assert_eq!(d.plan().current_revision, RevisionNumber(2));
}

#[test]
fn interrupted_review_never_approves_and_keeps_findings() {
    let (mut d, lead, b, p) = fixture(PlanReviewMode::On, false);
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    // A first full review leaves a finding.
    let first = WorkerId::new();
    d.begin(Some(first), &p, 0, now()).unwrap();
    let revise = json!({"revision":1,"verdict":"revise","findings":[{"severity":"non_blocking","section_or_task":"docs","evidence":"vague","suggested_change":"be precise"}]});
    d.finish(first, Some(&revise.to_string()), None, now())
        .unwrap();
    assert_eq!(d.findings().len(), 1);
    d.request_review(now()).unwrap();
    let rounds_before = d.plan().review_rounds;
    let cut = WorkerId::new();
    d.begin(Some(cut), &p, 0, now()).unwrap();
    // Only the assigned reviewer's review can be interrupted.
    assert!(d.interrupt_review(WorkerId::new(), now()).is_err());
    d.interrupt_review(cut, now()).unwrap();
    assert_eq!(d.plan().state, PlanState::ReviewPending);
    assert_eq!(d.reviewer(), None);
    assert_eq!(d.plan().review_rounds, rounds_before, "round returned");
    assert_eq!(d.findings().len(), 1, "prior findings persist");
    // The interrupted reviewer can neither act nor approve.
    assert!(!d.reviewer_allowed(
        cut,
        d.plan().id,
        RevisionNumber::FIRST,
        ReviewerAction::SubmitReview
    ));
    assert!(d
        .finish(
            cut,
            Some(r#"{"revision":1,"verdict":"approve"}"#),
            None,
            now()
        )
        .is_err());
    assert!(d.approve(&b, &grant(&d), &p, now()).is_err());
    // A replacement reviewer reviews the same revision.
    let replacement = WorkerId::new();
    let input = d.begin(Some(replacement), &p, 0, now()).unwrap();
    assert_eq!(input.revision.revision, RevisionNumber::FIRST);
    assert_eq!(input.findings.len(), 1);
}

fn parts(d: &Debate, lead: WorkerId, revisions: Vec<PlanRevision>) -> DebateParts {
    DebateParts {
        plan: d.plan().clone(),
        lead,
        revisions,
        findings: d.findings().to_vec(),
        questions: d.questions().to_vec(),
        decisions: d.decisions().to_vec(),
        review_mode: PlanReviewMode::Off,
    }
}

#[test]
fn restored_debate_re_earns_an_unrecorded_review() {
    // A review in progress at the restart: nothing of it counts.
    let (mut d, lead, b, p) = fixture(PlanReviewMode::On, false);
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    let revisions = vec![d.latest().unwrap().clone()];
    let cut = WorkerId::new();
    d.begin(Some(cut), &p, 0, now()).unwrap();
    let mut r = Debate::restore(&p, parts(&d, lead, revisions.clone()), now());
    assert_eq!(r.plan().state, PlanState::ReviewPending);
    assert_eq!(r.reviewer(), None);
    assert_eq!(r.lead(), lead);
    assert!(r.approve(&b, &grant(&r), &p, now()).is_err());
    assert!(r
        .finish(
            cut,
            Some(r#"{"revision":1,"verdict":"approve"}"#),
            None,
            now()
        )
        .is_err());
    let next = WorkerId::new();
    let input = r.begin(Some(next), &p, 0, now()).unwrap();
    assert_eq!(input.revision.revision, RevisionNumber::FIRST);

    // An approving verdict is not durable: a required review is re-earned.
    d.finish(
        cut,
        Some(r#"{"revision":1,"verdict":"approve"}"#),
        None,
        now(),
    )
    .unwrap();
    assert_eq!(d.plan().state, PlanState::Ready);
    let r = Debate::restore(&p, parts(&d, lead, revisions), now());
    assert_eq!(r.plan().state, PlanState::ReviewPending);

    // Without a required review a ready plan stays ready and approvable.
    let (mut d, lead, b, p) = fixture(PlanReviewMode::Off, false);
    d.propose(lead, &draft(0).to_string(), b.clone(), &p, false, now())
        .unwrap();
    let revisions = vec![d.latest().unwrap().clone()];
    let mut r = Debate::restore(&p, parts(&d, lead, revisions), now());
    assert_eq!(r.plan().state, PlanState::Ready);
    r.approve(&b, &grant(&r), &p, now()).unwrap();
    // Only the restored lead proposes.
    let (d, lead, b, p) = fixture(PlanReviewMode::Off, false);
    let mut r = Debate::restore(&p, parts(&d, lead, Vec::new()), now());
    assert!(r
        .propose(
            WorkerId::new(),
            &draft(0).to_string(),
            b.clone(),
            &p,
            false,
            now()
        )
        .is_err());
    r.propose(lead, &draft(0).to_string(), b, &p, false, now())
        .unwrap();
}

#[test]
fn restored_debate_keeps_a_run_level_review_override() {
    // The team policy leaves review off; the run turned it on.
    let (mut d, lead, b, p) = fixture(PlanReviewMode::Off, false);
    d.propose(lead, &draft(0).to_string(), b, &p, false, now())
        .unwrap();
    let revisions = vec![d.latest().unwrap().clone()];
    let mut on = parts(&d, lead, revisions);
    on.review_mode = PlanReviewMode::On;
    let r = Debate::restore(&p, on, now());
    assert_eq!(r.plan().state, PlanState::ReviewPending);
}
