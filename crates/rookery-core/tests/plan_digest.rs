//! Plan digest stability: identical inputs always hash identically, any
//! substantive change produces a new digest, and approvals bind to it.

mod common;

use common::id;
use rookery_core::digest::ContentDigest;
use rookery_core::domain::{
    Actor, ComplexityBand, PlanBasis, PlanContent, PlanReviewMode, PlanRevision, PlanTask,
    RiskLevel,
};
use rookery_core::ids::{CommitSha, PlanId, RevisionNumber};
use rookery_core::timestamp::Timestamp;

fn plan_id() -> PlanId {
    id("plan-00000000-0000-7000-8000-000000000001")
}

fn basis() -> PlanBasis {
    PlanBasis {
        goal: "Implement format_cents and tests".into(),
        constraints: vec!["no new dependencies".into()],
        base_commit: Some(CommitSha::new("a".repeat(40)).unwrap()),
        policy_version: ContentDigest::of_bytes(b"policy-v1"),
        review_mode: PlanReviewMode::Auto,
        scope: None,
    }
}

fn content() -> PlanContent {
    PlanContent {
        summary: "Add format_cents with unit tests".into(),
        tasks: vec![
            PlanTask {
                key: id("impl"),
                title: "Implement format_cents".into(),
                description: "Format integer cents as a dollar string".into(),
                deliverables: vec!["src/money.rs".into()],
                acceptance_checks: vec!["cargo test money".into()],
                depends_on: vec![],
                complexity: ComplexityBand::Simple,
                risk: RiskLevel::Low,
                family: Some("code".into()),
                required_capabilities: Default::default(),
                file_boundaries: vec!["src/".into()],
            },
            PlanTask {
                key: id("tests"),
                title: "Edge-case tests".into(),
                description: "Negative, zero and large values".into(),
                deliverables: vec![],
                acceptance_checks: vec!["cargo test".into()],
                depends_on: vec![id("impl")],
                complexity: ComplexityBand::Simple,
                risk: RiskLevel::Low,
                family: Some("tests".into()),
                required_capabilities: Default::default(),
                file_boundaries: vec![],
            },
        ],
        assumptions: vec![],
        risks: vec![],
        alternatives: vec![],
        required_reviews: vec!["code".into()],
        verification: vec!["cargo test".into()],
        rollback: vec!["revert commit".into()],
        estimated_workload: None,
    }
}

fn digest() -> ContentDigest {
    PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &basis(), &content())
}

/// Golden value: if this changes, every stored approval is invalidated.
/// Bump `PLAN_DIGEST_SCHEMA` deliberately instead of editing this constant.
/// Cross-checked with an independent Python canonical-JSON implementation
/// (`json.dumps(sort_keys=True, separators=(",", ":"))` after dropping
/// null/empty object members).
/// Re-baselined in Task 1 fix round 1 (absent ≡ null/empty canonical form)
/// before any revision was persisted; cross-checked the same way.
const GOLDEN: &str = "sha256:58a9b0e45674acdcac28b88460cb710b21f3d8241af68e0a7b4890f1222b9e19";

#[test]
fn digest_matches_golden_value() {
    assert_eq!(digest().as_str(), GOLDEN);
}

#[test]
fn digest_is_deterministic_and_survives_serde_round_trip() {
    assert_eq!(digest(), digest());
    let rev = PlanRevision::new(
        plan_id(),
        RevisionNumber::FIRST,
        basis(),
        content(),
        Actor::Daemon,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    let json = serde_json::to_string(&rev).unwrap();
    let back: PlanRevision = serde_json::from_str(&json).unwrap();
    assert!(back.verify_digest());
    assert_eq!(back.digest, digest());
}

#[test]
fn author_and_timestamp_do_not_affect_digest() {
    let a = PlanRevision::new(
        plan_id(),
        RevisionNumber::FIRST,
        basis(),
        content(),
        Actor::Daemon,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    let b = PlanRevision::new(
        plan_id(),
        RevisionNumber::FIRST,
        basis(),
        content(),
        Actor::Operator,
        Timestamp::from_unix_millis(99).unwrap(),
    );
    assert_eq!(a.digest, b.digest);
}

#[test]
fn every_substantive_change_changes_the_digest() {
    let base = digest();
    let mut variants = Vec::new();

    let mut c = content();
    c.tasks[0].acceptance_checks.clear();
    variants.push((
        "acceptance checks",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &basis(), &c),
    ));

    let mut c = content();
    c.tasks.swap(0, 1);
    variants.push((
        "task order",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &basis(), &c),
    ));

    let mut b = basis();
    b.base_commit = Some(CommitSha::new("b".repeat(40)).unwrap());
    variants.push((
        "base commit",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &b, &content()),
    ));

    let mut b = basis();
    b.policy_version = ContentDigest::of_bytes(b"policy-v2");
    variants.push((
        "policy version",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &b, &content()),
    ));

    let mut b = basis();
    b.review_mode = PlanReviewMode::On;
    variants.push((
        "review mode",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &b, &content()),
    ));

    let mut b = basis();
    b.constraints.push("UTC dates".into());
    variants.push((
        "constraints",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber::FIRST, &b, &content()),
    ));

    variants.push((
        "revision",
        PlanRevision::compute_digest(&plan_id(), RevisionNumber(2), &basis(), &content()),
    ));
    variants.push((
        "plan id",
        PlanRevision::compute_digest(&PlanId::new(), RevisionNumber::FIRST, &basis(), &content()),
    ));

    for (what, d) in variants {
        assert_ne!(d, base, "changing {what} must change the digest");
    }
}

#[test]
fn tampering_is_detected() {
    let mut rev = PlanRevision::new(
        plan_id(),
        RevisionNumber::FIRST,
        basis(),
        content(),
        Actor::Daemon,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    rev.content.tasks[0].risk = RiskLevel::Critical;
    assert!(!rev.verify_digest());
}

/// Review M2: adding an optional/collection field to a digested type (an
/// additive contract change) must not change existing digests, and records
/// written before `digest_schema` existed must still verify.
#[test]
fn additive_fields_do_not_change_existing_digests() {
    let rev = PlanRevision::new(
        plan_id(),
        RevisionNumber::FIRST,
        basis(),
        content(),
        Actor::Daemon,
        Timestamp::from_unix_millis(0).unwrap(),
    );
    // Simulate a future schema: content and basis gain an `Option` field
    // (serialized as null), a `Vec` field and a nested struct of defaults.
    let mut v = serde_json::to_value(&rev).unwrap();
    for part in ["content", "basis"] {
        let obj = v[part].as_object_mut().unwrap();
        obj.insert("future_note".into(), serde_json::Value::Null);
        obj.insert("future_tags".into(), serde_json::json!([]));
        obj.insert(
            "future_meta".into(),
            serde_json::json!({"x": null, "y": []}),
        );
    }
    let digest_input = |v: &serde_json::Value| {
        serde_json::json!({
            "schema": 1,
            "plan_id": v["plan_id"],
            "revision": v["revision"],
            "basis": v["basis"],
            "content": v["content"],
        })
    };
    assert_eq!(
        ContentDigest::of_canonical(&digest_input(&v)).unwrap(),
        rev.digest,
        "added null/empty fields must not change the digest"
    );

    // A record stored before `digest_schema` existed still verifies.
    let mut old = serde_json::to_value(&rev).unwrap();
    old.as_object_mut().unwrap().remove("digest_schema");
    let back: PlanRevision = serde_json::from_value(old).unwrap();
    assert_eq!(back.digest_schema, 1);
    assert!(back.verify_digest());

    // An unknown digest schema never verifies.
    let mut future = rev.clone();
    future.digest_schema = 99;
    assert!(!future.verify_digest());
}
