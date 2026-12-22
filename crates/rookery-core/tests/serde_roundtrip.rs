//! JSON round-trips of the main domain records and API DTOs.

mod common;

use std::collections::BTreeSet;

use common::id;
use rookery_core::api::operator::{CreateRunRequest, CreateRunResponse};
use rookery_core::api::ApiError;
use rookery_core::domain::*;
use rookery_core::error::ErrorCode;
use rookery_core::ids::*;
use rookery_core::timestamp::Timestamp;
use serde::de::DeserializeOwned;
use serde::Serialize;

fn round_trip<T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug>(value: &T) {
    let json = serde_json::to_string(value).unwrap();
    let back: T = serde_json::from_str(&json).unwrap_or_else(|e| panic!("{e}: {json}"));
    assert_eq!(&back, value);
}

fn t() -> Timestamp {
    Timestamp::from_unix_millis(1_797_500_000_000).unwrap()
}

#[test]
fn records_round_trip() {
    let run = Run {
        id: RunId::new(),
        project: id("demo"),
        team: id("adaptive"),
        mode: RunMode::Cybersecurity,
        goal: Some("Review authentication".into()),
        plan_id: Some(PlanId::new()),
        plan_review: PlanReviewMode::Auto,
        scope: Some(ScopeRef {
            scope_id: ScopeId::new(),
            revision: RevisionNumber(3),
        }),
        base_commit: Some(CommitSha::new("c".repeat(40)).unwrap()),
        state: RunState::Running,
        created_at: t(),
        updated_at: t(),
        coordinator_generation: 0,
        lead_ack: None,
        execute_on_approval: false,
        deadline_extension_minutes: 0,
    };
    round_trip(&run);

    let task = Task {
        id: TaskId::new(),
        run_id: run.id,
        plan_task: Some(id("impl")),
        title: "t".into(),
        description: "d".into(),
        acceptance: vec!["cargo test".into()],
        complexity: ComplexityBand::Moderate,
        risk: RiskLevel::Medium,
        family: None,
        required_capabilities: BTreeSet::from([ModelCapability::Edit, ModelCapability::McpTools]),
        depends_on: vec![TaskId::new()],
        state: TaskState::Waiting(WaitReason::Quota),
        assigned_worker: Some(WorkerId::new()),
        route: Some(id("codex-premium")),
        attempts: 1,
        escalations: 0,
        created_at: t(),
        updated_at: t(),
        generation: 0,
        criteria: Vec::new(),
    };
    round_trip(&task);
    // An empty criteria ledger leaves the record's shape unchanged (ADR
    // 0005 §7), and records written before the ledger existed still load.
    let json = serde_json::to_value(&task).unwrap();
    assert!(json.get("criteria").is_none(), "{json}");
    let mut old = json.clone();
    old.as_object_mut().unwrap().remove("generation");
    let back: Task = serde_json::from_value(old).unwrap();
    assert!(back.criteria.is_empty());
    let mut with = task.clone();
    with.criteria =
        rookery_core::domain::criteria::ledger_from_acceptance(&with.acceptance.clone());
    round_trip(&with);
    let json = serde_json::to_value(&with).unwrap();
    assert_eq!(json["criteria"][0]["id"], "ac-1");
    assert_eq!(json["criteria"][0]["status"], "pending");

    let msg = Message {
        id: MessageId::new(),
        run_id: run.id,
        sequence: 4,
        sender: Actor::Worker(WorkerId::new()),
        recipient: WorkerId::new(),
        task_id: Some(task.id),
        correlation_id: Some(CorrelationId::new()),
        idempotency_key: IdempotencyKey("k".into()),
        kind: MessageKind::Question,
        body: "Which rounding mode?".into(),
        state: MessageState::Delivered,
        attempts: 1,
        created_at: t(),
        delivered_at: Some(t()),
        acked_at: None,
    };
    round_trip(&msg);

    let reservation = Reservation {
        price: None,
        id: ReservationId::new(),
        run_id: run.id,
        task_id: Some(task.id),
        route: None,
        kind: ReservationKind::InferenceSlot {
            pool: LocalModelRef::new("qwen-small").unwrap(),
        },
        state: ReservationState::Held,
        created_at: t(),
        updated_at: t(),
    };
    round_trip(&reservation);

    let finding = ReviewFinding {
        id: FindingId::new(),
        plan_id: PlanId::new(),
        revision: RevisionNumber::FIRST,
        severity: FindingSeverity::Blocking,
        section_or_task: "data-retention".into(),
        evidence: "e".into(),
        suggested_change: "s".into(),
        disposition: FindingDisposition::Rejected("covered by task 2".into()),
        response: Some("see task 2".into()),
        created_at: t(),
    };
    round_trip(&finding);

    let profile = Profile {
        name: id("codex-lab"),
        provider: ProviderKind::Codex,
        harness: HarnessKind::Codex,
        runtime: id("isolated-codex"),
        account_ref: Some(id("personal-codex")),
        local_model: None,
        default_route: Some(id("codex-premium")),
        verification: VerificationStatus::Verified {
            at: t(),
            evidence: "codex 1.0 login status".into(),
        },
        observed_identity: None,
        created_at: t(),
        updated_at: t(),
    };
    round_trip(&profile);
}

#[test]
fn route_entry_from_machine_config_round_trips() {
    let m = common::machine();
    let entry = m
        .route_entry(&id("qwen-economy"), VerificationStatus::Unverified)
        .unwrap();
    assert!(entry.is_local());
    assert_eq!(entry.context_limit, Some(8192));
    assert!(entry.capabilities.contains(&ModelCapability::Review));
    assert!(
        !entry.verification.is_verified(),
        "config flag is never proof"
    );
    round_trip(&entry);
    let cloud = m
        .route_entry(&id("claude-premium"), VerificationStatus::Unverified)
        .unwrap();
    assert_eq!(cloud.provider, ProviderKind::Claude);
    assert!(matches!(cloud.model, ModelSelector::Provider { .. }));
}

#[test]
fn api_dtos_round_trip() {
    let req = CreateRunRequest {
        project: id("demo"),
        team: Some(id("feature")),
        profile: None,
        goal: Some("Implement format_cents and tests".into()),
        plan_id: None,
        mode: RunMode::Standard,
        scope: None,
        plan_review: Some(PlanReviewMode::Off),
        dry_run: true,
    };
    round_trip(&req);
    // `mode` and `dry_run` are optional on the wire.
    let minimal: CreateRunRequest = serde_json::from_str(
        r#"{"project":"demo","team":"feature","profile":null,"goal":null,"plan_id":null,"scope":null,"plan_review":null}"#,
    )
    .unwrap();
    assert_eq!(minimal.mode, RunMode::Standard);
    assert!(!minimal.dry_run);

    let resp = CreateRunResponse::Created {
        run: Run {
            id: RunId::new(),
            project: id("demo"),
            team: id("feature"),
            mode: RunMode::Standard,
            goal: None,
            plan_id: None,
            plan_review: PlanReviewMode::Off,
            scope: None,
            base_commit: None,
            state: RunState::Pending,
            created_at: t(),
            updated_at: t(),
            coordinator_generation: 0,
            lead_ack: None,
            execute_on_approval: false,
            deadline_extension_minutes: 0,
        },
    };
    round_trip(&resp);

    let err = ApiError {
        code: ErrorCode::Forbidden,
        message: "denied".into(),
        details: None,
    };
    assert_eq!(
        serde_json::to_string(&err).unwrap(),
        r#"{"code":"forbidden","message":"denied"}"#
    );
    round_trip(&err);
}

#[test]
fn workers_cannot_send_operator_or_system_messages() {
    use rookery_core::api::worker::{PeerMessageKind, SendMessageRequest};
    use rookery_core::domain::MessageKind;
    let to = WorkerId::new();
    let req = |kind: &str| {
        format!(
            r#"{{"to":"{to}","task_id":null,"body":"hi","correlation_id":null,"kind":"{kind}","idempotency_key":"q1"}}"#
        )
    };
    for allowed in ["direct", "question", "answer"] {
        let r: SendMessageRequest = serde_json::from_str(&req(allowed)).unwrap();
        let kind: MessageKind = r.kind.unwrap().into();
        assert!(!matches!(kind, MessageKind::Operator | MessageKind::System));
    }
    for forbidden in ["operator", "system"] {
        assert!(
            serde_json::from_str::<SendMessageRequest>(&req(forbidden)).is_err(),
            "a worker must not be able to label a message `{forbidden}`"
        );
    }
    assert_eq!(PeerMessageKind::default(), PeerMessageKind::Direct);
}

#[test]
fn bootstrap_code_endpoint_exists_and_hides_code() {
    use rookery_core::api::operator::{paths, BootstrapCodeResponse, BOOTSTRAP_CODE_TTL_SECS};
    assert_eq!(paths::AUTH_BOOTSTRAP_CODE, "/v1/auth/bootstrap-code");
    assert_ne!(paths::AUTH_BOOTSTRAP_CODE, paths::AUTH_BOOTSTRAP);
    const { assert!(BOOTSTRAP_CODE_TTL_SECS > 0 && BOOTSTRAP_CODE_TTL_SECS <= 300) };
    let resp = BootstrapCodeResponse {
        code: "one-time-code-123456".into(),
        expires_at: t(),
    };
    round_trip(&resp);
    assert!(!format!("{resp:?}").contains("one-time-code"));
}
