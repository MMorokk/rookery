use rookery_core::{
    digest::ContentDigest, domain::*, ids::*, timestamp::Timestamp, traits::store::*,
};
use rookery_store::SqliteStore;
use std::sync::Arc;
fn at(n: i64) -> Timestamp {
    Timestamp::from_unix_millis(n).unwrap()
}
fn request() -> NewMessage {
    NewMessage {
        run_id: RunId::new(),
        sender: Actor::Worker(WorkerId::new()),
        recipient: WorkerId::new(),
        task_id: None,
        correlation_id: None,
        idempotency_key: IdempotencyKey("key".into()),
        kind: MessageKind::Direct,
        body: "hello".into(),
    }
}
#[tokio::test]
async fn durable_delivery_and_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let _: &dyn Store = &db;
    assert!(matches!(
        SqliteStore::open(dir.path()).await,
        Err(StoreError::Locked(_))
    ));
    let mut req = request();
    let (m, inserted) = db.enqueue_message(&req, at(1)).await.unwrap();
    assert!(inserted);
    assert_eq!(
        db.enqueue_message(&req, at(2)).await.unwrap(),
        (m.clone(), false)
    );
    req.body.push('!');
    assert!(matches!(
        db.enqueue_message(&req, at(2)).await,
        Err(StoreError::Conflict(_))
    ));
    req.sender = Actor::Operator;
    let (second, _) = db.enqueue_message(&req, at(2)).await.unwrap();
    use MessageState::*;
    assert!(matches!(
        db.transition_message(m.id, Pending, Acked, at(2)).await,
        Err(StoreError::Transition(_))
    ));
    db.transition_message(m.id, Pending, Delivered, at(3))
        .await
        .unwrap();
    let snapshot = tempfile::tempdir().unwrap();
    db.backup_to(&snapshot.path().join("rookery.sqlite3"))
        .await
        .unwrap();
    drop(db);
    let db = SqliteStore::open(dir.path()).await.unwrap();
    assert_eq!(db.requeue_unacked(m.run_id, at(3)).await.unwrap(), 0);
    assert_eq!(db.requeue_unacked(m.run_id, at(4)).await.unwrap(), 1);
    let rows = db.inbox(req.recipient, second.sequence, 10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].id, m.id);
    assert_eq!(rows[0].state, Pending);
    assert_eq!(
        db.transition_message(m.id, Pending, Delivered, at(5))
            .await
            .unwrap()
            .attempts,
        2
    );
    assert!(db.ack_message(m.id, WorkerId::new(), at(6)).await.is_err());
    db.ack_message(m.id, m.recipient, at(6)).await.unwrap();
    assert_eq!(db.inbox(m.recipient, 0, 10).await.unwrap(), vec![second]);
    let events = db.read_events(1, Some(m.run_id), 10).await.unwrap();
    assert_eq!(events.len(), 5);
    assert_eq!(events[0].sequence, 2);
    let copy = SqliteStore::open(snapshot.path()).await.unwrap();
    assert_eq!(copy.get_message(m.id).await.unwrap().state, Delivered);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn inference_pool_is_shared_across_runs() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(SqliteStore::open(dir.path()).await.unwrap());
    let pool = LocalModelRef::new("local").unwrap();
    let limits = BudgetLimits {
        max_workers: 2,
        max_spend_usd_micros: 5,
        inference_pools: [(pool.clone(), 1)].into(),
    };
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..24 {
        let db = db.clone();
        let limits = limits.clone();
        let pool = pool.clone();
        jobs.spawn(async move {
            db.reserve(
                &ReservationRequest {
                    price: None,
                    run_id: RunId::new(),
                    task_id: None,
                    route: None,
                    kind: ReservationKind::InferenceSlot { pool },
                },
                &limits,
                at(0),
            )
            .await
        });
    }
    let mut winners = vec![];
    while let Some(result) = jobs.join_next().await {
        match result.unwrap() {
            Ok(r) => winners.push(r),
            Err(StoreError::CapacityExceeded(_)) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(winners.len(), 1);
    let r = &winners[0];
    db.settle_reservation(r.id, ReservationState::Released, at(1))
        .await
        .unwrap();
    assert!(db
        .settle_reservation(r.id, ReservationState::Consumed, at(2))
        .await
        .is_err());
    db.reserve(
        &ReservationRequest {
            price: None,
            run_id: RunId::new(),
            task_id: None,
            route: None,
            kind: r.kind.clone(),
        },
        &limits,
        at(2),
    )
    .await
    .unwrap();
}
#[tokio::test]
async fn immutable_revisions_invalidate_approvals() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let id = PlanId::new();
    let p = Plan {
        id,
        project: ProjectId::new("demo").unwrap(),
        team: TeamName::new("adaptive").unwrap(),
        state: PlanState::Draft,
        current_revision: RevisionNumber(0),
        review_rounds: 0,
        created_at: at(0),
        updated_at: at(0),
    };
    db.insert_plan(&p).await.unwrap();
    let revision = |n| {
        PlanRevision::new(
            id,
            RevisionNumber(n),
            PlanBasis {
                goal: "goal".into(),
                constraints: vec![],
                base_commit: None,
                policy_version: ContentDigest::of_bytes(b"v1"),
                review_mode: PlanReviewMode::Auto,
                scope: None,
            },
            PlanContent {
                summary: format!("draft {n}"),
                tasks: vec![],
                assumptions: vec![],
                risks: vec![],
                alternatives: vec![],
                required_reviews: vec![],
                verification: vec![],
                rollback: vec![],
                estimated_workload: None,
            },
            Actor::Operator,
            at(n.into()),
        )
    };
    assert!(db.append_revision(&revision(2)).await.is_err());
    let first = revision(1);
    db.append_revision(&first).await.unwrap();
    assert!(db.append_revision(&first).await.is_err());
    assert!(db.update_plan(&p, PlanState::Draft).await.is_err());
    let a = Approval {
        id: ApprovalId::new(),
        run_id: None,
        subject: ApprovalSubject::PlanRevision {
            plan_id: id,
            revision: first.revision,
            digest: first.digest.clone(),
        },
        state: ApprovalState::Pending,
        requested_at: at(1),
        resolved_by: None,
        resolved_at: None,
        reason: None,
    };
    db.insert_approval(&a).await.unwrap();
    db.resolve_approval(a.id, ApprovalState::Granted, &Actor::Operator, None, at(1))
        .await
        .unwrap();
    let mut bad = revision(2);
    bad.content.summary.clear();
    assert!(db.append_revision(&bad).await.is_err());
    assert_eq!(
        db.get_approval(a.id).await.unwrap().state,
        ApprovalState::Granted
    );
    db.append_revision(&revision(2)).await.unwrap();
    assert_eq!(
        db.get_approval(a.id).await.unwrap().state,
        ApprovalState::Stale
    );
    assert_eq!(
        db.list_revisions(id).await.unwrap(),
        vec![first, revision(2)]
    );
}
#[tokio::test]
async fn bundle_rolls_back_and_task_cas_is_audited() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let request = ReservationRequest {
        price: None,
        run_id: run,
        task_id: None,
        route: None,
        kind: ReservationKind::WorkerSlot,
    };
    let limits = BudgetLimits {
        max_workers: 1,
        max_spend_usd_micros: 0,
        inference_pools: Default::default(),
    };
    assert!(matches!(
        db.reserve_all(&[request.clone(), request.clone()], &limits, at(1))
            .await,
        Err(StoreError::CapacityExceeded(_))
    ));
    assert!(db.list_reservations(run, None).await.unwrap().is_empty());
    db.reserve(&request, &limits, at(2)).await.unwrap();
    let task = Task {
        id: TaskId::new(),
        run_id: run,
        plan_task: None,
        title: "test".into(),
        description: String::new(),
        acceptance: vec![],
        complexity: ComplexityBand::Simple,
        risk: RiskLevel::Low,
        family: None,
        required_capabilities: Default::default(),
        depends_on: vec![],
        state: TaskState::Queued,
        assigned_worker: None,
        route: None,
        attempts: 0,
        escalations: 0,
        created_at: at(0),
        updated_at: at(0),
        generation: 0,
        criteria: Vec::new(),
    };
    assert!(db
        .insert_tasks(&[task.clone(), task.clone()])
        .await
        .is_err());
    assert!(db.list_tasks(run).await.unwrap().is_empty());
    db.insert_tasks(std::slice::from_ref(&task)).await.unwrap();
    db.transition_task(task.id, TaskState::Queued, TaskState::Assigned, at(1))
        .await
        .unwrap();
    assert!(matches!(
        db.update_task(&task, TaskState::Queued).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(db.read_events(0, Some(run), 10).await.unwrap().len(), 1);
    // The criteria ledger (spec 8.2) is never changed by `update_task`: a
    // snapshot whose ledger differs from the stored one is a conflict.
    let mut ledger = db.get_task(task.id).await.unwrap();
    ledger.criteria = rookery_core::domain::criteria::ledger_from_acceptance(&["a".into()]);
    assert!(matches!(
        db.update_task(&ledger, TaskState::Assigned).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(db.get_task(task.id).await.unwrap().criteria.is_empty());
    // `update_criteria` is the compare-and-set that changes it.
    db.update_criteria(task.id, &[], &ledger.criteria, at(2))
        .await
        .unwrap();
    assert_eq!(
        db.get_task(task.id).await.unwrap().criteria,
        ledger.criteria
    );
    assert!(matches!(
        db.update_criteria(task.id, &[], &[], at(3)).await,
        Err(StoreError::Conflict(_))
    ));
    // A snapshot carrying the stored ledger still updates.
    let current = db.get_task(task.id).await.unwrap();
    db.update_task(&current, TaskState::Assigned).await.unwrap();
}

#[test]
fn abrupt_exit_releases_lock_and_preserves_wal() {
    const KEY: &str = "ROOKERY_TEST_CRASH_STATE";
    if let Some(path) = std::env::var_os(KEY) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let db = SqliteStore::open(std::path::Path::new(&path))
                    .await
                    .unwrap();
                db.enqueue_message(&request(), at(1)).await.unwrap();
                std::process::exit(37);
            });
    }
    let dir = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "abrupt_exit_releases_lock_and_preserves_wal"])
        .env(KEY, dir.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(37));
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let db = SqliteStore::open(dir.path()).await.unwrap();
            let events = db.read_events(0, None, 1).await.unwrap();
            let EventKind::MessageQueued { message_id, .. } = events[0].kind else {
                panic!("missing enqueue")
            };
            assert_eq!(db.get_message(message_id).await.unwrap().body, "hello");
        });
}
#[tokio::test]
async fn rejects_unredacted_provider_text_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let mut req = request();
    req.body = "Bearer synthetic-canary-for-unit-testing".into();
    assert!(matches!(
        db.enqueue_message(&req, at(1)).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(db.read_events(0, None, 1).await.unwrap().is_empty());
    assert!(db.list_messages(req.run_id, 1).await.unwrap().is_empty());
}
#[tokio::test]
async fn route_and_holds_commit_together() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let d = RouteDecision {
        run_id: RunId::new(),
        task_id: TaskId::new(),
        policy_version: ContentDigest::of_bytes(b"v1"),
        selected: Some(RouteId::new("local").unwrap()),
        reason: "eligible".into(),
        candidates: vec![],
        escalated_from: None,
        pinned: false,
        decided_at: at(1),
    };
    let r = ReservationRequest {
        price: None,
        run_id: d.run_id,
        task_id: Some(d.task_id),
        route: d.selected.clone(),
        kind: ReservationKind::WorkerSlot,
    };
    let limits = BudgetLimits {
        max_workers: 1,
        max_spend_usd_micros: 0,
        inference_pools: Default::default(),
    };
    assert!(db
        .reserve_route(&d, &[r.clone(), r.clone()], &limits, None, at(1))
        .await
        .is_err());
    assert!(db
        .list_route_decisions(d.run_id, d.task_id)
        .await
        .unwrap()
        .is_empty());
    db.reserve_route(&d, &[r], &limits, None, at(1))
        .await
        .unwrap();
    assert_eq!(
        db.list_route_decisions(d.run_id, d.task_id).await.unwrap(),
        vec![d]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_dispatch_cannot_reuse_quota_or_settled_spend() {
    use rookery_core::routing::QuotaWindow;
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(SqliteStore::open(dir.path()).await.unwrap());
    let limits = BudgetLimits {
        max_workers: 4,
        max_spend_usd_micros: 10,
        inference_pools: Default::default(),
    };
    let quota = QuotaWindow {
        routes: ["first", "alias"].map(|s| RouteId::new(s).unwrap()).into(),
        status: QuotaStatus {
            remaining: Some(1),
            unit: "calls".into(),
            resets_at: None,
            reported_at: at(0),
        },
    };
    let proposal = |route: RouteId, run_id, kind| {
        let d = RouteDecision {
            run_id,
            task_id: TaskId::new(),
            policy_version: ContentDigest::of_bytes(b"v1"),
            selected: Some(route),
            reason: "eligible".into(),
            candidates: vec![],
            escalated_from: None,
            pinned: false,
            decided_at: at(1),
        };
        let r = ReservationRequest {
            price: None,
            run_id,
            task_id: Some(d.task_id),
            route: d.selected.clone(),
            kind,
        };
        (d, r)
    };
    let mut jobs = tokio::task::JoinSet::new();
    for route in quota.routes.clone() {
        let (d, r) = proposal(
            route,
            RunId::new(),
            ReservationKind::Quota {
                units: 1,
                unit: "calls".into(),
            },
        );
        let db = db.clone();
        let limits = limits.clone();
        let quota = quota.clone();
        jobs.spawn(async move {
            db.reserve_route(&d, &[r], &limits, Some(&quota), at(1))
                .await
        });
    }
    let mut successes = 0;
    while let Some(job) = jobs.join_next().await {
        match job.unwrap() {
            Ok(_) => successes += 1,
            Err(StoreError::CapacityExceeded(_)) => {}
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(successes, 1);
    let run = RunId::new();
    let spend = || {
        proposal(
            RouteId::new("api").unwrap(),
            run,
            ReservationKind::Spend {
                amount: Money::usd_micros(6),
            },
        )
    };
    let (d, r) = spend();
    let (stale, req) = spend();
    let hold = db
        .reserve_route(&d, &[r], &limits, None, at(1))
        .await
        .unwrap();
    db.settle_reservation(hold[0].id, ReservationState::Consumed, at(2))
        .await
        .unwrap();
    assert!(matches!(
        db.reserve_route(&stale, &[req], &limits, None, at(3)).await,
        Err(StoreError::CapacityExceeded(_))
    ));
}

#[tokio::test]
async fn scope_restore_requires_current_local_operator_approval() {
    use rookery_core::security::Scope;
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let document = ScopeDocument {
        project: ProjectId::new("demo").unwrap(),
        repositories: vec!["demo".into()],
        test_environments: vec![],
        authorization: "operator owns repository".into(),
        permitted_operations: vec!["read".into()],
        prohibited_targets: vec![],
        prohibited_operations: vec![],
        data_classification: "private".into(),
        data_policy: DataPolicy::LocalOnly,
        network_allowlist: vec![],
        max_minutes: None,
        expires_at: at(100),
    };
    let mut scope = Scope::create(document.clone(), at(1)).unwrap();
    let first = scope.show().clone();
    let id = first.id;
    db.insert_scope_revision(&first).await.unwrap();
    let approval = Approval {
        id: ApprovalId::new(),
        run_id: None,
        subject: ApprovalSubject::ScopeRevision {
            scope_id: id,
            revision: first.revision,
            digest: first.digest.clone(),
        },
        state: ApprovalState::Pending,
        requested_at: at(2),
        resolved_by: None,
        resolved_at: None,
        reason: None,
    };
    db.insert_approval(&approval).await.unwrap();
    assert!(db
        .transition_scope(id, first.revision, ScopeState::Draft, ScopeState::Approved)
        .await
        .is_err());
    db.resolve_approval(
        approval.id,
        ApprovalState::Granted,
        &Actor::Operator,
        None,
        at(3),
    )
    .await
    .unwrap();
    db.transition_scope(id, first.revision, ScopeState::Draft, ScopeState::Approved)
        .await
        .unwrap();
    drop(db);
    let db = SqliteStore::open(dir.path()).await.unwrap();
    assert!(Scope::restore(&db, id, at(100)).await.is_err());
    assert_eq!(
        Scope::restore(&db, id, at(4)).await.unwrap().show().state,
        ScopeState::Approved
    );
    scope.revise(document, at(5)).unwrap();
    db.insert_scope_revision(scope.show()).await.unwrap();
    assert_eq!(
        db.get_approval(approval.id).await.unwrap().state,
        ApprovalState::Stale
    );
    assert_eq!(
        Scope::restore(&db, id, at(6)).await.unwrap().show().state,
        ScopeState::Draft
    );
}
