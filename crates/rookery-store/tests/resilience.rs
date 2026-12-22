use rookery_core::domain::budget::{BudgetLimits, UsageRecord};
use rookery_core::{
    domain::{
        provider::{BillingMode, ComplexityBand, ProviderKind, RiskLevel},
        task::{Task, TaskState},
        ReservationKind,
    },
    ids::*,
    resilience::*,
    timestamp::Timestamp,
    traits::adapter::FailureClass,
    traits::store::*,
};
use rookery_store::SqliteStore;
use std::sync::Arc;

fn at(n: i64) -> Timestamp {
    Timestamp::from_unix_millis(n).unwrap()
}

fn task(run: RunId) -> Task {
    Task {
        id: TaskId::new(),
        run_id: run,
        plan_task: None,
        title: "t".into(),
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
    }
}

fn bucket(account: &str) -> QuotaBucket {
    QuotaBucket {
        provider: ProviderKind::Claude,
        account: Some(account.parse().unwrap()),
        model: None,
        scope: BucketScope::Account,
    }
}

fn incident(account: &str) -> IncidentReport {
    IncidentReport::new(
        FailureClass::QuotaExhausted,
        Some(bucket(account)),
        at(10),
        Some(at(5_000)),
        ResetSource::ProviderHeader,
        Confidence::Typed,
        "usage limit reached",
    )
}

fn cooldown(account: &str) -> CooldownRecord {
    CooldownRecord {
        bucket: bucket(account),
        state: BucketState::Exhausted,
        until: Some(at(5_000)),
        reset_source: ResetSource::ProviderHeader,
        last_incident: incident(account),
        consecutive_failures: 2,
        pause_owners: Vec::new(),
    }
}

fn recovery(t: &Task) -> RecoveryRecord {
    RecoveryRecord {
        task: t.id,
        run: t.run_id,
        generation: 0,
        state: RecoveryState::Draining,
        incident: incident("a"),
        from_route: "claude-a".parse().unwrap(),
        to_route: None,
        tier: SwitchTier::PoolRoute,
        checkpoint: None,
        handoff_note: None,
        role: None,
        role_kind: None,
        in_place: None,
        updated_at: at(20),
    }
}

fn attempt(t: &Task, generation: u64) -> AttemptRecord {
    AttemptRecord {
        attempt: AttemptId::new(),
        task: t.id,
        generation,
        route: "claude-a".parse().unwrap(),
        intent_committed_at: at(30),
        launched: false,
    }
}

fn limits() -> BudgetLimits {
    BudgetLimits {
        max_workers: 4,
        max_spend_usd_micros: 0,
        inference_pools: Default::default(),
    }
}

fn usage(run: RunId) -> UsageRecord {
    UsageRecord {
        run_id: run,
        task_id: None,
        worker_id: None,
        route: None,
        billing_mode: BillingMode::Subscription,
        input_tokens: Some(10),
        output_tokens: Some(5),
        spend: None,
        wall_ms: None,
        local_compute_ms: None,
        plan_review: false,
        recorded_at: at(40),
        cached_input_tokens: None,
        image_units: None,
        tool_calls: None,
        quota_units: None,
        cumulative: false,
        attempt: None,
        session_id: None,
        session_totals: None,
        account_quota_bp: None,
    }
}

#[tokio::test]
async fn cooldown_round_trips_and_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    db.upsert_cooldown(&cooldown("a")).await.unwrap();
    db.upsert_cooldown(&cooldown("b")).await.unwrap();
    let mut again = cooldown("a");
    again.consecutive_failures = 3;
    again.state = BucketState::CircuitOpen;
    db.upsert_cooldown(&again).await.unwrap();
    drop(db);
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let rows = db.list_cooldowns().await.unwrap();
    assert_eq!(rows.len(), 2, "upsert replaces the same bucket");
    assert!(rows.contains(&again));
    assert!(rows.contains(&cooldown("b")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn begin_recovery_cas_only_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(SqliteStore::open(dir.path()).await.unwrap());
    let t = task(RunId::new());
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let spawn = |route: &'static str| {
        let (db, gate, mut rec) = (db.clone(), gate.clone(), recovery(&t));
        rec.from_route = route.parse().unwrap();
        tokio::spawn(async move {
            gate.wait().await;
            db.begin_recovery(&rec, 0).await
        })
    };
    let (a, b) = (spawn("route-a"), spawn("route-b"));
    let results = [a.await.unwrap(), b.await.unwrap()];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(StoreError::Conflict(_))))
            .count(),
        1
    );
    assert_eq!(db.get_task(t.id).await.unwrap().generation, 1);
    let stored = db.get_recovery(t.id).await.unwrap().unwrap();
    assert_eq!(stored.generation, 1);
    // Stale expected generation is refused; the fence advances only once.
    assert!(matches!(
        db.begin_recovery(&recovery(&t), 0).await,
        Err(StoreError::Conflict(_))
    ));
    db.begin_recovery(&recovery(&t), 1).await.unwrap();
    assert_eq!(db.get_task(t.id).await.unwrap().generation, 2);
}

#[tokio::test]
async fn advance_recovery_is_a_cas_on_generation_and_state() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let t = task(RunId::new());
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    let (draining, cp) = (RecoveryState::Draining, RecoveryState::Checkpointed);
    assert!(matches!(
        db.advance_recovery(t.id, 0, &draining, &cp).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        db.advance_recovery(t.id, 1, &cp, &RecoveryState::Reserved)
            .await,
        Err(StoreError::Conflict(_))
    ));
    db.advance_recovery(t.id, 1, &draining, &cp).await.unwrap();
    let wait = RecoveryState::Waiting {
        wake_at: Some(at(99)),
        reason: RecoveryWait::Capacity,
    };
    db.advance_recovery(t.id, 1, &cp, &wait).await.unwrap();
    assert_eq!(db.get_recovery(t.id).await.unwrap().unwrap().state, wait);
}

#[tokio::test]
async fn dispatch_intent_replay_counts_once() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let t = task(run);
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    let hold = ReservationRequest {
        price: None,
        run_id: run,
        task_id: Some(t.id),
        route: Some("claude-a".parse().unwrap()),
        kind: ReservationKind::WorkerSlot,
    };
    let delta = FailoverDelta {
        task: t.id,
        failover: true,
        retry: false,
    };
    let first = attempt(&t, 1);
    let stored = db
        .commit_dispatch_intent(&first, std::slice::from_ref(&hold), &limits(), delta)
        .await
        .unwrap();
    assert_eq!(stored, first);
    // A crash-replay builds a fresh attempt id for the same (task, generation).
    let replay = attempt(&t, 1);
    let again = db
        .commit_dispatch_intent(&replay, std::slice::from_ref(&hold), &limits(), delta)
        .await
        .unwrap();
    assert_eq!(again, first, "replay returns the existing attempt");
    let counters = db.failover_counters(run).await.unwrap();
    assert_eq!(counters.per_run, 1);
    assert_eq!(counters.per_task.get(&t.id), Some(&1));
    assert!(counters.retries.is_empty());
    assert_eq!(db.list_reservations(run, None).await.unwrap().len(), 1);
    // A new generation is a new dispatch and counts again, as a retry too.
    db.begin_recovery(&recovery(&t), 1).await.unwrap();
    let next = attempt(&t, 2);
    let both = FailoverDelta {
        retry: true,
        ..delta
    };
    db.commit_dispatch_intent(&next, &[], &limits(), both)
        .await
        .unwrap();
    let counters = db.failover_counters(run).await.unwrap();
    assert_eq!(counters.per_run, 2);
    assert_eq!(counters.retries.get(&t.id), Some(&1));
}

#[tokio::test]
async fn dispatch_intent_that_overbooks_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let t = task(run);
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    let hold = ReservationRequest {
        price: None,
        run_id: run,
        task_id: Some(t.id),
        route: None,
        kind: ReservationKind::WorkerSlot,
    };
    let none = BudgetLimits {
        max_workers: 0,
        ..limits()
    };
    let delta = FailoverDelta {
        task: t.id,
        failover: true,
        retry: true,
    };
    assert!(matches!(
        db.commit_dispatch_intent(&attempt(&t, 1), std::slice::from_ref(&hold), &none, delta)
            .await,
        Err(StoreError::CapacityExceeded(_))
    ));
    assert_eq!(db.failover_counters(run).await.unwrap(), Default::default());
    // The generation slot is still free for a dispatch that fits.
    db.commit_dispatch_intent(&attempt(&t, 1), &[hold], &limits(), delta)
        .await
        .unwrap();
}

#[tokio::test]
async fn usage_idempotent_per_attempt_event() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let key = UsageKey {
        attempt: AttemptId::new(),
        provider_event: "evt-1".into(),
    };
    assert!(db.record_usage_once(&usage(run), &key).await.unwrap());
    assert!(!db.record_usage_once(&usage(run), &key).await.unwrap());
    let other_event = UsageKey {
        provider_event: "evt-2".into(),
        ..key.clone()
    };
    assert!(db
        .record_usage_once(&usage(run), &other_event)
        .await
        .unwrap());
    let other_attempt = UsageKey {
        attempt: AttemptId::new(),
        ..key
    };
    assert!(db
        .record_usage_once(&usage(run), &other_attempt)
        .await
        .unwrap());
    assert_eq!(db.list_usage(run).await.unwrap().len(), 3);
}

#[tokio::test]
async fn persisted_strings_pass_the_redaction_guard() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let key = UsageKey {
        attempt: AttemptId::new(),
        provider_event: "sk-abcdefghijklmnopqrstuvwxyz".into(),
    };
    assert!(matches!(
        db.record_usage_once(&usage(run), &key).await,
        Err(StoreError::Invalid(_))
    ));
    assert!(db.list_usage(run).await.unwrap().is_empty());
    let mut rec = cooldown("a");
    rec.last_incident.evidence = "token sk-abcdefghijklmnopqrstuvwxyz".into();
    assert!(matches!(
        db.upsert_cooldown(&rec).await,
        Err(StoreError::Invalid(_))
    ));
}

#[tokio::test]
async fn effect_intent_same_digest_returns_existing_other_digest_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let t = task(RunId::new());
    let op = EffectIntent::derive_op(t.id, EffectKind::Publish, "digest-1");
    let intent = EffectIntent {
        op,
        task: t.id,
        kind: EffectKind::Publish,
        payload_digest: "digest-1".into(),
        state: EffectState::Intended,
        attempt: AttemptId::new(),
    };
    assert_eq!(db.record_effect_intent(&intent).await.unwrap(), intent);
    db.set_effect_state(op, EffectState::Intended, EffectState::Dispatched)
        .await
        .unwrap();
    // A retry on another provider/attempt finds the stored record, not a new one.
    let retry = EffectIntent {
        attempt: AttemptId::new(),
        state: EffectState::Intended,
        ..intent.clone()
    };
    let stored = db.record_effect_intent(&retry).await.unwrap();
    assert_eq!(stored.state, EffectState::Dispatched);
    assert_eq!(stored.attempt, intent.attempt);
    let other = EffectIntent {
        payload_digest: "digest-2".into(),
        ..intent.clone()
    };
    assert!(matches!(
        db.record_effect_intent(&other).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(db.list_unresolved_effects(t.id).await.unwrap().len(), 1);
    assert!(matches!(
        db.set_effect_state(op, EffectState::Intended, EffectState::Confirmed)
            .await,
        Err(StoreError::Conflict(_))
    ));
    db.set_effect_state(op, EffectState::Dispatched, EffectState::Unknown)
        .await
        .unwrap();
    assert_eq!(db.list_unresolved_effects(t.id).await.unwrap().len(), 1);
    db.set_effect_state(op, EffectState::Unknown, EffectState::Confirmed)
        .await
        .unwrap();
    assert!(db.list_unresolved_effects(t.id).await.unwrap().is_empty());
}

#[tokio::test]
async fn old_rows_load_with_generation_zero() {
    let t = task(RunId::new());
    let mut json = serde_json::to_value(&t).unwrap();
    json.as_object_mut().unwrap().remove("generation");
    let loaded: Task = serde_json::from_value(json).unwrap();
    assert_eq!(loaded.generation, 0);
}

#[tokio::test]
async fn database_created_with_only_0001_upgrades_and_loads_old_rows() {
    use sqlx::migrate::Migrator;
    use sqlx::sqlite::SqliteConnectOptions;
    use sqlx::{Connection, SqliteConnection};
    let dir = tempfile::tempdir().unwrap();
    let t = task(RunId::new());
    let mut old = serde_json::to_value(&t).unwrap();
    old.as_object_mut().unwrap().remove("generation");
    {
        let all = Migrator::new(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../migrations"
        )))
        .await
        .unwrap();
        let first: Vec<_> = all
            .migrations
            .iter()
            .filter(|m| m.version == 1)
            .cloned()
            .collect();
        assert_eq!(first.len(), 1);
        assert!(all.migrations.iter().any(|m| m.version == 2));
        let only_0001 = Migrator {
            migrations: first.into(),
            ..Migrator::DEFAULT
        };
        let mut db = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(dir.path().join("rookery.sqlite3"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
        only_0001.run(&mut db).await.unwrap();
        sqlx::query("INSERT INTO records(kind,key,owner,data) VALUES('task',?,?,?)")
            .bind(t.id.to_string())
            .bind(t.run_id.to_string())
            .bind(old.to_string())
            .execute(&mut db)
            .await
            .unwrap();
        let version: i64 = sqlx::query_scalar("SELECT max(version) FROM _sqlx_migrations")
            .fetch_one(&mut db)
            .await
            .unwrap();
        assert_eq!(version, 1);
        db.close().await.unwrap();
    }
    let db = SqliteStore::open(dir.path()).await.unwrap();
    assert!(dir.path().join("before-migration-1.sqlite3").exists());
    let loaded = db.get_task(t.id).await.unwrap();
    assert_eq!(loaded.generation, 0);
    assert_eq!(loaded.title, t.title);
    // The new schema works against the migrated file.
    db.begin_recovery(&recovery(&loaded), 0).await.unwrap();
    assert_eq!(db.get_task(t.id).await.unwrap().generation, 1);
}

#[tokio::test]
async fn stale_generation_commit_conflicts_and_reserves_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let t = task(run);
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    let hold = ReservationRequest {
        price: None,
        run_id: run,
        task_id: Some(t.id),
        route: None,
        kind: ReservationKind::WorkerSlot,
    };
    let delta = FailoverDelta {
        task: t.id,
        failover: true,
        retry: true,
    };
    for generation in [0, 2] {
        assert!(matches!(
            db.commit_dispatch_intent(
                &attempt(&t, generation),
                std::slice::from_ref(&hold),
                &limits(),
                delta
            )
            .await,
            Err(StoreError::Conflict(_))
        ));
    }
    assert!(db.list_reservations(run, None).await.unwrap().is_empty());
    assert_eq!(db.failover_counters(run).await.unwrap(), Default::default());
    // An old generation that already has an attempt still replays.
    let first = attempt(&t, 1);
    db.commit_dispatch_intent(&first, &[], &limits(), delta)
        .await
        .unwrap();
    db.begin_recovery(&recovery(&t), 1).await.unwrap();
    let replay = db
        .commit_dispatch_intent(&attempt(&t, 1), &[], &limits(), delta)
        .await
        .unwrap();
    assert_eq!(replay, first);
}

#[tokio::test]
async fn stale_task_copy_update_conflicts_after_begin_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let t = task(RunId::new());
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    let mut stale = t.clone();
    stale.attempts += 1;
    assert!(matches!(
        db.update_task(&stale, TaskState::Queued).await,
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(db.get_task(t.id).await.unwrap().generation, 1);
}

#[tokio::test]
async fn advance_recovery_rejects_illegal_transitions() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let t = task(RunId::new());
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    // Draining cannot skip the checkpoint.
    assert!(matches!(
        db.advance_recovery(t.id, 1, &RecoveryState::Draining, &RecoveryState::Reserved)
            .await,
        Err(StoreError::Conflict(_))
    ));
    db.advance_recovery(t.id, 1, &RecoveryState::Draining, &RecoveryState::Done)
        .await
        .unwrap();
    // Done is terminal.
    assert!(matches!(
        db.advance_recovery(t.id, 1, &RecoveryState::Done, &RecoveryState::Draining)
            .await,
        Err(StoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn put_recovery_step_is_a_validated_cas_that_rewrites_the_record() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let t = task(RunId::new());
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    let mut next = db.get_recovery(t.id).await.unwrap().unwrap();
    next.state = RecoveryState::Checkpointed;
    next.checkpoint = Some("sha256:abc".into());
    next.updated_at = at(77);
    // Stale generation and wrong `from` are refused.
    let mut stale = next.clone();
    stale.generation = 0;
    assert!(matches!(
        db.put_recovery_step(&stale, &RecoveryState::Draining).await,
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        db.put_recovery_step(&next, &RecoveryState::Reserved).await,
        Err(StoreError::Conflict(_))
    ));
    db.put_recovery_step(&next, &RecoveryState::Draining)
        .await
        .unwrap();
    assert_eq!(db.get_recovery(t.id).await.unwrap().unwrap(), next);
    // Illegal transitions are refused even with the right `from`.
    let mut skip = next.clone();
    skip.state = RecoveryState::Restoring;
    assert!(matches!(
        db.put_recovery_step(&skip, &RecoveryState::Checkpointed)
            .await,
        Err(StoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn attempts_are_found_by_generation_and_marked_launched() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let t = task(run);
    db.insert_tasks(std::slice::from_ref(&t)).await.unwrap();
    db.begin_recovery(&recovery(&t), 0).await.unwrap();
    assert_eq!(db.attempt_for(t.id, 1).await.unwrap(), None);
    let a = attempt(&t, 1);
    let delta = FailoverDelta {
        task: t.id,
        failover: true,
        retry: false,
    };
    db.commit_dispatch_intent(&a, &[], &limits(), delta)
        .await
        .unwrap();
    assert_eq!(db.attempt_for(t.id, 1).await.unwrap(), Some(a.clone()));
    db.mark_attempt_launched(a.attempt).await.unwrap();
    db.mark_attempt_launched(a.attempt).await.unwrap();
    let stored = db.attempt_for(t.id, 1).await.unwrap().unwrap();
    assert!(stored.launched);
    assert!(matches!(
        db.mark_attempt_launched(AttemptId::new()).await,
        Err(StoreError::NotFound { .. })
    ));
}

fn run(id: RunId) -> rookery_core::domain::run::Run {
    use rookery_core::domain::{plan::PlanReviewMode, run::*};
    Run {
        id,
        project: "demo".parse().unwrap(),
        team: "feature".parse().unwrap(),
        mode: RunMode::Standard,
        goal: None,
        plan_id: None,
        plan_review: PlanReviewMode::Off,
        scope: None,
        base_commit: None,
        state: RunState::Running,
        created_at: at(0),
        updated_at: at(0),
        coordinator_generation: 0,
        lead_ack: None,
        execute_on_approval: false,
        deadline_extension_minutes: 0,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coordinator_generation_cas_only_one_winner() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(SqliteStore::open(dir.path()).await.unwrap());
    let r = run(RunId::new());
    db.insert_run(&r).await.unwrap();
    let gate = Arc::new(tokio::sync::Barrier::new(2));
    let spawn = || {
        let (db, gate) = (db.clone(), gate.clone());
        tokio::spawn(async move {
            gate.wait().await;
            db.bump_coordinator_generation(r.id, 0).await
        })
    };
    let (a, b) = (spawn(), spawn());
    let results = [a.await.unwrap(), b.await.unwrap()];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert!(results
        .iter()
        .any(|r| matches!(r, Err(StoreError::Conflict(_)))));
    assert_eq!(db.get_run(r.id).await.unwrap().coordinator_generation, 1);
    // A state transition keeps the generation.
    let moved = db
        .transition_run(
            r.id,
            rookery_core::domain::run::RunState::Running,
            rookery_core::domain::run::RunState::Paused,
            at(1),
        )
        .await
        .unwrap();
    assert_eq!(moved.coordinator_generation, 1);
    assert!(matches!(
        db.bump_coordinator_generation(r.id, 0).await,
        Err(StoreError::Conflict(_))
    ));
}

#[tokio::test]
async fn review_failovers_count_per_target_and_toward_the_run_cap() {
    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run_id = RunId::new();
    let a = task(run_id);
    db.insert_tasks(std::slice::from_ref(&a)).await.unwrap();
    let c = db
        .record_review_failover(run_id, "plan:p1", 2, 3)
        .await
        .unwrap();
    assert_eq!(
        (c.per_review_target.get("plan:p1"), c.per_run),
        (Some(&1), 1)
    );
    // Reviewer replacements never count against an author's task.
    assert!(c.per_task.is_empty());
    db.record_review_failover(run_id, "plan:p1", 2, 3)
        .await
        .unwrap();
    // Per-target cap.
    assert!(matches!(
        db.record_review_failover(run_id, "plan:p1", 2, 3).await,
        Err(StoreError::CapacityExceeded(_))
    ));
    db.record_review_failover(run_id, "change:t@abc", 2, 3)
        .await
        .unwrap();
    // Per-run cap: nothing counted on refusal.
    assert!(matches!(
        db.record_review_failover(run_id, "change:t@def", 2, 3)
            .await,
        Err(StoreError::CapacityExceeded(_))
    ));
    let c = db.failover_counters(run_id).await.unwrap();
    assert_eq!(c.per_run, 3);
    assert_eq!(c.per_review_target.get("change:t@abc"), Some(&1));
    assert!(!c.per_review_target.contains_key("change:t@def"));
}

#[tokio::test]
async fn lead_ack_is_durable_and_fenced_by_generation() {
    let dir = tempfile::tempdir().unwrap();
    let r = run(RunId::new());
    let (w1, w2) = (
        rookery_core::ids::WorkerId::new(),
        rookery_core::ids::WorkerId::new(),
    );
    {
        let db = SqliteStore::open(dir.path()).await.unwrap();
        db.insert_run(&r).await.unwrap();
        // A stale generation is refused.
        assert!(matches!(
            db.record_lead_ack(r.id, w1, 1).await,
            Err(StoreError::Conflict(_))
        ));
        db.bump_coordinator_generation(r.id, 0).await.unwrap();
        db.record_lead_ack(r.id, w1, 1).await.unwrap();
        db.bump_coordinator_generation(r.id, 1).await.unwrap();
        assert!(matches!(
            db.record_lead_ack(r.id, w2, 1).await,
            Err(StoreError::Conflict(_))
        ));
    }
    // Survives a reopen; the ack names the generation it was given at.
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let stored = db.get_run(r.id).await.unwrap();
    assert_eq!(stored.coordinator_generation, 2);
    assert_eq!(
        stored.lead_ack,
        Some(rookery_core::domain::run::LeadAck {
            worker: w1,
            generation: 1
        })
    );
}

#[tokio::test]
async fn settle_attempt_once_consumes_observed_releases_rest_and_survives_reopen() {
    use rookery_core::budget::{plan_settlement, UsageVector, SETTLEMENT_EVENT};
    use rookery_core::domain::{Money, ReservationState};

    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let budget = BudgetLimits {
        max_workers: 2,
        max_spend_usd_micros: 10_000,
        inference_pools: Default::default(),
    };
    let request = |kind| ReservationRequest {
        price: None,
        run_id: run,
        task_id: None,
        route: None,
        kind,
    };
    let slot = db
        .reserve(&request(ReservationKind::WorkerSlot), &budget, at(1))
        .await
        .unwrap();
    let spend = db
        .reserve(
            &request(ReservationKind::Spend {
                amount: Money::usd_micros(2_000),
            }),
            &budget,
            at(1),
        )
        .await
        .unwrap();
    let observed = UsageVector {
        cost_usd_micros: Some(700),
        ..Default::default()
    };
    let plan = plan_settlement(&[slot.clone(), spend.clone()], &observed);
    let key = UsageKey {
        attempt: AttemptId::new(),
        provider_event: SETTLEMENT_EVENT.into(),
    };
    assert!(db
        .settle_attempt_once(&key, &plan.steps, None, at(2))
        .await
        .unwrap());
    let rows = db.list_reservations(run, None).await.unwrap();
    let find = |id| rows.iter().find(|r| r.id == id).unwrap();
    assert_eq!(find(slot.id).state, ReservationState::Released);
    assert_eq!(find(spend.id).state, ReservationState::Consumed);
    assert_eq!(
        find(spend.id).kind,
        ReservationKind::Spend {
            amount: Money::usd_micros(700)
        }
    );
    let rest: Vec<_> = rows
        .iter()
        .filter(|r| r.id != slot.id && r.id != spend.id)
        .collect();
    assert_eq!(rest.len(), 1);
    assert_eq!(rest[0].state, ReservationState::Released);
    assert_eq!(
        rest[0].kind,
        ReservationKind::Spend {
            amount: Money::usd_micros(1_300)
        }
    );

    // After a restart the same attempt settles nothing again, even with an
    // estimate to charge.
    drop(db);
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let charged = usage(run);
    assert!(!db
        .settle_attempt_once(&key, &plan.steps, Some(&charged), at(3))
        .await
        .unwrap());
    assert_eq!(db.list_reservations(run, None).await.unwrap().len(), 3);
    assert!(db.list_usage(run).await.unwrap().is_empty());
}

#[tokio::test]
async fn settlement_writes_the_estimate_only_when_a_spend_hold_moves() {
    use rookery_core::budget::{SettlementStep, SETTLEMENT_EVENT};
    use rookery_core::domain::{Money, Provenance};

    let dir = tempfile::tempdir().unwrap();
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let run = RunId::new();
    let budget = BudgetLimits {
        max_workers: 2,
        max_spend_usd_micros: 10_000,
        inference_pools: Default::default(),
    };
    let spend = db
        .reserve(
            &ReservationRequest {
                price: None,
                run_id: run,
                task_id: None,
                route: None,
                kind: ReservationKind::Spend {
                    amount: Money::usd_micros(2_000),
                },
            },
            &budget,
            at(1),
        )
        .await
        .unwrap();
    // Something else released the hold first.
    db.settle_reservation(
        spend.id,
        rookery_core::domain::ReservationState::Released,
        at(2),
    )
    .await
    .unwrap();
    let mut estimate = usage(run);
    estimate.spend = Some((Money::usd_micros(2_000), Provenance::Estimated));
    let key = UsageKey {
        attempt: AttemptId::new(),
        provider_event: SETTLEMENT_EVENT.into(),
    };
    let steps = [SettlementStep {
        reservation: spend.id,
        consumed: Some(spend.kind.clone()),
        released: None,
    }];
    assert!(db
        .settle_attempt_once(&key, &steps, Some(&estimate), at(3))
        .await
        .unwrap());
    assert!(
        db.list_usage(run).await.unwrap().is_empty(),
        "no spend moved, so nothing is charged"
    );
}

#[tokio::test]
async fn a_spend_hold_keeps_the_price_it_was_estimated_at_across_reopen() {
    use rookery_core::domain::{catalog::ApiPrice, Currency, Money};

    let dir = tempfile::tempdir().unwrap();
    let run = RunId::new();
    let price = ApiPrice {
        currency: Currency::usd(),
        input_micros_per_mtok: 1_000_000,
        output_micros_per_mtok: 2_000_000,
        as_of: "2026-12-01".into(),
        provenance: "fixture price".into(),
    };
    let budget = BudgetLimits {
        max_workers: 2,
        max_spend_usd_micros: 10_000,
        inference_pools: Default::default(),
    };
    let id = {
        let db = SqliteStore::open(dir.path()).await.unwrap();
        let hold = db
            .reserve(
                &ReservationRequest {
                    run_id: run,
                    task_id: None,
                    route: None,
                    kind: ReservationKind::Spend {
                        amount: Money::usd_micros(2_048),
                    },
                    price: Some(price.clone()),
                },
                &budget,
                at(1),
            )
            .await
            .unwrap();
        assert_eq!(hold.price.as_ref(), Some(&price));
        hold.id
    };
    let db = SqliteStore::open(dir.path()).await.unwrap();
    let rows = db.list_reservations(run, None).await.unwrap();
    let hold = rows.iter().find(|r| r.id == id).unwrap();
    // Settlement prices the hold at what it was estimated at, even if the
    // configured price changes meanwhile.
    assert_eq!(hold.price, Some(price));
}
