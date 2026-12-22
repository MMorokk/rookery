//! SQLite repositories. A single connection serializes transactions, including
//! reads that decide whether a write is legal. The file lock excludes other daemons.
use async_trait::async_trait;
use rookery_core::budget::SettlementStep;
use rookery_core::digest::ContentDigest;
use rookery_core::domain::approval::{Approval, ApprovalState};
use rookery_core::domain::budget::{BudgetLimits, Reservation, ReservationState, UsageRecord};
use rookery_core::domain::catalog::RouteDecision;
use rookery_core::domain::event::{Event, NewEvent};
use rookery_core::domain::message::{KnowledgeEntry, Message, MessageState, NewMessage};
use rookery_core::domain::plan::{Plan, PlanRevision, PlanState};
use rookery_core::domain::profile::Profile;
use rookery_core::domain::provider::Actor;
use rookery_core::domain::review::{
    Answer, ClarificationQuestion, CodeReview, Decision, FindingDisposition, ReviewFinding,
};
use rookery_core::domain::run::{Run, RunState};
use rookery_core::domain::security::{ScopeState, SecurityScope};
use rookery_core::domain::task::{Task, TaskState};
use rookery_core::domain::worker::{Worker, WorkerState};
use rookery_core::ids::OperationId;
use rookery_core::ids::{
    ApprovalId, FindingId, MessageId, PlanId, ProcessId, ProfileName, ProjectId, QuestionId,
    ReservationId, RevisionNumber, RunId, ScopeId, TaskId, WorkerId, WorkspaceId,
};
use rookery_core::resilience::{
    AttemptRecord, CooldownRecord, EffectIntent, EffectState, FailoverCounters, FailoverDelta,
    RecoveryRecord, RecoveryState, UsageKey,
};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::runtime::Workspace;
use rookery_core::{
    domain::{approval::ApprovalSubject, event::EventKind, StateMachine},
    traits::store::*,
};
use rookery_core::{
    domain::{Currency, ReservationKind},
    routing::QuotaWindow,
};
use serde::{de::DeserializeOwned, Serialize};
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode},
    Connection, SqliteConnection,
};
use std::{fs::File, path::Path};
use tokio::sync::Mutex;
mod resilience;
pub struct SqliteStore {
    db: Mutex<SqliteConnection>,
    _lock: File,
}
fn backend(_: impl std::fmt::Display) -> StoreError {
    StoreError::Backend("SQLite or record encoding failure".into())
}
fn db_error(e: sqlx::Error) -> StoreError {
    if e.as_database_error()
        .is_some_and(|d| d.is_unique_violation())
    {
        conflict()
    } else {
        backend(e)
    }
}
fn conflict() -> StoreError {
    StoreError::Conflict("duplicate key or stale record".into())
}
fn ensure(ok: bool) -> StoreResult<()> {
    if ok {
        Ok(())
    } else {
        Err(conflict())
    }
}
fn encode(v: impl Serialize) -> StoreResult<String> {
    // Reject rather than mutate caller-supplied content: changing it could
    // invalidate plan digests or conflate distinct idempotency requests.
    fn check(value: &serde_json::Value) -> bool {
        match value {
            serde_json::Value::String(s) => rookery_core::redact::redact(s) == s.as_str(),
            serde_json::Value::Array(a) => a.iter().all(check),
            serde_json::Value::Object(o) => o.values().all(check),
            _ => true,
        }
    }
    let value = serde_json::to_value(v).map_err(backend)?;
    if !check(&value) {
        return Err(StoreError::Invalid("unredacted record".into()));
    }
    serde_json::to_string(&value).map_err(backend)
}
fn decode<T: DeserializeOwned>(s: String) -> StoreResult<T> {
    serde_json::from_str(&s).map_err(backend)
}
type Db = SqliteConnection;
async fn reserve_all(
    db: &mut Db,
    requests: &[ReservationRequest],
    limits: &BudgetLimits,
    at: Timestamp,
) -> StoreResult<Vec<Reservation>> {
    let mut held = sqlx::query_scalar(
        "
            SELECT data
            FROM records
            WHERE kind='reservation'
            AND json_extract(data,'$.state')='held'
            ",
    )
    .fetch_all(&mut *db)
    .await
    .map_err(backend)?
    .into_iter()
    .map(decode)
    .collect::<StoreResult<Vec<_>>>()?;
    let start = held.len();
    for request in requests {
        limits
            .admits(&held, request.run_id, &request.kind)
            .map_err(StoreError::CapacityExceeded)?;
        let r = Reservation {
            price: request.price.clone(),
            id: ReservationId::new(),
            run_id: request.run_id,
            task_id: request.task_id,
            route: request.route.clone(),
            kind: request.kind.clone(),
            state: ReservationState::Held,
            created_at: at,
            updated_at: at,
        };
        put(db, "reservation", r.id, r.run_id, &r, false).await?;
        held.push(r);
    }
    Ok(held.split_off(start))
}

// Account for changes between route selection and dispatch. A consumed estimate
// remains a conservative floor until the scheduler reconciles the run.
async fn dispatch_limits(
    db: &mut Db,
    decision: &RouteDecision,
    requests: &[ReservationRequest],
    limits: &BudgetLimits,
    quota: Option<&QuotaWindow>,
    at: Timestamp,
) -> StoreResult<BudgetLimits> {
    let mut current = limits.clone();
    let mut demand = 0u128;
    let mut metered = false;
    for request in requests {
        match &request.kind {
            ReservationKind::Quota { unit, units } => {
                let window = quota.ok_or_else(conflict)?;
                ensure(
                    window
                        .routes
                        .contains(decision.selected.as_ref().ok_or_else(conflict)?)
                        && window.status.unit == *unit
                        && window.status.reported_at <= at
                        && window.status.resets_at.is_none_or(|reset| reset > at)
                        && *units > 0,
                )?;
                demand += u128::from(*units);
            }
            ReservationKind::Spend { .. } => metered = true,
            _ => {}
        }
    }
    if demand == 0 && !metered {
        return Ok(current);
    }
    let mut consumed = 0u128;
    for r in list::<Reservation>(db, "reservation", None).await? {
        match r.kind {
            ReservationKind::Spend { amount }
                if r.run_id == decision.run_id && r.state == ReservationState::Consumed =>
            {
                consumed += u128::from(amount.micros)
            }
            ReservationKind::Quota { unit, units } if demand > 0 => {
                let w = quota.ok_or_else(conflict)?;
                if unit == w.status.unit
                    && r.route.as_ref().is_some_and(|id| w.routes.contains(id))
                    && (r.state == ReservationState::Held
                        || r.state == ReservationState::Consumed
                            && r.updated_at >= w.status.reported_at)
                {
                    demand += u128::from(units)
                }
            }
            _ => {}
        }
    }
    if quota
        .and_then(|w| w.status.remaining)
        .is_some_and(|n| demand > u128::from(n))
    {
        return Err(StoreError::CapacityExceeded(
            "subscription quota exhausted".into(),
        ));
    }
    if metered {
        let mut recorded = 0u128;
        for u in list::<UsageRecord>(db, "usage", Some(decision.run_id.to_string())).await? {
            if let Some((money, _)) = u.spend {
                ensure(money.currency == Currency::usd())?;
                recorded += u128::from(money.micros)
            }
        }
        let used = u64::try_from(recorded.max(consumed)).map_err(|_| conflict())?;
        current.max_spend_usd_micros = current
            .max_spend_usd_micros
            .checked_sub(used)
            .ok_or_else(|| StoreError::CapacityExceeded("run spend exceeds ceiling".into()))?;
    }
    Ok(current)
}
impl SqliteStore {
    /// Reserve against the full run ceiling, before subtracting settled spend.
    /// Subscription proposals with a quota hold must supply the router's window.
    /// Atomically record a selected route and reserve the dispatch resources.
    pub async fn reserve_route(
        &self,
        decision: &RouteDecision,
        requests: &[ReservationRequest],
        limits: &BudgetLimits,
        quota: Option<&QuotaWindow>,
        at: Timestamp,
    ) -> StoreResult<Vec<Reservation>> {
        ensure(
            decision.selected.is_some()
                && !requests.is_empty()
                && requests.iter().all(|r| {
                    r.run_id == decision.run_id
                        && r.task_id == Some(decision.task_id)
                        && r.route == decision.selected
                }),
        )?;
        self.write(async |db| {
            let current = dispatch_limits(db, decision, requests, limits, quota, at).await?;
            let holds = reserve_all(db, requests, &current, at).await?;
            put(
                db,
                "route",
                ReservationId::new(),
                decision.task_id,
                decision,
                false,
            )
            .await?;
            Ok(holds)
        })
        .await
    }
    /// Hold a complete dispatch bundle or roll back every hold in the bundle.
    pub async fn reserve_all(
        &self,
        requests: &[ReservationRequest],
        limits: &BudgetLimits,
        at: Timestamp,
    ) -> StoreResult<Vec<Reservation>> {
        self.write(async |db| reserve_all(db, requests, limits, at).await)
            .await
    }

    async fn write<T>(&self, op: impl AsyncFnOnce(&mut Db) -> StoreResult<T>) -> StoreResult<T> {
        let mut guard = self.db.lock().await;
        let mut tx = guard.begin().await.map_err(backend)?;
        let value = op(&mut tx).await?;
        tx.commit().await.map_err(backend)?;
        Ok(value)
    }
    pub async fn open(dir: &Path) -> StoreResult<Self> {
        tokio::fs::create_dir_all(dir).await.map_err(backend)?;
        let lock = File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(dir.join("daemon.lock"))
            .map_err(backend)?;
        lock.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => StoreError::Locked("daemon.lock".into()),
            other => backend(other),
        })?;
        let path = dir.join("rookery.sqlite3");
        let existing = path.exists();
        let mut db = SqliteConnection::connect_with(
            &SqliteConnectOptions::new()
                .filename(&path)
                .create_if_missing(true)
                .journal_mode(SqliteJournalMode::Wal),
        )
        .await
        .map_err(backend)?;
        let migrations = sqlx::migrate!("../../migrations");
        if existing {
            let known: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM sqlite_master WHERE name='_sqlx_migrations'",
            )
            .fetch_one(&mut db)
            .await
            .map_err(backend)?;
            let version: i64 = if known == 0 {
                0
            } else {
                sqlx::query_scalar("SELECT coalesce(max(version),0) FROM _sqlx_migrations")
                    .fetch_one(&mut db)
                    .await
                    .map_err(backend)?
            };
            if migrations.iter().any(|m| m.version > version) {
                backup(
                    &mut db,
                    &dir.join(format!("before-migration-{version}.sqlite3")),
                )
                .await?;
            }
        }
        migrations.run(&mut db).await.map_err(backend)?;
        Ok(Self {
            db: Mutex::new(db),
            _lock: lock,
        })
    }
}
async fn backup(db: &mut Db, dest: &Path) -> StoreResult<()> {
    ensure(!dest.exists())?;
    sqlx::query("VACUUM INTO ?")
        .bind(
            dest.to_str()
                .ok_or_else(|| StoreError::Invalid("backup path".into()))?,
        )
        .execute(db)
        .await
        .map_err(backend)?;
    Ok(())
}
async fn get<T: DeserializeOwned>(
    db: &mut Db,
    kind: &'static str,
    key: impl ToString,
) -> StoreResult<T> {
    let key = key.to_string();
    decode(
        sqlx::query_scalar("SELECT data FROM records WHERE kind=? AND key=?")
            .bind(kind)
            .bind(&key)
            .fetch_optional(db)
            .await
            .map_err(backend)?
            .ok_or(StoreError::NotFound {
                entity: kind,
                id: key,
            })?,
    )
}
async fn list<T: DeserializeOwned>(
    db: &mut Db,
    kind: &str,
    owner: Option<String>,
) -> StoreResult<Vec<T>> {
    let rows = if let Some(owner) = owner {
        sqlx::query_scalar("SELECT data FROM records WHERE kind=? AND owner=? ORDER BY ordinal")
            .bind(kind)
            .bind(owner)
            .fetch_all(db)
            .await
    } else {
        sqlx::query_scalar("SELECT data FROM records WHERE kind=? ORDER BY ordinal")
            .bind(kind)
            .fetch_all(db)
            .await
    };
    rows.map_err(backend)?.into_iter().map(decode).collect()
}
async fn put(
    db: &mut Db,
    kind: &str,
    key: impl ToString,
    owner: impl ToString,
    value: impl Serialize,
    replace: bool,
) -> StoreResult<()> {
    sqlx::query(
        "
            INSERT INTO records(kind,key,owner,data) VALUES(?,?,?,?) ON CONFLICT(kind,key) DO UPDATE
            SET data=excluded.data
            WHERE ?
            RETURNING ordinal
            ",
    )
    .bind(kind)
    .bind(key.to_string())
    .bind(owner.to_string())
    .bind(encode(value)?)
    .bind(replace)
    .fetch_optional(db)
    .await
    .map_err(db_error)?
    .ok_or_else(conflict)?;
    Ok(())
}
async fn task_event(db: &mut Db, task: &Task, from: TaskState) -> StoreResult<()> {
    append(
        db,
        &NewEvent {
            run_id: Some(task.run_id),
            at: task.updated_at,
            actor: Actor::Daemon,
            kind: EventKind::TaskStateChanged {
                task_id: task.id,
                from,
                to: task.state,
                reason: None,
            },
        },
    )
    .await?;
    Ok(())
}
async fn active(db: &mut Db, name: &ProfileName) -> StoreResult<bool> {
    for w in list::<Worker>(db, "worker", None).await? {
        if &w.profile == name && !get::<Run>(db, "run", w.run_id).await?.state.is_terminal() {
            return Ok(true);
        }
    }
    Ok(false)
}
async fn invalidate(
    db: &mut Db,
    at: Timestamp,
    predicate: impl Fn(&ApprovalSubject) -> bool,
) -> StoreResult<u64> {
    let mut n = 0;
    for mut a in list::<Approval>(db, "approval", None).await? {
        if matches!(a.state, ApprovalState::Pending | ApprovalState::Granted)
            && predicate(&a.subject)
        {
            a.state = ApprovalState::Stale;
            a.resolved_at = Some(at);
            a.resolved_by = Some(Actor::Daemon);
            put(db, "approval", a.id, "", &a, true).await?;
            n += 1;
        }
    }
    Ok(n)
}
fn event(sequence: i64, e: NewEvent) -> Event {
    Event {
        sequence: sequence as u64,
        run_id: e.run_id,
        at: e.at,
        actor: e.actor,
        kind: e.kind,
    }
}
async fn append(db: &mut Db, e: &NewEvent) -> StoreResult<Event> {
    let seq = sqlx::query("INSERT INTO events(run,data) VALUES(?,?)")
        .bind(e.run_id.map(|x| x.to_string()))
        .bind(encode(e)?)
        .execute(db)
        .await
        .map_err(backend)?
        .last_insert_rowid();
    Ok(event(seq, e.clone()))
}
async fn next(db: &mut Db, recipient: WorkerId) -> StoreResult<u64> {
    let seq: i64 = sqlx::query_scalar(
        "
            SELECT coalesce(max(json_extract(data,'$.sequence')),0)
            FROM records
            WHERE kind='message'
            AND json_extract(data,'$.recipient')=?
            ",
    )
    .bind(recipient.to_string())
    .fetch_one(db)
    .await
    .map_err(backend)?;
    Ok(seq as u64 + 1)
}
async fn change(
    db: &mut Db,
    mut m: Message,
    to: MessageState,
    at: Timestamp,
) -> StoreResult<Message> {
    use MessageState::*;
    let state = m.state.transition(to)?;
    match to {
        Pending => m = m.requeued(next(db, m.recipient).await?)?,
        Delivered => {
            m.attempts = m.attempts.checked_add(1).ok_or_else(conflict)?;
            m.delivered_at = Some(at);
        }
        Acked => m.acked_at = Some(at),
        Failed => {}
    }
    m.state = state;
    put(db, "message", m.id, m.run_id, &m, true).await?;
    append(
        db,
        &NewEvent {
            run_id: Some(m.run_id),
            at,
            actor: Actor::Daemon,
            kind: EventKind::MessageStateChanged {
                message_id: m.id,
                to,
            },
        },
    )
    .await?;
    Ok(m)
}
#[async_trait]
impl RunStore for SqliteStore {
    async fn insert_run(&self, run: &Run) -> StoreResult<()> {
        self.write(async |db| put(db, "run", run.id, run.project.clone(), run, false).await)
            .await
    }
    async fn get_run(&self, id: RunId) -> StoreResult<Run> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "run", id).await
    }
    async fn list_runs(&self, filter: &RunFilter) -> StoreResult<Vec<Run>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows =
            list::<Run>(db, "run", filter.project.as_ref().map(ToString::to_string)).await?;
        rows.retain(|r| filter.states.is_empty() || filter.states.contains(&r.state));
        rows.reverse();
        rows.sort_by_key(|r| std::cmp::Reverse(r.created_at));
        rows.truncate(filter.limit.unwrap_or(u32::MAX) as usize);
        Ok(rows)
    }
    async fn transition_run(
        &self,
        id: RunId,
        from: RunState,
        to: RunState,
        at: Timestamp,
    ) -> StoreResult<Run> {
        self.write(async |db| {
            let mut row: Run = get(db, "run", id).await?;
            ensure(row.state == from)?;
            row.state = from.transition(to)?;
            row.updated_at = at;
            put(db, "run", id, &row.project, &row, true).await?;
            Ok(row)
        })
        .await
    }
}
#[async_trait]
impl TaskStore for SqliteStore {
    async fn insert_tasks(&self, tasks: &[Task]) -> StoreResult<()> {
        self.write(async |db| {
            for t in tasks {
                put(db, "task", t.id, t.run_id, t, false).await?;
            }
            Ok(())
        })
        .await
    }
    async fn get_task(&self, id: TaskId) -> StoreResult<Task> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "task", id).await
    }
    async fn list_tasks(&self, run: RunId) -> StoreResult<Vec<Task>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Task>(db, "task", Some(run.to_string())).await?;
        rows.sort_by_key(|r| r.created_at);
        Ok(rows)
    }
    async fn transition_task(
        &self,
        id: TaskId,
        from: TaskState,
        to: TaskState,
        at: Timestamp,
    ) -> StoreResult<Task> {
        self.write(async |db| {
            let mut row: Task = get(db, "task", id).await?;
            ensure(row.state == from)?;
            row.state = from.transition(to)?;
            row.updated_at = at;
            put(db, "task", id, row.run_id, &row, true).await?;
            task_event(db, &row, from).await?;
            Ok(row)
        })
        .await
    }
    async fn update_task(&self, task: &Task, expected: TaskState) -> StoreResult<()> {
        self.write(async |db| {
            let mut old: Task = get(db, "task", task.id).await?;
            ensure(old.state == expected)?;
            if expected != task.state {
                expected.transition(task.state)?;
            }
            old.state = task.state;
            old.assigned_worker = task.assigned_worker;
            old.route = task.route.clone();
            old.attempts = task.attempts;
            old.escalations = task.escalations;
            old.updated_at = task.updated_at;
            // The criteria ledger (spec 8.2) is part of the compare: it
            // changes only through `update_criteria`.
            ensure(&old == task)?;
            if expected != task.state {
                task_event(db, task, expected).await?;
            }
            put(db, "task", old.id, old.run_id, &old, true).await
        })
        .await
    }
    async fn update_criteria(
        &self,
        task: TaskId,
        expected: &[rookery_core::domain::criteria::Criterion],
        criteria: &[rookery_core::domain::criteria::Criterion],
        at: Timestamp,
    ) -> StoreResult<Task> {
        self.write(async |db| {
            let mut row: Task = get(db, "task", task).await?;
            ensure(row.criteria.as_slice() == expected)?;
            row.criteria = criteria.to_vec();
            row.updated_at = at;
            put(db, "task", row.id, row.run_id, &row, true).await?;
            Ok(row)
        })
        .await
    }
    async fn insert_code_review(&self, review: &CodeReview) -> StoreResult<()> {
        self.write(async |db| put(db, "review", TaskId::new(), review.task_id, review, false).await)
            .await
    }
    async fn list_code_reviews(&self, task: TaskId) -> StoreResult<Vec<CodeReview>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<CodeReview>(db, "review", Some(task.to_string())).await?;
        rows.sort_by_key(|r| r.reviewed_at);
        Ok(rows)
    }
}
#[async_trait]
impl WorkerStore for SqliteStore {
    async fn insert_worker(&self, worker: &Worker) -> StoreResult<()> {
        self.write(async |db| put(db, "worker", worker.id, worker.run_id, worker, false).await)
            .await
    }
    async fn get_worker(&self, id: WorkerId) -> StoreResult<Worker> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "worker", id).await
    }
    async fn list_workers(&self, run: RunId) -> StoreResult<Vec<Worker>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Worker>(db, "worker", Some(run.to_string())).await?;
        rows.sort_by_key(|r| r.created_at);
        Ok(rows)
    }
    async fn update_worker(&self, worker: &Worker, expected: WorkerState) -> StoreResult<()> {
        self.write(async |db| {
            let mut old: Worker = get(db, "worker", worker.id).await?;
            ensure(old.state == expected)?;
            if expected != worker.state {
                expected.transition(worker.state)?;
            }
            old.state = worker.state;
            old.route = worker.route.clone();
            old.task_id = worker.task_id;
            old.session_id = worker.session_id.clone();
            old.workspace = worker.workspace;
            old.process = worker.process;
            old.restarts = worker.restarts;
            old.observed_identity = worker.observed_identity.clone();
            old.last_activity = worker.last_activity;
            old.updated_at = worker.updated_at;
            ensure(&old == worker)?;
            put(db, "worker", old.id, old.run_id, &old, true).await
        })
        .await
    }
}
#[async_trait]
impl MessageStore for SqliteStore {
    async fn enqueue_message(
        &self,
        message: &NewMessage,
        at: Timestamp,
    ) -> StoreResult<(Message, bool)> {
        self.write(async |db| {
            message.validate().map_err(StoreError::Invalid)?;
            let old: Option<String> = sqlx::query_scalar(
                "
            SELECT data
            FROM records
            WHERE kind='message'
            AND owner=?
            AND json_extract(data,'$.sender')=json_extract(?,'$')
            AND json_extract(data,'$.idempotency_key')=?
            ",
            )
            .bind(message.run_id.to_string())
            .bind(encode(&message.sender)?)
            .bind(&message.idempotency_key.0)
            .fetch_optional(&mut *db)
            .await
            .map_err(backend)?;
            if let Some(row) = old {
                let m: Message = decode(row)?;
                ensure(m.matches_request(message))?;
                Ok((m, false))
            } else {
                let m = Message {
                    id: MessageId::new(),
                    run_id: message.run_id,
                    sequence: next(db, message.recipient).await?,
                    sender: message.sender.clone(),
                    recipient: message.recipient,
                    task_id: message.task_id,
                    correlation_id: message.correlation_id,
                    idempotency_key: message.idempotency_key.clone(),
                    kind: message.kind,
                    body: message.body.clone(),
                    state: MessageState::Pending,
                    attempts: 0,
                    created_at: at,
                    delivered_at: None,
                    acked_at: None,
                };
                put(db, "message", m.id, m.run_id, &m, false).await?;
                append(
                    db,
                    &NewEvent {
                        run_id: Some(m.run_id),
                        at,
                        actor: m.sender.clone(),
                        kind: EventKind::MessageQueued {
                            message_id: m.id,
                            sender: m.sender.clone(),
                            recipient: m.recipient,
                        },
                    },
                )
                .await?;
                Ok((m, true))
            }
        })
        .await
    }
    async fn get_message(&self, id: MessageId) -> StoreResult<Message> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "message", id).await
    }
    async fn inbox(
        &self,
        recipient: WorkerId,
        after_sequence: u64,
        limit: u32,
    ) -> StoreResult<Vec<Message>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        sqlx::query_scalar(
            "
            SELECT data
            FROM records
            WHERE kind='message'
            AND json_extract(data,'$.recipient')=?
            AND json_extract(data,'$.sequence')>?
            AND json_extract(data,'$.state') IN ('pending','delivered')
            ORDER BY json_extract(data,'$.sequence')
            LIMIT ?
            ",
        )
        .bind(recipient.to_string())
        .bind(i64::try_from(after_sequence).unwrap_or(i64::MAX))
        .bind(i64::from(limit))
        .fetch_all(db)
        .await
        .map_err(backend)?
        .into_iter()
        .map(decode)
        .collect()
    }
    async fn transition_message(
        &self,
        id: MessageId,
        from: MessageState,
        to: MessageState,
        at: Timestamp,
    ) -> StoreResult<Message> {
        self.write(async |db| {
            let m: Message = get(db, "message", id).await?;
            ensure(m.state == from)?;
            change(db, m, to, at).await
        })
        .await
    }
    async fn ack_message(
        &self,
        id: MessageId,
        recipient: WorkerId,
        at: Timestamp,
    ) -> StoreResult<Message> {
        self.write(async |db| {
            let m: Message = get(db, "message", id).await?;
            ensure(m.recipient == recipient)?;
            if m.state == MessageState::Acked {
                Ok(m)
            } else {
                change(db, m, MessageState::Acked, at).await
            }
        })
        .await
    }
    async fn requeue_unacked(&self, run: RunId, before: Timestamp) -> StoreResult<u64> {
        self.write(async |db| {
            let mut n = 0;
            let mut rows = list::<Message>(db, "message", Some(run.to_string())).await?;
            rows.sort_by_key(|m| m.sequence);
            for m in rows {
                if m.state == MessageState::Delivered && m.delivered_at.is_some_and(|t| t < before)
                {
                    change(db, m, MessageState::Pending, before).await?;
                    n += 1
                }
            }
            Ok(n)
        })
        .await
    }
    async fn readdress_pending(
        &self,
        from: WorkerId,
        to: WorkerId,
    ) -> StoreResult<Vec<rookery_core::ids::MessageId>> {
        self.write(async |db| {
            let rows: Vec<String> = sqlx::query_scalar(
                "
                SELECT data
                FROM records
                WHERE kind='message'
                AND json_extract(data,'$.recipient')=?
                ",
            )
            .bind(from.to_string())
            .fetch_all(&mut *db)
            .await
            .map_err(backend)?;
            let mut moved: Vec<Message> = rows
                .into_iter()
                .map(decode::<Message>)
                .collect::<StoreResult<Vec<_>>>()?;
            moved.retain(|m| m.state == MessageState::Pending);
            moved.sort_by_key(|m| m.sequence);
            let mut ids = Vec::new();
            for mut m in moved {
                m.recipient = to;
                m.sequence = next(db, to).await?;
                put(db, "message", m.id, m.run_id, &m, true).await?;
                ids.push(m.id);
            }
            Ok(ids)
        })
        .await
    }
    async fn list_messages(&self, run: RunId, limit: u32) -> StoreResult<Vec<Message>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Message>(db, "message", Some(run.to_string())).await?;
        rows.sort_by_key(|m| m.created_at);
        rows.truncate(limit as usize);
        Ok(rows)
    }
}
#[async_trait]
impl EventStore for SqliteStore {
    async fn append_event(&self, event: &NewEvent) -> StoreResult<Event> {
        self.write(async |db| append(db, event).await).await
    }
    async fn read_events(
        &self,
        after: u64,
        run: Option<RunId>,
        limit: u32,
    ) -> StoreResult<Vec<Event>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let run = run.map(|r| r.to_string());
        sqlx::query_as::<_, (i64, String)>(
            "
            SELECT sequence,data
            FROM events
            WHERE sequence>?
            AND (? IS NULL OR run=?)
            ORDER BY sequence
            LIMIT ?
            ",
        )
        .bind(i64::try_from(after).unwrap_or(i64::MAX))
        .bind(&run)
        .bind(&run)
        .bind(i64::from(limit))
        .fetch_all(db)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|(seq, s)| Ok(event(seq, decode(s)?)))
        .collect()
    }
}
#[async_trait]
impl PlanStore for SqliteStore {
    async fn insert_plan(&self, plan: &Plan) -> StoreResult<()> {
        self.write(async |db| {
            ensure(plan.current_revision.0 == 0)?;
            put(db, "plan", plan.id, &plan.project, plan, false).await
        })
        .await
    }
    async fn get_plan(&self, id: PlanId) -> StoreResult<Plan> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "plan", id).await
    }
    async fn list_plans(&self, project: &ProjectId) -> StoreResult<Vec<Plan>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Plan>(db, "plan", Some(project.to_string())).await?;
        rows.reverse();
        rows.sort_by_key(|p| std::cmp::Reverse(p.created_at));
        Ok(rows)
    }
    async fn update_plan(&self, plan: &Plan, expected: PlanState) -> StoreResult<()> {
        self.write(async |db| {
            let mut old: Plan = get(db, "plan", plan.id).await?;
            ensure(old.state == expected)?;
            if expected != plan.state {
                expected.transition(plan.state)?;
            }
            old.state = plan.state;
            old.review_rounds = plan.review_rounds;
            old.updated_at = plan.updated_at;
            ensure(&old == plan)?;
            put(db, "plan", old.id, &old.project, &old, true).await
        })
        .await
    }
    async fn append_revision(&self, revision: &PlanRevision) -> StoreResult<()> {
        self.write(async |db| {
            let mut p: Plan = get(db, "plan", revision.plan_id).await?;
            ensure(
                !p.state.is_terminal()
                    && revision.verify_digest()
                    && p.current_revision.0.checked_add(1) == Some(revision.revision.0),
            )?;
            put(
                db,
                "revision",
                encode((p.id, revision.revision))?,
                p.id,
                revision,
                false,
            )
            .await?;
            if matches!(
                p.state,
                PlanState::Ready | PlanState::Approved | PlanState::Executing
            ) {
                p.state = p.state.transition(PlanState::Revised)?;
            }
            p.current_revision = revision.revision;
            p.updated_at = revision.created_at;
            put(db, "plan", p.id, &p.project, &p, true).await?;
            invalidate(db, p.updated_at, |s| match s {
                ApprovalSubject::PlanRevision {
                    plan_id, digest, ..
                } => *plan_id == p.id && digest != &revision.digest,
                _ => false,
            })
            .await?;
            Ok(())
        })
        .await
    }
    async fn get_revision(
        &self,
        plan: PlanId,
        revision: RevisionNumber,
    ) -> StoreResult<PlanRevision> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "revision", encode((plan, revision))?).await
    }
    async fn list_revisions(&self, plan: PlanId) -> StoreResult<Vec<PlanRevision>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        list(db, "revision", Some(plan.to_string())).await
    }
    async fn insert_findings(&self, findings: &[ReviewFinding]) -> StoreResult<()> {
        self.write(async |db| {
            for f in findings {
                put(db, "finding", f.id, f.plan_id, f, false).await?;
            }
            Ok(())
        })
        .await
    }
    async fn update_finding(
        &self,
        id: FindingId,
        disposition: &FindingDisposition,
        response: Option<&str>,
    ) -> StoreResult<ReviewFinding> {
        self.write(async |db| {
            let mut f: ReviewFinding = get(db, "finding", id).await?;
            f.disposition = disposition.clone();
            f.response = response.map(str::to_owned);
            put(db, "finding", id, f.plan_id, &f, true).await?;
            Ok(f)
        })
        .await
    }
    async fn list_findings(
        &self,
        plan: PlanId,
        revision: Option<RevisionNumber>,
    ) -> StoreResult<Vec<ReviewFinding>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<ReviewFinding>(db, "finding", Some(plan.to_string())).await?;
        rows.retain(|f| revision.is_none_or(|r| r == f.revision));
        Ok(rows)
    }
    async fn insert_question(&self, question: &ClarificationQuestion) -> StoreResult<()> {
        self.write(async |db| {
            put(
                db,
                "question",
                question.id,
                question.plan_id,
                question,
                false,
            )
            .await
        })
        .await
    }
    async fn answer_question(
        &self,
        id: QuestionId,
        answer: &Answer,
    ) -> StoreResult<ClarificationQuestion> {
        self.write(async |db| {
            let mut q: ClarificationQuestion = get(db, "question", id).await?;
            ensure(q.answer.is_none())?;
            q.answer = Some(answer.clone());
            put(db, "question", id, q.plan_id, &q, true).await?;
            Ok(q)
        })
        .await
    }
    async fn list_questions(
        &self,
        plan: PlanId,
        unanswered_only: bool,
    ) -> StoreResult<Vec<ClarificationQuestion>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows =
            list::<ClarificationQuestion>(db, "question", Some(plan.to_string())).await?;
        rows.retain(|q| !unanswered_only || q.answer.is_none());
        Ok(rows)
    }
    async fn insert_decision(&self, decision: &Decision) -> StoreResult<()> {
        self.write(async |db| put(db, "decision", decision.id, "", decision, false).await)
            .await
    }
    async fn list_decisions(
        &self,
        run: Option<RunId>,
        plan: Option<PlanId>,
    ) -> StoreResult<Vec<Decision>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Decision>(db, "decision", None).await?;
        rows.retain(|d| {
            run.is_none_or(|r| Some(r) == d.run_id) && plan.is_none_or(|p| Some(p) == d.plan_id)
        });
        Ok(rows)
    }
}
#[async_trait]
impl ApprovalStore for SqliteStore {
    async fn insert_approval(&self, approval: &Approval) -> StoreResult<()> {
        self.write(async |db| {
            ensure(approval.state == ApprovalState::Pending)?;
            put(db, "approval", approval.id, "", approval, false).await
        })
        .await
    }
    async fn get_approval(&self, id: ApprovalId) -> StoreResult<Approval> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "approval", id).await
    }
    async fn resolve_approval(
        &self,
        id: ApprovalId,
        to: ApprovalState,
        by: &Actor,
        reason: Option<&str>,
        at: Timestamp,
    ) -> StoreResult<Approval> {
        self.write(async |db| {
            let mut a: Approval = get(db, "approval", id).await?;
            ensure(!matches!(by, Actor::Worker(_)))?;
            ensure(matches!(
                (a.state, to),
                (
                    ApprovalState::Pending,
                    ApprovalState::Granted | ApprovalState::Denied
                ) | (ApprovalState::Granted, ApprovalState::Revoked)
            ))?;
            a.state = to;
            a.resolved_by = Some(by.clone());
            a.reason = reason.map(str::to_owned);
            a.resolved_at = Some(at);
            put(db, "approval", id, "", &a, true).await?;
            Ok(a)
        })
        .await
    }
    async fn list_approvals(
        &self,
        state: Option<ApprovalState>,
        run: Option<RunId>,
    ) -> StoreResult<Vec<Approval>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Approval>(db, "approval", None).await?;
        rows.retain(|a| {
            state.is_none_or(|s| a.state == s) && run.is_none_or(|r| Some(r) == a.run_id)
        });
        Ok(rows)
    }
    async fn invalidate_plan_approvals(
        &self,
        plan: PlanId,
        current: &ContentDigest,
        at: Timestamp,
    ) -> StoreResult<u64> {
        self.write(async |db| {
            invalidate(db, at, |s| match s {
                ApprovalSubject::PlanRevision {
                    plan_id, digest, ..
                } => *plan_id == plan && digest != current,
                _ => false,
            })
            .await
        })
        .await
    }
    async fn invalidate_scope_approvals(
        &self,
        scope: ScopeId,
        current: &ContentDigest,
        at: Timestamp,
    ) -> StoreResult<u64> {
        self.write(async |db| {
            invalidate(db, at, |s| match s {
                ApprovalSubject::ScopeRevision {
                    scope_id, digest, ..
                } => *scope_id == scope && digest != current,
                _ => false,
            })
            .await
        })
        .await
    }
}
#[async_trait]
impl BudgetStore for SqliteStore {
    async fn reserve(
        &self,
        request: &ReservationRequest,
        limits: &BudgetLimits,
        at: Timestamp,
    ) -> StoreResult<Reservation> {
        self.write(async |db| {
            reserve_all(db, std::slice::from_ref(request), limits, at)
                .await?
                .pop()
                .ok_or_else(conflict)
        })
        .await
    }
    async fn settle_reservation(
        &self,
        id: ReservationId,
        to: ReservationState,
        at: Timestamp,
    ) -> StoreResult<Reservation> {
        self.write(async |db| {
            let mut r: Reservation = get(db, "reservation", id).await?;
            ensure(
                r.state == ReservationState::Held
                    && matches!(to, ReservationState::Consumed | ReservationState::Released),
            )?;
            r.state = to;
            r.updated_at = at;
            put(db, "reservation", id, r.run_id, &r, true).await?;
            Ok(r)
        })
        .await
    }
    async fn list_reservations(
        &self,
        run: RunId,
        state: Option<ReservationState>,
    ) -> StoreResult<Vec<Reservation>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<Reservation>(db, "reservation", Some(run.to_string())).await?;
        rows.retain(|r| state.is_none_or(|s| r.state == s));
        Ok(rows)
    }
    async fn record_usage(&self, usage: &UsageRecord) -> StoreResult<()> {
        self.write(async |db| {
            put(
                db,
                "usage",
                ReservationId::new(),
                usage.run_id,
                usage,
                false,
            )
            .await
        })
        .await
    }
    async fn list_usage(&self, run: RunId) -> StoreResult<Vec<UsageRecord>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        list(db, "usage", Some(run.to_string())).await
    }
    async fn record_route_decision(&self, decision: &RouteDecision) -> StoreResult<()> {
        self.write(async |db| {
            put(
                db,
                "route",
                ReservationId::new(),
                decision.task_id,
                decision,
                false,
            )
            .await
        })
        .await
    }
    async fn list_route_decisions(
        &self,
        run: RunId,
        task: TaskId,
    ) -> StoreResult<Vec<RouteDecision>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<RouteDecision>(db, "route", Some(task.to_string())).await?;
        rows.retain(|r| r.run_id == run);
        rows.sort_by_key(|r| r.decided_at);
        Ok(rows)
    }
}
#[async_trait]
impl ProfileStore for SqliteStore {
    async fn upsert_profile(&self, profile: &Profile) -> StoreResult<()> {
        self.write(async |db| put(db, "profile", &profile.name, "", profile, true).await)
            .await
    }
    async fn get_profile(&self, name: &ProfileName) -> StoreResult<Profile> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "profile", name).await
    }
    async fn list_profiles(&self) -> StoreResult<Vec<Profile>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        list(db, "profile", None).await
    }
    async fn profile_in_active_use(&self, name: &ProfileName) -> StoreResult<bool> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        active(db, name).await
    }
    async fn rename_profile(&self, old: &ProfileName, new: &ProfileName) -> StoreResult<()> {
        self.write(async |db| {
            ensure(!active(db, old).await?)?;
            let mut p: Profile = get(db, "profile", old).await?;
            p.name = new.clone();
            put(db, "profile", new, "", &p, false).await?;
            sqlx::query("DELETE FROM records WHERE kind='profile' AND key=?")
                .bind(old.to_string())
                .execute(db)
                .await
                .map_err(backend)?;
            Ok(())
        })
        .await
    }
    async fn remove_profile(&self, name: &ProfileName) -> StoreResult<()> {
        self.write(async |db| {
            ensure(!active(db, name).await?)?;
            get::<Profile>(db, "profile", name).await?;
            sqlx::query("DELETE FROM records WHERE kind='profile' AND key=?")
                .bind(name.to_string())
                .execute(db)
                .await
                .map_err(backend)?;
            Ok(())
        })
        .await
    }
}
#[async_trait]
impl ScopeStore for SqliteStore {
    async fn insert_scope_revision(&self, scope: &SecurityScope) -> StoreResult<()> {
        self.write(async |db| {
            let rows = list::<SecurityScope>(db, "scope", Some(scope.id.to_string())).await?;
            ensure(
                scope.state == ScopeState::Draft
                    && scope.verify_digest()
                    && scope.revision.0 as usize == rows.len() + 1
                    && rows
                        .last()
                        .is_none_or(|s| s.document.project == scope.document.project),
            )?;
            put(
                db,
                "scope",
                encode((scope.id, scope.revision))?,
                scope.id,
                scope,
                false,
            )
            .await?;
            invalidate(db, scope.created_at, |s| match s {
                ApprovalSubject::ScopeRevision {
                    scope_id,
                    digest,
                    revision,
                } => {
                    *scope_id == scope.id
                        && (*revision != scope.revision || digest != &scope.digest)
                }
                _ => false,
            })
            .await?;
            Ok(())
        })
        .await
    }
    async fn get_scope(
        &self,
        id: ScopeId,
        revision: Option<RevisionNumber>,
    ) -> StoreResult<SecurityScope> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        if let Some(r) = revision {
            get(db, "scope", encode((id, r))?).await
        } else {
            list(db, "scope", Some(id.to_string()))
                .await?
                .pop()
                .ok_or_else(|| StoreError::NotFound {
                    entity: "scope",
                    id: id.to_string(),
                })
        }
    }
    async fn transition_scope(
        &self,
        id: ScopeId,
        revision: RevisionNumber,
        from: ScopeState,
        to: ScopeState,
    ) -> StoreResult<SecurityScope> {
        self.write(async |db| {
            let key = encode((id, revision))?;
            let mut s: SecurityScope = get(db, "scope", &key).await?;
            ensure(s.state == from)?;
            if !matches!(
                (from, to),
                (ScopeState::Draft, ScopeState::Approved)
                    | (ScopeState::Approved, ScopeState::Revoked)
            ) {
                return Err(rookery_core::error::InvalidTransition {
                    entity: "scope",
                    from: format!("{from:?}"),
                    to: format!("{to:?}"),
                }
                .into());
            }
            if to==ScopeState::Approved{
                let latest=list::<SecurityScope>(db,"scope",Some(id.to_string())).await?.pop().ok_or_else(conflict)?;
                ensure(latest.revision==revision && latest.verify_digest())?;
                ensure(list::<Approval>(db,"approval",None).await?.iter().any(|a|{
                 a.resolved_by==Some(Actor::Operator) && a.authorizes(&s.digest) &&
                 a.resolved_at.is_some_and(|t|t>=s.created_at && t<s.document.expires_at) &&
                 matches!(a.subject,ApprovalSubject::ScopeRevision{scope_id,revision:r,..} if scope_id==id && r==revision)
                }))?;
            }
            s.state = to;
            put(db, "scope", key, id, &s, true).await?;
            Ok(s)
        })
        .await
    }
    async fn list_scopes(&self, project: &ProjectId) -> StoreResult<Vec<SecurityScope>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut latest = std::collections::BTreeMap::new();
        for s in list::<SecurityScope>(db, "scope", None).await? {
            if &s.document.project == project {
                latest.insert(s.id, s);
            }
        }
        Ok(latest.into_values().collect())
    }
}
#[async_trait]
impl KnowledgeStore for SqliteStore {
    async fn put_knowledge(&self, entry: &KnowledgeEntry) -> StoreResult<()> {
        self.write(async |db| {
            if entry.key.is_empty()
                || entry.key.len() > 1024
                || entry.value.len() > rookery_core::domain::MAX_KNOWLEDGE_VALUE_BYTES
            {
                return Err(StoreError::Invalid("knowledge size".into()));
            }
            put(
                db,
                "knowledge",
                encode((entry.run_id, &entry.key))?,
                entry.run_id,
                entry,
                true,
            )
            .await
        })
        .await
    }
    async fn get_knowledge(&self, run: RunId, key: &str) -> StoreResult<KnowledgeEntry> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "knowledge", encode((run, key))?).await
    }
}
#[async_trait]
impl RuntimeRecordStore for SqliteStore {
    async fn upsert_cooldown(&self, rec: &CooldownRecord) -> StoreResult<()> {
        self.upsert_cooldown_impl(rec).await
    }
    async fn list_cooldowns(&self) -> StoreResult<Vec<CooldownRecord>> {
        self.list_cooldowns_impl().await
    }
    async fn begin_recovery(
        &self,
        rec: &RecoveryRecord,
        expected_generation: u64,
    ) -> StoreResult<()> {
        self.begin_recovery_impl(rec, expected_generation).await
    }
    async fn get_recovery(&self, task: TaskId) -> StoreResult<Option<RecoveryRecord>> {
        self.get_recovery_impl(task).await
    }
    async fn advance_recovery(
        &self,
        task: TaskId,
        generation: u64,
        from: &RecoveryState,
        to: &RecoveryState,
    ) -> StoreResult<()> {
        self.advance_recovery_impl(task, generation, from, to).await
    }
    async fn commit_dispatch_intent(
        &self,
        attempt: &AttemptRecord,
        holds: &[ReservationRequest],
        limits: &BudgetLimits,
        counters_delta: FailoverDelta,
    ) -> StoreResult<AttemptRecord> {
        self.commit_dispatch_intent_impl(attempt, holds, limits, counters_delta)
            .await
    }
    async fn failover_counters(&self, run: RunId) -> StoreResult<FailoverCounters> {
        self.failover_counters_impl(run).await
    }
    async fn record_usage_once(&self, usage: &UsageRecord, key: &UsageKey) -> StoreResult<bool> {
        self.record_usage_once_impl(usage, key).await
    }
    async fn settle_attempt_once(
        &self,
        key: &UsageKey,
        steps: &[SettlementStep],
        estimated: Option<&UsageRecord>,
        at: Timestamp,
    ) -> StoreResult<bool> {
        self.settle_attempt_once_impl(key, steps, estimated, at)
            .await
    }
    async fn record_effect_intent(&self, intent: &EffectIntent) -> StoreResult<EffectIntent> {
        self.record_effect_intent_impl(intent).await
    }
    async fn set_effect_state(
        &self,
        op: OperationId,
        from: EffectState,
        to: EffectState,
    ) -> StoreResult<()> {
        self.set_effect_state_impl(op, from, to).await
    }
    async fn list_unresolved_effects(&self, task: TaskId) -> StoreResult<Vec<EffectIntent>> {
        self.list_unresolved_effects_impl(task).await
    }
    async fn put_recovery_step(
        &self,
        rec: &RecoveryRecord,
        from: &RecoveryState,
    ) -> StoreResult<()> {
        self.put_recovery_step_impl(rec, from).await
    }
    async fn attempt_for(
        &self,
        task: TaskId,
        generation: u64,
    ) -> StoreResult<Option<AttemptRecord>> {
        self.attempt_for_impl(task, generation).await
    }
    async fn mark_attempt_launched(
        &self,
        attempt: rookery_core::ids::AttemptId,
    ) -> StoreResult<()> {
        self.mark_attempt_launched_impl(attempt).await
    }
    async fn bump_coordinator_generation(&self, run: RunId, expected: u64) -> StoreResult<Run> {
        self.bump_coordinator_generation_impl(run, expected).await
    }
    async fn extend_run_deadline(
        &self,
        run: RunId,
        minutes: u32,
        max_total: u32,
    ) -> StoreResult<Run> {
        self.extend_run_deadline_impl(run, minutes, max_total).await
    }
    async fn record_lead_ack(
        &self,
        run: RunId,
        worker: WorkerId,
        generation: u64,
    ) -> StoreResult<Run> {
        self.record_lead_ack_impl(run, worker, generation).await
    }
    async fn record_review_failover(
        &self,
        run: RunId,
        target: &str,
        max_per_target: u32,
        max_per_run: u32,
    ) -> StoreResult<FailoverCounters> {
        self.record_review_failover_impl(run, target, max_per_target, max_per_run)
            .await
    }
    async fn upsert_workspace(&self, workspace: &Workspace) -> StoreResult<()> {
        self.write(async |db| {
            put(
                db,
                "workspace",
                workspace.id,
                workspace.run_id,
                workspace,
                true,
            )
            .await
        })
        .await
    }
    async fn get_workspace(&self, id: WorkspaceId) -> StoreResult<Workspace> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        get(db, "workspace", id).await
    }
    async fn insert_process(&self, record: &ProcessRecord) -> StoreResult<()> {
        self.write(async |db| {
            ensure(!record.launch_key.is_empty())?;
            put(db, "process", record.id, record.worker_id, record, false).await
        })
        .await
    }
    async fn mark_process_exited(&self, id: ProcessId) -> StoreResult<()> {
        self.write(async |db| {
            let mut p: ProcessRecord = get(db, "process", id).await?;
            p.state = ProcessRecordState::Exited;
            put(db, "process", id, p.worker_id, &p, true).await
        })
        .await
    }
    async fn list_running_processes(&self) -> StoreResult<Vec<ProcessRecord>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let mut rows = list::<ProcessRecord>(db, "process", None).await?;
        rows.retain(|p| p.state == ProcessRecordState::Running);
        Ok(rows)
    }
}
#[async_trait]
impl StoreMaintenance for SqliteStore {
    async fn backup_to(&self, dest: &Path) -> StoreResult<()> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        backup(db, dest).await
    }
}
