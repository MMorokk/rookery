//! Resilience state on the generic `records` table (migration 0002): the
//! health registry, the recovery fence, dispatch intents with their counters,
//! usage idempotency and effect intents. Every write goes through `put`, so
//! the `encode()` redaction guard covers every persisted string.
use super::*;
use rookery_core::domain::run::LeadAck;
use rookery_core::ids::AttemptId;
use rookery_core::resilience::{
    AttemptRecord, CooldownRecord, EffectIntent, EffectState, FailoverCounters, FailoverDelta,
    QuotaBucket, RecoveryRecord, RecoveryState, UsageKey,
};
use serde::Deserialize;

/// Per-task counters; the run total is the sum over its tasks.
#[derive(Serialize, Deserialize)]
struct FailoverRow {
    task: TaskId,
    failovers: u32,
    retries: u32,
}

/// Reviewer replacements of one reviewed target (ruling R25).
#[derive(Serialize, Deserialize)]
struct ReviewFailoverRow {
    target: String,
    failovers: u32,
}

/// A run's failover counters: per task, per review target, and their sum.
async fn counters(db: &mut Db, run: RunId) -> StoreResult<FailoverCounters> {
    let mut out = FailoverCounters::default();
    for row in list::<FailoverRow>(db, "failover", Some(run.to_string())).await? {
        if row.failovers > 0 {
            out.per_task.insert(row.task, row.failovers);
            out.per_run += row.failovers;
        }
        if row.retries > 0 {
            out.retries.insert(row.task, row.retries);
        }
    }
    for row in list::<ReviewFailoverRow>(db, "review_failover", Some(run.to_string())).await? {
        if row.failovers > 0 {
            out.per_review_target.insert(row.target, row.failovers);
            out.per_run += row.failovers;
        }
    }
    Ok(out)
}

#[derive(Serialize, Deserialize)]
struct UsageKeyRow {
    attempt: AttemptId,
    provider_event: String,
}

async fn find<T: DeserializeOwned>(
    db: &mut Db,
    kind: &'static str,
    key: impl ToString,
) -> StoreResult<Option<T>> {
    match get(db, kind, key).await {
        Ok(v) => Ok(Some(v)),
        Err(StoreError::NotFound { .. }) => Ok(None),
        Err(e) => Err(e),
    }
}

fn bucket_key(bucket: &QuotaBucket) -> StoreResult<String> {
    serde_json::to_string(bucket).map_err(backend)
}

impl SqliteStore {
    pub(crate) async fn upsert_cooldown_impl(&self, rec: &CooldownRecord) -> StoreResult<()> {
        let key = bucket_key(&rec.bucket)?;
        self.write(async |db| put(db, "cooldown", &key, "", rec, true).await)
            .await
    }

    pub(crate) async fn list_cooldowns_impl(&self) -> StoreResult<Vec<CooldownRecord>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        list(db, "cooldown", None).await
    }

    pub(crate) async fn begin_recovery_impl(
        &self,
        rec: &RecoveryRecord,
        expected_generation: u64,
    ) -> StoreResult<()> {
        self.write(async |db| {
            let mut task: Task = get(db, "task", rec.task).await?;
            ensure(task.generation == expected_generation && task.run_id == rec.run)?;
            task.generation = expected_generation.checked_add(1).ok_or_else(conflict)?;
            let mut stored = rec.clone();
            stored.generation = task.generation;
            put(db, "task", task.id, task.run_id, &task, true).await?;
            put(db, "recovery", task.id, task.run_id, &stored, true).await
        })
        .await
    }

    pub(crate) async fn get_recovery_impl(
        &self,
        task: TaskId,
    ) -> StoreResult<Option<RecoveryRecord>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        find(db, "recovery", task).await
    }

    pub(crate) async fn advance_recovery_impl(
        &self,
        task: TaskId,
        generation: u64,
        from: &RecoveryState,
        to: &RecoveryState,
    ) -> StoreResult<()> {
        self.write(async |db| {
            let mut rec: RecoveryRecord = get(db, "recovery", task).await?;
            ensure(rec.generation == generation && &rec.state == from && from.can_advance_to(to))?;
            rec.state = to.clone();
            put(db, "recovery", task, rec.run, &rec, true).await
        })
        .await
    }

    pub(crate) async fn commit_dispatch_intent_impl(
        &self,
        attempt: &AttemptRecord,
        holds: &[ReservationRequest],
        limits: &BudgetLimits,
        counters_delta: FailoverDelta,
    ) -> StoreResult<AttemptRecord> {
        self.write(async |db| {
            let existing: Option<String> = sqlx::query_scalar(
                "
                SELECT data
                FROM records
                WHERE kind='attempt'
                AND json_extract(data,'$.task')=?
                AND json_extract(data,'$.generation')=?
                ",
            )
            .bind(attempt.task.to_string())
            .bind(i64::try_from(attempt.generation).map_err(|_| conflict())?)
            .fetch_optional(&mut *db)
            .await
            .map_err(backend)?;
            if let Some(existing) = existing {
                return decode(existing);
            }
            let task: Task = get(db, "task", attempt.task).await?;
            ensure(
                counters_delta.task == attempt.task
                    && holds
                        .iter()
                        .all(|h| h.run_id == task.run_id && h.task_id.is_none_or(|t| t == task.id)),
            )?;
            ensure(attempt.generation == task.generation)?;
            reserve_all(db, holds, limits, attempt.intent_committed_at).await?;
            put(db, "attempt", attempt.attempt, task.id, attempt, false).await?;
            if counters_delta.failover || counters_delta.retry {
                let mut row = find::<FailoverRow>(db, "failover", task.id)
                    .await?
                    .unwrap_or(FailoverRow {
                        task: task.id,
                        failovers: 0,
                        retries: 0,
                    });
                row.failovers += u32::from(counters_delta.failover);
                row.retries += u32::from(counters_delta.retry);
                put(db, "failover", task.id, task.run_id, &row, true).await?;
            }
            Ok(attempt.clone())
        })
        .await
    }

    pub(crate) async fn failover_counters_impl(&self, run: RunId) -> StoreResult<FailoverCounters> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        counters(db, run).await
    }

    pub(crate) async fn record_usage_once_impl(
        &self,
        usage: &UsageRecord,
        key: &UsageKey,
    ) -> StoreResult<bool> {
        self.write(async |db| {
            let row_key = format!("{}|{}", key.attempt, key.provider_event);
            if find::<UsageKeyRow>(db, "usage_key", &row_key)
                .await?
                .is_some()
            {
                return Ok(false);
            }
            let row = UsageKeyRow {
                attempt: key.attempt,
                provider_event: key.provider_event.clone(),
            };
            put(db, "usage_key", &row_key, usage.run_id, &row, false).await?;
            put(
                db,
                "usage",
                ReservationId::new(),
                usage.run_id,
                usage,
                false,
            )
            .await?;
            Ok(true)
        })
        .await
    }

    pub(crate) async fn settle_attempt_once_impl(
        &self,
        key: &UsageKey,
        steps: &[SettlementStep],
        estimated: Option<&UsageRecord>,
        at: Timestamp,
    ) -> StoreResult<bool> {
        self.write(async |db| {
            let row_key = format!("{}|{}", key.attempt, key.provider_event);
            if find::<UsageKeyRow>(db, "usage_key", &row_key)
                .await?
                .is_some()
            {
                return Ok(false);
            }
            let mut owner = estimated.map(|u| u.run_id);
            let mut moved_spend = false;
            for step in steps {
                let mut r: Reservation = get(db, "reservation", step.reservation).await?;
                owner.get_or_insert(r.run_id);
                if r.state != ReservationState::Held {
                    continue;
                }
                moved_spend |= matches!(
                    r.kind,
                    rookery_core::domain::budget::ReservationKind::Spend { .. }
                );
                r.updated_at = at;
                match &step.consumed {
                    Some(kind) => {
                        r.kind = kind.clone();
                        r.state = ReservationState::Consumed;
                    }
                    None => r.state = ReservationState::Released,
                }
                put(db, "reservation", r.id, r.run_id, &r, true).await?;
                if let (Some(_), Some(rest)) = (&step.consumed, &step.released) {
                    let remainder = Reservation {
                        id: ReservationId::new(),
                        kind: rest.clone(),
                        state: ReservationState::Released,
                        created_at: at,
                        ..r.clone()
                    };
                    put(
                        db,
                        "reservation",
                        remainder.id,
                        remainder.run_id,
                        &remainder,
                        false,
                    )
                    .await?;
                }
            }
            let Some(owner) = owner else {
                // Nothing to settle and nothing to charge: no row, so a
                // later settlement with holds still runs.
                return Ok(true);
            };
            let row = UsageKeyRow {
                attempt: key.attempt,
                provider_event: key.provider_event.clone(),
            };
            put(db, "usage_key", &row_key, owner, &row, false).await?;
            // The estimate is charged only for spend this settlement moved.
            if let Some(usage) = estimated.filter(|_| moved_spend) {
                put(
                    db,
                    "usage",
                    ReservationId::new(),
                    usage.run_id,
                    usage,
                    false,
                )
                .await?;
            }
            Ok(true)
        })
        .await
    }

    pub(crate) async fn record_effect_intent_impl(
        &self,
        intent: &EffectIntent,
    ) -> StoreResult<EffectIntent> {
        self.write(async |db| {
            if let Some(stored) = find::<EffectIntent>(db, "effect", intent.op).await? {
                ensure(
                    stored.payload_digest == intent.payload_digest && stored.task == intent.task,
                )?;
                return Ok(stored);
            }
            put(db, "effect", intent.op, intent.task, intent, false).await?;
            Ok(intent.clone())
        })
        .await
    }

    pub(crate) async fn set_effect_state_impl(
        &self,
        op: OperationId,
        from: EffectState,
        to: EffectState,
    ) -> StoreResult<()> {
        self.write(async |db| {
            let mut effect: EffectIntent = get(db, "effect", op).await?;
            ensure(effect.state == from)?;
            effect.state = to;
            put(db, "effect", op, effect.task, &effect, true).await
        })
        .await
    }

    pub(crate) async fn list_unresolved_effects_impl(
        &self,
        task: TaskId,
    ) -> StoreResult<Vec<EffectIntent>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        Ok(list::<EffectIntent>(db, "effect", Some(task.to_string()))
            .await?
            .into_iter()
            .filter(|e| matches!(e.state, EffectState::Dispatched | EffectState::Unknown))
            .collect())
    }

    pub(crate) async fn put_recovery_step_impl(
        &self,
        rec: &RecoveryRecord,
        from: &RecoveryState,
    ) -> StoreResult<()> {
        self.write(async |db| {
            let stored: RecoveryRecord = get(db, "recovery", rec.task).await?;
            ensure(
                stored.generation == rec.generation
                    && stored.run == rec.run
                    && &stored.state == from
                    && from.can_advance_to(&rec.state),
            )?;
            put(db, "recovery", rec.task, rec.run, rec, true).await
        })
        .await
    }

    pub(crate) async fn attempt_for_impl(
        &self,
        task: TaskId,
        generation: u64,
    ) -> StoreResult<Option<AttemptRecord>> {
        let mut guard = self.db.lock().await;
        let db: &mut Db = &mut guard;
        let row: Option<String> = sqlx::query_scalar(
            "
            SELECT data
            FROM records
            WHERE kind='attempt'
            AND json_extract(data,'$.task')=?
            AND json_extract(data,'$.generation')=?
            ",
        )
        .bind(task.to_string())
        .bind(i64::try_from(generation).map_err(|_| conflict())?)
        .fetch_optional(&mut *db)
        .await
        .map_err(backend)?;
        row.map(decode).transpose()
    }

    pub(crate) async fn mark_attempt_launched_impl(&self, attempt: AttemptId) -> StoreResult<()> {
        self.write(async |db| {
            let mut rec: AttemptRecord = get(db, "attempt", attempt).await?;
            if rec.launched {
                return Ok(());
            }
            rec.launched = true;
            put(db, "attempt", attempt, rec.task, &rec, true).await
        })
        .await
    }

    pub(crate) async fn bump_coordinator_generation_impl(
        &self,
        run: RunId,
        expected: u64,
    ) -> StoreResult<Run> {
        self.write(async |db| {
            let mut row: Run = get(db, "run", run).await?;
            ensure(row.coordinator_generation == expected)?;
            row.coordinator_generation = expected.checked_add(1).ok_or_else(conflict)?;
            put(db, "run", run, &row.project, &row, true).await?;
            Ok(row)
        })
        .await
    }

    pub(crate) async fn extend_run_deadline_impl(
        &self,
        run: RunId,
        minutes: u32,
        max_total: u32,
    ) -> StoreResult<Run> {
        self.write(async |db| {
            let mut row: Run = get(db, "run", run).await?;
            row.deadline_extension_minutes = row
                .deadline_extension_minutes
                .saturating_add(minutes)
                .min(max_total);
            put(db, "run", run, &row.project, &row, true).await?;
            Ok(row)
        })
        .await
    }

    pub(crate) async fn record_lead_ack_impl(
        &self,
        run: RunId,
        worker: WorkerId,
        generation: u64,
    ) -> StoreResult<Run> {
        self.write(async |db| {
            let mut row: Run = get(db, "run", run).await?;
            ensure(row.coordinator_generation == generation)?;
            row.lead_ack = Some(LeadAck { worker, generation });
            put(db, "run", run, &row.project, &row, true).await?;
            Ok(row)
        })
        .await
    }

    pub(crate) async fn record_review_failover_impl(
        &self,
        run: RunId,
        target: &str,
        max_per_target: u32,
        max_per_run: u32,
    ) -> StoreResult<FailoverCounters> {
        self.write(async |db| {
            let before = counters(db, run).await?;
            let mut row = find::<ReviewFailoverRow>(db, "review_failover", target)
                .await?
                .unwrap_or(ReviewFailoverRow {
                    target: target.to_owned(),
                    failovers: 0,
                });
            if row.failovers >= max_per_target || before.per_run >= max_per_run {
                return Err(StoreError::CapacityExceeded(format!(
                    "failover cap reached (review target {}/{max_per_target}, run {}/{max_per_run})",
                    row.failovers, before.per_run
                )));
            }
            row.failovers += 1;
            put(db, "review_failover", target, run, &row, true).await?;
            counters(db, run).await
        })
        .await
    }
}
