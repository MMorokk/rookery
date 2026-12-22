//! Operator exits from parked recoveries (Task 12; spec 7.6).
//!
//! A recovery parked in `Waiting { Deadline }`, `Waiting { Review }` or
//! `NeedsReview` never moves on by itself. `rookery recovery resume` brings
//! it back after revalidation, at a new fence generation, so a dispatch
//! intent committed before the quarantine is never replayed. Only the
//! operator API reaches this module; agent or peer text never does.

use rookery_core::domain::budget::ReservationState;
use rookery_core::domain::event::EventKind;
use rookery_core::domain::provider::Actor;
use rookery_core::domain::task::{Task, TaskState, WaitReason};
use rookery_core::domain::worker::RoleKind;
use rookery_core::domain::StateMachine;
use rookery_core::ids::{ReservationId, TaskId};
use rookery_core::redact::redact;
use rookery_core::resilience::{RecoveryRecord, RecoveryState, RecoveryWait};
use rookery_core::traits::runtime::{ProcessLiveness, RuntimeManager};
use rookery_core::traits::store::{
    BudgetStore, RunStore, RuntimeRecordStore, TaskStore, WorkerStore,
};

use super::{run_active_for, run_deadline, Driver, RecoveryOutcome};
use crate::error::ServerError;

/// Most minutes an operator may add to a run deadline in total (30 days).
pub const MAX_DEADLINE_EXTENSION_MINUTES: u32 = 30 * 24 * 60;

/// Whether `state` is parked for the operator (no timer moves it on).
pub fn is_parked(state: &RecoveryState) -> bool {
    matches!(
        state,
        RecoveryState::NeedsReview { .. }
            | RecoveryState::Waiting {
                reason: RecoveryWait::Deadline | RecoveryWait::Review,
                ..
            }
    )
}

impl Driver {
    /// `rookery recovery resume` (spec 7.6). Takes `task_id`'s recovery out
    /// of `Waiting { Deadline }`, `Waiting { Review }` or `NeedsReview`
    /// after revalidating it:
    ///
    /// - the run is running (resume it first) and the task is live;
    /// - the deadline, extended by `extend_minutes`, has not passed;
    /// - the current policy still authorizes the task's role (it is
    ///   resolved again, like the caps, cooldowns, local-only data policy
    ///   and failover limits the routing at re-entry applies);
    /// - no worker of the task is live or has a process still running;
    /// - the checkpoint manifest is readable, matches its digest and its
    ///   artifacts exist; without a checkpoint, the old worktree exists and
    ///   is captured again (a refused capture quarantines again).
    ///
    /// Re-entry bumps the fence generation (`begin_recovery`): the stale
    /// dispatch intent of the parked generation is retired (its holds are
    /// released) and never replayed, and the routing runs again from
    /// scratch. A capacity wait is simply re-evaluated now. A parked lead
    /// handover is replaced through [`Driver::replace_lead`].
    pub async fn operator_resume(
        &self,
        task_id: TaskId,
        extend_minutes: Option<u32>,
    ) -> Result<RecoveryOutcome, ServerError> {
        let s = &self.sched;
        let task = s.store.get_task(task_id).await?;
        let Some(rec) = s.store.get_recovery(task_id).await? else {
            return Err(ServerError::conflict(format!(
                "task {task_id} has no recovery to resume"
            )));
        };
        if rec.generation != task.generation || rec.state.is_terminal() {
            return Err(ServerError::conflict(format!(
                "task {task_id} has no open recovery (its last one is finished)"
            )));
        }
        let capacity = matches!(
            rec.state,
            RecoveryState::Waiting {
                reason: RecoveryWait::Capacity,
                ..
            }
        );
        if !is_parked(&rec.state) && !capacity {
            return Err(ServerError::conflict(format!(
                "recovery of task {task_id} is in progress ({:?}); only a parked recovery (deadline, review, needs review) or a capacity wait is resumed by the operator",
                rec.state
            )));
        }
        if task.state.is_terminal() {
            return Err(ServerError::conflict(format!(
                "task {task_id} is {:?}; nothing to resume",
                task.state
            )));
        }
        let run = s.store.get_run(rec.run).await?;
        if run.state.is_terminal() || !run_active_for(&run, &rec) {
            return Err(ServerError::conflict(format!(
                "run {} is {:?}: resume the run first (`rookery resume {}`)",
                run.id, run.state, run.id
            )));
        }
        let run = match extend_minutes.filter(|m| *m > 0) {
            Some(minutes) => {
                let run = s
                    .store
                    .extend_run_deadline(run.id, minutes, MAX_DEADLINE_EXTENSION_MINUTES)
                    .await?;
                self.emit(
                    &rec,
                    format!(
                        "operator extended the deadline of run {} by {minutes} minute(s) (total extension {} minute(s))",
                        run.id, run.deadline_extension_minutes
                    ),
                )
                .await;
                run
            }
            None => run,
        };
        let policy = s.effective_policy_for_run(&run).await?;
        let deadline = run_deadline(&run, &policy);
        if s.clock.now() >= deadline {
            return Err(ServerError::conflict(format!(
                "the run deadline {} has passed; extend it with `--extend-minutes`",
                deadline.to_rfc3339()
            )));
        }
        if capacity {
            return self.resume(task_id).await;
        }
        if rec.role_kind == Some(RoleKind::Coordinator) {
            // A lead's handover is fenced on the coordinator generation.
            self.emit(
                &rec,
                format!(
                    "operator resumes the parked lead handover of task {task_id}: the lead is replaced"
                ),
            )
            .await;
            return self.replace_lead(&run).await;
        }
        self.role_for(&rec, &policy).map_err(|e| {
            ServerError::conflict(format!(
                "the task's role is no longer authorized: {}",
                e.message
            ))
        })?;
        self.verify_no_live_writer(&task).await?;
        let reenter = self.verify_checkpoint(&rec, &task).await?;
        self.retire_stale_intent(&rec).await;

        // The driver continues from Waiting(Quota), like any recovery.
        if task.state != TaskState::Waiting(WaitReason::Quota) {
            self.fenced_task_state(
                task_id,
                rec.generation,
                TaskState::Waiting(WaitReason::Quota),
                "operator resumed the recovery",
            )
            .await?;
        }
        let task = s.store.get_task(task_id).await?;
        let mut next = rec.clone();
        next.state = reenter;
        next.to_route = None;
        next.updated_at = s.clock.now();
        self.emit(
            &rec,
            format!(
                "operator resumed the recovery of task {task_id} from {:?}: re-entering at generation {} (the intent of generation {} is retired)",
                rec.state,
                rec.generation + 1,
                rec.generation
            ),
        )
        .await;
        // Not observed: the bucket's health is left as it is.
        self.begin(&task, next, false).await
    }

    /// No worker that ran `task` (any generation) may still be live: a
    /// resume must never start a second writer.
    async fn verify_no_live_writer(&self, task: &Task) -> Result<(), ServerError> {
        let s = &self.sched;
        let workers: Vec<_> = s
            .store
            .list_workers(task.run_id)
            .await?
            .into_iter()
            .filter(|w| w.task_id == Some(task.id) && w.role_kind != RoleKind::Reviewer)
            .collect();
        {
            let live = s.live_workers.lock().await;
            if let Some(w) = workers.iter().find(|w| live.contains_key(&w.id)) {
                return Err(ServerError::conflict(format!(
                    "worker {} of task {} is still live; stop it before resuming",
                    w.id, task.id
                )));
            }
        }
        let running = s.store.list_running_processes().await?;
        for p in running
            .into_iter()
            .filter(|p| workers.iter().any(|w| w.id == p.worker_id))
        {
            match s.runtime.reconcile(&p.identity).await {
                Ok(ProcessLiveness::Gone) => {
                    let _ = s.store.mark_process_exited(p.id).await;
                }
                other => {
                    return Err(ServerError::conflict(format!(
                        "a process of worker {} could not be confirmed stopped ({other:?}); resuming could start a second writer",
                        p.worker_id
                    )));
                }
            }
        }
        Ok(())
    }

    /// The state to re-enter at: `Checkpointed` with an intact checkpoint
    /// (or with no work to carry), `Draining` to capture the old worktree
    /// again when there is no checkpoint.
    async fn verify_checkpoint(
        &self,
        rec: &RecoveryRecord,
        task: &Task,
    ) -> Result<RecoveryState, ServerError> {
        let s = &self.sched;
        if let Some(digest) = &rec.checkpoint {
            let m = s.load_manifest(rec.run, digest).await.map_err(|e| {
                ServerError::conflict(format!("checkpoint manifest unreadable: {e}"))
            })?;
            if m.digest() != *digest || m.task != rec.task {
                return Err(ServerError::conflict(
                    "checkpoint manifest does not match its digest",
                ));
            }
            let mut artifacts = vec![&m.staged_patch, &m.unstaged_patch];
            artifacts.extend(m.commits.as_ref());
            for a in artifacts {
                if tokio::fs::metadata(&a.path).await.is_err() {
                    return Err(ServerError::conflict(
                        "a checkpoint artifact is missing; the work cannot be restored",
                    ));
                }
            }
            return Ok(RecoveryState::Checkpointed);
        }
        let Some(worker) = task.assigned_worker else {
            return Ok(RecoveryState::Checkpointed);
        };
        let Some(ws) = s.store.get_worker(worker).await?.workspace else {
            return Ok(RecoveryState::Checkpointed);
        };
        let ws = s.store.get_workspace(ws).await?;
        if tokio::fs::metadata(&ws.root).await.is_err() {
            return Err(ServerError::conflict(
                "the task's worktree is missing and no checkpoint exists; its work cannot be carried over",
            ));
        }
        Ok(RecoveryState::Draining)
    }

    /// Release the holds of the parked generation's dispatch intent: it is
    /// retired, never replayed (the new generation commits its own).
    async fn retire_stale_intent(&self, rec: &RecoveryRecord) {
        let s = &self.sched;
        let Ok(held) = s
            .store
            .list_reservations(rec.run, Some(ReservationState::Held))
            .await
        else {
            return;
        };
        let ids: Vec<ReservationId> = held
            .into_iter()
            .filter(|r| r.task_id == Some(rec.task))
            .map(|r| r.id)
            .collect();
        if !ids.is_empty() {
            s.release_reservations(&ids).await;
        }
        let _ = s
            .events
            .emit(
                Some(rec.run),
                Actor::Daemon,
                EventKind::Diagnostic {
                    level: "info".into(),
                    message: redact(&format!(
                        "stale dispatch intent of task {} at generation {} retired",
                        rec.task, rec.generation
                    ))
                    .into_owned(),
                },
            )
            .await;
    }
}
