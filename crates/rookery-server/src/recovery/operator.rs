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

/// What an operator resume does with the parked work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ResumeWork {
    /// Carry it over through the checkpoint (captured again when missing).
    #[default]
    Checkpoint,
    /// `--continue-in-place`: relaunch on the original worktree without
    /// capturing a checkpoint (ADR 0018): the exit for a refused capture
    /// whose content the operator reviewed. Nothing is persisted.
    ContinueInPlace,
    /// `--discard-work`: relaunch fresh from the run's base; the parked
    /// worktree stays on disk, untouched, for the operator.
    DiscardWork,
}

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
    /// `work` picks what happens to the parked work of a quarantined task
    /// recovery ([`ResumeWork`]); both exits still re-enter at a new
    /// generation behind every check above.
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
        work: ResumeWork,
    ) -> Result<OperatorOutcome, ServerError> {
        let s = &self.sched;
        let task = s.store.get_task(task_id).await?;
        let open = s
            .store
            .get_recovery(task_id)
            .await?
            .filter(|r| r.generation == task.generation && !r.state.is_terminal());
        let Some(rec) = open else {
            // A closed merge gate (`Waiting { Review }`) has no recovery
            // record: its exit is a reviewer replacement.
            if task.state == TaskState::PendingReview {
                return self
                    .resume_review_wait(&task)
                    .await
                    .map(OperatorOutcome::Done);
            }
            return Err(ServerError::conflict(format!(
                "task {task_id} has no open recovery to resume"
            )));
        };
        if matches!(
            rec.state,
            RecoveryState::Waiting {
                reason: RecoveryWait::Review,
                ..
            }
        ) {
            return self
                .resume_review_wait(&task)
                .await
                .map(OperatorOutcome::Done);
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
        // A recovery already continuing in place can also park at its deadline
        // (its only route stayed blocked): both exits apply there, as from
        // needs review. Its capacity wait also takes `--discard-work`, so a
        // route that never comes back is not a dead end (final review R1).
        let in_place_exit = rec.in_place.is_some()
            && (is_parked(&rec.state) || (capacity && work == ResumeWork::DiscardWork));
        if work != ResumeWork::Checkpoint
            && ((!matches!(rec.state, RecoveryState::NeedsReview { .. }) && !in_place_exit)
                || rec.role_kind == Some(RoleKind::Coordinator))
        {
            return Err(ServerError::conflict(format!(
                "`--continue-in-place` and `--discard-work` apply only to a quarantined (needs review) task recovery; task {task_id} is {:?}",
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
        // Final review N1: a parked recovery continuing in place has no
        // checkpoint; a plain resume would capture one next to the adopted
        // worktree. Refused before anything changes: the operator picks an
        // exit. (A capacity wait is re-evaluated, still in place.)
        if work == ResumeWork::Checkpoint && rec.in_place.is_some() && !capacity {
            return Err(ServerError::conflict(format!(
                "task {task_id} continues in place on its original worktree: resume with `--continue-in-place` (add `--extend-minutes` if the deadline passed) or `--discard-work`"
            )));
        }
        // Continue-in-place may only use the original route: never one its
        // operator cap forbids (spec 7.8; final review 3).
        if work == ResumeWork::ContinueInPlace {
            if let Some(profile) = s.route_profile(&rec.from_route).await {
                if let Some(reason) = s.cap_block(&profile).await {
                    return Err(ServerError::conflict(format!(
                        "task {task_id} cannot continue in place on route {}: {reason}; raise or lift the cap (or allow unknown usage), or use `--discard-work`",
                        rec.from_route
                    )));
                }
            }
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
        if capacity && work == ResumeWork::Checkpoint {
            return self.resume(task_id).await.map(OperatorOutcome::Done);
        }
        if rec.role_kind == Some(RoleKind::Coordinator) {
            // A lead's handover is fenced on the coordinator generation.
            // The replacement recovers the current lead's task in place, which
            // replaces (closes) this parked record. A parked record of any
            // other task would stay parked and start a replacement on every
            // resume: refused.
            if self.current_lead(&run).await?.task_id != Some(task_id) {
                return Err(ServerError::conflict(format!(
                    "the parked lead record of task {task_id} is not the current lead's; use `rookery recovery replace-lead {} --generation {}`",
                    run.id, run.coordinator_generation
                )));
            }
            self.emit(
                &rec,
                format!(
                    "operator resumes the parked lead handover of task {task_id}: the lead is replaced"
                ),
            )
            .await;
            return Ok(self.spawn_lead_replacement(run));
        }
        // Serialize with the wake driver (final review 4, risk 5): it drives
        // this record under the key `(task, generation)`. Holding the key
        // from the checks to `begin` and re-reading the record under it means
        // a concurrent capacity wake either already moved the record (409) or
        // cannot start until the new generation is fenced in.
        // The key is released when the guard drops, also when the request
        // future is cancelled (a client disconnect).
        let Some(_key) = s.claim_recovering((task_id, rec.generation)) else {
            return Err(ServerError::conflict(format!(
                "the recovery of task {task_id} is being re-evaluated right now; retry"
            )));
        };
        self.reenter_held(rec, task, policy, work).await
    }

    /// The re-entry of [`Driver::operator_resume`], under the record's
    /// `recovering` key.
    async fn reenter_held(
        &self,
        rec: RecoveryRecord,
        task: Task,
        policy: rookery_core::config::EffectivePolicy,
        work: ResumeWork,
    ) -> Result<OperatorOutcome, ServerError> {
        let s = &self.sched;
        let task_id = task.id;
        let current = s.store.get_recovery(task_id).await?;
        let task = s.store.get_task(task_id).await?;
        if current.as_ref() != Some(&rec) || task.generation != rec.generation {
            return Err(ServerError::conflict(format!(
                "the recovery of task {task_id} changed while the resume was checked; look again and retry"
            )));
        }
        self.role_for(&rec, &policy).map_err(|e| {
            ServerError::conflict(format!(
                "the task's role is no longer authorized: {}",
                e.message
            ))
        })?;
        self.verify_no_live_writer(&task).await?;
        let mut next = rec.clone();
        let reenter = match work {
            ResumeWork::Checkpoint => self.verify_checkpoint(&rec, &task).await?,
            ResumeWork::ContinueInPlace => {
                if rec.checkpoint.is_some() {
                    return Err(ServerError::conflict(
                        "a verified checkpoint exists: resume without `--continue-in-place`",
                    ));
                }
                next.in_place = Some(self.original_worktree(&rec, &task).await?);
                RecoveryState::Checkpointed
            }
            ResumeWork::DiscardWork => {
                // The saved checkpoint is deleted only once the re-entry
                // has won its fence (below; final review N2).
                next.checkpoint = None;
                next.handoff_note = None;
                next.in_place = None;
                RecoveryState::Checkpointed
            }
        };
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
        next.state = reenter;
        next.to_route = None;
        next.updated_at = s.clock.now();
        self.emit(
            &rec,
            format!(
                "operator resumed the recovery of task {task_id} from {:?}{}: re-entering at generation {} (the intent of generation {} is retired)",
                rec.state,
                match work {
                    ResumeWork::Checkpoint => "",
                    ResumeWork::ContinueInPlace => " on its original worktree, without a checkpoint",
                    ResumeWork::DiscardWork => " discarding the parked work (fresh from the base)",
                },
                rec.generation + 1,
                rec.generation
            ),
        )
        .await;
        // Not observed: the bucket's health is left as it is.
        let outcome = self.begin(&task, next, false).await?;
        if work == ResumeWork::DiscardWork && !matches!(outcome, RecoveryOutcome::Superseded) {
            s.discard_checkpoint(&rec).await;
        }
        Ok(OperatorOutcome::Done(outcome))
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

    /// The task's original worktree, for `--continue-in-place`: it must still
    /// exist on disk.
    async fn original_worktree(
        &self,
        rec: &RecoveryRecord,
        task: &Task,
    ) -> Result<rookery_core::ids::WorkspaceId, ServerError> {
        let s = &self.sched;
        let ws = match task.assigned_worker {
            Some(w) => s.store.get_worker(w).await?.workspace,
            None => None,
        };
        // After a failed in-place launch no worker is assigned: the record
        // still names the worktree (final review N1).
        let ws = ws.or(rec.in_place);
        let Some(ws) = ws else {
            return Err(ServerError::conflict(
                "the task has no worktree to continue in place; use `--discard-work`",
            ));
        };
        let ws = s.store.get_workspace(ws).await?;
        if tokio::fs::metadata(&ws.root).await.is_err() {
            return Err(ServerError::conflict(
                "the task's worktree is missing; use `--discard-work`",
            ));
        }
        Ok(ws.id)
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

/// Operator-requested lead and reviewer replacement (Task 12, carry 2).
/// Fenced exactly like the automatic paths: the coordinator generation
/// compare-and-set, the review gate epoch and the independent-reviewer
/// exclusions.
impl Driver {
    /// `rookery recovery replace-lead RUN --generation G`: replaces the lead
    /// only while the coordinator generation is still `expected` (the one
    /// the operator saw); a stale one is a `Conflict`.
    pub async fn operator_replace_lead(
        &self,
        run_id: rookery_core::ids::RunId,
        expected: u64,
    ) -> Result<OperatorOutcome, ServerError> {
        let mut run = self.sched.store.get_run(run_id).await?;
        if run.coordinator_generation != expected {
            return Err(ServerError::conflict(format!(
                "stale coordinator generation {expected}: the current generation is {}",
                run.coordinator_generation
            )));
        }
        // The store compare-and-set inside the replacement guards a race
        // between this read and the bump.
        run.coordinator_generation = expected;
        // Only a run that coordinates now: a paused or stopping run would
        // fence its lead with nothing to take over until it resumes.
        if !matches!(
            run.state,
            rookery_core::domain::RunState::Running | rookery_core::domain::RunState::Planning
        ) {
            return Err(ServerError::conflict(format!(
                "run {run_id} is {:?}: resume the run first (`rookery resume {run_id}`)",
                run.state
            )));
        }
        Ok(self.spawn_lead_replacement(run))
    }

    /// `rookery recovery replace-reviewer RUN TASK [--commit SHA]`: replaces
    /// the code reviewer of `task_id` at the submitted commit (`commit`,
    /// when given, must be it). The review gate is claimed at a new epoch,
    /// so a concurrent replacement or the old reviewer can no longer
    /// submit; the old reviewer's route, every reviewer of this submission
    /// that failed and a deferred replacement's exclusions are never used,
    /// and the authors stay excluded (independent reviewer).
    pub async fn operator_replace_code_reviewer(
        &self,
        task_id: TaskId,
        commit: Option<rookery_core::ids::CommitSha>,
    ) -> Result<RecoveryOutcome, ServerError> {
        let s = &self.sched;
        let task = s.store.get_task(task_id).await?;
        if task.state != TaskState::PendingReview {
            return Err(ServerError::conflict(format!(
                "task {task_id} is not awaiting review ({:?})",
                task.state
            )));
        }
        let run = s.store.get_run(task.run_id).await?;
        if run.state.is_terminal() {
            return Err(ServerError::conflict("the run is finished"));
        }
        let Some((submitted, at)) = s.submitted_commit(task.run_id, task_id).await else {
            return Err(ServerError::conflict(format!(
                "task {task_id} has no submitted commit to review"
            )));
        };
        if let Some(c) = commit.filter(|c| *c != submitted) {
            return Err(ServerError::conflict(format!(
                "commit {c} is not the submitted commit {submitted}; the review stays on it"
            )));
        }
        let exclude = s
            .review_exclusions(task.run_id, task_id, &submitted, at)
            .await;
        let Some(claim) = self.claim_code_review(&task, &submitted, None).await else {
            return Err(ServerError::conflict(format!(
                "another replacement of task {task_id}'s reviewer is in progress"
            )));
        };
        // This replacement supersedes a review the ceiling deferred for the
        // same commit: it is never dispatched again on a later turn end.
        s.drop_deferred_review(task_id, &submitted).await;
        self.emit_run(
            task.run_id,
            &format!(
                "operator replaces the code reviewer of task {task_id} at commit {submitted} (review gate epoch {})",
                claim.epoch
            ),
        )
        .await;
        self.replace_claimed_code_reviewer(task, submitted, claim, None, exclude)
            .await
    }
}

impl Driver {
    /// The operator exit from a closed merge gate: a reviewer replacement
    /// while no reviewer runs and the submitted commit is not reviewed yet.
    async fn resume_review_wait(&self, task: &Task) -> Result<RecoveryOutcome, ServerError> {
        let s = &self.sched;
        if s.has_live_reviewer(task.run_id, task.id).await {
            return Err(ServerError::conflict(format!(
                "a reviewer of task {} is running; nothing to resume",
                task.id
            )));
        }
        if let Some((commit, _)) = s.submitted_commit(task.run_id, task.id).await {
            let reviews = s.store.list_code_reviews(task.id).await?;
            if reviews.iter().any(|r| r.commit == commit) {
                return Err(ServerError::conflict(format!(
                    "commit {commit} of task {} is already reviewed; for unmet criteria use `rookery criteria waive`, `criteria recheck` or `task resume`",
                    task.id
                )));
            }
        }
        self.operator_replace_code_reviewer(task.id, None).await
    }
}

/// What an operator recovery action did.
#[derive(Debug)]
pub enum OperatorOutcome {
    /// Finished with this outcome.
    Done(RecoveryOutcome),
    /// Started in the background (a lead handover waits for the new lead's
    /// acknowledgement); the message says how to follow it.
    Started(String),
}

impl Driver {
    /// Run a lead replacement for `run` (at the coordinator generation it
    /// carries) in the background: the handover waits for the new lead's
    /// acknowledgement, longer than an API call should block. A replacement
    /// that loses the generation compare-and-set reports it as a diagnostic.
    fn spawn_lead_replacement(&self, run: rookery_core::domain::run::Run) -> OperatorOutcome {
        let sched = std::sync::Arc::clone(&self.sched);
        let run_id = run.id;
        let generation = run.coordinator_generation;
        tokio::spawn(async move {
            let driver = sched.recovery_driver();
            match driver.replace_lead(&run).await {
                Ok(outcome) => {
                    driver
                        .emit_run(
                            run_id,
                            &format!("operator lead replacement finished: {outcome:?}"),
                        )
                        .await
                }
                Err(e) => {
                    driver
                        .emit_run(
                            run_id,
                            &format!("operator lead replacement refused: {}", e.message),
                        )
                        .await
                }
            }
        });
        OperatorOutcome::Started(format!(
            "lead replacement of run {run_id} started from coordinator generation {generation}; follow it with `rookery recovery status {run_id}`"
        ))
    }
}
