//! Scheduler support for the operator surfaces (Task 12): review waits,
//! reviewer exclusions and proxy compatibility for the views. Only the
//! operator API calls these; agent or peer text never reaches them.

use std::collections::BTreeSet;
use std::sync::Arc;

use rookery_core::api::operator::ReviewWaitView;
use rookery_core::domain::criteria;
use rookery_core::domain::event::EventKind;
use rookery_core::domain::provider::Actor;
use rookery_core::domain::provider::HarnessKind;
use rookery_core::domain::review::ReviewVerdict;
use rookery_core::domain::task::{Task, TaskState, WaitReason};
use rookery_core::domain::worker::{RoleKind, WorkerState};
use rookery_core::domain::StateMachine;
use rookery_core::ids::{CommitSha, CriterionId, RouteId, RunId, TaskId, WorkerId};
use rookery_core::redact::redact;
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::store::{
    EventStore, RunStore, RuntimeRecordStore, TaskStore, WorkerStore,
};

use super::Scheduler;
use crate::account_proxy::ProxyCompat;
use crate::error::ServerError;

impl Scheduler {
    /// Account-proxy compatibility of `harness`, as the proxy sees it.
    pub(crate) fn proxy_compat(&self, harness: HarnessKind) -> ProxyCompat {
        self.account_proxy().map_or_else(
            || crate::account_proxy::compat(harness),
            |p| p.compat_of(harness),
        )
    }

    /// Whether a live reviewer of `task` runs in this daemon.
    pub(crate) async fn has_live_reviewer(&self, run_id: RunId, task: TaskId) -> bool {
        let live: Vec<WorkerId> = self.live_workers.lock().await.keys().copied().collect();
        self.store
            .list_workers(run_id)
            .await
            .unwrap_or_default()
            .iter()
            .any(|w| {
                w.role_kind == RoleKind::Reviewer
                    && w.task_id == Some(task)
                    && !w.state.is_terminal()
                    && live.contains(&w.id)
            })
    }

    /// The submitted commit of `task` (by its assigned author) and when.
    pub(crate) async fn submitted_commit(
        &self,
        run_id: RunId,
        task: TaskId,
    ) -> Option<(CommitSha, Timestamp)> {
        let t = self.store.get_task(task).await.ok()?;
        let author = t.assigned_worker?;
        self.latest_submission(run_id, task, author).await.ok()?
    }

    /// Routes a replacement reviewer of `task` at the commit submitted at
    /// `submitted_at` never uses: reviewers of that commit that failed
    /// (derived from durable workers, so it survives a restart) and those a
    /// deferred replacement already excluded. A reviewer that was merely
    /// interrupted (`Exited`) keeps its route.
    pub(crate) async fn review_exclusions(
        &self,
        run_id: RunId,
        task: TaskId,
        commit: &CommitSha,
        submitted_at: Timestamp,
    ) -> BTreeSet<RouteId> {
        let mut exclude: BTreeSet<RouteId> = self
            .store
            .list_workers(run_id)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|w| {
                w.role_kind == RoleKind::Reviewer
                    && w.task_id == Some(task)
                    && w.state == WorkerState::Failed
                    && w.created_at >= submitted_at
            })
            .filter_map(|w| w.route)
            .collect();
        if let Some(d) = self.deferred_reviews.lock().await.get(&task) {
            if &d.commit == commit {
                exclude.extend(d.exclude.iter().cloned());
            }
        }
        exclude
    }

    /// Pending-review tasks of `run_id` whose required review has no live
    /// reviewer and no recorded review of the submitted commit: the merge
    /// gate is closed until a reviewer is dispatched (`Waiting { Review }`,
    /// or deferred for capacity).
    pub(crate) async fn review_waits(&self, run_id: RunId) -> Vec<ReviewWaitView> {
        let mut out = Vec::new();
        for t in self.store.list_tasks(run_id).await.unwrap_or_default() {
            if t.state != TaskState::PendingReview {
                continue;
            }
            // Waits on a review when one is required or was dispatched.
            let dispatched = self.review_gates.lock().await.contains_key(&t.id);
            if !Self::review_required(&t) && !dispatched {
                continue;
            }
            if self.has_live_reviewer(run_id, t.id).await {
                continue;
            }
            let submitted = self.submitted_commit(run_id, t.id).await;
            let commit = submitted.as_ref().map(|(c, _)| c.clone());
            let reviews = self.store.list_code_reviews(t.id).await.unwrap_or_default();
            let reviewed = commit
                .as_ref()
                .is_some_and(|c| reviews.iter().any(|r| &r.commit == c));
            let reason = if reviewed {
                // Approved, but a criterion is still not met (R36).
                let unmet = rookery_core::domain::criteria::unmet(&t.criteria);
                if unmet.is_empty() {
                    continue;
                }
                format!(
                    "reviewed; {} criterion(s) not met ({}): `criteria waive`, `criteria recheck` or `task resume`",
                    unmet.len(),
                    unmet
                        .iter()
                        .map(|c| format!(
                            "{} {}",
                            c.id,
                            rookery_core::domain::criteria::status_label(c.status)
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            } else if self.deferred_reviews.lock().await.contains_key(&t.id) {
                "review deferred until a turn frees (capacity)".to_owned()
            } else {
                "no independent qualified reviewer is running: `recovery replace-reviewer` or `recovery resume`".to_owned()
            };
            out.push(ReviewWaitView {
                task_id: t.id,
                commit,
                reason,
            });
        }
        out
    }
}

/// Reasons the turn-end completion check parks a task with (see
/// `completion_blocker`): only such a park is completed by a recheck.
const COMPLETION_PARK_PREFIXES: [&str; 2] = [
    "acceptance criteria not verified",
    "high-risk task: an independent review",
];

/// Operator criteria and task actions (ruling R36, Task 12 carry 3). Only
/// the operator API calls these; agent or peer text never reaches them.
impl Scheduler {
    /// `rookery criteria waive TASK CRITERION --reason`: record a waiver
    /// with its reason. It counts as met for completion and is always shown
    /// as "waived by operator", never "passed". A new commit or environment
    /// change returns it to pending like any result.
    pub(crate) async fn operator_waive_criterion(
        self: &Arc<Self>,
        task_id: TaskId,
        criterion: &CriterionId,
        reason: &str,
    ) -> Result<(Task, String), ServerError> {
        if reason.trim().is_empty() {
            return Err(ServerError::bad_request("a waiver needs a reason"));
        }
        let task = self.store.get_task(task_id).await?;
        if task.state.is_terminal() {
            return Err(ServerError::conflict(format!(
                "task {task_id} is {:?}; its criteria are final",
                task.state
            )));
        }
        let mut ledger = task.criteria.clone();
        let revision = self
            .submitted_commit(task.run_id, task_id)
            .await
            .map(|(c, _)| c.to_string());
        if !criteria::waive(&mut ledger, criterion, reason, revision) {
            return Err(ServerError::not_found(format!(
                "task {task_id} has no criterion `{criterion}`"
            )));
        }
        let now = self.clock.now();
        let task = self
            .store
            .update_criteria(task_id, &task.criteria, &ledger, now)
            .await?;
        let shown = ledger
            .iter()
            .find(|c| &c.id == criterion)
            .and_then(|c| c.evidence.last().cloned())
            .unwrap_or_default();
        let message = format!("criterion {criterion} of task {task_id}: {shown}");
        self.operator_event(task.run_id, &message).await;
        let unmet = criteria::unmet(&task.criteria).len();
        let message = if unmet == 0 {
            format!("{message}; every criterion is met: `rookery criteria recheck {task_id}` completes the task")
        } else {
            format!("{message}; {unmet} criterion(s) still not met")
        };
        Ok((task, message))
    }

    /// `rookery criteria recheck TASK`: evaluate the ledger again against
    /// the durable evidence. No check runner exists in this release and the
    /// plan's check commands are untrusted, so nothing is executed: check
    /// criteria stay unverified until waived ("live gate unverified").
    /// Completes a task once every criterion is met and it is either
    /// pending review with an approving review of its submitted commit, or
    /// parked by the completion check at the end of its turn.
    pub(crate) async fn operator_recheck(
        self: &Arc<Self>,
        task_id: TaskId,
    ) -> Result<(Task, String), ServerError> {
        let task = self.store.get_task(task_id).await?;
        if task.state.is_terminal() {
            return Ok((
                task.clone(),
                format!("task {task_id} is {:?}; nothing to recheck", task.state),
            ));
        }
        let unmet = criteria::unmet(&task.criteria);
        if !unmet.is_empty() {
            let list = unmet
                .iter()
                .map(|c| format!("{} ({})", c.id, criteria::status_label(c.status)))
                .collect::<Vec<_>>()
                .join(", ");
            return Ok((
                task,
                format!(
                    "not met: {list}. No daemon check runner exists (live gate unverified): an unverified check stays unverified until `rookery criteria waive`"
                ),
            ));
        }
        match task.state {
            TaskState::PendingReview => {
                let Some((commit, _)) = self.submitted_commit(task.run_id, task_id).await else {
                    return Ok((task, "pending review without a submitted commit".into()));
                };
                let approved = self
                    .store
                    .list_code_reviews(task_id)
                    .await?
                    .iter()
                    .any(|r| r.commit == commit && r.verdict == ReviewVerdict::Approve);
                if !approved {
                    return Ok((
                        task,
                        format!(
                            "every criterion is met; commit {commit} still needs an independent approving review"
                        ),
                    ));
                }
                let reason = format!(
                    "operator recheck: every criterion is met and commit {commit} is approved"
                );
                let task = self
                    .operator_transition(
                        &task,
                        TaskState::PendingReview,
                        TaskState::Complete,
                        &reason,
                    )
                    .await?;
                Ok((task, reason))
            }
            TaskState::Waiting(WaitReason::Clarification) => {
                if !self.completion_parked(&task).await {
                    return Ok((
                        task,
                        "the task waits for another reason (not the completion check): `rookery task resume` or `rookery recovery resume`".into(),
                    ));
                }
                if let Some(blocker) = self.completion_blocker(&task).await {
                    return Ok((task, blocker));
                }
                let reason = "operator recheck: every criterion is met".to_owned();
                let running = self
                    .operator_transition(&task, task.state, TaskState::Running, &reason)
                    .await?;
                let task = self
                    .operator_transition(&running, TaskState::Running, TaskState::Complete, &reason)
                    .await?;
                Ok((task, reason))
            }
            state => Ok((
                task,
                format!("every criterion is met; the task is {state:?} and completes on its own"),
            )),
        }
    }

    /// `rookery task resume TASK`: a task parked waiting for clarification
    /// (no open recovery) is queued for another turn; a task pending review
    /// is rechecked, and gets an independent reviewer if none ran.
    pub(crate) async fn operator_task_resume(
        self: &Arc<Self>,
        task_id: TaskId,
    ) -> Result<(Task, String), ServerError> {
        let task = self.store.get_task(task_id).await?;
        if let Some(rec) = self.store.get_recovery(task_id).await? {
            if rec.generation == task.generation && !rec.state.is_terminal() {
                return Err(ServerError::conflict(format!(
                    "task {task_id} has an open recovery ({:?}): use `rookery recovery resume {} {task_id}`",
                    rec.state, task.run_id
                )));
            }
        }
        let run = self.store.get_run(task.run_id).await?;
        if run.state.is_terminal() {
            return Err(ServerError::conflict("the run is finished"));
        }
        match task.state {
            TaskState::Waiting(WaitReason::Clarification) => {
                let reason = "operator resumed the task: queued for another turn".to_owned();
                let mut queued = self
                    .operator_transition(&task, task.state, TaskState::Queued, &reason)
                    .await?;
                if queued.assigned_worker.is_some() {
                    queued.assigned_worker = None;
                    self.store.update_task(&queued, TaskState::Queued).await?;
                }
                self.notify_run(task.run_id);
                Ok((self.store.get_task(task_id).await?, reason))
            }
            TaskState::PendingReview => {
                let (task, message) = self.operator_recheck(task_id).await?;
                if task.state != TaskState::PendingReview {
                    return Ok((task, message));
                }
                let reviewed = match self.submitted_commit(task.run_id, task_id).await {
                    Some((commit, _)) => self
                        .store
                        .list_code_reviews(task_id)
                        .await?
                        .iter()
                        .any(|r| r.commit == commit),
                    None => true,
                };
                if reviewed || self.has_live_reviewer(task.run_id, task_id).await {
                    return Ok((task, message));
                }
                let outcome = self
                    .recovery_driver()
                    .operator_replace_code_reviewer(task_id, None)
                    .await?;
                Ok((
                    self.store.get_task(task_id).await?,
                    format!("{message}; reviewer dispatch: {outcome:?}"),
                ))
            }
            state => Err(ServerError::conflict(format!(
                "task {task_id} is {state:?}: only a task waiting for clarification or pending review is resumed"
            ))),
        }
    }

    /// Whether `task` waits because the turn-end completion check parked it
    /// (its latest move into the wait carries that reason).
    async fn completion_parked(&self, task: &Task) -> bool {
        let mut after = 0;
        let mut last: Option<String> = None;
        loop {
            let Ok(page) = self.store.read_events(after, Some(task.run_id), 1000).await else {
                return false;
            };
            let Some(end) = page.last().map(|e| e.sequence) else {
                break;
            };
            for e in page {
                if let EventKind::TaskStateChanged {
                    task_id,
                    to,
                    reason,
                    ..
                } = e.kind
                {
                    if task_id == task.id && to == TaskState::Waiting(WaitReason::Clarification) {
                        last = reason;
                    }
                }
            }
            after = end;
        }
        last.is_some_and(|r| COMPLETION_PARK_PREFIXES.iter().any(|p| r.starts_with(p)))
    }

    /// One operator-initiated task transition, with its event.
    async fn operator_transition(
        self: &Arc<Self>,
        task: &Task,
        from: TaskState,
        to: TaskState,
        reason: &str,
    ) -> Result<Task, ServerError> {
        let now = self.clock.now();
        let updated = self.store.transition_task(task.id, from, to, now).await?;
        let _ = self
            .events
            .emit(
                Some(task.run_id),
                Actor::Operator,
                EventKind::TaskStateChanged {
                    task_id: task.id,
                    from,
                    to,
                    reason: Some(reason.to_owned()),
                },
            )
            .await;
        if to == TaskState::Complete {
            self.notify_run(task.run_id);
        }
        Ok(updated)
    }

    async fn operator_event(&self, run_id: RunId, message: &str) {
        let _ = self
            .events
            .emit(
                Some(run_id),
                Actor::Operator,
                EventKind::Diagnostic {
                    level: "info".into(),
                    message: redact(message).into_owned(),
                },
            )
            .await;
    }
}
