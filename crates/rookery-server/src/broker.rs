//! Authorized worker broker enforcing caller scope, policy, data boundaries,
//! and durable messaging/planning semantics for every worker API & MCP call.
//!
//! Caller identity comes exclusively from [`WorkerScope`] (derived from the
//! short-lived worker credential). No request field can widen sender, run,
//! project, or authorization.

use std::sync::Arc;

use rookery_core::{
    api::{
        worker::{
            AckMessageResponse, CheckMessagesQuery, CheckMessagesResponse, CurrentPlanResponse,
            DecisionResponse, InboxMessage, KnowledgeResponse, PeerList, PeerMessageKind, PeerView,
            ProgressStatus, PublishKnowledgeRequest, RequestClarificationRequest,
            RequestClarificationResponse, RequestWorkerRequest, RequestWorkerResponse,
            RespondFindingRequest, SendMessageRequest, SendMessageResponse, SubmitPlanRequest,
            SubmitPlanResponse, SubmitPlanReviewRequest, SubmitResultRequest, SubmitReviewRequest,
            TaskStatusResponse, TaskUpdateResponse, UpdateProgressRequest,
        },
        Ack,
    },
    domain::{
        criteria::{self, CriterionStatus},
        event::EventKind,
        message::{
            KnowledgeEntry, MessageKind, MessageState, NewMessage, MAX_KNOWLEDGE_VALUE_BYTES,
            MAX_MESSAGE_BODY_BYTES,
        },
        plan::{PlanBasis, PlanRevision, PlanState},
        provider::{Actor, DataPolicy},
        review::{CodeReview, DecisionSubject, ReviewVerdict},
        run::RunMode,
        task::{TaskState, WaitReason},
        worker::RoleKind,
        StateMachine,
    },
    ids::{
        FindingId, IdempotencyKey, MessageId, QuestionId, RevisionNumber, RunId, TaskId, WorkerId,
    },
    planning::{self, ReviewerAction},
    policy::{PolicyDecision, PolicyEngine},
    redact::redact,
    security::{Access, Scope},
    traits::store::{
        EventStore, KnowledgeStore, MessageStore, PlanStore, RunStore, RuntimeRecordStore, Store,
        TaskStore, WorkerStore,
    },
};

use crate::{auth::WorkerScope, error::ServerError, state::DaemonState};

/// Domain broker shared by the HTTP `/worker/v1/*` API and in-process MCP tests.
#[derive(Clone)]
pub struct WorkerBroker {
    state: DaemonState,
}

impl WorkerBroker {
    pub fn new(state: DaemonState) -> Self {
        Self { state }
    }

    /// `list_peers()` — discover only workers in the caller's authorized run.
    pub async fn list_peers(&self, caller: &WorkerScope) -> Result<PeerList, ServerError> {
        let run = self.state.store.get_run(caller.run_id).await?;
        let workers = self.state.store.list_workers(caller.run_id).await?;
        let cfg = self.state.config.read().await;
        let is_local_only = cfg
            .authorize_team(&run.project, &run.team)
            .map(|p| p.limits.data_policy == DataPolicy::LocalOnly)
            .unwrap_or(false);

        let mut peers = Vec::new();
        for w in workers {
            // Defense-in-depth: never expose non-local peers inside a local-only run.
            if is_local_only && w.provider.is_cloud() {
                continue;
            }
            let capabilities = w
                .route
                .as_ref()
                .and_then(|r| cfg.machine.route_entry(r, cfg.route_verification(r)))
                .map(|e| e.capabilities)
                .unwrap_or_default();
            let model = w.observed_identity.as_ref().and_then(|i| i.model.clone());
            peers.push(PeerView {
                worker_id: w.id,
                role: w.role,
                role_kind: w.role_kind,
                provider: w.provider,
                harness: w.harness,
                model,
                capabilities,
                state: w.state,
            });
        }
        Ok(PeerList { peers })
    }

    /// `send_message(...)` — enqueue a durable peer message with sender-scoped
    /// idempotency and data-destination / local-only / security-scope enforcement.
    pub async fn send_message(
        &self,
        caller: &WorkerScope,
        req: SendMessageRequest,
    ) -> Result<SendMessageResponse, ServerError> {
        // A fenced or not yet acknowledged lead does not message peers.
        let _fence = self.state.scheduler.check_coordinator(caller).await?;
        if req.body.len() > MAX_MESSAGE_BODY_BYTES {
            return Err(ServerError::bad_request(format!(
                "message body exceeds {} byte limit",
                MAX_MESSAGE_BODY_BYTES
            )));
        }

        let run = self.state.store.get_run(caller.run_id).await?;
        let recipient = self.state.store.get_worker(req.to).await?;
        if recipient.run_id != caller.run_id {
            return Err(ServerError::forbidden(
                "recipient does not belong to the caller's run",
            ));
        }
        if let Some(tid) = req.task_id {
            let task = self.state.store.get_task(tid).await?;
            if task.run_id != caller.run_id {
                return Err(ServerError::forbidden(
                    "task_id does not belong to the caller's run",
                ));
            }
        }

        // Enforce data destination policy (local-only projects can never send data to cloud peers).
        let recipient_is_local = {
            let cfg = self.state.config.read().await;
            if let Ok(policy) = cfg.authorize_team(&run.project, &run.team) {
                let engine = PolicyEngine::new(&policy, &cfg.machine);
                if let Some(route) = &recipient.route {
                    if let PolicyDecision::Deny(reason) = engine.check_data_destination(route) {
                        let _ = self
                            .state
                            .events
                            .emit(
                                Some(caller.run_id),
                                Actor::Worker(caller.worker_id),
                                EventKind::PolicyDenied {
                                    code: reason.code,
                                    message: reason.message.clone(),
                                },
                            )
                            .await;
                        return Err(ServerError::policy_denied(reason));
                    }
                } else if policy.limits.data_policy == DataPolicy::LocalOnly
                    && recipient.provider.is_cloud()
                {
                    return Err(ServerError::forbidden(
                        "local-only project cannot send messages to a cloud worker",
                    ));
                }
            }
            !recipient.provider.is_cloud()
        };

        // In cybersecurity mode, recheck the approved scope on every peer transfer.
        if run.mode == RunMode::Cybersecurity {
            self.enforce_cybersecurity_scope(&run, "read", false, recipient_is_local)
                .await?;
        }

        let kind: MessageKind = req.kind.unwrap_or(PeerMessageKind::Direct).into();
        let idempotency_key = req
            .idempotency_key
            .unwrap_or_else(|| IdempotencyKey(format!("msg-{}", uuid::Uuid::new_v4().simple())));

        let msg = NewMessage {
            run_id: caller.run_id,
            sender: Actor::Worker(caller.worker_id),
            recipient: req.to,
            task_id: req.task_id,
            correlation_id: req.correlation_id,
            idempotency_key,
            kind,
            body: redact(&req.body).into_owned(),
        };
        msg.validate().map_err(ServerError::bad_request)?;

        let (stored, inserted) = self
            .state
            .store
            .enqueue_message(&msg, self.state.clock.now())
            .await?;

        if inserted {
            self.state
                .events
                .emit(
                    Some(caller.run_id),
                    Actor::Worker(caller.worker_id),
                    EventKind::MessageQueued {
                        message_id: stored.id,
                        sender: Actor::Worker(caller.worker_id),
                        recipient: req.to,
                    },
                )
                .await?;
            // Wake the recipient if idle.
            self.state.scheduler.wake_worker(req.to).await;
        }

        Ok(SendMessageResponse {
            message_id: stored.id,
            state: stored.state,
        })
    }

    /// `check_messages(after_sequence)` — return caller's unacked inbox messages
    /// after `after_sequence`, transitioning any `Pending` messages to `Delivered`.
    pub async fn check_messages(
        &self,
        caller: &WorkerScope,
        query: CheckMessagesQuery,
    ) -> Result<CheckMessagesResponse, ServerError> {
        let limit = query.limit.unwrap_or(50).min(200);
        let raw = self
            .state
            .store
            .inbox(caller.worker_id, query.after_sequence, limit)
            .await?;
        let now = self.state.clock.now();
        let workers = self.state.store.list_workers(caller.run_id).await?;

        let mut messages = Vec::with_capacity(raw.len());
        for m in raw {
            if m.run_id != caller.run_id {
                continue;
            }
            if m.state == MessageState::Pending {
                if let Ok(delivered) = self
                    .state
                    .store
                    .transition_message(m.id, MessageState::Pending, MessageState::Delivered, now)
                    .await
                {
                    let _ = self
                        .state
                        .events
                        .emit(
                            Some(caller.run_id),
                            Actor::Daemon,
                            EventKind::MessageStateChanged {
                                message_id: delivered.id,
                                to: MessageState::Delivered,
                            },
                        )
                        .await;
                }
            }
            let sender_label = match &m.sender {
                Actor::Worker(wid) => workers
                    .iter()
                    .find(|w| w.id == *wid)
                    .map(|w| w.role.to_string())
                    .unwrap_or_else(|| wid.to_string()),
                Actor::Operator => "operator".into(),
                Actor::Daemon => "daemon".into(),
            };
            messages.push(InboxMessage {
                message_id: m.id,
                sequence: m.sequence,
                sender: m.sender,
                sender_label,
                task_id: m.task_id,
                correlation_id: m.correlation_id,
                kind: m.kind,
                body: m.body,
                created_at: m.created_at,
            });
        }

        Ok(CheckMessagesResponse { messages })
    }

    /// `ack_message(message_id)` — explicitly consume a delivered message;
    /// fails with `409 Conflict` if the caller is not the recipient.
    pub async fn ack_message(
        &self,
        caller: &WorkerScope,
        message_id: MessageId,
    ) -> Result<AckMessageResponse, ServerError> {
        let existing = self.state.store.get_message(message_id).await?;
        if existing.run_id != caller.run_id {
            return Err(ServerError::conflict(
                "message does not belong to the caller's run",
            ));
        }
        let acked = self
            .state
            .store
            .ack_message(message_id, caller.worker_id, self.state.clock.now())
            .await?;
        self.state
            .events
            .emit(
                Some(caller.run_id),
                Actor::Worker(caller.worker_id),
                EventKind::MessageStateChanged {
                    message_id: acked.id,
                    to: MessageState::Acked,
                },
            )
            .await?;
        Ok(AckMessageResponse {
            message_id: acked.id,
            state: acked.state,
        })
    }

    /// `task_status(task_id)` — read a task within the caller's run.
    pub async fn task_status(
        &self,
        caller: &WorkerScope,
        task_id: TaskId,
    ) -> Result<TaskStatusResponse, ServerError> {
        let task = self.state.store.get_task(task_id).await?;
        if task.run_id != caller.run_id {
            return Err(ServerError::forbidden(
                "cannot read task belonging to another run",
            ));
        }
        Ok(TaskStatusResponse { task })
    }

    /// `update_progress(task_id, status, evidence)` — update status for the
    /// caller's assigned task only (cannot complete or approve).
    pub async fn update_progress(
        &self,
        caller: &WorkerScope,
        task_id: TaskId,
        req: UpdateProgressRequest,
    ) -> Result<TaskStatusResponse, ServerError> {
        let mut task = self.state.store.get_task(task_id).await?;
        if task.run_id != caller.run_id || task.assigned_worker != Some(caller.worker_id) {
            return Err(ServerError::forbidden(
                "only the assigned worker may update task progress",
            ));
        }
        let prev = task.state;
        let target = match req.status {
            ProgressStatus::Working => TaskState::Running,
            ProgressStatus::WaitingPeer | ProgressStatus::Blocked => {
                TaskState::Waiting(WaitReason::Peer)
            }
        };
        let now = self.state.clock.now();
        if prev != target {
            task = self
                .state
                .store
                .transition_task(task_id, prev, target, now)
                .await?;
            self.state
                .events
                .emit(
                    Some(caller.run_id),
                    Actor::Worker(caller.worker_id),
                    EventKind::TaskStateChanged {
                        task_id,
                        from: prev,
                        to: target,
                        reason: Some(redact(&req.evidence).into_owned()),
                    },
                )
                .await?;
        } else {
            self.state
                .events
                .emit(
                    Some(caller.run_id),
                    Actor::Worker(caller.worker_id),
                    EventKind::Diagnostic {
                        level: "info".into(),
                        message: redact(&format!("task {task_id} progress: {}", req.evidence))
                            .into_owned(),
                    },
                )
                .await?;
        }
        Ok(TaskStatusResponse { task })
    }

    /// `request_worker(role, profile, task)` — lead (`Coordinator`) only;
    /// validates role, profile, policy, and atomic capacity/budget reservation.
    pub async fn request_worker(
        &self,
        caller: &WorkerScope,
        req: RequestWorkerRequest,
    ) -> Result<RequestWorkerResponse, ServerError> {
        if caller.role_kind != RoleKind::Coordinator {
            return Err(ServerError::forbidden(
                "only the coordinator/lead role may request additional workers",
            ));
        }
        let _fence = self.state.scheduler.check_coordinator(caller).await?;
        self.state.scheduler.pause_at("coordinator-checked").await;
        self.state
            .scheduler
            .handle_worker_request(caller, req)
            .await
    }

    /// `publish_knowledge(key, value)` — store run-scoped knowledge with
    /// authenticated provenance (≤ 32 KiB).
    pub async fn publish_knowledge(
        &self,
        caller: &WorkerScope,
        key: String,
        req: PublishKnowledgeRequest,
    ) -> Result<KnowledgeResponse, ServerError> {
        // Nor does it publish shared knowledge.
        let _fence = self.state.scheduler.check_coordinator(caller).await?;
        if key.trim().is_empty() || key.len() > 256 {
            return Err(ServerError::bad_request(
                "knowledge key must be 1..=256 characters",
            ));
        }
        if req.value.len() > MAX_KNOWLEDGE_VALUE_BYTES {
            return Err(ServerError::bad_request(format!(
                "knowledge value exceeds {} byte limit",
                MAX_KNOWLEDGE_VALUE_BYTES
            )));
        }
        let entry = KnowledgeEntry {
            run_id: caller.run_id,
            key,
            value: redact(&req.value).into_owned(),
            author: Actor::Worker(caller.worker_id),
            updated_at: self.state.clock.now(),
        };
        self.state.store.put_knowledge(&entry).await?;
        Ok(KnowledgeResponse { entry })
    }

    /// `read_knowledge(key)` — read run-scoped knowledge.
    pub async fn read_knowledge(
        &self,
        caller: &WorkerScope,
        key: &str,
    ) -> Result<KnowledgeResponse, ServerError> {
        let entry = self.state.store.get_knowledge(caller.run_id, key).await?;
        Ok(KnowledgeResponse { entry })
    }

    /// `submit_result(task_id, commit, evidence)` — assigned worker submits a
    /// commit from its assigned workspace for independent review.
    pub async fn submit_result(
        &self,
        caller: &WorkerScope,
        task_id: TaskId,
        req: SubmitResultRequest,
    ) -> Result<TaskUpdateResponse, ServerError> {
        let task = self.state.store.get_task(task_id).await?;
        if task.run_id != caller.run_id || task.assigned_worker != Some(caller.worker_id) {
            return Err(ServerError::forbidden(
                "only the assigned worker may submit a task result",
            ));
        }
        if caller.task_id != Some(task_id) || task.state != TaskState::Running {
            return Err(ServerError::conflict(
                "result requires the caller's active task assignment",
            ));
        }
        let worker = self.state.store.get_worker(caller.worker_id).await?;
        if worker.run_id != caller.run_id
            || worker.task_id != Some(task_id)
            || worker.state != rookery_core::domain::worker::WorkerState::Busy
        {
            return Err(ServerError::forbidden(
                "worker is not actively assigned to this task",
            ));
        }
        let ws_id = worker
            .workspace
            .ok_or_else(|| ServerError::conflict("assigned worker has no workspace"))?;
        let ws = self.state.store.get_workspace(ws_id).await?;
        verify_current_commit(&ws.root, &req.commit).await?;
        // Persist the submitted SHA as a typed event so review remains bound to
        // this exact result even if the worker later moves its checkout.
        self.state
            .events
            .emit(
                Some(caller.run_id),
                Actor::Worker(caller.worker_id),
                EventKind::TaskResultSubmitted {
                    task_id,
                    commit: req.commit.clone(),
                },
            )
            .await?;
        let now = self.state.clock.now();
        let prev = task.state;
        let mut updated = self
            .state
            .store
            .transition_task(task_id, prev, TaskState::PendingReview, now)
            .await?;
        // A new source revision: results established at another revision
        // no longer apply (spec 8.2).
        let mut ledger = updated.criteria.clone();
        if !criteria::invalidate(&mut ledger, req.commit.as_str()).is_empty() {
            updated = self
                .state
                .store
                .update_criteria(task_id, &updated.criteria, &ledger, now)
                .await?;
        }
        self.state
            .events
            .emit(
                Some(caller.run_id),
                Actor::Worker(caller.worker_id),
                EventKind::TaskStateChanged {
                    task_id,
                    from: prev,
                    to: TaskState::PendingReview,
                    reason: Some(
                        redact(&format!(
                            "submitted commit {}: {}",
                            req.commit, req.evidence
                        ))
                        .into_owned(),
                    ),
                },
            )
            .await?;
        // A task with acceptance criteria or of high risk is never complete
        // without the daemon's independent review: dispatched here (R36),
        // deferred by the efficiency ceiling, never dropped.
        if crate::scheduler::Scheduler::review_required(&updated) {
            let sched = self.state.scheduler.clone();
            let commit = req.commit.clone();
            tokio::spawn(async move {
                sched.request_review(task_id, commit).await;
            });
        }
        Ok(TaskUpdateResponse {
            task_id: updated.id,
            state: updated.state,
        })
    }

    /// `submit_review(task_id, commit, findings, verdict)` — independent
    /// reviewer records a review on an exact commit SHA.
    pub async fn submit_review(
        &self,
        caller: &WorkerScope,
        task_id: TaskId,
        req: SubmitReviewRequest,
    ) -> Result<TaskUpdateResponse, ServerError> {
        if caller.role_kind != RoleKind::Reviewer {
            return Err(ServerError::forbidden(
                "only an assigned independent reviewer may submit code reviews",
            ));
        }
        let task = self.state.store.get_task(task_id).await?;
        if task.run_id != caller.run_id {
            return Err(ServerError::forbidden(
                "task does not belong to the caller's run",
            ));
        }
        if caller.task_id != Some(task_id) {
            return Err(ServerError::forbidden(
                "review credential is not scoped to this task",
            ));
        }
        // Only the reviewer the daemon dispatched for this task (it holds
        // the review gate) may review: no gate means no review was dispatched.
        Self::check_review_gate(
            self.state.scheduler.review_gates.lock().await.get(&task_id),
            caller.worker_id,
            None,
        )?;
        self.state.scheduler.pause_at("review-checked").await;
        if task.assigned_worker == Some(caller.worker_id) {
            return Err(ServerError::forbidden(
                "a worker cannot review its own implementation",
            ));
        }
        if task.state != TaskState::PendingReview {
            return Err(ServerError::conflict(format!(
                "task is in state `{:?}`, expected `pending_review`",
                task.state
            )));
        }

        let author_id = task
            .assigned_worker
            .ok_or_else(|| ServerError::conflict("task has no submitting worker"))?;
        let author = self.state.store.get_worker(author_id).await?;
        if author.task_id != Some(task_id) || author.run_id != caller.run_id {
            return Err(ServerError::conflict(
                "task assignment changed after result submission",
            ));
        }
        let author_ws_id = author
            .workspace
            .ok_or_else(|| ServerError::conflict("submitted workspace is missing"))?;
        let author_ws = self.state.store.get_workspace(author_ws_id).await?;
        let submitted = self
            .latest_submitted_commit(caller.run_id, task_id, author_id)
            .await?;
        if submitted.as_ref() != Some(&req.commit) {
            return Err(ServerError::conflict(
                "review SHA does not match the worker's submitted result",
            ));
        }
        verify_current_commit(&author_ws.root, &req.commit).await?;

        let reviewer = self.state.store.get_worker(caller.worker_id).await?;
        if reviewer.run_id != caller.run_id
            || reviewer.role_kind != RoleKind::Reviewer
            || reviewer.task_id != Some(task_id)
            || reviewer.id == author_id
        {
            return Err(ServerError::forbidden(
                "reviewer must be a distinct worker assigned to this run",
            ));
        }
        let reviewer_ws_id = reviewer
            .workspace
            .ok_or_else(|| ServerError::conflict("reviewer has no workspace"))?;
        let reviewer_ws = self.state.store.get_workspace(reviewer_ws_id).await?;
        verify_current_commit(&reviewer_ws.root, &req.commit).await?;

        let now = self.state.clock.now();
        let review = CodeReview {
            task_id,
            commit: req.commit.clone(),
            reviewer: Actor::Worker(caller.worker_id),
            verdict: req.verdict,
            findings: req.findings,
            reviewed_at: now,
        };
        // Checked again at the write, under the gate lock held across it: a
        // replacement that took the gate since the check above wins.
        let mut gates = self.state.scheduler.review_gates.lock().await;
        Self::check_review_gate(gates.get(&task_id), caller.worker_id, Some(&req.commit))?;
        self.state.store.insert_code_review(&review).await?;

        let mut target = match req.verdict {
            ReviewVerdict::Approve => TaskState::Complete,
            ReviewVerdict::Revise => TaskState::Running,
            ReviewVerdict::Reject => TaskState::Failed,
        };
        // The criteria ledger (spec 8.2, R36): an independent approval of
        // this exact commit passes the review criteria only. A check
        // criterion passes only from a check the daemon runs itself; none
        // exists in this release, so one still pending is recorded as
        // unverified and the task waits, pending review, for the operator
        // (Task 12). A result a daemon check established at this commit
        // (failed, blocked) stands, and the task goes back for revision.
        let mut unverified_checks = false;
        if req.verdict == ReviewVerdict::Approve && !task.criteria.is_empty() {
            let mut ledger = task.criteria.clone();
            let evidence = format!(
                "independent review by worker {} approved commit {}",
                caller.worker_id, req.commit
            );
            criteria::approve_by_review(&mut ledger, &evidence, req.commit.as_str(), true);
            if !criteria::all_passed(&ledger) {
                let established_failure = ledger.iter().any(|c| {
                    matches!(c.status, CriterionStatus::Failed | CriterionStatus::Blocked)
                });
                if established_failure {
                    target = TaskState::Running;
                } else {
                    target = TaskState::PendingReview;
                    unverified_checks = true;
                }
            }
            self.state
                .store
                .update_criteria(task_id, &task.criteria, &ledger, now)
                .await?;
        }
        let updated = if target == TaskState::PendingReview {
            self.state.store.get_task(task_id).await?
        } else {
            self.state
                .store
                .transition_task(task_id, TaskState::PendingReview, target, now)
                .await?
        };
        // The review is complete: the gate is closed (a tombstone, never
        // removed), so no former reviewer can review a later commit it was
        // never dispatched for. The next commit opens a new epoch.
        if let Some(g) = gates.get_mut(&task_id) {
            g.worker = None;
            g.replacing = false;
        }
        drop(gates);
        self.state
            .events
            .emit(
                Some(caller.run_id),
                Actor::Worker(caller.worker_id),
                EventKind::TaskStateChanged {
                    task_id,
                    from: TaskState::PendingReview,
                    to: target,
                    reason: Some(format!(
                        "code review {:?} on commit {}",
                        req.verdict, req.commit
                    )),
                },
            )
            .await?;

        // Completing a task may unblock downstream DAG tasks!
        if target == TaskState::Complete {
            self.state.scheduler.notify_run(caller.run_id);
        }
        if unverified_checks {
            self.state
                .scheduler
                .notify_lead_blocker(
                    caller.run_id,
                    &format!("unverified:{task_id}:{}", req.commit),
                    format!(
                        "Daemon blocker: task {task_id} cannot complete at commit {}: a check criterion needs a daemon-run check and none is available; it is recorded as unverified and the operator decides.",
                        req.commit
                    ),
                )
                .await;
        }

        Ok(TaskUpdateResponse {
            task_id: updated.id,
            state: updated.state,
        })
    }

    /// The review gate admits only its current reviewer (at its commit).
    fn check_review_gate(
        gate: Option<&crate::scheduler::ReviewGate>,
        caller: WorkerId,
        commit: Option<&rookery_core::ids::CommitSha>,
    ) -> Result<(), ServerError> {
        let Some(gate) = gate else {
            return Err(ServerError::conflict("no review dispatched for this task"));
        };
        if gate.worker != Some(caller) || commit.is_some_and(|c| *c != gate.commit) {
            return Err(ServerError::conflict(
                "stale reviewer: this review was handed to another reviewer",
            ));
        }
        Ok(())
    }

    async fn latest_submitted_commit(
        &self,
        run_id: RunId,
        task_id: TaskId,
        author_id: WorkerId,
    ) -> Result<Option<rookery_core::ids::CommitSha>, ServerError> {
        let mut after = 0;
        let mut latest = None;
        loop {
            let events = self
                .state
                .store
                .read_events(after, Some(run_id), 500)
                .await?;
            if events.is_empty() {
                break;
            }
            after = events.last().map(|event| event.sequence).unwrap_or(after);
            for event in &events {
                if event.actor == Actor::Worker(author_id) {
                    if let EventKind::TaskResultSubmitted {
                        task_id: submitted_task,
                        commit,
                    } = &event.kind
                    {
                        if *submitted_task == task_id {
                            latest = Some(commit.clone());
                        }
                    }
                }
            }
            if events.len() < 500 {
                break;
            }
        }
        Ok(latest)
    }

    // ---- Planning tools (lead & independent plan reviewer) -----------------

    fn require_plan_id(caller: &WorkerScope) -> Result<rookery_core::ids::PlanId, ServerError> {
        caller
            .plan_id
            .ok_or_else(|| ServerError::forbidden("worker credential is not scoped to a plan"))
    }

    /// `get_plan()` — lead or assigned independent plan reviewer only.
    pub async fn get_plan(&self, caller: &WorkerScope) -> Result<CurrentPlanResponse, ServerError> {
        if !matches!(
            caller.role_kind,
            RoleKind::Coordinator | RoleKind::PlanReviewer
        ) {
            return Err(ServerError::forbidden(
                "only the lead or assigned plan reviewer may read the plan",
            ));
        }
        let plan_id = Self::require_plan_id(caller)?;
        let plan = self.state.store.get_plan(plan_id).await?;
        let reg = self.state.plans.lock().await;
        let allowed = match caller.role_kind {
            RoleKind::Coordinator => reg.leads.get(&plan_id) == Some(&caller.worker_id),
            RoleKind::PlanReviewer => reg.debates.get(&plan_id).is_some_and(|debate| {
                debate.reviewer_allowed(
                    caller.worker_id,
                    plan_id,
                    plan.current_revision,
                    ReviewerAction::ReadPlan,
                )
            }),
            _ => false,
        };
        drop(reg);
        if !allowed {
            return Err(ServerError::forbidden(
                "worker is not assigned to this plan revision",
            ));
        }
        let revision = if plan.current_revision.0 > 0 {
            Some(
                self.state
                    .store
                    .get_revision(plan_id, plan.current_revision)
                    .await?,
            )
        } else {
            None
        };
        Ok(CurrentPlanResponse { plan, revision })
    }

    /// `submit_plan(content, based_on)` — assigned lead only; strict validation;
    /// stale `based_on` returns `409 Conflict`.
    pub async fn submit_plan(
        &self,
        caller: &WorkerScope,
        req: SubmitPlanRequest,
    ) -> Result<SubmitPlanResponse, ServerError> {
        if caller.role_kind != RoleKind::Coordinator {
            return Err(ServerError::forbidden(
                "only the assigned lead may submit plan revisions",
            ));
        }
        let _fence = self.state.scheduler.check_coordinator(caller).await?;
        self.state.scheduler.pause_at("coordinator-checked").await;
        let plan_id = Self::require_plan_id(caller)?;
        let mut plan = self.state.store.get_plan(plan_id).await?;
        if req.based_on != plan.current_revision {
            return Err(ServerError::conflict(format!(
                "stale based_on revision {}; current revision is {}",
                req.based_on, plan.current_revision
            )));
        }
        planning::validate_content(&req.content).map_err(ServerError::bad_request)?;

        let run = self.state.store.get_run(caller.run_id).await?;
        let policy = {
            let cfg = self.state.config.read().await;
            cfg.authorize_team(&plan.project, &plan.team)?
        };
        let now = self.state.clock.now();
        let next_rev = RevisionNumber(
            plan.current_revision
                .0
                .checked_add(1)
                .ok_or_else(|| ServerError::conflict("plan revision limit reached"))?,
        );
        if run.plan_id != Some(plan_id)
            || run.project != plan.project
            || run.team != plan.team
            || !(run.state == rookery_core::domain::run::RunState::Planning
                || (run.state == rookery_core::domain::run::RunState::Running
                    && plan.state.awaits_approval()))
        {
            return Err(ServerError::forbidden("not an active planning assignment"));
        }
        let basis = PlanBasis {
            goal: run
                .goal
                .clone()
                .ok_or_else(|| ServerError::conflict("missing planning goal"))?,
            constraints: self
                .state
                .plans
                .lock()
                .await
                .constraints
                .get(&plan_id)
                .cloned()
                .unwrap_or_default(),
            base_commit: run.base_commit.clone(),
            policy_version: policy.version.clone(),
            review_mode: run.plan_review,
            scope: run.scope.clone(),
        };
        let revision = PlanRevision::new(
            plan_id,
            next_rev,
            basis.clone(),
            req.content.clone(),
            Actor::Worker(caller.worker_id),
            now,
        );

        let json = serde_json::to_string(&req).map_err(|e| ServerError::internal(e.to_string()))?;
        let mut reg = self.state.plans.lock().await;
        let mut debate = reg
            .debates
            .get(&plan_id)
            .cloned()
            .ok_or_else(|| ServerError::conflict("no active planning assignment"))?;
        debate
            .propose(caller.worker_id, &json, basis, &policy, false, now)
            .map_err(ServerError::conflict)?;
        let review_needed = debate.plan().state == PlanState::ReviewPending;
        let managed = reg.planning_runs.contains_key(&plan_id);
        // Persist immutable revision and invalidate any previous approvals.
        self.state.store.append_revision(&revision).await?;
        plan = self.state.store.get_plan(plan_id).await?;
        let prev_state = plan.state;
        let target_state = debate.plan().state;
        if prev_state != target_state {
            plan.state = prev_state.transition(target_state)?;
            plan.updated_at = now;
            self.state.store.update_plan(&plan, prev_state).await?;
        }

        reg.debates.insert(plan_id, debate);
        drop(reg);
        // A plan revision during execution: criteria results established
        // under the earlier revision no longer apply (spec 8.2).
        if run.state == rookery_core::domain::run::RunState::Running {
            self.state
                .scheduler
                .invalidate_criteria(
                    run.id,
                    None,
                    &format!("plan revision {} submitted", revision.revision),
                )
                .await;
        }
        self.state
            .events
            .emit(
                Some(caller.run_id),
                Actor::Worker(caller.worker_id),
                EventKind::PlanRevisionCreated {
                    plan_id,
                    revision: revision.revision,
                    digest: revision.digest.clone(),
                },
            )
            .await?;

        if managed && review_needed {
            let scheduler = self.state.scheduler.clone();
            let events = self.state.events.clone();
            let id = caller.run_id;
            tokio::spawn(async move {
                if let Err(error) = scheduler.dispatch_planner(id, true).await {
                    let _ = events
                        .emit(
                            Some(id),
                            Actor::Daemon,
                            EventKind::Diagnostic {
                                level: "error".into(),
                                message: format!("review dispatch blocked: {error}"),
                            },
                        )
                        .await;
                }
            });
        }
        Ok(SubmitPlanResponse { revision })
    }

    /// `submit_plan_review(...)` — assigned independent plan reviewer only;
    /// strict schema (`SubmitPlanReviewRequest` with `deny_unknown_fields`).
    pub async fn submit_plan_review(
        &self,
        caller: &WorkerScope,
        req: SubmitPlanReviewRequest,
    ) -> Result<Ack, ServerError> {
        if caller.role_kind != RoleKind::PlanReviewer {
            return Err(ServerError::forbidden(
                "only an assigned independent plan reviewer may submit plan reviews",
            ));
        }
        let plan_id = Self::require_plan_id(caller)?;
        let mut plan = self.state.store.get_plan(plan_id).await?;
        if req.revision != plan.current_revision {
            return Err(ServerError::conflict(format!(
                "review revision {} does not match current revision {}",
                req.revision, plan.current_revision
            )));
        }
        let now = self.state.clock.now();

        let (findings, questions, target) = {
            let mut reg = self.state.plans.lock().await;
            let debate = reg
                .debates
                .get_mut(&plan_id)
                .ok_or_else(|| ServerError::conflict("review is not assigned"))?;
            if !debate.reviewer_allowed(
                caller.worker_id,
                plan_id,
                req.revision,
                ReviewerAction::SubmitReview,
            ) {
                return Err(ServerError::forbidden(
                    "reviewer is not assigned to this revision",
                ));
            }
            let json =
                serde_json::to_string(&req).map_err(|e| ServerError::internal(e.to_string()))?;
            debate
                .finish(caller.worker_id, Some(&json), None, now)
                .map_err(ServerError::conflict)?;
            let findings: Vec<_> = debate
                .findings()
                .iter()
                .filter(|f| f.revision == req.revision)
                .cloned()
                .collect();
            let questions: Vec<_> = debate
                .questions()
                .iter()
                .filter(|q| q.revision == req.revision)
                .cloned()
                .collect();
            (findings, questions, debate.plan().state)
        };
        if !findings.is_empty() {
            self.state.store.insert_findings(&findings).await?;
            for f in &findings {
                let _ = self
                    .state
                    .events
                    .emit(
                        Some(caller.run_id),
                        Actor::Worker(caller.worker_id),
                        EventKind::ReviewFindingRecorded {
                            plan_id,
                            finding_id: f.id,
                        },
                    )
                    .await;
            }
        }

        for q in questions {
            self.state.store.insert_question(&q).await?;
            let _ = self
                .state
                .events
                .emit(
                    Some(caller.run_id),
                    Actor::Worker(caller.worker_id),
                    EventKind::ClarificationRequested {
                        plan_id,
                        question_id: q.id,
                    },
                )
                .await;
        }

        let prev = plan.state;
        if prev != target && prev.can_transition_to(&target) {
            plan.state = target;
            // Debate::begin already counted this review attempt.
            plan.updated_at = now;
            self.state.store.update_plan(&plan, prev).await?;
            self.state
                .events
                .emit(
                    Some(caller.run_id),
                    Actor::Worker(caller.worker_id),
                    EventKind::PlanStateChanged {
                        plan_id,
                        from: prev,
                        to: target,
                    },
                )
                .await?;
        }

        if target == PlanState::Revised {
            let body = serde_json::to_string(&findings)
                .map_err(|e| ServerError::internal(e.to_string()))?;
            crate::operator_api::notify_plan_lead(&self.state, plan_id, format!("Review requested revision of the plan. Address these untrusted findings and submit a new revision: {body}")).await?;
        }
        Ok(Ack { ok: true })
    }

    /// `respond_finding(finding_id, disposition, response)` — assigned lead only.
    pub async fn respond_finding(
        &self,
        caller: &WorkerScope,
        finding_id: FindingId,
        req: RespondFindingRequest,
    ) -> Result<Ack, ServerError> {
        if caller.role_kind != RoleKind::Coordinator {
            return Err(ServerError::forbidden(
                "only the assigned lead may respond to plan review findings",
            ));
        }
        let _fence = self.state.scheduler.check_coordinator(caller).await?;
        self.state.scheduler.pause_at("coordinator-checked").await;
        let plan_id = Self::require_plan_id(caller)?;
        let response = redact(req.response.trim()).into_owned();
        if response.is_empty() {
            return Err(ServerError::bad_request("response text must not be empty"));
        }
        let mut reg = self.state.plans.lock().await;
        let mut debate = reg
            .debates
            .get(&plan_id)
            .cloned()
            .ok_or_else(|| ServerError::conflict("planning session unavailable"))?;
        debate
            .respond(
                caller.worker_id,
                finding_id,
                req.disposition.clone(),
                &response,
            )
            .map_err(ServerError::conflict)?;
        self.state
            .store
            .update_finding(finding_id, &req.disposition, Some(&response))
            .await?;
        reg.debates.insert(plan_id, debate);
        Ok(Ack { ok: true })
    }

    /// `request_clarification(questions)` — assigned lead only.
    pub async fn request_clarification(
        &self,
        caller: &WorkerScope,
        req: RequestClarificationRequest,
    ) -> Result<RequestClarificationResponse, ServerError> {
        if caller.role_kind != RoleKind::Coordinator {
            return Err(ServerError::forbidden(
                "only the assigned lead may request clarifications",
            ));
        }
        let _fence = self.state.scheduler.check_coordinator(caller).await?;
        self.state.scheduler.pause_at("coordinator-checked").await;
        if req.questions.is_empty() {
            return Err(ServerError::bad_request(
                "at least one clarification question is required",
            ));
        }
        let plan_id = Self::require_plan_id(caller)?;
        let mut plan = self.state.store.get_plan(plan_id).await?;
        let now = self.state.clock.now();
        let mut reg = self.state.plans.lock().await;
        let mut debate = reg
            .debates
            .get(&plan_id)
            .cloned()
            .ok_or_else(|| ServerError::conflict("planning session unavailable"))?;
        let mut question_ids = Vec::new();
        let mut questions = Vec::new();
        for c in req.questions {
            let id = debate
                .ask(caller.worker_id, c, now)
                .map_err(ServerError::bad_request)?;
            let q = debate
                .questions()
                .iter()
                .find(|q| q.id == id)
                .ok_or_else(|| ServerError::internal("missing clarification"))?;
            questions.push(q.clone());
        }
        let has_blocking = questions.iter().any(|q| q.blocking);
        for q in questions {
            let id = q.id;
            self.state.store.insert_question(&q).await?;
            question_ids.push(id);
            let _ = self
                .state
                .events
                .emit(
                    Some(caller.run_id),
                    Actor::Worker(caller.worker_id),
                    EventKind::ClarificationRequested {
                        plan_id,
                        question_id: id,
                    },
                )
                .await;
        }

        if has_blocking && plan.state != PlanState::WaitingClarification {
            let prev = plan.state;
            if prev.can_transition_to(&PlanState::WaitingClarification) {
                plan.state = PlanState::WaitingClarification;
                plan.updated_at = now;
                self.state.store.update_plan(&plan, prev).await?;
            } else if prev.can_transition_to(&PlanState::Revised) {
                plan.state = PlanState::Revised;
                plan.updated_at = now;
                self.state.store.update_plan(&plan, prev).await?;
                plan.state = PlanState::WaitingClarification;
                self.state
                    .store
                    .update_plan(&plan, PlanState::Revised)
                    .await?;
            }
        }

        reg.debates.insert(plan_id, debate);
        Ok(RequestClarificationResponse { question_ids })
    }

    /// `read_decision(question_id)` — lead or plan reviewer reads the operator
    /// decision for an answered clarification question.
    pub async fn read_decision(
        &self,
        caller: &WorkerScope,
        question_id: QuestionId,
    ) -> Result<DecisionResponse, ServerError> {
        if !matches!(
            caller.role_kind,
            RoleKind::Coordinator | RoleKind::PlanReviewer
        ) {
            return Err(ServerError::forbidden(
                "only the lead or plan reviewer may read plan decisions",
            ));
        }
        let plan_id = Self::require_plan_id(caller)?;
        let decisions = self.state.store.list_decisions(None, Some(plan_id)).await?;
        let decision = decisions.into_iter().find(|d| {
            matches!(
                d.subject,
                DecisionSubject::Clarification { question_id: qid } if qid == question_id
            )
        });
        Ok(DecisionResponse { decision })
    }

    async fn enforce_cybersecurity_scope(
        &self,
        run: &rookery_core::domain::run::Run,
        operation: &str,
        separately_authorized: bool,
        local_destination: bool,
    ) -> Result<(), ServerError> {
        let Some(scope_ref) = &run.scope else {
            return Err(ServerError::forbidden(
                "cybersecurity run missing approved scope reference",
            ));
        };
        let now = self.state.clock.now();
        let store_dyn: Arc<dyn Store> = self.state.store.clone();
        let scope = Scope::restore(store_dyn.as_ref(), scope_ref.scope_id, now)
            .await
            .map_err(ServerError::forbidden)?;
        let repo = {
            let cfg = self.state.config.read().await;
            cfg.machine
                .projects
                .get(&run.project)
                .and_then(|p| p.repository.as_ref())
                .map(|p| p.display().to_string())
                .or_else(|| scope.show().document.repositories.first().cloned())
                .unwrap_or_default()
        };
        let access = Access {
            scope: scope_ref.clone(),
            project: run.project.clone(),
            repository: repo,
            operation: operation.to_owned(),
            separately_authorized,
            environment: None,
            network: None,
            local_destination,
            started: run.created_at,
        };
        if !scope.allows(&access, now) {
            return Err(ServerError::forbidden(
                "operation denied by active cybersecurity scope",
            ));
        }
        Ok(())
    }
}

async fn verify_commit_in_workspace(
    root: &std::path::Path,
    commit: &rookery_core::ids::CommitSha,
) -> Result<(), ServerError> {
    if !root.exists() {
        return Err(ServerError::conflict("assigned workspace does not exist"));
    }
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(root)
        .arg("cat-file")
        .arg("-t")
        .arg(commit.as_str())
        .output()
        .await
        .map_err(|e| ServerError::internal(format!("git verification failed: {e}")))?;
    if !out.status.success() || String::from_utf8_lossy(&out.stdout).trim() != "commit" {
        return Err(ServerError::bad_request(format!(
            "commit `{commit}` does not exist in the assigned workspace"
        )));
    }
    Ok(())
}

async fn verify_current_commit(
    root: &std::path::Path,
    commit: &rookery_core::ids::CommitSha,
) -> Result<(), ServerError> {
    verify_commit_in_workspace(root, commit).await?;
    let out = tokio::process::Command::new("git")
        .arg("-C")
        .arg(root)
        .arg("rev-parse")
        .arg("--verify")
        .arg("HEAD^{commit}")
        .output()
        .await
        .map_err(|_| ServerError::internal("git HEAD verification failed"))?;
    if !out.status.success() || String::from_utf8_lossy(&out.stdout).trim() != commit.as_str() {
        return Err(ServerError::conflict(
            "submitted SHA is not the current workspace HEAD",
        ));
    }
    Ok(())
}

impl WorkerBroker {
    /// `ack_lead(plan_id, revision, coordinator_generation)`: a replacement
    /// lead acknowledges the exact plan state it takes over before any
    /// coordination (spec 7.3). A mismatch is a `Conflict`.
    pub async fn ack_lead(
        &self,
        caller: &WorkerScope,
        req: rookery_core::api::worker::AckLeadRequest,
    ) -> Result<Ack, ServerError> {
        self.state.scheduler.ack_lead(caller, &req).await?;
        Ok(Ack { ok: true })
    }
}

#[cfg(test)]
mod exact_commit_tests {
    use super::*;
    use std::process::Command;

    fn git(root: &std::path::Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .arg("-C")
            .arg(root)
            .args(args)
            .output()
            .unwrap();
        assert!(out.status.success(), "git command failed");
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    #[tokio::test]
    async fn review_sha_must_be_current_head_of_the_assigned_checkout() {
        let dir = tempfile::tempdir().unwrap();
        git(dir.path(), &["init", "-q"]);
        git(
            dir.path(),
            &[
                "-c",
                "user.name=Rookery Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-m",
                "first",
            ],
        );
        let first = git(dir.path(), &["rev-parse", "HEAD"]);
        git(
            dir.path(),
            &[
                "-c",
                "user.name=Rookery Test",
                "-c",
                "user.email=test@example.invalid",
                "commit",
                "--allow-empty",
                "-m",
                "second",
            ],
        );
        let second = git(dir.path(), &["rev-parse", "HEAD"]);
        let first = rookery_core::ids::CommitSha::new(first).unwrap();
        let second = rookery_core::ids::CommitSha::new(second).unwrap();
        assert!(verify_current_commit(dir.path(), &second).await.is_ok());
        assert!(verify_current_commit(dir.path(), &first).await.is_err());
    }
}
