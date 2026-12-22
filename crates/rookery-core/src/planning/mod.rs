//! Pure planning workflow for trusted daemon state. Persist successful updates
//! atomically with the corresponding revisions, questions, findings and decisions.
//! Authenticate callers before supplying actor IDs. Never load state from workers.
mod validate;
use crate::{
    api::worker::{Alternative, SubmitPlanRequest, SubmitPlanReviewRequest},
    config::{EffectivePolicy, PlanApproval, PlanReviewConfig},
    domain::*,
    ids::*,
    redact::redact,
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
pub use validate::{planner_output, reviewer_output, validate_content};

/// Bounded, sanitized validation or state-machine failure.
pub type Result<T> = std::result::Result<T, &'static str>;
/// Read-only planner instructions.
pub const PLANNER: &str = include_str!("planner.txt");
/// Read-only independent review instructions.
pub const REVIEWER: &str = include_str!("reviewer.txt");

/// Normalize goal intake. Dry runs and resuming approved plans may omit a goal.
pub fn goal(
    input: Option<&str>,
    dry_run: bool,
    approved_plan: Option<PlanId>,
) -> Result<Option<String>> {
    match input.map(str::trim).filter(|s| !s.is_empty()) {
        Some(_) if approved_plan.is_some() => Err("choose a goal or approved plan"),
        Some(s) if s.len() <= 65536 => Ok(Some(redact(s).into_owned())),
        None if dry_run || approved_plan.is_some() => Ok(None),
        _ => Err("a bounded nonempty goal is required"),
    }
}

/// Preserve any already-required review, regardless of per-run flags.
pub fn needs_review(
    config: &PlanReviewConfig,
    revision: &PlanRevision,
    ambiguous: bool,
    mandatory: bool,
) -> bool {
    let auto = ambiguous && config.auto_on_ambiguous_goal
        || revision
            .content
            .tasks
            .iter()
            .any(|t| t.complexity >= config.auto_min_complexity || t.risk >= RiskLevel::High);
    mandatory
        || [config.mode, revision.basis.review_mode]
            .iter()
            .any(|m| match m {
                PlanReviewMode::On => true,
                PlanReviewMode::Auto => auto,
                PlanReviewMode::Off => false,
            })
}

/// Narrow the router's qualified, policy-filtered list, preserving ranking
/// within a provider preference. A waiver must be recorded separately.
pub fn independent_reviewer<'a>(
    lead: &RouteEntry,
    qualified: &[&'a RouteEntry],
    config: &PlanReviewConfig,
) -> Option<&'a RouteEntry> {
    qualified
        .iter()
        .copied()
        .filter(|r| {
            r.id != lead.id
                && r.profile != lead.profile
                && r.model != lead.model
                && r.verification.is_verified()
                && r.capabilities.contains(&ModelCapability::Review)
                && config.candidate_routes.contains(&r.id)
        })
        .min_by_key(|r| config.prefer_distinct_provider && lead.provider == r.provider)
}

/// Read-only review payload. Scheduling, permissions and private history are excluded.
#[derive(Debug, Serialize)]
pub struct ReviewInput<'a> {
    /// Instructions for the independent reviewer.
    pub instructions: &'static str,
    /// Exact goal, constraints, content, and digest.
    pub revision: &'a PlanRevision,
    /// Previous challenges with responses.
    pub findings: &'a [ReviewFinding],
    /// Previously answered questions and open clarifications.
    pub questions: &'a [ClarificationQuestion],
}

/// Durable planning records a [`Debate`] is rebuilt from after a daemon
/// restart (see [`Debate::restore`]).
#[derive(Clone, Debug)]
pub struct DebateParts {
    /// The stored plan.
    pub plan: Plan,
    /// The lead that holds the plan now.
    pub lead: WorkerId,
    /// Stored revisions, oldest first.
    pub revisions: Vec<PlanRevision>,
    /// Stored findings with their responses.
    pub findings: Vec<ReviewFinding>,
    /// Stored clarifications with their answers.
    pub questions: Vec<ClarificationQuestion>,
    /// Stored operator decisions.
    pub decisions: Vec<Decision>,
    /// The run's plan-review mode: a run-level `On` keeps review mandatory.
    pub review_mode: PlanReviewMode,
}

/// A checkpoint of trusted planning state. Only the daemon can create approvals.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Debate {
    plan: Plan,
    lead: WorkerId,
    reviewer: Option<WorkerId>,
    revisions: Vec<PlanRevision>,
    findings: Vec<ReviewFinding>,
    questions: Vec<ClarificationQuestion>,
    alternatives: Vec<(RevisionNumber, Alternative)>,
    decisions: Vec<Decision>,
    mandatory: bool,
    required: bool,
    reviewed: Option<RevisionNumber>,
    independently_low_risk: Option<RevisionNumber>,
    spent: u64,
    deadline: Option<Timestamp>,
    budget: u64,
    rounds: u32,
    reserved: u64,
}

impl Debate {
    /// Start a review series. Limits cannot exceed the authorized team/project caps.
    pub fn new(
        policy: &EffectivePolicy,
        lead: WorkerId,
        mandatory: bool,
        budget: u64,
        now: Timestamp,
    ) -> Self {
        Self {
            plan: Plan {
                id: PlanId::new(),
                project: policy.project.clone(),
                team: policy.team.clone(),
                state: PlanState::Draft,
                current_revision: RevisionNumber(0),
                review_rounds: 0,
                created_at: now,
                updated_at: now,
            },
            lead,
            reviewer: None,
            revisions: vec![],
            findings: vec![],
            questions: vec![],
            alternatives: vec![],
            decisions: vec![],
            mandatory,
            required: mandatory,
            reviewed: None,
            independently_low_risk: None,
            spent: 0,
            deadline: None,
            budget: budget.min(policy.limits.max_estimated_api_usd_micros),
            rounds: policy
                .plan_review
                .max_rounds
                .min(policy.limits.max_plan_review_rounds),
            reserved: 0,
        }
    }
    /// Rebuild planning state from its durable records after a restart.
    /// What was only in memory fails closed: a review in progress is
    /// interrupted (nothing of it counts), an approving verdict is not
    /// durable so a required review is earned again, no independent risk
    /// assessment is kept, and the spent review budget starts from the
    /// recorded rounds only.
    pub fn restore(policy: &EffectivePolicy, parts: DebateParts, now: Timestamp) -> Self {
        let DebateParts {
            plan,
            lead,
            revisions,
            findings,
            questions,
            decisions,
            review_mode,
        } = parts;
        let mut debate = Self::new(
            policy,
            lead,
            policy.plan_review.mode == PlanReviewMode::On || review_mode == PlanReviewMode::On,
            policy.limits.max_estimated_api_usd_micros,
            now,
        );
        debate.mandatory |= revisions.iter().any(|r| {
            r.basis.scope.is_some()
                && r.content
                    .tasks
                    .iter()
                    .any(|t| t.risk >= RiskLevel::High || t.complexity == ComplexityBand::Critical)
        });
        debate.required = match revisions.last() {
            Some(latest) => needs_review(&policy.plan_review, latest, false, debate.mandatory),
            None => debate.mandatory,
        };
        debate.plan = plan;
        debate.revisions = revisions;
        debate.findings = findings;
        debate.questions = questions;
        debate.decisions = decisions;
        let interrupted = debate.plan.state == PlanState::Reviewing;
        if interrupted {
            debate.plan.review_rounds = debate.plan.review_rounds.saturating_sub(1);
        }
        if interrupted || (debate.plan.state == PlanState::Ready && debate.required) {
            let _ = debate.change(PlanState::ReviewPending, now);
        }
        debate
    }
    /// Current plan state.
    pub fn plan(&self) -> &Plan {
        &self.plan
    }
    /// Most recent immutable revision.
    pub fn latest(&self) -> Result<&PlanRevision> {
        self.revisions.last().ok_or("no revision")
    }
    /// Debate history including lead responses.
    pub fn findings(&self) -> &[ReviewFinding] {
        &self.findings
    }
    /// Persisted operator choices.
    pub fn decisions(&self) -> &[Decision] {
        &self.decisions
    }
    /// Clarifications with the same stable IDs used by the durable operator API.
    pub fn questions(&self) -> &[ClarificationQuestion] {
        &self.questions
    }
    /// The assigned lead.
    pub fn lead(&self) -> WorkerId {
        self.lead
    }
    /// The reviewer assigned to the review in progress, if any.
    pub fn reviewer(&self) -> Option<WorkerId> {
        self.reviewer
    }
    /// Hand the lead role to a replacement (spec 7.3). The daemon calls this
    /// only after fencing the previous lead. Revisions, findings, questions,
    /// decisions and approvals are kept; the previous lead can no longer
    /// propose, respond or ask.
    pub fn replace_lead(&mut self, lead: WorkerId) -> Result<()> {
        if lead == self.lead || self.reviewer == Some(lead) {
            return Err("replacement lead must be a distinct, non-reviewing worker");
        }
        self.lead = lead;
        Ok(())
    }
    /// Interrupt the review in progress because its reviewer lost capacity
    /// (spec 7.3). Nothing of the partial review counts: no finding is
    /// recorded and approval is never granted. The round is returned (the
    /// reviewer gave no verdict), the reserved cost stays spent, and the plan
    /// goes back to `ReviewPending` for an independent replacement on the
    /// same revision.
    pub fn interrupt_review(&mut self, worker: WorkerId, now: Timestamp) -> Result<()> {
        if self.reviewer != Some(worker) || self.plan.state != PlanState::Reviewing {
            return Err("unassigned reviewer");
        }
        self.reviewer = None;
        self.spent = self.spent.saturating_add(self.reserved);
        self.reserved = 0;
        self.reviewed = None;
        self.plan.review_rounds = self.plan.review_rounds.saturating_sub(1);
        self.change(PlanState::ReviewPending, now)
    }
    /// Group only real blockers, without repeating answered questions after restart.
    pub fn blockers(&self) -> Vec<&ClarificationQuestion> {
        self.questions
            .iter()
            .filter(|q| q.blocking && q.answer.is_none())
            .collect()
    }
    fn change(&mut self, state: PlanState, now: Timestamp) -> Result<()> {
        self.plan.state = self
            .plan
            .state
            .transition(state)
            .map_err(|_| "illegal plan transition")?;
        self.plan.updated_at = now;
        Ok(())
    }
    fn check_policy(&self, p: &EffectivePolicy) -> Result<()> {
        if self.plan.project != p.project
            || self.plan.team != p.team
            || self.latest()?.basis.policy_version != p.version
        {
            return Err("policy changed");
        }
        Ok(())
    }
    /// Accept an assigned lead draft. The daemon supplies the trusted basis.
    pub fn propose(
        &mut self,
        actor: WorkerId,
        json: &str,
        basis: PlanBasis,
        policy: &EffectivePolicy,
        ambiguous: bool,
        now: Timestamp,
    ) -> Result<()> {
        if actor != self.lead
            || basis.policy_version != policy.version
            || self.plan.project != policy.project
            || self.plan.team != policy.team
            || basis.goal.trim().is_empty()
        {
            return Err("unauthorized lead or basis");
        }
        if self.reviewer.is_some() || !self.blockers().is_empty() {
            return Err("finish review or answer blockers first");
        }
        let draft = planner_output(json, self.plan.current_revision)?;
        let number = RevisionNumber(
            self.plan
                .current_revision
                .0
                .checked_add(1)
                .ok_or("revision limit")?,
        );
        let revision = PlanRevision::new(
            self.plan.id,
            number,
            basis,
            draft.content,
            Actor::Worker(actor),
            now,
        );
        if self.plan.state != PlanState::Draft && self.plan.state != PlanState::Revised {
            self.change(PlanState::Revised, now)?;
        }
        if revision.basis.scope.is_some()
            && revision
                .content
                .tasks
                .iter()
                .any(|t| t.risk >= RiskLevel::High || t.complexity == ComplexityBand::Critical)
        {
            self.mandatory = true;
        }
        self.required = needs_review(&policy.plan_review, &revision, ambiguous, self.mandatory);
        self.reviewed = None;
        self.plan.current_revision = number;
        self.revisions.push(revision);
        self.change(
            if self.required {
                PlanState::ReviewPending
            } else {
                PlanState::Ready
            },
            now,
        )
    }
    /// Explicit operator request for another review, within the same caps.
    pub fn request_review(&mut self, now: Timestamp) -> Result<()> {
        self.latest()?;
        if self.reviewer.is_some() || !self.blockers().is_empty() {
            return Err("review or clarification already pending");
        }
        self.change(PlanState::ReviewPending, now)?;
        self.required = true;
        self.reviewed = None;
        Ok(())
    }
    /// Pass a worker only after independent_reviewer and atomic slot/budget reservation.
    pub fn begin(
        &mut self,
        worker: Option<WorkerId>,
        policy: &EffectivePolicy,
        estimate: u64,
        now: Timestamp,
    ) -> Result<ReviewInput<'_>> {
        self.check_policy(policy)?;
        let worker = worker
            .filter(|w| *w != self.lead)
            .ok_or("no independent reviewer, await operator")?;
        if self.plan.review_rounds >= self.rounds {
            return Err("review cap reached, operator decision required");
        }
        if estimate > self.budget.saturating_sub(self.spent) || self.spent > self.budget {
            return Err("review budget exhausted");
        }
        let seconds = policy
            .plan_review
            .max_wall_seconds
            .min(policy.limits.max_plan_review_seconds);
        let deadline = self
            .deadline
            .unwrap_or_else(|| now.add(std::time::Duration::from_secs(seconds.into())));
        if now >= deadline {
            return Err("review timeout");
        }
        self.change(PlanState::Reviewing, now)?;

        self.deadline = Some(deadline);
        self.reserved = estimate;
        self.plan.review_rounds += 1;
        self.reviewer = Some(worker);
        Ok(ReviewInput {
            instructions: REVIEWER,
            revision: self.latest()?,
            findings: &self.findings,
            questions: &self.questions,
        })
    }
    /// Finish or interrupt a review. Failed attempts consume a round and their cost.
    pub fn finish(
        &mut self,
        worker: WorkerId,
        output: Option<&str>,
        actual: Option<u64>,
        now: Timestamp,
    ) -> Result<()> {
        if self.reviewer != Some(worker) || self.plan.state != PlanState::Reviewing {
            return Err("unassigned reviewer");
        }
        self.reviewer = None;
        let cost = actual.unwrap_or(self.reserved);
        self.spent = self.spent.saturating_add(cost);
        let report = if self.deadline.is_none_or(|d| now >= d) {
            Err("review timeout")
        } else if cost > self.reserved || self.spent > self.budget {
            Err("review spending overrun")
        } else {
            output
                .ok_or("review canceled")
                .and_then(|json| reviewer_output(json, self.latest()?))
        };
        let report = match report {
            Ok(r) => r,
            Err(e) => {
                self.change(PlanState::ReviewPending, now)?;
                return Err(e);
            }
        };
        for f in report.findings {
            self.findings.push(ReviewFinding {
                id: FindingId::new(),
                plan_id: self.plan.id,
                revision: report.revision,
                severity: f.severity,
                section_or_task: f.section_or_task,
                evidence: f.evidence,
                suggested_change: f.suggested_change,
                disposition: FindingDisposition::Open,
                response: None,
                created_at: now,
            });
        }
        for q in report.clarifications {
            if self
                .questions
                .iter()
                .any(|old| old.question.trim() == q.question.trim())
            {
                continue;
            }
            self.questions.push(ClarificationQuestion {
                id: QuestionId::new(),
                plan_id: self.plan.id,
                revision: report.revision,
                question: q.question,
                why_needed: q.why_needed,
                options: q.options,
                recommended_default: q.recommended_default,
                blocking: q.blocking,
                answer: None,
                created_at: now,
            });
        }
        self.alternatives.extend(
            report
                .alternatives
                .into_iter()
                .map(|a| (report.revision, a)),
        );
        let state = if !self.blockers().is_empty() {
            PlanState::WaitingClarification
        } else if report.verdict == ReviewVerdict::Approve {
            self.reviewed = Some(report.revision);
            PlanState::Ready
        } else {
            PlanState::Revised
        };
        self.change(state, now)
    }

    /// Record a lead response. Disagreement can never grant approval.
    pub fn respond(
        &mut self,
        worker: WorkerId,
        id: FindingId,
        disposition: FindingDisposition,
        response: &str,
    ) -> Result<()> {
        if worker != self.lead
            || response.trim().is_empty()
            || matches!(&disposition,FindingDisposition::Rejected(reason) if reason.trim().is_empty())
        {
            return Err("assigned lead and reason required");
        }
        let f = self
            .findings
            .iter_mut()
            .find(|f| {
                f.id == id && f.revision == self.plan.current_revision && f.response.is_none()
            })
            .ok_or("missing, stale or answered finding")?;
        f.disposition = match disposition {
            FindingDisposition::Rejected(reason) => {
                FindingDisposition::Rejected(redact(&reason).into_owned())
            }
            d => d,
        };
        f.response = Some(redact(response).into_owned());
        Ok(())
    }
    fn record(&mut self, subject: DecisionSubject, text: &str, now: Timestamp) {
        self.decisions.push(Decision {
            id: DecisionId::new(),
            plan_id: Some(self.plan.id),
            run_id: None,
            subject,
            summary: redact(text).into_owned(),
            decided_by: Actor::Operator,
            decided_at: now,
        });
    }
    /// Operator API only. A changed answer requires a new revision.
    pub fn answer(&mut self, id: QuestionId, text: &str, now: Timestamp) -> Result<()> {
        if text.trim().is_empty() || self.plan.state.is_terminal() {
            return Err("invalid answer");
        }
        let q = self
            .questions
            .iter_mut()
            .find(|q| q.id == id && q.answer.is_none())
            .ok_or("unknown or answered question")?;
        q.answer = Some(Answer {
            text: redact(text).into_owned(),
            answered_by: Actor::Operator,
            answered_at: now,
        });
        self.record(
            DecisionSubject::Clarification { question_id: id },
            text,
            now,
        );
        if self.blockers().is_empty() && self.plan.state == PlanState::WaitingClarification {
            self.change(PlanState::Revised, now)?;
        }
        Ok(())
    }
    /// Operator API only. A waiver cannot bypass mandatory review or pending issues.
    pub fn waive(&mut self, reason: &str, now: Timestamp) -> Result<()> {
        if self.mandatory
            || reason.trim().is_empty()
            || !self.blockers().is_empty()
            || self.plan.state != PlanState::ReviewPending
            || self.findings.iter().any(|f| {
                f.revision == self.plan.current_revision && f.severity == FindingSeverity::Blocking
            })
        {
            return Err("review cannot be waived");
        }
        self.change(PlanState::Ready, now)?;
        self.record(
            DecisionSubject::Other,
            &format!("waive review of {}: {reason}", self.plan.current_revision),
            now,
        );
        self.required = false;
        Ok(())
    }
    /// Cancel or reject the plan. Pending reviews cannot later complete.
    pub fn cancel(&mut self, reason: &str, now: Timestamp) -> Result<()> {
        self.change(PlanState::Canceled, now)?;
        self.reviewer = None;
        self.record(DecisionSubject::Other, reason, now);
        Ok(())
    }
    fn check(
        &self,
        current: &PlanBasis,
        approval: &Approval,
        policy: &EffectivePolicy,
    ) -> Result<()> {
        self.check_policy(policy)?;
        let revision = self.latest()?;
        if !revision.verify_digest()
            || revision.basis != *current
            || revision.plan_id != self.plan.id
            || revision.revision != self.plan.current_revision
            || !approval.authorizes(&revision.digest)
            || !matches!(approval.subject,ApprovalSubject::PlanRevision{plan_id,revision:r,..} if plan_id==self.plan.id && r==revision.revision)
        {
            return Err("stale or missing plan approval");
        }
        if self.required && self.reviewed != Some(revision.revision) || !self.blockers().is_empty()
        {
            return Err("review or clarification pending");
        }
        match approval.resolved_by {
            Some(Actor::Operator) => Ok(()),
            Some(Actor::Daemon)
                if policy.limits.plan_approval == PlanApproval::RiskBased
                    && self.independently_low_risk == Some(revision.revision)
                    && !self.mandatory
                    && current.scope.is_none()
                    && revision.content.tasks.iter().all(|t| {
                        t.risk == RiskLevel::Low && t.complexity == ComplexityBand::Simple
                    }) =>
            {
                Ok(())
            }
            _ => Err("operator decision required"),
        }
    }
    /// Bind the independently classified maximum risk to this revision.
    /// The daemon computes it from policy and task evidence, never planner labels alone.
    pub fn classify_risk(&mut self, revision: RevisionNumber, risk: RiskLevel) -> Result<()> {
        if self.latest()?.revision != revision {
            return Err("stale risk assessment");
        }
        self.independently_low_risk = (risk == RiskLevel::Low).then_some(revision);
        if risk >= RiskLevel::High && self.latest()?.basis.scope.is_some() {
            self.mandatory = true;
            self.required = true;
        }
        Ok(())
    }
    /// Accept an exact, current approval from the trusted store.
    pub fn approve(
        &mut self,
        current: &PlanBasis,
        approval: &Approval,
        policy: &EffectivePolicy,
        now: Timestamp,
    ) -> Result<()> {
        self.check(current, approval, policy)?;
        self.change(PlanState::Approved, now)
    }
    /// Recheck before every writer. Scope and action permissions remain separate.
    pub fn check_writer(
        &self,
        current: &PlanBasis,
        approval: &Approval,
        policy: &EffectivePolicy,
    ) -> Result<()> {
        if !self.plan.state.permits_writers() {
            return Err("plan not approved");
        }
        self.check(current, approval, policy)
    }
}

/// Allowed actions for a separate, read-only reviewer. No command, spawn,
/// approval, data export or edit capability is represented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReviewerAction {
    /// Fetch current approved inputs.
    ReadPlan,
    /// Submit the structured verdict for the assigned revision.
    SubmitReview,
}
impl Debate {
    /// Guard the reviewer MCP channel using the authenticated worker and exact object.
    pub fn reviewer_allowed(
        &self,
        worker: WorkerId,
        plan: PlanId,
        revision: RevisionNumber,
        _action: ReviewerAction,
    ) -> bool {
        self.reviewer == Some(worker)
            && self.plan.state == PlanState::Reviewing
            && self.plan.id == plan
            && self.plan.current_revision == revision
    }
    /// Ask an operator to resolve only unresolved blocking disagreements at the cap.
    pub fn disagreements(&self) -> Vec<&ReviewFinding> {
        self.findings
            .iter()
            .filter(|f| {
                f.revision == self.plan.current_revision
                    && f.severity == FindingSeverity::Blocking
                    && self.plan.review_rounds >= self.rounds
                    && self.reviewed != Some(f.revision)
            })
            .collect()
    }
    /// Record a lead clarification even when independent review is disabled.
    pub fn ask(
        &mut self,
        worker: WorkerId,
        q: crate::api::worker::NewClarification,
        now: Timestamp,
    ) -> Result<QuestionId> {
        self.latest()?;
        if worker != self.lead
            || q.question.trim().is_empty()
            || q.why_needed.trim().is_empty()
            || self
                .questions
                .iter()
                .any(|old| old.question.trim() == q.question.trim())
            || !matches!(
                self.plan.state,
                PlanState::Ready | PlanState::WaitingClarification | PlanState::Revised
            )
        {
            return Err("duplicate or unauthorized question");
        }
        if q.blocking && self.plan.state != PlanState::WaitingClarification {
            if self.plan.state == PlanState::Ready {
                self.change(PlanState::Revised, now)?;
            }
            self.change(PlanState::WaitingClarification, now)?;
        }
        let id = QuestionId::new();
        self.questions.push(ClarificationQuestion {
            id,
            plan_id: self.plan.id,
            revision: self.plan.current_revision,
            question: redact(&q.question).into_owned(),
            why_needed: redact(&q.why_needed).into_owned(),
            options: q.options.iter().map(|s| redact(s).into_owned()).collect(),
            recommended_default: q.recommended_default.map(|s| redact(&s).into_owned()),
            blocking: q.blocking,
            answer: None,
            created_at: now,
        });
        Ok(id)
    }
}
