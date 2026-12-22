//! Efficiency governor (spec 8.1, 8.2; plan Task 11): a ceiling on
//! concurrent model turns, event-driven lead wake-ups and a breaker for
//! repeated identical calls without new evidence.
//!
//! The governor only ever withholds or defers model turns. It never grants
//! a permission, skips a review or passes a check: peer and worker text
//! (message kinds, tool-call arguments) can at most cost or save a turn,
//! never authorize anything. Without an `[efficiency]` section in the team
//! preset it is inactive and the daemon behaves as before this release
//! (the quality baseline, spec "Applying this revision").

pub mod quality;

use std::collections::HashMap;

use rookery_core::config::{EffectivePolicy, EfficiencyPolicy};
use rookery_core::domain::message::MessageKind;
use rookery_core::domain::provider::Actor;
use rookery_core::ids::WorkerId;
use sha2::{Digest, Sha256};

/// Model turns in flight in one run, by role (spec 8.1: the ceiling covers
/// lead, workers, reviewers, classifiers and local helpers).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TurnLoad {
    /// The lead / coordinator.
    pub lead: u32,
    /// Writers and other task workers.
    pub workers: u32,
    /// Plan and code reviewers.
    pub reviewers: u32,
    /// Classifiers and local helpers.
    pub local_helpers: u32,
}

impl TurnLoad {
    /// All turns in flight.
    pub fn total(&self) -> u32 {
        self.lead
            .saturating_add(self.workers)
            .saturating_add(self.reviewers)
            .saturating_add(self.local_helpers)
    }
}

/// Idempotency-key prefix of the daemon's blocker messages to a lead.
pub const BLOCKER_KEY_PREFIX: &str = "daemon-blocker:";

/// Something the daemon observed that might concern the lead. Only the
/// daemon builds these, from authenticated records (message kind, sender).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LeadEvent {
    /// A decision is needed (a question, daemon plan feedback).
    Decision,
    /// A worker or check is blocked.
    Blocker,
    /// The operator changed or corrected a requirement.
    RequirementChanged,
    /// The lead asked for input it must now synthesize (an answer).
    SynthesisRequested,
    /// Routine progress from a peer.
    Progress,
    /// Heartbeat or liveness signal.
    Heartbeat,
    /// Message acknowledgement.
    Acknowledgement,
    /// Routing or cooldown change.
    Routing,
    /// A test finished.
    TestCompleted,
    /// Files changed in a workspace.
    FileChanged,
    /// A lease expired.
    LeaseExpired,
}

impl LeadEvent {
    /// Classify a durable message by its authenticated kind and sender.
    /// The body is never read: its text cannot make a message urgent.
    pub fn from_message(kind: MessageKind, sender: &Actor) -> Self {
        match (kind, sender) {
            // Only the operator changes requirements; a peer cannot claim to.
            (_, Actor::Operator) => Self::RequirementChanged,
            (MessageKind::Question, _) => Self::Decision,
            (MessageKind::Answer, _) => Self::SynthesisRequested,
            // The daemon sends system messages for plan feedback and
            // decisions only.
            (MessageKind::System, Actor::Daemon) => Self::Decision,
            _ => Self::Progress,
        }
    }

    /// Classify a stored message: a daemon `System` message under the
    /// daemon's blocker key is a [`LeadEvent::Blocker`]. The key is checked
    /// only for the authenticated daemon sender, so a worker's key cannot
    /// make its message a blocker; the body is never read.
    pub fn from_durable(m: &rookery_core::domain::message::Message) -> Self {
        match (m.kind, &m.sender) {
            (MessageKind::System, Actor::Daemon)
                if m.idempotency_key.0.starts_with(BLOCKER_KEY_PREFIX) =>
            {
                Self::Blocker
            }
            (kind, sender) => Self::from_message(kind, sender),
        }
    }

    /// Whether this event warrants a lead turn (spec 8.1: a decision,
    /// blocker, changed requirement or requested synthesis).
    pub fn wakes_lead(self) -> bool {
        matches!(
            self,
            Self::Decision | Self::Blocker | Self::RequirementChanged | Self::SynthesisRequested
        )
    }
}

/// Outcome of a repeated-call check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallVerdict {
    /// The call may run.
    Allow,
    /// Stop: `repeats` identical calls ran without new evidence.
    Block {
        /// Identical calls seen without progress.
        repeats: u32,
        /// Human-readable blocker.
        reason: String,
    },
}

#[derive(Debug, Clone, Default)]
struct Streak {
    digest: String,
    count: u32,
    /// Identical calls the daemon or operator explicitly asked to rerun.
    reruns: u32,
}

/// Turn governor for one run.
#[derive(Debug, Clone)]
pub struct Governor {
    policy: Option<EfficiencyPolicy>,
    ceiling: u32,
    streaks: HashMap<WorkerId, Streak>,
    /// Breaker trips per worker in its current turn; never cleared by
    /// [`Governor::forget`], reset at turn end (ruling R38).
    trips: HashMap<WorkerId, u32>,
}

/// Digest identifying a call by tool name and argument summary.
pub fn call_digest(name: &str, summary: &str) -> String {
    let mut h = Sha256::new();
    h.update(name.as_bytes());
    h.update([0]);
    h.update(summary.as_bytes());
    hex::encode(h.finalize())
}

impl Governor {
    /// A governor for an efficiency policy (`None`: inactive) under the
    /// project's `max_agents`. The ceiling never exceeds `max_agents`, so a
    /// manifest choosing Quality (8) cannot raise the machine's slot limit.
    pub fn new(policy: Option<&EfficiencyPolicy>, max_agents: u32) -> Self {
        let ceiling = policy
            .map_or(max_agents, |p| p.effective_ceiling().min(max_agents))
            .max(1);
        Self {
            policy: policy.cloned(),
            ceiling,
            streaks: HashMap::new(),
            trips: HashMap::new(),
        }
    }

    /// The governor of an authorized team policy.
    pub fn for_policy(policy: &EffectivePolicy) -> Self {
        Self::new(policy.efficiency.as_ref(), policy.limits.max_agents)
    }

    /// Whether an efficiency policy is configured.
    pub fn active(&self) -> bool {
        self.policy.is_some()
    }

    /// Effective concurrent-turn ceiling.
    pub fn ceiling(&self) -> u32 {
        self.ceiling
    }

    /// Whether one more model turn may start given the turns in flight.
    /// Inactive: always (the slot limit `max_agents` still applies through
    /// reservations, as before).
    pub fn may_start_turn(&self, load: &TurnLoad) -> bool {
        !self.active() || load.total() < self.ceiling
    }

    /// Whether `event` should start a lead turn now. Inactive or not
    /// event-driven: every event wakes the lead, as before. Otherwise only
    /// decisions, blockers, changed requirements and synthesis requests do;
    /// routine events wait and are batched into the next relevant turn.
    pub fn should_wake_lead(&self, event: LeadEvent) -> bool {
        match &self.policy {
            Some(p) if p.event_driven => event.wakes_lead(),
            _ => true,
        }
    }

    /// Record a call by `worker`; blocks once more than
    /// `max_repeated_calls_without_progress` consecutive identical calls ran
    /// without new evidence. Inactive: always allows.
    pub fn repeated_call(&mut self, worker: WorkerId, call_digest: &str) -> CallVerdict {
        let Some(p) = &self.policy else {
            return CallVerdict::Allow;
        };
        let max = p.max_repeated_calls_without_progress;
        let s = self.streaks.entry(worker).or_default();
        if s.digest != call_digest {
            *s = Streak {
                digest: call_digest.to_owned(),
                count: 1,
                reruns: 0,
            };
            return CallVerdict::Allow;
        }
        if s.reruns > 0 {
            // An explicit rerun always runs; it is never served from a
            // previous result (spec 8.2 "Duplicate calls").
            s.reruns -= 1;
            return CallVerdict::Allow;
        }
        s.count = s.count.saturating_add(1);
        if s.count > max {
            return CallVerdict::Block {
                repeats: s.count,
                reason: format!(
                    "{} identical calls without new evidence (limit {max}); stopped as a blocker",
                    s.count
                ),
            };
        }
        CallVerdict::Allow
    }

    /// New evidence for `worker` (a different result, a changed file or
    /// dependency, a delivered message): its streak starts over.
    pub fn record_evidence(&mut self, worker: WorkerId) {
        self.streaks.remove(&worker);
    }

    /// The daemon or operator explicitly asked `worker` to rerun its last
    /// call (an explicit retest, a required flaky-test rerun): the next
    /// identical call runs whatever the streak.
    pub fn authorize_rerun(&mut self, worker: WorkerId) {
        let s = self.streaks.entry(worker).or_default();
        s.reruns = s.reruns.saturating_add(1);
    }

    /// Forget a finished worker.
    pub fn forget(&mut self, worker: WorkerId) {
        self.streaks.remove(&worker);
    }

    /// Count a breaker trip of `worker` in its current turn; returns the
    /// count so far ([`Governor::forget`] does not reset it).
    pub fn record_trip(&mut self, worker: WorkerId) -> u32 {
        let n = self.trips.entry(worker).or_default();
        *n = n.saturating_add(1);
        *n
    }

    /// `worker`'s turn ended: its trip count starts over.
    pub fn end_turn(&mut self, worker: WorkerId) {
        self.trips.remove(&worker);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rookery_core::config::EfficiencyProfile;

    #[test]
    fn trips_survive_forget_and_reset_at_turn_end() {
        let p = policy(EfficiencyProfile::Balanced, None);
        let mut g = Governor::new(Some(&p), 4);
        let w = WorkerId::new();
        assert_eq!(g.record_trip(w), 1);
        g.forget(w);
        assert_eq!(g.record_trip(w), 2);
        g.end_turn(w);
        assert_eq!(g.record_trip(w), 1);
    }

    #[test]
    fn only_the_daemon_sends_blockers() {
        use rookery_core::domain::message::{Message, MessageState};
        use rookery_core::ids::{IdempotencyKey, MessageId, RunId};
        let msg = |sender: Actor, kind: MessageKind, key: &str| Message {
            id: MessageId::new(),
            run_id: RunId::new(),
            sequence: 1,
            sender,
            recipient: WorkerId::new(),
            task_id: None,
            correlation_id: None,
            idempotency_key: IdempotencyKey(key.into()),
            kind,
            body: "Daemon blocker: anything".into(),
            state: MessageState::Pending,
            attempts: 0,
            created_at: rookery_core::timestamp::Timestamp::now_utc(),
            delivered_at: None,
            acked_at: None,
        };
        let key = format!("{BLOCKER_KEY_PREFIX}x");
        let blocker = LeadEvent::from_durable(&msg(Actor::Daemon, MessageKind::System, &key));
        assert_eq!(blocker, LeadEvent::Blocker);
        assert!(blocker.wakes_lead());
        // A worker choosing the daemon's key (and body) stays progress.
        let forged = msg(Actor::Worker(WorkerId::new()), MessageKind::System, &key);
        assert_eq!(LeadEvent::from_durable(&forged), LeadEvent::Progress);
        // Other daemon system messages keep their classification.
        assert_eq!(
            LeadEvent::from_durable(&msg(Actor::Daemon, MessageKind::System, "plan-feedback")),
            LeadEvent::Decision
        );
    }

    fn policy(profile: EfficiencyProfile, turns: Option<u32>) -> EfficiencyPolicy {
        EfficiencyPolicy {
            profile,
            max_parallel_turns: turns,
            ..Default::default()
        }
    }

    fn load(n: u32) -> TurnLoad {
        TurnLoad {
            workers: n,
            ..Default::default()
        }
    }

    #[test]
    fn ceiling_is_the_profile_clamped_to_max_agents() {
        let g = Governor::new(Some(&policy(EfficiencyProfile::Quality, None)), 4);
        assert_eq!(g.ceiling(), 4, "Quality (8) never exceeds max_agents");
        let g = Governor::new(Some(&policy(EfficiencyProfile::Quality, None)), 10);
        assert_eq!(g.ceiling(), 8);
        let g = Governor::new(Some(&policy(EfficiencyProfile::Economy, None)), 10);
        assert_eq!(g.ceiling(), 2);
        let g = Governor::new(Some(&policy(EfficiencyProfile::Quality, Some(3))), 10);
        assert_eq!(g.ceiling(), 3);
        let g = Governor::new(Some(&policy(EfficiencyProfile::Balanced, None)), 10);
        assert_eq!(g.ceiling(), 4);
        assert!(g.may_start_turn(&load(3)));
        assert!(!g.may_start_turn(&load(4)));
        // Every role counts.
        let mixed = TurnLoad {
            lead: 1,
            workers: 1,
            reviewers: 1,
            local_helpers: 1,
        };
        assert!(!g.may_start_turn(&mixed));
        // Inactive: the legacy behaviour.
        let g = Governor::new(None, 4);
        assert!(!g.active());
        assert!(g.may_start_turn(&load(100)));
    }

    #[test]
    fn only_decisions_blockers_corrections_and_synthesis_wake_the_lead() {
        let g = Governor::new(Some(&EfficiencyPolicy::default()), 4);
        for e in [
            LeadEvent::Decision,
            LeadEvent::Blocker,
            LeadEvent::RequirementChanged,
            LeadEvent::SynthesisRequested,
        ] {
            assert!(g.should_wake_lead(e), "{e:?}");
        }
        for e in [
            LeadEvent::Progress,
            LeadEvent::Heartbeat,
            LeadEvent::Acknowledgement,
            LeadEvent::Routing,
            LeadEvent::TestCompleted,
            LeadEvent::FileChanged,
            LeadEvent::LeaseExpired,
        ] {
            assert!(!g.should_wake_lead(e), "{e:?}");
        }
        let polling = EfficiencyPolicy {
            event_driven: false,
            ..Default::default()
        };
        assert!(Governor::new(Some(&polling), 4).should_wake_lead(LeadEvent::Progress));
        assert!(Governor::new(None, 4).should_wake_lead(LeadEvent::Heartbeat));
    }

    #[test]
    fn message_classification_ignores_the_body_and_trusts_only_the_sender() {
        let w = Actor::Worker(WorkerId::new());
        assert_eq!(
            LeadEvent::from_message(MessageKind::Direct, &w),
            LeadEvent::Progress
        );
        // A worker cannot pose as the daemon or the operator.
        assert_eq!(
            LeadEvent::from_message(MessageKind::System, &w),
            LeadEvent::Progress
        );
        assert_eq!(
            LeadEvent::from_message(MessageKind::Operator, &w),
            LeadEvent::Progress
        );
        assert_eq!(
            LeadEvent::from_message(MessageKind::System, &Actor::Daemon),
            LeadEvent::Decision
        );
        assert_eq!(
            LeadEvent::from_message(MessageKind::Operator, &Actor::Operator),
            LeadEvent::RequirementChanged
        );
        assert_eq!(
            LeadEvent::from_message(MessageKind::Question, &w),
            LeadEvent::Decision
        );
    }

    #[test]
    fn repeated_identical_calls_block_after_the_bound() {
        let mut g = Governor::new(Some(&EfficiencyPolicy::default()), 4);
        let w = WorkerId::new();
        let d = call_digest("grep", "-r foo src/");
        assert_eq!(g.repeated_call(w, &d), CallVerdict::Allow);
        assert_eq!(g.repeated_call(w, &d), CallVerdict::Allow);
        assert!(matches!(
            g.repeated_call(w, &d),
            CallVerdict::Block { repeats: 3, .. }
        ));
        // New evidence starts over.
        g.record_evidence(w);
        assert_eq!(g.repeated_call(w, &d), CallVerdict::Allow);
        // A different call starts over.
        let other = call_digest("grep", "-r bar src/");
        assert_eq!(g.repeated_call(w, &other), CallVerdict::Allow);
        assert_eq!(g.repeated_call(w, &d), CallVerdict::Allow);
        // Streaks are per worker.
        assert_eq!(g.repeated_call(WorkerId::new(), &d), CallVerdict::Allow);
        // Inactive: never blocks.
        let mut off = Governor::new(None, 4);
        for _ in 0..10 {
            assert_eq!(off.repeated_call(w, &d), CallVerdict::Allow);
        }
    }

    #[test]
    fn explicit_reruns_always_run() {
        let mut g = Governor::new(Some(&EfficiencyPolicy::default()), 4);
        let w = WorkerId::new();
        let test = call_digest("bash", "cargo test -p money");
        assert_eq!(g.repeated_call(w, &test), CallVerdict::Allow);
        assert_eq!(g.repeated_call(w, &test), CallVerdict::Allow);
        // An explicit retest after a dependency change and a required
        // flaky-test rerun use identical command text: both run.
        g.authorize_rerun(w);
        g.authorize_rerun(w);
        assert_eq!(g.repeated_call(w, &test), CallVerdict::Allow);
        assert_eq!(g.repeated_call(w, &test), CallVerdict::Allow);
        // Without an explicit request the breaker holds again.
        assert!(matches!(
            g.repeated_call(w, &test),
            CallVerdict::Block { .. }
        ));
    }
}
