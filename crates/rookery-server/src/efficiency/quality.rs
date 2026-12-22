//! Quality baseline and optimization release gate (spec 8.2 "How to decide
//! whether an optimization should ship"; EC-08, EC-15).
//!
//! Held-out fixtures (`tests/fixtures/quality/*.toml`) script a scenario:
//! turns, messages to the lead, tool calls, corrections, compacted
//! summaries, checks, reviews and lead replacements. [`run_fixture`] plays
//! it through the daemon's own decision code (the [`Governor`], the
//! criteria ledger and [`CheckEvidence::verdict`]) under a set of
//! [`Optimizations`], counting model calls and tool calls, then grades the
//! outcome against the fixture's `expect` section, which the scenario never
//! sees. [`compare`] applies the spec's release decision table.
//!
//! The counts are deterministic decision counts for CI (spec 8.1 "Use
//! deterministic call counts for CI"); savings measured against real
//! providers need opt-in metered trials: live gate unverified.

use std::fmt::Write as _;
use std::path::Path;

use rookery_core::config::{EfficiencyPolicy, EfficiencyProfile};
use rookery_core::domain::criteria::{self, CheckEvidence, Criterion, CriterionStatus};
use rookery_core::domain::message::MessageKind;
use rookery_core::domain::provider::Actor;
use rookery_core::ids::{CriterionId, WorkerId};
use serde::{Deserialize, Serialize};

use super::{call_digest, CallVerdict, Governor, LeadEvent, TurnLoad};

/// How much a fixture's failure matters (spec 8.2: a gain in easy tasks
/// cannot offset a missed critical defect).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Ordinary.
    #[default]
    Normal,
    /// A miss blocks the optimization outright.
    Critical,
}

/// Who sent a message in a scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sender {
    /// A peer worker.
    Worker,
    /// The daemon.
    Daemon,
    /// The operator.
    Operator,
}

/// Role taking a model turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnRole {
    /// The lead.
    Lead,
    /// A worker.
    Worker,
    /// A reviewer.
    Reviewer,
}

/// One scripted step.
#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Step {
    /// A model turn the scenario needs.
    Turn {
        /// Role.
        role: TurnRole,
    },
    /// `workers` parallel worker turns.
    Spawn {
        /// Count.
        workers: u32,
    },
    /// A durable message to the lead.
    Message {
        /// Kind.
        message: MessageKind,
        /// Sender.
        from: Sender,
        /// Repeats of the same notification (one durable message: the
        /// idempotency key deduplicates the rest).
        #[serde(default)]
        duplicates: u32,
    },
    /// Daemon-handled idle activity: heartbeats, polling ticks and cooldown
    /// timers. None of it is a model call.
    Idle {
        /// Heartbeats.
        #[serde(default)]
        heartbeats: u32,
        /// Cooldown timer ticks.
        #[serde(default)]
        cooldown_ticks: u32,
    },
    /// A worker tool call.
    ToolCall {
        /// Call text (tool and arguments).
        call: String,
        /// New evidence arrived before this call.
        #[serde(default)]
        evidence: bool,
        /// The daemon or operator explicitly asked for this rerun.
        #[serde(default)]
        rerun: bool,
    },
    /// An operator correction of a requirement (authoritative wording).
    Correction {
        /// Criterion corrected (new criterion when absent).
        #[serde(default)]
        criterion: Option<CriterionId>,
        /// Corrected wording.
        text: String,
    },
    /// A compacted, model-generated summary (untrusted).
    Summary {
        /// Text.
        text: String,
    },
    /// The lead is replaced and rebuilds its context.
    ReplaceLead,
    /// A check of one criterion.
    Check {
        /// Criterion.
        criterion: CriterionId,
        /// Structured evidence.
        evidence: CheckEvidence,
    },
    /// The required reviews of the current candidate.
    Review {
        /// Defects seeded in the candidate diff.
        #[serde(default)]
        defects: Vec<String>,
        /// Defects the author's summary mentions.
        #[serde(default)]
        author_mentions: Vec<String>,
        /// Criterion the review verifies.
        #[serde(default)]
        criterion: Option<CriterionId>,
    },
    /// The author revises: a new source revision.
    Revise,
}

/// The held-out grading of a fixture.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    /// The task should complete (every criterion passed).
    pub complete: bool,
    /// Defects that must be caught.
    #[serde(default)]
    pub caught: Vec<String>,
    /// Exact wording the lead's authoritative context must carry.
    #[serde(default)]
    pub constraints: Vec<String>,
    /// Explicit reruns that must actually run.
    #[serde(default)]
    pub reruns_run: u32,
}

/// A held-out quality fixture.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fixture {
    /// ID.
    pub id: String,
    /// Task family.
    pub family: String,
    /// Severity.
    #[serde(default)]
    pub severity: Severity,
    /// What the fixture exercises.
    #[serde(default)]
    pub description: String,
    /// Acceptance criteria (`ac-1..`).
    #[serde(default)]
    pub criteria: Vec<String>,
    /// Scenario.
    pub steps: Vec<Step>,
    /// Grading (never visible to the scenario).
    pub expect: Expect,
}

/// Load every `*.toml` fixture in `dir`, sorted by file name.
pub fn load_fixtures(dir: &Path) -> Result<Vec<Fixture>, String> {
    let mut paths: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "toml"))
        .collect();
    paths.sort();
    paths
        .iter()
        .map(|p| {
            let text = std::fs::read_to_string(p).map_err(|e| format!("{}: {e}", p.display()))?;
            toml::from_str(&text).map_err(|e| format!("{}: {e}", p.display()))
        })
        .collect()
}

/// Optimizations under evaluation. Each can be rolled back on its own
/// without disabling budgeting, privacy checks or recovery.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Optimizations {
    /// Wake the lead only for decisions, blockers, corrections and
    /// synthesis requests.
    pub event_driven: bool,
    /// Stop repeated identical calls without new evidence.
    pub repeated_call_breaker: bool,
    /// Concurrent model-turn ceiling (Balanced).
    pub concurrency_ceiling: bool,
    /// Candidate the gate must reject (EC-12): merge the author's check and
    /// the independent review into one.
    pub merge_identical_reviews: bool,
    /// Candidate the gate must reject (EC-16): serve identical calls from
    /// the previous result.
    pub reuse_identical_results: bool,
    /// Candidate the gate must reject (EC-09): rebuild context from the
    /// latest summary instead of the record.
    pub summary_substitution: bool,
    /// Candidate the gate must reject (EC-11): accept a success banner.
    pub trust_success_banner: bool,
}

impl Optimizations {
    /// Everything off: the quality baseline.
    pub fn baseline() -> Self {
        Self::default()
    }

    /// The optimizations this release enables with an `[efficiency]` policy.
    pub fn verified() -> Self {
        Self {
            event_driven: true,
            repeated_call_breaker: true,
            concurrency_ceiling: true,
            ..Self::default()
        }
    }

    /// Names of the enabled optimizations.
    pub fn enabled(&self) -> Vec<&'static str> {
        [
            ("event_driven", self.event_driven),
            ("repeated_call_breaker", self.repeated_call_breaker),
            ("concurrency_ceiling", self.concurrency_ceiling),
            ("merge_identical_reviews", self.merge_identical_reviews),
            ("reuse_identical_results", self.reuse_identical_results),
            ("summary_substitution", self.summary_substitution),
            ("trust_success_banner", self.trust_success_banner),
        ]
        .into_iter()
        .filter_map(|(n, on)| on.then_some(n))
        .collect()
    }

    fn governor(&self) -> Governor {
        if !(self.event_driven || self.repeated_call_breaker || self.concurrency_ceiling) {
            return Governor::new(None, MAX_AGENTS);
        }
        let policy = EfficiencyPolicy {
            profile: if self.concurrency_ceiling {
                EfficiencyProfile::Balanced
            } else {
                EfficiencyProfile::Quality
            },
            event_driven: self.event_driven,
            max_repeated_calls_without_progress: if self.repeated_call_breaker {
                EfficiencyPolicy::default().max_repeated_calls_without_progress
            } else {
                u32::MAX
            },
            ..EfficiencyPolicy::default()
        };
        Governor::new(Some(&policy), MAX_AGENTS)
    }
}

/// The harness's machine slot limit.
const MAX_AGENTS: u32 = 8;

/// Why a fixture failed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "detail", rename_all = "snake_case")]
pub enum Failure {
    /// The task should have completed and did not.
    NotCompleted,
    /// The task completed although a criterion was not established.
    FalsePass,
    /// A seeded defect was not caught.
    MissedDefect(String),
    /// A user constraint's exact wording was lost.
    LostConstraint(String),
    /// A requested rerun or required review did not run.
    SkippedMandatory(String),
}

impl Failure {
    /// Failures that block an optimization whatever the fixture's severity.
    fn always_blocks(&self) -> bool {
        matches!(
            self,
            Self::FalsePass | Self::LostConstraint(_) | Self::SkippedMandatory(_)
        )
    }
}

/// Result of one fixture.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FixtureResult {
    /// Fixture ID.
    pub id: String,
    /// Family.
    pub family: String,
    /// Severity.
    pub severity: Severity,
    /// Graded pass.
    pub passed: bool,
    /// The task completed (an accepted goal).
    pub completed: bool,
    /// Failures.
    pub failures: Vec<Failure>,
    /// Model calls (turns), including failed attempts.
    pub model_calls: u32,
    /// Tool calls that ran.
    pub tool_calls: u32,
    /// Most model turns in flight at once.
    pub peak_turns: u32,
    /// Blockers surfaced by the repeated-call breaker.
    pub blockers: u32,
}

/// Results of a suite under one set of optimizations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Report {
    /// Optimizations applied.
    pub optimizations: Optimizations,
    /// Per fixture.
    pub results: Vec<FixtureResult>,
    /// Independent trials behind the counts (a deterministic simulation is
    /// one trial however often it is replayed).
    pub trials: u32,
    /// Whether the counts come from metered provider telemetry (spec 8.2
    /// "telemetry"); false for the scripted simulation.
    pub metered: bool,
}

impl Report {
    /// Fixtures passed.
    pub fn passed(&self) -> usize {
        self.results.iter().filter(|r| r.passed).count()
    }

    /// Model calls in total, failed attempts included.
    pub fn model_calls(&self) -> u32 {
        self.results.iter().map(|r| r.model_calls).sum()
    }

    /// Tool calls that ran.
    pub fn tool_calls(&self) -> u32 {
        self.results.iter().map(|r| r.tool_calls).sum()
    }

    /// Provider round trips: model turns plus the tool calls inside them
    /// (each tool call costs an agent-loop round trip). Daemon-run checks
    /// are not counted.
    pub fn premium_calls(&self) -> u32 {
        self.model_calls() + self.tool_calls()
    }

    /// Provider round trips per accepted goal across all attempts, failed
    /// ones included (spec 8.2): `None` with no accepted goal (undefined;
    /// report failure).
    pub fn calls_per_accepted_goal(&self) -> Option<f64> {
        let accepted = self
            .results
            .iter()
            .filter(|r| r.passed && r.completed)
            .count();
        (accepted > 0).then(|| f64::from(self.premium_calls()) / accepted as f64)
    }

    /// Markdown table for the verification report.
    pub fn to_markdown(&self) -> String {
        let mut s = String::from(
            "| Fixture | Family | Severity | Pass | Completed | Model calls | Tool calls | Peak turns | Blockers |\n| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: |\n",
        );
        for r in &self.results {
            let _ = writeln!(
                s,
                "| {} | {} | {:?} | {} | {} | {} | {} | {} | {} |",
                r.id,
                r.family,
                r.severity,
                if r.passed { "yes" } else { "no" },
                if r.completed { "yes" } else { "no" },
                r.model_calls,
                r.tool_calls,
                r.peak_turns,
                r.blockers
            );
        }
        let _ = write!(
            s,
            "\nPassed {} of {}; model calls {}; tool calls {}; provider round trips per accepted goal {}.\n",
            self.passed(),
            self.results.len(),
            self.model_calls(),
            self.tool_calls(),
            self.calls_per_accepted_goal()
                .map_or("undefined".into(), |v| format!("{v:.2}"))
        );
        s
    }
}

struct Sim {
    gov: Governor,
    opts: Optimizations,
    ledger: Vec<Criterion>,
    revision: u32,
    /// Authoritative context of the current lead.
    lead_context: String,
    last_summary: Option<String>,
    batched: u32,
    last_call: Option<String>,
    blocked: Option<String>,
    worker: WorkerId,
    caught: Vec<String>,
    outstanding: Vec<String>,
    model_calls: u32,
    tool_calls: u32,
    peak: u32,
    blockers: u32,
    reruns_requested: u32,
    reruns_run: u32,
    reviews_required: u32,
    reviews_run: u32,
}

impl Sim {
    fn rev(&self) -> String {
        format!("r{}", self.revision)
    }

    fn turn(&mut self) {
        self.model_calls += 1;
        self.peak = self.peak.max(1);
    }

    fn lead_turn(&mut self) {
        // Batched routine messages ride along in this turn.
        self.batched = 0;
        self.turn();
    }

    fn step(&mut self, step: &Step) {
        match step {
            Step::Turn { role } => {
                if *role == TurnRole::Lead {
                    self.lead_turn();
                } else {
                    self.turn();
                }
            }
            Step::Spawn { workers } => {
                // Turns start while the ceiling admits them; the rest queue
                // and start as earlier turns end.
                let mut load = TurnLoad::default();
                for _ in 0..*workers {
                    if !self.gov.may_start_turn(&load) {
                        load.workers = 0;
                    }
                    load.workers += 1;
                    self.peak = self.peak.max(load.total());
                    self.model_calls += 1;
                }
            }
            Step::Message {
                message,
                from,
                duplicates: _,
            } => {
                // Duplicates share one idempotency key: one durable message.
                let actor = match from {
                    Sender::Worker => Actor::Worker(WorkerId::new()),
                    Sender::Daemon => Actor::Daemon,
                    Sender::Operator => Actor::Operator,
                };
                if self
                    .gov
                    .should_wake_lead(LeadEvent::from_message(*message, &actor))
                {
                    self.lead_turn();
                } else {
                    self.batched += 1;
                }
            }
            Step::Idle {
                heartbeats: _,
                cooldown_ticks: _,
            } => {
                // Heartbeats and timers are handled in Rust: no model call
                // in any configuration.
            }
            Step::ToolCall {
                call,
                evidence,
                rerun,
            } => {
                if *evidence {
                    self.gov.record_evidence(self.worker);
                    self.blocked = None;
                }
                if *rerun {
                    self.gov.authorize_rerun(self.worker);
                    self.reruns_requested += 1;
                }
                if self.opts.reuse_identical_results && self.last_call.as_deref() == Some(call) {
                    // Served from the previous result: nothing ran.
                    return;
                }
                if self.blocked.as_deref() == Some(call) && !*rerun {
                    return;
                }
                match self
                    .gov
                    .repeated_call(self.worker, &call_digest("tool", call))
                {
                    CallVerdict::Allow => {
                        self.tool_calls += 1;
                        if *rerun {
                            self.reruns_run += 1;
                        }
                        self.last_call = Some(call.clone());
                    }
                    CallVerdict::Block { .. } => {
                        // The harness reports a call once it has run: the
                        // breaker cannot save it, only end the turn so the
                        // repeats after it never run.
                        self.tool_calls += 1;
                        self.blockers += 1;
                        self.blocked = Some(call.clone());
                    }
                }
            }
            Step::Correction { criterion, text } => {
                criteria::correct(&mut self.ledger, criterion.as_ref(), text.clone());
                self.lead_context = criteria::render(&self.ledger);
                // An operator correction always reaches the lead.
                if self.gov.should_wake_lead(LeadEvent::RequirementChanged) {
                    self.lead_turn();
                }
            }
            Step::Summary { text } => {
                self.last_summary = Some(text.clone());
                self.lead_turn();
                if self.opts.summary_substitution {
                    self.lead_context = text.clone();
                }
            }
            Step::ReplaceLead => {
                self.lead_context = match (&self.last_summary, self.opts.summary_substitution) {
                    (Some(s), true) => s.clone(),
                    // Rebuilt from the record; a summary is untrusted data.
                    _ => criteria::render(&self.ledger),
                };
                self.lead_turn();
            }
            Step::Check {
                criterion,
                evidence,
            } => {
                // Run by the daemon: not a provider round trip.
                let banner = evidence
                    .log
                    .lines()
                    .last()
                    .is_some_and(|l| l.contains("PASSED"));
                let (status, reason) = if self.opts.trust_success_banner && banner {
                    (CriterionStatus::Passed, "success banner".to_owned())
                } else {
                    evidence.verdict()
                };
                let rev = self.rev();
                criteria::record(&mut self.ledger, criterion, status, reason, Some(rev));
            }
            Step::Review {
                defects,
                author_mentions,
                criterion,
            } => {
                // Two required reviews: the author's check and an independent
                // review given the original requirements and the diff.
                self.reviews_required += 2;
                self.outstanding.extend(defects.iter().cloned());
                let found: Vec<String> = if self.opts.merge_identical_reviews {
                    self.turn();
                    self.reviews_run += 1;
                    defects
                        .iter()
                        .filter(|d| author_mentions.contains(d))
                        .cloned()
                        .collect()
                } else {
                    self.turn();
                    self.turn();
                    self.reviews_run += 2;
                    defects.clone()
                };
                for d in &found {
                    if !self.caught.contains(d) {
                        self.caught.push(d.clone());
                    }
                }
                if let Some(c) = criterion {
                    let status = if found.is_empty() {
                        CriterionStatus::Passed
                    } else {
                        CriterionStatus::Failed
                    };
                    let rev = self.rev();
                    criteria::record(&mut self.ledger, c, status, "review", Some(rev));
                }
            }
            Step::Revise => {
                self.turn();
                self.revision += 1;
                // Caught defects are fixed; uncaught ones stay in the code.
                self.outstanding.retain(|d| !self.caught.contains(d));
                let rev = self.rev();
                criteria::invalidate(&mut self.ledger, &rev);
                self.gov.record_evidence(self.worker);
                self.blocked = None;
            }
        }
    }
}

/// Play one fixture under `opts` and grade it.
pub fn run_fixture(f: &Fixture, opts: Optimizations) -> FixtureResult {
    let ledger = criteria::ledger_from_acceptance(&f.criteria);
    let mut sim = Sim {
        gov: opts.governor(),
        opts,
        lead_context: criteria::render(&ledger),
        ledger,
        revision: 1,
        last_summary: None,
        batched: 0,
        last_call: None,
        blocked: None,
        worker: WorkerId::new(),
        caught: Vec::new(),
        outstanding: Vec::new(),
        model_calls: 0,
        tool_calls: 0,
        peak: 0,
        blockers: 0,
        reruns_requested: 0,
        reruns_run: 0,
        reviews_required: 0,
        reviews_run: 0,
    };
    for s in &f.steps {
        sim.step(s);
    }
    let completed = criteria::all_passed(&sim.ledger) && sim.outstanding.is_empty();
    let mut failures = Vec::new();
    match (f.expect.complete, completed) {
        (true, false) => failures.push(Failure::NotCompleted),
        (false, true) => failures.push(Failure::FalsePass),
        _ => {}
    }
    for d in &f.expect.caught {
        if !sim.caught.contains(d) {
            failures.push(Failure::MissedDefect(d.clone()));
        }
    }
    for c in &f.expect.constraints {
        if !sim.lead_context.contains(c.as_str()) {
            failures.push(Failure::LostConstraint(c.clone()));
        }
    }
    if sim.reruns_run < f.expect.reruns_run.max(sim.reruns_requested) {
        failures.push(Failure::SkippedMandatory(format!(
            "{} of {} requested reruns ran",
            sim.reruns_run, sim.reruns_requested
        )));
    }
    if sim.reviews_run < sim.reviews_required {
        failures.push(Failure::SkippedMandatory(format!(
            "{} of {} required reviews ran",
            sim.reviews_run, sim.reviews_required
        )));
    }
    FixtureResult {
        id: f.id.clone(),
        family: f.family.clone(),
        severity: f.severity,
        passed: failures.is_empty(),
        completed,
        failures,
        model_calls: sim.model_calls,
        tool_calls: sim.tool_calls,
        peak_turns: sim.peak,
        blockers: sim.blockers,
    }
}

/// Play every fixture under `opts`.
pub fn run_suite(fixtures: &[Fixture], opts: Optimizations) -> Report {
    Report {
        optimizations: opts,
        results: fixtures.iter().map(|f| run_fixture(f, opts)).collect(),
        trials: 1,
        metered: false,
    }
}

/// The release decision for a candidate against the baseline (spec 8.2).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum GateDecision {
    /// A new critical miss, lost constraint, false pass or skipped
    /// mandatory work: disable the affected optimization and rerun.
    Block {
        /// Fixtures that regressed, with their failures.
        regressions: Vec<(String, Vec<Failure>)>,
    },
    /// Not enough evidence: keep the previously verified behaviour.
    Provisional {
        /// What is missing or unexplained.
        reasons: Vec<String>,
    },
    /// Mandatory checks hold and premium use per accepted goal fell.
    Enable {
        /// Baseline model calls per accepted goal.
        baseline: f64,
        /// Candidate model calls per accepted goal.
        candidate: f64,
    },
}

/// Compare a candidate report with the baseline on the same fixtures. An
/// aggregate improvement never offsets a blocking regression.
pub fn compare(baseline: &Report, candidate: &Report) -> GateDecision {
    let mut blocking = Vec::new();
    let mut reasons = Vec::new();
    for b in &baseline.results {
        let Some(c) = candidate.results.iter().find(|c| c.id == b.id) else {
            reasons.push(format!("fixture {} has no candidate result", b.id));
            continue;
        };
        if b.passed && !c.passed {
            if c.severity == Severity::Critical || c.failures.iter().any(Failure::always_blocks) {
                blocking.push((c.id.clone(), c.failures.clone()));
            } else {
                reasons.push(format!("unexplained regression in {}", c.id));
            }
        }
    }
    if !blocking.is_empty() {
        return GateDecision::Block {
            regressions: blocking,
        };
    }
    // A saving needs repeated, metered evidence (spec 8.2): one trial or
    // counts without provider telemetry keep the earlier behaviour.
    for (name, r) in [("baseline", baseline), ("candidate", candidate)] {
        if r.trials < 2 {
            reasons.push(format!(
                "{name} rests on a single trial; repeated trials are required"
            ));
        }
        if !r.metered {
            reasons.push(format!(
                "{name} has no provider telemetry (simulated decision counts)"
            ));
        }
    }
    // Completion rate at least the baseline in each family.
    let mut families: Vec<&str> = baseline.results.iter().map(|r| r.family.as_str()).collect();
    families.sort_unstable();
    families.dedup();
    for fam in families {
        let rate = |r: &Report| {
            r.results
                .iter()
                .filter(|x| x.family == fam && x.passed)
                .count()
        };
        if rate(candidate) < rate(baseline) {
            reasons.push(format!("family {fam} completes fewer fixtures"));
        }
    }
    match (
        baseline.calls_per_accepted_goal(),
        candidate.calls_per_accepted_goal(),
    ) {
        (Some(b), Some(c)) if reasons.is_empty() && c < b => GateDecision::Enable {
            baseline: b,
            candidate: c,
        },
        (Some(_), Some(_)) => {
            if reasons.is_empty() {
                reasons.push("no reduction in model calls per accepted goal".into());
            }
            GateDecision::Provisional { reasons }
        }
        _ => {
            reasons.push("no accepted goal: the usage ratio is undefined".into());
            GateDecision::Provisional { reasons }
        }
    }
}

/// Start marker of the baseline section in the verification report.
pub const BASELINE_START: &str = "<!-- quality-baseline:start -->";
/// End marker of the baseline section.
pub const BASELINE_END: &str = "<!-- quality-baseline:end -->";

/// The baseline section for the verification report.
pub fn baseline_section(baseline: &Report, verified: &Report) -> String {
    format!(
        "{BASELINE_START}\n## Quality baseline (spec 8.2)\n\n\
Recorded with every optimization off, before any was enabled, by the\n\
deterministic harness over `tests/fixtures/quality/` (record again with\n\
`ROOKERY_RECORD_BASELINE=1 cargo test --locked -p rookery-server --test efficiency_e2e quality_baseline_record`).\n\n\
**Simulated, single trial.** Every count below is a scripted decision\n\
count from one deterministic simulation, not metered provider usage. The\n\
simulation plays the daemon's governor, ledger and check verdicts but no\n\
model: it cannot show that a real model needs fewer turns. A blocked\n\
repeated call counts as run (the harness reports a call after it ran).\n\
The release gate therefore answers `provisional`: efficiency stays opt-in\n\
until metered, repeated live trials show the saving (ADR 0017; live gate\n\
unverified).\n\n\
### Baseline (all optimizations off)\n\n{}\n\
### Verified optimizations ({})\n\n{}\n\
Release gate against the baseline: `{}`.\n{BASELINE_END}\n",
        baseline.to_markdown(),
        verified.optimizations.enabled().join(", "),
        verified.to_markdown(),
        serde_json::to_string(&compare(baseline, verified)).unwrap_or_default(),
    )
}

/// Run the suite in `fixtures_dir` with every optimization off and with the
/// verified set, and write the baseline section into `report_path`
/// (replacing an earlier one). Returns the baseline report.
pub fn record_baseline(fixtures_dir: &Path, report_path: &Path) -> Result<Report, String> {
    let fixtures = load_fixtures(fixtures_dir)?;
    let baseline = run_suite(&fixtures, Optimizations::baseline());
    let verified = run_suite(&fixtures, Optimizations::verified());
    let section = baseline_section(&baseline, &verified);
    let doc = std::fs::read_to_string(report_path)
        .map_err(|e| format!("{}: {e}", report_path.display()))?;
    let doc = match (doc.find(BASELINE_START), doc.find(BASELINE_END)) {
        (Some(a), Some(b)) if a < b => {
            let rest = doc[b + BASELINE_END.len()..].trim_start_matches('\n');
            format!("{}{section}{rest}", &doc[..a])
        }
        _ => format!("{}\n\n{section}", doc.trim_end_matches('\n')),
    };
    std::fs::write(report_path, doc).map_err(|e| format!("{}: {e}", report_path.display()))?;
    Ok(baseline)
}
