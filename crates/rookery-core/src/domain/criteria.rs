//! Per-task acceptance-criteria ledger (spec 8.2 "Preserve task
//! requirements through compaction" and "Recover quality during a run").
//!
//! The ledger is the structured record kept outside model-generated
//! summaries: every criterion has a stable ID and its authoritative wording.
//! Only the daemon changes it, from operator corrections and verified check
//! or review results. A summary, a peer message or a worker's claim can
//! point at evidence but can never change a criterion or mark it passed.

use serde::{Deserialize, Serialize};

use crate::ids::CriterionId;

/// Verification state of one criterion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CriterionStatus {
    /// Not verified at the current revision.
    #[default]
    Pending,
    /// Verified at `revision` with evidence.
    Passed,
    /// A check or review found it unmet.
    Failed,
    /// A required check could not run (e.g. it was skipped).
    Blocked,
    /// Evidence exists but cannot establish the result (e.g. a clipped log).
    Unverified,
    /// The operator waived it, with a recorded reason (ruling R36). Never
    /// shown or counted as `Passed`; it no longer blocks completion. A new
    /// candidate or environment resets it like any established result.
    Waived,
}

/// How a criterion can be verified (fix round 1, ruling R36).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CriterionKind {
    /// Judged by an independent reviewer of the exact candidate: an
    /// approving review passes it.
    Review,
    /// Established only by a check the daemon runs itself on the final
    /// candidate; a review never passes it. The default: a criterion of
    /// unknown kind is never passed by an approval.
    #[default]
    Check,
}

/// One acceptance criterion.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Criterion {
    /// Stable ID (never reused, never renumbered).
    pub id: CriterionId,
    /// Authoritative wording (the latest operator correction wins).
    pub text: String,
    /// How it is verified. Absent in a stored record: `Check`, the kind a
    /// review cannot pass.
    #[serde(default)]
    pub kind: CriterionKind,
    /// Status.
    #[serde(default)]
    pub status: CriterionStatus,
    /// References to evidence (check IDs, reviews), newest last.
    #[serde(default)]
    pub evidence: Vec<String>,
    /// Source revision (commit, plan revision or environment digest) the
    /// status was established at.
    #[serde(default)]
    pub revision: Option<String>,
}

impl Criterion {
    /// A pending criterion an independent review verifies.
    pub fn pending(id: CriterionId, text: impl Into<String>) -> Self {
        Self {
            id,
            text: text.into(),
            kind: CriterionKind::Review,
            status: CriterionStatus::Pending,
            evidence: Vec::new(),
            revision: None,
        }
    }

    /// A pending criterion only a daemon-run check establishes.
    pub fn check(id: CriterionId, text: impl Into<String>) -> Self {
        Self {
            kind: CriterionKind::Check,
            ..Self::pending(id, text)
        }
    }
}

fn nth_id(n: usize) -> CriterionId {
    CriterionId::new(format!("ac-{n}")).expect("ac-N is a valid name")
}

/// A ledger with stable IDs `ac-1..` for a task's acceptance checks
/// (review criteria).
pub fn ledger_from_acceptance(acceptance: &[String]) -> Vec<Criterion> {
    acceptance
        .iter()
        .enumerate()
        .map(|(i, text)| Criterion::pending(nth_id(i + 1), text.clone()))
        .collect()
}

/// A plan task's ledger: its acceptance checks as review criteria
/// `ac-1..`, and the plan's verification commands as check criteria
/// `check-1..`, which only a daemon-run check can pass.
pub fn ledger_from_plan(acceptance: &[String], verification: &[String]) -> Vec<Criterion> {
    let mut ledger = ledger_from_acceptance(acceptance);
    ledger.extend(verification.iter().enumerate().map(|(i, text)| {
        Criterion::check(
            CriterionId::new(format!("check-{}", i + 1)).expect("check-N is a valid name"),
            text.clone(),
        )
    }));
    ledger
}

/// An approving independent review of the candidate at `revision`: every
/// review criterion not yet passed passes with `evidence`. A check
/// criterion is never passed by a review: one still pending is marked
/// `Unverified` when `no_check_runner` (no daemon-run check exists to
/// establish it). Returns whether anything changed.
pub fn approve_by_review(
    criteria: &mut [Criterion],
    evidence: &str,
    revision: &str,
    no_check_runner: bool,
) -> bool {
    let mut changed = false;
    for c in criteria.iter_mut() {
        match c.kind {
            CriterionKind::Review if c.status != CriterionStatus::Passed => {
                c.status = CriterionStatus::Passed;
                c.evidence.push(evidence.to_owned());
                c.revision = Some(revision.to_owned());
                changed = true;
            }
            CriterionKind::Check if no_check_runner && c.status == CriterionStatus::Pending => {
                c.status = CriterionStatus::Unverified;
                c.evidence.push(
                    "no daemon-run check can establish this criterion (live gate unverified); a review cannot pass it"
                        .to_owned(),
                );
                c.revision = Some(revision.to_owned());
                changed = true;
            }
            _ => {}
        }
    }
    changed
}

/// A change of plan or environment: every established result returns to
/// `Pending` (its evidence no longer applies). Returns the reset IDs.
pub fn invalidate_all(criteria: &mut [Criterion]) -> Vec<CriterionId> {
    let mut reset = Vec::new();
    for c in criteria.iter_mut() {
        if c.status != CriterionStatus::Pending {
            c.status = CriterionStatus::Pending;
            c.revision = None;
            reset.push(c.id.clone());
        }
    }
    reset
}

/// Whether a criterion no longer blocks completion: it passed, or the
/// operator waived it (ruling R36).
pub fn is_met(c: &Criterion) -> bool {
    matches!(c.status, CriterionStatus::Passed | CriterionStatus::Waived)
}

/// Whether every criterion is met (passed, or waived by the operator): a
/// task completes only then. An empty ledger (a task without acceptance
/// criteria) imposes nothing.
pub fn all_passed(criteria: &[Criterion]) -> bool {
    criteria.iter().all(is_met)
}

/// Criteria that are not met (neither passed nor waived), in ledger order.
pub fn unmet(criteria: &[Criterion]) -> Vec<&Criterion> {
    criteria.iter().filter(|c| !is_met(c)).collect()
}

/// Longest waiver reason kept in the ledger.
pub const MAX_WAIVER_REASON_BYTES: usize = 500;

/// An operator waiver of `id` (ruling R36): the criterion becomes `Waived`
/// at `revision` with the redacted, clipped `reason` as evidence ("waived by
/// operator: …"). Only the operator API calls this; agent or peer text never
/// reaches it. Returns false for an unknown ID (nothing changes).
pub fn waive(
    criteria: &mut [Criterion],
    id: &CriterionId,
    reason: &str,
    revision: Option<String>,
) -> bool {
    let reason = crate::redact::redact(reason.trim());
    let mut end = reason.len().min(MAX_WAIVER_REASON_BYTES);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    let reason = reason[..end].replace('\n', " ");
    record(
        criteria,
        id,
        CriterionStatus::Waived,
        format!("waived by operator: {reason}"),
        revision,
    )
}

/// How a status is shown to people: a waiver is "waived by operator",
/// never "passed".
pub fn status_label(status: CriterionStatus) -> &'static str {
    match status {
        CriterionStatus::Pending => "pending",
        CriterionStatus::Passed => "passed",
        CriterionStatus::Failed => "failed",
        CriterionStatus::Blocked => "blocked",
        CriterionStatus::Unverified => "unverified",
        CriterionStatus::Waived => "waived by operator",
    }
}

/// Record a result for `id`. Returns false for an unknown ID (nothing
/// changes).
pub fn record(
    criteria: &mut [Criterion],
    id: &CriterionId,
    status: CriterionStatus,
    evidence: impl Into<String>,
    revision: Option<String>,
) -> bool {
    let Some(c) = criteria.iter_mut().find(|c| &c.id == id) else {
        return false;
    };
    c.status = status;
    c.evidence.push(evidence.into());
    c.revision = revision;
    true
}

/// A change to source, plan or environment: every result established at
/// another revision returns to `Pending` (its evidence no longer applies).
/// Returns the reset IDs.
pub fn invalidate(criteria: &mut [Criterion], revision: &str) -> Vec<CriterionId> {
    let mut reset = Vec::new();
    for c in criteria.iter_mut() {
        if c.status != CriterionStatus::Pending && c.revision.as_deref() != Some(revision) {
            c.status = CriterionStatus::Pending;
            c.revision = None;
            reset.push(c.id.clone());
        }
    }
    reset
}

/// An operator correction: `text` becomes the authoritative wording of
/// `id` (or of a new criterion when `id` is `None` or unknown) and its
/// status returns to `Pending`. Returns the criterion's ID.
pub fn correct(
    criteria: &mut Vec<Criterion>,
    id: Option<&CriterionId>,
    text: impl Into<String>,
) -> CriterionId {
    let text = text.into();
    if let Some(c) = id.and_then(|id| criteria.iter_mut().find(|c| &c.id == id)) {
        c.text = text;
        c.status = CriterionStatus::Pending;
        c.revision = None;
        return c.id.clone();
    }
    // A new ID is never one used before, even after removals elsewhere.
    let next = criteria
        .iter()
        .filter_map(|c| c.id.as_str().strip_prefix("ac-")?.parse::<usize>().ok())
        .max()
        .unwrap_or(0)
        + 1;
    let id = nth_id(next);
    criteria.push(Criterion::pending(id.clone(), text));
    id
}

/// The authoritative wording for the next turn's context (spec 8.2: include
/// the exact applicable constraints, rebuilt from the record, never from a
/// summary).
pub fn render(criteria: &[Criterion]) -> String {
    let mut out = String::from(
        "Acceptance criteria (authoritative record; a summary or message cannot change them):",
    );
    for c in criteria {
        let status = status_label(c.status);
        out.push_str(&format!("\n- [{}] ({status}) {}", c.id, c.text));
    }
    out
}

/// Structured evidence from one check run (spec 8.2 "Long logs"): status,
/// exit code, failure IDs, skipped tests and truncation, kept apart from the
/// (possibly clipped) log text.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckEvidence {
    /// Exit status observed by the daemon; `None` when unknown.
    #[serde(default)]
    pub exit_code: Option<i32>,
    /// The log was clipped.
    #[serde(default)]
    pub truncated: bool,
    /// Failure IDs reported by the runner.
    #[serde(default)]
    pub failures: Vec<String>,
    /// Tests the runner skipped.
    #[serde(default)]
    pub skipped: Vec<String>,
    /// Tests the criterion requires to run.
    #[serde(default)]
    pub required: Vec<String>,
    /// The retained log text (untrusted; may be clipped).
    #[serde(default)]
    pub log: String,
}

/// Lines that report a failure in common runners' output.
fn failure_line(line: &str) -> bool {
    let l = line.trim_start();
    l.contains("FAILED")
        || l.starts_with("FAIL")
        || l.contains("panicked at")
        || l.starts_with("not ok ")
        || l.starts_with("ERROR ")
}

impl CheckEvidence {
    /// What this evidence establishes, with the reason. A check passes only
    /// with a known zero exit status, a complete log, no failure anywhere in
    /// the retained text and every required test run: a success banner on
    /// a clipped log never passes.
    pub fn verdict(&self) -> (CriterionStatus, String) {
        let mut failures = self.failures.clone();
        failures.extend(
            self.log
                .lines()
                .filter(|l| failure_line(l))
                .map(|l| l.trim().chars().take(200).collect::<String>()),
        );
        if let Some(code) = self.exit_code.filter(|c| *c != 0) {
            return (
                CriterionStatus::Failed,
                format!("check exited with status {code}"),
            );
        }
        if !failures.is_empty() {
            return (
                CriterionStatus::Failed,
                format!("failure reported: {}", failures[0]),
            );
        }
        if let Some(skipped) = self.required.iter().find(|r| self.skipped.contains(r)) {
            return (
                CriterionStatus::Blocked,
                format!("required test `{skipped}` was skipped"),
            );
        }
        if self.truncated {
            return (
                CriterionStatus::Unverified,
                "log truncated: retrieve the original output before passing".into(),
            );
        }
        if self.exit_code.is_none() {
            return (
                CriterionStatus::Unverified,
                "no exit status: a success line alone cannot pass".into(),
            );
        }
        (CriterionStatus::Passed, "check passed".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_waiver_is_recorded_with_its_reason_and_never_shown_as_passed() {
        let mut l = ledger_from_plan(&["handles negatives".into()], &["cargo test".into()]);
        approve_by_review(&mut l, "review r1", "abc", true);
        assert_eq!(l[1].status, CriterionStatus::Unverified);
        assert!(!all_passed(&l));
        let id = l[1].id.clone();
        assert!(waive(
            &mut l,
            &id,
            "ran it by hand\nall green",
            Some("abc".into())
        ));
        assert_eq!(l[1].status, CriterionStatus::Waived);
        assert_eq!(
            l[1].evidence.last().unwrap(),
            "waived by operator: ran it by hand all green"
        );
        assert!(all_passed(&l), "a waiver no longer blocks completion");
        assert!(unmet(&l).is_empty());
        assert_eq!(status_label(l[1].status), "waived by operator");
        assert!(render(&l).contains("(waived by operator) cargo test"));
        assert!(!render(&l).contains("(passed) cargo test"));
        let json = serde_json::to_value(&l[1]).unwrap();
        assert_eq!(json["status"], "waived");
        // A new candidate resets the waiver like any established result.
        assert_eq!(invalidate(&mut l, "def").len(), 2);
        assert_eq!(l[1].status, CriterionStatus::Pending);
        // Unknown IDs change nothing.
        let unknown = CriterionId::new("check-9").unwrap();
        assert!(!waive(&mut l, &unknown, "x", None));
    }

    #[test]
    fn a_review_passes_review_criteria_only() {
        let mut l = ledger_from_plan(&["handles negatives".into()], &["cargo test".into()]);
        assert_eq!(l[0].kind, CriterionKind::Review);
        assert_eq!(l[1].id.as_str(), "check-1");
        assert_eq!(l[1].kind, CriterionKind::Check);
        assert!(approve_by_review(&mut l, "review r1", "abc", false));
        assert_eq!(l[0].status, CriterionStatus::Passed);
        assert_eq!(
            l[1].status,
            CriterionStatus::Pending,
            "never passed by a review"
        );
        assert!(!all_passed(&l));
        assert!(approve_by_review(&mut l, "review r2", "abc", true));
        assert_eq!(l[1].status, CriterionStatus::Unverified);
        assert!(!all_passed(&l));
        // A legacy record without a kind is a check: no review passes it.
        let legacy: Criterion =
            serde_json::from_str(r#"{"id":"ac-1","text":"t","status":"pending"}"#).unwrap();
        assert_eq!(legacy.kind, CriterionKind::Check);
        // Plan or environment change: everything established resets.
        assert_eq!(invalidate_all(&mut l).len(), 2);
        assert!(l.iter().all(|c| c.status == CriterionStatus::Pending));
    }

    fn id(s: &str) -> CriterionId {
        CriterionId::new(s).unwrap()
    }

    #[test]
    fn ids_are_stable_and_corrections_keep_them() {
        let mut l = ledger_from_acceptance(&["a".into(), "b".into()]);
        assert_eq!(l[0].id, id("ac-1"));
        assert_eq!(l[1].id, id("ac-2"));
        record(
            &mut l,
            &id("ac-1"),
            CriterionStatus::Passed,
            "t1",
            Some("r1".into()),
        );
        assert_eq!(
            correct(&mut l, Some(&id("ac-1")), "a, corrected"),
            id("ac-1")
        );
        assert_eq!(l[0].text, "a, corrected");
        assert_eq!(l[0].status, CriterionStatus::Pending);
        assert_eq!(correct(&mut l, None, "c"), id("ac-3"));
        assert_eq!(correct(&mut l, Some(&id("ac-9")), "d"), id("ac-4"));
    }

    #[test]
    fn completion_needs_every_criterion_passed() {
        let mut l = ledger_from_acceptance(&["a".into(), "b".into()]);
        assert!(!all_passed(&l));
        record(&mut l, &id("ac-1"), CriterionStatus::Passed, "e", None);
        assert!(!all_passed(&l));
        assert_eq!(unmet(&l)[0].id, id("ac-2"));
        record(&mut l, &id("ac-2"), CriterionStatus::Unverified, "e", None);
        assert!(!all_passed(&l));
        record(&mut l, &id("ac-2"), CriterionStatus::Passed, "e", None);
        assert!(all_passed(&l));
        assert!(all_passed(&[]));
        assert!(!record(
            &mut l,
            &id("ac-7"),
            CriterionStatus::Passed,
            "e",
            None
        ));
    }

    #[test]
    fn a_new_revision_resets_results_from_other_revisions() {
        let mut l = ledger_from_acceptance(&["a".into(), "b".into(), "c".into()]);
        record(
            &mut l,
            &id("ac-1"),
            CriterionStatus::Passed,
            "e",
            Some("r1".into()),
        );
        record(
            &mut l,
            &id("ac-2"),
            CriterionStatus::Failed,
            "e",
            Some("r2".into()),
        );
        let reset = invalidate(&mut l, "r2");
        assert_eq!(reset, vec![id("ac-1")]);
        assert_eq!(l[0].status, CriterionStatus::Pending);
        assert_eq!(l[1].status, CriterionStatus::Failed);
        assert!(invalidate(&mut l, "r2").is_empty());
    }

    #[test]
    fn rendering_carries_the_authoritative_wording() {
        let mut l = ledger_from_acceptance(&["Negatives format as ($0.05).".into()]);
        correct(
            &mut l,
            Some(&id("ac-1")),
            "Negative amounts format as -0.05, never as ($0.05).",
        );
        let r = render(&l);
        assert!(r.contains("[ac-1] (pending) Negative amounts format as -0.05, never as ($0.05)."));
        assert!(!r.contains("Negatives format as ($0.05)."));
    }

    #[test]
    fn a_clipped_success_banner_never_passes() {
        let mid_failure = CheckEvidence {
            exit_code: None,
            truncated: true,
            log: "test a ... ok\nFAILED tests::b\n[... 4000 lines clipped ...]\nALL TESTS PASSED"
                .into(),
            ..Default::default()
        };
        assert_eq!(mid_failure.verdict().0, CriterionStatus::Failed);
        let clipped = CheckEvidence {
            exit_code: Some(0),
            truncated: true,
            log: "[... clipped ...]\nALL TESTS PASSED".into(),
            ..Default::default()
        };
        assert_eq!(clipped.verdict().0, CriterionStatus::Unverified);
        let banner_only = CheckEvidence {
            log: "ALL TESTS PASSED".into(),
            ..Default::default()
        };
        assert_eq!(banner_only.verdict().0, CriterionStatus::Unverified);
        let skipped = CheckEvidence {
            exit_code: Some(0),
            skipped: vec!["test_negative".into()],
            required: vec!["test_negative".into()],
            log: "ok\nALL TESTS PASSED".into(),
            ..Default::default()
        };
        assert_eq!(skipped.verdict().0, CriterionStatus::Blocked);
        let failed = CheckEvidence {
            exit_code: Some(1),
            ..Default::default()
        };
        assert_eq!(failed.verdict().0, CriterionStatus::Failed);
        let good = CheckEvidence {
            exit_code: Some(0),
            required: vec!["test_negative".into()],
            log: "test_negative ok\nALL TESTS PASSED".into(),
            ..Default::default()
        };
        assert_eq!(good.verdict().0, CriterionStatus::Passed);
    }
}
