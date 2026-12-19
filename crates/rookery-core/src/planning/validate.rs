use super::*;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Bound structured output before deserialization. Never echo provider text on failure.
fn parse<T: serde::de::DeserializeOwned>(input: &str) -> Result<T> {
    if input.len() > 1024 * 1024 {
        return Err("oversized structured output");
    }
    let decoded: T = serde_json::from_str(input).map_err(|_| "invalid structured output")?;
    fn sensitive(v: &serde_json::Value) -> bool {
        match v {
            serde_json::Value::String(s) => redact(s) != *s,
            serde_json::Value::Array(a) => a.iter().any(sensitive),
            serde_json::Value::Object(o) => o.values().any(sensitive),
            _ => false,
        }
    }
    if sensitive(&serde_json::from_str(input).map_err(|_| "invalid structured output")?) {
        return Err("sensitive provider output");
    }
    Ok(decoded)
}

fn filled(values: &[String]) -> bool {
    !values.is_empty() && values.iter().all(|v| !v.trim().is_empty())
}

/// Strict JSON schema using the worker DTO, followed by semantic and graph checks.
pub fn planner_output(input: &str, current: RevisionNumber) -> Result<SubmitPlanRequest> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Draft {
        based_on: RevisionNumber,
        content: PlanContent,
    }
    let Draft { based_on, content } = parse(input)?;
    let request = SubmitPlanRequest { based_on, content };
    if request.based_on != current {
        return Err("stale draft");
    }
    validate_content(&request.content)?;
    Ok(request)
}

/// Check digest inputs before accepting a new proposal or enabling writers.
pub fn validate_content(content: &PlanContent) -> Result<()> {
    if content.tasks.is_empty()
        || content.summary.trim().is_empty()
        || !filled(&content.verification)
        || !filled(&content.rollback)
        || content
            .estimated_workload
            .as_ref()
            .is_none_or(|s| s.trim().is_empty())
    {
        return Err("incomplete plan");
    }
    let mut degree = BTreeMap::new();
    let mut outgoing = BTreeMap::new();
    for t in &content.tasks {
        if t.title.trim().is_empty()
            || t.description.trim().is_empty()
            || !filled(&t.acceptance_checks)
            || !filled(&t.deliverables)
            || !filled(&t.file_boundaries)
        {
            return Err("incomplete task");
        }
        if t.file_boundaries.iter().any(|b| {
            b.starts_with(['/', '\\']) || b.contains(":") || b.split(['/', '\\']).any(|p| p == "..")
        }) {
            return Err("unsafe task boundary");
        }
        if degree.insert(&t.key, t.depends_on.len()).is_some()
            || t.depends_on.iter().collect::<BTreeSet<_>>().len() != t.depends_on.len()
        {
            return Err("duplicate task or dependency");
        }
        for dep in &t.depends_on {
            outgoing.entry(dep).or_insert_with(Vec::new).push(&t.key);
        }
    }
    let mut ready: VecDeque<_> = degree
        .iter()
        .filter_map(|(&k, &n)| (n == 0).then_some(k))
        .collect();
    let mut visited = 0;
    while let Some(k) = ready.pop_front() {
        visited += 1;
        for next in outgoing.remove(k).unwrap_or_default() {
            let n = degree.get_mut(next).ok_or("unknown dependent")?;
            *n -= 1;
            if *n == 0 {
                ready.push_back(next);
            }
        }
    }
    if visited != content.tasks.len() {
        return Err("cycle or unknown dependency");
    }
    Ok(())
}

/// Strict review DTO, with the plan ID bound by the authenticated assignment.
pub fn reviewer_output(input: &str, current: &PlanRevision) -> Result<SubmitPlanReviewRequest> {
    let report: SubmitPlanReviewRequest = parse(input)?;
    if report.revision != current.revision {
        return Err("stale review");
    }
    let mut ids = BTreeSet::new();
    for id in report
        .findings
        .iter()
        .filter_map(|f| f.id.as_ref())
        .chain(report.clarifications.iter().filter_map(|q| q.id.as_ref()))
    {
        if id.trim().is_empty() || !ids.insert(id) {
            return Err("invalid or duplicate local reference");
        }
    }
    let empty = |s: &String| s.trim().is_empty();
    for f in &report.findings {
        if empty(&f.evidence) || empty(&f.suggested_change) || empty(&f.section_or_task) {
            return Err("finding lacks evidence, location or remedy");
        }
    }
    if report
        .clarifications
        .iter()
        .any(|q| empty(&q.question) || empty(&q.why_needed) || q.options.iter().any(empty))
        || report
            .alternatives
            .iter()
            .any(|a| empty(&a.approach) || empty(&a.tradeoff))
    {
        return Err("incomplete review");
    }
    let blocking = report
        .findings
        .iter()
        .any(|f| f.severity == FindingSeverity::Blocking)
        || report.clarifications.iter().any(|q| q.blocking);
    if report.verdict == ReviewVerdict::Approve && blocking
        || report.verdict != ReviewVerdict::Approve
            && report.findings.is_empty()
            && report.clarifications.is_empty()
    {
        return Err("inconsistent verdict");
    }
    Ok(report)
}
