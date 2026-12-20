//! Human-readable and `--json` output formatting for `rookery`.
//!
//! All untrusted text rendered to humans passes through `rookery_core::redact::redact`.

use std::io::Write;

use rookery_core::api::operator::{
    AnswerQuestionResponse, ApprovalView, CheckStatus, CleanupResponse, CreateRunResponse,
    DaemonStatus, DecisionList, DiscoverResponse, DoctorReport, DryRunReport, LocalModelView,
    LogsResponse, MessageAccepted, ModelList, PlanView, ProfileList, ReauthenticateResponse,
    RouteList, RoutingExplanation, RunControlResponse, RunStatus, RunUsage, ScopeView,
    SimulateRoutingResponse, StopReport, VerifyProfileResponse, VerifyRouteResponse,
};
use rookery_core::api::Ack;
use rookery_core::domain::catalog::RouteEntry;
use rookery_core::domain::event::{Event, EventKind};
use rookery_core::domain::profile::{Profile, VerificationStatus};
use rookery_core::redact::redact;
use serde::Serialize;

use crate::archive::{ExportReport, ImportFileAction, ImportReport};
use crate::doctor::{DepsInstallReport, DepsPlanReport, ToolInstallState};
use crate::error::{CliError, CliResult};
use crate::init::InitReport;

/// Output mode (`--json` vs human).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputMode {
    /// Human-readable tables and summaries.
    Human,
    /// Machine-readable JSON.
    Json,
}

/// Write a serializable value as compact JSON (one line) when in JSON mode, or
/// call `human_fn` in human mode.
pub fn emit<T, W, F>(mode: OutputMode, out: &mut W, value: &T, human_fn: F) -> CliResult<()>
where
    T: Serialize,
    W: Write,
    F: FnOnce(&T, &mut W) -> std::io::Result<()>,
{
    match mode {
        OutputMode::Json => {
            let json = serde_json::to_string(value)
                .map_err(|e| CliError::Failure(format!("failed to serialize JSON output: {e}")))?;
            writeln!(out, "{json}")?;
        }
        OutputMode::Human => {
            human_fn(value, out)?;
        }
    }
    Ok(())
}

/// Emit an error to `err_out` (stderr in human mode, JSON envelope in JSON mode).
pub fn emit_error<W: Write>(mode: OutputMode, err_out: &mut W, err: &CliError) {
    match mode {
        OutputMode::Json => {
            if let Ok(json) = serde_json::to_string(&err.to_json_error()) {
                let _ = writeln!(err_out, "{json}");
            }
        }
        OutputMode::Human => {
            let _ = writeln!(
                err_out,
                "error [{}]: {}",
                err.code_str(),
                err.redacted_message()
            );
        }
    }
}

/// Response payload for `rookery dashboard --web`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WebDashboardBootstrapView {
    /// Loopback URL (never contains any code or token).
    pub url: String,
    /// POST endpoint used by the browser to exchange the one-time code for a cookie.
    pub bootstrap_path: String,
    /// One-time bootstrap code to submit in the browser bootstrap form.
    pub code: String,
    /// Expiry timestamp (RFC 3339).
    pub expires_at: rookery_core::timestamp::Timestamp,
}

pub fn fmt_init(r: &InitReport, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "Initialized rookery workspace:")?;
    writeln!(w, "  workspace: {}", r.workspace_dir)?;
    writeln!(w, "  config:    {}", r.config_dir)?;
    writeln!(w, "  state:     {}", r.state_dir)?;
    if !r.created.is_empty() {
        writeln!(w, "Created ({}):", r.created.len())?;
        for f in &r.created {
            writeln!(w, "  + {f}")?;
        }
    }
    if !r.skipped.is_empty() {
        writeln!(w, "Preserved existing ({}):", r.skipped.len())?;
        for f in &r.skipped {
            writeln!(w, "  = {f}")?;
        }
    }
    if !r.next_steps.is_empty() {
        writeln!(w, "Next steps:")?;
        for s in &r.next_steps {
            writeln!(w, "  - {s}")?;
        }
    }
    Ok(())
}

pub fn fmt_doctor(r: &DoctorReport, w: &mut impl Write) -> std::io::Result<()> {
    for c in &r.checks {
        let tag = match c.status {
            CheckStatus::Ok => "OK  ",
            CheckStatus::Warn => "WARN",
            CheckStatus::Fail => "FAIL",
            CheckStatus::Skipped => "SKIP",
        };
        writeln!(w, "[{tag}] {}: {}", c.name, redact(&c.detail))?;
        if let Some(rem) = &c.remedy {
            writeln!(w, "       remedy: {}", redact(rem))?;
        }
    }
    let summary = if r.passed() { "PASSED" } else { "FAILED" };
    writeln!(w, "Doctor status: {summary} ({} checks)", r.checks.len())
}

pub fn fmt_deps_plan(r: &DepsPlanReport, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Dependency plan ({}, schema v{}):",
        r.lock_source, r.schema_version
    )?;
    for t in &r.tools {
        let state = match t.state {
            ToolInstallState::Satisfied => "OK",
            ToolInstallState::VersionMismatch => "MISMATCH",
            ToolInstallState::Missing => "MISSING",
            ToolInstallState::ProbeFailed => "ERROR",
        };
        let req = if t.required { "required" } else { "optional" };
        let pin = t.pinned_version.as_deref().unwrap_or("unpinned");
        let obs = t.observed_version.as_deref().unwrap_or("-");
        writeln!(
            w,
            "  [{state:8}] {:12} ({req:8}) pin={pin:10} found={obs:10} exe={}",
            t.name, t.executable
        )?;
        if t.state != ToolInstallState::Satisfied {
            writeln!(w, "             install: {}", t.install_hint)?;
        }
    }
    writeln!(
        w,
        "Summary: {} required missing, {} optional missing, {} version mismatch(es)",
        r.required_missing, r.optional_missing, r.version_mismatches
    )
}

pub fn fmt_deps_install(r: &DepsInstallReport, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "{}", r.message)?;
    if !r.satisfied.is_empty() {
        writeln!(w, "Already satisfied: {}", r.satisfied.join(", "))?;
    }
    if !r.actions.is_empty() {
        writeln!(w, "Actions required ({}):", r.actions.len())?;
        for a in &r.actions {
            let req = if a.required { "required" } else { "optional" };
            writeln!(w, "  - {} ({req}): {}", a.tool, a.instruction)?;
        }
    }
    Ok(())
}

pub fn fmt_profile(p: &Profile, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Profile `{}` provider={} harness={} runtime={} status={}",
        p.name,
        p.provider,
        p.harness,
        p.runtime,
        verification_label(&p.verification)
    )
}

pub fn fmt_profile_list(list: &ProfileList, w: &mut impl Write) -> std::io::Result<()> {
    if list.profiles.is_empty() {
        return writeln!(w, "No profiles registered.");
    }
    for p in &list.profiles {
        fmt_profile(p, w)?;
    }
    Ok(())
}

pub fn fmt_verify_profile(r: &VerifyProfileResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Profile `{}` verification: {}",
        r.profile,
        verification_label(&r.status)
    )?;
    if let Some(id) = &r.identity {
        writeln!(
            w,
            "  observed: account={} model={} billing={}",
            id.account_label.as_deref().unwrap_or("unknown"),
            id.model.as_deref().unwrap_or("unknown"),
            id.billing_mode
                .map(|b| b.to_string())
                .unwrap_or_else(|| "unknown".into())
        )?;
    }
    Ok(())
}

pub fn fmt_reauth(r: &ReauthenticateResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "Reauthenticate profile `{}`:", r.profile)?;
    writeln!(w, "  command:      {}", r.command.join(" "))?;
    writeln!(w, "  instructions: {}", redact(&r.instructions))
}

pub fn fmt_ack(label: &str, ack: &Ack, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "{label}: {}", if ack.ok { "ok" } else { "failed" })
}

pub fn fmt_model(m: &LocalModelView, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Model `{}` backend={:?} tag={} endpoint={} slots={} ctx={}",
        m.name, m.backend, m.model, m.endpoint, m.max_concurrent, m.max_context_tokens
    )
}

pub fn fmt_model_list(list: &ModelList, w: &mut impl Write) -> std::io::Result<()> {
    if list.models.is_empty() {
        return writeln!(w, "No local models configured.");
    }
    for m in &list.models {
        fmt_model(m, w)?;
    }
    Ok(())
}

pub fn fmt_route(r: &RouteEntry, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Route `{}` profile={} provider={} harness={} tier={:?} billing={} status={}",
        r.id,
        r.profile,
        r.provider,
        r.harness,
        r.tier,
        r.billing_mode,
        verification_label(&r.verification)
    )
}

pub fn fmt_route_list(list: &RouteList, w: &mut impl Write) -> std::io::Result<()> {
    if list.routes.is_empty() {
        return writeln!(w, "No routes in catalog.");
    }
    for r in &list.routes {
        fmt_route(r, w)?;
    }
    Ok(())
}

pub fn fmt_verify_route(r: &VerifyRouteResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Route `{}` verification: {}",
        r.route,
        verification_label(&r.status)
    )
}

pub fn fmt_discover(r: &DiscoverResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Discovered {} model(s) for profile `{}`:",
        r.models.len(),
        r.profile
    )?;
    for m in &r.models {
        writeln!(
            w,
            "  - {} access={:?} billing={} source={} ctx={}",
            m.model_id,
            m.access,
            m.billing_mode,
            m.source,
            m.context_limit
                .map(|c| c.to_string())
                .unwrap_or_else(|| "unknown".into())
        )?;
    }
    Ok(())
}

pub fn fmt_scope(v: &ScopeView, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Scope {} rev={} state={:?} project={} digest={}",
        v.scope.id, v.scope.revision, v.scope.state, v.scope.document.project, v.scope.digest
    )?;
    writeln!(
        w,
        "  data_policy={:?} expires_at={} repos={:?}",
        v.scope.document.data_policy, v.scope.document.expires_at, v.scope.document.repositories
    )?;
    if let Some(app) = &v.approval {
        writeln!(w, "  approval: {} state={:?}", app.id, app.state)?;
    }
    Ok(())
}

pub fn fmt_routing_simulate(
    r: &SimulateRoutingResponse,
    w: &mut impl Write,
) -> std::io::Result<()> {
    for item in &r.results {
        writeln!(
            w,
            "Task `{}` complexity={:?} risk={:?} selected={}",
            redact(&item.task),
            item.complexity,
            item.risk,
            item.selected
                .as_ref()
                .map(|s| s.as_str())
                .unwrap_or("<blocked>")
        )?;
        writeln!(w, "  reason: {}", redact(&item.reason))?;
        for c in &item.candidates {
            let status = if c.eligible { "eligible" } else { "rejected" };
            writeln!(
                w,
                "    - {} tier={:?} ({status}){}",
                c.route,
                c.tier,
                c.rejected_reason
                    .as_deref()
                    .map(|r| format!(": {}", redact(r)))
                    .unwrap_or_default()
            )?;
        }
    }
    Ok(())
}

pub fn fmt_routing_explain(r: &RoutingExplanation, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Routing decisions for task {} ({}):",
        r.task_id,
        r.decisions.len()
    )?;
    for d in &r.decisions {
        writeln!(
            w,
            "  - [{}] selected={} pinned={} escalated_from={} reason={}",
            d.decided_at,
            d.selected.as_ref().map(|s| s.as_str()).unwrap_or("<none>"),
            d.pinned,
            d.escalated_from.as_ref().map(|s| s.as_str()).unwrap_or("-"),
            redact(&d.reason)
        )?;
    }
    Ok(())
}

pub fn fmt_usage(u: &RunUsage, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Usage for run {} ({} record(s), {} reservation(s)):",
        u.run_id,
        u.records.len(),
        u.reservations.len()
    )?;
    for rec in &u.records {
        writeln!(
            w,
            "  - route={} billing={} in={} out={} plan_review={}",
            rec.route.as_ref().map(|r| r.as_str()).unwrap_or("unknown"),
            rec.billing_mode,
            rec.input_tokens
                .map(|v| v.to_string())
                .unwrap_or_else(|| "unknown".into()),
            rec.output_tokens
                .map(|v| v.to_string())
                .unwrap_or_else(|| "unknown".into()),
            rec.plan_review
        )?;
    }
    Ok(())
}

pub fn fmt_daemon_status(s: &DaemonStatus, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "rookery daemon {} (api {}) pid={} bind={} active_runs={} active_workers={}",
        s.version, s.api_version, s.pid, s.bind, s.active_runs, s.active_workers
    )
}

pub fn fmt_stop_report(r: &StopReport, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Daemon stop: checkpointed={} terminated={} — {}",
        r.checkpointed,
        r.terminated,
        redact(&r.message)
    )
}

pub fn fmt_create_run(r: &CreateRunResponse, w: &mut impl Write) -> std::io::Result<()> {
    match r {
        CreateRunResponse::Created { run } => writeln!(
            w,
            "Created run {} project={} team={} mode={:?} state={:?}",
            run.id, run.project, run.team, run.mode, run.state
        ),
        CreateRunResponse::DryRun { report } => fmt_dry_run(report, w),
    }
}

fn fmt_dry_run(r: &DryRunReport, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Dry-run OK for project=`{}` team=`{}` policy={}",
        r.policy.project, r.policy.team, r.policy.version
    )?;
    if let Some(repo) = &r.repository {
        writeln!(w, "  repository: {repo}")?;
    }
    if let Some(commit) = &r.base_commit {
        writeln!(w, "  base_commit: {commit}")?;
    }
    writeln!(w, "  roles ({}):", r.roles.len())?;
    for role in &r.roles {
        let routes: Vec<&str> = role.routes.iter().map(|rt| rt.as_str()).collect();
        writeln!(
            w,
            "    - {} profile={} provider={} runtime={} routes=[{}]",
            role.role,
            role.profile.as_ref().map(|p| p.as_str()).unwrap_or("auto"),
            role.provider.map(|p| p.as_str()).unwrap_or("auto"),
            role.runtime.as_ref().map(|rt| rt.as_str()).unwrap_or("-"),
            routes.join(", ")
        )?;
    }
    for warn in &r.warnings {
        writeln!(w, "  warning: {}", redact(warn))?;
    }
    Ok(())
}

pub fn fmt_plan_view(v: &PlanView, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Plan {} project={} team={} state={:?} current_rev={} review_rounds={}",
        v.plan.id,
        v.plan.project,
        v.plan.team,
        v.plan.state,
        v.plan.current_revision,
        v.plan.review_rounds
    )?;
    if let Some(reason) = &v.blocked_reason {
        writeln!(w, "  blocked: {}", redact(reason))?;
    }
    writeln!(
        w,
        "  revisions={} findings={} questions={} decisions={} approvals={}",
        v.revisions.len(),
        v.findings.len(),
        v.questions.len(),
        v.decisions.len(),
        v.approvals.len()
    )?;
    if let Some(latest) = v.revisions.last() {
        writeln!(
            w,
            "  latest revision {} digest={}: {}",
            latest.revision,
            latest.digest,
            redact(&latest.content.summary)
        )?;
    }
    Ok(())
}

pub fn fmt_answer_question(r: &AnswerQuestionResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "Recorded answer for question {}", r.question_id)
}

pub fn fmt_approval_view(v: &ApprovalView, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "Approval {} state={:?}", v.approval_id, v.approval.state)
}

pub fn fmt_run_status(s: &RunStatus, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Run {} project={} team={} state={:?} tasks={} workers={} pending_approvals={} open_questions={}",
        s.run.id,
        s.run.project,
        s.run.team,
        s.run.state,
        s.tasks.len(),
        s.workers.len(),
        s.pending_approvals.len(),
        s.open_questions.len()
    )?;
    for worker in &s.workers {
        writeln!(
            w,
            "  worker {} role={} profile={} route={} state={:?}",
            worker.id,
            worker.role,
            worker.profile,
            worker.route.as_ref().map(|r| r.as_str()).unwrap_or("-"),
            worker.state
        )?;
    }
    Ok(())
}

pub fn fmt_event(ev: &Event, w: &mut impl Write) -> std::io::Result<()> {
    let summary = match &ev.kind {
        EventKind::WorkerOutput {
            worker_id,
            stream,
            text,
        } => format!("worker_output({worker_id}, {stream:?}): {}", redact(text)),
        EventKind::Diagnostic { level, message } => {
            format!("diagnostic({level}): {}", redact(message))
        }
        other => redact(&format!("{other:?}")).into_owned(),
    };
    writeln!(w, "[#{}] {} {summary}", ev.sequence, ev.at)
}

pub fn fmt_logs(logs: &LogsResponse, w: &mut impl Write) -> std::io::Result<()> {
    if logs.events.is_empty() {
        return writeln!(w, "No events (next_after={}).", logs.next_after);
    }
    for ev in &logs.events {
        fmt_event(ev, w)?;
    }
    writeln!(w, "next_after={}", logs.next_after)
}

pub fn fmt_message_accepted(m: &MessageAccepted, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Message {} state={:?} inserted={}",
        m.message_id, m.state, m.inserted
    )
}

pub fn fmt_run_control(r: &RunControlResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Run {} state={:?} — {}",
        r.run.id,
        r.run.state,
        redact(&r.message)
    )
}

pub fn fmt_cleanup(r: &CleanupResponse, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Cleanup complete: removed={} refused={} preserved_patches={}",
        r.removed,
        r.refused,
        r.preserved_patches.len()
    )?;
    for p in &r.preserved_patches {
        writeln!(w, "  patch: {p}")?;
    }
    Ok(())
}

pub fn fmt_decisions(d: &DecisionList, w: &mut impl Write) -> std::io::Result<()> {
    if d.decisions.is_empty() {
        return writeln!(w, "No decisions recorded.");
    }
    for item in &d.decisions {
        writeln!(
            w,
            "  - {} [{}] {}",
            item.id,
            item.decided_at,
            redact(&item.summary)
        )?;
    }
    Ok(())
}

pub fn fmt_web_bootstrap(v: &WebDashboardBootstrapView, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(w, "Open the local rookery web dashboard at:")?;
    writeln!(w, "  url:        {}", v.url)?;
    writeln!(w, "  bootstrap:  POST {}", v.bootstrap_path)?;
    writeln!(w, "  code:       {}", v.code)?;
    writeln!(w, "  expires_at: {}", v.expires_at)?;
    writeln!(
        w,
        "Note: enter the single-use code in the browser form; never put it in a URL."
    )
}

pub fn fmt_export(r: &ExportReport, w: &mut impl Write) -> std::io::Result<()> {
    writeln!(
        w,
        "Exported {} secret-free file(s) ({} bytes) to `{}`:",
        r.files.len(),
        r.compressed_bytes,
        r.output
    )?;
    for f in &r.files {
        writeln!(w, "  + {f}")?;
    }
    if !r.required_profiles.is_empty() {
        let names: Vec<&str> = r.required_profiles.iter().map(|p| p.as_str()).collect();
        writeln!(w, "Logical profiles referenced: {}", names.join(", "))?;
    }
    Ok(())
}

pub fn fmt_import(r: &ImportReport, w: &mut impl Write) -> std::io::Result<()> {
    let mode = if r.dry_run { "Dry-run" } else { "Imported" };
    writeln!(
        w,
        "{mode} `{}` -> `{}` ({} file(s), schema v{}):",
        r.archive,
        r.target_dir,
        r.files.len(),
        r.schema_version
    )?;
    for f in &r.files {
        let mark = match f.action {
            ImportFileAction::Add => "+",
            ImportFileAction::Unchanged => "=",
            ImportFileAction::Conflict => "!",
        };
        writeln!(w, "  {mark} {} ({} bytes, {})", f.path, f.bytes, f.digest)?;
    }
    if !r.rebindings.is_empty() {
        writeln!(w, "Profile rebindings applied:")?;
        for (old, new) in &r.rebindings {
            writeln!(w, "  {old} -> {new}")?;
        }
    }
    if !r.unbound_profiles.is_empty() {
        let names: Vec<&str> = r.unbound_profiles.iter().map(|p| p.as_str()).collect();
        writeln!(
            w,
            "Profiles requiring local machine binding (`rookery profiles add`): {}",
            names.join(", ")
        )?;
    }
    Ok(())
}

fn verification_label(status: &VerificationStatus) -> String {
    match status {
        VerificationStatus::Unverified => "unverified".to_owned(),
        VerificationStatus::Verified { at, .. } => format!("verified ({at})"),
        VerificationStatus::Failed { reason, .. } => format!("failed ({})", redact(reason)),
        VerificationStatus::Stale { since } => format!("stale (since {since})"),
    }
}
