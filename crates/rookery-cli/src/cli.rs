//! Complete `rookery` Clap command surface (spec 6.4, `docs/contracts/operator-api.md`).

use std::path::PathBuf;

use clap::{Args, Parser, Subcommand, ValueEnum};
use rookery_core::api::operator::StopMode;
use rookery_core::config::InferenceBackend;
use rookery_core::domain::plan::PlanReviewMode;
use rookery_core::domain::provider::{HarnessKind, ProviderKind};
use rookery_core::domain::run::RunMode;
use rookery_core::ids::{
    AccountRef, CorrelationId, LocalModelRef, PlanId, ProfileName, ProjectId, QuestionId,
    RevisionNumber, RouteId, RunId, RuntimeLabel, ScopeId, TaskId, TeamName, WorkerId,
};

/// Portable Rust orchestration daemon and CLI for AI coding agents.
#[derive(Debug, Parser)]
#[command(name = "rookery", version, about, long_about = None)]
pub struct Cli {
    /// Emit machine-readable JSON instead of human output.
    #[arg(long, global = true)]
    pub json: bool,

    /// Override trusted machine config directory (default: ~/.config/rookery, env: ROOKERY_CONFIG_DIR).
    #[arg(long, global = true)]
    pub config_dir: Option<PathBuf>,

    /// Override daemon state/runtime directory (default: ~/.local/state/rookery, env: ROOKERY_STATE_DIR).
    #[arg(long, global = true)]
    pub state_dir: Option<PathBuf>,

    /// Override portable workspace directory (default: current directory, env: ROOKERY_WORKSPACE_DIR).
    #[arg(long, global = true)]
    pub workspace_dir: Option<PathBuf>,

    /// Override daemon loopback endpoint (`host:port`, loopback only; env: ROOKERY_DAEMON_BIND; never include tokens).
    #[arg(long, global = true)]
    pub endpoint: Option<String>,

    /// Subcommand to execute.
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Top-level `rookery` subcommands (spec 6.4).
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Initialize starter workspace manifests, presets, and machine config template.
    Init(InitArgs),

    /// Inspect local environment, pinned tools, config files, and daemon health.
    Doctor(DoctorArgs),

    /// Inspect or plan external tool dependencies from `dependencies.lock.toml`.
    Deps(DepsArgs),

    /// Manage logical account/model profiles bound on this machine.
    Profiles(ProfilesArgs),

    /// Manage local inference models and check local model readiness.
    Models(ModelsArgs),

    /// Inspect, verify, and discover routes in the model catalog.
    Catalog(CatalogArgs),

    /// Manage opt-in cybersecurity authorization scopes.
    Security(SecurityArgs),

    /// Simulate task routing or explain recorded routing decisions.
    Routing(RoutingArgs),

    /// Show usage records and budget reservations for a run.
    Usage(UsageArgs),

    /// Show route health: cooldowns, resets, operator caps and proxy compatibility.
    Routes(RoutesArgs),

    /// Show account pools from machine config (read-only; never credentials).
    Pools(PoolsArgs),

    /// Inspect, resume or simulate task recovery; replace a lead or reviewer.
    Recovery(RecoveryArgs),

    /// Waive or re-check a task's acceptance criteria (operator only).
    Criteria(CriteriaArgs),

    /// Resume a parked task (operator only).
    Task(TaskArgs),

    /// Start, inspect, or stop the local orchestration daemon.
    Daemon(DaemonArgs),

    /// Start or dry-run a swarm run.
    Run(RunArgs),

    /// Create, inspect, review, clarify, and approve versioned plans.
    Plan(PlanArgs),

    /// Show live status of a run, its tasks, workers, approvals, and questions.
    Status(RunIdArg),

    /// Fetch redacted run event logs.
    Logs(LogsArgs),

    /// Attach to a supervised agent's event stream (read-only/policy-enforced).
    Attach(AttachArgs),

    /// Send an operator message to a supervised agent.
    Message(MessageArgs),

    /// Pause a running swarm.
    Pause(RunIdArg),

    /// Resume a paused or interrupted run.
    Resume(RunIdArg),

    /// Stop a run cleanly (checkpoint or terminate workers).
    Stop(StopRunArgs),

    /// Clean up completed/stopped worker checkouts safely (preserves dirty patches).
    Cleanup(RunIdArg),

    /// Inspect recorded decisions for a run.
    Decisions(DecisionsArgs),

    /// Run the scoped MCP server entry point.
    Mcp(McpArgs),

    /// Launch the terminal or web operator dashboard.
    Dashboard(DashboardArgs),

    /// Export allowlisted, secret-free portable workspace files into a `.tar.gz` archive.
    Export(ExportArgs),

    /// Validate and import a portable workspace `.tar.gz` archive into a new directory.
    Import(ImportArgs),
}

// ---- init / doctor / deps --------------------------------------------------

/// Arguments for `rookery init`.
#[derive(Debug, Args)]
pub struct InitArgs {
    /// Overwrite existing starter files if present.
    #[arg(long)]
    pub force: bool,
}

/// Arguments for `rookery doctor`.
#[derive(Debug, Args)]
pub struct DoctorArgs {
    /// Path to a specific `dependencies.lock.toml` file.
    #[arg(long)]
    pub lock: Option<PathBuf>,
}

/// Arguments for `rookery deps`.
#[derive(Debug, Args)]
pub struct DepsArgs {
    /// Dependency subcommand.
    #[command(subcommand)]
    pub command: DepsCommand,
}

/// Subcommands under `rookery deps`.
#[derive(Debug, Subcommand)]
pub enum DepsCommand {
    /// Inspect installed tools against `dependencies.lock.toml` without changing anything.
    Plan {
        /// Path to a specific `dependencies.lock.toml` file.
        #[arg(long)]
        lock: Option<PathBuf>,
    },
    /// Preview and verify dependency installation actions from `dependencies.lock.toml`.
    Install {
        /// Path to a specific `dependencies.lock.toml` file.
        #[arg(long)]
        lock: Option<PathBuf>,
        /// Filter to a single tool name from the lockfile.
        #[arg(long)]
        tool: Option<String>,
        /// Acknowledge opt-in installation guidance.
        #[arg(long)]
        yes: bool,
    },
}

// ---- profiles --------------------------------------------------------------

/// Arguments for `rookery profiles`.
#[derive(Debug, Args)]
pub struct ProfilesArgs {
    /// Profile subcommand.
    #[command(subcommand)]
    pub command: ProfilesCommand,
}

/// Subcommands under `rookery profiles`.
#[derive(Debug, Subcommand)]
pub enum ProfilesCommand {
    /// Register a new logical profile binding.
    Add {
        /// Provider serving inference / identity.
        #[arg(long, value_enum)]
        provider: ProviderArg,
        /// Logical profile name (e.g. `claude-lab`).
        #[arg(long)]
        name: ProfileName,
        /// Optional native harness override.
        #[arg(long, value_enum)]
        harness: Option<HarnessArg>,
        /// Optional runtime label from machine config.
        #[arg(long)]
        runtime: Option<RuntimeLabel>,
        /// Opaque cloud account reference (never a credential).
        #[arg(long)]
        account_ref: Option<AccountRef>,
        /// Local model reference (for `--provider local`).
        #[arg(long)]
        model_ref: Option<LocalModelRef>,
    },
    /// List registered profiles (metadata only; never credentials).
    List,
    /// Probe and verify authentication/identity for a profile.
    Verify {
        /// Confirm a witnessed successful task and broker call with the intended account, billing and model.
        #[arg(long)]
        attest_calibration: bool,
        /// Profile name.
        name: ProfileName,
    },
    /// Request provider-native reauthentication instructions (blocked during active runs).
    Reauthenticate {
        /// Profile name.
        name: ProfileName,
    },
    /// Rename a profile safely (blocked while referenced by an active run).
    Rename {
        /// Existing profile name.
        old_name: ProfileName,
        /// New profile name.
        new_name: ProfileName,
    },
    /// Remove a profile binding safely (blocked while active; never deletes native credentials).
    Remove {
        /// Profile name.
        name: ProfileName,
    },
}

// ---- models ----------------------------------------------------------------

/// Arguments for `rookery models`.
#[derive(Debug, Args)]
pub struct ModelsArgs {
    /// Model subcommand.
    #[command(subcommand)]
    pub command: ModelsCommand,
}

/// Subcommands under `rookery models`.
#[derive(Debug, Subcommand)]
pub enum ModelsCommand {
    /// List configured local models.
    List,
    /// Attach a local inference model to a local profile.
    Add {
        /// Local profile name.
        #[arg(long)]
        profile: ProfileName,
        /// Local inference backend.
        #[arg(long, value_enum)]
        backend: BackendArg,
        /// Backend model tag (e.g. `qwen3.5:9b`).
        #[arg(long)]
        model: String,
    },
    /// Run health and readiness checks for a local model profile.
    Doctor {
        /// Profile name.
        #[arg(long)]
        profile: ProfileName,
    },
}

// ---- catalog ---------------------------------------------------------------

/// Arguments for `rookery catalog`.
#[derive(Debug, Args)]
pub struct CatalogArgs {
    /// Catalog subcommand.
    #[command(subcommand)]
    pub command: CatalogCommand,
}

/// Subcommands under `rookery catalog`.
#[derive(Debug, Subcommand)]
pub enum CatalogCommand {
    /// List configured model routes.
    List {
        /// Optional purpose filter (e.g. `cybersecurity`).
        #[arg(long)]
        purpose: Option<String>,
    },
    /// Show details for a single model route.
    Show {
        /// Route ID.
        route_id: RouteId,
    },
    /// Probe and verify a model route on this machine.
    Verify {
        /// Confirm a witnessed successful task and broker call with the intended account, billing and model.
        #[arg(long)]
        attest_calibration: bool,
        /// Route ID.
        route_id: RouteId,
    },
    /// Discover models exposed to a profile's authenticated identity.
    Discover {
        /// Profile name.
        #[arg(long)]
        profile: ProfileName,
    },
}

// ---- security --------------------------------------------------------------

/// Arguments for `rookery security`.
#[derive(Debug, Args)]
pub struct SecurityArgs {
    /// Security subcommand.
    #[command(subcommand)]
    pub command: SecurityCommand,
}

/// Subcommands under `rookery security`.
#[derive(Debug, Subcommand)]
pub enum SecurityCommand {
    /// Manage revisioned cybersecurity authorization scopes.
    Scope(SecurityScopeArgs),
}

/// Arguments for `rookery security scope`.
#[derive(Debug, Args)]
pub struct SecurityScopeArgs {
    /// Scope subcommand.
    #[command(subcommand)]
    pub command: SecurityScopeCommand,
}

/// Subcommands under `rookery security scope`.
#[derive(Debug, Subcommand)]
pub enum SecurityScopeCommand {
    /// Create (or revise) a security scope from a TOML scope document.
    Create {
        /// Project ID (must match the scope document's `project` field).
        #[arg(long)]
        project: ProjectId,
        /// Path to the TOML scope document (`security-scope.toml`).
        #[arg(long)]
        file: PathBuf,
        /// Optional existing scope ID to create a new revision of.
        #[arg(long)]
        revise: Option<ScopeId>,
    },
    /// Show a security scope revision and its approval status.
    Show {
        /// Scope ID.
        scope_id: ScopeId,
        /// Optional specific revision number.
        #[arg(long, value_parser = parse_revision)]
        revision: Option<RevisionNumber>,
    },
    /// Approve an exact revision of a security scope.
    Approve {
        /// Scope ID.
        scope_id: ScopeId,
        /// Exact revision number to approve.
        #[arg(long, value_parser = parse_revision)]
        revision: RevisionNumber,
    },
    /// Revoke an existing security scope.
    Revoke {
        /// Scope ID.
        scope_id: ScopeId,
    },
}

// ---- routing / usage / daemon ----------------------------------------------

/// Arguments for `rookery routing`.
#[derive(Debug, Args)]
pub struct RoutingArgs {
    /// Routing subcommand.
    #[command(subcommand)]
    pub command: RoutingCommand,
}

/// Subcommands under `rookery routing`.
#[derive(Debug, Subcommand)]
pub enum RoutingCommand {
    /// Simulate deterministic task routing without calling any model.
    Simulate {
        /// Project ID.
        #[arg(long)]
        project: ProjectId,
        /// Team preset name.
        #[arg(long)]
        team: TeamName,
        /// Goal text to classify and route.
        #[arg(long)]
        goal: String,
    },
    /// Explain recorded routing decisions (including escalations) for a task.
    Explain {
        /// Run ID.
        run_id: RunId,
        /// Task ID.
        task_id: TaskId,
    },
}

/// Arguments for `rookery usage`.
#[derive(Debug, Args)]
pub struct UsageArgs {
    /// Run ID.
    pub run_id: RunId,
    /// Group the totals by task, route, phase or account.
    #[arg(long, value_enum)]
    pub by: Option<UsageByArg>,
}

/// `rookery usage --by`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum UsageByArg {
    /// By task.
    Task,
    /// By route.
    Route,
    /// By phase.
    Phase,
    /// By account (pool members separately).
    Account,
}

impl From<UsageByArg> for rookery_core::api::operator::UsageGrouping {
    fn from(v: UsageByArg) -> Self {
        match v {
            UsageByArg::Task => Self::Task,
            UsageByArg::Route => Self::Route,
            UsageByArg::Phase => Self::Phase,
            UsageByArg::Account => Self::Account,
        }
    }
}

/// Arguments for `rookery routes`.
#[derive(Debug, Args)]
pub struct RoutesArgs {
    /// Routes subcommand.
    #[command(subcommand)]
    pub command: RoutesCommand,
}

/// Subcommands under `rookery routes`.
#[derive(Debug, Subcommand)]
pub enum RoutesCommand {
    /// Show each route's health, reset time, cap and proxy compatibility.
    Health,
}

/// Arguments for `rookery pools`.
#[derive(Debug, Args)]
pub struct PoolsArgs {
    /// Pools subcommand.
    #[command(subcommand)]
    pub command: PoolsCommand,
}

/// Subcommands under `rookery pools`.
#[derive(Debug, Subcommand)]
pub enum PoolsCommand {
    /// Show pools, member order, thresholds and per-member state.
    Show,
}

/// `rookery recovery simulate --fixture`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum FixtureArg {
    /// Each candidate route exhausted in turn.
    QuotaExhaustion,
    /// As above, with the metered budget spent.
    QuotaAndBudget,
    /// The efficiency quality baseline (local, no daemon).
    QualityBaseline,
}

/// Arguments for `rookery recovery`.
#[derive(Debug, Args)]
pub struct RecoveryArgs {
    /// Recovery subcommand.
    #[command(subcommand)]
    pub command: RecoveryCommand,
}

/// Subcommands under `rookery recovery`.
#[derive(Debug, Subcommand)]
pub enum RecoveryCommand {
    /// Show the run's recovery state, waits and summary.
    Status {
        /// Run ID.
        run_id: RunId,
    },
    /// Resume a parked recovery (deadline, review, needs review) after revalidation.
    Resume {
        /// Run ID.
        run_id: RunId,
        /// Task ID.
        task_id: TaskId,
        /// Minutes to add to the run deadline first.
        #[arg(long)]
        extend_minutes: Option<u32>,
        /// Quarantined task: relaunch on its original worktree without
        /// capturing a checkpoint (after you reviewed the refused content).
        #[arg(long, conflicts_with = "discard_work")]
        continue_in_place: bool,
        /// Quarantined task: relaunch fresh from the run base. Deletes the
        /// task's saved checkpoint, if any (irreversible); the parked
        /// worktree is left on disk, untouched.
        #[arg(long)]
        discard_work: bool,
    },
    /// Simulate recovery on synthetic fixtures (no provider calls).
    Simulate {
        /// Fixture.
        #[arg(long, value_enum)]
        fixture: FixtureArg,
        /// Project (quota fixtures).
        #[arg(long)]
        project: Option<ProjectId>,
        /// Team (quota fixtures).
        #[arg(long)]
        team: Option<TeamName>,
        /// Quality fixtures directory (default: `tests/fixtures/quality` in the workspace).
        #[arg(long)]
        fixtures_dir: Option<PathBuf>,
        /// Report to update (default: `docs/verification-report.md` in the workspace).
        #[arg(long)]
        report: Option<PathBuf>,
    },
    /// Replace the run's lead (compare-and-set on the coordinator generation).
    ReplaceLead {
        /// Run ID.
        run_id: RunId,
        /// The coordinator generation shown by `recovery status`.
        #[arg(long)]
        generation: u64,
    },
    /// Replace a task's code reviewer at its submitted commit.
    ReplaceReviewer {
        /// Run ID.
        run_id: RunId,
        /// Task ID.
        task_id: TaskId,
        /// Submitted commit under review (default: the latest submission).
        #[arg(long, value_parser = parse_commit)]
        commit: Option<rookery_core::ids::CommitSha>,
    },
    /// Replace a plan's reviewer at its current revision.
    ReplacePlanReviewer {
        /// Plan ID.
        plan_id: PlanId,
        /// Revision under review.
        #[arg(long, value_parser = parse_revision)]
        revision: RevisionNumber,
    },
}

/// Arguments for `rookery criteria`.
#[derive(Debug, Args)]
pub struct CriteriaArgs {
    /// Criteria subcommand.
    #[command(subcommand)]
    pub command: CriteriaCommand,
}

/// Subcommands under `rookery criteria`.
#[derive(Debug, Subcommand)]
pub enum CriteriaCommand {
    /// Waive one criterion with a recorded reason (shown as "waived by operator").
    Waive {
        /// Task ID.
        task_id: TaskId,
        /// Criterion ID (e.g. `check-1`).
        criterion: rookery_core::ids::CriterionId,
        /// Why (required, recorded).
        #[arg(long)]
        reason: String,
    },
    /// Re-check a task's criteria against the daemon's evidence.
    Recheck {
        /// Task ID.
        task_id: TaskId,
    },
}

/// Arguments for `rookery task`.
#[derive(Debug, Args)]
pub struct TaskArgs {
    /// Task subcommand.
    #[command(subcommand)]
    pub command: TaskCommand,
}

/// Subcommands under `rookery task`.
#[derive(Debug, Subcommand)]
pub enum TaskCommand {
    /// Resume a parked task (waiting for clarification or a review).
    Resume {
        /// Task ID.
        task_id: TaskId,
    },
}

/// Arguments for `rookery daemon`.
#[derive(Debug, Args)]
pub struct DaemonArgs {
    /// Daemon subcommand.
    #[command(subcommand)]
    pub command: DaemonCommand,
}

/// Subcommands under `rookery daemon`.
#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Start the local daemon if not already running.
    Start {
        /// Run in the foreground and attach logs to this terminal.
        #[arg(long)]
        foreground: bool,
    },
    /// Show daemon status, bind address, PID, and active run/worker counts.
    Status,
    /// Stop the daemon cleanly.
    Stop {
        /// Stop mode: `checkpoint` (default, keeps runs resumable) or `stop-workers`.
        #[arg(long, value_enum, default_value_t = StopModeArg::Checkpoint)]
        mode: StopModeArg,
    },
}

// ---- run / plan / run controls --------------------------------------------

/// Arguments for `rookery run`.
#[derive(Debug, Args)]
pub struct RunArgs {
    /// Project ID.
    #[arg(long)]
    pub project: ProjectId,

    /// Team preset name (mutually optional with `--profile`).
    #[arg(long)]
    pub team: Option<TeamName>,

    /// Single-profile run override.
    #[arg(long)]
    pub profile: Option<ProfileName>,

    /// Inline goal description.
    #[arg(long, conflicts_with = "goal_file")]
    pub goal: Option<String>,

    /// File containing the goal description.
    #[arg(long, conflicts_with = "goal")]
    pub goal_file: Option<PathBuf>,

    /// Execute an approved plan by ID.
    #[arg(long)]
    pub plan: Option<PlanId>,

    /// Execution mode (`standard` or `cybersecurity`).
    #[arg(long, value_enum, default_value_t = RunModeArg::Standard)]
    pub mode: RunModeArg,

    /// Approved security scope ID (required for `--mode cybersecurity`).
    #[arg(long)]
    pub scope: Option<ScopeId>,

    /// Plan-review mode override (`off`, `on`, `auto`; cannot weaken policy).
    #[arg(long, value_enum)]
    pub plan_review: Option<PlanReviewArg>,

    /// Validate policy, bindings, and roles without starting inference or workers.
    #[arg(long)]
    pub dry_run: bool,
}

/// Arguments for `rookery plan`.
#[derive(Debug, Args)]
pub struct PlanArgs {
    /// Plan subcommand.
    #[command(subcommand)]
    pub command: PlanCommand,
}

/// Subcommands under `rookery plan`.
#[derive(Debug, Subcommand)]
pub enum PlanCommand {
    /// Create a new versioned plan from a goal.
    Create {
        /// Project ID.
        #[arg(long)]
        project: ProjectId,
        /// Team preset name.
        #[arg(long)]
        team: TeamName,
        /// Inline goal text.
        #[arg(long, conflicts_with = "goal_file")]
        goal: Option<String>,
        /// File containing the goal text.
        #[arg(long, conflicts_with = "goal")]
        goal_file: Option<PathBuf>,
        /// User constraints (repeatable).
        #[arg(long = "constraint")]
        constraints: Vec<String>,
        /// Plan-review mode override.
        #[arg(long, value_enum)]
        plan_review: Option<PlanReviewArg>,
    },
    /// Show plan revisions, findings, clarification questions, decisions, and approvals.
    Show {
        /// Plan ID.
        plan_id: PlanId,
    },
    /// Trigger an independent plan review on the current revision.
    Review {
        /// Plan ID.
        plan_id: PlanId,
    },
    /// Answer a clarification question on a plan.
    Answer {
        /// Plan ID.
        plan_id: PlanId,
        /// Question ID.
        question_id: QuestionId,
        /// Answer text.
        answer: String,
    },
    /// Approve an exact revision of a plan.
    Approve {
        /// Plan ID.
        plan_id: PlanId,
        /// Exact revision number to approve.
        #[arg(long, value_parser = parse_revision)]
        revision: RevisionNumber,
    },
}

/// Shared single-`RUN_ID` argument struct.
#[derive(Debug, Args)]
pub struct RunIdArg {
    /// Run ID.
    pub run_id: RunId,
}

/// Arguments for `rookery logs`.
#[derive(Debug, Args)]
pub struct LogsArgs {
    /// Run ID.
    pub run_id: RunId,
    /// Filter to a specific agent/worker ID.
    #[arg(long)]
    pub agent: Option<WorkerId>,
    /// Return events strictly after this sequence cursor.
    #[arg(long)]
    pub after: Option<u64>,
    /// Maximum number of events to return.
    #[arg(long)]
    pub limit: Option<u32>,
}

/// Arguments for `rookery attach`.
#[derive(Debug, Args)]
pub struct AttachArgs {
    /// Run ID.
    pub run_id: RunId,
    /// Agent/worker ID.
    pub agent_id: WorkerId,
    /// Resume SSE stream after this event sequence ID.
    #[arg(long)]
    pub last_event_id: Option<u64>,
    /// Stop after printing this many events (useful for scripts/tests).
    #[arg(long)]
    pub max_events: Option<usize>,
}

/// Arguments for `rookery message`.
#[derive(Debug, Args)]
pub struct MessageArgs {
    /// Run ID.
    pub run_id: RunId,
    /// Recipient agent/worker ID.
    pub agent_id: WorkerId,
    /// Message text (treated as data by the daemon).
    pub body: String,
    /// Optional correlation ID.
    #[arg(long)]
    pub correlation_id: Option<CorrelationId>,
    /// Optional explicit idempotency key (generated automatically if omitted).
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

/// Arguments for `rookery stop`.
#[derive(Debug, Args)]
pub struct StopRunArgs {
    /// Run ID.
    pub run_id: RunId,
    /// Stop mode (`checkpoint` or `stop-workers`).
    #[arg(long, value_enum, default_value_t = StopModeArg::Checkpoint)]
    pub mode: StopModeArg,
}

/// Arguments for `rookery decisions`.
#[derive(Debug, Args)]
pub struct DecisionsArgs {
    /// Decisions subcommand.
    #[command(subcommand)]
    pub command: DecisionsCommand,
}

/// Subcommands under `rookery decisions`.
#[derive(Debug, Subcommand)]
pub enum DecisionsCommand {
    /// List recorded decisions for a run.
    List {
        /// Run ID.
        run_id: RunId,
    },
}

// ---- mcp / dashboard / export / import -------------------------------------

/// Arguments for `rookery mcp`.
#[derive(Debug, Args)]
pub struct McpArgs {
    /// MCP subcommand.
    #[command(subcommand)]
    pub command: McpCommand,
}

/// Subcommands under `rookery mcp`.
#[derive(Debug, Subcommand)]
pub enum McpCommand {
    /// Serve scoped MCP peer tools over the selected transport.
    Serve {
        /// Transport protocol (`stdio`).
        #[arg(long, value_enum, default_value_t = McpTransportArg::Stdio)]
        transport: McpTransportArg,
    },
}

/// Arguments for `rookery dashboard`.
#[derive(Debug, Args)]
#[command(group(
    clap::ArgGroup::new("dashboard_mode")
        .required(true)
        .multiple(false)
        .args(["terminal", "web"])
))]
pub struct DashboardArgs {
    /// Launch the Ratatui terminal dashboard.
    #[arg(long)]
    pub terminal: bool,

    /// Mint a one-time bootstrap code and display the local web UI address.
    #[arg(long)]
    pub web: bool,
}

/// Arguments for `rookery export`.
#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Destination `.tar.gz` archive path.
    #[arg(long)]
    pub output: PathBuf,
}

/// Arguments for `rookery import`.
#[derive(Debug, Args)]
pub struct ImportArgs {
    /// Source `.tar.gz` archive path to validate and import.
    pub archive: PathBuf,

    /// Validate archive, show file list/diff and required profile bindings without writing.
    #[arg(long)]
    pub dry_run: bool,

    /// Target workspace directory for extraction (must not silently overwrite an existing workspace).
    #[arg(long)]
    pub target_dir: Option<PathBuf>,

    /// Explicitly rebind a logical profile name on import (`OLD_PROFILE=NEW_PROFILE`).
    #[arg(long = "rebind", value_parser = parse_profile_rebind)]
    pub rebind: Vec<(ProfileName, ProfileName)>,
}

// ---- CLI ValueEnum wrappers ------------------------------------------------

/// Provider kind CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ProviderArg {
    /// Anthropic Claude.
    Claude,
    /// OpenAI Codex.
    Codex,
    /// Google Gemini via Antigravity.
    #[value(alias = "antigravity", alias = "gemini")]
    Google,
    /// Local inference.
    Local,
}

impl From<ProviderArg> for ProviderKind {
    fn from(value: ProviderArg) -> Self {
        match value {
            ProviderArg::Claude => Self::Claude,
            ProviderArg::Codex => Self::Codex,
            ProviderArg::Google => Self::Google,
            ProviderArg::Local => Self::Local,
        }
    }
}

/// Harness kind CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum HarnessArg {
    /// Claude Code CLI.
    #[value(name = "claude-code")]
    ClaudeCode,
    /// Codex CLI.
    Codex,
    /// Antigravity CLI (`agy`).
    Antigravity,
    /// Qwen Code CLI.
    #[value(name = "qwen-code")]
    QwenCode,
    /// OpenCode CLI.
    #[value(alias = "open-code")]
    Opencode,
}

impl From<HarnessArg> for HarnessKind {
    fn from(value: HarnessArg) -> Self {
        match value {
            HarnessArg::ClaudeCode => Self::ClaudeCode,
            HarnessArg::Codex => Self::Codex,
            HarnessArg::Antigravity => Self::Antigravity,
            HarnessArg::QwenCode => Self::QwenCode,
            HarnessArg::Opencode => Self::Opencode,
        }
    }
}

/// Local inference backend CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum BackendArg {
    /// Ollama.
    Ollama,
    /// llama.cpp server.
    #[value(name = "llama-cpp")]
    LlamaCpp,
    /// vLLM.
    Vllm,
}

impl From<BackendArg> for InferenceBackend {
    fn from(value: BackendArg) -> Self {
        match value {
            BackendArg::Ollama => Self::Ollama,
            BackendArg::LlamaCpp => Self::LlamaCpp,
            BackendArg::Vllm => Self::Vllm,
        }
    }
}

/// Run mode CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum RunModeArg {
    /// Standard development run.
    Standard,
    /// Opt-in defensive cybersecurity run (requires approved scope).
    Cybersecurity,
}

impl From<RunModeArg> for RunMode {
    fn from(value: RunModeArg) -> Self {
        match value {
            RunModeArg::Standard => Self::Standard,
            RunModeArg::Cybersecurity => Self::Cybersecurity,
        }
    }
}

/// Plan-review mode CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum PlanReviewArg {
    /// No independent plan reviewer.
    Off,
    /// Always review substantive plans.
    On,
    /// Review complex/critical/ambiguous plans.
    Auto,
}

impl From<PlanReviewArg> for PlanReviewMode {
    fn from(value: PlanReviewArg) -> Self {
        match value {
            PlanReviewArg::Off => Self::Off,
            PlanReviewArg::On => Self::On,
            PlanReviewArg::Auto => Self::Auto,
        }
    }
}

/// Stop mode CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum StopModeArg {
    /// Gracefully checkpoint workers so runs remain resumable.
    Checkpoint,
    /// Terminate active workers (preserving patches) and cancel runs.
    #[value(name = "stop-workers")]
    StopWorkers,
}

impl From<StopModeArg> for StopMode {
    fn from(value: StopModeArg) -> Self {
        match value {
            StopModeArg::Checkpoint => Self::Checkpoint,
            StopModeArg::StopWorkers => Self::StopWorkers,
        }
    }
}

/// MCP transport CLI argument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum McpTransportArg {
    /// Standard I/O JSON-RPC transport.
    Stdio,
}

fn parse_revision(raw: &str) -> Result<RevisionNumber, String> {
    let n: u32 = raw
        .parse()
        .map_err(|_| format!("invalid revision `{raw}`: expected a positive integer"))?;
    if n == 0 {
        return Err("revision number must be at least 1".to_owned());
    }
    Ok(RevisionNumber(n))
}

fn parse_profile_rebind(raw: &str) -> Result<(ProfileName, ProfileName), String> {
    let (old, new) = raw
        .split_once('=')
        .ok_or_else(|| format!("invalid --rebind `{raw}`: expected OLD_PROFILE=NEW_PROFILE"))?;
    let old = ProfileName::new(old).map_err(|e| e.to_string())?;
    let new = ProfileName::new(new).map_err(|e| e.to_string())?;
    Ok((old, new))
}

fn parse_commit(raw: &str) -> Result<rookery_core::ids::CommitSha, String> {
    rookery_core::ids::CommitSha::new(raw)
        .map_err(|_| format!("invalid commit `{raw}`: expected a full lower-case hex SHA"))
}
