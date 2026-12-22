//! Command dispatcher wiring `Cli` subcommands to local modules and the
//! authenticated loopback `OperatorClient`.

use std::io::Write;
use std::path::Path;

use rookery_core::api::operator::{
    paths as api_paths, AddModelRequest, AddProfileRequest, AnswerQuestionRequest,
    ApprovePlanRequest, ApproveScopeRequest, CheckStatus, CreatePlanRequest, CreateRunRequest,
    CreateScopeRequest, DaemonStopRequest, DiscoverRequest, LogsQuery, ModelDoctorRequest,
    OperatorMessageRequest, RenameProfileRequest, SimulateRoutingRequest, StopRunRequest,
};
use rookery_core::api::MAX_REQUEST_BYTES;
use rookery_core::domain::security::ScopeDocument;
use rookery_core::error::ExitCode;
use rookery_core::ids::IdempotencyKey;
use rookery_core::redact::redact;
use serde::Serialize;

use crate::archive::{export_workspace, import_workspace};
use crate::cli::{
    AttachArgs, CatalogCommand, Cli, Command, CriteriaCommand, DaemonCommand, DecisionsCommand,
    DepsCommand, FixtureArg, McpCommand, ModelsCommand, PlanCommand, PoolsCommand, ProfilesCommand,
    RecoveryCommand, RoutesCommand, RoutingCommand, SecurityCommand, SecurityScopeCommand,
    TaskCommand,
};
use crate::client::{DaemonStarter, OperatorClient};
use crate::daemon::{run_foreground, LocalDaemonStarter};
use crate::doctor::{inspect_dependencies, load_dependency_lock, run_deps_install, run_doctor};
use crate::error::{CliError, CliResult};
use crate::init::run_init;
use crate::output::{
    emit, emit_error, fmt_ack, fmt_answer_question, fmt_approval_view, fmt_cleanup, fmt_create_run,
    fmt_daemon_status, fmt_decisions, fmt_deps_install, fmt_deps_plan, fmt_discover, fmt_doctor,
    fmt_event, fmt_export, fmt_import, fmt_init, fmt_logs, fmt_message_accepted, fmt_model,
    fmt_model_list, fmt_plan_view, fmt_profile, fmt_profile_list, fmt_reauth, fmt_route,
    fmt_route_list, fmt_routing_explain, fmt_routing_simulate, fmt_run_control, fmt_run_status,
    fmt_scope, fmt_stop_report, fmt_usage, fmt_verify_profile, fmt_verify_route, fmt_web_bootstrap,
    OutputMode, WebDashboardBootstrapView,
};
use crate::output::{
    fmt_pools, fmt_quality_baseline, fmt_recovery_action, fmt_recovery_simulate, fmt_routes_health,
    fmt_run_recovery, fmt_task_action, QualityBaselineView,
};
use crate::paths::RookeryPaths;
use rookery_core::api::operator::{
    ReplaceLeadRequest, ReplacePlanReviewerRequest, ReplaceReviewerRequest, ResumeRecoveryRequest,
    SimulateRecoveryRequest, SimulationFixture, WaiveCriterionRequest,
};

#[derive(Debug, Serialize)]
struct VersionBanner<'a> {
    name: &'a str,
    version: &'a str,
    api_version: &'a str,
}

/// Execute a parsed [`Cli`] command, writing output to `stdout` and errors to
/// `stderr`, returning the portable [`ExitCode`].
pub async fn execute<W1: Write, W2: Write>(cli: Cli, stdout: &mut W1, stderr: &mut W2) -> ExitCode {
    execute_with_starter(cli, stdout, stderr, &LocalDaemonStarter).await
}

/// Execute a parsed [`Cli`] command with an injected [`DaemonStarter`] (used
/// for tests and future integration wiring).
pub async fn execute_with_starter<W1: Write, W2: Write>(
    cli: Cli,
    stdout: &mut W1,
    stderr: &mut W2,
    starter: &dyn DaemonStarter,
) -> ExitCode {
    let mode = if cli.json {
        OutputMode::Json
    } else {
        OutputMode::Human
    };
    let paths = RookeryPaths::resolve(cli.config_dir, cli.state_dir, cli.workspace_dir);
    let env_endpoint = std::env::var("ROOKERY_DAEMON_BIND")
        .ok()
        .filter(|v| !v.trim().is_empty());
    let endpoint = cli.endpoint.as_deref().or(env_endpoint.as_deref());

    match dispatch(cli.command, &paths, endpoint, mode, stdout, starter).await {
        Ok(code) => code,
        Err(err) => {
            emit_error(mode, stderr, &err);
            err.exit_code()
        }
    }
}

async fn dispatch<W: Write>(
    command: Option<Command>,
    paths: &RookeryPaths,
    endpoint: Option<&str>,
    mode: OutputMode,
    stdout: &mut W,
    starter: &dyn DaemonStarter,
) -> CliResult<ExitCode> {
    let Some(cmd) = command else {
        match mode {
            OutputMode::Json => {
                let banner = VersionBanner {
                    name: rookery_core::APP_NAME,
                    version: env!("CARGO_PKG_VERSION"),
                    api_version: rookery_core::api::API_VERSION,
                };
                emit(mode, stdout, &banner, |_, _| Ok(()))?;
            }
            OutputMode::Human => {
                use clap::CommandFactory;
                let mut help_buf = Vec::new();
                let _ = Cli::command().write_help(&mut help_buf);
                stdout.write_all(&help_buf)?;
                writeln!(stdout)?;
            }
        }
        return Ok(ExitCode::Success);
    };

    match cmd {
        Command::Init(args) => {
            let report = run_init(paths, args.force)?;
            emit(mode, stdout, &report, fmt_init)?;
            Ok(ExitCode::Success)
        }

        Command::Doctor(args) => {
            let report = run_doctor(paths, endpoint, args.lock.as_deref(), None).await;
            emit(mode, stdout, &report, fmt_doctor)?;
            if report.passed() {
                Ok(ExitCode::Success)
            } else if report
                .checks
                .iter()
                .any(|c| c.status == CheckStatus::Fail && c.name.starts_with("tool."))
            {
                Ok(ExitCode::Dependency)
            } else if report
                .checks
                .iter()
                .any(|c| c.status == CheckStatus::Fail && c.name.starts_with("config."))
            {
                Ok(ExitCode::Config)
            } else {
                Ok(ExitCode::Failure)
            }
        }

        Command::Deps(args) => match args.command {
            DepsCommand::Plan { lock } => {
                let (source, dep_lock) = load_dependency_lock(paths, lock.as_deref())?;
                let report = inspect_dependencies(source, &dep_lock, None).await;
                emit(mode, stdout, &report, fmt_deps_plan)?;
                Ok(ExitCode::Success)
            }
            DepsCommand::Install { lock, tool, yes } => {
                let report =
                    run_deps_install(paths, lock.as_deref(), tool.as_deref(), yes, None).await?;
                emit(mode, stdout, &report, fmt_deps_install)?;
                if report.missing_required.is_empty() {
                    Ok(ExitCode::Success)
                } else {
                    Ok(ExitCode::Dependency)
                }
            }
        },

        Command::Profiles(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                ProfilesCommand::Add {
                    provider,
                    name,
                    harness,
                    runtime,
                    account_ref,
                    model_ref,
                } => {
                    let req = AddProfileRequest {
                        name,
                        provider: provider.into(),
                        harness: harness.map(Into::into),
                        runtime,
                        account_ref,
                        model_ref,
                    };
                    let profile = client.profiles_add(&req).await?;
                    emit(mode, stdout, &profile, fmt_profile)?;
                }
                ProfilesCommand::List => {
                    let list = client.profiles_list().await?;
                    emit(mode, stdout, &list, fmt_profile_list)?;
                }
                ProfilesCommand::Verify {
                    name,
                    attest_calibration,
                } => {
                    let resp = client
                        .profiles_verify_with_attestation(&name, attest_calibration)
                        .await?;
                    emit(mode, stdout, &resp, fmt_verify_profile)?;
                }
                ProfilesCommand::Reauthenticate { name } => {
                    let resp = client.profiles_reauthenticate(&name).await?;
                    emit(mode, stdout, &resp, fmt_reauth)?;
                }
                ProfilesCommand::Rename { old_name, new_name } => {
                    let resp = client
                        .profiles_rename(&old_name, &RenameProfileRequest { new_name })
                        .await?;
                    emit(mode, stdout, &resp, fmt_profile)?;
                }
                ProfilesCommand::Remove { name } => {
                    let ack = client.profiles_remove(&name).await?;
                    emit(mode, stdout, &ack, |a, w| {
                        fmt_ack(&format!("Removed profile `{name}`"), a, w)
                    })?;
                }
            }
            Ok(ExitCode::Success)
        }

        Command::Models(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                ModelsCommand::List => {
                    let list = client.models_list().await?;
                    emit(mode, stdout, &list, fmt_model_list)?;
                    Ok(ExitCode::Success)
                }
                ModelsCommand::Add {
                    profile,
                    backend,
                    model,
                } => {
                    let req = AddModelRequest {
                        profile,
                        backend: backend.into(),
                        model,
                    };
                    let view = client.models_add(&req).await?;
                    emit(mode, stdout, &view, fmt_model)?;
                    Ok(ExitCode::Success)
                }
                ModelsCommand::Doctor { profile } => {
                    let report = client
                        .models_doctor(&ModelDoctorRequest { profile })
                        .await?;
                    emit(mode, stdout, &report, fmt_doctor)?;
                    if report.passed() {
                        Ok(ExitCode::Success)
                    } else {
                        Ok(ExitCode::Dependency)
                    }
                }
            }
        }

        Command::Catalog(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                CatalogCommand::List { purpose } => {
                    let list = client.catalog_list(purpose.as_deref()).await?;
                    emit(mode, stdout, &list, fmt_route_list)?;
                }
                CatalogCommand::Show { route_id } => {
                    let entry = client.catalog_show(&route_id).await?;
                    emit(mode, stdout, &entry, fmt_route)?;
                }
                CatalogCommand::Verify {
                    route_id,
                    attest_calibration,
                } => {
                    let resp = client
                        .catalog_verify_with_attestation(&route_id, attest_calibration)
                        .await?;
                    emit(mode, stdout, &resp, fmt_verify_route)?;
                }
                CatalogCommand::Discover { profile } => {
                    let resp = client
                        .catalog_discover(&DiscoverRequest { profile })
                        .await?;
                    emit(mode, stdout, &resp, fmt_discover)?;
                }
            }
            Ok(ExitCode::Success)
        }

        Command::Security(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                SecurityCommand::Scope(scope_args) => match scope_args.command {
                    SecurityScopeCommand::Create {
                        project,
                        file,
                        revise,
                    } => {
                        let document = read_scope_document(&file, &project)?;
                        let view = client
                            .security_scope_create(&CreateScopeRequest { document, revise })
                            .await?;
                        emit(mode, stdout, &view, fmt_scope)?;
                    }
                    SecurityScopeCommand::Show { scope_id, revision } => {
                        let view = client.security_scope_show(&scope_id, revision).await?;
                        emit(mode, stdout, &view, fmt_scope)?;
                    }
                    SecurityScopeCommand::Approve { scope_id, revision } => {
                        let view = client
                            .security_scope_approve(&scope_id, &ApproveScopeRequest { revision })
                            .await?;
                        emit(mode, stdout, &view, fmt_scope)?;
                    }
                    SecurityScopeCommand::Revoke { scope_id } => {
                        let view = client.security_scope_revoke(&scope_id).await?;
                        emit(mode, stdout, &view, fmt_scope)?;
                    }
                },
            }
            Ok(ExitCode::Success)
        }

        Command::Routing(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                RoutingCommand::Simulate {
                    project,
                    team,
                    goal,
                } => {
                    let resp = client
                        .routing_simulate(&SimulateRoutingRequest {
                            project,
                            team,
                            goal,
                            tasks: Vec::new(),
                        })
                        .await?;
                    emit(mode, stdout, &resp, fmt_routing_simulate)?;
                }
                RoutingCommand::Explain { run_id, task_id } => {
                    let resp = client.routing_explain(&run_id, &task_id).await?;
                    emit(mode, stdout, &resp, fmt_routing_explain)?;
                }
            }
            Ok(ExitCode::Success)
        }

        Command::Usage(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let usage = client
                .run_usage_by(&args.run_id, args.by.map(Into::into))
                .await?;
            emit(mode, stdout, &usage, fmt_usage)?;
            Ok(ExitCode::Success)
        }

        Command::Routes(args) => match args.command {
            RoutesCommand::Health => {
                let client =
                    OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
                let health = client.routes_health().await?;
                emit(mode, stdout, &health, fmt_routes_health)?;
                Ok(ExitCode::Success)
            }
        },

        Command::Pools(args) => match args.command {
            PoolsCommand::Show => {
                let client =
                    OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
                let pools = client.pools().await?;
                emit(mode, stdout, &pools, fmt_pools)?;
                Ok(ExitCode::Success)
            }
        },

        Command::Recovery(args) => {
            run_recovery_command(args.command, paths, endpoint, mode, stdout, starter).await
        }

        Command::Criteria(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let resp = match args.command {
                CriteriaCommand::Waive {
                    task_id,
                    criterion,
                    reason,
                } => {
                    if reason.trim().is_empty() {
                        return Err(CliError::Usage(
                            "`--reason` must say why the criterion is waived".into(),
                        ));
                    }
                    client
                        .criteria_waive(&task_id, &criterion, &WaiveCriterionRequest { reason })
                        .await?
                }
                CriteriaCommand::Recheck { task_id } => client.criteria_recheck(&task_id).await?,
            };
            emit(mode, stdout, &resp, fmt_task_action)?;
            Ok(ExitCode::Success)
        }

        Command::Task(args) => match args.command {
            TaskCommand::Resume { task_id } => {
                let client =
                    OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
                let resp = client.task_resume(&task_id).await?;
                emit(mode, stdout, &resp, fmt_task_action)?;
                Ok(ExitCode::Success)
            }
        },

        Command::Daemon(args) => match args.command {
            DaemonCommand::Start { foreground } => {
                if foreground {
                    run_foreground(paths).await?;
                    return Ok(ExitCode::Success);
                }
                // If already running and healthy, report its status cleanly.
                if let Ok(client) = OperatorClient::connect_or_start(paths, endpoint, None).await {
                    if let Ok(status) = client.daemon_status().await {
                        emit(mode, stdout, &status, fmt_daemon_status)?;
                        return Ok(ExitCode::Success);
                    }
                }
                let conn = starter.start(paths)?;
                let client = OperatorClient::new(conn)?;
                let status = client.daemon_status().await?;
                emit(mode, stdout, &status, fmt_daemon_status)?;
                Ok(ExitCode::Success)
            }
            DaemonCommand::Status => {
                let client = OperatorClient::connect_or_start(paths, endpoint, None).await?;
                let status = client.daemon_status().await?;
                emit(mode, stdout, &status, fmt_daemon_status)?;
                Ok(ExitCode::Success)
            }
            DaemonCommand::Stop { mode: stop_mode } => {
                let client = OperatorClient::connect_or_start(paths, endpoint, None).await?;
                let report = client
                    .daemon_stop(&DaemonStopRequest {
                        mode: stop_mode.into(),
                    })
                    .await?;
                emit(mode, stdout, &report, fmt_stop_report)?;
                Ok(ExitCode::Success)
            }
        },

        Command::Run(args) => {
            if args.team.is_none() && args.profile.is_none() {
                return Err(CliError::Usage(
                    "specify `--team <TEAM>` or `--profile <PROFILE>` for `rookery run`".into(),
                ));
            }
            let goal = resolve_goal(args.goal, args.goal_file.as_deref())?;
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let req = CreateRunRequest {
                project: args.project,
                team: args.team,
                profile: args.profile,
                goal,
                plan_id: args.plan,
                mode: args.mode.into(),
                scope: args.scope,
                plan_review: args.plan_review.map(Into::into),
                dry_run: args.dry_run,
            };
            let resp = client.runs_create(&req).await?;
            emit(mode, stdout, &resp, fmt_create_run)?;
            Ok(ExitCode::Success)
        }

        Command::Plan(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                PlanCommand::Create {
                    project,
                    team,
                    goal,
                    goal_file,
                    constraints,
                    plan_review,
                } => {
                    let goal = resolve_goal(goal, goal_file.as_deref())?.ok_or_else(|| {
                        CliError::Usage(
                            "specify `--goal <TEXT>` or `--goal-file <PATH>` for `plan create`"
                                .into(),
                        )
                    })?;
                    let view = client
                        .plans_create(&CreatePlanRequest {
                            project,
                            team,
                            goal,
                            constraints,
                            plan_review: plan_review.map(Into::into),
                        })
                        .await?;
                    emit(mode, stdout, &view, fmt_plan_view)?;
                }
                PlanCommand::Show { plan_id } => {
                    let view = client.plan_show(&plan_id).await?;
                    emit(mode, stdout, &view, fmt_plan_view)?;
                }
                PlanCommand::Review { plan_id } => {
                    let view = client.plan_review(&plan_id).await?;
                    emit(mode, stdout, &view, fmt_plan_view)?;
                }
                PlanCommand::Answer {
                    plan_id,
                    question_id,
                    answer,
                } => {
                    let resp = client
                        .plan_answer(&plan_id, &question_id, &AnswerQuestionRequest { answer })
                        .await?;
                    emit(mode, stdout, &resp, fmt_answer_question)?;
                }
                PlanCommand::Approve { plan_id, revision } => {
                    let resp = client
                        .plan_approve(&plan_id, &ApprovePlanRequest { revision })
                        .await?;
                    emit(mode, stdout, &resp, fmt_approval_view)?;
                }
            }
            Ok(ExitCode::Success)
        }

        Command::Status(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let status = client.run_status(&args.run_id).await?;
            emit(mode, stdout, &status, fmt_run_status)?;
            Ok(ExitCode::Success)
        }

        Command::Logs(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let logs = client
                .run_logs(
                    &args.run_id,
                    &LogsQuery {
                        agent: args.agent,
                        after: args.after,
                        limit: args.limit,
                    },
                )
                .await?;
            emit(mode, stdout, &logs, fmt_logs)?;
            Ok(ExitCode::Success)
        }

        Command::Attach(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            run_attach(&client, &args, mode, stdout).await
        }

        Command::Message(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let key = args
                .idempotency_key
                .unwrap_or_else(|| format!("cli-{}", uuid::Uuid::new_v4()));
            let resp = client
                .run_send_message(
                    &args.run_id,
                    &args.agent_id,
                    &OperatorMessageRequest {
                        body: args.body,
                        correlation_id: args.correlation_id,
                        idempotency_key: Some(IdempotencyKey(key)),
                    },
                )
                .await?;
            emit(mode, stdout, &resp, fmt_message_accepted)?;
            Ok(ExitCode::Success)
        }

        Command::Pause(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let resp = client.run_pause(&args.run_id).await?;
            emit(mode, stdout, &resp, fmt_run_control)?;
            Ok(ExitCode::Success)
        }

        Command::Resume(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let resp = client.run_resume(&args.run_id).await?;
            emit(mode, stdout, &resp, fmt_run_control)?;
            Ok(ExitCode::Success)
        }

        Command::Stop(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let resp = client
                .run_stop(
                    &args.run_id,
                    &StopRunRequest {
                        mode: args.mode.into(),
                    },
                )
                .await?;
            emit(mode, stdout, &resp, fmt_run_control)?;
            Ok(ExitCode::Success)
        }

        Command::Cleanup(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            let resp = client.run_cleanup(&args.run_id).await?;
            emit(mode, stdout, &resp, fmt_cleanup)?;
            Ok(ExitCode::Success)
        }

        Command::Decisions(args) => {
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            match args.command {
                DecisionsCommand::List { run_id } => {
                    let list = client.run_decisions(&run_id).await?;
                    emit(mode, stdout, &list, fmt_decisions)?;
                }
            }
            Ok(ExitCode::Success)
        }

        Command::Mcp(args) => match args.command {
            McpCommand::Serve { .. } => {
                let server = rookery_server::mcp::RookeryMcpServer::from_env()
                    .await
                    .map_err(|e| CliError::Unauthorized(redact(&format!("{e:?}")).into_owned()))?;
                server
                    .serve_stdio()
                    .await
                    .map_err(|e| CliError::Failure(redact(&format!("{e:?}")).into_owned()))?;
                Ok(ExitCode::Success)
            }
        },

        Command::Dashboard(args) => {
            if args.terminal && !std::io::IsTerminal::is_terminal(&std::io::stdout()) {
                return Err(CliError::Dependency(
                    "dashboard --terminal requires an interactive terminal".into(),
                ));
            }
            let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
            if args.terminal {
                let run = client
                    .runs_list(&Default::default())
                    .await?
                    .runs
                    .into_iter()
                    .max_by_key(|r| r.created_at)
                    .ok_or_else(|| CliError::NotFound("no runs to display".into()))?;
                client.terminal_dashboard(run.id).await?;
                return Ok(ExitCode::Success);
            }
            let boot = client.auth_bootstrap_code().await?;
            let view = WebDashboardBootstrapView {
                url: client.base_url().to_string(),
                bootstrap_path: api_paths::AUTH_BOOTSTRAP.to_owned(),
                code: boot.code,
                expires_at: boot.expires_at,
            };
            emit(mode, stdout, &view, fmt_web_bootstrap)?;
            Ok(ExitCode::Success)
        }

        Command::Export(args) => {
            let report = export_workspace(&paths.workspace_dir, &args.output)?;
            emit(mode, stdout, &report, fmt_export)?;
            Ok(ExitCode::Success)
        }

        Command::Import(args) => {
            let target = args
                .target_dir
                .as_deref()
                .unwrap_or(paths.workspace_dir.as_path());
            let report =
                import_workspace(paths, &args.archive, target, args.dry_run, &args.rebind)?;
            emit(mode, stdout, &report, fmt_import)?;
            Ok(ExitCode::Success)
        }
    }
}

async fn run_recovery_command<W: Write>(
    command: RecoveryCommand,
    paths: &RookeryPaths,
    endpoint: Option<&str>,
    mode: OutputMode,
    stdout: &mut W,
    starter: &dyn DaemonStarter,
) -> CliResult<ExitCode> {
    if let RecoveryCommand::Simulate {
        fixture: FixtureArg::QualityBaseline,
        fixtures_dir,
        report,
        ..
    } = &command
    {
        // Ruling R7: the efficiency quality harness, run locally. It is a
        // scripted simulation: no daemon, no provider call.
        let fixtures_dir = fixtures_dir
            .clone()
            .unwrap_or_else(|| paths.workspace_dir.join("tests/fixtures/quality"));
        let report = report
            .clone()
            .unwrap_or_else(|| paths.workspace_dir.join("docs/verification-report.md"));
        let baseline = rookery_server::efficiency::quality::record_baseline(&fixtures_dir, &report)
            .map_err(|e| CliError::Failure(format!("quality baseline: {}", redact(&e))))?;
        let view = QualityBaselineView {
            fixture: "quality-baseline".into(),
            report: report.display().to_string(),
            fixtures: baseline.results.len(),
            passed: baseline.passed(),
            model_calls: baseline.model_calls(),
            tool_calls: baseline.tool_calls(),
            provider_calls: 0,
        };
        emit(mode, stdout, &view, fmt_quality_baseline)?;
        return Ok(ExitCode::Success);
    }
    let client = OperatorClient::connect_or_start(paths, endpoint, Some(starter)).await?;
    match command {
        RecoveryCommand::Status { run_id } => {
            let status = client.run_recovery(&run_id).await?;
            emit(mode, stdout, &status, fmt_run_recovery)?;
        }
        RecoveryCommand::Resume {
            run_id,
            task_id,
            extend_minutes,
            continue_in_place,
            discard_work,
        } => {
            let req = ResumeRecoveryRequest {
                extend_minutes,
                continue_in_place,
                discard_work,
            };
            let resp = client.recovery_resume(&run_id, &task_id, &req).await?;
            emit(mode, stdout, &resp, fmt_recovery_action)?;
        }
        RecoveryCommand::Simulate {
            fixture,
            project,
            team,
            ..
        } => {
            let (Some(project), Some(team)) = (project, team) else {
                return Err(CliError::Usage(
                    "`--project` and `--team` are required for this fixture".into(),
                ));
            };
            let fixture = match fixture {
                FixtureArg::QuotaAndBudget => SimulationFixture::QuotaAndBudget,
                _ => SimulationFixture::QuotaExhaustion,
            };
            let resp = client
                .recovery_simulate(&SimulateRecoveryRequest {
                    fixture,
                    project,
                    team,
                })
                .await?;
            emit(mode, stdout, &resp, fmt_recovery_simulate)?;
        }
        RecoveryCommand::ReplaceLead { run_id, generation } => {
            let resp = client
                .replace_lead(
                    &run_id,
                    &ReplaceLeadRequest {
                        expected_generation: generation,
                    },
                )
                .await?;
            emit(mode, stdout, &resp, fmt_recovery_action)?;
        }
        RecoveryCommand::ReplaceReviewer {
            run_id,
            task_id,
            commit,
        } => {
            let resp = client
                .replace_reviewer(&run_id, &task_id, &ReplaceReviewerRequest { commit })
                .await?;
            emit(mode, stdout, &resp, fmt_recovery_action)?;
        }
        RecoveryCommand::ReplacePlanReviewer { plan_id, revision } => {
            let resp = client
                .replace_plan_reviewer(&plan_id, &ReplacePlanReviewerRequest { revision })
                .await?;
            emit(mode, stdout, &resp, fmt_recovery_action)?;
        }
    }
    Ok(ExitCode::Success)
}

async fn run_attach<W: Write>(
    client: &OperatorClient,
    args: &AttachArgs,
    mode: OutputMode,
    stdout: &mut W,
) -> CliResult<ExitCode> {
    let stream_fut = client.stream_agent_attach(
        &args.run_id,
        &args.agent_id,
        args.last_event_id,
        args.max_events,
        |event| {
            emit(mode, stdout, &event, fmt_event)?;
            stdout.flush()?;
            Ok(())
        },
    );

    tokio::select! {
        res = stream_fut => {
            let _count = res?;
            Ok(ExitCode::Success)
        }
        _ = tokio::signal::ctrl_c() => {
            Ok(ExitCode::Interrupted)
        }
    }
}

fn resolve_goal(inline: Option<String>, file: Option<&Path>) -> CliResult<Option<String>> {
    if let Some(text) = inline {
        return Ok(Some(text));
    }
    if let Some(path) = file {
        let meta = std::fs::metadata(path).map_err(|e| {
            CliError::Config(format!("cannot read goal file `{}`: {e}", path.display()))
        })?;
        if meta.len() as usize > MAX_REQUEST_BYTES {
            return Err(CliError::Usage(format!(
                "goal file `{}` ({} bytes) exceeds maximum request size ({MAX_REQUEST_BYTES} bytes)",
                path.display(),
                meta.len()
            )));
        }
        let text = std::fs::read_to_string(path).map_err(|e| {
            CliError::Config(format!("cannot read goal file `{}`: {e}", path.display()))
        })?;
        return Ok(Some(text));
    }
    Ok(None)
}

fn read_scope_document(
    file: &Path,
    expected_project: &rookery_core::ids::ProjectId,
) -> CliResult<ScopeDocument> {
    let raw = std::fs::read_to_string(file).map_err(|e| {
        CliError::Config(format!("cannot read scope file `{}`: {e}", file.display()))
    })?;
    let doc: ScopeDocument = toml::from_str(&raw).map_err(|e| {
        CliError::Config(format!(
            "invalid security scope TOML in `{}`: {}",
            file.display(),
            redact(&e.to_string())
        ))
    })?;
    if &doc.project != expected_project {
        return Err(CliError::Config(format!(
            "scope file `{}` targets project `{}`, which does not match `--project {}`",
            file.display(),
            doc.project,
            expected_project
        )));
    }
    Ok(doc)
}
