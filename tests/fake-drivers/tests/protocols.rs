use async_trait::async_trait;
use futures::StreamExt;
use rookery_adapters::NativeAdapter;
use rookery_core::{
    config::RuntimeKind,
    domain::{
        catalog::ModelSelector,
        provider::{HarnessKind as H, ProviderKind},
        worker::RoleKind,
    },
    ids::*,
    timestamp::Timestamp,
    traits::{adapter::*, runtime::*},
};
use std::{collections::BTreeMap, path::Path, process::Stdio, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    process::{Child, Command},
    sync::Mutex,
    time::timeout,
};

// Real pipes and child processes behind the same ProcessLauncher boundary
// used by the daemon. Fixture processes never have descendants.
#[derive(Default)]
struct Launcher(Mutex<BTreeMap<ProcessId, Child>>);
fn io_error(_: std::io::Error) -> RuntimeError {
    RuntimeError::new(RuntimeErrorKind::Io, "fixture I/O")
}
#[async_trait]
impl ProcessLauncher for Launcher {
    async fn spawn(&self, cmd: CommandSpec) -> Result<SupervisedProcess, RuntimeError> {
        let mut child = Command::new(cmd.program)
            .args(cmd.args)
            .env_clear()
            .envs(cmd.env)
            .current_dir(cmd.cwd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(io_error)?;
        let id = ProcessId::new();
        let p = SupervisedProcess {
            id,
            identity: ProcessIdentity {
                kind: RuntimeKind::Native,
                pid: child.id(),
                group_id: None,
                start_marker: None,
                instance_id: None,
            },
            stdin: Some(Box::new(child.stdin.take().unwrap())),
            stdout: Some(Box::new(child.stdout.take().unwrap())),
            stderr: Some(Box::new(child.stderr.take().unwrap())),
        };
        self.0.lock().await.insert(id, child);
        Ok(p)
    }
    async fn wait(&self, id: ProcessId) -> Result<ExitReport, RuntimeError> {
        loop {
            if let Some(status) = self
                .0
                .lock()
                .await
                .get_mut(&id)
                .unwrap()
                .try_wait()
                .map_err(io_error)?
            {
                return Ok(ExitReport {
                    code: status.code(),
                    signal: None,
                });
            }
            tokio::time::sleep(Duration::from_millis(2)).await
        }
    }
    async fn terminate(
        &self,
        id: ProcessId,
        _: Duration,
    ) -> Result<TerminationReport, RuntimeError> {
        self.0
            .lock()
            .await
            .get_mut(&id)
            .unwrap()
            .kill()
            .await
            .map_err(io_error)?;
        Ok(TerminationReport {
            exit: Some(self.wait(id).await?),
            tree_gone: true,
            forced: true,
        })
    }
}
async fn ollama() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0; 1024];
        let n = stream.read(&mut buf).await.unwrap();
        assert!(buf[..n].starts_with(b"GET /api/tags "));
        stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n{\"models\":[{\"name\":\"qwen:4b\"}]}").await.unwrap();
    });
    endpoint
}
fn assignment(root: &Path, h: H) -> WorkerAssignment {
    let worker_id = WorkerId::new();
    let run_id = RunId::new();
    let provider = h.supported_providers()[0];
    let local = provider == ProviderKind::Local;
    WorkerAssignment {
        run_id,
        worker_id,
        task_id: None,
        role: RoleName::new("review").unwrap(),
        role_kind: RoleKind::Reviewer,
        profile: ProfileName::new("fixture").unwrap(),
        provider,
        harness: h,
        route: RouteId::new("route").unwrap(),
        model: if local {
            ModelSelector::Local {
                model_ref: LocalModelRef::new("small").unwrap(),
            }
        } else {
            ModelSelector::Provider {
                model_id: "model".into(),
            }
        },
        account_ref: (!local).then(|| AccountRef::new("tester").unwrap()),
        local_endpoint: None,
        executable: root.join(format!("{}{}", h.as_str(), std::env::consts::EXE_SUFFIX)),
        workspace: Workspace {
            id: WorkspaceId::new(),
            worker_id,
            run_id,
            runtime: RuntimeLabel::new("fixture").unwrap(),
            kind: RuntimeKind::Native,
            root: root.into(),
            branch: None,
            base_commit: CommitSha::new("a".repeat(40)).unwrap(),
            temp_dir: root.into(),
            config_dir: root.into(),
            read_only: true,
            created_at: Timestamp::now_utc(),
        },
        permission_mode: PermissionMode::ReadOnly,
        mcp: None,
        env: Default::default(),
    }
}
// A concurrently forked process can inherit a writable copy descriptor
// until exec, making the new program temporarily unexecutable on Linux.
// Use the already-built binary with a per-harness argv[0].
fn link_fixture(path: &Path) {
    let binary = env!("CARGO_BIN_EXE_rookery-fake-drivers");
    #[cfg(unix)]
    std::os::unix::fs::symlink(binary, path).unwrap();
    #[cfg(not(unix))]
    std::fs::copy(binary, path).unwrap();
}

async fn session(root: &Path, h: H, mode: &str) -> AgentSession {
    let mut a = assignment(root, h);
    if a.provider == ProviderKind::Local {
        a.local_endpoint = Some(ollama().await)
    }
    link_fixture(&a.executable);
    a.env.insert("ROOKERY_FIXTURE".into(), mode.into());
    let adapter = NativeAdapter::new(h)
        .with_local_model(LocalModelRef::new("small").unwrap(), "qwen:4b".into());
    adapter
        .start(
            LaunchRequest {
                assignment: a,
                resume: None,
            },
            Arc::new(Launcher::default()),
        )
        .await
        .unwrap()
}
async fn next(s: &mut AgentSession) -> AdapterEvent {
    timeout(Duration::from_secs(8), s.events.next())
        .await
        .unwrap()
        .unwrap()
}
async fn submit(s: &AgentSession) {
    s.control
        .submit_turn(TurnInput {
            text: "Ω $(ignored) 'quoted'".into(),
            correlation_id: None,
        })
        .await
        .unwrap();
}
#[tokio::test]
async fn serial_turns_and_resume() {
    for h in H::ALL {
        let dir = tempfile::tempdir().unwrap();
        let mut s = session(dir.path(), h, "normal").await;
        for _ in 0..2 {
            submit(&s).await;
            let mut output = false;
            loop {
                match next(&mut s).await {
                    AdapterEvent::OutputDelta { text } => {
                        assert_eq!(text, "ok");
                        output = true
                    }
                    AdapterEvent::TurnCompleted { outcome, .. } => {
                        assert_eq!(outcome, TurnOutcome::Completed);
                        break;
                    }
                    AdapterEvent::SessionStarted { .. } => {}
                    other => panic!("{h} unexpected {other:?}"),
                }
            }
            assert!(output);
            assert_eq!(s.control.session_id(), Some(SessionId("fixture".into())));
            assert_eq!(s.control.health().await, SessionHealth::Idle);
        }
        assert!(
            s.control
                .shutdown(ShutdownMode::Immediate)
                .await
                .unwrap()
                .tree_gone
        );
    }
}
#[tokio::test]
async fn errors_are_classified_and_unsupported_approvals_fail_closed() {
    use FailureClass::*;
    for h in H::ALL {
        for (mode, class) in [
            ("malformed", MalformedOutput),
            ("truncated", MalformedOutput),
            ("auth", AuthRequired),
            ("quota", QuotaExhausted),
            ("crash", Crashed),
            ("approval", UnsupportedCapability),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut s = session(dir.path(), h, mode).await;
            submit(&s).await;
            loop {
                match next(&mut s).await {
                    AdapterEvent::SessionStarted { .. } => {}
                    AdapterEvent::ApprovalRequested { request_id, .. }
                        if h == H::Codex && mode == "approval" =>
                    {
                        s.control
                            .respond_approval(
                                request_id,
                                ApprovalResponse::Deny {
                                    reason: "fixture".into(),
                                },
                            )
                            .await
                            .unwrap();
                        assert!(s
                            .control
                            .respond_approval(request_id, ApprovalResponse::Allow)
                            .await
                            .is_err());
                        assert!(matches!(
                            next(&mut s).await,
                            AdapterEvent::TurnCompleted { .. }
                        ));
                        break;
                    }
                    AdapterEvent::Error { class: actual, .. } => {
                        assert_eq!(actual, class, "{h} {mode}");
                        break;
                    }
                    other => panic!("{h} {mode} got {other:?}"),
                }
            }
            s.control.shutdown(ShutdownMode::Immediate).await.unwrap();
        }
    }
}
#[tokio::test]
async fn local_routes_fail_closed() {
    let dir = tempfile::tempdir().unwrap();
    let mut a = assignment(dir.path(), H::QwenCode);
    let adapter = NativeAdapter::new(a.harness);
    for endpoint in [
        "https://example.org",
        "http://127.0.0.1/?x=1",
        "http://127.0.0.1/other",
    ] {
        a.local_endpoint = Some(endpoint.into());
        assert_eq!(
            adapter
                .discover_models(&Launcher::default(), &a)
                .await
                .unwrap_err()
                .class,
            FailureClass::AmbiguousDenial
        )
    }
}

#[tokio::test]
async fn agy_only_accepts_edit_mode_for_a_writer() {
    for read_only in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let mut a = assignment(dir.path(), H::Antigravity);
        link_fixture(&a.executable);
        a.env.insert("ROOKERY_FIXTURE".into(), "edits".into());
        if !read_only {
            a.workspace.read_only = false;
            a.role_kind = RoleKind::Developer;
            a.permission_mode = PermissionMode::WorkspaceWrite
        }
        let mut s = NativeAdapter::new(H::Antigravity)
            .start(
                LaunchRequest {
                    assignment: a,
                    resume: None,
                },
                Arc::new(Launcher::default()),
            )
            .await
            .unwrap();
        submit(&s).await;
        if read_only {
            assert!(matches!(
                next(&mut s).await,
                AdapterEvent::Error {
                    class: FailureClass::AmbiguousDenial,
                    ..
                }
            ))
        } else {
            assert!(matches!(
                next(&mut s).await,
                AdapterEvent::SessionStarted { .. }
            ))
        }
        s.control.shutdown(ShutdownMode::Immediate).await.unwrap();
    }
}

#[path = "../../live/adapters.rs"]
mod live;

#[tokio::test]
async fn busy_delivery_stays_queued_and_shutdown_ends_stream() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = session(dir.path(), H::ClaudeCode, "hold").await;
    submit(&s).await;
    let result = s
        .control
        .deliver_message(&MessageDelivery {
            message_id: MessageId::new(),
            sender_label: "peer".into(),
            body: "untrusted".into(),
            correlation_id: None,
        })
        .await
        .unwrap();
    assert!(matches!(result, DeliveryOutcome::Queued { .. }));
    s.control.cancel_turn().await.unwrap();
    assert!(matches!(next(&mut s).await, AdapterEvent::Exited { .. }));
    assert!(s.events.next().await.is_none());
}
