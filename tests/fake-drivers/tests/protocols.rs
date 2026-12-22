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
        account_proxy: None,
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
            let mut incident_class = None;
            let mut s = session(dir.path(), h, mode).await;
            submit(&s).await;
            loop {
                match next(&mut s).await {
                    AdapterEvent::SessionStarted { .. } => {}
                    // Deliberate minimal change: an incident precedes its Error.
                    AdapterEvent::Incident(r) => {
                        incident_class = Some(r.class);
                    }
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
                        if let Some(c) = incident_class {
                            assert_eq!(c, actual, "{h} {mode} incident class");
                        }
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

// Resilience classification (typed incidents) and the fixture modes that
// drive it. Live provider error shapes are unverified.
mod resilience {
    use super::*;
    use rookery_adapters::classify_error;
    use rookery_core::resilience::{Confidence, IncidentReport, ResetSource};
    use serde_json::json;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_unix_millis(secs * 1000).unwrap()
    }
    /// Run one turn in `mode`; return the incident, the error class and what
    /// followed the error, asserting the incident came immediately before it.
    async fn failure(h: H, mode: &str) -> (Option<IncidentReport>, FailureClass) {
        let dir = tempfile::tempdir().unwrap();
        let mut s = session(dir.path(), h, mode).await;
        submit(&s).await;
        let mut incident = None;
        let class = loop {
            match next(&mut s).await {
                AdapterEvent::SessionStarted { .. } => {}
                AdapterEvent::Incident(r) => {
                    assert!(incident.is_none(), "{h} {mode} two incidents");
                    incident = Some(r)
                }
                AdapterEvent::Error { class, .. } => break class,
                other => panic!("{h} {mode} got {other:?}"),
            }
        };
        assert!(matches!(next(&mut s).await, AdapterEvent::Exited { .. }));
        (incident, class)
    }

    #[test]
    fn ratelimit_seconds_is_typed_rate_limit() {
        let now = at(1_800_000_000);
        let p = json!({"type":"rate_limit_error","status":429,"retry_after":30});
        let (class, r) = classify_error(H::ClaudeCode, &p, now);
        let r = r.unwrap();
        assert_eq!(class, FailureClass::RateLimited);
        assert_eq!(r.retry_after, Some(at(1_800_000_030)));
        assert_eq!(r.confidence, Confidence::Typed);
        assert_eq!(r.reset_source, ResetSource::ProviderBody);
        let hdr = json!({"status":429,"headers":{"Retry-After":"30"}});
        let r = classify_error(H::Codex, &hdr, now).1.unwrap();
        assert_eq!(r.retry_after, Some(at(1_800_000_030)));
        assert_eq!(r.reset_source, ResetSource::ProviderHeader);
        assert_eq!(r.confidence, Confidence::Typed);
    }
    #[test]
    fn ratelimit_date_parses_http_date() {
        let now = at(1_800_000_000);
        // 1_800_000_090 = Fri, 15 Jan 2027 08:01:30 GMT
        let p = json!({"type":"rate_limit_error","retry_after":"Fri, 15 Jan 2027 08:01:30 GMT"});
        let r = classify_error(H::Antigravity, &p, now).1.unwrap();
        assert_eq!(r.retry_after, Some(at(1_800_000_090)));
        // Past, malformed and beyond-a-week values are unknown, not guessed.
        for bad in ["Fri, 15 Jan 2027 08:00:00 GMT", "soon", "9999999"] {
            let p = json!({"type":"rate_limit_error","retry_after":bad});
            let r = classify_error(H::ClaudeCode, &p, at(1_800_000_090))
                .1
                .unwrap();
            assert_eq!(r.retry_after, None, "{bad}");
            assert_eq!(r.reset_source, ResetSource::Unknown);
        }
    }
    #[test]
    fn reset_fields_and_typed_codes() {
        let now = at(1_800_000_000);
        let p = json!({"error":{"type":"insufficient_quota","resets_at":1_800_003_600}});
        let (class, r) = classify_error(H::Opencode, &p, now);
        assert_eq!(class, FailureClass::QuotaExhausted);
        assert_eq!(r.unwrap().retry_after, Some(at(1_800_003_600)));
        let p = json!({"error":{"code":"credit_balance_too_low"}});
        assert_eq!(
            classify_error(H::ClaudeCode, &p, now).0,
            FailureClass::ApiBudgetExhausted
        );
        let p = json!({"error":{"type":"model_deprecated"}});
        assert_eq!(
            classify_error(H::ClaudeCode, &p, now).0,
            FailureClass::ModelRetired
        );
    }
    #[test]
    fn bare_429_is_rate_limit_without_reset() {
        let now = at(1_800_000_000);
        for p in [json!({"status":429}), json!({"error":"HTTP 429 Too Many"})] {
            let (class, r) = classify_error(H::ClaudeCode, &p, now);
            let r = r.unwrap();
            assert_eq!(class, FailureClass::RateLimited);
            assert_eq!(r.retry_after, None);
            assert_eq!(r.confidence, Confidence::Heuristic);
        }
        // Text never supplies a reset, even when it mentions one.
        let p = json!({"error":"quota exhausted, retry_after 30"});
        let (class, r) = classify_error(H::ClaudeCode, &p, now);
        assert_eq!(class, FailureClass::QuotaExhausted);
        let r = r.unwrap();
        assert_eq!((r.retry_after, r.confidence), (None, Confidence::Heuristic));
    }
    #[test]
    fn unknown_error_stays_ambiguous() {
        let p = json!({"error":{"message":"something odd happened"}});
        let (class, r) = classify_error(H::ClaudeCode, &p, at(1_800_000_000));
        assert_eq!(class, FailureClass::AmbiguousDenial);
        assert!(r.is_none());
    }
    #[test]
    fn incident_evidence_is_redacted_and_capped() {
        let p = json!({"type":"rate_limit_error","message":"x".repeat(5000)});
        let r = classify_error(H::ClaudeCode, &p, at(1_800_000_000))
            .1
            .unwrap();
        assert!(r.evidence.len() <= 512);
    }

    #[tokio::test]
    async fn ratelimit_modes_emit_incident_before_error() {
        for h in H::ALL {
            for (mode, secs) in [("ratelimit-seconds", 30), ("ratelimit-date", 120)] {
                let before = Timestamp::now_utc();
                let (incident, class) = failure(h, mode).await;
                let after = Timestamp::now_utc();
                let r = incident.unwrap_or_else(|| panic!("{h} {mode} no incident"));
                assert_eq!(class, FailureClass::RateLimited, "{h} {mode}");
                assert_eq!(r.class, class);
                assert_eq!(r.confidence, Confidence::Typed);
                let retry = r.retry_after.unwrap().unix_millis();
                // The HTTP date has one-second resolution.
                assert!(
                    retry >= before.unix_millis() + secs * 1000 - 1000
                        && retry <= after.unix_millis() + secs * 1000 + 1000,
                    "{h} {mode} {retry}"
                );
            }
        }
    }
    #[tokio::test]
    async fn quota_typed_sets_bucket() {
        for h in H::ALL {
            let (incident, class) = failure(h, "quota-typed").await;
            let r = incident.unwrap();
            assert_eq!(class, FailureClass::QuotaExhausted, "{h}");
            assert_eq!(r.confidence, Confidence::Typed);
            let bucket = r.bucket.unwrap();
            let expect = (h.supported_providers()[0] != ProviderKind::Local)
                .then(|| AccountRef::new("tester").unwrap());
            assert_eq!(bucket.account, expect, "{h}");
            assert_eq!(bucket.provider, h.supported_providers()[0]);
            assert!(r.retry_after.is_some());
        }
    }
    #[tokio::test]
    async fn refusal_context_and_outage_are_classified() {
        for h in H::ALL {
            for (mode, class) in [
                ("refusal", FailureClass::ContentRefusal),
                ("context", FailureClass::ContextOverflow),
                ("outage", FailureClass::Transport),
            ] {
                let (incident, actual) = failure(h, mode).await;
                assert_eq!(actual, class, "{h} {mode}");
                assert!(incident.is_none(), "{h} {mode}");
            }
        }
    }
    #[tokio::test]
    async fn refusal_is_content_refusal() {
        let (_, class) = failure(H::ClaudeCode, "refusal").await;
        assert_eq!(class, FailureClass::ContentRefusal);
    }
    #[tokio::test]
    async fn context_is_context_overflow() {
        let (_, class) = failure(H::Codex, "context").await;
        assert_eq!(class, FailureClass::ContextOverflow);
    }
    #[tokio::test]
    async fn outage_is_transport() {
        let (_, class) = failure(H::Opencode, "outage").await;
        assert_eq!(class, FailureClass::Transport);
    }
    #[tokio::test]
    async fn silent_exit_is_crashed_without_final_event() {
        for h in H::ALL {
            let (incident, class) = failure(h, "silent-exit").await;
            assert_eq!(class, FailureClass::Crashed, "{h}");
            assert!(incident.is_none());
        }
    }
    #[test]
    fn usage_threshold_reports_the_requested_fraction() {
        use std::io::{BufRead, BufReader, Write};
        let dir = tempfile::tempdir().unwrap();
        let exe = dir.path().join("claude-code");
        link_fixture(&exe);
        let mut child = std::process::Command::new(&exe)
            .arg("--print")
            .env("ROOKERY_FIXTURE", "usage-threshold:0.85")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let mut out = BufReader::new(child.stdout.take().unwrap()).lines();
        for _ in 0..2 {
            writeln!(stdin, r#"{{"type":"user"}}"#).unwrap();
            let result = loop {
                let v: serde_json::Value =
                    serde_json::from_str(&out.next().unwrap().unwrap()).unwrap();
                if v["type"] == "result" {
                    break v;
                }
            };
            assert_eq!(result["usage"]["quota_used_fraction"], 0.85);
        }
        drop(stdin);
        child.wait().unwrap();
    }
}

#[test]
fn error_envelope_type_does_not_shadow_inner_type() {
    use rookery_adapters::classify_error;
    use rookery_core::resilience::Confidence;
    let now = Timestamp::from_unix_millis(1_800_000_000_000).unwrap();
    let p = serde_json::json!({"type":"error","error":{"type":"insufficient_quota","resets_in_seconds":3600}});
    let (class, r) = classify_error(H::ClaudeCode, &p, now);
    let r = r.unwrap();
    assert_eq!(class, FailureClass::QuotaExhausted);
    assert_eq!(r.confidence, Confidence::Typed);
    assert_eq!(r.retry_after, Some(now.add(Duration::from_secs(3600))));
    let p =
        serde_json::json!({"type":"error","error":{"type":"rate_limit_error","retry_after":30}});
    let (class, r) = classify_error(H::ClaudeCode, &p, now);
    let r = r.unwrap();
    assert_eq!(class, FailureClass::RateLimited);
    assert_eq!(r.confidence, Confidence::Typed);
    assert_eq!(r.retry_after, Some(now.add(Duration::from_secs(30))));
}
