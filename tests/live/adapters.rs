//! Opt-in version and local inference checks. Never perform authentication.
use super::*;

#[tokio::test]
#[ignore = "set ROOKERY_LIVE_VERSIONS=1 and absolute paths per harness"]
async fn installed_versions() {
    assert_eq!(std::env::var("ROOKERY_LIVE_VERSIONS").as_deref(), Ok("1"));
    for (h, key) in [
        (H::ClaudeCode, "CLAUDE"),
        (H::Codex, "CODEX"),
        (H::Antigravity, "AGY"),
        (H::QwenCode, "QWEN"),
        (H::Opencode, "OPENCODE"),
    ] {
        let path = std::env::var_os(format!("ROOKERY_LIVE_{key}"))
            .expect("absolute executable path required");
        let report = NativeAdapter::new(h)
            .probe(&Launcher::default(), Path::new(&path))
            .await
            .unwrap();
        assert!(report.compatible, "version mismatch for {h}")
    }
}

#[tokio::test]
#[ignore = "set ROOKERY_LIVE_LOCAL=1 and ROOKERY_LIVE_QWEN"]
async fn disposable_qwen_turn() {
    assert_eq!(std::env::var("ROOKERY_LIVE_LOCAL").as_deref(), Ok("1"));
    let dir = tempfile::tempdir().unwrap();
    let mut a = assignment(dir.path(), H::QwenCode);
    a.executable = std::env::var_os("ROOKERY_LIVE_QWEN").unwrap().into();
    a.local_endpoint = Some("http://127.0.0.1:11434".into());
    let adapter = NativeAdapter::new(a.harness)
        .with_local_model(LocalModelRef::new("small").unwrap(), "qwen3.5:4b".into());
    let mut s = adapter
        .start(
            LaunchRequest {
                assignment: a,
                resume: None,
            },
            Arc::new(Launcher::default()),
        )
        .await
        .unwrap();
    s.control
        .submit_turn(TurnInput {
            text: "Reply only with LOCAL_OK. Use no tools.".into(),
            correlation_id: None,
        })
        .await
        .unwrap();
    let mut answer = String::new();
    timeout(Duration::from_secs(120), async {
        while let Some(event) = s.events.next().await {
            match event {
                AdapterEvent::OutputDelta { text } => answer.push_str(&text),
                AdapterEvent::TurnCompleted {
                    outcome: TurnOutcome::Completed,
                    ..
                } => return,
                AdapterEvent::Error { class, .. } => panic!("local gate failed: {class:?}"),
                _ => {}
            }
        }
        panic!("no completion")
    })
    .await
    .unwrap();
    assert!(answer.trim() == "LOCAL_OK");
    s.control.shutdown(ShutdownMode::Immediate).await.unwrap();
}
