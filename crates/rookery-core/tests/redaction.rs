//! Canary-token tests: secrets never reach tracing output.

use std::io::Write;
use std::sync::{Arc, Mutex};

use rookery_core::redact::{redact, register_secret, RedactingMakeWriter, REDACTED};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(data);
        Ok(data.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Buffer {
    type Writer = Buffer;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

#[test]
fn tracing_output_is_redacted() {
    let registered = "op-token-CANARY-5b1d0e7a9f";
    let pattern_canary = "sk-ant-api03-CANARYCANARYCANARY0123";
    register_secret(registered);

    let buf = Buffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(RedactingMakeWriter::new(buf.clone()))
        .with_ansi(false)
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        tracing::info!(token = registered, "operator token issued");
        tracing::warn!("worker printed key {pattern_canary} to stderr");
        tracing::error!(header = %format!("Authorization: Bearer {registered}"), "request failed");
    });

    let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
    assert!(!out.contains(registered), "{out}");
    assert!(!out.contains("CANARYCANARY"), "{out}");
    assert!(out.contains(REDACTED), "{out}");
    assert!(
        out.contains("operator token issued"),
        "non-secret text must survive: {out}"
    );
    assert_eq!(out.lines().count(), 3, "{out}");
}

#[test]
fn redact_masks_canary_inside_json_and_env_dumps() {
    let json = r#"{"env":{"ANTHROPIC_API_KEY":"canary-value-123456"},"note":"ok"}"#;
    let out = redact(json);
    assert!(!out.contains("canary-value-123456"), "{out}");
    assert!(out.contains(r#""note":"ok""#), "{out}");
}

/// The checkpoint gate (ADR 0018) blocks only high-confidence credential
/// shapes, never ordinary identifiers that the log redactor over-matches.
#[test]
fn credential_detector_ignores_ordinary_code() {
    use rookery_core::redact::contains_credential;
    for text in [
        "max_tokens: 1024,",
        "let token = parse(x);",
        "password_hash: String,",
        "input_tokens: usage.input,\nfn f() { x }",
        "secret_name = \"db\"",
        "Authorization: Bearer {token}",
        "url = format!(\"https://{}:{}@{}\", user, pass, host);",
        "DATABASE_URL=postgres://user:${DB_PASSWORD}@localhost/app",
        "const HEADER: &str = \"-----BEGIN RSA PRIVATE KEY-----\";",
        "task-0123456789abcdefghij and risk-assessment-framework-module",
    ] {
        assert!(!contains_credential(text), "false positive: {text}");
        // The log redactor is unchanged and may still mask some of these.
        let _ = redact(text);
    }
    assert_ne!(redact("max_tokens: 1024,"), "max_tokens: 1024,");
}

#[test]
fn credential_detector_finds_high_confidence_shapes() {
    use rookery_core::redact::contains_credential;
    let pem = "+-----BEGIN OPENSSH PRIVATE KEY-----\n+b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAAtzc2gtZW\n+-----END OPENSSH PRIVATE KEY-----\n";
    let jwt = format!(
        "{}.{}.{}",
        "eyJhbGciOiJIUzI1NiJ9", "eyJzdWIiOiJmaXh0dXJlIn0", "c2lnbmF0dXJlLWZpeHR1cmU"
    );
    for text in [
        pem,
        "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV\n",
        "OPENAI=sk-proj-FAKEFAKE0123456789abcdef",
        "ghp_FAKE0123456789FAKE0123456789ab",
        "github_pat_FAKE0123456789_FAKE0123456789",
        "aws AKIAFAKE0123456789AB",
        "xoxb-0123456789-FAKEFAKEFAKE",
        "AIzaFAKE0123456789FAKE0123456789FAKE012",
        "ya29.FAKE0123456789FAKE0123",
        jwt.as_str(),
        "remote = https://deploy:hunter2fake@example.invalid/repo.git",
    ] {
        assert!(contains_credential(text), "missed: {text}");
    }
    let registered = "pool-cred-CANARY-0c4e1f9a";
    assert!(!contains_credential(&format!("x {registered} y")));
    register_secret(registered);
    assert!(contains_credential(&format!("x {registered} y")));
}
