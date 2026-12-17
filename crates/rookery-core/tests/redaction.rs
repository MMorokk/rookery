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
