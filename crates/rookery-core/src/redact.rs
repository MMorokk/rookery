//! Secret redaction (ADR 0007).
//!
//! [`redact`] masks well-known credential shapes (API keys, bearer tokens,
//! private keys, `password=...` pairs, URL user-info, JWTs) plus any exact
//! values registered at runtime with [`register_secret`] (e.g. the operator
//! token and per-worker credentials). Apply it to every string that may reach
//! logs, events, the database, exports or peer messages.
//!
//! For `tracing`, wrap the output writer with [`RedactingMakeWriter`]: tracing
//! layers cannot rewrite events seen by other layers, so redaction happens on
//! the formatted bytes right before they are written:
//!
//! ```
//! use rookery_core::redact::RedactingMakeWriter;
//! let subscriber = tracing_subscriber::fmt()
//!     .with_writer(RedactingMakeWriter::new(std::io::stderr))
//!     .finish();
//! # drop(subscriber);
//! ```

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::io::{self, Write};
use std::sync::{LazyLock, RwLock};

use regex::Regex;
use tracing_subscriber::fmt::MakeWriter;

/// Replacement marker.
pub const REDACTED: &str = "[REDACTED]";

/// Registered secrets shorter than this are ignored (too likely to collide
/// with ordinary text).
pub const MIN_REGISTERED_SECRET_LEN: usize = 8;

struct Rule {
    re: Regex,
    /// Replacement; may reference capture groups.
    replacement: &'static str,
}

static RULES: LazyLock<Vec<Rule>> = LazyLock::new(|| {
    let rule = |pattern: &str, replacement: &'static str| Rule {
        re: Regex::new(pattern).expect("redaction pattern compiles"),
        replacement,
    };
    vec![
        rule(
            r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            REDACTED,
        ),
        // URL user-info: https://user:pass@host
        rule(
            r"(?i)\b([a-z][a-z0-9+.-]*://)[^/\s:@]+:[^/\s@]+@",
            "${1}[REDACTED]@",
        ),
        // Authorization headers / bearer tokens.
        rule(
            r"(?i)\b(bearer|basic|token)(\s+)[A-Za-z0-9._~+/=-]{8,}",
            "${1}${2}[REDACTED]",
        ),
        // key=value / key: value / "key": "value" for secret-looking keys.
        rule(
            r#"(?i)([A-Za-z0-9_.-]*(?:api[_-]?key|secret|token|passw(?:or)?d|authorization|credential|cookie)[A-Za-z0-9_.-]*"?)(\s*[:=]\s*)("?)([^\s"',;&]{4,})"#,
            "${1}${2}${3}[REDACTED]",
        ),
        // Provider key shapes.
        rule(r"\bsk-[A-Za-z0-9_-]{16,}", REDACTED),
        rule(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}", REDACTED),
        rule(r"\bgithub_pat_[A-Za-z0-9_]{20,}", REDACTED),
        rule(r"\bAKIA[0-9A-Z]{16}\b", REDACTED),
        rule(r"\bxox[abprs]-[A-Za-z0-9-]{10,}", REDACTED),
        rule(r"\bAIza[0-9A-Za-z_-]{35}", REDACTED),
        rule(r"\bya29\.[0-9A-Za-z_-]{20,}", REDACTED),
        // JWTs.
        rule(
            r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}",
            REDACTED,
        ),
    ]
});

static REGISTERED: LazyLock<RwLock<BTreeSet<String>>> =
    LazyLock::new(|| RwLock::new(BTreeSet::new()));

/// Register an exact secret value (e.g. a generated token) for redaction
/// everywhere in this process. Values shorter than
/// [`MIN_REGISTERED_SECRET_LEN`] are ignored.
pub fn register_secret(secret: &str) {
    if secret.len() >= MIN_REGISTERED_SECRET_LEN {
        REGISTERED
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(secret.to_owned());
    }
}

/// Forget a registered secret (e.g. after a worker credential is revoked).
pub fn unregister_secret(secret: &str) {
    REGISTERED
        .write()
        .unwrap_or_else(|e| e.into_inner())
        .remove(secret);
}

/// Redact secrets from `input`. Returns the input unchanged (borrowed) when
/// nothing matched.
pub fn redact(input: &str) -> Cow<'_, str> {
    let mut out = Cow::Borrowed(input);
    {
        let registered = REGISTERED.read().unwrap_or_else(|e| e.into_inner());
        // Longest first so a secret containing another is fully masked.
        let mut secrets: Vec<&String> = registered.iter().collect();
        secrets.sort_by_key(|s| std::cmp::Reverse(s.len()));
        for s in secrets {
            if out.contains(s.as_str()) {
                out = Cow::Owned(out.replace(s.as_str(), REDACTED));
            }
        }
    }
    for rule in RULES.iter() {
        if let Cow::Owned(replaced) = rule.re.replace_all(&out, rule.replacement) {
            out = Cow::Owned(replaced);
        }
    }
    out
}

/// A writer that buffers one formatted log record and writes it redacted on
/// flush/drop.
pub struct RedactingWriter<W: Write> {
    inner: W,
    buf: Vec<u8>,
}

impl<W: Write> RedactingWriter<W> {
    /// Wrap a writer.
    pub fn new(inner: W) -> Self {
        Self {
            inner,
            buf: Vec::new(),
        }
    }

    fn emit(&mut self) -> io::Result<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let text = String::from_utf8_lossy(&self.buf).into_owned();
        self.buf.clear();
        self.inner.write_all(redact(&text).as_bytes())?;
        self.inner.flush()
    }
}

impl<W: Write> Write for RedactingWriter<W> {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.buf.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.emit()
    }
}

impl<W: Write> Drop for RedactingWriter<W> {
    fn drop(&mut self) {
        let _ = self.emit();
    }
}

/// [`MakeWriter`] that redacts every record written through `M`.
#[derive(Debug, Clone)]
pub struct RedactingMakeWriter<M> {
    inner: M,
}

impl<M> RedactingMakeWriter<M> {
    /// Wrap a `MakeWriter` (e.g. `std::io::stderr`).
    pub fn new(inner: M) -> Self {
        Self { inner }
    }
}

impl<'a, M> MakeWriter<'a> for RedactingMakeWriter<M>
where
    M: MakeWriter<'a>,
{
    type Writer = RedactingWriter<M::Writer>;

    fn make_writer(&'a self) -> Self::Writer {
        RedactingWriter::new(self.inner.make_writer())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn leaves_ordinary_text_alone() {
        let s = "task-1 finished: 3 tests passed in src/lib.rs (token count unknown)";
        assert!(matches!(redact(s), Cow::Borrowed(_)), "{}", redact(s));
    }

    #[test]
    fn masks_known_shapes() {
        let cases = [
            "Authorization: Bearer abcdefghijklmnop1234",
            "key sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV",
            "OPENAI_API_KEY=sk-proj-0123456789abcdefghij",
            "export GITHUB_TOKEN=ghp_0123456789abcdefghijABCDEFGHIJ",
            "aws AKIAIOSFODNN7EXAMPLE here",
            r#"{"password": "hunter2hunter2"}"#,
            "clone https://user:p4ssw0rd@example.com/repo.git",
            "slack xoxb-1234567890-abcdefghij",
            "google AIzaSyA-0123456789abcdefghijklmnopqrstu",
            "jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpM",
            "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAA\n-----END OPENSSH PRIVATE KEY-----",
        ];
        let secrets = [
            "abcdefghijklmnop1234",
            "ABCDEFGHIJKLMNOPQRSTUV",
            "0123456789abcdefghij",
            "ghp_0123456789",
            "AKIAIOSFODNN7EXAMPLE",
            "hunter2hunter2",
            "p4ssw0rd",
            "xoxb-1234567890",
            "AIzaSyA-0123456789",
            "SflKxwRJSMeKKF2QT4fwpM",
            "b3BlbnNzaC1rZXktdjEAAAA",
        ];
        for (case, secret) in cases.iter().zip(secrets) {
            let out = redact(case);
            assert!(!out.contains(secret), "leaked `{secret}` in `{out}`");
            assert!(out.contains(REDACTED), "{out}");
        }
    }

    #[test]
    fn keeps_context_around_secrets() {
        assert_eq!(
            redact("OPENAI_API_KEY=abcd1234xyz rest"),
            "OPENAI_API_KEY=[REDACTED] rest"
        );
        assert_eq!(redact("Bearer abcdefghij12345"), "Bearer [REDACTED]");
    }

    #[test]
    fn registered_canary_is_masked_and_can_be_unregistered() {
        let canary = "CANARY-registered-7f3a9c1e";
        assert_eq!(redact(canary), canary);
        register_secret(canary);
        assert_eq!(redact(&format!("x {canary} y")), "x [REDACTED] y");
        unregister_secret(canary);
        assert_eq!(redact(canary), canary);
    }

    #[test]
    fn short_registered_values_are_ignored() {
        register_secret("abc");
        assert_eq!(redact("abc"), "abc");
    }
}
