//! Strongly typed identifiers.
//!
//! Two families exist (ADR 0003):
//!
//! * **Generated IDs** ([`RunId`], [`TaskId`], [`WorkerId`], ...) wrap a
//!   time-ordered UUIDv7 and render as `<prefix>-<uuid>`, e.g.
//!   `run-0193c5b4-9a6e-7c3d-8f00-1a2b3c4d5e6f`. Parsing requires the prefix,
//!   so a task ID can never be passed where a run ID is expected.
//! * **Names** ([`ProfileName`], [`RouteId`], [`ProjectId`], ...) are
//!   operator-chosen labels from configuration, validated as
//!   `[A-Za-z0-9][A-Za-z0-9._-]{0,63}`.
//!
//! Both serialize as plain strings.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Error returned when parsing an identifier fails.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {kind} `{value}`: {reason}")]
pub struct IdError {
    /// Identifier type, e.g. `run ID` or `profile name`.
    pub kind: &'static str,
    /// The rejected input (identifiers are never secrets).
    pub value: String,
    /// Why it was rejected.
    pub reason: &'static str,
}

macro_rules! generated_id {
    ($(#[$meta:meta])* $name:ident, $prefix:literal, $kind:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(Uuid);

        impl $name {
            /// String prefix used in the rendered form.
            pub const PREFIX: &'static str = $prefix;

            /// Generate a new, time-ordered (UUIDv7) identifier.
            pub fn new() -> Self {
                Self(Uuid::now_v7())
            }

            /// Wrap an existing UUID (e.g. loaded from storage).
            pub const fn from_uuid(uuid: Uuid) -> Self {
                Self(uuid)
            }

            /// The underlying UUID.
            pub const fn as_uuid(&self) -> &Uuid {
                &self.0
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}-{}", $prefix, self.0.hyphenated())
            }
        }

        impl FromStr for $name {
            type Err = IdError;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                let err = |reason| IdError { kind: $kind, value: s.to_owned(), reason };
                let rest = s
                    .strip_prefix($prefix)
                    .and_then(|r| r.strip_prefix('-'))
                    .ok_or_else(|| err(concat!("expected prefix `", $prefix, "-`")))?;
                Uuid::parse_str(rest)
                    .map(Self)
                    .map_err(|_| err("expected a UUID after the prefix"))
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;
            fn try_from(s: String) -> Result<Self, Self::Error> {
                s.parse()
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.to_string()
            }
        }
    };
}

generated_id!(
    /// A swarm run.
    RunId, "run", "run ID");
generated_id!(
    /// A unit of work inside a run.
    TaskId, "task", "task ID");
generated_id!(
    /// A supervised agent process slot (a.k.a. agent). `AGENT_ID` in the CLI.
    WorkerId, "agent", "agent ID");
generated_id!(
    /// A plan (a series of revisions for one goal).
    PlanId, "plan", "plan ID");
generated_id!(
    /// A durable peer/operator message.
    MessageId, "msg", "message ID");
generated_id!(
    /// A correlation chain shared by related messages.
    CorrelationId, "corr", "correlation ID");
generated_id!(
    /// A security scope (revisioned authorization record).
    ScopeId, "scope", "scope ID");
generated_id!(
    /// A budget or capacity reservation.
    ReservationId, "rsv", "reservation ID");
generated_id!(
    /// One dispatch attempt of a task at a given generation.
    AttemptId, "attempt", "attempt ID");
generated_id!(
    /// An externally visible operation, stable across attempts and providers.
    OperationId, "op", "operation ID");
generated_id!(
    /// A plan-review finding.
    FindingId, "finding", "finding ID");
generated_id!(
    /// A clarification question raised during planning.
    QuestionId, "question", "question ID");
generated_id!(
    /// A recorded user/daemon decision.
    DecisionId, "decision", "decision ID");
generated_id!(
    /// An approval request.
    ApprovalId, "approval", "approval ID");
generated_id!(
    /// A provisioned runtime workspace (checkout + temp dirs).
    WorkspaceId, "ws", "workspace ID");
generated_id!(
    /// A supervised OS process / container / VM handle.
    ProcessId, "proc", "process ID");
generated_id!(
    /// An adapter-level approval request raised by a provider (tool permission).
    ProviderRequestId, "preq", "provider request ID");

macro_rules! name_id {
    ($(#[$meta:meta])* $name:ident, $kind:literal) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        impl $name {
            /// Validate and wrap a name.
            pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
                let value = value.into();
                validate_name(&value).map_err(|reason| IdError { kind: $kind, value: value.clone(), reason })?;
                Ok(Self(value))
            }

            /// Borrow the name.
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl FromStr for $name {
            type Err = IdError;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Self::new(s)
            }
        }

        impl TryFrom<String> for $name {
            type Error = IdError;
            fn try_from(s: String) -> Result<Self, Self::Error> {
                Self::new(s)
            }
        }

        impl From<$name> for String {
            fn from(id: $name) -> String {
                id.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

/// Maximum length of a configuration name.
pub const MAX_NAME_LEN: usize = 64;

fn validate_name(value: &str) -> Result<(), &'static str> {
    let mut chars = value.chars();
    match chars.next() {
        None => return Err("must not be empty"),
        Some(c) if !c.is_ascii_alphanumeric() => {
            return Err("must start with an ASCII letter or digit")
        }
        _ => {}
    }
    if value.len() > MAX_NAME_LEN {
        return Err("must be at most 64 characters");
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')) {
        return Err("may contain only ASCII letters, digits, `-`, `_` and `.`");
    }
    Ok(())
}

name_id!(
    /// Logical profile alias, e.g. `claude-lab` (bound to an account on each machine).
    ProfileName, "profile name");
name_id!(
    /// Account pool name from the machine config, e.g. `claude-main`.
    PoolName, "pool name");
name_id!(
    /// Model route catalog entry, e.g. `codex-premium`.
    RouteId, "route ID");
name_id!(
    /// Project, e.g. `demo`.
    ProjectId, "project ID");
name_id!(
    /// Team preset name, e.g. `feature`, `adaptive`.
    TeamName, "team name");
name_id!(
    /// Role key inside a team preset, e.g. `lead`, `implementation`.
    RoleName, "role name");
name_id!(
    /// Logical runtime label from the machine registry, e.g. `isolated-codex`.
    RuntimeLabel, "runtime label");
name_id!(
    /// Opaque reference to provider-native credentials (never the credential).
    AccountRef, "account reference");
name_id!(
    /// Local model profile key, e.g. `qwen-small`.
    LocalModelRef, "local model reference");
name_id!(
    /// Plan-local task key used inside plan content DAGs, e.g. `impl-1`.
    TaskKey, "task key");
name_id!(
    /// Stable acceptance-criterion ID within a task, e.g. `ac-1` (spec 8.2).
    /// It never changes when a correction rewrites the criterion's wording.
    CriterionId, "criterion ID");

/// Revision number of a plan or security scope. Starts at 1, increments by 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RevisionNumber(pub u32);

impl RevisionNumber {
    /// The first revision.
    pub const FIRST: Self = Self(1);

    /// The following revision.
    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

impl fmt::Display for RevisionNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Opaque provider-native session/thread identifier (Claude session, Codex thread, ...).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SessionId(pub String);

/// Idempotency key for durable inserts (messages, launches). Callers supply a
/// stable value derived from the logical operation so retries deduplicate.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct IdempotencyKey(pub String);

/// Full 40-hex (SHA-1) or 64-hex (SHA-256) Git commit identifier.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CommitSha(String);

impl CommitSha {
    /// Validate a full commit hash (lower-case hex, 40 or 64 chars).
    pub fn new(value: impl Into<String>) -> Result<Self, IdError> {
        let value = value.into();
        let ok = matches!(value.len(), 40 | 64)
            && value
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if ok {
            Ok(Self(value))
        } else {
            Err(IdError {
                kind: "commit SHA",
                value,
                reason: "expected a full lower-case hex commit hash",
            })
        }
    }

    /// Borrow the hash.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CommitSha {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for CommitSha {
    type Error = IdError;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::new(s)
    }
}

impl From<CommitSha> for String {
    fn from(c: CommitSha) -> String {
        c.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_id_round_trips_through_string_and_json() {
        let id = RunId::new();
        let s = id.to_string();
        assert!(s.starts_with("run-"));
        assert_eq!(s.parse::<RunId>().unwrap(), id);
        let json = serde_json::to_string(&id).unwrap();
        assert_eq!(json, format!("\"{s}\""));
        assert_eq!(serde_json::from_str::<RunId>(&json).unwrap(), id);
    }

    #[test]
    fn generated_id_rejects_wrong_prefix() {
        let task = TaskId::new().to_string();
        let err = task.parse::<RunId>().unwrap_err();
        assert_eq!(err.kind, "run ID");
        assert!(serde_json::from_str::<RunId>(&format!("\"{task}\"")).is_err());
        assert!("run-not-a-uuid".parse::<RunId>().is_err());
    }

    #[test]
    fn generated_ids_are_time_ordered() {
        let a = MessageId::new();
        let b = MessageId::new();
        assert!(a < b);
    }

    #[test]
    fn names_validate() {
        assert!(ProfileName::new("claude-lab").is_ok());
        assert!(RoleName::new("test_author").is_ok());
        assert!(ProfileName::new("").is_err());
        assert!(ProfileName::new("-lead").is_err());
        assert!(ProfileName::new("has space").is_err());
        assert!(ProfileName::new("../etc").is_err());
        assert!(ProfileName::new("a".repeat(65)).is_err());
        let err = serde_json::from_str::<RouteId>("\"bad/route\"").unwrap_err();
        assert!(err.to_string().contains("route ID"), "{err}");
    }

    #[test]
    fn commit_sha_validates() {
        assert!(CommitSha::new("a".repeat(40)).is_ok());
        assert!(CommitSha::new("A".repeat(40)).is_err());
        assert!(CommitSha::new("abc123").is_err());
    }

    #[test]
    fn revision_numbers_increment() {
        assert_eq!(RevisionNumber::FIRST.next(), RevisionNumber(2));
    }
}
