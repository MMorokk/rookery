//! Providers, harnesses, billing and model capabilities.
//!
//! ADR 0004: *provider* (who serves inference and owns the identity) is
//! distinct from *harness* (which native agent CLI/protocol drives the work).
//! The same Claude Code harness can run against a cloud Claude account or an
//! approved local endpoint; identity is never inferred from an executable name.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Who serves inference / owns the authenticated identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ProviderKind {
    /// Anthropic (Claude Code subscription or API).
    Claude,
    /// OpenAI (Codex CLI).
    Codex,
    /// Google (Gemini via Antigravity `agy`). Accepts `antigravity` as alias.
    #[serde(alias = "antigravity", alias = "gemini")]
    Google,
    /// Self-hosted inference (Ollama, llama.cpp, vLLM) used by Qwen Code,
    /// OpenCode or another local harness. Never a cloud destination.
    Local,
}

impl ProviderKind {
    /// Every provider kind, in a stable order.
    pub const ALL: [ProviderKind; 4] = [Self::Claude, Self::Codex, Self::Google, Self::Local];

    /// True for providers whose inference leaves the machine/private network.
    pub fn is_cloud(self) -> bool {
        !matches!(self, Self::Local)
    }

    /// Stable lower-case name (matches the serde form).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Codex => "codex",
            Self::Google => "google",
            Self::Local => "local",
        }
    }
}

impl fmt::Display for ProviderKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Native agent CLI / protocol that an adapter drives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum HarnessKind {
    /// Claude Code, print-mode bidirectional stream JSON.
    ClaudeCode,
    /// Codex CLI app-server JSON-RPC over stdio.
    Codex,
    /// Antigravity `agy` headless stream JSON (Gemini).
    Antigravity,
    /// Qwen Code headless events against a local endpoint.
    QwenCode,
    /// OpenCode against a local endpoint.
    #[serde(alias = "open-code")]
    Opencode,
}

impl HarnessKind {
    /// Every harness kind, in a stable order.
    pub const ALL: [HarnessKind; 5] = [
        Self::ClaudeCode,
        Self::Codex,
        Self::Antigravity,
        Self::QwenCode,
        Self::Opencode,
    ];

    /// Providers this harness may be bound to (validated in machine config).
    pub fn supported_providers(self) -> &'static [ProviderKind] {
        match self {
            Self::ClaudeCode => &[ProviderKind::Claude, ProviderKind::Local],
            Self::Codex => &[ProviderKind::Codex],
            Self::Antigravity => &[ProviderKind::Google],
            Self::QwenCode | Self::Opencode => &[ProviderKind::Local],
        }
    }

    /// Stable kebab-case name (matches the serde form).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::Codex => "codex",
            Self::Antigravity => "antigravity",
            Self::QwenCode => "qwen-code",
            Self::Opencode => "opencode",
        }
    }
}

impl fmt::Display for HarnessKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// How use of a route is paid for. Never silently changed (spec 5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BillingMode {
    /// Flat subscription with provider quota; not "free", not a monetary bill.
    Subscription,
    /// Metered API spend (estimated in USD micro-units).
    Api,
    /// Local inference: no cloud bill, consumes local compute.
    Local,
}

impl fmt::Display for BillingMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Subscription => "subscription",
            Self::Api => "api",
            Self::Local => "local",
        })
    }
}

/// Which inference destinations project data may reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DataPolicy {
    /// Data may reach cloud destinations explicitly authorized for the project.
    Hybrid,
    /// Data must never reach a cloud provider, including via peer messages.
    LocalOnly,
}

impl DataPolicy {
    /// True if `self` permits no more than `other` (local-only is tighter).
    pub fn is_at_most(self, other: DataPolicy) -> bool {
        self == other || self == DataPolicy::LocalOnly
    }

    /// Whether a provider is a permitted inference destination under this policy.
    pub fn permits(self, provider: ProviderKind) -> bool {
        match self {
            DataPolicy::Hybrid => true,
            DataPolicy::LocalOnly => !provider.is_cloud(),
        }
    }
}

/// A capability a model route (model + harness) has been verified to have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCapability {
    /// Read repository files.
    Read,
    /// Edit files in its checkout.
    Edit,
    /// Review diffs / plans and report findings.
    Review,
    /// Exchange peer messages through the MCP inbox.
    Message,
    /// Call MCP tools reliably.
    McpTools,
    /// Accept image input.
    Images,
    /// Extended reasoning.
    Reasoning,
    /// Resume a prior session.
    SessionResume,
    /// Reliable structured (JSON) output.
    StructuredOutput,
    /// Coordinate a team (lead role).
    Coordinate,
}

/// Configurable quality tier (user policy, not a universal ranking). Ordered:
/// `Economy < Standard < Premium`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum QualityTier {
    /// Cheapest qualified tier.
    Economy,
    /// Mid tier.
    Standard,
    /// Strongest tier.
    Premium,
}

/// Task complexity band (spec 6.10.2). Ordered by difficulty.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ComplexityBand {
    /// Narrow, known pattern, objective test, low risk.
    Simple,
    /// A few interacting files; some investigation.
    Moderate,
    /// Multiple subsystems, unclear cause, architecture trade-offs.
    Complex,
    /// Security-sensitive / irreversible / high-impact.
    Critical,
}

/// Risk level of a task or operation. Ordered by severity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RiskLevel {
    /// Easily reversible, small blast radius.
    Low,
    /// Moderate impact.
    Medium,
    /// Significant impact; review required.
    High,
    /// Irreversible or security-critical; review and user approval required.
    Critical,
}

/// Who performed an action. Agent text is data, never authorization: only the
/// daemon resolves a [`Actor::Worker`] from an authenticated worker credential.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", content = "id", rename_all = "snake_case")]
pub enum Actor {
    /// The human operator via the authenticated operator API.
    Operator,
    /// The daemon itself (scheduler, policy engine, recovery).
    Daemon,
    /// An authenticated worker.
    Worker(crate::ids::WorkerId),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_aliases_deserialize_to_google() {
        for s in ["\"google\"", "\"antigravity\"", "\"gemini\""] {
            assert_eq!(
                serde_json::from_str::<ProviderKind>(s).unwrap(),
                ProviderKind::Google
            );
        }
        assert_eq!(
            serde_json::to_string(&ProviderKind::Google).unwrap(),
            "\"google\""
        );
    }

    #[test]
    fn harness_names_round_trip() {
        for h in HarnessKind::ALL {
            let json = serde_json::to_string(&h).unwrap();
            assert_eq!(json, format!("\"{}\"", h.as_str()));
            assert_eq!(serde_json::from_str::<HarnessKind>(&json).unwrap(), h);
        }
    }

    #[test]
    fn local_only_permits_only_local() {
        assert!(DataPolicy::LocalOnly.permits(ProviderKind::Local));
        assert!(!DataPolicy::LocalOnly.permits(ProviderKind::Claude));
        assert!(DataPolicy::Hybrid.permits(ProviderKind::Codex));
        assert!(DataPolicy::LocalOnly.is_at_most(DataPolicy::Hybrid));
        assert!(!DataPolicy::Hybrid.is_at_most(DataPolicy::LocalOnly));
    }

    #[test]
    fn tiers_and_bands_are_ordered() {
        assert!(QualityTier::Economy < QualityTier::Premium);
        assert!(ComplexityBand::Simple < ComplexityBand::Critical);
        assert!(RiskLevel::Medium < RiskLevel::High);
    }

    #[test]
    fn actor_serde_shape() {
        assert_eq!(
            serde_json::to_string(&Actor::Operator).unwrap(),
            r#"{"type":"operator"}"#
        );
        let w = Actor::Worker(crate::ids::WorkerId::new());
        let back: Actor = serde_json::from_str(&serde_json::to_string(&w).unwrap()).unwrap();
        assert_eq!(back, w);
    }
}
