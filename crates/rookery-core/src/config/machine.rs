//! Trusted machine configuration.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::{
    finish, parse_versioned, AccountPool, ConfigError, ConfigIssue, ProjectPolicy, UsageCap,
    SCHEMA_VERSION,
};
use crate::domain::catalog::{ApiPrice, CostInfo, ModelSelector, RouteEntry};
use crate::domain::profile::VerificationStatus;
use crate::domain::provider::{
    BillingMode, DataPolicy, HarnessKind, ModelCapability, ProviderKind, QualityTier,
};
use crate::ids::{
    AccountRef, LocalModelRef, PoolName, ProfileName, ProjectId, RouteId, RuntimeLabel,
};

/// Daemon settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaemonConfig {
    /// Operator API bind address; must be loopback. Port 0 = ephemeral.
    #[serde(default = "default_bind")]
    pub bind: SocketAddr,
    /// State directory (default: platform user state dir, chosen by the daemon).
    #[serde(default)]
    pub state_dir: Option<PathBuf>,
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            state_dir: None,
        }
    }
}

fn default_bind() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 0))
}

/// Binding of a logical profile to an identity, harness and runtime.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileBinding {
    /// Provider.
    pub provider: ProviderKind,
    /// Harness.
    pub harness: HarnessKind,
    /// Runtime label (must exist in `[runtimes]`).
    pub runtime: RuntimeLabel,
    /// Opaque credential reference (cloud providers only).
    #[serde(default)]
    pub account_ref: Option<AccountRef>,
    /// Local model (local provider only).
    #[serde(default)]
    pub model_ref: Option<LocalModelRef>,
    /// Default route for fixed roles.
    #[serde(default)]
    pub default_route: Option<RouteId>,
    /// Trusted executable path override (default: from the dependency lock).
    #[serde(default)]
    pub executable: Option<PathBuf>,
    /// Operator cap on quota use (cloud profiles only, spec 7.8).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_cap: Option<UsageCap>,
}

/// Runtime isolation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeKind {
    /// Native process (attended, low-risk only; not a security boundary).
    Native,
    /// OCI container via the podman/docker CLI (no socket inside workers).
    Oci,
    /// VM via a trusted launcher command.
    Vm,
}

/// OCI engine CLI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum OciEngine {
    /// Podman.
    Podman,
    /// Docker.
    Docker,
}

/// A runtime registry entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuntimeConfig {
    /// Kind.
    pub kind: RuntimeKind,
    /// Native only: attended mode acknowledged (no isolation).
    #[serde(default)]
    pub attended: bool,
    /// OCI image.
    #[serde(default)]
    pub image: Option<String>,
    /// OCI engine.
    #[serde(default)]
    pub engine: Option<OciEngine>,
    /// VM launcher executable.
    #[serde(default)]
    pub launcher: Option<PathBuf>,
    /// Environment variable names passed through to workers (allowlist).
    #[serde(default)]
    pub env_allowlist: Vec<String>,
}

/// Local inference backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum InferenceBackend {
    /// Ollama.
    Ollama,
    /// llama.cpp server.
    LlamaCpp,
    /// vLLM.
    Vllm,
}

/// What happens when a local model is unavailable. Never a cloud fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LocalFallback {
    /// Pause the affected tasks.
    #[default]
    Pause,
}

/// A local model profile (spec 10.6).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LocalModelConfig {
    /// Backend.
    pub backend: InferenceBackend,
    /// Backend model tag.
    pub model: String,
    /// Private endpoint URL.
    pub endpoint: String,
    /// Inference must stay local.
    #[serde(default = "yes")]
    pub local_inference_only: bool,
    /// Concurrent inference slots.
    #[serde(default = "one")]
    pub max_concurrent: u32,
    /// Context limit in tokens.
    pub max_context_tokens: u32,
    /// Verified capabilities.
    #[serde(default)]
    pub capabilities: BTreeSet<ModelCapability>,
    /// Projects allowed to use it (empty: any).
    #[serde(default)]
    pub allowed_projects: Vec<ProjectId>,
    /// Unavailability behavior.
    #[serde(default)]
    pub fallback: LocalFallback,
}

fn yes() -> bool {
    true
}
fn one() -> u32 {
    1
}

/// A model route definition (spec 6.10.4).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteConfig {
    /// Profile the route runs under.
    pub profile: ProfileName,
    /// Provider model ID (cloud routes).
    #[serde(default)]
    pub model_id: Option<String>,
    /// Local model (local routes).
    #[serde(default)]
    pub model_ref: Option<LocalModelRef>,
    /// Quality tier.
    pub tier: QualityTier,
    /// Billing mode.
    pub billing_mode: BillingMode,
    /// Relative cost weight.
    #[serde(default)]
    pub relative_cost: Option<u32>,
    /// Operator assertion only; real verification comes from probes (ADR 0005).
    #[serde(default)]
    pub verified: bool,
    /// Declared capabilities (local routes default to the local model's).
    #[serde(default)]
    pub capabilities: BTreeSet<ModelCapability>,
    /// Context limit in tokens.
    #[serde(default)]
    pub context_limit: Option<u32>,
    /// Verified API price (billing mode `api`).
    #[serde(default)]
    pub api_price: Option<ApiPrice>,
    /// Per-task-family tier overrides.
    #[serde(default)]
    pub task_family_tiers: BTreeMap<String, QualityTier>,
    /// Projects allowed to use it (empty: any permitted by project policy).
    #[serde(default)]
    pub allowed_projects: Vec<ProjectId>,
}

/// Trusted machine configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MachineConfig {
    /// Must equal [`SCHEMA_VERSION`].
    pub schema_version: u32,
    /// Daemon settings.
    #[serde(default)]
    pub daemon: DaemonConfig,
    /// Profile bindings.
    #[serde(default)]
    pub bindings: BTreeMap<ProfileName, ProfileBinding>,
    /// Runtime registry.
    #[serde(default)]
    pub runtimes: BTreeMap<RuntimeLabel, RuntimeConfig>,
    /// Local model profiles.
    #[serde(default)]
    pub local_models: BTreeMap<LocalModelRef, LocalModelConfig>,
    /// Model route catalog.
    #[serde(default)]
    pub model_routes: BTreeMap<RouteId, RouteConfig>,
    /// Maximum project policies.
    #[serde(default)]
    pub projects: BTreeMap<ProjectId, ProjectPolicy>,
    /// Account pools (opt-in; absent unless configured here).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub account_pools: BTreeMap<PoolName, AccountPool>,
}

impl MachineConfig {
    /// Parse and validate.
    pub fn from_toml_str(text: &str, source_name: &str) -> Result<Self, ConfigError> {
        let cfg: Self = parse_versioned(text, source_name)?;
        cfg.validate(source_name)?;
        Ok(cfg)
    }

    /// Machine-wide inference pool limits: each local model's `max_concurrent`.
    /// Use as `BudgetLimits::inference_pools`.
    pub fn inference_pool_limits(&self) -> BTreeMap<LocalModelRef, u32> {
        self.local_models
            .iter()
            .map(|(k, lm)| (k.clone(), lm.max_concurrent))
            .collect()
    }

    /// Provider of a route (via its profile binding).
    pub fn route_provider(&self, route: &RouteId) -> Option<ProviderKind> {
        let r = self.model_routes.get(route)?;
        self.bindings.get(&r.profile).map(|b| b.provider)
    }

    /// Build the router's catalog entry for a route. `verification` comes from
    /// stored probe evidence, never from the `verified` config flag.
    pub fn route_entry(
        &self,
        id: &RouteId,
        verification: VerificationStatus,
    ) -> Option<RouteEntry> {
        let r = self.model_routes.get(id)?;
        let binding = self.bindings.get(&r.profile)?;
        let (model, mut capabilities, local_ctx) = match (&r.model_id, &r.model_ref) {
            (_, Some(m)) => {
                let lm = self.local_models.get(m)?;
                (
                    ModelSelector::Local {
                        model_ref: m.clone(),
                    },
                    lm.capabilities.clone(),
                    Some(lm.max_context_tokens),
                )
            }
            (Some(id), None) => (
                ModelSelector::Provider {
                    model_id: id.clone(),
                },
                BTreeSet::new(),
                None,
            ),
            (None, None) => return None,
        };
        if !r.capabilities.is_empty() {
            capabilities = r.capabilities.clone();
        }
        Some(RouteEntry {
            id: id.clone(),
            profile: r.profile.clone(),
            provider: binding.provider,
            harness: binding.harness,
            model,
            tier: r.tier,
            task_family_tiers: r.task_family_tiers.clone(),
            billing_mode: r.billing_mode,
            capabilities,
            context_limit: r.context_limit.or(local_ctx),
            cost: CostInfo {
                api_price: r.api_price.clone(),
                quota: None,
                local_compute: None,
                relative_cost: r.relative_cost,
            },
            measured: None,
            verification,
            allowed_projects: r.allowed_projects.clone(),
            local_inference_only: self.route_is_local(id),
        })
    }

    /// Validate all cross-references and safety rules.
    pub fn validate(&self, source_name: &str) -> Result<(), ConfigError> {
        let mut issues = Vec::new();
        if self.schema_version != SCHEMA_VERSION {
            issues.push(ConfigIssue::new(
                "schema_version",
                format!("must be {SCHEMA_VERSION}"),
            ));
        }
        if !self.daemon.bind.ip().is_loopback() {
            issues.push(ConfigIssue::new(
                "daemon.bind",
                "the operator API must bind a loopback address such as 127.0.0.1",
            ));
        }
        for (name, rt) in &self.runtimes {
            self.validate_runtime(&format!("runtimes.{name}"), rt, &mut issues);
        }
        for (name, lm) in &self.local_models {
            validate_local_model(&format!("local_models.{name}"), lm, &mut issues);
        }
        for (name, b) in &self.bindings {
            self.validate_binding(name, b, &mut issues);
        }
        for (id, r) in &self.model_routes {
            self.validate_route(id, r, &mut issues);
        }
        for (id, p) in &self.projects {
            self.validate_project(id, p, &mut issues);
        }
        let mut owner: BTreeMap<&ProfileName, &PoolName> = BTreeMap::new();
        for (name, pool) in &self.account_pools {
            let path = format!("account_pools.{name}");
            pool.validate(&path, &self.bindings, &mut issues);
            for member in &pool.members {
                if let Some(first) = owner.insert(member, name) {
                    issues.push(ConfigIssue::new(
                        format!("{path}.members"),
                        format!("profile `{member}` is already a member of pool `{first}`; a profile belongs to at most one pool"),
                    ));
                }
            }
        }
        finish(source_name, issues)
    }

    fn validate_runtime(&self, path: &str, rt: &RuntimeConfig, issues: &mut Vec<ConfigIssue>) {
        match rt.kind {
            RuntimeKind::Native => {
                if rt.image.is_some() || rt.engine.is_some() || rt.launcher.is_some() {
                    issues.push(ConfigIssue::new(
                        path,
                        "a native runtime takes no `image`, `engine` or `launcher`",
                    ));
                }
            }
            RuntimeKind::Oci => {
                if rt.image.is_none() || rt.engine.is_none() {
                    issues.push(ConfigIssue::new(
                        path,
                        "an OCI runtime needs `image` and `engine` (\"podman\" or \"docker\")",
                    ));
                }
                if rt.launcher.is_some() {
                    issues.push(ConfigIssue::new(
                        format!("{path}.launcher"),
                        "only valid for kind = \"vm\"",
                    ));
                }
            }
            RuntimeKind::Vm => {
                if rt.launcher.is_none() {
                    issues.push(ConfigIssue::new(
                        format!("{path}.launcher"),
                        "a VM runtime needs a trusted `launcher` executable",
                    ));
                }
                if rt.image.is_some() || rt.engine.is_some() {
                    issues.push(ConfigIssue::new(
                        path,
                        "`image`/`engine` are only valid for kind = \"oci\"",
                    ));
                }
            }
        }
        if rt.attended && rt.kind != RuntimeKind::Native {
            issues.push(ConfigIssue::new(
                format!("{path}.attended"),
                "only meaningful for native runtimes",
            ));
        }
    }

    fn validate_binding(
        &self,
        name: &ProfileName,
        b: &ProfileBinding,
        issues: &mut Vec<ConfigIssue>,
    ) {
        let path = format!("bindings.{name}");
        if !b.harness.supported_providers().contains(&b.provider) {
            issues.push(ConfigIssue::new(
                format!("{path}.harness"),
                format!(
                    "harness `{}` cannot be bound to provider `{}`",
                    b.harness, b.provider
                ),
            ));
        }
        if !self.runtimes.contains_key(&b.runtime) {
            issues.push(ConfigIssue::new(
                format!("{path}.runtime"),
                format!(
                    "runtime `{}` is not defined; add `[runtimes.{}]`",
                    b.runtime, b.runtime
                ),
            ));
        }
        if let Some(cap) = &b.usage_cap {
            let cap_path = format!("{path}.usage_cap");
            cap.validate(&cap_path, issues);
            if !b.provider.is_cloud() {
                issues.push(ConfigIssue::new(
                    cap_path,
                    "a local profile has no provider quota; remove `usage_cap`",
                ));
            }
        }
        if b.provider.is_cloud() {
            if b.account_ref.is_none() {
                issues.push(ConfigIssue::new(
                    format!("{path}.account_ref"),
                    "a cloud profile needs an opaque `account_ref`",
                ));
            }
            if b.model_ref.is_some() {
                issues.push(ConfigIssue::new(
                    format!("{path}.model_ref"),
                    "only local profiles reference a local model",
                ));
            }
        } else {
            if b.account_ref.is_some() {
                issues.push(ConfigIssue::new(
                    format!("{path}.account_ref"),
                    "a local profile needs no cloud account; remove it",
                ));
            }
            match &b.model_ref {
                None => issues.push(ConfigIssue::new(
                    format!("{path}.model_ref"),
                    "a local profile needs `model_ref`",
                )),
                Some(m) if !self.local_models.contains_key(m) => issues.push(ConfigIssue::new(
                    format!("{path}.model_ref"),
                    format!("local model `{m}` is not defined; add `[local_models.{m}]`"),
                )),
                Some(_) => {}
            }
        }
        if let Some(route) = &b.default_route {
            match self.model_routes.get(route) {
                None => issues.push(ConfigIssue::new(
                    format!("{path}.default_route"),
                    format!("route `{route}` is not defined in `[model_routes]`"),
                )),
                Some(r) if &r.profile != name => issues.push(ConfigIssue::new(
                    format!("{path}.default_route"),
                    format!(
                        "route `{route}` runs under profile `{}`, not `{name}`",
                        r.profile
                    ),
                )),
                Some(_) => {}
            }
        }
    }

    fn validate_route(&self, id: &RouteId, r: &RouteConfig, issues: &mut Vec<ConfigIssue>) {
        let path = format!("model_routes.{id}");
        let Some(binding) = self.bindings.get(&r.profile) else {
            issues.push(ConfigIssue::new(
                format!("{path}.profile"),
                format!(
                    "profile `{}` has no binding; add `[bindings.{}]`",
                    r.profile, r.profile
                ),
            ));
            return;
        };
        let local = !binding.provider.is_cloud();
        match (&r.model_id, &r.model_ref) {
            (Some(_), Some(_)) | (None, None) => issues.push(ConfigIssue::new(
                path.clone(),
                "set exactly one of `model_id` (cloud) or `model_ref` (local)",
            )),
            (Some(model_id), None) => {
                if local {
                    issues.push(ConfigIssue::new(
                        format!("{path}.model_id"),
                        "a local profile's route must use `model_ref`",
                    ));
                }
                if r.verified
                    && (model_id.contains('<')
                        || model_id.contains('>')
                        || model_id.trim().is_empty())
                {
                    issues.push(ConfigIssue::new(
                        format!("{path}.model_id"),
                        "placeholder model ID cannot be marked verified; replace it with the provider's exact model ID",
                    ));
                }
            }
            (None, Some(m)) => {
                if !local {
                    issues.push(ConfigIssue::new(
                        format!("{path}.model_ref"),
                        "a cloud profile's route must use `model_id`",
                    ));
                }
                match self.local_models.get(m) {
                    None => issues.push(ConfigIssue::new(
                        format!("{path}.model_ref"),
                        format!("local model `{m}` is not defined"),
                    )),
                    Some(lm) => {
                        let extra: Vec<_> = r.capabilities.difference(&lm.capabilities).collect();
                        if !extra.is_empty() {
                            issues.push(ConfigIssue::new(
                                format!("{path}.capabilities"),
                                format!("{extra:?} exceed the capabilities verified for local model `{m}`"),
                            ));
                        }
                    }
                }
            }
        }
        if (r.billing_mode == BillingMode::Local) != local {
            issues.push(ConfigIssue::new(
                format!("{path}.billing_mode"),
                "billing mode \"local\" is required for local profiles and invalid for cloud profiles",
            ));
        }
        if r.api_price.is_some() && r.billing_mode != BillingMode::Api {
            issues.push(ConfigIssue::new(
                format!("{path}.api_price"),
                "only valid with billing_mode = \"api\"",
            ));
        }
    }

    fn validate_project(&self, id: &ProjectId, p: &ProjectPolicy, issues: &mut Vec<ConfigIssue>) {
        let path = format!("projects.{id}");
        p.validate_common(&path, issues);
        for prof in &p.allowed_profiles {
            match self.bindings.get(prof) {
                None => issues.push(ConfigIssue::new(
                    format!("{path}.allowed_profiles"),
                    format!("profile `{prof}` has no binding"),
                )),
                Some(b) if p.data_policy == DataPolicy::LocalOnly && b.provider.is_cloud() => {
                    issues.push(ConfigIssue::new(
                        format!("{path}.allowed_profiles"),
                        format!(
                            "local-only project cannot allow cloud profile `{prof}` ({})",
                            b.provider
                        ),
                    ))
                }
                Some(_) if p.data_policy == DataPolicy::LocalOnly && !self.profile_is_local(prof) => {
                    issues.push(ConfigIssue::new(
                        format!("{path}.allowed_profiles"),
                        format!(
                            "local-only project cannot allow profile `{prof}`: its local model is not \
                             defined with `local_inference_only = true`"
                        ),
                    ))
                }
                Some(_) => {}
            }
        }
        for route in &p.allowed_routes {
            if p.data_policy == DataPolicy::LocalOnly
                && self.model_routes.contains_key(route)
                && !self.route_is_local(route)
            {
                issues.push(ConfigIssue::new(
                    format!("{path}.allowed_routes"),
                    format!(
                        "local-only project cannot allow route `{route}`: it does not keep inference local"
                    ),
                ));
            }
            match self.model_routes.get(route) {
                None => issues.push(ConfigIssue::new(
                    format!("{path}.allowed_routes"),
                    format!("route `{route}` is not defined"),
                )),
                Some(r) if !p.allowed_profiles.contains(&r.profile) => {
                    issues.push(ConfigIssue::new(
                        format!("{path}.allowed_routes"),
                        format!(
                            "route `{route}` uses profile `{}`, which the project does not allow",
                            r.profile
                        ),
                    ))
                }
                Some(_) => {}
            }
        }
    }
}

fn validate_local_model(path: &str, lm: &LocalModelConfig, issues: &mut Vec<ConfigIssue>) {
    if lm.max_concurrent == 0 {
        issues.push(ConfigIssue::new(
            format!("{path}.max_concurrent"),
            "must be at least 1",
        ));
    }
    if lm.max_context_tokens == 0 {
        issues.push(ConfigIssue::new(
            format!("{path}.max_context_tokens"),
            "must be at least 1",
        ));
    }
    match url::Url::parse(&lm.endpoint) {
        Err(e) => issues.push(ConfigIssue::new(
            format!("{path}.endpoint"),
            format!("invalid URL: {e}"),
        )),
        Ok(u) => {
            if !matches!(u.scheme(), "http" | "https") {
                issues.push(ConfigIssue::new(
                    format!("{path}.endpoint"),
                    "must be an http(s) URL",
                ));
            }
            if !u.username().is_empty() || u.password().is_some() {
                issues.push(ConfigIssue::new(
                    format!("{path}.endpoint"),
                    "must not embed credentials",
                ));
            }
            if lm.local_inference_only && !is_private_host(&u) {
                issues.push(ConfigIssue::new(
                    format!("{path}.endpoint"),
                    "local_inference_only requires a loopback/private address (or localhost/*.local/*.lan/*.internal/*.home.arpa)",
                ));
            }
        }
    }
}

/// Whether a URL host is loopback, private, link-local or a private-use name.
pub(crate) fn is_private_host(u: &url::Url) -> bool {
    match u.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback() || ip.is_private() || ip.is_link_local(),
        Some(url::Host::Ipv6(ip)) => {
            ip.is_loopback()
                || (ip.segments()[0] & 0xfe00) == 0xfc00
                || (ip.segments()[0] & 0xffc0) == 0xfe80
        }
        Some(url::Host::Domain(d)) => {
            let d = d.to_ascii_lowercase();
            if let Ok(ip) = d.parse::<IpAddr>() {
                return ip.is_loopback();
            }
            d == "localhost"
                || [".localhost", ".local", ".lan", ".internal", ".home.arpa"]
                    .iter()
                    .any(|s| d.ends_with(s))
        }
        None => false,
    }
}
