//! Static native adapters. All provider processes run through the assigned launcher.
use async_trait::async_trait;
use rookery_core::config::RuntimeKind;
use rookery_core::{
    domain::{
        catalog::ModelSelector,
        profile::ObservedIdentity,
        provider::{BillingMode, HarnessKind as H, ProviderKind},
    },
    ids::{LocalModelRef, ProcessId, ProviderRequestId, SessionId},
    redact::redact,
    resilience::{
        parse_retry_after, BucketScope, Confidence, IncidentReport, QuotaBucket, ResetSource,
    },
    timestamp::Timestamp,
    traits::{adapter::*, runtime::*},
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio::io::AsyncReadExt;
use FailureClass as F;
mod command;
mod session;
mod wire;
pub use wire::classify_error;

type Result<T> = std::result::Result<T, AdapterError>;
fn error(class: F) -> AdapterError {
    AdapterError::new(class, format!("{class:?}"))
}
const TIMEOUT: Duration = Duration::from_secs(15);
const MAX: u64 = 1024 * 1024;

/// Select the harness independently of its provider. Local model aliases must
/// be resolved from the trusted machine registry, never from a task prompt.
#[derive(Clone)]
pub struct NativeAdapter {
    harness: H,
    models: BTreeMap<LocalModelRef, String>,
}
impl NativeAdapter {
    pub fn new(harness: H) -> Self {
        Self {
            harness,
            models: BTreeMap::new(),
        }
    }
    pub fn with_local_model(mut self, key: LocalModelRef, model: String) -> Self {
        self.models.insert(key, model);
        self
    }
    fn model(&self, a: &WorkerAssignment) -> Result<String> {
        if !a.executable.is_absolute()
            || self.harness != a.harness
            || !a.harness.supported_providers().contains(&a.provider)
            || a.worker_id != a.workspace.worker_id
            || a.run_id != a.workspace.run_id
            || (a.workspace.read_only && a.permission_mode == PermissionMode::WorkspaceWrite)
        {
            return Err(error(F::AmbiguousDenial));
        }
        let name = match (&a.model, a.provider) {
            (ModelSelector::Local { model_ref }, ProviderKind::Local)
                if matches!(self.harness, H::QwenCode | H::Opencode) && a.account_ref.is_none() =>
            {
                endpoint(a)?;
                self.models
                    .get(model_ref)
                    .ok_or_else(|| error(F::ModelUnavailable))?
            }
            (ModelSelector::Provider { model_id }, p)
                if p.is_cloud() && a.local_endpoint.is_none() && a.account_ref.is_some() =>
            {
                model_id
            }
            _ => return Err(error(F::UnsupportedCapability)),
        };
        if name.is_empty() || name.starts_with('-') || name.chars().any(char::is_whitespace) {
            return Err(error(F::ModelUnavailable));
        }
        Ok(name.clone())
    }
    fn version(&self) -> Result<(&'static str, &'static str)> {
        Ok(match self.harness {
            H::ClaudeCode => ("2.1.337", "stream-json"),
            H::Codex => ("0.174.0", "app-server v2"),
            H::Antigravity => ("1.5.21", "stream-json"),
            H::QwenCode => ("0.28.7", "stream-json"),
            H::Opencode => ("2.5.0", "run json"),
        })
    }
}
fn endpoint(a: &WorkerAssignment) -> Result<String> {
    let bad = || error(F::AmbiguousDenial);
    let u = url::Url::parse(a.local_endpoint.as_deref().ok_or_else(bad)?).map_err(|_| bad())?;
    let private = match u.host() {
        Some(url::Host::Ipv4(x)) => x.is_loopback() || x.is_private(),
        Some(url::Host::Ipv6(x)) => x.is_loopback() || x.is_unique_local(),
        Some(url::Host::Domain("localhost")) => true,
        _ => false,
    };
    if !private
        || !matches!(u.scheme(), "http" | "https")
        || !u.username().is_empty()
        || u.password().is_some()
        || u.query().is_some()
        || u.fragment().is_some()
        || u.path() != "/"
    {
        return Err(bad());
    }
    Ok(u.origin().ascii_serialization())
}
#[async_trait]
impl ProviderAdapter for NativeAdapter {
    fn harness(&self) -> H {
        self.harness
    }
    fn declared_capabilities(&self) -> AdapterCapabilities {
        AdapterCapabilities {
            idle_delivery: !matches!(self.harness, H::QwenCode | H::Opencode),
            resume: true,
            tool_calls: true,
            sandboxing: true,
            multiple_profiles: true,
            usage_reporting: true,
            approval_requests: self.harness == H::Codex,
            model_listing: matches!(self.harness, H::QwenCode | H::Opencode),
            ..Default::default()
        }
    }
    async fn probe(&self, l: &dyn ProcessLauncher, path: &Path) -> Result<ProbeReport> {
        if !path.is_absolute() {
            return Err(error(F::ProtocolMismatch));
        }
        let (pin, protocol) = self.version()?;
        let mut p = l
            .spawn(CommandSpec {
                program: path.into(),
                args: vec!["--version".into()],
                env: Default::default(),
                cwd: ".".into(),
            })
            .await
            .map_err(|_| error(F::Transport))?;
        drop(p.stdin.take());
        let read = async {
            let mut buf = Vec::new();
            let mut out = p
                .stdout
                .take()
                .ok_or_else(|| error(F::Transport))?
                .take(4097);
            let mut err = p
                .stderr
                .take()
                .ok_or_else(|| error(F::Transport))?
                .take(4097);
            let mut discard = Vec::new();
            tokio::try_join!(out.read_to_end(&mut buf), err.read_to_end(&mut discard))
                .map_err(|_| error(F::Transport))?;
            if buf.len() > 4096
                || discard.len() > 4096
                || l.wait(p.id).await.map_err(|_| error(F::Transport))?.code != Some(0)
            {
                return Err(error(F::ProtocolMismatch));
            }
            let version = String::from_utf8_lossy(&buf)
                .split_whitespace()
                .map(|s| s.trim_start_matches('v'))
                .find(|s| {
                    s.split('.').count() == 3 && s.chars().all(|c| c.is_ascii_digit() || c == '.')
                })
                .map(String::from);
            Ok(ProbeReport {
                harness: self.harness,
                executable: path.into(),
                compatible: version.as_deref() == Some(pin),
                version,
                protocol: Some(protocol.into()),
                capabilities: self.declared_capabilities(),
                notes: vec!["Version match only. Live gate unverified.".into()],
            })
        };
        match tokio::time::timeout(TIMEOUT, read).await {
            Ok(Ok(r)) => Ok(r),
            r => {
                let _ = l.terminate(p.id, Duration::ZERO).await;
                r.unwrap_or_else(|_| Err(error(F::Transport)))
            }
        }
    }
    async fn verify_profile(
        &self,
        l: &dyn ProcessLauncher,
        a: &WorkerAssignment,
    ) -> Result<IdentityReport> {
        let model = self.model(a)?;
        if !self.probe(l, &a.executable).await?.compatible {
            return Err(error(F::ProtocolMismatch));
        }
        let local = a.provider == ProviderKind::Local;
        if local
            && !self
                .discover_models(l, a)
                .await?
                .iter()
                .any(|m| m.model_id == model)
        {
            return Err(error(F::ModelUnavailable));
        }
        // A version string and an Ollama listing cannot attest a harness login or its effective route.
        Ok(IdentityReport {
            automatic: false,
            identity: ObservedIdentity {
                account_label: None,
                model: local.then_some(model),
                billing_mode: local.then_some(BillingMode::Local),
                observed_at: Timestamp::now_utc(),
            },
        })
    }
    async fn start(&self, r: LaunchRequest, l: Arc<dyn ProcessLauncher>) -> Result<AgentSession> {
        self.verify_profile(l.as_ref(), &r.assignment).await?;
        let cmd = self.command(&r)?;
        session::start(r, cmd, l).await
    }
    async fn discover_models(
        &self,
        _: &dyn ProcessLauncher,
        a: &WorkerAssignment,
    ) -> Result<Vec<DiscoveredModel>> {
        if a.provider != ProviderKind::Local || !self.declared_capabilities().model_listing {
            return Err(error(F::UnsupportedCapability));
        }
        let host = endpoint(a)?;
        let net = |_| error(F::Transport);
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(TIMEOUT)
            .build()
            .map_err(net)?;
        let mut response = client
            .get(format!("{host}/api/tags"))
            .send()
            .await
            .map_err(net)?;
        if !response.status().is_success() {
            return Err(error(F::Transport));
        }
        let mut data = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(net)? {
            if data.len() + chunk.len() > MAX as usize {
                return Err(error(F::MalformedOutput));
            }
            data.extend_from_slice(&chunk)
        }
        let body: Value = serde_json::from_slice(&data).map_err(|_| error(F::MalformedOutput))?;
        body["models"]
            .as_array()
            .ok_or_else(|| error(F::MalformedOutput))?
            .iter()
            .map(|m| {
                let id = m["name"]
                    .as_str()
                    .ok_or_else(|| error(F::MalformedOutput))?;
                Ok(DiscoveredModel {
                    model_id: redact(id).into_owned(),
                    source: "ollama:/api/tags".into(),
                    access: ModelAccess::Advertised,
                    billing_mode: BillingMode::Local,
                    context_limit: None,
                    observed_at: Timestamp::now_utc(),
                })
            })
            .collect()
    }
}
