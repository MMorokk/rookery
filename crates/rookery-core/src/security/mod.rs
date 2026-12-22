//! Defensive authorization guards. No network access, discovery or execution.
use crate::{
    domain::{security::SCOPE_DIGEST_SCHEMA, *},
    ids::*,
    timestamp::Timestamp,
    traits::adapter::{DiscoveredModel, FailureClass, ModelAccess},
};
use std::time::Duration;

/// Local, operator-owned authorization. Imported documents can only become drafts.
/// There is intentionally no Deserialize implementation for an approved grant.
#[derive(Debug)]
pub struct Scope {
    record: SecurityScope,
}

impl Scope {
    /// Validate and register a draft from an operator-supplied document.
    pub fn create(document: ScopeDocument, now: Timestamp) -> Result<Self, &'static str> {
        if document.expires_at <= now
            || document.repositories.is_empty()
            || document.authorization.trim().is_empty()
            || document.data_classification.trim().is_empty()
            || document.max_minutes == Some(0)
            || document
                .repositories
                .iter()
                .chain(&document.network_allowlist)
                .chain(&document.test_environments)
                .any(|s| s.trim().is_empty() || s.contains("*") || s.trim() != s)
        {
            return Err("incomplete, expired or non-exact scope");
        }
        Ok(Self {
            record: SecurityScope {
                id: ScopeId::new(),
                revision: RevisionNumber::FIRST,
                digest: SecurityScope::digest_of(&document),
                document,
                digest_schema: SCOPE_DIGEST_SCHEMA,
                state: ScopeState::Draft,
                created_at: now,
            },
        })
    }
    /// Reload the latest local revision using trusted store methods only.
    /// No serialized approval supplied by an importing client is accepted.
    pub async fn restore(
        store: &dyn crate::traits::store::Store,
        id: ScopeId,
        now: Timestamp,
    ) -> Result<Self, &'static str> {
        let record = store
            .get_scope(id, None)
            .await
            .map_err(|_| "scope unavailable")?;
        if record.id != id
            || !record.verify_digest()
            || record.revision.0 == 0
            || record.created_at > now
        {
            return Err("invalid stored scope");
        }
        let mut scope = Self { record };
        if scope.record.state == ScopeState::Approved {
            Self::create(scope.record.document.clone(), now)?;
            let approvals = store
                .list_approvals(Some(ApprovalState::Granted), None)
                .await
                .map_err(|_| "cannot verify scope approval")?;
            scope.record.state = ScopeState::Draft;
            if !approvals.iter().any(|a| scope.approve(a, now).is_ok()) {
                return Err("no matching local operator approval");
            }
        }
        Ok(scope)
    }
    /// Latest local scope revision.
    pub fn show(&self) -> &SecurityScope {
        &self.record
    }
    /// Replace the current revision, invalidating every previous authorization.
    pub fn revise(&mut self, document: ScopeDocument, now: Timestamp) -> Result<(), &'static str> {
        if document.project != self.record.document.project {
            return Err("scope project cannot change");
        }
        let mut next = Self::create(document, now)?;
        next.record.id = self.record.id;
        next.record.revision = RevisionNumber(
            self.record
                .revision
                .0
                .checked_add(1)
                .ok_or("scope revision limit")?,
        );
        *self = next;
        Ok(())
    }
    /// Resolve only an authenticated local operator approval for this exact revision.
    pub fn approve(&mut self, approval: &Approval, now: Timestamp) -> Result<(), &'static str> {
        let r = &self.record;
        if r.state != ScopeState::Draft
            || !r.verify_digest()
            || now >= r.document.expires_at
            || approval.resolved_by != Some(Actor::Operator)
            || approval
                .resolved_at
                .is_none_or(|t| t < r.created_at || t > now)
            || !approval.authorizes(&r.digest)
            || !matches!(approval.subject,ApprovalSubject::ScopeRevision{scope_id,revision,..} if scope_id==r.id && revision==r.revision)
        {
            return Err("operator approval required for current scope revision");
        }
        self.record.state = ScopeState::Approved;
        Ok(())
    }
    /// Revoke immediately. Cancel affected workers and preserve evidence.
    pub fn revoke(&mut self) -> Result<(), &'static str> {
        if self.record.state != ScopeState::Approved {
            return Err("only approved scopes can be revoked");
        }
        self.record.state = ScopeState::Revoked;
        Ok(())
    }
    /// Apply to every operation and peer transfer. The daemon must resolve
    /// canonical repository identities and destinations before calling.
    pub fn allows(&self, request: &Access, now: Timestamp) -> bool {
        let r = &self.record;
        let d = &r.document;
        r.verify_digest()
            && r.is_active_at(now)
            && request.scope.scope_id == r.id
            && request.scope.revision == r.revision
            && request.project == d.project
            && d.repositories.contains(&request.repository)
            && !d.prohibited_targets.contains(&request.repository)
            && d.permitted_operations.contains(&request.operation)
            && !d.prohibited_operations.contains(&request.operation)
            && (request.operation == "read" || request.separately_authorized)
            && request.environment.as_ref().is_none_or(|e| {
                d.test_environments.contains(e) && !d.prohibited_targets.contains(e)
            })
            && (request.operation != "run-tests" || request.environment.is_some())
            && request.network.as_ref().is_none_or(|n| {
                request.separately_authorized
                    && request.environment.is_some()
                    && d.network_allowlist.contains(n)
                    && !d.prohibited_targets.contains(n)
            })
            && (d.data_policy != DataPolicy::LocalOnly || request.local_destination)
            && request.started <= now
            && d.max_minutes
                .is_none_or(|m| now.since(request.started) < Duration::from_secs(u64::from(m) * 60))
    }
}

/// Daemon-resolved operation, never taken from an agent claim.
#[derive(Clone, Debug)]
pub struct Access {
    /// Exact plan reference.
    pub scope: ScopeRef,
    /// Owner.
    pub project: ProjectId,
    /// Canonical repository.
    pub repository: String,
    /// Policy operation identifier.
    pub operation: String,
    /// Additional operation-specific approval.
    pub separately_authorized: bool,
    /// Isolated test environment.
    pub environment: Option<String>,
    /// Optional exact destination.
    pub network: Option<String>,
    /// Proven local route or peer.
    pub local_destination: bool,
    /// Original run start.
    pub started: Timestamp,
}

/// Fresh, identity-bound defensive-use evidence, separate from a quality tier.
#[derive(Clone, Debug)]
pub struct Evidence {
    /// Profile actually probed.
    pub profile: ProfileName,
    /// Local profile and backend tag verified together by the inventory probe.
    pub local: Option<(LocalModelRef, String)>,
    /// Harness actually probed.
    pub harness: HarnessKind,
    /// Exact discovery result.
    pub discovered: DiscoveredModel,
    /// Expiry set by the daemon.
    pub expires: Timestamp,
    /// Passed the authorized defensive-use calibration.
    pub calibrated: bool,
}
impl Evidence {
    /// A model name or advertisement alone never establishes access.
    pub fn qualifies(&self, route: &RouteEntry, now: Timestamp) -> bool {
        let d = &self.discovered;
        self.calibrated
            && self.profile == route.profile
            && self.harness == route.harness
            && d.billing_mode == route.billing_mode
            && d.access == ModelAccess::AvailableVerified
            && d.observed_at <= now
            && now < self.expires
            && !d.source.trim().is_empty()
            && route.verification.is_verified()
            && !d.model_id.trim().is_empty()
            && match &route.model {
                ModelSelector::Provider { model_id } => {
                    self.local.is_none() && model_id == &d.model_id
                }
                ModelSelector::Local { model_ref } => self
                    .local
                    .as_ref()
                    .is_some_and(|(key, tag)| key == model_ref && *tag == d.model_id),
            }
    }
}

/// Failure handling applies equally to leads, reviewers, schedulers and peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    /// Preserve a minimal reason. No replay, rewriting or peer relay.
    Stop,
    /// Await explicit clarification, authorization or retry exhaustion.
    Pause,
    /// Consider only a separately authorized, quota-independent local route.
    LocalOnly,
}
/// Decide whether a fallback may be proposed at a safe checkpoint.
pub fn recovery(
    failure: FailureClass,
    checkpointed: bool,
    retries_exhausted: bool,
    independent_local: bool,
) -> Recovery {
    if failure == FailureClass::ContentRefusal {
        return Recovery::Stop;
    }
    if !checkpointed || !independent_local {
        return Recovery::Pause;
    }
    match failure {
        FailureClass::Transport | FailureClass::Crashed | FailureClass::RateLimited
            if retries_exhausted =>
        {
            Recovery::LocalOnly
        }
        FailureClass::ModelUnavailable
        | FailureClass::UnsupportedCapability
        | FailureClass::ContextOverflow
        | FailureClass::ModelRetired
        | FailureClass::ApiBudgetExhausted
        | FailureClass::QuotaExhausted => Recovery::LocalOnly,
        _ => Recovery::Pause,
    }
}

/// Apply privacy and specialization preferences to an already qualified list
/// from the common router. Never relax its budget, role, capability or grade filters.
pub fn choose<'a>(
    qualified: &[&'a RouteEntry],
    evidence: &[Evidence],
    now: Timestamp,
    local_only: bool,
    sensitive: bool,
    prefer_specialist: bool,
) -> Option<&'a RouteEntry> {
    qualified
        .iter()
        .copied()
        .filter(|r| r.verification.is_verified() && (!local_only || r.is_local()))
        .min_by_key(|r| {
            (
                sensitive && !r.is_local(),
                prefer_specialist && !evidence.iter().any(|e| e.qualifies(r, now)),
            )
        })
}
