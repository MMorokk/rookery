//! Health registry: persisted per-quota-bucket cooldowns and the latest
//! reported account usage (spec 7.1, 7.6, 7.8). Replaces the scheduler's
//! in-memory `paused_accounts` set; every change is written through the store,
//! so pauses and wake times survive a daemon restart.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rookery_core::config::ResiliencePolicy;
use rookery_core::domain::provider::ProviderKind;
use rookery_core::domain::StateMachine;
use rookery_core::ids::{AccountRef, ProfileName, RunId};
use rookery_core::resilience::{
    AccountUsage, BucketState, Confidence, CooldownRecord, IncidentReport, QuotaBucket, ResetSource,
};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::adapter::FailureClass;
use rookery_core::traits::store::{RunStore, RuntimeRecordStore};
use rookery_core::traits::Clock;
use rookery_store::SqliteStore;
use sha2::{Digest, Sha256};

use crate::error::ServerError;

/// Consecutive failures that open the circuit of a bucket.
const CIRCUIT_THRESHOLD: u32 = 3;

/// The cooldown an incident puts on its bucket (pure; see [`Registry::record`]).
///
/// * Exhaustion (quota, API budget, operator cap) is `Exhausted`; a retired
///   model is `Exhausted` with no end. Rate limits and transient failures cool
///   down; repeated transient failures and authentication open the circuit.
/// * The end is the later of the provider's `retry_after` and the local
///   delay. The local delay is at least `min_cooldown_seconds`; for rate
///   limits it is the exponential backoff `retry_initial_ms * 2^n` with ±20 %
///   jitter, capped at `retry_max_ms`. So a provider time wins only when it is
///   later than `now + min_cooldown_seconds`.
/// * Exhaustion with an unknown reset stays `Exhausted` until the next
///   capacity recheck (`recheck_capacity_seconds`); `reset_source` stays
///   `Unknown` so nobody mistakes it for a provider reset.
pub fn cooldown_for(
    previous: Option<&CooldownRecord>,
    incident: &IncidentReport,
    bucket: QuotaBucket,
    policy: &ResiliencePolicy,
    now: Timestamp,
) -> CooldownRecord {
    let consecutive = previous
        .map_or(0, |p| p.consecutive_failures)
        .saturating_add(1);
    let exhausted = matches!(
        incident.class,
        FailureClass::QuotaExhausted
            | FailureClass::ApiBudgetExhausted
            | FailureClass::ModelRetired
    );
    let state = match incident.class {
        _ if exhausted => BucketState::Exhausted,
        FailureClass::RateLimited => BucketState::CoolingDown,
        FailureClass::AuthRequired => BucketState::CircuitOpen,
        _ if consecutive >= CIRCUIT_THRESHOLD => BucketState::CircuitOpen,
        _ => BucketState::CoolingDown,
    };
    let floor = Duration::from_secs(policy.min_cooldown_seconds);
    let local = match incident.class {
        FailureClass::RateLimited => floor.max(backoff(&bucket, consecutive, policy, now)),
        _ if exhausted => floor.max(Duration::from_secs(policy.recheck_capacity_seconds)),
        _ => floor,
    };
    let local_until = now.add(local);
    let (until, reset_source) = match incident.retry_after {
        // A provider time is honoured whenever it is the later bound.
        Some(at) if at > local_until => (Some(at), incident.reset_source),
        _ if incident.class == FailureClass::ModelRetired => (None, ResetSource::Unknown),
        _ => (Some(local_until), ResetSource::Unknown),
    };
    CooldownRecord {
        bucket,
        state,
        until,
        reset_source,
        last_incident: incident.clone(),
        consecutive_failures: consecutive,
        pause_owners: Vec::new(),
    }
}

/// `retry_initial_ms * 2^(n-1)` with deterministic ±20 % jitter, capped at
/// `retry_max_ms`.
fn backoff(bucket: &QuotaBucket, n: u32, policy: &ResiliencePolicy, now: Timestamp) -> Duration {
    let base = policy
        .retry_initial_ms
        .saturating_mul(1u64 << n.saturating_sub(1).min(32));
    let mut h = Sha256::new();
    h.update(serde_json::to_vec(bucket).unwrap_or_default());
    h.update(n.to_be_bytes());
    h.update(now.unix_millis().to_be_bytes());
    let d = h.finalize();
    let sample = u64::from_be_bytes(d[..8].try_into().unwrap_or([0; 8])) % 4001;
    // 8000..=12000 parts per ten thousand.
    let jittered = (u128::from(base) * u128::from(8000 + sample) / 10_000) as u64;
    Duration::from_millis(jittered.min(policy.retry_max_ms))
}

/// Whether `record` blocks a route on `provider`, `account` and `model` now.
fn blocks(
    record: &CooldownRecord,
    provider: ProviderKind,
    account: Option<&AccountRef>,
    model: Option<&str>,
    now: Timestamp,
) -> bool {
    // An owned pause blocks whatever `until` says (ruling R22).
    (!record.pause_owners.is_empty()
        || (record.state != BucketState::Healthy && record.until.is_none_or(|t| t > now)))
        && record.bucket.provider == provider
        && record
            .bucket
            .account
            .as_ref()
            .is_none_or(|a| Some(a) == account)
        && record
            .bucket
            .model
            .as_deref()
            .is_none_or(|m| Some(m) == model)
}

/// Persisted health of quota buckets plus the latest usage reports.
pub struct Registry {
    store: Arc<SqliteStore>,
    clock: Arc<dyn Clock>,
    records: Mutex<BTreeMap<QuotaBucket, CooldownRecord>>,
    usage: Mutex<BTreeMap<ProfileName, (QuotaBucket, AccountUsage)>>,
}

impl Registry {
    /// Load the persisted bucket health.
    pub async fn load(store: Arc<SqliteStore>, clock: Arc<dyn Clock>) -> Result<Self, ServerError> {
        // Fail closed: unreadable health must not read as "everything is fine".
        let mut rows = store.list_cooldowns().await?;
        // Owners whose run ended while the daemon was down never release: prune.
        for r in rows.iter_mut().filter(|r| !r.pause_owners.is_empty()) {
            let mut live = Vec::new();
            for o in &r.pause_owners {
                match store.get_run(*o).await {
                    Ok(run) if run.state.is_terminal() => {}
                    _ => live.push(*o),
                }
            }
            if live.len() != r.pause_owners.len() {
                r.pause_owners = live;
                if r.pause_owners.is_empty() {
                    r.state = BucketState::Healthy;
                    r.consecutive_failures = 0;
                }
                store.upsert_cooldown(r).await?;
            }
        }
        Ok(Self {
            store,
            clock,
            records: Mutex::new(rows.into_iter().map(|r| (r.bucket.clone(), r)).collect()),
            usage: Mutex::new(BTreeMap::new()),
        })
    }

    fn records(&self) -> std::sync::MutexGuard<'_, BTreeMap<QuotaBucket, CooldownRecord>> {
        self.records.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Persist a writer's record. Pause owners are never erased by another
    /// writer: they are carried forward and keep the pause open-ended.
    async fn persist(&self, mut rec: CooldownRecord) -> Result<CooldownRecord, ServerError> {
        let carried = self
            .records()
            .get(&rec.bucket)
            .map(|p| p.pause_owners.clone())
            .unwrap_or_default();
        for o in carried {
            if !rec.pause_owners.contains(&o) {
                rec.pause_owners.push(o);
            }
        }
        if !rec.pause_owners.is_empty() {
            rec.until = None;
        }
        self.persist_raw(rec).await
    }

    async fn persist_raw(&self, rec: CooldownRecord) -> Result<CooldownRecord, ServerError> {
        self.store.upsert_cooldown(&rec).await?;
        self.records().insert(rec.bucket.clone(), rec.clone());
        Ok(rec)
    }

    /// Record an incident against its bucket and persist the cooldown
    /// ([`cooldown_for`]). The incident must carry a bucket.
    pub async fn record(
        &self,
        incident: &IncidentReport,
        policy: &ResiliencePolicy,
    ) -> Result<CooldownRecord, ServerError> {
        let bucket = incident
            .bucket
            .clone()
            .ok_or_else(|| ServerError::internal("incident without a quota bucket"))?;
        let previous = self.records().get(&bucket).cloned();
        let rec = cooldown_for(
            previous.as_ref(),
            incident,
            bucket,
            policy,
            self.clock.now(),
        );
        self.persist(rec).await
    }

    /// Pause a bucket with no end on behalf of `run` (resilience off, no
    /// pool; ruling R22): the pre-resilience behaviour, persisted. The bucket
    /// is owned per (bucket, run) and never expires on its own; only the
    /// owners resuming ([`Registry::release_run`]) end it.
    pub async fn record_pause(
        &self,
        incident: &IncidentReport,
        policy: &ResiliencePolicy,
        run: RunId,
    ) -> Result<CooldownRecord, ServerError> {
        let bucket = incident
            .bucket
            .clone()
            .ok_or_else(|| ServerError::internal("incident without a quota bucket"))?;
        let previous = self.records().get(&bucket).cloned();
        let mut rec = cooldown_for(
            previous.as_ref(),
            incident,
            bucket,
            policy,
            self.clock.now(),
        );
        rec.until = None;
        if rec.state == BucketState::CoolingDown {
            rec.state = BucketState::CircuitOpen;
        }
        rec.pause_owners = previous.map(|p| p.pause_owners).unwrap_or_default();
        if !rec.pause_owners.contains(&run) {
            rec.pause_owners.push(run);
        }
        self.persist(rec).await
    }

    /// Resuming `run` removes only its own pause entries; a bucket becomes
    /// healthy when its last owner is gone.
    pub async fn release_run(&self, run: RunId) -> Result<(), ServerError> {
        let owned: Vec<CooldownRecord> = self
            .records()
            .values()
            .filter(|r| r.until.is_none() && r.pause_owners.contains(&run))
            .cloned()
            .collect();
        for mut r in owned {
            r.pause_owners.retain(|o| *o != run);
            if r.pause_owners.is_empty() {
                r.state = BucketState::Healthy;
                r.consecutive_failures = 0;
            }
            self.persist_raw(r).await?;
        }
        Ok(())
    }

    /// Mark a bucket exhausted because reported usage reached its limit: the
    /// operator cap (spec 7.8, `at_cap`) or the handoff point below it (spec
    /// 7.9, "approaching limit"). Ends at the provider reset when known, else
    /// at the next capacity recheck.
    pub async fn record_threshold(
        &self,
        bucket: QuotaBucket,
        used: f64,
        cap: f64,
        reset: Option<Timestamp>,
        policy: &ResiliencePolicy,
        at_cap: bool,
    ) -> Result<CooldownRecord, ServerError> {
        let now = self.clock.now();
        let source = if reset.is_some() {
            ResetSource::ProviderBody
        } else {
            ResetSource::Unknown
        };
        let incident = IncidentReport::new(
            FailureClass::QuotaExhausted,
            Some(bucket.clone()),
            now,
            reset,
            source,
            Confidence::Typed,
            if at_cap {
                format!("operator cap reached: used {used:.3} of cap {cap:.3}")
            } else {
                format!("approaching limit: used {used:.3} reached handoff point {cap:.3}")
            },
        );
        let previous = self
            .records()
            .get(&bucket)
            .map_or(0, |p| p.consecutive_failures);
        let rec = CooldownRecord {
            bucket,
            state: BucketState::Exhausted,
            until: Some(reset.unwrap_or_else(|| {
                now.add(Duration::from_secs(
                    policy
                        .recheck_capacity_seconds
                        .max(policy.min_cooldown_seconds),
                ))
            })),
            reset_source: source,
            last_incident: incident,
            consecutive_failures: previous.saturating_add(1),
            pause_owners: Vec::new(),
        };
        self.persist(rec).await
    }

    /// A turn succeeded on `bucket`: an expired cooldown becomes healthy and
    /// its failure count resets. An active cooldown is left alone.
    pub async fn mark_healthy(&self, bucket: &QuotaBucket) -> Result<(), ServerError> {
        let now = self.clock.now();
        let rec = {
            let records = self.records();
            match records.get(bucket) {
                Some(r) if r.state != BucketState::Healthy && r.until.is_some_and(|t| t <= now) => {
                    let mut r = r.clone();
                    r.state = BucketState::Healthy;
                    r.consecutive_failures = 0;
                    r
                }
                _ => return Ok(()),
            }
        };
        self.persist(rec).await.map(|_| ())
    }

    /// Whether `bucket` may be used now.
    pub fn is_available(&self, bucket: &QuotaBucket) -> bool {
        self.blocking(
            bucket.provider,
            bucket.account.as_ref(),
            bucket.model.as_deref(),
        )
        .is_none()
    }

    /// The active record blocking a route, exhaustion first.
    pub fn blocking(
        &self,
        provider: ProviderKind,
        account: Option<&AccountRef>,
        model: Option<&str>,
    ) -> Option<CooldownRecord> {
        let now = self.clock.now();
        self.records()
            .values()
            .filter(|r| blocks(r, provider, account, model, now))
            .max_by_key(|r| (r.state == BucketState::Exhausted, r.until))
            .cloned()
    }

    /// The earliest future end of a cooldown: when blocked work should be
    /// re-evaluated.
    pub fn next_wake(&self) -> Option<Timestamp> {
        let now = self.clock.now();
        self.records()
            .values()
            .filter(|r| r.state != BucketState::Healthy)
            .filter_map(|r| r.until)
            .filter(|t| *t > now)
            .min()
    }

    /// Every record, for failover selection.
    pub fn cooldowns(&self) -> Vec<CooldownRecord> {
        self.records().values().cloned().collect()
    }

    /// Remember the latest reported usage of a profile's account.
    pub fn observe_usage(&self, profile: ProfileName, bucket: QuotaBucket, usage: AccountUsage) {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(profile, (bucket, usage));
    }

    /// Latest usage per profile from the current quota window. A report older
    /// than the end of an expired cooldown of its account belongs to an
    /// earlier window and is dropped (unknown), as the failover contract
    /// requires.
    pub fn usage(&self) -> BTreeMap<ProfileName, AccountUsage> {
        let now = self.clock.now();
        let records = self.records();
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(_, (bucket, u))| {
                !records.values().any(|r| {
                    r.bucket.provider == bucket.provider
                        && r.bucket.account == bucket.account
                        && r.until.is_some_and(|t| t <= now && u.observed_at <= t)
                })
            })
            .map(|(p, (_, u))| (p.clone(), *u))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rookery_core::resilience::BucketScope;

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_unix_millis(1_700_000_000_000 + secs * 1000).unwrap()
    }

    fn bucket() -> QuotaBucket {
        QuotaBucket {
            provider: ProviderKind::Claude,
            account: Some(AccountRef::new("acct-1").unwrap()),
            model: None,
            scope: BucketScope::Account,
        }
    }

    fn incident(class: FailureClass, retry_after: Option<Timestamp>) -> IncidentReport {
        IncidentReport::new(
            class,
            Some(bucket()),
            at(0),
            retry_after,
            if retry_after.is_some() {
                ResetSource::ProviderHeader
            } else {
                ResetSource::Unknown
            },
            Confidence::Typed,
            "limited",
        )
    }

    fn policy() -> ResiliencePolicy {
        ResiliencePolicy {
            enabled: true,
            ..Default::default()
        }
    }

    #[test]
    fn provider_retry_after_wins_only_beyond_min_cooldown() {
        let p = policy();
        let later = cooldown_for(
            None,
            &incident(FailureClass::RateLimited, Some(at(120))),
            bucket(),
            &p,
            at(0),
        );
        assert_eq!(later.until, Some(at(120)));
        assert_eq!(later.reset_source, ResetSource::ProviderHeader);
        assert_eq!(later.state, BucketState::CoolingDown);
        // 30 s < 60 s minimum: the local floor applies, never earlier.
        let short = cooldown_for(
            None,
            &incident(FailureClass::RateLimited, Some(at(30))),
            bucket(),
            &p,
            at(0),
        );
        assert_eq!(short.until, Some(at(60)));
        assert_eq!(short.reset_source, ResetSource::Unknown);
    }

    #[test]
    fn rate_limit_backoff_grows_with_jitter_and_is_capped() {
        let p = ResiliencePolicy {
            min_cooldown_seconds: 0,
            ..policy()
        };
        let mut prev: Option<CooldownRecord> = None;
        let mut delays = Vec::new();
        for _ in 0..8 {
            let rec = cooldown_for(
                prev.as_ref(),
                &incident(FailureClass::RateLimited, None),
                bucket(),
                &p,
                at(0),
            );
            delays.push(rec.until.unwrap().since(at(0)).as_millis() as u64);
            prev = Some(rec);
        }
        // n = 1: 1000 ms ± 20 %; n = 2: 2000 ms ± 20 %.
        assert!((800..=1200).contains(&delays[0]), "{delays:?}");
        assert!((1600..=2400).contains(&delays[1]), "{delays:?}");
        assert!(delays.iter().all(|d| *d <= 30_000), "{delays:?}");
        assert_eq!(*delays.last().unwrap(), 30_000);
        assert_eq!(prev.unwrap().consecutive_failures, 8);
    }

    #[test]
    fn exhausted_with_unknown_reset_waits_for_the_recheck() {
        let p = ResiliencePolicy {
            recheck_capacity_seconds: 300,
            ..policy()
        };
        let rec = cooldown_for(
            None,
            &incident(FailureClass::QuotaExhausted, None),
            bucket(),
            &p,
            at(0),
        );
        assert_eq!(rec.state, BucketState::Exhausted);
        assert_eq!(rec.until, Some(at(300)));
        assert_eq!(rec.reset_source, ResetSource::Unknown);
        let known = cooldown_for(
            None,
            &incident(FailureClass::QuotaExhausted, Some(at(3600))),
            bucket(),
            &p,
            at(0),
        );
        assert_eq!(known.until, Some(at(3600)));
        let retired = cooldown_for(
            None,
            &incident(FailureClass::ModelRetired, None),
            bucket(),
            &p,
            at(0),
        );
        assert_eq!(
            (retired.state, retired.until),
            (BucketState::Exhausted, None)
        );
    }

    #[test]
    fn repeated_transient_failures_open_the_circuit() {
        let p = policy();
        let mut prev = None;
        let mut states = Vec::new();
        for _ in 0..3 {
            let rec = cooldown_for(
                prev.as_ref(),
                &incident(FailureClass::Transport, None),
                bucket(),
                &p,
                at(0),
            );
            states.push(rec.state);
            prev = Some(rec);
        }
        assert_eq!(
            states,
            [
                BucketState::CoolingDown,
                BucketState::CoolingDown,
                BucketState::CircuitOpen
            ]
        );
    }

    #[test]
    fn blocking_matches_account_and_model_scope_until_expiry() {
        let rec = cooldown_for(
            None,
            &incident(FailureClass::QuotaExhausted, Some(at(3600))),
            bucket(),
            &policy(),
            at(0),
        );
        let acct = AccountRef::new("acct-1").unwrap();
        let other = AccountRef::new("acct-2").unwrap();
        assert!(blocks(
            &rec,
            ProviderKind::Claude,
            Some(&acct),
            Some("m"),
            at(10)
        ));
        assert!(!blocks(
            &rec,
            ProviderKind::Claude,
            Some(&other),
            Some("m"),
            at(10)
        ));
        assert!(!blocks(
            &rec,
            ProviderKind::Codex,
            Some(&acct),
            Some("m"),
            at(10)
        ));
        assert!(!blocks(
            &rec,
            ProviderKind::Claude,
            Some(&acct),
            Some("m"),
            at(3600)
        ));
        let mut model = rec.clone();
        model.bucket.model = Some("m".into());
        assert!(!blocks(
            &model,
            ProviderKind::Claude,
            Some(&acct),
            Some("n"),
            at(10)
        ));
    }
}
