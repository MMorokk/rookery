//! Health registry: persisted per-quota-bucket cooldowns and the latest
//! reported account usage (spec 7.1, 7.6, 7.8). Replaces the scheduler's
//! in-memory `paused_accounts` set; every change is written through the store,
//! so pauses and wake times survive a daemon restart.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rookery_core::config::ResiliencePolicy;
use rookery_core::domain::provider::ProviderKind;
use rookery_core::domain::run::RunState;
use rookery_core::domain::StateMachine;
use rookery_core::ids::{AccountRef, ProfileName, RunId};
use rookery_core::resilience::{
    AccountUsage, BucketState, Confidence, CooldownRecord, IncidentReport, QuotaBucket, ResetSource,
};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::adapter::FailureClass;
use rookery_core::traits::store::{RunStore, RuntimeRecordStore, StoreError};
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

/// The storage the registry writes through: cooldown rows plus the state of
/// the runs that own pauses.
#[async_trait::async_trait]
pub(crate) trait HealthStore: Send + Sync {
    async fn list_cooldowns(&self) -> Result<Vec<CooldownRecord>, StoreError>;
    async fn upsert_cooldown(&self, rec: &CooldownRecord) -> Result<(), StoreError>;
    /// The run's state; `None` when the run does not exist.
    async fn run_state(&self, run: RunId) -> Result<Option<RunState>, StoreError>;
}

#[async_trait::async_trait]
impl HealthStore for SqliteStore {
    async fn list_cooldowns(&self) -> Result<Vec<CooldownRecord>, StoreError> {
        RuntimeRecordStore::list_cooldowns(self).await
    }
    async fn upsert_cooldown(&self, rec: &CooldownRecord) -> Result<(), StoreError> {
        RuntimeRecordStore::upsert_cooldown(self, rec).await
    }
    async fn run_state(&self, run: RunId) -> Result<Option<RunState>, StoreError> {
        match self.get_run(run).await {
            Ok(r) => Ok(Some(r.state)),
            Err(StoreError::NotFound { .. }) => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// Persisted health of quota buckets plus the latest usage reports.
pub struct Registry {
    store: Arc<dyn HealthStore>,
    clock: Arc<dyn Clock>,
    /// Serializes every writer (ruling R22): each one holds it across its
    /// read, merge, store upsert and map insert, so a writer in flight can
    /// neither resurrect a released owner nor lose a concurrent one. The std
    /// mutexes below are only held for short, synchronous sections.
    writer: tokio::sync::Mutex<()>,
    records: Mutex<BTreeMap<QuotaBucket, CooldownRecord>>,
    usage: Mutex<BTreeMap<ProfileName, (QuotaBucket, AccountUsage)>>,
}

impl Registry {
    /// Load the persisted bucket health.
    pub async fn load(store: Arc<SqliteStore>, clock: Arc<dyn Clock>) -> Result<Self, ServerError> {
        Self::load_with(store, clock).await
    }

    pub(crate) async fn load_with(
        store: Arc<dyn HealthStore>,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, ServerError> {
        // Fail closed: unreadable health must not read as "everything is fine".
        let mut rows = store.list_cooldowns().await?;
        // Only a run that is paused, or interrupted by a restart, can still
        // be resumed and release its entry. Any other owner (ended while the
        // daemon was down, resumed in a race, or unknown) would block the
        // bucket forever: prune it. A lookup error fails the load (closed).
        for r in rows.iter_mut().filter(|r| !r.pause_owners.is_empty()) {
            let mut live = Vec::new();
            for o in &r.pause_owners {
                if matches!(
                    store.run_state(*o).await?,
                    Some(RunState::Paused | RunState::Interrupted)
                ) {
                    live.push(*o);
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
            writer: tokio::sync::Mutex::new(()),
            records: Mutex::new(rows.into_iter().map(|r| (r.bucket.clone(), r)).collect()),
            usage: Mutex::new(BTreeMap::new()),
        })
    }

    fn records(&self) -> std::sync::MutexGuard<'_, BTreeMap<QuotaBucket, CooldownRecord>> {
        self.records.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Persist a writer's record. Pause owners are never erased by another
    /// writer: they are carried forward and keep the pause open-ended.
    /// The caller holds `writer`.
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

    /// Write through, then publish to readers. The caller holds `writer`.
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
        let _writer = self.writer.lock().await;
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
    ///
    /// A run that is already terminal released its entries and can never
    /// resume, so nothing is written for it (`Ok(None)`). The check runs under
    /// the writer lock: a terminal transition followed by `release_run` is
    /// ordered either before it (skipped here) or after it (released there).
    pub async fn record_pause(
        &self,
        incident: &IncidentReport,
        policy: &ResiliencePolicy,
        run: RunId,
    ) -> Result<Option<CooldownRecord>, ServerError> {
        let bucket = incident
            .bucket
            .clone()
            .ok_or_else(|| ServerError::internal("incident without a quota bucket"))?;
        let _writer = self.writer.lock().await;
        if self
            .store
            .run_state(run)
            .await?
            .is_some_and(|s| s.is_terminal())
        {
            return Ok(None);
        }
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
        self.persist(rec).await.map(Some)
    }

    /// Resuming (or ending) `run` removes only its own pause entries; a
    /// bucket becomes healthy when its last owner is gone.
    ///
    /// Accepted trade-off: while owners remain, every writer's `until` is
    /// forced to `None`, so releasing the last owner also discards any real
    /// cooldown a resilience-on writer merged in meanwhile. The bucket opens
    /// at once and costs at most one extra failure, which records it again.
    pub async fn release_run(&self, run: RunId) -> Result<(), ServerError> {
        let _writer = self.writer.lock().await;
        let owned: Vec<CooldownRecord> = self
            .records()
            .values()
            .filter(|r| r.pause_owners.contains(&run))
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
        let _writer = self.writer.lock().await;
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
        let _writer = self.writer.lock().await;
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

    /// In-memory [`HealthStore`] whose next upsert can be held at a gate, so
    /// a test decides exactly how two writers interleave.
    #[derive(Default)]
    struct GatedStore {
        rows: std::sync::Mutex<BTreeMap<QuotaBucket, CooldownRecord>>,
        runs: std::sync::Mutex<BTreeMap<RunId, RunState>>,
        /// When set, the next upsert parks here until released.
        gate: std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>,
        entered: tokio::sync::Notify,
    }

    impl GatedStore {
        fn arm(&self) -> Arc<tokio::sync::Notify> {
            let n = Arc::new(tokio::sync::Notify::new());
            *self.gate.lock().unwrap() = Some(Arc::clone(&n));
            n
        }
        fn set_run(&self, run: RunId, state: RunState) {
            self.runs.lock().unwrap().insert(run, state);
        }
        fn owners(&self) -> Vec<RunId> {
            self.rows
                .lock()
                .unwrap()
                .get(&bucket())
                .map(|r| r.pause_owners.clone())
                .unwrap_or_default()
        }
    }

    #[async_trait::async_trait]
    impl HealthStore for GatedStore {
        async fn list_cooldowns(&self) -> Result<Vec<CooldownRecord>, StoreError> {
            Ok(self.rows.lock().unwrap().values().cloned().collect())
        }
        async fn upsert_cooldown(&self, rec: &CooldownRecord) -> Result<(), StoreError> {
            let gate = self.gate.lock().unwrap().take();
            if let Some(gate) = gate {
                let released = gate.notified();
                self.entered.notify_one();
                released.await;
            }
            self.rows
                .lock()
                .unwrap()
                .insert(rec.bucket.clone(), rec.clone());
            Ok(())
        }
        async fn run_state(&self, run: RunId) -> Result<Option<RunState>, StoreError> {
            Ok(self.runs.lock().unwrap().get(&run).copied())
        }
    }

    fn clock() -> Arc<dyn Clock> {
        Arc::new(rookery_core::traits::ManualClock::new(at(0)))
    }

    async fn registry(store: &Arc<GatedStore>) -> Arc<Registry> {
        let dyn_store: Arc<dyn HealthStore> = Arc::clone(store) as Arc<dyn HealthStore>;
        Arc::new(Registry::load_with(dyn_store, clock()).await.unwrap())
    }

    /// Let every spawned task run as far as it can (current-thread runtime).
    async fn let_others_run() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn a_writer_in_flight_cannot_resurrect_a_released_owner() {
        let store = Arc::new(GatedStore::default());
        let reg = registry(&store).await;
        let run1 = RunId::new();
        store.set_run(run1, RunState::Paused);
        reg.record_pause(
            &incident(FailureClass::QuotaExhausted, None),
            &policy(),
            run1,
        )
        .await
        .unwrap();
        // A resilience-on writer reads [run1] and parks inside its upsert.
        let gate = store.arm();
        let writer = {
            let reg = Arc::clone(&reg);
            tokio::spawn(async move {
                reg.record(&incident(FailureClass::QuotaExhausted, None), &policy())
                    .await
                    .unwrap();
            })
        };
        store.entered.notified().await;
        // Run 1 resumes meanwhile and releases its entry.
        store.set_run(run1, RunState::Running);
        let release = {
            let reg = Arc::clone(&reg);
            tokio::spawn(async move { reg.release_run(run1).await.unwrap() })
        };
        let_others_run().await;
        gate.notify_one();
        writer.await.unwrap();
        release.await.unwrap();
        assert!(store.owners().is_empty(), "{:?}", store.owners());
        assert!(reg
            .cooldowns()
            .iter()
            .all(|r| !r.pause_owners.contains(&run1)));
    }

    #[tokio::test]
    async fn concurrent_pauses_keep_both_owners() {
        let store = Arc::new(GatedStore::default());
        let reg = registry(&store).await;
        let (run1, run2) = (RunId::new(), RunId::new());
        store.set_run(run1, RunState::Running);
        store.set_run(run2, RunState::Running);
        let gate = store.arm();
        let first = {
            let reg = Arc::clone(&reg);
            tokio::spawn(async move {
                reg.record_pause(
                    &incident(FailureClass::QuotaExhausted, None),
                    &policy(),
                    run1,
                )
                .await
                .unwrap();
            })
        };
        store.entered.notified().await;
        let second = {
            let reg = Arc::clone(&reg);
            tokio::spawn(async move {
                reg.record_pause(
                    &incident(FailureClass::QuotaExhausted, None),
                    &policy(),
                    run2,
                )
                .await
                .unwrap();
            })
        };
        let_others_run().await;
        gate.notify_one();
        first.await.unwrap();
        second.await.unwrap();
        let mut owners = store.owners();
        owners.sort();
        let mut want = vec![run1, run2];
        want.sort();
        assert_eq!(owners, want);
        let in_memory = reg.cooldowns()[0].pause_owners.len();
        assert_eq!(in_memory, 2);
    }

    #[tokio::test]
    async fn a_pause_for_a_terminal_run_adds_no_owner() {
        let store = Arc::new(GatedStore::default());
        let reg = registry(&store).await;
        let run = RunId::new();
        store.set_run(run, RunState::Canceled);
        let _ = reg
            .record_pause(
                &incident(FailureClass::QuotaExhausted, None),
                &policy(),
                run,
            )
            .await
            .unwrap();
        assert!(store.owners().is_empty(), "{:?}", store.owners());
        assert!(reg.is_available(&bucket()));
    }

    #[tokio::test]
    async fn load_keeps_only_owners_whose_run_is_paused_or_interrupted() {
        let store = Arc::new(GatedStore::default());
        let (paused, interrupted, running, done, missing) = (
            RunId::new(),
            RunId::new(),
            RunId::new(),
            RunId::new(),
            RunId::new(),
        );
        store.set_run(paused, RunState::Paused);
        store.set_run(interrupted, RunState::Interrupted);
        store.set_run(running, RunState::Running);
        store.set_run(done, RunState::Completed);
        let mut rec = cooldown_for(
            None,
            &incident(FailureClass::QuotaExhausted, None),
            bucket(),
            &policy(),
            at(0),
        );
        rec.until = None;
        rec.pause_owners = vec![paused, running, done, missing, interrupted];
        store.upsert_cooldown(&rec).await.unwrap();
        let _reg = registry(&store).await;
        assert_eq!(store.owners(), vec![paused, interrupted]);

        // Only live-run owners gone: the bucket opens.
        let mut rec2 = rec.clone();
        rec2.pause_owners = vec![running, missing];
        store.upsert_cooldown(&rec2).await.unwrap();
        let reg = registry(&store).await;
        assert!(store.owners().is_empty());
        assert!(reg.is_available(&bucket()));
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
