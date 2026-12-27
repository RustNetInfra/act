//! Scheduler-driven cloud execution and host-pool orchestration.
//!
//! Cloud jobs are claimed in scheduler state with a fenced lease, provisioned
//! (on-demand) or borrowed from a scheduler-owned pool, executed through
//! `ssh <host> act-worker --stdio`, streamed into the normal masked log files,
//! and completed through the same lease machinery as HTTP workers.
use crate::api::AppState;
use crate::ssh;
use crate::state::{LeaseOpError, SchedulerState, Timing, WorkerRecord, dependencies_terminal};
use act_cloud::config::TargetMode;
use act_cloud::providers::{
    CloudProvider, InstanceInfo, InstanceState, ProvisionContext, create_provider,
};
use act_cloud::{ProviderCredentials, ProviderProfile, ResolvedJobTarget, RunnerConfig};
use act_protocol::{
    CompletedJob, JobCompletion, JobLease, JobResultKind, JobSpec, JobState, LogRecord,
    PROTOCOL_VERSION, RunState, StdioMessage,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

type ProviderCache = Arc<Mutex<HashMap<String, Arc<dyn CloudProvider>>>>;

/// Starts the background cloud executor loop for a scheduler instance.
pub(crate) fn spawn_cloud_loop(
    app: Arc<AppState>,
    config: Arc<RunnerConfig>,
    shutdown: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut loop_state = CloudLoop::new(app, config, shutdown);
        loop_state.run().await;
    })
}

struct CloudLoop {
    app: Arc<AppState>,
    config: Arc<RunnerConfig>,
    shutdown: CancellationToken,
    cache: ProviderCache,
    pools: HashMap<String, Vec<PoolHost>>,
    active_on_demand: HashMap<String, usize>,
    tasks: JoinSet<CloudEvent>,
    state: PersistedCloudState,
    pending_destroy: Vec<PendingDestroy>,
    state_dir: Option<PathBuf>,
}

struct PendingDestroy {
    record: PersistedCloudInstance,
    retry_at_ms: u64,
}

#[derive(Clone)]
struct PoolHost {
    pool: String,
    instance_id: String,
    address: String,
    profile: ProviderProfile,
    provider: Option<Arc<dyn CloudProvider>>,
    state: PoolHostState,
    created_at_ms: u64,
    last_used_ms: u64,
    last_health_ms: u64,
    checking: bool,
    job_key: Option<String>,
    destroy_spawned: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PoolHostState {
    Provisioning,
    Ready,
    Busy,
    Deleting,
}

struct ProvisionedHost {
    info: InstanceInfo,
    address: String,
    profile: ProviderProfile,
    provider: Arc<dyn CloudProvider>,
    created_at_ms: u64,
    last_used_ms: u64,
}

enum CloudEvent {
    OnDemandFinished {
        reservation_id: String,
        profile_key: String,
        instance_id: Option<String>,
        destroyed: bool,
    },
    PoolProvisioned {
        pool: String,
        placeholder_id: String,
        result: Result<Box<ProvisionedHost>, String>,
    },
    PoolDestroyed {
        pool: String,
        host_id: String,
        error: Option<String>,
    },
    HealthChecked {
        pool: String,
        host_id: String,
        result: Result<(), String>,
    },
    PoolJobFinished {
        pool: String,
        host_id: String,
        healthy: bool,
    },
}

struct CandidateJob {
    run_id: String,
    job_key: String,
    target: ResolvedJobTarget,
}

impl CloudLoop {
    fn new(app: Arc<AppState>, config: Arc<RunnerConfig>, shutdown: CancellationToken) -> Self {
        let state_dir = app.settings.state_dir.clone();
        Self {
            app,
            config,
            shutdown,
            cache: Arc::new(Mutex::new(HashMap::new())),
            pools: HashMap::new(),
            active_on_demand: HashMap::new(),
            tasks: JoinSet::new(),
            state: PersistedCloudState::default(),
            pending_destroy: Vec::new(),
            state_dir,
        }
    }

    async fn run(&mut self) {
        self.load_and_reconcile().await;
        let mut ticker = tokio::time::interval(Duration::from_millis(120));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = self.shutdown.cancelled() => break,
                _ = ticker.tick() => self.tick().await,
                joined = self.tasks.join_next() => {
                    match joined {
                        Some(Ok(event)) => self.handle_event(event).await,
                        Some(Err(error)) => {
                            eprintln!("warning: cloud task failed: {error}");
                        }
                        None => {}
                    }
                }
            }
        }
        self.shutdown_cleanup().await;
    }

    async fn shutdown_cleanup(&mut self) {
        // Let in-flight tasks observe cancellation and finish destroy/completion
        // cleanup instead of aborting them while cloud instances are live.
        let drain = async {
            while let Some(joined) = self.tasks.join_next().await {
                match joined {
                    Ok(event) => self.handle_event(event).await,
                    Err(error) => eprintln!("warning: cloud task failed: {error}"),
                }
            }
        };
        if tokio::time::timeout(Duration::from_secs(30), drain)
            .await
            .is_err()
        {
            self.tasks.abort_all();
            while let Some(joined) = self.tasks.join_next().await {
                if let Err(error) = joined {
                    eprintln!("warning: cloud task failed: {error}");
                }
            }
        }
        if self.state_dir.is_none() {
            for hosts in std::mem::take(&mut self.pools).into_values() {
                for host in hosts {
                    if let (Some(provider), false) = (host.provider, host.instance_id.is_empty()) {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(5),
                            provider.destroy(&host.profile, &host.instance_id),
                        )
                        .await;
                    }
                }
            }
            return;
        }
        self.persist();
    }

    async fn load_and_reconcile(&mut self) {
        let records = self
            .state_dir
            .as_deref()
            .map(load_cloud_instances)
            .unwrap_or_default();
        let loaded = match self.state_dir.as_deref() {
            Some(state_dir) => load_cloud_state(state_dir),
            None => {
                self.state = PersistedCloudState::default();
                self.pools.clear();
                self.active_on_demand.clear();
                let now = now_unix_ms();
                for record in records {
                    self.enqueue_pending_destroy(record, now);
                }
                self.persist();
                return;
            }
        };
        let now = now_unix_ms();
        match loaded {
            Ok(Some(state)) => {
                self.state = state;
                self.reconcile_loaded_state(records).await;
            }
            Ok(None) => {
                self.state = PersistedCloudState::default();
                self.active_on_demand.clear();
                for record in records {
                    self.enqueue_pending_destroy(record, now);
                }
                self.persist();
            }
            Err(reason) => {
                eprintln!("warning: ignoring unreadable cloud state: {reason}");
                self.state = PersistedCloudState::default();
                self.active_on_demand.clear();
                for record in records {
                    self.enqueue_pending_destroy(record, now);
                }
                self.persist();
            }
        }
    }

    async fn reconcile_loaded_state(&mut self, records: Vec<PersistedCloudInstance>) {
        let ledger_by_id: HashMap<String, PersistedCloudInstance> = records
            .iter()
            .cloned()
            .map(|record| (record.instance_id.clone(), record))
            .collect();
        let persisted_pools = std::mem::take(&mut self.state.pools);
        let mut handled_ids: HashSet<String> = HashSet::new();
        let mut cleaned_pools: BTreeMap<String, Vec<PersistedPoolHost>> = BTreeMap::new();
        let now = now_unix_ms();
        self.pools.clear();

        for (pool_name, hosts) in persisted_pools {
            let pool_config = self.config.pools.get(&pool_name).cloned();
            for host in hosts {
                handled_ids.insert(host.instance_id.clone());
                let record = ledger_by_id
                    .get(&host.instance_id)
                    .cloned()
                    .unwrap_or_else(|| record_from_pool_host(&pool_name, &host));
                let compatible = pool_config.as_ref().is_some_and(|pool| {
                    profile_matches_coords(
                        &pool.profile,
                        &host.profile_kind,
                        &host.profile_name,
                        host.region.as_deref(),
                        host.zone.as_deref(),
                    )
                });
                if !compatible {
                    if matching_profile(&self.config, &record).is_some() {
                        self.enqueue_pending_destroy(record, now);
                    } else {
                        eprintln!(
                            "warning: cannot reclaim cloud instance {} (profile {} {} not in runner config)",
                            record.instance_id, record.profile_kind, record.profile_name
                        );
                    }
                    continue;
                }
                let Some(profile) = pool_config.as_ref().map(|pool| pool.profile.clone()) else {
                    continue;
                };
                let provider = match resolve_provider(&self.cache, &profile).await {
                    Ok(provider) => provider,
                    Err(error) => {
                        eprintln!(
                            "warning: cannot resolve provider for cloud instance {}: {error}",
                            host.instance_id
                        );
                        self.enqueue_pending_destroy(record, now);
                        continue;
                    }
                };
                let described = tokio::time::timeout(
                    Duration::from_secs(15),
                    provider.describe(&profile, &host.instance_id),
                )
                .await;
                let address = match described {
                    Ok(Ok(info)) if info.state == InstanceState::Running => adopt_address(&info),
                    _ => None,
                };
                let Some(address) = address else {
                    self.enqueue_pending_destroy(record, now);
                    continue;
                };
                self.pools
                    .entry(pool_name.clone())
                    .or_default()
                    .push(PoolHost {
                        pool: pool_name.clone(),
                        instance_id: host.instance_id.clone(),
                        address: address.clone(),
                        profile: profile.clone(),
                        provider: Some(provider),
                        state: PoolHostState::Ready,
                        created_at_ms: host.created_at_ms,
                        last_used_ms: host.last_used_ms,
                        last_health_ms: 0,
                        checking: false,
                        job_key: None,
                        destroy_spawned: false,
                    });
                let mut updated = host;
                updated.address = address;
                cleaned_pools
                    .entry(pool_name.clone())
                    .or_default()
                    .push(updated);
            }
        }
        self.state.pools = cleaned_pools;

        for mut record in records {
            if handled_ids.contains(&record.instance_id) {
                continue;
            }
            if record.role.as_deref() == Some("on-demand")
                && let Some(reservation_id) = record.reservation_id.as_deref()
                && let Some(reservation) = self
                    .state
                    .on_demand
                    .iter_mut()
                    .find(|reservation| reservation.reservation_id == reservation_id)
            {
                reservation.instance_id = Some(record.instance_id.clone());
                if record.mapping.is_none() {
                    record.mapping = Some(reservation.mapping.clone());
                }
                if record.created_at_ms == 0 {
                    record.created_at_ms = reservation.created_at_ms;
                }
            }
            self.enqueue_pending_destroy(record, now);
        }

        self.state
            .on_demand
            .retain(|reservation| reservation.instance_id.is_some());

        let mut recomputed: HashMap<String, usize> = HashMap::new();
        for reservation in &self.state.on_demand {
            *recomputed
                .entry(reservation.profile_key.clone())
                .or_insert(0) += 1;
        }
        let stored_counts: BTreeMap<String, usize> = self
            .state
            .active_on_demand
            .iter()
            .filter(|(_, count)| **count > 0)
            .map(|(key, count)| (key.clone(), *count))
            .collect();
        let recomputed_counts: BTreeMap<String, usize> = recomputed
            .iter()
            .map(|(key, count)| (key.clone(), *count))
            .collect();
        if stored_counts != recomputed_counts {
            eprintln!("warning: cloud on-demand counts reconciled from reservations");
        }
        self.active_on_demand = recomputed;
        self.state.next_host_id = self.state.next_host_id.max(1);
        self.persist();
    }

    fn persist(&mut self) {
        self.state.active_on_demand = self
            .active_on_demand
            .iter()
            .filter(|(_, count)| **count > 0)
            .map(|(key, count)| (key.clone(), *count))
            .collect();
        let Some(state_dir) = self.state_dir.clone() else {
            return;
        };
        if let Err(error) = save_cloud_state(&state_dir, &self.state) {
            eprintln!("warning: failed to persist cloud state: {error}");
        }
    }

    fn sync_pool_state(&mut self, pool_name: &str) {
        let hosts = self
            .pools
            .get(pool_name)
            .map(|hosts| {
                hosts
                    .iter()
                    .filter(|host| host.provider.is_some() && !host.instance_id.is_empty())
                    .map(|host| PersistedPoolHost {
                        instance_id: host.instance_id.clone(),
                        address: host.address.clone(),
                        profile_kind: host.profile.kind.as_str().to_owned(),
                        profile_name: host.profile.name.clone(),
                        region: Some(host.profile.region.clone()),
                        zone: host.profile.zone.clone(),
                        created_at_ms: host.created_at_ms,
                        last_used_ms: host.last_used_ms,
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if hosts.is_empty() {
            self.state.pools.remove(pool_name);
        } else {
            self.state.pools.insert(pool_name.to_owned(), hosts);
        }
    }

    fn enqueue_pending_destroy(&mut self, record: PersistedCloudInstance, retry_at_ms: u64) {
        if let Some(existing) = self
            .pending_destroy
            .iter_mut()
            .find(|pending| pending.record.instance_id == record.instance_id)
        {
            existing.record = record;
            existing.retry_at_ms = existing.retry_at_ms.min(retry_at_ms);
        } else {
            self.pending_destroy.push(PendingDestroy {
                record,
                retry_at_ms,
            });
        }
    }

    async fn tick(&mut self) {
        self.retry_pending_destroy().await;
        self.reconcile_pools().await;
        self.dispatch_jobs().await;
    }

    async fn retry_pending_destroy(&mut self) {
        loop {
            let now = now_unix_ms();
            let Some(index) = self
                .pending_destroy
                .iter()
                .position(|pending| now >= pending.retry_at_ms)
            else {
                break;
            };
            let record = self.pending_destroy[index].record.clone();
            let Some(profile) = matching_profile(&self.config, &record).cloned() else {
                eprintln!(
                    "warning: cannot reclaim cloud instance {} (profile {} {} not in runner config)",
                    record.instance_id, record.profile_kind, record.profile_name
                );
                self.pending_destroy[index].retry_at_ms = now.saturating_add(PROFILE_RETRY_MS);
                continue;
            };
            let provider = match resolve_provider(&self.cache, &profile).await {
                Ok(provider) => provider,
                Err(error) => {
                    eprintln!(
                        "warning: failed to reclaim cloud instance {}: {error}",
                        record.instance_id
                    );
                    self.pending_destroy[index].retry_at_ms =
                        now.saturating_add(DEFAULT_DESTROY_RETRY_MS);
                    continue;
                }
            };
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                provider.destroy(&profile, &record.instance_id),
            )
            .await;
            match result {
                Ok(Ok(())) => {
                    if let Some(state_dir) = self.state_dir.as_deref() {
                        remove_cloud_instance(state_dir, &record.instance_id);
                    }
                    if let Some(reservation_id) = record.reservation_id.as_deref() {
                        let key = self
                            .state
                            .on_demand
                            .iter()
                            .position(|reservation| reservation.reservation_id == reservation_id)
                            .map(|position| self.state.on_demand.remove(position).profile_key)
                            .unwrap_or_else(|| profile_key_for_record(&record));
                        let remove = if let Some(count) = self.active_on_demand.get_mut(&key) {
                            *count = count.saturating_sub(1);
                            *count == 0
                        } else {
                            false
                        };
                        if remove {
                            self.active_on_demand.remove(&key);
                        }
                    }
                    if record.role.as_deref() == Some("pool")
                        && let Some(pool_name) = record.pool.as_deref()
                    {
                        let mut empty = false;
                        if let Some(hosts) = self.state.pools.get_mut(pool_name) {
                            hosts.retain(|host| host.instance_id != record.instance_id);
                            empty = hosts.is_empty();
                        }
                        if empty {
                            self.state.pools.remove(pool_name);
                        }
                        if let Some(hosts) = self.pools.get_mut(pool_name) {
                            hosts.retain(|host| host.instance_id != record.instance_id);
                        }
                    }
                    self.pending_destroy.remove(index);
                    self.persist();
                }
                Ok(Err(error)) => {
                    eprintln!(
                        "warning: failed to reclaim cloud instance {}: {error}",
                        record.instance_id
                    );
                    self.pending_destroy[index].retry_at_ms =
                        now.saturating_add(DEFAULT_DESTROY_RETRY_MS);
                }
                Err(_) => {
                    eprintln!(
                        "warning: failed to reclaim cloud instance {}: destroy timed out",
                        record.instance_id
                    );
                    self.pending_destroy[index].retry_at_ms =
                        now.saturating_add(DEFAULT_DESTROY_RETRY_MS);
                }
            }
        }
    }

    async fn reconcile_pools(&mut self) {
        let now = now_unix_ms();
        let mut actions: Vec<PoolAction> = Vec::new();
        let mut created_placeholder = false;
        for (pool_name, pool_config) in &self.config.pools {
            let pending_for_pool = self.pending_jobs_for_pool(pool_name);
            let pending_destroy_for_pool = self
                .pending_destroy
                .iter()
                .filter(|pending| {
                    pending.record.role.as_deref() == Some("pool")
                        && pending.record.pool.as_deref() == Some(pool_name.as_str())
                })
                .count();
            let max_lifetime_ms = duration_ms(pool_config.max_lifetime);
            let health_interval_ms = duration_ms(pool_config.health_check_interval);
            let idle_timeout_ms = duration_ms(pool_config.idle_timeout);
            let hosts = self.pools.entry(pool_name.clone()).or_default();
            let mut live = hosts
                .iter()
                .filter(|host| {
                    matches!(
                        host.state,
                        PoolHostState::Provisioning | PoolHostState::Ready | PoolHostState::Busy
                    )
                })
                .count()
                + pending_destroy_for_pool;
            for host in hosts.iter_mut() {
                match host.state {
                    PoolHostState::Ready => {
                        if now.saturating_sub(host.created_at_ms) >= max_lifetime_ms {
                            host.state = PoolHostState::Deleting;
                            live = live.saturating_sub(1);
                            if !host.destroy_spawned {
                                host.destroy_spawned = true;
                                actions.push(PoolAction::Destroy(host.clone()));
                            }
                        } else if !host.checking
                            && now.saturating_sub(host.last_health_ms) >= health_interval_ms
                        {
                            host.checking = true;
                            actions.push(PoolAction::HealthCheck(host.clone()));
                        } else if now.saturating_sub(host.last_used_ms) >= idle_timeout_ms
                            && live > pool_config.min_size
                        {
                            host.state = PoolHostState::Deleting;
                            live = live.saturating_sub(1);
                            if !host.destroy_spawned {
                                host.destroy_spawned = true;
                                actions.push(PoolAction::Destroy(host.clone()));
                            }
                        }
                    }
                    PoolHostState::Busy => {}
                    PoolHostState::Provisioning => {}
                    PoolHostState::Deleting => {
                        if !host.destroy_spawned {
                            host.destroy_spawned = true;
                            actions.push(PoolAction::Destroy(host.clone()));
                        }
                    }
                }
            }
            let desired = pool_config
                .min_size
                .max(pending_for_pool.min(pool_config.max_size));
            let target = desired.min(pool_config.max_size);
            while live < target {
                let placeholder_id = format!("pending-{}", self.state.next_host_id);
                self.state.next_host_id += 1;
                created_placeholder = true;
                let profile = pool_config.profile.clone();
                let pool_name_for_provision = pool_name.clone();
                let pool_name_for_event = pool_name.clone();
                self.pools
                    .entry(pool_name.clone())
                    .or_default()
                    .push(PoolHost {
                        pool: pool_name.clone(),
                        instance_id: placeholder_id.clone(),
                        address: String::new(),
                        profile: profile.clone(),
                        provider: None,
                        state: PoolHostState::Provisioning,
                        created_at_ms: now,
                        last_used_ms: now,
                        last_health_ms: now,
                        checking: false,
                        job_key: None,
                        destroy_spawned: false,
                    });
                let cache = self.cache.clone();
                let app = self.app.clone();
                let shutdown = self.shutdown.clone();
                self.tasks.spawn(async move {
                    let result = tokio::spawn(async move {
                        provision_host(&app, &cache, &profile, &pool_name_for_provision, &shutdown)
                            .await
                    })
                    .await;
                    let result = match result {
                        Ok(result) => result,
                        Err(error) => Err(format!("pool provisioning task failed: {error}")),
                    };
                    CloudEvent::PoolProvisioned {
                        pool: pool_name_for_event,
                        placeholder_id,
                        result: result.map(Box::new),
                    }
                });
                live += 1;
            }
        }
        for action in actions {
            self.spawn_pool_action(action);
        }
        if created_placeholder {
            self.persist();
        }
    }

    fn pending_jobs_for_pool(&self, pool: &str) -> usize {
        let Ok(state) = self.app.state.lock() else {
            return 0;
        };
        pending_cloud_jobs(&state)
            .iter()
            .filter(|candidate| {
                candidate.target.mode == TargetMode::Pool
                    && candidate.target.pool.as_deref() == Some(pool)
            })
            .count()
    }

    fn spawn_pool_action(&mut self, action: PoolAction) {
        match action {
            PoolAction::Destroy(host) => {
                let Some(provider) = host.provider.clone() else {
                    let pool = host.pool.clone();
                    let host_id = host.instance_id.clone();
                    self.tasks.spawn(async move {
                        CloudEvent::PoolDestroyed {
                            pool,
                            host_id,
                            error: None,
                        }
                    });
                    return;
                };
                let pool = host.pool.clone();
                let host_id = host.instance_id.clone();
                let profile = host.profile.clone();
                let app = Arc::clone(&self.app);
                self.tasks.spawn(async move {
                    let error = provider
                        .destroy(&profile, &host_id)
                        .await
                        .err()
                        .map(|error| error.to_string());
                    if error.is_none()
                        && let Some(state_dir) = app.settings.state_dir.as_deref()
                    {
                        remove_cloud_instance(state_dir, &host_id);
                    }
                    CloudEvent::PoolDestroyed {
                        pool,
                        host_id,
                        error,
                    }
                });
            }
            PoolAction::HealthCheck(host) => {
                let Some(provider) = host.provider.clone() else {
                    return;
                };
                let pool = host.pool.clone();
                let host_id = host.instance_id.clone();
                let address = host.address.clone();
                let profile = host.profile.clone();
                self.tasks.spawn(async move {
                    let result =
                        health_check_host(provider.as_ref(), &profile, &address, &host_id).await;
                    CloudEvent::HealthChecked {
                        pool,
                        host_id,
                        result,
                    }
                });
            }
        }
    }

    async fn dispatch_jobs(&mut self) {
        let candidates = {
            let Ok(state) = self.app.state.lock() else {
                return;
            };
            pending_cloud_jobs(&state)
        };
        let timing = self.app.settings.timing();
        for candidate in candidates {
            match candidate.target.mode {
                TargetMode::OnDemand => {
                    let key = profile_key(&candidate.target.profile);
                    let active = *self.active_on_demand.get(&key).unwrap_or(&0);
                    if active >= candidate.target.profile.limits.max_concurrent {
                        continue;
                    }
                    let worker_id = format!("cloud-on-demand-{}", self.state.next_host_id);
                    self.state.next_host_id += 1;
                    let Some(lease) = claim_cloud_job(
                        &self.app,
                        &candidate.run_id,
                        &candidate.job_key,
                        &worker_id,
                        &timing,
                        now_unix_ms(),
                    ) else {
                        continue;
                    };
                    let reservation_id = format!(
                        "{}:{}:{}",
                        lease.job.run_id, lease.job.job_key, lease.attempt
                    );
                    let mapping = candidate.target.mapping_label.clone();
                    let created_at_ms = now_unix_ms();
                    self.state.on_demand.push(PersistedOnDemand {
                        reservation_id: reservation_id.clone(),
                        profile_key: key.clone(),
                        mapping: mapping.clone(),
                        run_id: lease.job.run_id.clone(),
                        job_key: lease.job.job_key.clone(),
                        attempt: lease.attempt,
                        instance_id: None,
                        created_at_ms,
                    });
                    *self.active_on_demand.entry(key.clone()).or_insert(0) += 1;
                    self.persist();
                    let app = self.app.clone();
                    let cache = self.cache.clone();
                    let target = candidate.target.clone();
                    let shutdown = self.shutdown.clone();
                    let key_for_task = key.clone();
                    let reservation_for_task = reservation_id.clone();
                    self.tasks.spawn(async move {
                        let (instance_id, destroyed) = run_on_demand_job(
                            app,
                            cache,
                            target,
                            lease,
                            worker_id,
                            reservation_for_task.clone(),
                            mapping,
                            shutdown,
                        )
                        .await;
                        CloudEvent::OnDemandFinished {
                            reservation_id: reservation_for_task,
                            profile_key: key_for_task,
                            instance_id,
                            destroyed,
                        }
                    });
                }
                TargetMode::Pool => {
                    let Some(pool_name) = candidate.target.pool.clone() else {
                        continue;
                    };
                    let host = self.pools.get_mut(&pool_name).and_then(|hosts| {
                        hosts
                            .iter_mut()
                            .find(|host| host.state == PoolHostState::Ready)
                    });
                    let Some(host) = host else {
                        continue;
                    };
                    let Some(provider) = host.provider.clone() else {
                        continue;
                    };
                    let worker_id = format!("cloud-pool-{}-{}", pool_name, self.state.next_host_id);
                    let Some(lease) = claim_cloud_job(
                        &self.app,
                        &candidate.run_id,
                        &candidate.job_key,
                        &worker_id,
                        &timing,
                        now_unix_ms(),
                    ) else {
                        continue;
                    };
                    self.state.next_host_id += 1;
                    host.state = PoolHostState::Busy;
                    host.job_key = Some(candidate.job_key.clone());
                    host.last_used_ms = now_unix_ms();
                    let host_id = host.instance_id.clone();
                    let address = host.address.clone();
                    let profile = host.profile.clone();
                    self.sync_pool_state(&pool_name);
                    self.persist();
                    let app = self.app.clone();
                    let shutdown = self.shutdown.clone();
                    let pool = pool_name.clone();
                    self.tasks.spawn(async move {
                        let healthy = run_pool_job(
                            app,
                            provider,
                            pool.clone(),
                            host_id.clone(),
                            profile,
                            address,
                            lease,
                            worker_id,
                            shutdown,
                        )
                        .await;
                        CloudEvent::PoolJobFinished {
                            pool,
                            host_id,
                            healthy,
                        }
                    });
                }
            }
        }
    }

    async fn handle_event(&mut self, event: CloudEvent) {
        match event {
            CloudEvent::OnDemandFinished {
                reservation_id,
                profile_key,
                instance_id,
                destroyed,
            } => {
                if destroyed || instance_id.is_none() {
                    let key = self
                        .state
                        .on_demand
                        .iter()
                        .position(|reservation| reservation.reservation_id == reservation_id)
                        .map(|position| self.state.on_demand.remove(position).profile_key);
                    if let Some(id) = instance_id.as_deref() {
                        if let Some(state_dir) = self.state_dir.as_deref() {
                            remove_cloud_instance(state_dir, id);
                        }
                        self.pending_destroy
                            .retain(|pending| pending.record.instance_id != id);
                    }
                    let key = key.unwrap_or(profile_key);
                    let remove = if let Some(count) = self.active_on_demand.get_mut(&key) {
                        *count = count.saturating_sub(1);
                        *count == 0
                    } else {
                        false
                    };
                    if remove {
                        self.active_on_demand.remove(&key);
                    }
                    self.persist();
                } else if let Some(id) = instance_id.as_deref() {
                    let existing = self
                        .state_dir
                        .as_deref()
                        .map(load_cloud_instances)
                        .unwrap_or_default()
                        .into_iter()
                        .find(|record| record.instance_id == id);
                    let record = existing.unwrap_or_else(|| {
                        self.synthesize_on_demand_record(&reservation_id, &profile_key, id)
                    });
                    self.enqueue_pending_destroy(record, now_unix_ms());
                    self.persist();
                } else {
                    self.persist();
                }
            }
            CloudEvent::PoolProvisioned {
                pool,
                placeholder_id,
                result,
            } => {
                let Some(host_index) = self.pools.get(&pool).and_then(|hosts| {
                    hosts
                        .iter()
                        .position(|host| host.instance_id == placeholder_id)
                }) else {
                    destroy_provisioned_result(&self.app, result).await;
                    return;
                };
                match result {
                    Ok(provisioned) => {
                        let Some(host) = self
                            .pools
                            .get_mut(&pool)
                            .and_then(|hosts| hosts.get_mut(host_index))
                        else {
                            destroy_provisioned_result(&self.app, Ok(provisioned)).await;
                            return;
                        };
                        let ProvisionedHost {
                            info,
                            address,
                            profile,
                            provider,
                            created_at_ms,
                            last_used_ms,
                        } = *provisioned;
                        host.instance_id = info.id;
                        host.address = address;
                        host.profile = profile;
                        host.provider = Some(provider);
                        host.state = PoolHostState::Ready;
                        host.created_at_ms = created_at_ms;
                        host.last_used_ms = last_used_ms;
                        host.last_health_ms = 0;
                        host.checking = false;
                        host.destroy_spawned = false;
                    }
                    Err(error) => {
                        eprintln!("warning: failed to provision pool host {pool}: {error}");
                        if let Some(hosts) = self.pools.get_mut(&pool) {
                            hosts.retain(|item| item.instance_id != placeholder_id);
                        }
                    }
                }
                self.sync_pool_state(&pool);
                self.persist();
            }
            CloudEvent::PoolDestroyed {
                pool,
                host_id,
                error,
            } => {
                if let Some(message) = error {
                    eprintln!("warning: failed to destroy cloud host {pool}/{host_id}: {message}");
                    if let Some(hosts) = self.pools.get_mut(&pool)
                        && let Some(host) =
                            hosts.iter_mut().find(|host| host.instance_id == host_id)
                    {
                        host.state = PoolHostState::Deleting;
                        host.destroy_spawned = false;
                    }
                    self.persist();
                    return;
                }
                if let Some(hosts) = self.pools.get_mut(&pool) {
                    hosts.retain(|host| host.instance_id != host_id);
                }
                self.sync_pool_state(&pool);
                if let Some(state_dir) = self.state_dir.as_deref() {
                    remove_cloud_instance(state_dir, &host_id);
                }
                self.persist();
            }
            CloudEvent::HealthChecked {
                pool,
                host_id,
                result,
            } => {
                let now = now_unix_ms();
                let destroy = if let Some(hosts) = self.pools.get_mut(&pool) {
                    let host = hosts.iter_mut().find(|host| host.instance_id == host_id);
                    if let Some(host) = host {
                        host.checking = false;
                        match result {
                            Ok(()) => {
                                host.last_health_ms = now;
                                None
                            }
                            Err(error) => {
                                eprintln!(
                                    "warning: pool host {pool}/{host_id} failed liveness check: {error}"
                                );
                                host.state = PoolHostState::Deleting;
                                if !host.destroy_spawned {
                                    host.destroy_spawned = true;
                                    Some(host.clone())
                                } else {
                                    None
                                }
                            }
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(host) = destroy {
                    self.spawn_pool_action(PoolAction::Destroy(host));
                }
                self.sync_pool_state(&pool);
                self.persist();
            }
            CloudEvent::PoolJobFinished {
                pool,
                host_id,
                healthy,
            } => {
                let now = now_unix_ms();
                let destroy = if let Some(hosts) = self.pools.get_mut(&pool) {
                    if let Some(host) = hosts.iter_mut().find(|host| host.instance_id == host_id) {
                        host.job_key = None;
                        host.last_used_ms = now;
                        if healthy {
                            host.state = PoolHostState::Ready;
                            host.last_health_ms = now;
                            None
                        } else {
                            host.state = PoolHostState::Deleting;
                            if !host.destroy_spawned {
                                host.destroy_spawned = true;
                                Some(host.clone())
                            } else {
                                None
                            }
                        }
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(host) = destroy {
                    self.spawn_pool_action(PoolAction::Destroy(host));
                }
                self.sync_pool_state(&pool);
                self.persist();
            }
        }
    }

    fn synthesize_on_demand_record(
        &self,
        reservation_id: &str,
        profile_key: &str,
        instance_id: &str,
    ) -> PersistedCloudInstance {
        let reservation = self
            .state
            .on_demand
            .iter()
            .find(|reservation| reservation.reservation_id == reservation_id);
        let mut parts = profile_key.splitn(4, ':');
        let profile_kind = parts.next().unwrap_or_default().to_owned();
        let profile_name = parts.next().unwrap_or_default().to_owned();
        let region = parts.next().unwrap_or_default().to_owned();
        let zone = parts.next().unwrap_or_default().to_owned();
        PersistedCloudInstance {
            instance_id: instance_id.to_owned(),
            profile_kind,
            profile_name,
            region,
            zone: (!zone.is_empty()).then_some(zone),
            context: reservation
                .map(|reservation| {
                    format!(
                        "run:{}:{}:{}",
                        reservation.run_id, reservation.job_key, reservation.attempt
                    )
                })
                .unwrap_or_default(),
            role: Some("on-demand".to_owned()),
            pool: None,
            mapping: reservation.map(|reservation| reservation.mapping.clone()),
            reservation_id: Some(reservation_id.to_owned()),
            created_at_ms: reservation
                .map(|reservation| reservation.created_at_ms)
                .unwrap_or(0),
            last_used_ms: reservation
                .map(|reservation| reservation.created_at_ms)
                .unwrap_or(0),
        }
    }
}

enum PoolAction {
    Destroy(PoolHost),
    HealthCheck(PoolHost),
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn adopt_address(info: &InstanceInfo) -> Option<String> {
    let public = info
        .public_ip
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned);
    if public.is_some() {
        return public;
    }
    info.private_ip
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn record_from_pool_host(pool_name: &str, host: &PersistedPoolHost) -> PersistedCloudInstance {
    PersistedCloudInstance {
        instance_id: host.instance_id.clone(),
        profile_kind: host.profile_kind.clone(),
        profile_name: host.profile_name.clone(),
        region: host.region.clone().unwrap_or_default(),
        zone: host.zone.clone(),
        context: format!("pool:{pool_name}"),
        role: Some("pool".to_owned()),
        pool: Some(pool_name.to_owned()),
        mapping: None,
        reservation_id: None,
        created_at_ms: host.created_at_ms,
        last_used_ms: host.last_used_ms,
    }
}

mod execution;
mod jobs;
mod ledger;
mod provision;
mod state;

#[cfg(test)]
mod tests;

use execution::*;
use jobs::*;
use ledger::*;
use provision::*;
use state::*;
