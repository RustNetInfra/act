//! Unit tests for cloud ledger persistence, adoption, and cleanup.

use super::*;
use crate::api::SchedulerSettings;
use act_cloud::{CloudError, ProviderKind};
use std::sync::atomic::{AtomicUsize, Ordering};

fn record(instance_id: &str) -> PersistedCloudInstance {
    PersistedCloudInstance {
        instance_id: instance_id.to_owned(),
        profile_kind: "aws".to_owned(),
        profile_name: "default".to_owned(),
        region: "us-east-1".to_owned(),
        zone: None,
        context: "pool".to_owned(),
        role: None,
        pool: None,
        mapping: None,
        reservation_id: None,
        created_at_ms: 0,
        last_used_ms: 0,
    }
}

struct MockProvider {
    kind: ProviderKind,
    instances: std::sync::Mutex<HashMap<String, InstanceInfo>>,
    next_id: AtomicUsize,
    provision_calls: AtomicUsize,
    destroy_calls: AtomicUsize,
    describe_error: std::sync::Mutex<Option<String>>,
    destroy_error: std::sync::Mutex<Option<String>>,
    provision_error: std::sync::Mutex<Option<String>>,
}

impl MockProvider {
    fn new(kind: ProviderKind) -> Self {
        Self {
            kind,
            instances: std::sync::Mutex::new(HashMap::new()),
            next_id: AtomicUsize::new(1),
            provision_calls: AtomicUsize::new(0),
            destroy_calls: AtomicUsize::new(0),
            describe_error: std::sync::Mutex::new(None),
            destroy_error: std::sync::Mutex::new(None),
            provision_error: std::sync::Mutex::new(None),
        }
    }

    fn add_instance(&self, id: &str, state: InstanceState, public_ip: Option<&str>) {
        self.instances.lock().expect("instances").insert(
            id.to_owned(),
            InstanceInfo {
                id: id.to_owned(),
                name: id.to_owned(),
                public_ip: public_ip.map(str::to_owned),
                private_ip: None,
                state,
            },
        );
    }

    fn has_instance(&self, id: &str) -> bool {
        self.instances.lock().expect("instances").contains_key(id)
    }

    fn provision_calls(&self) -> usize {
        self.provision_calls.load(Ordering::SeqCst)
    }

    fn destroy_calls(&self) -> usize {
        self.destroy_calls.load(Ordering::SeqCst)
    }

    fn set_destroy_error(&self, error: Option<&str>) {
        *self.destroy_error.lock().expect("destroy error") = error.map(str::to_owned);
    }

    fn set_provision_error(&self, error: Option<&str>) {
        *self.provision_error.lock().expect("provision error") = error.map(str::to_owned);
    }
}

#[async_trait::async_trait]
impl CloudProvider for MockProvider {
    fn kind(&self) -> ProviderKind {
        self.kind
    }

    async fn provision(
        &self,
        _profile: &ProviderProfile,
        context: &ProvisionContext,
    ) -> Result<InstanceInfo, CloudError> {
        self.provision_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self
            .provision_error
            .lock()
            .expect("provision error")
            .clone()
        {
            return Err(CloudError::Provider(error));
        }
        let suffix = self.next_id.fetch_add(1, Ordering::SeqCst);
        let id = format!("mock-{suffix}");
        let info = InstanceInfo {
            id: id.clone(),
            name: context.instance_name.clone(),
            public_ip: Some(format!("10.0.0.{suffix}")),
            private_ip: None,
            state: InstanceState::Running,
        };
        self.instances
            .lock()
            .expect("instances")
            .insert(id, info.clone());
        Ok(info)
    }

    async fn describe(
        &self,
        _profile: &ProviderProfile,
        instance_id: &str,
    ) -> Result<InstanceInfo, CloudError> {
        if let Some(error) = self.describe_error.lock().expect("describe error").clone() {
            return Err(CloudError::Provider(error));
        }
        self.instances
            .lock()
            .expect("instances")
            .get(instance_id)
            .cloned()
            .ok_or_else(|| CloudError::Provider(format!("instance {instance_id} not found")))
    }

    async fn destroy(
        &self,
        _profile: &ProviderProfile,
        instance_id: &str,
    ) -> Result<(), CloudError> {
        self.destroy_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self.destroy_error.lock().expect("destroy error").clone() {
            return Err(CloudError::Provider(error));
        }
        self.instances
            .lock()
            .expect("instances")
            .remove(instance_id);
        Ok(())
    }
}

const TEST_CONFIG: &str = r#"
version: 1
providers:
  aliyun-cn:
    kind: aliyun
    region: cn-hangzhou
    image: ubuntu_22_04
    instance_type: ecs.g6.large
    vswitch_id: vsw-1
    security_group_id: sg-1
    limits:
      max_concurrent: 1
    ssh:
      user: root
      public_key: "ssh-ed25519 AAAA test"
pools:
  linux-pool:
    provider: aliyun-cn
    instance_type: ecs.g6.2xlarge
    min_size: 1
    max_size: 2
    idle_timeout: 10m
    health_check_interval: 15s
runs-on:
  ondemand:
    extends: aliyun-cn
    instance_type: ecs.g6.xlarge
"#;

struct TestContext {
    dir: tempfile::TempDir,
    app: Arc<AppState>,
    config: Arc<RunnerConfig>,
    mock: Arc<MockProvider>,
    shutdown: CancellationToken,
}

impl TestContext {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = Arc::new(RunnerConfig::parse(TEST_CONFIG).expect("parse config"));
        let mock = Arc::new(MockProvider::new(ProviderKind::Aliyun));
        let settings = SchedulerSettings {
            enrollment_token: "enroll".to_owned(),
            lease_ttl_ms: 1000,
            lease_renew_ms: 250,
            heartbeat_interval_ms: 500,
            poll_timeout_ms: 50,
            max_attempts: 2,
            state_dir: Some(dir.path().to_owned()),
        };
        let app = Arc::new(AppState {
            settings,
            state: std::sync::Mutex::new(SchedulerState::new("test".to_owned())),
            notify: tokio::sync::Notify::new(),
            logs_dir: dir.path().join("logs"),
            runtime_access: None,
            runner_config: Some(config.clone()),
        });
        Self {
            dir,
            app,
            config,
            mock,
            shutdown: CancellationToken::new(),
        }
    }

    fn state_dir(&self) -> &Path {
        self.dir.path()
    }

    async fn cloud_loop(&self) -> CloudLoop {
        let cloud = CloudLoop::new(self.app.clone(), self.config.clone(), self.shutdown.clone());
        let mut profiles: Vec<ProviderProfile> = self.config.providers.values().cloned().collect();
        profiles.extend(self.config.pools.values().map(|pool| pool.profile.clone()));
        profiles.extend(
            self.config
                .runs_on
                .values()
                .map(|target| target.profile.clone()),
        );
        let mut cache = cloud.cache.lock().await;
        for profile in profiles {
            cache.insert(
                format!("{}:{}", profile.kind.as_str(), profile.name),
                self.mock.clone(),
            );
        }
        drop(cache);
        cloud
    }
}

#[test]
fn instance_ledger_round_trips_and_removes_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let first = record("i-123/abc");
    let second = record("i-456");
    write_cloud_record(dir.path(), &first).expect("write first");
    write_cloud_record(dir.path(), &second).expect("write second");
    let mut loaded = load_cloud_instances(dir.path());
    loaded.sort_by(|a, b| a.instance_id.cmp(&b.instance_id));
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].instance_id, "i-123/abc");
    assert_eq!(loaded[1].instance_id, "i-456");
    remove_cloud_instance(dir.path(), &first.instance_id);
    let loaded = load_cloud_instances(dir.path());
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].instance_id, "i-456");
    assert!(!cloud_instance_file(dir.path(), "i-123/abc").exists());
}

#[test]
fn empty_ledger_returns_no_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert!(load_cloud_instances(dir.path()).is_empty());
}

#[tokio::test]
async fn adopts_running_pool_host_and_preserves_it_on_shutdown() {
    let ctx = TestContext::new();
    let profile = ctx.config.pools["linux-pool"].profile.clone();
    let instance_id = "pool-1";
    ctx.mock
        .add_instance(instance_id, InstanceState::Running, Some("10.0.0.9"));
    let mut state = PersistedCloudState {
        next_host_id: 7,
        ..PersistedCloudState::default()
    };
    state.pools.insert(
        "linux-pool".to_owned(),
        vec![PersistedPoolHost {
            instance_id: instance_id.to_owned(),
            address: String::new(),
            profile_kind: profile.kind.as_str().to_owned(),
            profile_name: profile.name.clone(),
            region: Some(profile.region.clone()),
            zone: profile.zone.clone(),
            created_at_ms: 1000,
            last_used_ms: 2000,
        }],
    );
    save_cloud_state(ctx.state_dir(), &state).expect("save state");
    let ledger = cloud_record(
        &profile,
        instance_id,
        "pool:linux-pool",
        "pool",
        Some("linux-pool"),
        None,
        None,
        1000,
    );
    record_cloud_instance_fields(ctx.state_dir(), &ledger).expect("record ledger");

    let mut cloud = ctx.cloud_loop().await;
    cloud.load_and_reconcile().await;
    assert_eq!(ctx.mock.provision_calls(), 0);
    assert_eq!(ctx.mock.destroy_calls(), 0);
    let hosts = cloud.pools.get("linux-pool").expect("pool hosts");
    assert_eq!(hosts.len(), 1);
    assert_eq!(hosts[0].instance_id, instance_id);
    assert_eq!(hosts[0].address, "10.0.0.9");
    assert_eq!(hosts[0].state, PoolHostState::Ready);
    assert!(cloud_instance_file(ctx.state_dir(), instance_id).exists());

    cloud.shutdown_cleanup().await;
    assert!(ctx.mock.has_instance(instance_id));
    assert_eq!(ctx.mock.destroy_calls(), 0);
    assert!(cloud_instance_file(ctx.state_dir(), instance_id).exists());
    let loaded = load_cloud_state(ctx.state_dir())
        .expect("load state")
        .expect("state present");
    assert_eq!(loaded.pools["linux-pool"].len(), 1);
    assert_eq!(loaded.pools["linux-pool"][0].address, "10.0.0.9");
    assert_eq!(loaded.next_host_id, 7);
}

#[tokio::test]
async fn stale_pool_host_is_destroyed_and_removed() {
    let ctx = TestContext::new();
    let profile = ctx.config.pools["linux-pool"].profile.clone();
    let instance_id = "pool-stale";
    ctx.mock
        .add_instance(instance_id, InstanceState::Stopped, Some("10.0.0.3"));
    let mut state = PersistedCloudState {
        next_host_id: 4,
        ..PersistedCloudState::default()
    };
    state.pools.insert(
        "linux-pool".to_owned(),
        vec![PersistedPoolHost {
            instance_id: instance_id.to_owned(),
            address: "10.0.0.3".to_owned(),
            profile_kind: profile.kind.as_str().to_owned(),
            profile_name: profile.name.clone(),
            region: Some(profile.region.clone()),
            zone: profile.zone.clone(),
            created_at_ms: 1000,
            last_used_ms: 2000,
        }],
    );
    save_cloud_state(ctx.state_dir(), &state).expect("save state");
    let ledger = cloud_record(
        &profile,
        instance_id,
        "pool:linux-pool",
        "pool",
        Some("linux-pool"),
        None,
        None,
        1000,
    );
    record_cloud_instance_fields(ctx.state_dir(), &ledger).expect("record ledger");

    let mut cloud = ctx.cloud_loop().await;
    cloud.load_and_reconcile().await;
    assert!(cloud.pools.get("linux-pool").is_none_or(Vec::is_empty));
    assert_eq!(cloud.pending_destroy.len(), 1);
    let loaded = load_cloud_state(ctx.state_dir())
        .expect("load state")
        .expect("state present");
    assert!(loaded.pools.is_empty());

    cloud.retry_pending_destroy().await;
    assert_eq!(ctx.mock.destroy_calls(), 1);
    assert!(!ctx.mock.has_instance(instance_id));
    assert!(!cloud_instance_file(ctx.state_dir(), instance_id).exists());
    assert!(cloud.pending_destroy.is_empty());
}

#[tokio::test]
async fn on_demand_destroy_failure_keeps_reservation_and_blocks_dispatch() {
    let ctx = TestContext::new();
    let target = ctx
        .config
        .resolve_labels(&["ondemand".to_owned()])
        .expect("resolve label")
        .expect("target");
    let profile = target.profile.clone();
    let key = profile_key(&profile);
    let workflow = act_protocol::WorkflowFile {
        path: "cloud.yml".to_owned(),
        content: "name: cloud\non: push\njobs:\n  build:\n    runs-on: ondemand\n    steps:\n      - run: echo hi\n"
            .to_owned(),
    };
    let run_id = {
        let mut state = ctx.app.state.lock().expect("state");
        let (run_id, _) = state
            .submit_run_with_config(
                "push".to_owned(),
                "{}".to_owned(),
                vec![workflow],
                act_protocol::RunOptions::default(),
                Some(&ctx.config),
            )
            .expect("submit");
        run_id
    };
    let mut persisted = PersistedCloudState {
        next_host_id: 2,
        ..PersistedCloudState::default()
    };
    persisted.active_on_demand.insert(key.clone(), 1);
    persisted.on_demand.push(PersistedOnDemand {
        reservation_id: "res-1".to_owned(),
        profile_key: key.clone(),
        mapping: "ondemand".to_owned(),
        run_id: run_id.clone(),
        job_key: "job-1".to_owned(),
        attempt: 1,
        instance_id: Some("od-1".to_owned()),
        created_at_ms: 1000,
    });
    save_cloud_state(ctx.state_dir(), &persisted).expect("save state");
    let ledger = cloud_record(
        &profile,
        "od-1",
        "run:test:job-1:1",
        "on-demand",
        None,
        Some("ondemand"),
        Some("res-1"),
        1000,
    );
    record_cloud_instance_fields(ctx.state_dir(), &ledger).expect("record ledger");
    ctx.mock.set_destroy_error(Some("destroy failed"));

    let mut cloud = ctx.cloud_loop().await;
    cloud.load_and_reconcile().await;
    assert_eq!(cloud.active_on_demand.get(&key), Some(&1));
    assert_eq!(cloud.pending_destroy.len(), 1);

    cloud.dispatch_jobs().await;
    let pending_state = {
        let state = ctx.app.state.lock().expect("state");
        state.runs[&run_id].jobs[0].state
    };
    assert_eq!(pending_state, JobState::Pending);

    cloud.retry_pending_destroy().await;
    assert_eq!(ctx.mock.destroy_calls(), 1);
    assert_eq!(cloud.active_on_demand.get(&key), Some(&1));
    assert_eq!(cloud.pending_destroy.len(), 1);
    assert_eq!(cloud.state.on_demand.len(), 1);
    assert!(cloud_instance_file(ctx.state_dir(), "od-1").exists());

    ctx.mock.set_destroy_error(None);
    cloud.pending_destroy[0].retry_at_ms = 0;
    cloud.retry_pending_destroy().await;
    assert_eq!(ctx.mock.destroy_calls(), 2);
    assert!(!cloud.active_on_demand.contains_key(&key));
    assert!(cloud.state.on_demand.is_empty());
    assert!(cloud.pending_destroy.is_empty());
    assert!(!cloud_instance_file(ctx.state_dir(), "od-1").exists());

    ctx.mock.set_provision_error(Some("simulated"));
    cloud.dispatch_jobs().await;
    let dispatched_state = {
        let state = ctx.app.state.lock().expect("state");
        state.runs[&run_id].jobs[0].state
    };
    assert_ne!(dispatched_state, JobState::Pending);
    if let Ok(Some(joined)) =
        tokio::time::timeout(Duration::from_secs(2), cloud.tasks.join_next()).await
        && let Ok(event) = joined
    {
        cloud.handle_event(event).await;
    }
    assert!(cloud.active_on_demand.is_empty());
}

#[tokio::test]
async fn legacy_ledger_record_is_destroyed_on_startup() {
    let ctx = TestContext::new();
    let profile = ctx.config.providers["aliyun-cn"].clone();
    ctx.mock
        .add_instance("legacy-1", InstanceState::Running, Some("10.0.0.4"));
    let mut legacy = cloud_record(&profile, "legacy-1", "pool", "pool", None, None, None, 0);
    legacy.role = None;
    record_cloud_instance_fields(ctx.state_dir(), &legacy).expect("record legacy");

    let mut cloud = ctx.cloud_loop().await;
    cloud.load_and_reconcile().await;
    assert_eq!(cloud.pending_destroy.len(), 1);
    cloud.retry_pending_destroy().await;
    assert_eq!(ctx.mock.destroy_calls(), 1);
    assert!(!ctx.mock.has_instance("legacy-1"));
    assert!(!cloud_instance_file(ctx.state_dir(), "legacy-1").exists());
}
