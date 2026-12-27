//! Durable scheduler-owned cloud pool and on-demand reservation state.
//!
//! `cloud-state.json` records pool membership and on-demand reservations so a
//! restarted scheduler can adopt healthy pool hosts and account for instances
//! whose destruction is still pending. Instance-level cleanup remains in the
//! per-instance ledger so provider failures can be retried independently.

use super::ledger::PersistedCloudInstance;
use act_cloud::ProviderProfile;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) const CLOUD_STATE_FILE: &str = "cloud-state.json";
pub(super) const CLOUD_STATE_VERSION: u32 = 1;
pub(super) const DEFAULT_DESTROY_RETRY_MS: u64 = 5_000;
pub(super) const PROFILE_RETRY_MS: u64 = 30_000;

/// Persisted cloud scheduler state.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(super) struct PersistedCloudState {
    #[serde(default = "default_version")]
    pub(super) version: u32,
    #[serde(default = "default_next_host_id")]
    pub(super) next_host_id: u64,
    #[serde(default)]
    pub(super) active_on_demand: BTreeMap<String, usize>,
    #[serde(default)]
    pub(super) on_demand: Vec<PersistedOnDemand>,
    #[serde(default)]
    pub(super) pools: BTreeMap<String, Vec<PersistedPoolHost>>,
}

impl Default for PersistedCloudState {
    fn default() -> Self {
        Self {
            version: CLOUD_STATE_VERSION,
            next_host_id: 1,
            active_on_demand: BTreeMap::new(),
            on_demand: Vec::new(),
            pools: BTreeMap::new(),
        }
    }
}

fn default_version() -> u32 {
    CLOUD_STATE_VERSION
}

fn default_next_host_id() -> u64 {
    1
}

/// Persisted pool host coordinates and timestamps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PersistedPoolHost {
    pub(super) instance_id: String,
    pub(super) address: String,
    pub(super) profile_kind: String,
    pub(super) profile_name: String,
    #[serde(default)]
    pub(super) region: Option<String>,
    #[serde(default)]
    pub(super) zone: Option<String>,
    #[serde(default)]
    pub(super) created_at_ms: u64,
    #[serde(default)]
    pub(super) last_used_ms: u64,
}

/// Persisted on-demand reservation for one claimed cloud job attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PersistedOnDemand {
    pub(super) reservation_id: String,
    pub(super) profile_key: String,
    pub(super) mapping: String,
    pub(super) run_id: String,
    pub(super) job_key: String,
    pub(super) attempt: u32,
    #[serde(default)]
    pub(super) instance_id: Option<String>,
    #[serde(default)]
    pub(super) created_at_ms: u64,
}

pub(super) fn load_cloud_state(state_dir: &Path) -> Result<Option<PersistedCloudState>, String> {
    let path = state_dir.join(CLOUD_STATE_FILE);
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("read {}: {error}", path.display())),
    };
    let mut state: PersistedCloudState = serde_json::from_str(&text)
        .map_err(|error| format!("parse {}: {error}", path.display()))?;
    if state.version != CLOUD_STATE_VERSION {
        return Err(format!(
            "unsupported cloud state version {} (expected {})",
            state.version, CLOUD_STATE_VERSION
        ));
    }
    for hosts in state.pools.values_mut() {
        hosts.retain(|host| !host.instance_id.trim().is_empty());
    }
    state.pools.retain(|_, hosts| !hosts.is_empty());
    state
        .on_demand
        .retain(|reservation| !reservation.reservation_id.trim().is_empty());
    Ok(Some(state))
}

pub(super) fn save_cloud_state(
    state_dir: &Path,
    state: &PersistedCloudState,
) -> Result<(), String> {
    std::fs::create_dir_all(state_dir).map_err(|error| error.to_string())?;
    let path = state_dir.join(CLOUD_STATE_FILE);
    let temp = path.with_extension("json.tmp");
    let contents = serde_json::to_string_pretty(state).map_err(|error| error.to_string())?;
    if let Err(error) = std::fs::write(&temp, contents)
        .map_err(|error| error.to_string())
        .and_then(|()| std::fs::rename(&temp, &path).map_err(|error| error.to_string()))
    {
        let _ = std::fs::remove_file(&temp);
        return Err(error);
    }
    Ok(())
}

pub(super) fn profile_key(profile: &ProviderProfile) -> String {
    format!(
        "{}:{}:{}:{}",
        profile.kind.as_str(),
        profile.name,
        profile.region,
        profile.zone.as_deref().unwrap_or("")
    )
}

pub(super) fn profile_key_for_record(record: &PersistedCloudInstance) -> String {
    format!(
        "{}:{}:{}:{}",
        record.profile_kind,
        record.profile_name,
        record.region,
        record.zone.as_deref().unwrap_or("")
    )
}

pub(super) fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

pub(super) fn profile_matches_coords(
    profile: &ProviderProfile,
    kind: &str,
    name: &str,
    region: Option<&str>,
    zone: Option<&str>,
) -> bool {
    profile.kind.as_str() == kind
        && profile.name == name
        && profile.region == region.unwrap_or("")
        && profile.zone.as_deref() == zone
}
