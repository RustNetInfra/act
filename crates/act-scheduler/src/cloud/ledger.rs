//! Persistent ledger of provisioned cloud instances for restart cleanup.

use super::*;

const CLOUD_INSTANCE_DIR: &str = "cloud-instances";

/// One provisioned cloud instance recorded on disk until it is destroyed.
///
/// The ledger lets a restarted scheduler destroy instances that were still
/// live when the previous process stopped, instead of leaking billable cloud
/// resources. Only non-secret provider coordinates are stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct PersistedCloudInstance {
    pub(super) instance_id: String,
    pub(super) profile_kind: String,
    pub(super) profile_name: String,
    pub(super) region: String,
    pub(super) zone: Option<String>,
    pub(super) context: String,
    #[serde(default)]
    pub(super) role: Option<String>,
    #[serde(default)]
    pub(super) pool: Option<String>,
    #[serde(default)]
    pub(super) mapping: Option<String>,
    #[serde(default)]
    pub(super) reservation_id: Option<String>,
    #[serde(default)]
    pub(super) created_at_ms: u64,
    #[serde(default)]
    pub(super) last_used_ms: u64,
}

pub(super) fn cloud_instance_file(state_dir: &Path, instance_id: &str) -> PathBuf {
    let safe: String = instance_id
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .collect();
    state_dir
        .join(CLOUD_INSTANCE_DIR)
        .join(format!("{safe}.json"))
}

pub(super) fn record_cloud_instance_fields(
    state_dir: &Path,
    record: &PersistedCloudInstance,
) -> Result<(), String> {
    write_cloud_record(state_dir, record)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn cloud_record(
    profile: &ProviderProfile,
    instance_id: &str,
    context: &str,
    role: &str,
    pool: Option<&str>,
    mapping: Option<&str>,
    reservation_id: Option<&str>,
    created_at_ms: u64,
) -> PersistedCloudInstance {
    PersistedCloudInstance {
        instance_id: instance_id.to_owned(),
        profile_kind: profile.kind.as_str().to_owned(),
        profile_name: profile.name.clone(),
        region: profile.region.clone(),
        zone: profile.zone.clone(),
        context: context.to_owned(),
        role: Some(role.to_owned()),
        pool: pool.map(str::to_owned),
        mapping: mapping.map(str::to_owned),
        reservation_id: reservation_id.map(str::to_owned),
        created_at_ms,
        last_used_ms: created_at_ms,
    }
}

pub(super) fn write_cloud_record(
    state_dir: &Path,
    record: &PersistedCloudInstance,
) -> Result<(), String> {
    let dir = state_dir.join(CLOUD_INSTANCE_DIR);
    std::fs::create_dir_all(&dir).map_err(|error| error.to_string())?;
    let path = cloud_instance_file(state_dir, &record.instance_id);
    let temp = path.with_extension("json.tmp");
    let contents = serde_json::to_string_pretty(record).map_err(|error| error.to_string())?;
    if let Err(error) = std::fs::write(&temp, contents)
        .map_err(|error| error.to_string())
        .and_then(|()| std::fs::rename(&temp, &path).map_err(|error| error.to_string()))
    {
        let _ = std::fs::remove_file(&temp);
        return Err(error);
    }
    Ok(())
}

pub(super) fn remove_cloud_instance(state_dir: &Path, instance_id: &str) {
    let path = cloud_instance_file(state_dir, instance_id);
    if let Err(error) = std::fs::remove_file(&path)
        && error.kind() != std::io::ErrorKind::NotFound
    {
        eprintln!("warning: failed to remove cloud instance record {instance_id}: {error}");
    }
}

pub(super) fn load_cloud_instances(state_dir: &Path) -> Vec<PersistedCloudInstance> {
    let dir = state_dir.join(CLOUD_INSTANCE_DIR);
    let entries = match std::fs::read_dir(&dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(error) => {
            eprintln!("warning: failed to read cloud instance ledger: {error}");
            return Vec::new();
        }
    };
    let mut records = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        match std::fs::read_to_string(&path)
            .ok()
            .and_then(|text| serde_json::from_str::<PersistedCloudInstance>(&text).ok())
        {
            Some(record) => records.push(record),
            None => eprintln!(
                "warning: ignoring unreadable cloud instance record {}",
                path.display()
            ),
        }
    }
    records
}

pub(super) fn matching_profile<'a>(
    config: &'a RunnerConfig,
    record: &PersistedCloudInstance,
) -> Option<&'a ProviderProfile> {
    let matches = |profile: &ProviderProfile| {
        profile.kind.as_str() == record.profile_kind
            && profile.name == record.profile_name
            && profile.region == record.region
            && profile.zone == record.zone
    };
    config
        .providers
        .values()
        .find(|profile| matches(profile))
        .or_else(|| {
            config
                .pools
                .values()
                .map(|pool| &pool.profile)
                .find(|profile| matches(profile))
        })
        .or_else(|| {
            config
                .runs_on
                .values()
                .map(|target| &target.profile)
                .find(|profile| matches(profile))
        })
}
