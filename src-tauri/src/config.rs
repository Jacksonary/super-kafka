use crate::types::{AppConfig, ClusterConfig};
use std::fs;
use std::path::PathBuf;

const APP_DIR: &str = "super-kafka";
const CLUSTERS_FILE: &str = "clusters.yaml";
const APP_CONFIG_FILE: &str = "app.yaml";

pub(crate) fn config_dir() -> Result<PathBuf, String> {
    let base = dirs::config_dir()
        .ok_or_else(|| "[CONFIG] cannot resolve user config directory".to_string())?;
    let dir = base.join(APP_DIR);
    if !dir.exists() {
        fs::create_dir_all(&dir)
            .map_err(|e| format!("[CONFIG] failed to create config dir: {e}"))?;
    }
    Ok(dir)
}

fn clusters_path() -> Result<PathBuf, String> {
    Ok(config_dir()?.join(CLUSTERS_FILE))
}

fn app_config_path() -> Result<PathBuf, String> {
    Ok(config_dir()?.join(APP_CONFIG_FILE))
}

pub fn load_clusters() -> Result<Vec<ClusterConfig>, String> {
    let path = clusters_path()?;
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = fs::read_to_string(&path)
        .map_err(|e| format!("[CONFIG] failed to read {}: {e}", path.display()))?;
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    serde_yaml::from_str::<Vec<ClusterConfig>>(&raw)
        .map_err(|e| format!("[CONFIG] failed to parse clusters.yaml: {e}"))
}

pub fn save_clusters(configs: &[ClusterConfig]) -> Result<(), String> {
    let path = clusters_path()?;
    let raw = serde_yaml::to_string(configs)
        .map_err(|e| format!("[CONFIG] failed to serialize clusters: {e}"))?;
    let tmp = path.with_extension("yaml.tmp");
    fs::write(&tmp, &raw)
        .map_err(|e| format!("[CONFIG] failed to write tmp {}: {e}", tmp.display()))?;
    fs::rename(&tmp, &path)
        .map_err(|e| format!("[CONFIG] failed to rename tmp -> clusters.yaml: {e}"))?;
    Ok(())
}

pub fn load_app_config() -> Result<AppConfig, String> {
    let path = app_config_path()?;
    if !path.exists() {
        return Ok(AppConfig::default());
    }
    let raw = fs::read_to_string(&path)
        .map_err(|e| format!("[CONFIG] failed to read {}: {e}", path.display()))?;
    if raw.trim().is_empty() {
        return Ok(AppConfig::default());
    }
    serde_yaml::from_str::<AppConfig>(&raw)
        .map_err(|e| format!("[CONFIG] failed to parse app.yaml: {e}"))
}

pub fn save_app_config(config: &AppConfig) -> Result<(), String> {
    let path = app_config_path()?;
    let raw = serde_yaml::to_string(config)
        .map_err(|e| format!("[CONFIG] failed to serialize app config: {e}"))?;
    let tmp = path.with_extension("yaml.tmp");
    fs::write(&tmp, &raw)
        .map_err(|e| format!("[CONFIG] failed to write tmp {}: {e}", tmp.display()))?;
    fs::rename(&tmp, &path)
        .map_err(|e| format!("[CONFIG] failed to rename tmp -> app.yaml: {e}"))?;
    Ok(())
}

pub fn save_sasl_password(cluster_id: &str, password: &str) -> Result<(), String> {
    crate::secrets::save_sasl_password(cluster_id, password)
}

pub fn load_sasl_password(cluster_id: &str) -> Result<Option<String>, String> {
    crate::secrets::load_sasl_password(cluster_id)
}

pub fn delete_sasl_password(cluster_id: &str) -> Result<(), String> {
    crate::secrets::delete_sasl_password(cluster_id)
}
