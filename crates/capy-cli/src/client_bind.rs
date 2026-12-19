use anyhow::{bail, Context};
use capy_core::{CapyPaths, ModelSpec};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::PathBuf;

#[derive(Debug, Serialize, Deserialize)]
struct SnapshotMeta {
    target_path: String,
    existed: bool,
}

pub fn claude_code_config_path() -> PathBuf {
    let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
    home.join(".claude").join("settings.json")
}

pub fn opencode_config_path() -> PathBuf {
    let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
    home.join(".config").join("opencode").join("opencode.json")
}

fn save_snapshot(paths: &CapyPaths, agent: &str, target: &PathBuf) -> anyhow::Result<()> {
    let snap_dir = paths.snapshot_dir_for_agent(agent);
    std::fs::create_dir_all(&snap_dir)?;
    let meta_path = snap_dir.join("meta.json");
    if meta_path.exists() {
        // Keep the original pre-Capy snapshot intact across repeated binds!
        return Ok(());
    }
    let existed = target.exists();
    if existed {
        let bytes = std::fs::read(target)
            .with_context(|| format!("failed reading original {}", target.display()))?;
        std::fs::write(snap_dir.join("original.json"), bytes)?;
    }
    let meta = SnapshotMeta {
        target_path: target.to_string_lossy().into_owned(),
        existed,
    };
    std::fs::write(meta_path, serde_json::to_vec_pretty(&meta)?)?;
    Ok(())
}

pub fn bind_claude_code(
    paths: &CapyPaths,
    gateway_url: &str,
    local_token: &str,
    model: Option<&str>,
) -> anyhow::Result<PathBuf> {
    bind_claude_code_at(paths, &claude_code_config_path(), gateway_url, local_token, model)
}

pub fn bind_claude_code_at(
    paths: &CapyPaths,
    target: &PathBuf,
    gateway_url: &str,
    local_token: &str,
    model: Option<&str>,
) -> anyhow::Result<PathBuf> {
    save_snapshot(paths, "claude-code", target)?;
    let mut doc: Value = if target.exists() {
        let raw = std::fs::read_to_string(target)?;
        serde_json::from_str(&raw).unwrap_or_else(|_| json!({}))
    } else {
        json!({})
    };
    let obj = doc.as_object_mut().context("settings.json root must be object")?;
    let env = obj
        .entry("env")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .context("settings.json 'env' must be object")?;
    env.insert("ANTHROPIC_BASE_URL".to_owned(), json!(gateway_url));
    env.insert("ANTHROPIC_AUTH_TOKEN".to_owned(), json!(local_token));
    if let Some(m) = model {
        env.insert("ANTHROPIC_MODEL".to_owned(), json!(m));
    }
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(target, serde_json::to_vec_pretty(&doc)?)?;
    Ok(target.clone())
}

pub fn bind_opencode(
    paths: &CapyPaths,
    gateway_url: &str,
    local_token: &str,
    groups: &[String],
    models: &[ModelSpec],
) -> anyhow::Result<PathBuf> {
    bind_opencode_at(
        paths,
        &opencode_config_path(),
        gateway_url,
        local_token,
        groups,
        models,
    )
}

pub fn bind_opencode_at(
    paths: &CapyPaths,
    target: &PathBuf,
    gateway_url: &str,
    local_token: &str,
    groups: &[String],
    models: &[ModelSpec],
) -> anyhow::Result<PathBuf> {
    save_snapshot(paths, "opencode", target)?;
    let mut doc: Value = if target.exists() {
        let raw = std::fs::read_to_string(target)?;
        serde_json::from_str(&raw).unwrap_or_else(|_| json!({}))
    } else {
        json!({})
    };
    let obj = doc.as_object_mut().context("opencode.json root must be object")?;
    let provider_map = obj
        .entry("provider")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .context("opencode.json 'provider' must be object")?;

    for grp in groups {
        let mut model_map = Map::new();
        for m in models.iter().filter(|m| m.enabled && &m.group == grp) {
            model_map.insert(m.id.clone(), json!({"name": m.canonical_id()}));
        }
        provider_map.insert(
            format!("capy-{grp}"),
            json!({
                "npm": "@ai-sdk/openai-compatible",
                "name": format!("Capy ({grp})"),
                "options": {
                    "baseURL": format!("{gateway_url}/v1/g/{grp}"),
                    "apiKey": local_token,
                },
                "models": model_map,
            }),
        );
    }

    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(target, serde_json::to_vec_pretty(&doc)?)?;
    Ok(target.clone())
}

pub fn unbind_client(paths: &CapyPaths, agent: &str) -> anyhow::Result<()> {
    let snap_dir = paths.snapshot_dir_for_agent(agent);
    let meta_path = snap_dir.join("meta.json");
    if !meta_path.exists() {
        bail!("no snapshot found for '{agent}' — client is not currently bound");
    }
    let meta: SnapshotMeta = serde_json::from_slice(&std::fs::read(&meta_path)?)?;
    let target = PathBuf::from(&meta.target_path);
    if meta.existed {
        let original = std::fs::read(snap_dir.join("original.json"))?;
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&target, original)?;
    } else if target.exists() {
        std::fs::remove_file(&target)?;
    }
    std::fs::remove_dir_all(&snap_dir)?;
    Ok(())
}

pub fn client_status(paths: &CapyPaths, agent: &str) -> String {
    let meta_path = paths.snapshot_dir_for_agent(agent).join("meta.json");
    if meta_path.exists() {
        format!("{agent}: bound (snapshot preserved at {})", meta_path.display())
    } else {
        format!("{agent}: unbound")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bind_and_unbind_claude_code_restores_exact_bytes() {
        let tmp = std::env::temp_dir().join(format!("capy-bind-{}", chrono::Utc::now().timestamp_nanos_opt().unwrap()));
        let paths = CapyPaths::from_root(&tmp);
        paths.ensure_dirs().unwrap();
        let target = tmp.join("settings.json");
        let original = r#"{"theme":"dark","env":{"KEEP":"yes"}}"#;
        std::fs::write(&target, original).unwrap();

        bind_claude_code_at(&paths, &target, "http://127.0.0.1:18080", "capy_local_abc", Some("capy/auto")).unwrap();
        let bound = std::fs::read_to_string(&target).unwrap();
        assert!(bound.contains("ANTHROPIC_BASE_URL"));
        assert!(bound.contains("capy_local_abc"));
        assert!(bound.contains("KEEP"));

        unbind_client(&paths, "claude-code").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), original);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn bind_and_unbind_opencode_creates_group_endpoints_and_restores() {
        let tmp = std::env::temp_dir().join(format!(
            "capy-opencode-{}",
            chrono::Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let paths = CapyPaths::from_root(&tmp);
        paths.ensure_dirs().unwrap();
        let target = tmp.join("opencode.json");
        let original = r#"{"$schema":"https://opencode.ai/config.json","provider":{"existing":{}}}"#;
        std::fs::write(&target, original).unwrap();

        bind_opencode_at(
            &paths,
            &target,
            "http://127.0.0.1:18080",
            "capy_local_xyz",
            &["capy".to_owned(), "openai".to_owned()],
            &[],
        )
        .unwrap();
        let bound: Value = serde_json::from_str(&std::fs::read_to_string(&target).unwrap()).unwrap();
        assert_eq!(
            bound["provider"]["capy-openai"]["options"]["baseURL"],
            "http://127.0.0.1:18080/v1/g/openai"
        );
        assert!(bound["provider"]["existing"].is_object());

        unbind_client(&paths, "opencode").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), original);
        let _ = std::fs::remove_dir_all(&tmp);
    }
}
