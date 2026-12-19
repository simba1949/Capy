#[cfg(windows)]
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

/// Canonical `~/.capy/` directory layout (strictly 5 root subdirectories).
#[derive(Debug, Clone)]
pub struct CapyPaths {
    pub root: PathBuf,
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub plugins_dir: PathBuf,
    pub logs_dir: PathBuf,
    pub run_dir: PathBuf,
}

impl CapyPaths {
    pub fn resolve() -> Self {
        if let Ok(custom) = std::env::var("CAPY_HOME") {
            let trimmed = custom.trim();
            if !trimmed.is_empty() {
                return Self::from_root(PathBuf::from(trimmed));
            }
        }
        let home = dirs::home_dir().unwrap_or_else(|| PathBuf::from("."));
        Self::from_root(home.join(".capy"))
    }

    pub fn from_root(root: impl Into<PathBuf>) -> Self {
        let root = root.into();
        let config_dir = root.join("config");
        let data_dir = root.join("data");
        let plugins_dir = root.join("plugins");
        let logs_dir = root.join("logs");
        let run_dir = root.join("run");
        Self {
            root,
            config_dir,
            data_dir,
            plugins_dir,
            logs_dir,
            run_dir,
        }
    }

    /// Create the 5 root subdirectories and expected nested directories.
    pub fn ensure_dirs(&self) -> std::io::Result<()> {
        for dir in [
            &self.config_dir,
            &self.config_dir.join("providers.d"),
            &self.config_dir.join("agents.d"),
            &self.data_dir,
            &self.data_dir.join("certs"),
            &self.data_dir.join("snapshots"),
            &self.plugins_dir,
            &self.logs_dir,
            &self.run_dir,
        ] {
            std::fs::create_dir_all(dir)?;
        }
        Ok(())
    }

    pub fn capy_toml(&self) -> PathBuf {
        self.config_dir.join("capy.toml")
    }

    pub fn proxies_toml(&self) -> PathBuf {
        self.config_dir.join("proxies.toml")
    }

    pub fn routes_toml(&self) -> PathBuf {
        self.config_dir.join("routes.toml")
    }

    pub fn providers_dir(&self) -> PathBuf {
        self.config_dir.join("providers.d")
    }

    pub fn agents_dir(&self) -> PathBuf {
        self.config_dir.join("agents.d")
    }

    pub fn local_override_toml(&self) -> PathBuf {
        self.config_dir.join("local.override.toml")
    }

    pub fn ledger_db(&self) -> PathBuf {
        self.data_dir.join("ledger.db")
    }

    pub fn discovery_json(&self) -> PathBuf {
        self.data_dir.join("discovery.json")
    }

    pub fn snapshots_dir(&self) -> PathBuf {
        self.data_dir.join("snapshots")
    }

    pub fn pid_file(&self) -> PathBuf {
        self.run_dir.join("capyd.pid")
    }

    pub fn ipc_meta_file(&self) -> PathBuf {
        self.run_dir.join("capyd.ipc")
    }

    /// Return platform-native IPC endpoint:
    /// - Windows: Named Pipe scoped by hash of `root`
    /// - Unix: Unix Domain Socket under `run/capyd.sock`
    pub fn default_ipc_endpoint(&self) -> String {
        #[cfg(windows)]
        {
            let mut hasher = Sha256::new();
            hasher.update(self.root.to_string_lossy().to_lowercase().as_bytes());
            let hash = hex::encode(hasher.finalize());
            format!(r"\\.\pipe\capy-{}", &hash[..16])
        }
        #[cfg(not(windows))]
        {
            self.run_dir.join("capyd.sock").to_string_lossy().into_owned()
        }
    }

    pub fn snapshot_dir_for_agent(&self, agent: &str) -> PathBuf {
        self.snapshots_dir().join(agent)
    }

    pub fn is_ignored_fragment(path: &Path) -> bool {
        path.file_name()
            .and_then(|n| n.to_str())
            .map(|name| name.starts_with('.') || name.starts_with('_'))
            .unwrap_or(true)
    }
}
