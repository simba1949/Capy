use capy_core::{CapyError, CapyResult, ProxyProfile};
use reqwest::{Client, NoProxy, Proxy};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// Multi-proxy-pool HTTP/2 client cache isolated per proxy profile name.
#[derive(Clone)]
pub struct ProxyPool {
    profiles: Arc<RwLock<BTreeMap<String, ProxyProfile>>>,
    clients: Arc<RwLock<HashMap<String, Client>>>,
}

impl ProxyPool {
    pub fn new(profiles: BTreeMap<String, ProxyProfile>) -> Self {
        Self {
            profiles: Arc::new(RwLock::new(profiles)),
            clients: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Replace proxy profiles on hot reload and clear cached clients so new settings take effect.
    pub fn reload(&self, profiles: BTreeMap<String, ProxyProfile>) {
        *self.profiles.write().unwrap() = profiles;
        self.clients.write().unwrap().clear();
    }

    /// Return a pooled `reqwest::Client` for the given proxy profile name (`None` = direct).
    pub fn client_for(&self, profile_name: Option<&str>) -> CapyResult<Client> {
        let key = profile_name.unwrap_or("direct");
        if let Some(existing) = self.clients.read().unwrap().get(key).cloned() {
            return Ok(existing);
        }

        let profile = if key == "direct" {
            None
        } else {
            let guard = self.profiles.read().unwrap();
            let p = guard.get(key).cloned().ok_or_else(|| {
                CapyError::Config(format!("proxy profile '{key}' not found"))
            })?;
            Some(p)
        };

        let mut builder = Client::builder()
            .pool_max_idle_per_host(32)
            .pool_idle_timeout(Duration::from_secs(90))
            .connect_timeout(Duration::from_secs(15))
            .tcp_keepalive(Duration::from_secs(60));

        if let Some(p) = profile {
            let mut proxy = Proxy::all(&p.url)
                .map_err(|e| CapyError::Config(format!("invalid proxy URL '{}': {e}", p.url)))?;
            if let Some(no_proxy) = p.no_proxy.as_deref() {
                proxy = proxy.no_proxy(NoProxy::from_string(no_proxy));
            }
            builder = builder.proxy(proxy);
        } else {
            builder = builder.no_proxy();
        }

        let client = builder
            .build()
            .map_err(|e| CapyError::Internal(format!("HTTP client build failed: {e}")))?;

        self.clients
            .write()
            .unwrap()
            .insert(key.to_owned(), client.clone());
        Ok(client)
    }

    pub fn active_profile_names(&self) -> Vec<String> {
        self.profiles.read().unwrap().keys().cloned().collect()
    }
}
