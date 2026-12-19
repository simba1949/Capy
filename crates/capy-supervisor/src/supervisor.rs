use crate::orphan::AntiOrphanGuard;
use capy_core::{
    AgentCapabilities, AgentEvent, AgentPluginNotification, AgentSessionCreateRequest,
    AgentSessionResumeRequest, AgentTurnRequest, BridgeStartRequest, BridgeStartResult, CapyError,
    CapyResult, JsonRpcRequest, JsonRpcResponse, PermissionDecision, PingResult,
    PlanTransportRequest, PluginKind, PluginManifest, ProxyProfile, RouterRankRequest,
    RouterRankResult, TransformRequestInput, TransformRequestResult, TransportPlan,
};
use capy_kernel::{EventBus, KernelEvent, Registry};
use chrono::Utc;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot, Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginHealthState {
    Starting,
    Healthy,
    Degraded,
    Restarting,
    Quarantined,
    Stopped,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginStatusSnapshot {
    pub id: String,
    pub name: String,
    pub version: String,
    pub state: PluginHealthState,
    pub pid: Option<u32>,
    pub consecutive_timeouts: u32,
    pub crashes_in_window: usize,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SupervisorConfig {
    pub ping_interval: Duration,
    pub ping_timeout: Duration,
    pub max_timeouts: u32,
    pub quarantine_crashes: u32,
    pub quarantine_window: Duration,
}

impl Default for SupervisorConfig {
    fn default() -> Self {
        Self {
            ping_interval: Duration::from_secs(10),
            ping_timeout: Duration::from_millis(2000),
            max_timeouts: 3,
            quarantine_crashes: 5,
            quarantine_window: Duration::from_secs(300),
        }
    }
}

struct RpcClient {
    stdin_tx: mpsc::Sender<String>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<CapyResult<Value>>>>>,
    next_id: AtomicU64,
    alive: Arc<AtomicBool>,
    child: Arc<Mutex<Child>>,
    pid: Option<u32>,
}

impl RpcClient {
    async fn call(&self, method: &str, params: Value, timeout: Duration) -> CapyResult<Value> {
        if !self.alive.load(Ordering::Acquire) {
            return Err(CapyError::Internal("plugin process not alive".to_owned()));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let req = JsonRpcRequest::new(Value::from(id), method, params);
        let mut line = serde_json::to_string(&req)
            .map_err(|e| CapyError::Protocol(format!("serialize RPC request failed: {e}")))?;
        line.push('\n');

        let (tx, rx) = oneshot::channel();
        {
            self.pending.lock().await.insert(id, tx);
        }
        if self.stdin_tx.send(line).await.is_err() {
            self.pending.lock().await.remove(&id);
            return Err(CapyError::Internal("plugin stdin closed".to_owned()));
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(CapyError::Internal("plugin response channel dropped".to_owned())),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(CapyError::Internal(format!("RPC '{method}' timed out")))
            }
        }
    }

    async fn kill(&self, guard: &AntiOrphanGuard) {
        self.alive.store(false, Ordering::Release);
        if let Some(pid) = self.pid {
            guard.terminate_group(pid);
        }
        let mut child = self.child.lock().await;
        let _ = child.kill().await;
        let _ = child.wait().await;
        let mut pending = self.pending.lock().await;
        for (_, tx) in pending.drain() {
            let _ = tx.send(Err(CapyError::Internal("plugin killed".to_owned())));
        }
    }
}

struct ManagedPlugin {
    manifest: PluginManifest,
    plugin_dir: PathBuf,
    proxy: Option<ProxyProfile>,
    state: RwLock<PluginHealthState>,
    last_error: RwLock<Option<String>>,
    consecutive_timeouts: AtomicU32,
    crash_times: RwLock<VecDeque<Instant>>,
    client: RwLock<Option<Arc<RpcClient>>>,
    shutdown: AtomicBool,
}

impl ManagedPlugin {
    fn snapshot(&self) -> PluginStatusSnapshot {
        let pid = self.client.read().unwrap().as_ref().and_then(|c| c.pid);
        PluginStatusSnapshot {
            id: self.manifest.id.clone(),
            name: self.manifest.name.clone(),
            version: self.manifest.version.clone(),
            state: *self.state.read().unwrap(),
            pid,
            consecutive_timeouts: self.consecutive_timeouts.load(Ordering::Relaxed),
            crashes_in_window: self.crash_times.read().unwrap().len(),
            last_error: self.last_error.read().unwrap().clone(),
        }
    }
}

#[derive(Clone)]
pub struct PluginSupervisor {
    config: SupervisorConfig,
    guard: Arc<AntiOrphanGuard>,
    registry: Registry,
    event_bus: EventBus,
    agent_events_tx: tokio::sync::broadcast::Sender<AgentPluginNotification>,
    bridges: Arc<RwLock<HashMap<(String, String), (BridgeStartResult, String)>>>,
    plugins: Arc<RwLock<HashMap<String, Arc<ManagedPlugin>>>>,
}

impl PluginSupervisor {
    pub fn new(
        config: SupervisorConfig,
        registry: Registry,
        event_bus: EventBus,
    ) -> CapyResult<Self> {
        let guard = AntiOrphanGuard::new()
            .map_err(|e| CapyError::Internal(format!("anti-orphan init failed: {e}")))?;
        let (agent_events_tx, _) = tokio::sync::broadcast::channel(512);
        Ok(Self {
            config,
            guard: Arc::new(guard),
            registry,
            event_bus,
            agent_events_tx,
            bridges: Arc::new(RwLock::new(HashMap::new())),
            plugins: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    pub fn subscribe_agent_events(
        &self,
    ) -> tokio::sync::broadcast::Receiver<AgentPluginNotification> {
        self.agent_events_tx.subscribe()
    }

    /// Discover all `~/.capy/plugins/*/plugin.toml` manifests and start them.
    pub async fn discover_and_start(
        &self,
        plugins_dir: &Path,
        default_proxy: Option<&ProxyProfile>,
    ) -> CapyResult<usize> {
        if !plugins_dir.exists() {
            return Ok(0);
        }
        let mut started = 0usize;
        for entry in std::fs::read_dir(plugins_dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let manifest_path = path.join("plugin.toml");
            if !manifest_path.exists() {
                continue;
            }
            match load_manifest(&manifest_path) {
                Ok(manifest) => {
                    if let Err(e) = self.register_and_start(manifest, path, default_proxy.cloned()).await {
                        tracing::error!("failed to start plugin at {}: {e}", manifest_path.display());
                    } else {
                        started += 1;
                    }
                }
                Err(e) => {
                    tracing::error!("invalid plugin manifest {}: {e}", manifest_path.display());
                }
            }
        }
        Ok(started)
    }

    pub async fn register_and_start(
        &self,
        manifest: PluginManifest,
        plugin_dir: PathBuf,
        proxy: Option<ProxyProfile>,
    ) -> CapyResult<()> {
        let id = manifest.id.clone();
        let managed = Arc::new(ManagedPlugin {
            manifest,
            plugin_dir,
            proxy,
            state: RwLock::new(PluginHealthState::Starting),
            last_error: RwLock::new(None),
            consecutive_timeouts: AtomicU32::new(0),
            crash_times: RwLock::new(VecDeque::new()),
            client: RwLock::new(None),
            shutdown: AtomicBool::new(false),
        });

        self.plugins.write().unwrap().insert(id.clone(), managed.clone());
        let client = self.spawn_plugin_process(&managed).await?;
        *managed.client.write().unwrap() = Some(client);
        *managed.state.write().unwrap() = PluginHealthState::Healthy;
        self.registry.restore_plugin(&id);
        self.event_bus.publish(KernelEvent::PluginStateChanged {
            plugin_id: id.clone(),
            state: "healthy".to_owned(),
            at: Utc::now(),
        });

        // Start background health-check & self-healing monitor loop.
        let sup = self.clone();
        tokio::spawn(async move {
            sup.monitor_loop(managed).await;
        });

        Ok(())
    }

    async fn spawn_plugin_process(&self, managed: &Arc<ManagedPlugin>) -> CapyResult<Arc<RpcClient>> {
        let mut cmd_path = PathBuf::from(&managed.manifest.command);
        if cmd_path.is_relative() {
            let candidate = managed.plugin_dir.join(&cmd_path);
            if candidate.exists() {
                cmd_path = candidate;
            }
            #[cfg(windows)]
            if !cmd_path.exists() {
                let with_exe = managed.plugin_dir.join(format!("{}.exe", managed.manifest.command));
                if with_exe.exists() {
                    cmd_path = with_exe;
                }
            }
        }

        let mut cmd = Command::new(&cmd_path);
        cmd.args(&managed.manifest.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);

        // Inject proxy environment strictly into the plugin child process (never global).
        if let Some(proxy) = &managed.proxy {
            cmd.env("HTTP_PROXY", &proxy.url);
            cmd.env("HTTPS_PROXY", &proxy.url);
            cmd.env("ALL_PROXY", &proxy.url);
            if let Some(no_proxy) = &proxy.no_proxy {
                cmd.env("NO_PROXY", no_proxy);
            }
        }

        self.guard.configure_command(&mut cmd);

        let mut child = cmd.spawn().map_err(|e| CapyError::Plugin {
            plugin_id: managed.manifest.id.clone(),
            message: format!("failed to spawn '{}': {e}", cmd_path.display()),
        })?;
        self.guard.attach_child(&child)?;
        let pid = child.id();

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| CapyError::Plugin {
                plugin_id: managed.manifest.id.clone(),
                message: "failed to capture stdin".to_owned(),
            })?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| CapyError::Plugin {
                plugin_id: managed.manifest.id.clone(),
                message: "failed to capture stdout".to_owned(),
            })?;

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(128);
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<CapyResult<Value>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let alive = Arc::new(AtomicBool::new(true));

        // Writer task
        tokio::spawn(async move {
            let mut stdin = stdin;
            while let Some(line) = stdin_rx.recv().await {
                if stdin.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if stdin.flush().await.is_err() {
                    break;
                }
            }
        });

        // Reader task (marks dead & immediately evicts route on EOF / crash!)
        let reader_pending = pending.clone();
        let reader_alive = alive.clone();
        let plugin_id = managed.manifest.id.clone();
        let registry = self.registry.clone();
        let event_bus = self.event_bus.clone();
        let managed_ref = managed.clone();
        let agent_tx = self.agent_events_tx.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(val) = serde_json::from_str::<Value>(&line) {
                    if val.get("id").is_none()
                        && val.get("method").and_then(Value::as_str) == Some("agent/event")
                    {
                        if let Some(params) = val.get("params") {
                            if let Ok(ev) =
                                serde_json::from_value::<AgentPluginNotification>(params.clone())
                            {
                                let _ = agent_tx.send(ev);
                            }
                        }
                        continue;
                    }
                }
                if let Ok(resp) = serde_json::from_str::<JsonRpcResponse>(&line) {
                    if let Some(id) = resp.id.as_u64() {
                        if let Some(tx) = reader_pending.lock().await.remove(&id) {
                            let res = if let Some(err) = resp.error {
                                Err(CapyError::Plugin {
                                    plugin_id: plugin_id.clone(),
                                    message: err.message,
                                })
                            } else {
                                Ok(resp.result.unwrap_or(Value::Null))
                            };
                            let _ = tx.send(res);
                        }
                    }
                }
            }
            // Stream closed: process died or closed stdout.
            let was_alive = reader_alive.swap(false, Ordering::AcqRel);
            if was_alive && !managed_ref.shutdown.load(Ordering::Acquire) {
                registry.evict_plugin(&plugin_id);
                *managed_ref.state.write().unwrap() = PluginHealthState::Degraded;
                *managed_ref.last_error.write().unwrap() = Some("plugin stdout EOF / exited".to_owned());
                event_bus.publish(KernelEvent::RouteEvicted {
                    plugin_id: plugin_id.clone(),
                    reason: "unexpected exit".to_owned(),
                    at: Utc::now(),
                });
            }
            let mut map = reader_pending.lock().await;
            for (_, tx) in map.drain() {
                let _ = tx.send(Err(CapyError::Plugin {
                    plugin_id: plugin_id.clone(),
                    message: "plugin exited unexpectedly".to_owned(),
                }));
            }
        });

        Ok(Arc::new(RpcClient {
            stdin_tx,
            pending,
            next_id: AtomicU64::new(1),
            alive,
            child: Arc::new(Mutex::new(child)),
            pid,
        }))
    }

    async fn monitor_loop(&self, managed: Arc<ManagedPlugin>) {
        let backoff_secs = [1u64, 2, 4, 16];
        let mut backoff_idx = 0usize;

        while !managed.shutdown.load(Ordering::Acquire) {
            tokio::time::sleep(self.config.ping_interval).await;
            if managed.shutdown.load(Ordering::Acquire) {
                break;
            }
            if *managed.state.read().unwrap() == PluginHealthState::Quarantined {
                break;
            }

            let maybe_client = managed.client.read().unwrap().clone();
            let needs_restart = match maybe_client {
                None => true,
                Some(client) if !client.alive.load(Ordering::Acquire) => true,
                Some(client) => {
                    match client
                        .call("sys/ping", Value::Object(Default::default()), self.config.ping_timeout)
                        .await
                    {
                        Ok(val) => {
                            if serde_json::from_value::<PingResult>(val).is_ok() {
                                managed.consecutive_timeouts.store(0, Ordering::Relaxed);
                                backoff_idx = 0;
                                if *managed.state.read().unwrap() != PluginHealthState::Healthy {
                                    *managed.state.write().unwrap() = PluginHealthState::Healthy;
                                    self.registry.restore_plugin(&managed.manifest.id);
                                }
                                false
                            } else {
                                true
                            }
                        }
                        Err(e) => {
                            let count = managed.consecutive_timeouts.fetch_add(1, Ordering::Relaxed) + 1;
                            *managed.last_error.write().unwrap() = Some(e.to_string());
                            if count >= self.config.max_timeouts {
                                self.registry.evict_plugin(&managed.manifest.id);
                                self.event_bus.publish(KernelEvent::RouteEvicted {
                                    plugin_id: managed.manifest.id.clone(),
                                    reason: format!("{count} consecutive ping timeouts"),
                                    at: Utc::now(),
                                });
                                client.kill(&self.guard).await;
                                true
                            } else {
                                *managed.state.write().unwrap() = PluginHealthState::Degraded;
                                false
                            }
                        }
                    }
                }
            };

            if needs_restart && !managed.shutdown.load(Ordering::Acquire) {
                // Record crash and check Quarantine rule (5 crashes in 5 minutes).
                let should_quarantine = {
                    let mut times = managed.crash_times.write().unwrap();
                    let now = Instant::now();
                    times.push_back(now);
                    while let Some(front) = times.front() {
                        if now.duration_since(*front) > self.config.quarantine_window {
                            times.pop_front();
                        } else {
                            break;
                        }
                    }
                    times.len() > self.config.quarantine_crashes as usize
                };

                self.registry.evict_plugin(&managed.manifest.id);
                if should_quarantine {
                    *managed.state.write().unwrap() = PluginHealthState::Quarantined;
                    self.event_bus.publish(KernelEvent::PluginStateChanged {
                        plugin_id: managed.manifest.id.clone(),
                        state: "quarantined".to_owned(),
                        at: Utc::now(),
                    });
                    tracing::error!(
                        plugin = %managed.manifest.id,
                        "plugin entered Quarantined state after repeated crashes"
                    );
                    break;
                }

                *managed.state.write().unwrap() = PluginHealthState::Restarting;
                let delay = Duration::from_secs(backoff_secs[backoff_idx.min(backoff_secs.len() - 1)]);
                backoff_idx = (backoff_idx + 1).min(backoff_secs.len() - 1);
                tokio::time::sleep(delay).await;
                if managed.shutdown.load(Ordering::Acquire) {
                    break;
                }
                match self.spawn_plugin_process(&managed).await {
                    Ok(new_client) => {
                        *managed.client.write().unwrap() = Some(new_client);
                        managed.consecutive_timeouts.store(0, Ordering::Relaxed);
                        *managed.state.write().unwrap() = PluginHealthState::Healthy;
                        self.registry.restore_plugin(&managed.manifest.id);
                        self.event_bus.publish(KernelEvent::PluginStateChanged {
                            plugin_id: managed.manifest.id.clone(),
                            state: "healthy".to_owned(),
                            at: Utc::now(),
                        });
                    }
                    Err(e) => {
                        *managed.last_error.write().unwrap() = Some(e.to_string());
                        tracing::warn!(plugin = %managed.manifest.id, "restart failed: {e}");
                    }
                }
            }
        }
    }

    async fn call_plugin(
        &self,
        plugin_id: &str,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> CapyResult<Value> {
        let managed = self
            .plugins
            .read()
            .unwrap()
            .get(plugin_id)
            .cloned()
            .ok_or_else(|| CapyError::Plugin {
                plugin_id: plugin_id.to_owned(),
                message: "plugin not registered".to_owned(),
            })?;
        let state = *managed.state.read().unwrap();
        if state == PluginHealthState::Quarantined || state == PluginHealthState::Stopped {
            return Err(CapyError::Plugin {
                plugin_id: plugin_id.to_owned(),
                message: format!("plugin is in state {state:?}"),
            });
        }
        let client = managed
            .client
            .read()
            .unwrap()
            .clone()
            .ok_or_else(|| CapyError::Plugin {
                plugin_id: plugin_id.to_owned(),
                message: "plugin process unavailable".to_owned(),
            })?;
        client.call(method, params, timeout).await
    }

    pub async fn plan_transport(
        &self,
        plugin_id: &str,
        req: &PlanTransportRequest,
    ) -> CapyResult<TransportPlan> {
        let params = serde_json::to_value(req)
            .map_err(|e| CapyError::Protocol(format!("serialize plan params failed: {e}")))?;
        let val = self
            .call_plugin(plugin_id, "provider/plan_transport", params, self.config.ping_timeout)
            .await?;
        serde_json::from_value(val).map_err(|e| CapyError::Plugin {
            plugin_id: plugin_id.to_owned(),
            message: format!("invalid TransportPlan response: {e}"),
        })
    }

    pub async fn agent_capabilities(&self, plugin_id: &str) -> CapyResult<AgentCapabilities> {
        let val = self
            .call_plugin(plugin_id, "agent/capabilities", serde_json::json!({}), self.config.ping_timeout)
            .await?;
        serde_json::from_value(val).map_err(|e| CapyError::Plugin {
            plugin_id: plugin_id.to_owned(),
            message: format!("invalid AgentCapabilities response: {e}"),
        })
    }

    pub async fn agent_session_create(
        &self,
        plugin_id: &str,
        req: &AgentSessionCreateRequest,
    ) -> CapyResult<Value> {
        let params = serde_json::to_value(req)
            .map_err(|e| CapyError::Protocol(format!("serialize session create failed: {e}")))?;
        self.call_plugin(plugin_id, "agent/session_create", params, Duration::from_secs(30))
            .await
    }

    pub async fn agent_session_resume(
        &self,
        plugin_id: &str,
        req: &AgentSessionResumeRequest,
    ) -> CapyResult<Value> {
        let params = serde_json::to_value(req)
            .map_err(|e| CapyError::Protocol(format!("serialize session resume failed: {e}")))?;
        self.call_plugin(plugin_id, "agent/session_resume", params, Duration::from_secs(30))
            .await
    }

    pub async fn agent_session_close(&self, plugin_id: &str, session_id: &str) -> CapyResult<Value> {
        self.call_plugin(
            plugin_id,
            "agent/session_close",
            serde_json::json!({"session_id": session_id}),
            Duration::from_secs(10),
        )
        .await
    }

    pub async fn agent_turn_submit(
        &self,
        plugin_id: &str,
        req: &AgentTurnRequest,
    ) -> CapyResult<Value> {
        let params = serde_json::to_value(req)
            .map_err(|e| CapyError::Protocol(format!("serialize turn submit failed: {e}")))?;
        self.call_plugin(plugin_id, "agent/turn_submit", params, Duration::from_secs(300))
            .await
    }

    pub async fn agent_turn_cancel(&self, plugin_id: &str, session_id: &str) -> CapyResult<Value> {
        self.call_plugin(
            plugin_id,
            "agent/turn_cancel",
            serde_json::json!({"session_id": session_id}),
            Duration::from_secs(10),
        )
        .await
    }

    pub async fn agent_permission_reply(
        &self,
        plugin_id: &str,
        request_id: &str,
        decision: &PermissionDecision,
    ) -> CapyResult<Value> {
        self.call_plugin(
            plugin_id,
            "agent/permission_reply",
            serde_json::json!({"request_id": request_id, "decision": decision}),
            Duration::from_secs(10),
        )
        .await
    }

    pub fn emit_synthetic_agent_event(&self, agent_id: &str, session_id: &str, event: AgentEvent) {
        let _ = self.agent_events_tx.send(AgentPluginNotification {
            agent_id: agent_id.to_owned(),
            session_id: session_id.to_owned(),
            event,
        });
    }

    pub fn list_agent_plugin_ids(&self) -> Vec<String> {
        let map = self.plugins.read().unwrap();
        let mut ids: Vec<String> = map
            .values()
            .filter(|p| p.manifest.kind == PluginKind::AgentAdapter)
            .map(|p| p.manifest.id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub fn list_router_plugin_ids(&self) -> Vec<String> {
        let map = self.plugins.read().unwrap();
        let mut ids: Vec<String> = map
            .values()
            .filter(|p| p.manifest.kind == PluginKind::Router)
            .map(|p| p.manifest.id.clone())
            .collect();
        ids.sort();
        ids
    }

    pub async fn transform_request(
        &self,
        plugin_id: &str,
        req: &TransformRequestInput,
    ) -> CapyResult<TransformRequestResult> {
        let params = serde_json::to_value(req)
            .map_err(|e| CapyError::Protocol(format!("serialize transform input failed: {e}")))?;
        let val = self
            .call_plugin(plugin_id, "provider/transform_request", params, self.config.ping_timeout)
            .await?;
        serde_json::from_value(val).map_err(|e| CapyError::Plugin {
            plugin_id: plugin_id.to_owned(),
            message: format!("invalid TransformRequestResult: {e}"),
        })
    }

    /// Tier 2B bridge: start (or reuse) ephemeral loopback bridge authenticated by a CSPRNG 256-bit token.
    pub async fn ensure_bridge(
        &self,
        plugin_id: &str,
        provider_id: &str,
        protocol: capy_core::ProtocolKind,
        base_url: Option<String>,
        upstream_model: String,
        credential_id: Option<String>,
    ) -> CapyResult<(BridgeStartResult, String)> {
        let key = (plugin_id.to_owned(), provider_id.to_owned());
        if !self.registry.is_plugin_evicted(plugin_id) {
            if let Some(existing) = self.bridges.read().unwrap().get(&key).cloned() {
                return Ok(existing);
            }
        } else {
            self.bridges.write().unwrap().remove(&key);
        }

        let mut entropy = [0u8; 32]; // 256-bit CSPRNG token
        rand::thread_rng().fill_bytes(&mut entropy);
        let bridge_token = hex::encode(entropy);

        let req = BridgeStartRequest {
            provider_id: provider_id.to_owned(),
            bridge_token: bridge_token.clone(),
            protocol,
            base_url,
            upstream_model,
            credential_id,
        };
        let params = serde_json::to_value(&req)
            .map_err(|e| CapyError::Protocol(format!("serialize bridge/start failed: {e}")))?;
        let val = self
            .call_plugin(plugin_id, "bridge/start", params, Duration::from_secs(10))
            .await?;
        let res: BridgeStartResult = serde_json::from_value(val).map_err(|e| CapyError::Plugin {
            plugin_id: plugin_id.to_owned(),
            message: format!("invalid BridgeStartResult: {e}"),
        })?;
        if !is_loopback_bridge_url(&res.endpoint_url) {
            return Err(CapyError::Forbidden(format!(
                "Tier 2B bridge endpoint must be loopback (got '{}')",
                res.endpoint_url
            )));
        }
        let pair = (res, bridge_token);
        self.bridges.write().unwrap().insert(key, pair.clone());
        Ok(pair)
    }

    pub async fn rank_candidates(
        &self,
        plugin_id: &str,
        req: &RouterRankRequest,
    ) -> CapyResult<RouterRankResult> {
        let params = serde_json::to_value(req)
            .map_err(|e| CapyError::Protocol(format!("serialize router/rank failed: {e}")))?;
        let val = self
            .call_plugin(plugin_id, "router/rank", params, self.config.ping_timeout)
            .await?;
        serde_json::from_value(val).map_err(|e| CapyError::Plugin {
            plugin_id: plugin_id.to_owned(),
            message: format!("invalid RouterRankResult: {e}"),
        })
    }

    pub fn has_plugin(&self, plugin_id: &str) -> bool {
        self.plugins.read().unwrap().contains_key(plugin_id)
    }

    pub fn list_status(&self) -> Vec<PluginStatusSnapshot> {
        let map = self.plugins.read().unwrap();
        let mut out: Vec<_> = map.values().map(|p| p.snapshot()).collect();
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    pub async fn shutdown_all(&self) {
        let list: Vec<Arc<ManagedPlugin>> =
            self.plugins.read().unwrap().values().cloned().collect();
        for p in list {
            p.shutdown.store(true, Ordering::Release);
            *p.state.write().unwrap() = PluginHealthState::Stopped;
            let client = p.client.write().unwrap().take();
            if let Some(c) = client {
                c.kill(&self.guard).await;
            }
        }
    }
}

pub fn is_loopback_bridge_url(url: &str) -> bool {
    let lower = url.to_lowercase();
    lower.starts_with("http://127.0.0.1:")
        || lower.starts_with("http://[::1]:")
        || lower.starts_with("http://localhost:")
}

pub fn load_manifest(path: &Path) -> CapyResult<PluginManifest> {
    let raw = std::fs::read_to_string(path)?;
    toml::from_str(&raw)
        .map_err(|e| CapyError::Config(format!("invalid plugin manifest {}: {e}", path.display())))
}
