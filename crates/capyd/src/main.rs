use anyhow::Context;
use capy_core::{
    evaluate_system_one, CapyError, CapyPaths, CapyResult, DecisionRequest, LoadedConfig,
    TokenKind,
};
use capy_dataplane::{DataPlaneEngine, ProxyPool};
use capy_gateway::{
    build_router, lan_allowlist_middleware, load_tls_acceptor, run_ipc_server, serve_tls,
    ControlHandler, GatewayConfig, GatewayState, TokenRateLimiter,
};
use capy_kernel::{
    generate_token, EventBus, KernelEvent, Ledger, OsKeyringVault, PolicyGuard, Registry,
};
use capy_supervisor::{PluginSupervisor, SupervisorConfig};
use chrono::Utc;
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

struct DaemonControl {
    started_at: Instant,
    paths: CapyPaths,
    registry: Registry,
    proxy_pool: ProxyPool,
    gateway_cfg: Arc<RwLock<GatewayConfig>>,
    ledger: Ledger,
    supervisor: PluginSupervisor,
    event_bus: EventBus,
    shutdown: Arc<Notify>,
}

impl DaemonControl {
    fn reload_config(&self) -> CapyResult<Value> {
        // Atomic validation: load & validate completely before mutating live state!
        let next = LoadedConfig::load(&self.paths)?;
        self.registry.reload(&next);
        self.proxy_pool.reload(next.proxies);
        let _ = self.ledger.upsert_quota_buckets(&next.quota_buckets);
        {
            let mut g = self.gateway_cfg.write().unwrap();
            g.auth_required = next.core.server.auth_required;
            g.compat_mode = next.core.compat_mode;
            g.allow_client_downgrade_header = next.core.runtime.allow_client_downgrade_header;
        }
        self.event_bus.publish(KernelEvent::ConfigReloaded {
            at: Utc::now(),
            providers: next.providers.len(),
            models: next.models.len(),
        });
        tracing::info!(
            providers = next.providers.len(),
            models = next.models.len(),
            "configuration atomically reloaded"
        );
        Ok(json!({
            "reloaded": true,
            "providers": next.providers.len(),
            "models": next.models.len(),
            "routes": next.routes.len(),
        }))
    }
}

impl ControlHandler for DaemonControl {
    fn handle(
        &self,
        method: String,
        params: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = CapyResult<Value>> + Send>> {
        let started_at = self.started_at;
        let registry = self.registry.clone();
        let ledger = self.ledger.clone();
        let supervisor = self.supervisor.clone();
        let shutdown = self.shutdown.clone();
        let paths = self.paths.clone();
        let proxy_pool = self.proxy_pool.clone();
        let gateway_cfg = self.gateway_cfg.clone();
        let event_bus = self.event_bus.clone();

        Box::pin(async move {
            match method.as_str() {
                "status" => {
                    let snap = registry.snapshot();
                    let plugins = supervisor.list_status();
                    Ok(json!({
                        "status": "running",
                        "pid": std::process::id(),
                        "uptime_secs": started_at.elapsed().as_secs(),
                        "providers": snap.providers.len(),
                        "accounts": snap.accounts.len(),
                        "models": snap.models.len(),
                        "routes": snap.routes.len(),
                        "proxies": proxy_pool.active_profile_names(),
                        "plugins": plugins,
                        "home": paths.root.to_string_lossy(),
                    }))
                }
                "usage" => {
                    let days = params.get("days").and_then(Value::as_i64);
                    let rows = ledger.usage_summary(days)?;
                    let buckets = ledger.calibrate_quota_buckets()?;
                    Ok(json!({
                        "usage": rows,
                        "quota_buckets": buckets,
                    }))
                }
                "agents/list" => {
                    let snap = registry.snapshot();
                    let agents: Vec<_> = snap.native_agents.values().cloned().collect();
                    Ok(json!({
                        "native_agents": agents,
                        "agent_plugins": supervisor.list_agent_plugin_ids(),
                    }))
                }
                "agents/sessions" => {
                    Ok(json!({ "sessions": ledger.list_agent_sessions()? }))
                }
                "decision/evaluate" => {
                    let mut req: DecisionRequest = serde_json::from_value(params)
                        .map_err(|e| CapyError::Protocol(format!("invalid decision request: {e}")))?;
                    let snap = registry.snapshot();
                    if req.available_models.is_empty() {
                        req.available_models = snap.project_models(None).into_iter().map(|m| m.id).collect();
                    }
                    if req.available_agents.is_empty() {
                        let mut agents: Vec<String> = snap.native_agents.keys().cloned().collect();
                        for pid in supervisor.list_agent_plugin_ids() {
                            let short = pid.strip_prefix("agent-").unwrap_or(&pid).to_owned();
                            if !agents.contains(&short) {
                                agents.push(short);
                            }
                        }
                        agents.sort();
                        req.available_agents = agents;
                    }
                    Ok(serde_json::to_value(evaluate_system_one(&req)).unwrap_or(Value::Null))
                }
                "models/list" => {
                    let group = params.get("group").and_then(Value::as_str);
                    let models = registry.snapshot().project_models(group);
                    Ok(json!({ "models": models }))
                }
                "plugins/list" => {
                    Ok(json!({ "plugins": supervisor.list_status() }))
                }
                "tokens/create" => {
                    let kind = params
                        .get("kind")
                        .and_then(|v| serde_json::from_value::<TokenKind>(v.clone()).ok())
                        .unwrap_or(TokenKind::Local);
                    let label = params
                        .get("label")
                        .and_then(Value::as_str)
                        .unwrap_or("default")
                        .to_owned();
                    let route_override = params
                        .get("route_override")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned);
                    let daily_budget = params.get("daily_budget_usd").and_then(Value::as_f64);
                    let allowed_models: Vec<String> = params
                        .get("allowed_models")
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToOwned::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    let mut gen = generate_token(
                        kind,
                        label,
                        route_override,
                        daily_budget,
                        allowed_models,
                        None,
                    );
                    if let Some(rpm) = params.get("rpm_limit").and_then(Value::as_u64) {
                        gen.record.rpm_limit = Some(rpm as u32);
                    }
                    if let Some(allow_agents) = params.get("allow_agents").and_then(Value::as_bool) {
                        gen.record.allow_agents = allow_agents;
                    }
                    ledger.insert_token(&gen.record)?;
                    Ok(json!({
                        "token": gen.raw_token,
                        "record": gen.record,
                    }))
                }
                "tokens/list" => {
                    let tokens = ledger.list_tokens()?;
                    Ok(json!({ "tokens": tokens }))
                }
                "tokens/revoke" => {
                    let target = params
                        .get("target")
                        .and_then(Value::as_str)
                        .ok_or_else(|| CapyError::Protocol("missing 'target'".to_owned()))?;
                    let revoked = ledger.revoke_token(target)?;
                    Ok(json!({ "revoked": revoked }))
                }
                "config/reload" => {
                    let ctl = DaemonControl {
                        started_at,
                        paths,
                        registry,
                        proxy_pool,
                        gateway_cfg,
                        ledger,
                        supervisor,
                        event_bus,
                        shutdown,
                    };
                    ctl.reload_config()
                }
                "shutdown" => {
                    shutdown.notify_waiters();
                    Ok(json!({ "stopping": true }))
                }
                other => Err(CapyError::NotFound(format!("unknown IPC method '{other}'"))),
            }
        })
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let paths = CapyPaths::resolve();
    paths.ensure_dirs().context("failed to initialize ~/.capy directories")?;
    LoadedConfig::write_default_configs(&paths)?;

    let cfg = LoadedConfig::load(&paths).context("failed to load Capy configuration")?;

    // Initialize daily rotating redacted tracing logs.
    let file_appender = tracing_appender::rolling::daily(&paths.logs_dir, "capyd.log");
    let (non_blocking, _log_guard) = tracing_appender::non_blocking(file_appender);
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(&cfg.core.runtime.log_level));
    tracing_subscriber::registry()
        .with(env_filter)
        .with(fmt::layer().with_target(false).with_writer(non_blocking).with_ansi(false))
        .with(fmt::layer().with_target(false))
        .init();

    // Write PID and IPC metadata.
    let ipc_endpoint = cfg
        .core
        .server
        .ipc_endpoint
        .clone()
        .unwrap_or_else(|| paths.default_ipc_endpoint());
    std::fs::write(paths.pid_file(), std::process::id().to_string())?;
    std::fs::write(paths.ipc_meta_file(), &ipc_endpoint)?;

    let event_bus = EventBus::new(256);
    let registry = Registry::from_config(&cfg);
    let ledger = Ledger::open(
        &paths.ledger_db(),
        cfg.core.runtime.ledger_flush_interval_ms,
        cfg.core.runtime.ledger_batch_size,
    )?;
    ledger.upsert_quota_buckets(&cfg.quota_buckets)?;

    let vault = Arc::new(OsKeyringVault::default_service());
    let policy = PolicyGuard::new(
        cfg.core.runtime.circuit_breaker_threshold,
        cfg.core.runtime.circuit_breaker_cooldown_secs,
        cfg.core.runtime.budget_warn_ratio,
    );
    let proxy_pool = ProxyPool::new(cfg.proxies.clone());

    let supervisor = PluginSupervisor::new(
        SupervisorConfig {
            ping_interval: Duration::from_secs(cfg.core.runtime.plugin_ping_interval_secs),
            ping_timeout: Duration::from_millis(cfg.core.runtime.plugin_ping_timeout_ms),
            max_timeouts: cfg.core.runtime.plugin_max_timeouts,
            quarantine_crashes: cfg.core.runtime.plugin_quarantine_crashes,
            quarantine_window: Duration::from_secs(cfg.core.runtime.plugin_quarantine_window_secs),
        },
        registry.clone(),
        event_bus.clone(),
    )?;

    let default_proxy = cfg
        .core
        .default_proxy
        .as_deref()
        .and_then(|name| cfg.proxies.get(name));
    let plugin_count = supervisor
        .discover_and_start(&paths.plugins_dir, default_proxy)
        .await?;

    let dataplane = DataPlaneEngine::new(
        proxy_pool.clone(),
        vault,
        supervisor.clone(),
        policy.clone(),
        ledger.clone(),
        event_bus.clone(),
    );

    let gateway_cfg = Arc::new(RwLock::new(GatewayConfig {
        auth_required: cfg.core.server.auth_required,
        compat_mode: cfg.core.compat_mode,
        allow_client_downgrade_header: cfg.core.runtime.allow_client_downgrade_header,
        listen_mode: cfg.core.server.listen_mode,
        lan_allowlist: cfg.core.server.lan_allowlist.clone(),
    }));

    let state = GatewayState {
        config: gateway_cfg.clone(),
        registry: registry.clone(),
        policy,
        dataplane,
        supervisor: supervisor.clone(),
        ledger: ledger.clone(),
        event_bus: event_bus.clone(),
        rate_limiter: TokenRateLimiter::new(),
    };

    let shutdown = Arc::new(Notify::new());
    let control = Arc::new(DaemonControl {
        started_at: Instant::now(),
        paths: paths.clone(),
        registry: registry.clone(),
        proxy_pool: proxy_pool.clone(),
        gateway_cfg: gateway_cfg.clone(),
        ledger: ledger.clone(),
        supervisor: supervisor.clone(),
        event_bus: event_bus.clone(),
        shutdown: shutdown.clone(),
    });

    // Spawn local IPC server (Named Pipe on Windows, UDS on Unix).
    let ipc_ep_clone = ipc_endpoint.clone();
    let ipc_handler: Arc<dyn ControlHandler> = control.clone();
    tokio::spawn(async move {
        if let Err(e) = run_ipc_server(ipc_ep_clone, ipc_handler).await {
            tracing::error!("IPC server terminated: {e}");
        }
    });

    // Spawn atomic-validated config hot-reload watcher.
    let (fs_tx, mut fs_rx) = tokio::sync::mpsc::channel::<()>(16);
    let mut watcher: Option<RecommendedWatcher> = notify::recommended_watcher(move |res| {
        if let Ok(_ev) = res {
            let _ = fs_tx.try_send(());
        }
    })
    .ok();
    if let Some(w) = watcher.as_mut() {
        let _ = w.watch(&paths.config_dir, RecursiveMode::Recursive);
    }
    let reload_control = control.clone();
    tokio::spawn(async move {
        while fs_rx.recv().await.is_some() {
            // Debounce burst file writes.
            tokio::time::sleep(Duration::from_millis(250)).await;
            while fs_rx.try_recv().is_ok() {}
            if let Err(e) = reload_control.reload_config() {
                tracing::warn!("hot reload rejected invalid config (keeping previous state): {e}");
            }
        }
    });

    let addr: SocketAddr = format!("{}:{}", cfg.core.server.host, cfg.core.server.port)
        .parse()
        .context("invalid bind address")?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .with_context(|| format!("failed to bind {addr}"))?;

    tracing::info!(
        listen = %addr,
        ipc = %ipc_endpoint,
        plugins = plugin_count,
        providers = cfg.providers.len(),
        models = cfg.models.len(),
        "capyd started"
    );

    let router = if cfg.core.server.listen_mode == capy_core::ListenMode::Lan {
        let allowlist = Arc::new(RwLock::new(cfg.core.server.lan_allowlist.clone()));
        build_router(state).layer(axum::middleware::from_fn_with_state(
            allowlist,
            lan_allowlist_middleware,
        ))
    } else {
        build_router(state)
    };
    let shutdown_wait = shutdown.clone();
    let tls_pair = match (
        cfg.core.server.tls_cert_path.as_deref(),
        cfg.core.server.tls_key_path.as_deref(),
    ) {
        (Some(cert), Some(key)) => Some((
            std::path::PathBuf::from(cert),
            std::path::PathBuf::from(key),
        )),
        _ => None,
    };

    if let Some((cert, key)) = tls_pair {
        let acceptor =
            load_tls_acceptor(&cert, &key).context("failed to initialize TLS acceptor")?;
        tracing::info!(listen = %addr, cert = %cert.display(), "TLS termination enabled");
        let sig_notify = shutdown_wait.clone();
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            sig_notify.notify_waiters();
        });
        serve_tls(listener, acceptor, router, shutdown_wait).await?;
    } else {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = shutdown_wait.notified() => {}
            }
        })
        .await?;
    }

    tracing::info!("capyd shutting down");
    supervisor.shutdown_all().await;
    drop(watcher);
    let _ = std::fs::remove_file(paths.pid_file());
    let _ = std::fs::remove_file(paths.ipc_meta_file());
    #[cfg(unix)]
    let _ = std::fs::remove_file(&ipc_endpoint);
    Ok(())
}
