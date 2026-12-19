use axum::routing::post;
use axum::{Json, Router};
use capy_core::{CapyPaths, CompatMode, ListenMode, LoadedConfig, QuotaConfidence, TokenKind};
use capy_dataplane::{DataPlaneEngine, ProxyPool};
use capy_gateway::{build_router, GatewayConfig, GatewayState, TokenRateLimiter};
use capy_kernel::{
    generate_token, EventBus, Ledger, LedgerEvent, MemoryVault, PolicyGuard, Registry, UsageEvent,
};
use capy_supervisor::{PluginSupervisor, SupervisorConfig};
use chrono::Utc;
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};
use std::sync::{Arc, RwLock};

#[test]
fn public_and_lan_listen_mode_security_validation() {
    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();

    // Public without TLS or tunnel => MUST be rejected!
    std::fs::write(
        paths.capy_toml(),
        "[server]\nlisten_mode = \"public\"\nhost = \"0.0.0.0\"\nport = 18080\nauth_required = true\n",
    )
    .unwrap();
    let err = LoadedConfig::load(&paths).unwrap_err();
    assert!(err.to_string().contains("forbids plain HTTP"));

    // Public with tailscale tunnel => allowed!
    std::fs::write(
        paths.capy_toml(),
        "[server]\nlisten_mode = \"public\"\nhost = \"127.0.0.1\"\nport = 18080\nauth_required = true\ntunnel_mode = \"tailscale\"\n",
    )
    .unwrap();
    assert!(LoadedConfig::load(&paths).is_ok());

    // LAN without auth => MUST be rejected!
    std::fs::write(
        paths.capy_toml(),
        "[server]\nlisten_mode = \"lan\"\nhost = \"0.0.0.0\"\nport = 18080\nauth_required = false\n",
    )
    .unwrap();
    let err2 = LoadedConfig::load(&paths).unwrap_err();
    assert!(err2.to_string().contains("auth_required = true"));
}

#[tokio::test]
async fn decision_gateway_and_remote_token_rpm_budget_and_agent_block() {
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let up_app = Router::new().route(
        "/v1/chat/completions",
        post(|| async {
            Json(json!({
                "id": "c1",
                "object": "chat.completion",
                "model": "m",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "ok"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 2}
            }))
        }),
    );
    tokio::spawn(async move { axum::serve(up_listener, up_app).await.unwrap() });

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(paths.capy_toml(), "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=true\n").unwrap();
    std::fs::write(
        paths.providers_dir().join("oai.toml"),
        format!(
            r#"
id = "oai"
name = "OAI"
group = "oai"
protocol = "openai_chat"
base_url = "http://{up_addr}/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "m"
"#
        ),
    )
    .unwrap();
    std::fs::write(
        paths.agents_dir().join("agy.toml"),
        "id = \"antigravity\"\ngroup = \"antigravity\"\nadapter = \"agent-antigravity\"\n",
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    let dp = DataPlaneEngine::new(
        ProxyPool::new(cfg.proxies.clone()),
        Arc::new(MemoryVault::new()),
        sup.clone(),
        policy.clone(),
        ledger.clone(),
        bus.clone(),
    );
    let router = build_router(GatewayState {
        config: Arc::new(RwLock::new(GatewayConfig {
            auth_required: true,
            compat_mode: CompatMode::Strict,
            allow_client_downgrade_header: false,
            listen_mode: ListenMode::Local,
            lan_allowlist: vec![],
        })),
        registry: reg,
        policy,
        dataplane: dp,
        supervisor: sup,
        ledger: ledger.clone(),
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. Remote token with RPM = 1, allow_agents = false.
    let mut remote = generate_token(TokenKind::Remote, "remote-cap", None, None, vec![], None);
    remote.record.rpm_limit = Some(1);
    remote.record.allow_agents = false;
    ledger.insert_token(&remote.record).unwrap();

    // System One /v1/decision routes workspace task to Agent Gateway!
    let dec: Value = client
        .post(format!("http://{gw_addr}/v1/decision"))
        .bearer_auth(&remote.raw_token)
        .json(&json!({
            "prompt": "Refactor all files in this workspace end-to-end",
            "has_workspace_edits": true,
            "requires_persistent_session": true
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(dec["recommended_channel"], "agent_gateway");
    assert_eq!(dec["recommended_target"], "antigravity");

    // Remote token MUST be blocked from Agent Gateway (403)!
    let ag = client
        .get(format!("http://{gw_addr}/v1/agents"))
        .bearer_auth(&remote.raw_token)
        .send()
        .await
        .unwrap();
    assert_eq!(ag.status(), 403);

    // RPM enforcement: 1st request 200, 2nd request 429!
    let ok_r = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&remote.raw_token)
        .json(&json!({"model": "oai/m", "messages": [{"role":"user","content":"1"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(ok_r.status(), 200);

    let limited = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&remote.raw_token)
        .json(&json!({"model": "oai/m", "messages": [{"role":"user","content":"2"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(limited.status(), 429);

    // Per-token daily budget enforcement => 429 BudgetExceeded!
    let budget_tok = generate_token(TokenKind::Remote, "budget-cap", None, Some(1.0), vec![], None);
    ledger.insert_token(&budget_tok.record).unwrap();
    ledger
        .flush_events_sync(&[LedgerEvent::Usage(UsageEvent {
            request_id: "r_budget".to_owned(),
            ts: Utc::now(),
            provider_id: "oai".to_owned(),
            account_id: "default".to_owned(),
            subscription_id: "sub:oai:default".to_owned(),
            model_id: "oai/m".to_owned(),
            protocol_in: "openai_chat".to_owned(),
            protocol_out: "openai_chat".to_owned(),
            status_code: 200,
            input_tokens: 100,
            output_tokens: 100,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            reasoning_tokens: 0,
            cost_usd: 1.50,
            latency_ms: 5,
            ttft_ms: None,
            token_id: Some(budget_tok.record.id.clone()),
            degraded_reason: None,
            confidence: QuotaConfidence::Estimated,
        })])
        .unwrap();
    let over_budget = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&budget_tok.raw_token)
        .json(&json!({"model": "oai/m", "messages": [{"role":"user","content":"over"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(over_budget.status(), 429);
}

#[test]
fn readonly_capy_mcp_exposes_only_read_tools_and_blocks_unknown() {
    let name = if cfg!(windows) { "capy-mcp.exe" } else { "capy-mcp" };
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let bin = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .map(|root| root.join("target").join("debug").join(name))
        .expect("workspace root");
    if !bin.exists() {
        eprintln!("skipping capy-mcp test: build workspace first ({})", bin.display());
        return;
    }

    let mut child = Command::new(&bin)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    writeln!(stdin, r#"{{"jsonrpc":"2.0","id":1,"method":"initialize","params":{{}}}}"#).unwrap();
    writeln!(stdin, r#"{{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{{}}}}"#).unwrap();
    writeln!(stdin, r#"{{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{{"name":"delete_all_keys","arguments":{{}}}}}}"#).unwrap();
    stdin.flush().unwrap();
    drop(stdin);

    let mut line = String::new();
    stdout.read_line(&mut line).unwrap();
    let init: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(init["result"]["serverInfo"]["name"], "capy-mcp");

    line.clear();
    stdout.read_line(&mut line).unwrap();
    let list: Value = serde_json::from_str(&line).unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 5);

    line.clear();
    stdout.read_line(&mut line).unwrap();
    let denied: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(denied["result"]["isError"], true);
    let _ = child.wait();
}

#[tokio::test]
async fn tls_termination_serves_verified_https_health_endpoint() {
    let tmp = tempfile::tempdir().unwrap();
    let cert_path = tmp.path().join("cert.pem");
    let key_path = tmp.path().join("key.pem");
    let cnf_path = tmp.path().join("openssl.cnf");
    std::fs::write(
        &cnf_path,
        r#"[req]
distinguished_name = dn
x509_extensions = ext
prompt = no
[dn]
CN = localhost
[ext]
subjectAltName = IP:127.0.0.1,DNS:localhost
"#,
    )
    .unwrap();

    let status = Command::new("openssl")
        .args([
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-config",
            &cnf_path.to_string_lossy(),
            "-keyout",
            &key_path.to_string_lossy(),
            "-out",
            &cert_path.to_string_lossy(),
            "-days",
            "1",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();

    let Ok(st) = status else {
        eprintln!("skipping TLS E2E test: openssl unavailable");
        return;
    };
    assert!(st.success(), "openssl cert generation failed");

    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    let dp = DataPlaneEngine::new(
        ProxyPool::new(cfg.proxies.clone()),
        Arc::new(MemoryVault::new()),
        sup.clone(),
        policy.clone(),
        ledger.clone(),
        bus.clone(),
    );
    let router = build_router(GatewayState {
        config: Arc::new(RwLock::new(GatewayConfig {
            auth_required: true,
            compat_mode: CompatMode::Strict,
            allow_client_downgrade_header: false,
            listen_mode: ListenMode::Public,
            lan_allowlist: vec![],
        })),
        registry: reg,
        policy,
        dataplane: dp,
        supervisor: sup,
        ledger,
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    });

    let acceptor = capy_gateway::load_tls_acceptor(&cert_path, &key_path).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let shutdown_bg = shutdown.clone();
    tokio::spawn(async move {
        let _ = capy_gateway::serve_tls(listener, acceptor, router, shutdown_bg).await;
    });

    let cert_pem = std::fs::read(&cert_path).unwrap();
    let root_cert = reqwest::Certificate::from_pem(&cert_pem).unwrap();
    let client = reqwest::Client::builder()
        .no_proxy()
        .add_root_certificate(root_cert)
        .build()
        .unwrap();

    let resp = client
        .get(format!("https://127.0.0.1:{}/health", addr.port()))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["status"], "ok");

    shutdown.notify_waiters();
}
