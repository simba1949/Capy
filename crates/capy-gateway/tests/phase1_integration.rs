use axum::body::Body;
use axum::extract::State;
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use capy_core::{
    CapyPaths, CompatMode, ListenMode, LoadedConfig, PluginKind, PluginManifest, ProtocolKind,
    SecretString, TokenKind, HEADER_COMPAT, HEADER_DEGRADED,
};
use capy_dataplane::{DataPlaneEngine, ProxyPool};
use capy_gateway::{build_router, GatewayConfig, GatewayState, TokenRateLimiter};
use capy_kernel::{
    generate_token, CredentialVault, EventBus, Ledger, MemoryVault, PolicyGuard, Registry,
};
use capy_supervisor::{PluginSupervisor, SupervisorConfig};
use futures_util::stream;
use serde_json::{json, Value};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone, Default)]
struct MockState {
    captured_auth: Arc<Mutex<Vec<Option<String>>>>,
    captured_x_api_key: Arc<Mutex<Vec<Option<String>>>>,
    captured_bodies: Arc<Mutex<Vec<Value>>>,
    hit_count: Arc<AtomicUsize>,
    force_status: Arc<RwLock<Option<u16>>>,
    stream_drop_after_first: Arc<RwLock<bool>>,
}

async fn mock_openai_chat(
    State(st): State<MockState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    st.hit_count.fetch_add(1, Ordering::SeqCst);
    st.captured_auth.lock().unwrap().push(
        headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned),
    );
    st.captured_bodies.lock().unwrap().push(body.clone());

    if let Some(code) = *st.force_status.read().unwrap() {
        return Response::builder()
            .status(StatusCode::from_u16(code).unwrap())
            .header("retry-after", "60")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(r#"{"error":{"message":"rate limited"}}"#))
            .unwrap();
    }

    if body.get("stream").and_then(Value::as_bool) == Some(true) {
        if *st.stream_drop_after_first.read().unwrap() {
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
            tokio::spawn(async move {
                let _ = tx
                    .send(Ok(Bytes::from(
                        "data: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
                    )))
                    .await;
                // Wait briefly so HTTP status + first SSE chunk flush over TCP before drop.
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                let _ = tx
                    .send(Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionReset,
                        "simulated mid-stream drop",
                    )))
                    .await;
            });
            let s = futures_util::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|item| (item, rx))
            });
            return Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(s))
                .unwrap();
        }
        let chunks = vec![
            Ok::<Bytes, std::io::Error>(Bytes::from(
                "data: {\"id\":\"c1\",\"model\":\"gpt-mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello \"},\"finish_reason\":null}]}\n\n",
            )),
            Ok(Bytes::from(
                "data: {\"id\":\"c1\",\"model\":\"gpt-mock\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5}}\n\n",
            )),
            Ok(Bytes::from("data: [DONE]\n\n")),
        ];
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream::iter(chunks)))
            .unwrap();
    }

    Json(json!({
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "model": body.get("model").cloned().unwrap_or(json!("gpt-mock")),
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "ok-from-openai"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 12, "completion_tokens": 8, "total_tokens": 20}
    }))
    .into_response()
}

async fn mock_anthropic_messages(
    State(st): State<MockState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    st.hit_count.fetch_add(1, Ordering::SeqCst);
    st.captured_x_api_key.lock().unwrap().push(
        headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(ToOwned::to_owned),
    );
    st.captured_bodies.lock().unwrap().push(body.clone());

    if body.get("stream").and_then(Value::as_bool) == Some(true) {
        let chunks = vec![
            Ok::<Bytes, std::io::Error>(Bytes::from(
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"usage\":{\"input_tokens\":7}}}\n\n",
            )),
            Ok(Bytes::from(
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"claude-hi\"}}\n\n",
            )),
            Ok(Bytes::from(
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":3}}\n\n",
            )),
            Ok(Bytes::from(
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
            )),
        ];
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .body(Body::from_stream(stream::iter(chunks)))
            .unwrap();
    }

    Json(json!({
        "id": "msg_test",
        "type": "message",
        "role": "assistant",
        "model": body.get("model").cloned().unwrap_or(json!("claude-mock")),
        "content": [{"type": "text", "text": "ok-from-anthropic"}],
        "stop_reason": "end_turn",
        "usage": {"input_tokens": 10, "output_tokens": 6}
    }))
    .into_response()
}

async fn start_mock_upstream() -> (SocketAddr, MockState) {
    let st = MockState::default();
    let app = Router::new()
        .route("/v1/chat/completions", post(mock_openai_chat))
        .route("/v1/messages", post(mock_anthropic_messages))
        .with_state(st.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, st)
}

async fn start_gateway(
    cfg_toml_providers: &str,
    routes_toml: &str,
    allow_downgrade: bool,
    vault: Arc<MemoryVault>,
) -> (tempfile::TempDir, SocketAddr, String, Registry, Ledger, PluginSupervisor) {
    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(
        paths.capy_toml(),
        format!(
            r#"
view_mode = "two_level"
compat_mode = "strict"
[server]
host = "127.0.0.1"
port = 0
auth_required = true
[runtime]
allow_client_downgrade_header = {allow_downgrade}
ledger_flush_interval_ms = 20
ledger_batch_size = 1
"#
        ),
    )
    .unwrap();
    std::fs::write(paths.routes_toml(), routes_toml).unwrap();
    std::fs::write(
        paths.providers_dir().join("test.toml"),
        cfg_toml_providers,
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let registry = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 20, 1).unwrap();
    ledger.upsert_quota_buckets(&cfg.quota_buckets).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), registry.clone(), bus.clone()).unwrap();
    let pool = ProxyPool::new(cfg.proxies.clone());
    let dp = DataPlaneEngine::new(
        pool,
        vault as Arc<dyn CredentialVault>,
        sup.clone(),
        policy.clone(),
        ledger.clone(),
        bus.clone(),
    );
    let state = GatewayState {
        config: Arc::new(RwLock::new(GatewayConfig {
            auth_required: true,
            compat_mode: CompatMode::Strict,
            allow_client_downgrade_header: allow_downgrade,
            listen_mode: ListenMode::Local,
            lan_allowlist: vec![],
        })),
        registry: registry.clone(),
        policy,
        dataplane: dp,
        supervisor: sup.clone(),
        ledger: ledger.clone(),
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    };

    let gen = generate_token(TokenKind::Local, "test", None, None, vec![], None);
    ledger.insert_token(&gen.record).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = build_router(state);
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (tmp, addr, gen.raw_token, registry, ledger, sup)
}

#[tokio::test]
async fn passthrough_preserves_thinking_signature_and_cache_control_and_zero_plaintext_db() {
    let (up_addr, up_state) = start_mock_upstream().await;
    let vault = Arc::new(MemoryVault::new());
    let raw_secret = "sk-ultra-secret-do-not-persist-999";
    vault.set_secret("anth_cred", &SecretString::new(raw_secret)).unwrap();

    let provider_toml = format!(
        r#"
id = "anthropic"
name = "Anthropic Mock"
group = "anthropic"
protocol = "anthropic_messages"
base_url = "http://{up_addr}/v1"
endpoint_path = "/messages"
auth_header = "x-api-key"

[[accounts]]
id = "default"
credential_id = "anth_cred"
[accounts.subscription]
plan_name = "api"
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "claude-mock"
[models.pricing]
input_per_1m_usd = 3.0
output_per_1m_usd = 15.0
[models.capabilities]
streaming = true
tool_calling = true
reasoning = true
reasoning_signature = true
caching_explicit = true
"#
    );

    let (tmp, gw_addr, token, _reg, ledger, _sup) =
        start_gateway(&provider_toml, "", false, vault).await;
    let client = reqwest::Client::new();
    let body = json!({
        "model": "anthropic/claude-mock",
        "max_tokens": 128,
        "system": [{"type": "text", "text": "sys", "cache_control": {"type": "ephemeral"}}],
        "messages": [{
            "role": "assistant",
            "content": [{"type": "thinking", "thinking": "deep", "signature": "sig_abc123"}]
        }]
    });
    let resp = client
        .post(format!("http://{gw_addr}/v1/messages"))
        .header("x-api-key", &token)
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert!(resp.headers().get(HEADER_DEGRADED).is_none());

    // Upstream received injected real key + untouched signature and cache_control.
    assert_eq!(
        up_state.captured_x_api_key.lock().unwrap()[0].as_deref(),
        Some(raw_secret)
    );
    let forwarded = &up_state.captured_bodies.lock().unwrap()[0];
    assert_eq!(
        forwarded["system"][0]["cache_control"]["type"],
        "ephemeral"
    );
    assert_eq!(
        forwarded["messages"][0]["content"][0]["signature"],
        "sig_abc123"
    );

    // Wait briefly for async batch ledger flush and verify zero plaintext secret in SQLite!
    tokio::time::sleep(Duration::from_millis(80)).await;
    let summary = ledger.usage_summary(None).unwrap();
    assert_eq!(summary.len(), 1);
    assert_eq!(summary[0].input_tokens, 10);
    assert_eq!(summary[0].output_tokens, 6);

    let db_bytes = std::fs::read(CapyPaths::from_root(tmp.path()).ledger_db()).unwrap();
    let db_lossy = String::from_utf8_lossy(&db_bytes);
    assert!(!db_lossy.contains(raw_secret), "plaintext API key leaked into SQLite!");
    assert!(!db_lossy.contains(&token), "raw virtual token leaked into SQLite!");
}

#[tokio::test]
async fn cross_protocol_strict_422_vs_downgrade_with_audit_and_builtin_tool_always_422() {
    let (up_addr, _up_state) = start_mock_upstream().await;
    let vault = Arc::new(MemoryVault::new());
    vault.set_secret("oai_cred", &SecretString::new("sk-oai")).unwrap();

    let provider_toml = format!(
        r#"
id = "openai"
name = "OpenAI Mock"
group = "openai"
protocol = "openai_chat"
base_url = "http://{up_addr}/v1"
endpoint_path = "/chat/completions"
auth_header = "authorization"
auth_prefix = "Bearer "

[[accounts]]
id = "default"
credential_id = "oai_cred"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "gpt-mock"
[models.capabilities]
streaming = true
tool_calling = true
caching_implicit = true
"#
    );

    let (_tmp, gw_addr, token, _reg, ledger, _sup) =
        start_gateway(&provider_toml, "", true, vault).await;
    let client = reqwest::Client::new();

    // 1. Anthropic -> OpenAI with cache_control in Strict mode => 422.
    let req_cc = json!({
        "model": "openai/gpt-mock",
        "max_tokens": 64,
        "system": [{"type": "text", "text": "hello", "cache_control": {"type": "ephemeral"}}],
        "messages": [{"role": "user", "content": "hi"}]
    });
    let r1 = client
        .post(format!("http://{gw_addr}/v1/messages"))
        .header("x-api-key", &token)
        .json(&req_cc)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 422);

    // 2. Same request with explicit downgrade header => 200 + X-Capy-Degraded + audit log.
    let r2 = client
        .post(format!("http://{gw_addr}/v1/messages"))
        .header("x-api-key", &token)
        .header(HEADER_COMPAT, "downgrade")
        .json(&req_cc)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(
        r2.headers().get(HEADER_DEGRADED).and_then(|v| v.to_str().ok()),
        Some("cache_control_downgraded_to_implicit")
    );
    let r2_json: Value = r2.json().await.unwrap();
    assert_eq!(r2_json["content"][0]["text"], "ok-from-openai");

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(ledger.audit_count("capability_degraded").unwrap(), 1);

    // 3. Built-in web_search_preview cross-protocol => ALWAYS 422 even with downgrade header!
    let req_builtin = json!({
        "model": "openai/gpt-mock",
        "max_tokens": 64,
        "tools": [{"type": "web_search_20250305", "name": "web_search"}],
        "messages": [{"role": "user", "content": "search"}]
    });
    let r3 = client
        .post(format!("http://{gw_addr}/v1/messages"))
        .header("x-api-key", &token)
        .header(HEADER_COMPAT, "downgrade")
        .json(&req_builtin)
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 422);

    // 4. Cross-protocol streaming translation (Anthropic client -> OpenAI SSE upstream).
    let req_stream = json!({
        "model": "openai/gpt-mock",
        "max_tokens": 64,
        "stream": true,
        "messages": [{"role": "user", "content": "hi"}]
    });
    let r4 = client
        .post(format!("http://{gw_addr}/v1/messages"))
        .header("x-api-key", &token)
        .json(&req_stream)
        .send()
        .await
        .unwrap();
    assert_eq!(r4.status(), 200);
    let sse_text = r4.text().await.unwrap();
    assert!(sse_text.contains("event: message_start"));
    assert!(sse_text.contains("hello "));
    assert!(sse_text.contains("world"));
    assert!(sse_text.contains("event: message_stop"));
}

#[tokio::test]
async fn personal_subscription_blocked_from_models_and_gateway_and_post_first_byte_no_retry() {
    let (up_addr, up_state) = start_mock_upstream().await;
    let vault = Arc::new(MemoryVault::new());

    let provider_toml = format!(
        r#"
id = "subprovider"
name = "Sub Provider"
group = "subp"
protocol = "openai_chat"
base_url = "http://{up_addr}/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "personal"
[accounts.subscription]
plan_name = "personal-pro"
compliance_scope = "personal_subscription"
billing_mode = "included_in_subscription"

[[models]]
id = "secret-sub-model"
"#
    );

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(paths.providers_dir().join("sub.toml"), provider_toml).unwrap();
    std::fs::write(
        paths.providers_dir().join("api.toml"),
        format!(
            r#"
id = "oai"
name = "OAI"
group = "oai"
protocol = "openai_chat"
base_url = "http://{up_addr}/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "a1"
priority = 1
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[accounts]]
id = "a2"
priority = 2
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "gpt-stream"
"#
        ),
    )
    .unwrap();
    std::fs::write(
        paths.capy_toml(),
        "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=false\n",
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    // PersonalSubscription model MUST NOT appear in `/v1/models`!
    let projected = reg.snapshot().project_models(None);
    assert!(projected.iter().all(|m| !m.id.contains("secret-sub-model")));

    let ledger = Ledger::open(&paths.ledger_db(), 20, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    let dp = DataPlaneEngine::new(
        ProxyPool::new(cfg.proxies.clone()),
        vault,
        sup.clone(),
        policy.clone(),
        ledger.clone(),
        bus.clone(),
    );
    let router = build_router(GatewayState {
        config: Arc::new(RwLock::new(GatewayConfig {
            auth_required: false,
            compat_mode: CompatMode::Strict,
            allow_client_downgrade_header: false,
            listen_mode: ListenMode::Local,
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let client = reqwest::Client::new();
    // Direct call to personal subscription model => 403 ComplianceViolation.
    let forbidden = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({"model": "subp/secret-sub-model", "messages": [{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(forbidden.status(), 403);
    assert_eq!(
        up_state.hit_count.load(Ordering::SeqCst),
        0,
        "personal subscription leaked to upstream: {:?}",
        up_state.captured_bodies.lock().unwrap()
    );

    // Post-first-byte streaming drop => MUST hit upstream only ONCE (never retry a2)!
    *up_state.stream_drop_after_first.write().unwrap() = true;
    let stream_resp = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({"model": "oai/gpt-stream", "stream": true, "messages": [{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    let _ = stream_resp.text().await;
    assert_eq!(
        up_state.hit_count.load(Ordering::SeqCst),
        1,
        "unexpected upstream hits: {:?}",
        up_state.captured_bodies.lock().unwrap()
    );
}

#[tokio::test]
async fn plugin_supervisor_kills_and_evicts_route_within_200ms() {
    // Locate the compiled `provider-openai-compat` binary across Cargo target layouts.
    let name = if cfg!(windows) {
        "provider-openai-compat.exe"
    } else {
        "provider-openai-compat"
    };
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let plugin_bin = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .map(|root| root.join("target").join("debug").join(name))
        .expect("workspace root");
    assert!(
        plugin_bin.exists(),
        "build workspace binaries first ({})",
        plugin_bin.display()
    );

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let bus = EventBus::default();
    let sup = PluginSupervisor::new(
        SupervisorConfig {
            ping_interval: Duration::from_secs(30),
            ping_timeout: Duration::from_millis(1000),
            max_timeouts: 3,
            quarantine_crashes: 5,
            quarantine_window: Duration::from_secs(300),
        },
        reg.clone(),
        bus,
    )
    .unwrap();

    let manifest = PluginManifest {
        id: "provider-openai-compat".to_owned(),
        name: "Test OAI Plugin".to_owned(),
        version: "0.1.0".to_owned(),
        kind: PluginKind::Provider,
        tier: capy_core::DataPlaneTier::Tier1Direct,
        runtime: "native".to_owned(),
        command: plugin_bin.to_string_lossy().into_owned(),
        args: vec![],
        protocols: vec![ProtocolKind::OpenAiChat],
        permissions: Default::default(),
    };
    sup.register_and_start(manifest, tmp.path().to_path_buf(), None)
        .await
        .unwrap();

    // Verify plugin plans transport using placeholder (never raw secret).
    let plan = sup
        .plan_transport(
            "provider-openai-compat",
            &capy_core::PlanTransportRequest {
                provider_id: "openai".to_owned(),
                protocol: ProtocolKind::OpenAiChat,
                base_url: Some("http://127.0.0.1:9999/v1".to_owned()),
                endpoint_path: None,
                upstream_model: "gpt-4o-mini".to_owned(),
                credential_id: Some("openai_default".to_owned()),
                custom_headers: Default::default(),
                stream: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(plan.url, "http://127.0.0.1:9999/v1/chat/completions");
    assert_eq!(
        plan.headers.get("authorization").map(String::as_str),
        Some("Bearer {{capy:cred:openai_default}}")
    );

    // Force-kill the plugin OS process and verify eviction within 200ms after kill completes!
    let pid = sup.list_status()[0].pid.expect("plugin pid");
    let wall_start = Instant::now();
    #[cfg(windows)]
    {
        let out = std::process::Command::new("taskkill")
            .args(["/F", "/PID", &pid.to_string()])
            .output()
            .expect("taskkill");
        assert!(out.status.success(), "taskkill failed");
    }
    #[cfg(unix)]
    {
        let out = std::process::Command::new("kill")
            .args(["-9", &pid.to_string()])
            .output()
            .expect("kill");
        assert!(out.status.success(), "kill failed");
    }
    let eviction_start = Instant::now();

    while !reg.is_plugin_evicted("provider-openai-compat") {
        assert!(
            eviction_start.elapsed() < Duration::from_millis(200),
            "route eviction exceeded 200ms threshold after kill: {:?}",
            eviction_start.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    println!(
        "plugin evicted in {:?} post-kill ({:?} wall including taskkill)",
        eviction_start.elapsed(),
        wall_start.elapsed()
    );
    sup.shutdown_all().await;
}

/// Start a minimal HTTP forward proxy that counts intercepted requests and forwards absolute-URI HTTP POSTs.
async fn start_mock_http_proxy() -> (SocketAddr, Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let hits = Arc::new(AtomicUsize::new(0));
    let targets = Arc::new(Mutex::new(Vec::new()));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let hits_bg = hits.clone();
    let targets_bg = targets.clone();

    tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                break;
            };
            let hits = hits_bg.clone();
            let targets = targets_bg.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 2048];
                let header_end = loop {
                    match inbound.read(&mut chunk).await {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            buf.extend_from_slice(&chunk[..n]);
                            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                                break pos + 4;
                            }
                        }
                    }
                };
                let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
                let mut lines = head.split("\r\n");
                let req_line = lines.next().unwrap_or("");
                let mut parts = req_line.split_whitespace();
                let method = parts.next().unwrap_or("POST");
                let target_uri = parts.next().unwrap_or("").to_owned();
                let mut content_len = 0usize;
                for line in lines {
                    if let Some((k, v)) = line.split_once(':') {
                        if k.eq_ignore_ascii_case("content-length") {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                while buf.len() - header_end < content_len {
                    match inbound.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let body = buf[header_end..].to_vec();
                hits.fetch_add(1, Ordering::SeqCst);
                targets.lock().unwrap().push(target_uri.clone());

                // Forward directly to origin URL using a no-proxy client.
                let client = reqwest::Client::builder().no_proxy().build().unwrap();
                let resp = if method.eq_ignore_ascii_case("POST") {
                    client
                        .post(&target_uri)
                        .header("content-type", "application/json")
                        .body(body)
                        .send()
                        .await
                } else {
                    client.get(&target_uri).send().await
                };
                if let Ok(resp) = resp {
                    let status = resp.status();
                    let resp_bytes = resp.bytes().await.unwrap_or_default();
                    let raw = format!(
                        "HTTP/1.1 {} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        status.as_u16(),
                        status.canonical_reason().unwrap_or("OK"),
                        resp_bytes.len()
                    );
                    let _ = inbound.write_all(raw.as_bytes()).await;
                    let _ = inbound.write_all(&resp_bytes).await;
                }
            });
        }
    });

    (addr, hits, targets)
}

#[tokio::test]
async fn proxy_pool_precedence_routes_override_through_proxy_and_direct_bypasses() {
    let (up_addr, _up_state) = start_mock_upstream().await;
    let (proxy_addr, proxy_hits, proxy_targets) = start_mock_http_proxy().await;

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(
        paths.capy_toml(),
        "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=false\n",
    )
    .unwrap();
    std::fs::write(
        paths.proxies_toml(),
        format!("[proxies.local_proxy]\nurl = \"http://{proxy_addr}\"\n"),
    )
    .unwrap();
    std::fs::write(
        paths.providers_dir().join("p.toml"),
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
id = "proxied"
proxy = "local_proxy"

[[models]]
id = "direct-model"
proxy = "direct"
"#
        ),
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 20, 1).unwrap();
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
            auth_required: false,
            compat_mode: CompatMode::Strict,
            allow_client_downgrade_header: false,
            listen_mode: ListenMode::Local,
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    // 1. Model with `proxy = "local_proxy"` MUST traverse the mock HTTP proxy.
    let r1 = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({"model": "oai/proxied", "messages": [{"role":"user","content":"via proxy"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 1);
    assert_eq!(
        proxy_targets.lock().unwrap()[0],
        format!("http://{up_addr}/v1/chat/completions")
    );

    // 2. Model with `proxy = "direct"` MUST bypass the proxy completely.
    let r2 = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({"model": "oai/direct-model", "messages": [{"role":"user","content":"direct"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(proxy_hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn token_auth_revocation_session_override_and_l3_429_exhaustion_failover() {
    let (up1_addr, up1_state) = start_mock_upstream().await;
    let (up2_addr, up2_state) = start_mock_upstream().await;
    *up1_state.force_status.write().unwrap() = Some(429);

    let vault = Arc::new(MemoryVault::new());
    let providers_toml = format!(
        r#"
id = "pool"
name = "Pool"
group = "pool"
protocol = "openai_chat"
base_url = "http://{up1_addr}/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "primary"
priority = 1
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"
[[accounts.quota_buckets]]
id = "qb_primary"
kind = {{ type = "rolling_window", window_secs = 3600 }}
limit = 100.0
unit = "requests"

[[models]]
id = "m"
"#
    );
    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(
        paths.capy_toml(),
        "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=true\n",
    )
    .unwrap();
    std::fs::write(
        paths.routes_toml(),
        r#"
[routes.auto]
strategy = "priority"
candidates = ["pool/m", "backup/m"]
"#,
    )
    .unwrap();
    std::fs::write(paths.providers_dir().join("primary.toml"), providers_toml).unwrap();
    std::fs::write(
        paths.providers_dir().join("backup.toml"),
        format!(
            r#"
id = "backup"
name = "Backup"
group = "backup"
protocol = "openai_chat"
base_url = "http://{up2_addr}/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "b1"
priority = 1
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "m"
"#
        ),
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    ledger.upsert_quota_buckets(&cfg.quota_buckets).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    let dp = DataPlaneEngine::new(
        ProxyPool::new(cfg.proxies.clone()),
        vault,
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
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    // 1. Missing token => 401.
    let unauth = client
        .get(format!("http://{gw_addr}/v1/models"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 401);

    // 2. Session token with route_override = "capy/auto" fails over past 429 primary to backup.
    let sess = generate_token(
        TokenKind::Session,
        "sess-test",
        Some("capy/auto".to_owned()),
        None,
        vec![],
        None,
    );
    ledger.insert_token(&sess.record).unwrap();

    let r1 = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&sess.raw_token)
        .json(&json!({"model": "ignored-by-override", "messages": [{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), 200);
    assert_eq!(up1_state.hit_count.load(Ordering::SeqCst), 1);
    assert_eq!(up2_state.hit_count.load(Ordering::SeqCst), 1);

    // 3. Wait for async L3 exhaustion flush -> second request MUST skip primary completely!
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(ledger.is_subscription_exhausted("sub:pool:primary"));
    let r2 = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&sess.raw_token)
        .json(&json!({"model": "ignored-by-override", "messages": [{"role":"user","content":"hi2"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), 200);
    assert_eq!(up1_state.hit_count.load(Ordering::SeqCst), 1);
    assert_eq!(up2_state.hit_count.load(Ordering::SeqCst), 2);

    // 4. Revoked token => 401.
    assert!(ledger.revoke_token(&sess.record.id).unwrap());
    let r3 = client
        .get(format!("http://{gw_addr}/v1/models"))
        .bearer_auth(&sess.raw_token)
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), 401);

    // 5. Remote token allowed_models enforcement => 403 on disallowed model.
    let remote = generate_token(
        TokenKind::Remote,
        "remote-test",
        None,
        None,
        vec!["backup/m".to_owned()],
        None,
    );
    ledger.insert_token(&remote.record).unwrap();
    let r4 = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&remote.raw_token)
        .json(&json!({"model": "pool/m", "messages": [{"role":"user","content":"no"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(r4.status(), 403);
}

#[tokio::test]
async fn stateful_previous_response_id_rejected_cross_protocol() {
    let (up_addr, _up_state) = start_mock_upstream().await;
    let vault = Arc::new(MemoryVault::new());
    let provider_toml = format!(
        r#"
id = "anthropic"
name = "Anth"
group = "anthropic"
protocol = "anthropic_messages"
base_url = "http://{up_addr}/v1"
endpoint_path = "/messages"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "claude-mock"
[models.capabilities]
stateful_responses = true
"#
    );
    let (_tmp, gw_addr, token, _reg, _ledger, _sup) =
        start_gateway(&provider_toml, "", true, vault).await;
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .bearer_auth(&token)
        .header(HEADER_COMPAT, "downgrade")
        .json(&json!({
            "model": "anthropic/claude-mock",
            "previous_response_id": "resp_123",
            "messages": [{"role": "user", "content": "follow up"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 422);
}
