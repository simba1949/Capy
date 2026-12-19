use axum::extract::State;
use axum::http::{header, HeaderMap};
use axum::routing::post;
use axum::{Json, Router};
use capy_core::{
    CapyPaths, CompatMode, DataPlaneTier, ListenMode, LoadedConfig, PluginKind, PluginManifest,
    ProtocolKind, SecretString,
};
use capy_dataplane::{DataPlaneEngine, ProxyPool};
use capy_gateway::{build_router, GatewayConfig, GatewayState, TokenRateLimiter};
use capy_kernel::{
    CredentialVault, EventBus, Ledger, MemoryVault, PolicyGuard, Registry,
};
use capy_supervisor::{is_loopback_bridge_url, PluginSupervisor, SupervisorConfig};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

fn built_plugin_bin(name: &str) -> PathBuf {
    let exe = if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_owned()
    };
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .map(|root| root.join("target").join("debug").join(exe))
        .expect("workspace root")
}

#[derive(Clone, Default)]
struct Capture {
    headers: Arc<Mutex<Vec<HeaderMap>>>,
    bodies: Arc<Mutex<Vec<Value>>>,
    hits: Arc<AtomicUsize>,
}

#[tokio::test]
async fn tier2a_vertex_hook_transforms_request_before_secret_injection() {
    let bin = built_plugin_bin("provider-vertex");
    if !bin.exists() {
        eprintln!("skipping tier2a test: build workspace first");
        return;
    }

    let cap = Capture::default();
    let cap_bg = cap.clone();
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let up_app = Router::new().route(
        "/v1/models/gemini-2.5-pro:generateContent",
        post(move |headers: HeaderMap, Json(body): Json<Value>| {
            let cap = cap_bg.clone();
            async move {
                cap.headers.lock().unwrap().push(headers);
                cap.bodies.lock().unwrap().push(body);
                cap.hits.fetch_add(1, Ordering::SeqCst);
                Json(json!({
                    "candidates": [{"content": {"role": "model", "parts": [{"text": "vertex-ok"}]}, "finishReason": "STOP"}],
                    "usageMetadata": {"promptTokenCount": 4, "candidatesTokenCount": 2}
                }))
            }
        }),
    );
    tokio::spawn(async move { axum::serve(up_listener, up_app).await.unwrap() });

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(paths.capy_toml(), "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=false\n").unwrap();
    std::fs::write(
        paths.providers_dir().join("vertex.toml"),
        format!(
            r#"
id = "vertex"
name = "Vertex"
group = "vertex"
protocol = "gemini"
plugin = "provider-vertex"
base_url = "http://{up_addr}/v1"

[[accounts]]
id = "default"
credential_id = "vertex_tok"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "gemini-2.5-pro"
tier = "tier2_a_hook"
"#
        ),
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    sup.register_and_start(
        PluginManifest {
            id: "provider-vertex".to_owned(),
            name: "Vertex".to_owned(),
            version: "0.1.0".to_owned(),
            kind: PluginKind::Provider,
            tier: DataPlaneTier::Tier2AHook,
            runtime: "native".to_owned(),
            command: bin.to_string_lossy().into_owned(),
            args: vec![],
            protocols: vec![ProtocolKind::Gemini],
            permissions: Default::default(),
        },
        tmp.path().to_path_buf(),
        None,
    )
    .await
    .unwrap();

    let vault = Arc::new(MemoryVault::new());
    vault.set_secret("vertex_tok", &SecretString::new("ya29.real-secret")).unwrap();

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
        supervisor: sup.clone(),
        ledger,
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = client
        .post(format!("http://{gw_addr}/v1/g/vertex/v1beta/models/gemini-2.5-pro:generateContent"))
        .json(&json!({"contents": [{"role": "user", "parts": [{"text": "hi"}]}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(cap.hits.load(Ordering::SeqCst), 1);
    let hdrs = &cap.headers.lock().unwrap()[0];
    assert_eq!(
        hdrs.get("x-capy-tier2a-plugin").and_then(|v| v.to_str().ok()),
        Some("provider-vertex")
    );
    assert_eq!(
        hdrs.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()),
        Some("Bearer ya29.real-secret")
    );
    assert_eq!(
        cap.bodies.lock().unwrap()[0]["labels"]["capy_gateway"],
        "vertex_tier2a"
    );
    sup.shutdown_all().await;
}

#[tokio::test]
async fn tier2b_bedrock_bridge_enforces_256bit_token_and_loopback_only() {
    assert!(is_loopback_bridge_url("http://127.0.0.1:12345/invoke"));
    assert!(is_loopback_bridge_url("http://[::1]:12345/invoke"));
    assert!(!is_loopback_bridge_url("http://example.com:8080/invoke"));
    assert!(!is_loopback_bridge_url("https://10.0.0.1:443/invoke"));

    let bin = built_plugin_bin("provider-bedrock");
    if !bin.exists() {
        eprintln!("skipping tier2b test: build workspace first");
        return;
    }

    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    let up_app = Router::new().route(
        "/converse",
        post(|| async {
            Json(json!({
                "id": "chatcmpl-br",
                "object": "chat.completion",
                "model": "bedrock-m",
                "choices": [{"index": 0, "message": {"role": "assistant", "content": "bedrock-ok"}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2}
            }))
        }),
    );
    tokio::spawn(async move { axum::serve(up_listener, up_app).await.unwrap() });

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(paths.capy_toml(), "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=false\n").unwrap();
    std::fs::write(
        paths.providers_dir().join("bedrock.toml"),
        format!(
            r#"
id = "bedrock"
name = "Bedrock"
group = "bedrock"
protocol = "openai_chat"
plugin = "provider-bedrock"
base_url = "http://{up_addr}/converse"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "claude"
tier = "tier2_b_bridge"
"#
        ),
    )
    .unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    sup.register_and_start(
        PluginManifest {
            id: "provider-bedrock".to_owned(),
            name: "Bedrock".to_owned(),
            version: "0.1.0".to_owned(),
            kind: PluginKind::Provider,
            tier: DataPlaneTier::Tier2BBridge,
            runtime: "native".to_owned(),
            command: bin.to_string_lossy().into_owned(),
            args: vec![],
            protocols: vec![ProtocolKind::OpenAiChat],
            permissions: Default::default(),
        },
        tmp.path().to_path_buf(),
        None,
    )
    .await
    .unwrap();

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
        supervisor: sup.clone(),
        ledger,
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    // 1. Gateway automatically authenticates with CSPRNG 256-bit bridge token => 200.
    let resp = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({"model": "bedrock/claude", "messages": [{"role":"user","content":"hi"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(body["choices"][0]["message"]["content"], "bedrock-ok");

    // 2. Direct call to bridge WITHOUT valid X-Capy-Bridge-Token MUST return 403!
    let (bridge_info, tok) = sup
        .ensure_bridge(
            "provider-bedrock",
            "bedrock",
            ProtocolKind::OpenAiChat,
            Some(format!("http://{up_addr}/converse")),
            "claude".to_owned(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(tok.len(), 64);
    let unauth = client
        .post(&bridge_info.endpoint_url)
        .json(&json!({"hello": "world"}))
        .send()
        .await
        .unwrap();
    assert_eq!(unauth.status(), 403);

    sup.shutdown_all().await;
}

#[tokio::test]
async fn custom_router_plugin_ranks_only_compliant_candidates() {
    let bin = built_plugin_bin("router-example");
    if !bin.exists() {
        eprintln!("skipping router plugin test: build workspace first");
        return;
    }

    let expensive_hits = Arc::new(AtomicUsize::new(0));
    let cheap_hits = Arc::new(AtomicUsize::new(0));
    let sub_hits = Arc::new(AtomicUsize::new(0));

    let e_bg = expensive_hits.clone();
    let l_exp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_exp = l_exp.local_addr().unwrap();
    tokio::spawn(async move {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |State(h): State<Arc<AtomicUsize>>| async move {
                h.fetch_add(1, Ordering::SeqCst);
                Json(json!({"id":"e","object":"chat.completion","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"exp"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}))
            }),
        ).with_state(e_bg);
        axum::serve(l_exp, app).await.unwrap();
    });

    let c_bg = cheap_hits.clone();
    let l_chp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_chp = l_chp.local_addr().unwrap();
    tokio::spawn(async move {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |State(h): State<Arc<AtomicUsize>>| async move {
                h.fetch_add(1, Ordering::SeqCst);
                Json(json!({"id":"c","object":"chat.completion","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"cheap"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}))
            }),
        ).with_state(c_bg);
        axum::serve(l_chp, app).await.unwrap();
    });

    let s_bg = sub_hits.clone();
    let l_sub = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a_sub = l_sub.local_addr().unwrap();
    tokio::spawn(async move {
        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |State(h): State<Arc<AtomicUsize>>| async move {
                h.fetch_add(1, Ordering::SeqCst);
                Json(json!({"id":"s","object":"chat.completion","model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"sub"},"finish_reason":"stop"}]}))
            }),
        ).with_state(s_bg);
        axum::serve(l_sub, app).await.unwrap();
    });

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(paths.capy_toml(), "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=false\n").unwrap();
    std::fs::write(
        paths.routes_toml(),
        r#"
[routes.custom_pick]
strategy = "custom"
candidates = ["exp/m", "chp/m", "subp/m"]
"#,
    )
    .unwrap();
    std::fs::write(
        paths.providers_dir().join("exp.toml"),
        format!("id=\"exp\"\nname=\"E\"\ngroup=\"exp\"\nprotocol=\"openai_chat\"\nbase_url=\"http://{a_exp}/v1\"\nendpoint_path=\"/chat/completions\"\n[[accounts]]\nid=\"a\"\npriority=1\n[accounts.subscription]\ncompliance_scope=\"api_billing\"\nbilling_mode=\"pay_as_you_go\"\n[[models]]\nid=\"m\"\n[models.pricing]\ninput_per_1m_usd=10.0\noutput_per_1m_usd=30.0\n"),
    ).unwrap();
    std::fs::write(
        paths.providers_dir().join("chp.toml"),
        format!("id=\"chp\"\nname=\"C\"\ngroup=\"chp\"\nprotocol=\"openai_chat\"\nbase_url=\"http://{a_chp}/v1\"\nendpoint_path=\"/chat/completions\"\n[[accounts]]\nid=\"a\"\npriority=50\n[accounts.subscription]\ncompliance_scope=\"api_billing\"\nbilling_mode=\"pay_as_you_go\"\n[[models]]\nid=\"m\"\n[models.pricing]\ninput_per_1m_usd=0.1\noutput_per_1m_usd=0.2\n"),
    ).unwrap();
    std::fs::write(
        paths.providers_dir().join("subp.toml"),
        format!("id=\"subp\"\nname=\"S\"\ngroup=\"subp\"\nprotocol=\"openai_chat\"\nbase_url=\"http://{a_sub}/v1\"\nendpoint_path=\"/chat/completions\"\n[[accounts]]\nid=\"a\"\npriority=1\n[accounts.subscription]\ncompliance_scope=\"personal_subscription\"\nbilling_mode=\"included_in_subscription\"\n[[models]]\nid=\"m\"\n[models.pricing]\ninput_per_1m_usd=0.0\noutput_per_1m_usd=0.0\n"),
    ).unwrap();

    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    sup.register_and_start(
        PluginManifest {
            id: "router-example".to_owned(),
            name: "Router".to_owned(),
            version: "0.1.0".to_owned(),
            kind: PluginKind::Router,
            tier: DataPlaneTier::Tier1Direct,
            runtime: "native".to_owned(),
            command: bin.to_string_lossy().into_owned(),
            args: vec![],
            protocols: vec![],
            permissions: Default::default(),
        },
        tmp.path().to_path_buf(),
        None,
    )
    .await
    .unwrap();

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
        supervisor: sup.clone(),
        ledger,
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let resp = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({"model": "capy/custom_pick", "messages": [{"role":"user","content":"route"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    // Router picked cheapest compliant API (`chp`), NEVER `subp` (personal subscription) and NOT `exp`!
    assert_eq!(cheap_hits.load(Ordering::SeqCst), 1);
    assert_eq!(expensive_hits.load(Ordering::SeqCst), 0);
    assert_eq!(sub_hits.load(Ordering::SeqCst), 0);

    sup.shutdown_all().await;
}
