use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use capy_core::{
    CapyPaths, CompatMode, ListenMode, LoadedConfig, PluginKind, PluginManifest, QuotaBucket,
    QuotaBucketKind, QuotaConfidence, QuotaUnit, TokenKind, HEADER_COMPAT, HEADER_DEGRADED,
};
use capy_dataplane::{DataPlaneEngine, ProxyPool};
use capy_gateway::{build_router, GatewayConfig, GatewayState, TokenRateLimiter};
use capy_kernel::{
    generate_token, EventBus, Ledger, LedgerEvent, MemoryVault, PolicyGuard, Registry, UsageEvent,
};
use capy_supervisor::{PluginSupervisor, SupervisorConfig};
use chrono::Utc;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

#[derive(Clone, Default)]
struct MockState {
    hits: Arc<AtomicUsize>,
    fail_500: Arc<RwLock<bool>>,
}

async fn mock_openai_chat(State(st): State<MockState>, Json(body): Json<Value>) -> Response {
    st.hits.fetch_add(1, Ordering::SeqCst);
    if *st.fail_500.read().unwrap() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "boom").into_response();
    }
    Json(json!({
        "id": "chatcmpl-p2",
        "object": "chat.completion",
        "model": body.get("model").cloned().unwrap_or(json!("gpt-m")),
        "choices": [{
            "index": 0,
            "message": {"role": "assistant", "content": "translated-ok"},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 11, "completion_tokens": 4, "total_tokens": 15}
    }))
    .into_response()
}

async fn mock_openai_responses(State(st): State<MockState>, Json(body): Json<Value>) -> Response {
    st.hits.fetch_add(1, Ordering::SeqCst);
    if *st.fail_500.read().unwrap() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "upstream-500").into_response();
    }
    Json(json!({
        "id": "resp_ok",
        "object": "response",
        "model": body.get("model").cloned().unwrap_or(json!("gpt-resp")),
        "status": "completed",
        "output": [{
            "type": "message",
            "role": "assistant",
            "content": [{"type": "output_text", "text": "responses-passthrough-ok"}]
        }],
        "usage": {"input_tokens": 8, "output_tokens": 3, "total_tokens": 11}
    }))
    .into_response()
}

#[tokio::test]
async fn openai_responses_and_gemini_translation_and_stateful_sticky_no_failover() {
    let st1 = MockState::default();
    let st2 = MockState::default();
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let app1 = Router::new()
        .route("/v1/chat/completions", post(mock_openai_chat))
        .route("/v1/responses", post(mock_openai_responses))
        .with_state(st1.clone());
    tokio::spawn(async move { axum::serve(l1, app1).await.unwrap() });

    let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a2 = l2.local_addr().unwrap();
    let app2 = Router::new()
        .route("/v1/responses", post(mock_openai_responses))
        .with_state(st2.clone());
    tokio::spawn(async move { axum::serve(l2, app2).await.unwrap() });

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    std::fs::write(paths.capy_toml(), "[server]\nhost=\"127.0.0.1\"\nport=0\nauth_required=true\n").unwrap();
    std::fs::write(
        paths.routes_toml(),
        r#"
[routes.resp_pool]
strategy = "priority"
candidates = ["r1/gpt-resp", "r2/gpt-resp"]
"#,
    )
    .unwrap();
    std::fs::write(
        paths.providers_dir().join("oai.toml"),
        format!(
            r#"
id = "oai"
name = "OAI"
group = "oai"
protocol = "openai_chat"
base_url = "http://{a1}/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "gpt-m"
[models.capabilities]
streaming = true
tool_calling = true
reasoning = true
"#
        ),
    )
    .unwrap();
    std::fs::write(
        paths.providers_dir().join("r1.toml"),
        format!(
            r#"
id = "r1"
name = "R1"
group = "r1"
protocol = "openai_responses"
base_url = "http://{a1}/v1"
endpoint_path = "/responses"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "gpt-resp"
[models.capabilities]
stateful_responses = true
"#
        ),
    )
    .unwrap();
    std::fs::write(
        paths.providers_dir().join("r2.toml"),
        format!(
            r#"
id = "r2"
name = "R2"
group = "r2"
protocol = "openai_responses"
base_url = "http://{a2}/v1"
endpoint_path = "/responses"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"

[[models]]
id = "gpt-resp"
[models.capabilities]
stateful_responses = true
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
            allow_client_downgrade_header: true,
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
    let tok = generate_token(TokenKind::Local, "p2", None, None, vec![], None);
    ledger.insert_token(&tok.record).unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    // 1. OpenAI Responses -> OpenAI Chat cross-protocol translation.
    let r_trans = client
        .post(format!("http://{gw_addr}/v1/responses"))
        .bearer_auth(&tok.raw_token)
        .json(&json!({"model": "oai/gpt-m", "input": "hello responses"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_trans.status(), 200);
    let r_trans_json: Value = r_trans.json().await.unwrap();
    assert_eq!(r_trans_json["object"], "response");
    assert_eq!(r_trans_json["output"][0]["content"][0]["text"], "translated-ok");

    // 2. Gemini with x-goog-api-key + thoughtSignature: strict 422, downgrade 200 + X-Capy-Degraded.
    let gem_body = json!({
        "contents": [{
            "role": "model",
            "parts": [{"thought": true, "text": "hmm", "thoughtSignature": "tsig_1"}]
        }, {
            "role": "user",
            "parts": [{"text": "answer"}]
        }]
    });
    let g_strict = client
        .post(format!("http://{gw_addr}/v1/g/oai/v1beta/models/gpt-m:generateContent"))
        .header("x-goog-api-key", &tok.raw_token)
        .json(&gem_body)
        .send()
        .await
        .unwrap();
    assert_eq!(g_strict.status(), 422);

    let g_deg = client
        .post(format!("http://{gw_addr}/v1/g/oai/v1beta/models/gpt-m:generateContent"))
        .header("x-goog-api-key", &tok.raw_token)
        .header(HEADER_COMPAT, "downgrade")
        .json(&gem_body)
        .send()
        .await
        .unwrap();
    assert_eq!(g_deg.status(), 200);
    assert_eq!(
        g_deg.headers().get(HEADER_DEGRADED).and_then(|v| v.to_str().ok()),
        Some("reasoning_signature_stripped")
    );
    let g_json: Value = g_deg.json().await.unwrap();
    assert_eq!(g_json["candidates"][0]["content"]["parts"][0]["text"], "translated-ok");

    // 3. Stateful `previous_response_id` locks to primary r1 and MUST NOT fail over to r2 on 500!
    *st1.fail_500.write().unwrap() = true;
    let r_sticky = client
        .post(format!("http://{gw_addr}/v1/responses"))
        .bearer_auth(&tok.raw_token)
        .json(&json!({
            "model": "capy/resp_pool",
            "previous_response_id": "resp_prev_1",
            "input": "continue"
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r_sticky.status(), 500);
    assert_eq!(st2.hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn rolling_window_l1_l2_l3_calibration_and_recovery() {
    let ledger = Ledger::open_in_memory(10, 1).unwrap();
    let now = Utc::now();
    // Bucket 1: 5h rolling window with 100 request limit.
    let b_roll = QuotaBucket {
        id: "qb_5h".to_owned(),
        subscription_id: "sub:p:a".to_owned(),
        kind: QuotaBucketKind::RollingWindow { window_secs: 18000 },
        limit: Some(100.0),
        used: 0.0,
        remaining: Some(100.0),
        unit: QuotaUnit::Requests,
        confidence: QuotaConfidence::Estimated,
        reset_at: None,
        updated_at: now,
    };
    // Bucket 2: L3 Exhausted with expired reset_at -> MUST recover to L2 Estimated!
    let b_expired = QuotaBucket {
        id: "qb_exp".to_owned(),
        subscription_id: "sub:p:b".to_owned(),
        kind: QuotaBucketKind::RollingWindow { window_secs: 3600 },
        limit: Some(50.0),
        used: 50.0,
        remaining: Some(0.0),
        unit: QuotaUnit::Requests,
        confidence: QuotaConfidence::Exhausted,
        reset_at: Some(now - chrono::Duration::seconds(10)),
        updated_at: now,
    };
    ledger.upsert_quota_buckets(&[b_roll, b_expired]).unwrap();
    // Mark b_expired as exhausted in DB (upsert preserves existing exhaustion; write via event).
    ledger.flush_events_sync(&[
        LedgerEvent::QuotaExhausted {
            subscription_id: "sub:p:b".to_owned(),
            reset_at: Some(now - chrono::Duration::seconds(10)),
            at: now,
        },
        LedgerEvent::Usage(UsageEvent {
            request_id: "r_in_window".to_owned(),
            ts: now - chrono::Duration::seconds(60),
            provider_id: "p".to_owned(),
            account_id: "a".to_owned(),
            subscription_id: "sub:p:a".to_owned(),
            model_id: "p/m".to_owned(),
            protocol_in: "openai_chat".to_owned(),
            protocol_out: "openai_chat".to_owned(),
            status_code: 200,
            input_tokens: 100,
            output_tokens: 50,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            reasoning_tokens: 0,
            cost_usd: 0.01,
            latency_ms: 10,
            ttft_ms: None,
            token_id: None,
            degraded_reason: None,
            confidence: QuotaConfidence::Estimated,
        }),
        LedgerEvent::Usage(UsageEvent {
            request_id: "r_outside_window".to_owned(),
            ts: now - chrono::Duration::seconds(25000),
            provider_id: "p".to_owned(),
            account_id: "a".to_owned(),
            subscription_id: "sub:p:a".to_owned(),
            model_id: "p/m".to_owned(),
            protocol_in: "openai_chat".to_owned(),
            protocol_out: "openai_chat".to_owned(),
            status_code: 200,
            input_tokens: 100,
            output_tokens: 50,
            cache_read_tokens: 0,
            cache_write_tokens: 0,
            reasoning_tokens: 0,
            cost_usd: 0.01,
            latency_ms: 10,
            ttft_ms: None,
            token_id: None,
            degraded_reason: None,
            confidence: QuotaConfidence::Estimated,
        }),
    ]).unwrap();

    let calibrated = ledger.calibrate_quota_buckets().unwrap();
    let qb_5h = calibrated.iter().find(|b| b.id == "qb_5h").unwrap();
    assert_eq!(qb_5h.used, 1.0); // only the event inside 5h window!
    assert_eq!(qb_5h.remaining, Some(99.0));

    let qb_exp = calibrated.iter().find(|b| b.id == "qb_exp").unwrap();
    assert_eq!(qb_exp.confidence, QuotaConfidence::Estimated);
    assert_eq!(qb_exp.remaining, Some(50.0));
}

#[tokio::test]
async fn agent_gateway_lists_real_adapter_and_persists_session_lifecycle() {
    let name = if cfg!(windows) {
        "agent-codex.exe"
    } else {
        "agent-codex"
    };
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let plugin_bin = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .map(|root| root.join("target").join("debug").join(name))
        .expect("workspace root");
    if !plugin_bin.exists() {
        eprintln!("skipping agent gateway live test: build workspace first ({})", plugin_bin.display());
        return;
    }

    let tmp = tempfile::tempdir().unwrap();
    let paths = CapyPaths::from_root(tmp.path());
    paths.ensure_dirs().unwrap();
    let cfg = LoadedConfig::load(&paths).unwrap();
    let reg = Registry::from_config(&cfg);
    let ledger = Ledger::open(&paths.ledger_db(), 10, 1).unwrap();
    let bus = EventBus::default();
    let policy = PolicyGuard::new(3, 30, 0.8);
    let sup = PluginSupervisor::new(SupervisorConfig::default(), reg.clone(), bus.clone()).unwrap();
    sup.register_and_start(
        PluginManifest {
            id: "agent-codex".to_owned(),
            name: "Codex Adapter".to_owned(),
            version: "0.1.0".to_owned(),
            kind: PluginKind::AgentAdapter,
            tier: capy_core::DataPlaneTier::Tier3Managed,
            runtime: "native".to_owned(),
            command: plugin_bin.to_string_lossy().into_owned(),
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
        ledger: ledger.clone(),
        event_bus: bus,
        rate_limiter: TokenRateLimiter::new(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    // 1. Agent Gateway exposes codex with capabilities; Model Gateway `/v1/models` does NOT!
    let agents: Value = client
        .get(format!("http://{gw_addr}/v1/agents"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(agents["data"][0]["id"], "codex");
    assert_eq!(agents["data"][0]["capabilities"]["resume"], true);

    let models: Value = client
        .get(format!("http://{gw_addr}/v1/models"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(models["data"].as_array().unwrap().is_empty());

    // 2. Create -> Persist in SQLite -> Resume -> Close session.
    let created: Value = client
        .post(format!("http://{gw_addr}/v1/agents/sessions"))
        .json(&json!({"agent_id": "codex", "cwd": tmp.path().to_string_lossy()}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let sid = created["session"]["session_id"].as_str().unwrap().to_owned();
    assert!(ledger.get_agent_session(&sid).unwrap().is_some());

    let resumed = client
        .post(format!("http://{gw_addr}/v1/agents/sessions/{sid}/resume"))
        .send()
        .await
        .unwrap();
    assert_eq!(resumed.status(), 200);

    let closed = client
        .delete(format!("http://{gw_addr}/v1/agents/sessions/{sid}"))
        .send()
        .await
        .unwrap();
    assert_eq!(closed.status(), 200);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        ledger.get_agent_session(&sid).unwrap().unwrap().status,
        capy_core::AgentSessionStatus::Closed
    );

    sup.shutdown_all().await;
}
