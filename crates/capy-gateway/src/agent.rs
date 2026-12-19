//! Agent Gateway HTTP endpoints (`/v1/agents/*`) — STRICTLY isolated from Model Gateway.
//! Handles ACP / official subscription native agents, persistent SQLite session mapping,
//! unified SSE event streaming, and HITL permission arbitration.

use crate::http::{authenticate, error_response, GatewayState};
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use capy_core::{
    AgentEvent, AgentSessionCreateRequest, AgentSessionRecord, AgentSessionResumeRequest,
    AgentSessionStatus, AgentTurnRequest, CapyError, PermissionDecision, PermissionPolicy,
    ProtocolKind, QuotaConfidence, TokenKind,
};

fn authenticate_agent(
    state: &GatewayState,
    headers: &HeaderMap,
) -> Result<Option<capy_kernel::TokenRecord>, Response> {
    let tok = authenticate(state, headers)?;
    // SPEC §8.2: Remote tokens are forbidden from high-risk Agent Gateway tools unless explicitly allowed.
    if let Some(rec) = &tok {
        if rec.kind == TokenKind::Remote && !rec.allow_agents {
            return Err(error_response(
                ProtocolKind::OpenAiChat,
                "",
                CapyError::Forbidden(
                    "remote token is forbidden from accessing Agent Gateway".to_owned(),
                ),
            ));
        }
    }
    Ok(tok)
}
use capy_kernel::{LedgerEvent, UsageEvent};
use chrono::Utc;
use serde::Deserialize;
use serde_json::{json, Value};
use tokio_stream::wrappers::ReceiverStream;

pub fn agent_routes() -> Router<GatewayState> {
    Router::new()
        .route("/v1/agents", get(list_agents))
        .route("/v1/agents/sessions", get(list_sessions).post(create_session))
        .route(
            "/v1/agents/sessions/{session_id}",
            get(get_session).delete(close_session),
        )
        .route("/v1/agents/sessions/{session_id}/resume", post(resume_session))
        .route("/v1/agents/sessions/{session_id}/turns", post(submit_turn))
        .route("/v1/agents/sessions/{session_id}/cancel", post(cancel_turn))
        .route(
            "/v1/agents/sessions/{session_id}/permissions/{request_id}",
            post(reply_permission),
        )
}

fn resolve_plugin_for_agent(state: &GatewayState, agent_id: &str) -> Option<String> {
    let snap = state.registry.snapshot();
    if let Some(na) = snap.native_agents.get(agent_id) {
        return Some(na.adapter.clone());
    }
    let candidate = format!("agent-{agent_id}");
    if state.supervisor.has_plugin(&candidate) {
        return Some(candidate);
    }
    if state.supervisor.has_plugin(agent_id) {
        return Some(agent_id.to_owned());
    }
    None
}

async fn list_agents(State(state): State<GatewayState>, headers: HeaderMap) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let snap = state.registry.snapshot();
    let mut agents = Vec::new();
    for na in snap.native_agents.values() {
        let caps = state.supervisor.agent_capabilities(&na.adapter).await.ok();
        agents.push(json!({
            "id": na.id,
            "group": na.group,
            "adapter": na.adapter,
            "channel": "agent_gateway",
            "capabilities": caps,
        }));
    }
    for pid in state.supervisor.list_agent_plugin_ids() {
        let already = snap.native_agents.values().any(|na| na.adapter == pid);
        if !already {
            let caps = state.supervisor.agent_capabilities(&pid).await.ok();
            let short = pid.strip_prefix("agent-").unwrap_or(&pid);
            agents.push(json!({
                "id": short,
                "group": short,
                "adapter": pid,
                "channel": "agent_gateway",
                "capabilities": caps,
            }));
        }
    }
    Json(json!({"object": "list", "data": agents})).into_response()
}

async fn list_sessions(State(state): State<GatewayState>, headers: HeaderMap) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    match state.ledger.list_agent_sessions() {
        Ok(sessions) => Json(json!({"sessions": sessions})).into_response(),
        Err(e) => error_response(ProtocolKind::OpenAiChat, "", e),
    }
}

async fn get_session(
    State(state): State<GatewayState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    match state.ledger.get_agent_session(&session_id) {
        Ok(Some(rec)) => Json(rec).into_response(),
        Ok(None) => error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("agent session '{session_id}' not found")),
        ),
        Err(e) => error_response(ProtocolKind::OpenAiChat, "", e),
    }
}

async fn create_session(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    Json(req): Json<AgentSessionCreateRequest>,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let Some(plugin_id) = resolve_plugin_for_agent(&state, &req.agent_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("no agent adapter plugin found for '{}'", req.agent_id)),
        );
    };
    match state.supervisor.agent_session_create(&plugin_id, &req).await {
        Ok(val) => {
            let session_id = val
                .get("session_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let native_id = val
                .get("native_session_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let now = Utc::now();
            let rec = AgentSessionRecord {
                session_id: session_id.clone(),
                agent_id: req.agent_id,
                native_session_id: native_id.clone(),
                cwd: req.cwd,
                status: AgentSessionStatus::Active,
                created_at: now,
                updated_at: now,
            };
            if let Err(e) = state.ledger.upsert_agent_session(&rec) {
                return error_response(ProtocolKind::OpenAiChat, "", e);
            }
            (
                StatusCode::CREATED,
                Json(json!({
                    "session": rec,
                    "capabilities": val.get("capabilities").cloned().unwrap_or(Value::Null),
                })),
            )
                .into_response()
        }
        Err(e) => error_response(ProtocolKind::OpenAiChat, "", e),
    }
}

async fn resume_session(
    State(state): State<GatewayState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let rec = match state.ledger.get_agent_session(&session_id) {
        Ok(Some(r)) => r,
        Ok(None) => {
            return error_response(
                ProtocolKind::OpenAiChat,
                "",
                CapyError::NotFound(format!("session '{session_id}' not found")),
            );
        }
        Err(e) => return error_response(ProtocolKind::OpenAiChat, "", e),
    };
    let Some(plugin_id) = resolve_plugin_for_agent(&state, &rec.agent_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("adapter for '{}' not running", rec.agent_id)),
        );
    };
    let req = AgentSessionResumeRequest {
        agent_id: rec.agent_id.clone(),
        session_id: rec.session_id.clone(),
        native_session_id: rec.native_session_id.clone(),
        cwd: rec.cwd.clone(),
        mcp_servers: vec![],
        command_override: None,
    };
    match state.supervisor.agent_session_resume(&plugin_id, &req).await {
        Ok(val) => {
            let _ = state
                .ledger
                .update_agent_session_status(&session_id, AgentSessionStatus::Active);
            Json(val).into_response()
        }
        Err(e) => error_response(ProtocolKind::OpenAiChat, "", e),
    }
}

#[derive(Deserialize)]
struct TurnInput {
    prompt: String,
    #[serde(default)]
    permission_policy: PermissionPolicy,
}

async fn submit_turn(
    State(state): State<GatewayState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
    Json(input): Json<TurnInput>,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let rec = match state.ledger.get_agent_session(&session_id) {
        Ok(Some(r)) => r,
        Ok(None) => {
            return error_response(
                ProtocolKind::OpenAiChat,
                "",
                CapyError::NotFound(format!("session '{session_id}' not found")),
            );
        }
        Err(e) => return error_response(ProtocolKind::OpenAiChat, "", e),
    };
    let Some(plugin_id) = resolve_plugin_for_agent(&state, &rec.agent_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("adapter for '{}' not running", rec.agent_id)),
        );
    };

    let mut rx_events = state.supervisor.subscribe_agent_events();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(64);
    let sup = state.supervisor.clone();
    let ledger = state.ledger.clone();
    let agent_id = rec.agent_id.clone();
    let sid = rec.session_id.clone();
    let req = AgentTurnRequest {
        session_id: rec.session_id,
        native_session_id: rec.native_session_id,
        prompt: input.prompt,
        permission_policy: input.permission_policy,
    };

    // Submit turn in background so SSE streams live events and HITL permission requests concurrently!
    let turn_sup = sup.clone();
    let turn_sid = sid.clone();
    let turn_agent = agent_id.clone();
    tokio::spawn(async move {
        if let Err(e) = turn_sup.agent_turn_submit(&plugin_id, &req).await {
            turn_sup.emit_synthetic_agent_event(
                &turn_agent,
                &turn_sid,
                AgentEvent::Error {
                    session_id: turn_sid.clone(),
                    message: e.to_string(),
                },
            );
        }
    });

    tokio::spawn(async move {
        while let Ok(notif) = rx_events.recv().await {
            if notif.session_id != sid {
                continue;
            }
            // Record L1 Exact usage frames reported by native subscription agents into SQLite ledger.
            if let AgentEvent::Usage { usage, exact, .. } = &notif.event {
                ledger.record(LedgerEvent::Usage(UsageEvent {
                    request_id: format!("agent_{}", sid),
                    ts: Utc::now(),
                    provider_id: agent_id.clone(),
                    account_id: "subscription".to_owned(),
                    subscription_id: format!("sub:agent:{agent_id}"),
                    model_id: format!("{agent_id}/native"),
                    protocol_in: "acp".to_owned(),
                    protocol_out: "acp".to_owned(),
                    status_code: 200,
                    input_tokens: usage.input_tokens,
                    output_tokens: usage.output_tokens,
                    cache_read_tokens: usage.cache_read_tokens,
                    cache_write_tokens: usage.cache_write_tokens,
                    reasoning_tokens: usage.reasoning_tokens,
                    cost_usd: 0.0,
                    latency_ms: 0,
                    ttft_ms: None,
                    token_id: None,
                    degraded_reason: None,
                    confidence: if *exact {
                        QuotaConfidence::Exact
                    } else {
                        QuotaConfidence::Estimated
                    },
                }));
            }
            let done = matches!(
                notif.event,
                AgentEvent::TurnCompleted { .. } | AgentEvent::Error { .. }
            );
            let payload = serde_json::to_string(&notif.event).unwrap_or_default();
            let frame = format!("data: {payload}\n\n");
            if tx.send(Ok(Bytes::from(frame))).await.is_err() || done {
                break;
            }
        }
    });

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .body(Body::from_stream(ReceiverStream::new(rx)))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn cancel_turn(
    State(state): State<GatewayState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let Ok(Some(rec)) = state.ledger.get_agent_session(&session_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("session '{session_id}' not found")),
        );
    };
    let Some(plugin_id) = resolve_plugin_for_agent(&state, &rec.agent_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("adapter for '{}' not running", rec.agent_id)),
        );
    };
    match state.supervisor.agent_turn_cancel(&plugin_id, &session_id).await {
        Ok(val) => Json(val).into_response(),
        Err(e) => error_response(ProtocolKind::OpenAiChat, "", e),
    }
}

async fn reply_permission(
    State(state): State<GatewayState>,
    Path((session_id, request_id)): Path<(String, String)>,
    headers: HeaderMap,
    Json(decision): Json<PermissionDecision>,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let Ok(Some(rec)) = state.ledger.get_agent_session(&session_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("session '{session_id}' not found")),
        );
    };
    let Some(plugin_id) = resolve_plugin_for_agent(&state, &rec.agent_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("adapter for '{}' not running", rec.agent_id)),
        );
    };
    match state
        .supervisor
        .agent_permission_reply(&plugin_id, &request_id, &decision)
        .await
    {
        Ok(val) => Json(val).into_response(),
        Err(e) => error_response(ProtocolKind::OpenAiChat, "", e),
    }
}

async fn close_session(
    State(state): State<GatewayState>,
    Path(session_id): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate_agent(&state, &headers) {
        return resp;
    }
    let Ok(Some(rec)) = state.ledger.get_agent_session(&session_id) else {
        return error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::NotFound(format!("session '{session_id}' not found")),
        );
    };
    if let Some(plugin_id) = resolve_plugin_for_agent(&state, &rec.agent_id) {
        let _ = state
            .supervisor
            .agent_session_close(&plugin_id, &session_id)
            .await;
    }
    let _ = state
        .ledger
        .update_agent_session_status(&session_id, AgentSessionStatus::Closed);
    Json(json!({"closed": true, "session_id": session_id})).into_response()
}
