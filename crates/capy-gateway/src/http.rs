use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use bytes::Bytes;
use crate::security::TokenRateLimiter;
use capy_core::{
    CapyError, CompatMode, ListenMode, ProtocolKind, RoutingStrategy, TokenKind, HEADER_COMPAT,
    HEADER_DEGRADED, HEADER_MODEL, HEADER_PROVIDER, HEADER_REQUEST_ID, HEADER_ROUTE,
};
use capy_dataplane::{
    parse_anthropic_messages_request, parse_gemini_request, parse_openai_chat_request,
    parse_openai_responses_request, DataPlaneEngine, DispatchBody,
};
use capy_kernel::{
    hash_token, validate_token_record, EventBus, Ledger, PolicyGuard, Registry, TokenRecord,
};
use capy_supervisor::PluginSupervisor;
use serde_json::{json, Value};
use std::sync::{Arc, RwLock};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub auth_required: bool,
    pub compat_mode: CompatMode,
    pub allow_client_downgrade_header: bool,
    pub listen_mode: ListenMode,
    pub lan_allowlist: Vec<String>,
}

#[derive(Clone)]
pub struct GatewayState {
    pub config: Arc<RwLock<GatewayConfig>>,
    pub registry: Registry,
    pub policy: PolicyGuard,
    pub dataplane: DataPlaneEngine,
    pub supervisor: PluginSupervisor,
    pub ledger: Ledger,
    pub event_bus: EventBus,
    pub rate_limiter: TokenRateLimiter,
}

pub fn build_router(state: GatewayState) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/v1/models", get(list_models))
        .route("/v1/g/{group}/models", get(list_group_models))
        .route("/v1/chat/completions", post(openai_chat))
        .route("/v1/g/{group}/chat/completions", post(openai_chat_group))
        .route("/v1/responses", post(openai_responses))
        .route("/v1/g/{group}/responses", post(openai_responses_group))
        .route("/v1/messages", post(anthropic_messages))
        .route("/v1/g/{group}/messages", post(anthropic_messages_group))
        .route("/v1beta/models/{model_action}", post(gemini_generate))
        .route(
            "/v1/g/{group}/v1beta/models/{model_action}",
            post(gemini_generate_group),
        )
        .merge(crate::decision::decision_routes())
        .merge(crate::agent::agent_routes())
        .with_state(state)
}

async fn health(State(state): State<GatewayState>) -> impl IntoResponse {
    let snap = state.registry.snapshot();
    Json(json!({
        "status": "ok",
        "providers": snap.providers.len(),
        "models": snap.models.len(),
        "routes": snap.routes.len(),
    }))
}

async fn list_models(
    State(state): State<GatewayState>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers) {
        return resp;
    }
    let data = state.registry.snapshot().project_models(None);
    Json(json!({"object": "list", "data": data})).into_response()
}

async fn list_group_models(
    State(state): State<GatewayState>,
    Path(group): Path<String>,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers) {
        return resp;
    }
    let data = state.registry.snapshot().project_models(Some(&group));
    Json(json!({"object": "list", "data": data})).into_response()
}

async fn openai_chat(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_model_request(state, headers, body, ProtocolKind::OpenAiChat, None).await
}

async fn openai_chat_group(
    State(state): State<GatewayState>,
    Path(group): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_model_request(
        state,
        headers,
        body,
        ProtocolKind::OpenAiChat,
        Some(group),
    )
    .await
}

async fn anthropic_messages(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_model_request(state, headers, body, ProtocolKind::AnthropicMessages, None).await
}

async fn anthropic_messages_group(
    State(state): State<GatewayState>,
    Path(group): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_model_request(
        state,
        headers,
        body,
        ProtocolKind::AnthropicMessages,
        Some(group),
    )
    .await
}

async fn openai_responses(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_model_request(state, headers, body, ProtocolKind::OpenAiResponses, None).await
}

async fn openai_responses_group(
    State(state): State<GatewayState>,
    Path(group): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_model_request(
        state,
        headers,
        body,
        ProtocolKind::OpenAiResponses,
        Some(group),
    )
    .await
}

async fn gemini_generate(
    State(state): State<GatewayState>,
    Path(model_action): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_gemini_request(state, headers, body, model_action, None).await
}

async fn gemini_generate_group(
    State(state): State<GatewayState>,
    Path((group, model_action)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    handle_gemini_request(state, headers, body, model_action, Some(group)).await
}

async fn handle_gemini_request(
    state: GatewayState,
    headers: HeaderMap,
    raw_body: Bytes,
    model_action: String,
    group_filter: Option<String>,
) -> Response {
    let (model, action) = model_action
        .rsplit_once(':')
        .unwrap_or((model_action.as_str(), "generateContent"));
    let stream = action.contains("streamGenerateContent");
    handle_model_request_inner(
        state,
        headers,
        raw_body,
        ProtocolKind::Gemini,
        group_filter,
        Some((model.to_owned(), stream)),
    )
    .await
}

async fn handle_model_request(
    state: GatewayState,
    headers: HeaderMap,
    raw_body: Bytes,
    source_protocol: ProtocolKind,
    group_filter: Option<String>,
) -> Response {
    handle_model_request_inner(state, headers, raw_body, source_protocol, group_filter, None).await
}

async fn handle_model_request_inner(
    state: GatewayState,
    headers: HeaderMap,
    raw_body: Bytes,
    source_protocol: ProtocolKind,
    group_filter: Option<String>,
    gemini_meta: Option<(String, bool)>,
) -> Response {
    let request_id = headers
        .get(HEADER_REQUEST_ID)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| format!("req_{}", Uuid::new_v4().simple()));

    let token_rec = match authenticate(&state, &headers) {
        Ok(t) => t,
        Err(resp) => return resp,
    };

    let json_val: Value = match serde_json::from_slice(&raw_body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(
                source_protocol,
                &request_id,
                CapyError::Protocol(format!("invalid JSON body: {e}")),
            );
        }
    };

    let canonical = match source_protocol {
        ProtocolKind::OpenAiChat => parse_openai_chat_request(&json_val),
        ProtocolKind::OpenAiResponses => parse_openai_responses_request(&json_val),
        ProtocolKind::AnthropicMessages => parse_anthropic_messages_request(&json_val),
        ProtocolKind::Gemini => {
            let (m, stream) = gemini_meta.unwrap_or_default();
            parse_gemini_request(&m, stream, &json_val)
        }
    };
    let canonical = match canonical {
        Ok(c) => c,
        Err(e) => return error_response(source_protocol, &request_id, e),
    };

    // Route override: header `X-Capy-Route` or session token `route_override`.
    let requested_model = headers
        .get(HEADER_ROUTE)
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            token_rec
                .as_ref()
                .and_then(|t| t.route_override.clone())
        })
        .unwrap_or_else(|| canonical.model.clone());

    // Enforce remote token governance: model allowlist, RPM rate limit, and daily budget red-line.
    if let Some(tok) = &token_rec {
        if let Some(rpm) = tok.rpm_limit {
            if let Err(wait_secs) = state.rate_limiter.check_and_record(&tok.id, rpm) {
                return error_response(
                    source_protocol,
                    &request_id,
                    CapyError::RateLimited {
                        message: format!("token exceeded RPM limit ({rpm})"),
                        retry_after_secs: Some(wait_secs),
                    },
                );
            }
        }
        if let Some(daily_limit) = tok.daily_budget_usd {
            let spent = state.ledger.token_spend_today_usd(&tok.id).unwrap_or(0.0);
            if spent >= daily_limit {
                return error_response(
                    source_protocol,
                    &request_id,
                    CapyError::BudgetExceeded(format!(
                        "token daily budget exceeded (${spent:.4} / ${daily_limit:.4})"
                    )),
                );
            }
        }
        if !tok.allowed_models.is_empty()
            && !tok.allowed_models.iter().any(|m| m == &requested_model)
        {
            return error_response(
                source_protocol,
                &request_id,
                CapyError::Forbidden(format!(
                    "token is not permitted to access model '{requested_model}'"
                )),
            );
        }
    }

    let snap = state.registry.snapshot();
    let (candidates, route_policy, spoof_model) =
        match snap.resolve_raw_candidates(&requested_model, group_filter.as_deref()) {
            Ok(r) => r,
            Err(e) => return error_response(source_protocol, &request_id, e),
        };

    let cfg = state.config.read().unwrap().clone();
    let mut compat_mode = route_policy
        .as_ref()
        .and_then(|r| r.compat_mode)
        .unwrap_or(cfg.compat_mode);
    if cfg.allow_client_downgrade_header {
        if headers
            .get(HEADER_COMPAT)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("downgrade"))
        {
            compat_mode = CompatMode::DowngradeWithAudit;
        }
    }

    let strategy = route_policy
        .as_ref()
        .map(|r| r.strategy)
        .unwrap_or(RoutingStrategy::Priority);

    let mut selected = match state.policy.select_candidates(
        candidates,
        source_protocol,
        canonical.required_capabilities,
        compat_mode,
        strategy,
        &state.ledger,
        &state.event_bus,
    ) {
        Ok(s) => s,
        Err(e) => return error_response(source_protocol, &request_id, e),
    };

    // Custom Router Plugin: strictly reorder already-compliance-filtered candidates only!
    if strategy == RoutingStrategy::Custom {
        if let Some(router_pid) = state.supervisor.list_router_plugin_ids().into_iter().next() {
            let rank_req = capy_core::RouterRankRequest {
                requested_model: requested_model.clone(),
                stream: canonical.stream,
                candidates: selected
                    .iter()
                    .map(|sc| capy_core::RouterCandidateInfo {
                        key: sc.candidate.candidate_key(),
                        provider_id: sc.candidate.provider.id.clone(),
                        group: sc.candidate.provider.group.clone(),
                        model_id: sc.candidate.model.id.clone(),
                        priority: sc.candidate.account.priority,
                        input_per_1m_usd: sc.candidate.model.pricing.input_per_1m_usd,
                        output_per_1m_usd: sc.candidate.model.pricing.output_per_1m_usd,
                        capability_score: sc.candidate.model.capabilities.score(),
                        billing_mode: format!("{:?}", sc.candidate.subscription.billing_mode),
                    })
                    .collect(),
            };
            if let Ok(rank_res) = state.supervisor.rank_candidates(&router_pid, &rank_req).await {
                let mut reordered = Vec::with_capacity(selected.len());
                for key in rank_res.ordered_keys {
                    if let Some(pos) = selected
                        .iter()
                        .position(|sc| sc.candidate.candidate_key() == key)
                    {
                        reordered.push(selected.remove(pos));
                    }
                }
                // Append any remaining compliant candidates not listed by the router plugin.
                reordered.extend(selected);
                selected = reordered;
            }
        }
    }

    let token_id = token_rec.map(|t| t.id);
    // Log metadata only — NEVER log auth headers or prompt/completion bodies!
    tracing::info!(
        request_id = %request_id,
        protocol_in = source_protocol.as_str(),
        model = %requested_model,
        stream = canonical.stream,
        candidates = selected.len(),
        "dispatching request"
    );

    match state
        .dataplane
        .dispatch(
            request_id.clone(),
            source_protocol,
            raw_body,
            canonical,
            selected,
            requested_model,
            spoof_model,
            token_id,
        )
        .await
    {
        Ok(resp) => {
            let status = StatusCode::from_u16(resp.status).unwrap_or(StatusCode::OK);
            let mut builder = Response::builder().status(status);
            if let Ok(v) = HeaderValue::from_str(&resp.content_type) {
                builder = builder.header(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&resp.request_id) {
                builder = builder.header(HEADER_REQUEST_ID, v);
            }
            if let Ok(v) = HeaderValue::from_str(&resp.provider_id) {
                builder = builder.header(HEADER_PROVIDER, v);
            }
            if let Ok(v) = HeaderValue::from_str(&resp.model_id) {
                builder = builder.header(HEADER_MODEL, v);
            }
            if let Some(deg) = &resp.degraded_header {
                if let Ok(v) = HeaderValue::from_str(deg) {
                    builder = builder.header(HEADER_DEGRADED, v);
                }
            }
            let body = match resp.body {
                DispatchBody::Buffered(bytes) => Body::from(bytes),
                DispatchBody::Stream(stream) => Body::from_stream(stream),
            };
            builder.body(body).unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Err(e) => error_response(source_protocol, &request_id, e),
    }
}

pub(crate) fn authenticate(
    state: &GatewayState,
    headers: &HeaderMap,
) -> Result<Option<TokenRecord>, Response> {
    let auth_required = state.config.read().unwrap().auth_required;
    let raw_token = extract_bearer_or_api_key(headers);

    let Some(raw) = raw_token else {
        if !auth_required {
            return Ok(None);
        }
        return Err(error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::Unauthorized("missing capy virtual token".to_owned()),
        ));
    };

    if TokenKind::from_raw(&raw).is_none() {
        return Err(error_response(
            ProtocolKind::OpenAiChat,
            "",
            CapyError::Unauthorized("invalid token prefix (expected capy_local_/capy_sess_/capy_remote_)".to_owned()),
        ));
    }

    let hash = hash_token(&raw);
    let rec = match state.ledger.find_token_by_hash(&hash) {
        Ok(Some(r)) => r,
        Ok(None) => {
            return Err(error_response(
                ProtocolKind::OpenAiChat,
                "",
                CapyError::Unauthorized("unknown virtual token".to_owned()),
            ));
        }
        Err(e) => {
            return Err(error_response(ProtocolKind::OpenAiChat, "", e));
        }
    };

    if let Err(e) = validate_token_record(&rec) {
        return Err(error_response(ProtocolKind::OpenAiChat, "", e));
    }

    Ok(Some(rec))
}

fn extract_bearer_or_api_key(headers: &HeaderMap) -> Option<String> {
    if let Some(auth) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        if let Some(rest) = auth.strip_prefix("Bearer ").or_else(|| auth.strip_prefix("bearer ")) {
            let trimmed = rest.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    if let Some(key) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    if let Some(key) = headers.get("x-goog-api-key").and_then(|v| v.to_str().ok()) {
        let trimmed = key.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    None
}

pub(crate) fn error_response(protocol: ProtocolKind, request_id: &str, err: CapyError) -> Response {
    let status = StatusCode::from_u16(err.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let (err_type, extra) = match &err {
        CapyError::CapabilityMismatch {
            missing, reasons, ..
        } => (
            "capability_mismatch",
            json!({"missing_capabilities": missing, "reasons": reasons}),
        ),
        CapyError::ComplianceViolation(_) => ("compliance_violation", json!({})),
        CapyError::Unauthorized(_) => ("authentication_error", json!({})),
        CapyError::Forbidden(_) => ("permission_error", json!({})),
        CapyError::RateLimited { retry_after_secs, .. } => {
            ("rate_limit_error", json!({"retry_after_secs": retry_after_secs}))
        }
        CapyError::BudgetExceeded(_) => ("budget_exceeded", json!({})),
        CapyError::NotFound(_) => ("not_found_error", json!({})),
        _ => ("api_error", json!({})),
    };

    let body = match protocol {
        ProtocolKind::AnthropicMessages => json!({
            "type": "error",
            "error": {
                "type": err_type,
                "message": err.to_string(),
                "details": extra,
            }
        }),
        _ => json!({
            "error": {
                "type": err_type,
                "message": err.to_string(),
                "details": extra,
            }
        }),
    };

    let mut builder = Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json");
    if !request_id.is_empty() {
        if let Ok(v) = HeaderValue::from_str(request_id) {
            builder = builder.header(HEADER_REQUEST_ID, v);
        }
    }
    builder
        .body(Body::from(serde_json::to_vec(&body).unwrap_or_default()))
        .unwrap_or_else(|_| status.into_response())
}
