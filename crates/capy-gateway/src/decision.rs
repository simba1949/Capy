//! Decision Gateway HTTP endpoint (`/v1/decision`) implementing System One protocol (SPEC §2.1).

use crate::http::{authenticate, GatewayState};
use axum::extract::State;
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use capy_core::{evaluate_system_one, DecisionRequest};

pub fn decision_routes() -> Router<GatewayState> {
    Router::new().route("/v1/decision", post(decide))
}

async fn decide(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    Json(mut req): Json<DecisionRequest>,
) -> Response {
    if let Err(resp) = authenticate(&state, &headers) {
        return resp;
    }

    // Populate live available resources from Registry when caller leaves them empty.
    let snap = state.registry.snapshot();
    if req.available_models.is_empty() {
        req.available_models = snap.project_models(None).into_iter().map(|m| m.id).collect();
    }
    if req.available_agents.is_empty() {
        let mut agents: Vec<String> = snap.native_agents.keys().cloned().collect();
        for pid in state.supervisor.list_agent_plugin_ids() {
            let short = pid.strip_prefix("agent-").unwrap_or(&pid).to_owned();
            if !agents.contains(&short) {
                agents.push(short);
            }
        }
        agents.sort();
        req.available_agents = agents;
    }

    let decision = evaluate_system_one(&req);
    Json(decision).into_response()
}
