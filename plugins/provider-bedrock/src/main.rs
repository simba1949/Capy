//! AWS Bedrock Tier 2B ephemeral local bridge plugin.
//! Starts a loopback-only HTTP server protected by a mandatory 256-bit `X-Capy-Bridge-Token`
//! checked in constant time on every incoming request (returns 403 otherwise).

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use capy_core::{
    BridgeStartRequest, BridgeStartResult, JsonRpcRequest, JsonRpcResponse, PingResult,
    HEADER_BRIDGE_TOKEN,
};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

#[derive(Clone)]
struct BridgeState {
    expected_token: Arc<String>,
    upstream_url: Option<String>,
}

fn ct_eq(a: &str, b: &str) -> bool {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab.len() != bb.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in ab.iter().zip(bb.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

async fn bridge_invoke(
    State(st): State<BridgeState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let provided = headers
        .get(HEADER_BRIDGE_TOKEN)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct_eq(provided, &st.expected_token) {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({"error": "invalid or missing X-Capy-Bridge-Token"})),
        )
            .into_response();
    }

    // Forward to configured Bedrock-compatible upstream if provided, else return bridge envelope error.
    if let Some(url) = st.upstream_url.as_deref() {
        let client = reqwest::Client::new();
        match client.post(url).json(&body).send().await {
            Ok(resp) => {
                let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::OK);
                let out = resp.bytes().await.unwrap_or_default();
                return Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .header("x-capy-bridge", "bedrock-tier2b")
                    .body(axum::body::Body::from(out))
                    .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            }
            Err(e) => {
                return (
                    StatusCode::BAD_GATEWAY,
                    Json(json!({"error": format!("bedrock bridge upstream error: {e}")})),
                )
                    .into_response();
            }
        }
    }

    (
        StatusCode::BAD_REQUEST,
        Json(json!({"error": "bedrock upstream base_url not configured"})),
    )
        .into_response()
}

async fn start_local_bridge(req: BridgeStartRequest) -> Result<BridgeStartResult, String> {
    if req.bridge_token.len() != 64 {
        return Err("bridge_token must be 256-bit (64 hex chars)".to_owned());
    }
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|e| format!("failed binding loopback bridge: {e}"))?;
    let addr = listener.local_addr().map_err(|e| e.to_string())?;
    let state = BridgeState {
        expected_token: Arc::new(req.bridge_token),
        upstream_url: req.base_url,
    };
    let app = Router::new()
        .route("/invoke", post(bridge_invoke))
        .with_state(state);
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok(BridgeStartResult {
        endpoint_url: format!("http://127.0.0.1:{}/invoke", addr.port()),
        protocol: req.protocol,
    })
}

async fn handle(req: JsonRpcRequest) -> JsonRpcResponse {
    match req.method.as_str() {
        "sys/ping" => JsonRpcResponse::ok(
            req.id,
            serde_json::to_value(PingResult {
                status: "ok".to_owned(),
                pid: std::process::id(),
            })
            .unwrap_or(Value::Null),
        ),
        "bridge/start" => {
            let parsed: BridgeStartRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => return JsonRpcResponse::err(req.id, -32602, e.to_string()),
            };
            match start_local_bridge(parsed).await {
                Ok(res) => JsonRpcResponse::ok(req.id, serde_json::to_value(res).unwrap_or(Value::Null)),
                Err(e) => JsonRpcResponse::err(req.id, -32000, e),
            }
        }
        other => JsonRpcResponse::err(req.id, -32601, format!("method not found: {other}")),
    }
}

#[tokio::main]
async fn main() {
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<JsonRpcRequest>(trimmed) {
            Ok(req) => handle(req).await,
            Err(e) => JsonRpcResponse::err(Value::Null, -32700, e.to_string()),
        };
        if let Ok(mut encoded) = serde_json::to_string(&resp) {
            encoded.push('\n');
            if stdout.write_all(encoded.as_bytes()).await.is_err() || stdout.flush().await.is_err() {
                break;
            }
        }
    }
}
