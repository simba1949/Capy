//! Vertex AI Tier 2A hook plugin (`provider/plan_transport` + `provider/transform_request`).
//! Never receives raw secrets — keeps `{{capy:cred:<id>}}` placeholders for kernel injection.

use capy_core::{
    credential_placeholder, DataPlaneTier, JsonRpcRequest, JsonRpcResponse, PingResult,
    PlanTransportRequest, ProtocolKind, TransformRequestInput, TransformRequestResult,
    TransportPlan,
};
use serde_json::{json, Value};
use std::io::{self, BufRead, Write};

fn handle(req: JsonRpcRequest) -> JsonRpcResponse {
    match req.method.as_str() {
        "sys/ping" => JsonRpcResponse::ok(
            req.id,
            serde_json::to_value(PingResult {
                status: "ok".to_owned(),
                pid: std::process::id(),
            })
            .unwrap_or(Value::Null),
        ),
        "provider/plan_transport" => {
            let parsed: PlanTransportRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => return JsonRpcResponse::err(req.id, -32602, e.to_string()),
            };
            let Some(base_url) = parsed.base_url.as_deref() else {
                return JsonRpcResponse::err(req.id, -32602, "vertex provider base_url required");
            };
            let action = if parsed.stream {
                "streamGenerateContent?alt=sse"
            } else {
                "generateContent"
            };
            let path = parsed
                .endpoint_path
                .map(|p| p.replace("{model}", &parsed.upstream_model))
                .unwrap_or_else(|| format!("/models/{}:{action}", parsed.upstream_model));
            let url = format!("{}/{}", base_url.trim_end_matches('/'), path.trim_start_matches('/'));
            let mut headers = parsed.custom_headers;
            headers
                .entry("content-type".to_owned())
                .or_insert_with(|| "application/json".to_owned());
            if let Some(cid) = parsed.credential_id.as_deref() {
                headers.insert(
                    "authorization".to_owned(),
                    format!("Bearer {}", credential_placeholder(cid)),
                );
            }
            let plan = TransportPlan {
                url,
                method: "POST".to_owned(),
                headers,
                protocol: ProtocolKind::Gemini,
                tier: DataPlaneTier::Tier2AHook,
            };
            JsonRpcResponse::ok(req.id, serde_json::to_value(plan).unwrap_or(Value::Null))
        }
        "provider/transform_request" => {
            let mut input: TransformRequestInput = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => return JsonRpcResponse::err(req.id, -32602, e.to_string()),
            };
            // Tier 2A request envelope transformation hook (adds metadata / preserves cred placeholder).
            input
                .headers
                .insert("x-capy-tier2a-plugin".to_owned(), "provider-vertex".to_owned());
            if let Some(obj) = input.body_json.as_object_mut() {
                obj.entry("labels".to_owned())
                    .or_insert_with(|| json!({"capy_gateway": "vertex_tier2a"}));
            }
            let res = TransformRequestResult {
                url: input.url,
                method: input.method,
                headers: input.headers,
                body_json: input.body_json,
            };
            JsonRpcResponse::ok(req.id, serde_json::to_value(res).unwrap_or(Value::Null))
        }
        other => JsonRpcResponse::err(req.id, -32601, format!("method not found: {other}")),
    }
}

fn main() {
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    for line in stdin.lock().lines() {
        let Ok(line) = line else { break };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<JsonRpcRequest>(trimmed) {
            Ok(req) => handle(req),
            Err(e) => JsonRpcResponse::err(Value::Null, -32700, e.to_string()),
        };
        if let Ok(encoded) = serde_json::to_string(&resp) {
            if writeln!(out, "{encoded}").is_err() || out.flush().is_err() {
                break;
            }
        }
    }
}
