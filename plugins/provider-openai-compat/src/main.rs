use capy_core::{
    credential_placeholder, DataPlaneTier, DiscoverModelsResult, JsonRpcRequest, JsonRpcResponse,
    PingResult, PlanTransportRequest, ProtocolKind, TransportPlan,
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
                Err(e) => {
                    return JsonRpcResponse::err(req.id, -32602, format!("invalid params: {e}"));
                }
            };
            let Some(base_url) = parsed.base_url.as_deref() else {
                return JsonRpcResponse::err(
                    req.id,
                    -32602,
                    "provider base_url is required in providers.d/*.toml",
                );
            };
            let default_path = match parsed.protocol {
                ProtocolKind::OpenAiResponses => "/responses",
                _ => "/chat/completions",
            };
            let path = parsed.endpoint_path.as_deref().unwrap_or(default_path);
            let url = format!(
                "{}/{}",
                base_url.trim_end_matches('/'),
                path.trim_start_matches('/')
            );

            let mut headers = parsed.custom_headers;
            headers
                .entry("content-type".to_owned())
                .or_insert_with(|| "application/json".to_owned());
            // Tier 1 security rule: plugin NEVER receives or embeds real secrets — placeholder only!
            if let Some(cred_id) = parsed.credential_id.as_deref() {
                headers.insert(
                    "authorization".to_owned(),
                    format!("Bearer {}", credential_placeholder(cred_id)),
                );
            }

            let plan = TransportPlan {
                url,
                method: "POST".to_owned(),
                headers,
                protocol: parsed.protocol,
                tier: DataPlaneTier::Tier1Direct,
            };
            JsonRpcResponse::ok(req.id, serde_json::to_value(plan).unwrap_or(Value::Null))
        }
        "provider/discover_models" => {
            JsonRpcResponse::ok(
                req.id,
                serde_json::to_value(DiscoverModelsResult { models: Vec::new() })
                    .unwrap_or_else(|_| json!({"models": []})),
            )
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
            Err(e) => JsonRpcResponse::err(Value::Null, -32700, format!("parse error: {e}")),
        };
        if let Ok(encoded) = serde_json::to_string(&resp) {
            if writeln!(out, "{encoded}").is_err() || out.flush().is_err() {
                break;
            }
        }
    }
}
