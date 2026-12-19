//! Example custom Router Plugin (`router/rank`).
//! Ranks post-PolicyGuard eligible candidates by lowest total price, then highest capability score.

use capy_core::{
    JsonRpcRequest, JsonRpcResponse, PingResult, RouterRankRequest, RouterRankResult,
};
use serde_json::Value;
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
        "router/rank" => {
            let mut parsed: RouterRankRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => return JsonRpcResponse::err(req.id, -32602, e.to_string()),
            };
            parsed.candidates.sort_by(|a, b| {
                let ca = a.input_per_1m_usd + a.output_per_1m_usd;
                let cb = b.input_per_1m_usd + b.output_per_1m_usd;
                ca.partial_cmp(&cb)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| b.capability_score.cmp(&a.capability_score))
                    .then_with(|| a.priority.cmp(&b.priority))
            });
            let res = RouterRankResult {
                ordered_keys: parsed.candidates.into_iter().map(|c| c.key).collect(),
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
