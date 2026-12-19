//! Rust Plugin SDK for Capy JSON-RPC 2.0 stdio plugins (backed by `sdk/openrpc.json`).

use capy_core::{JsonRpcRequest, JsonRpcResponse, PingResult};
use serde_json::Value;
use std::io::{self, BufRead, Write};

/// Run a newline-delimited JSON-RPC 2.0 plugin server over stdin/stdout.
/// Automatically answers `sys/ping`; delegates all other methods to `handler`.
pub fn run_stdio_plugin<F>(mut handler: F) -> io::Result<()>
where
    F: FnMut(JsonRpcRequest) -> JsonRpcResponse,
{
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());

    for line in stdin.lock().lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<JsonRpcRequest>(trimmed) {
            Ok(req) if req.method == "sys/ping" => JsonRpcResponse::ok(
                req.id,
                serde_json::to_value(PingResult {
                    status: "ok".to_owned(),
                    pid: std::process::id(),
                })
                .unwrap_or(Value::Null),
            ),
            Ok(req) => handler(req),
            Err(e) => JsonRpcResponse::err(Value::Null, -32700, format!("parse error: {e}")),
        };
        if let Ok(encoded) = serde_json::to_string(&resp) {
            writeln!(out, "{encoded}")?;
            out.flush()?;
        }
    }
    Ok(())
}

pub use capy_core::{
    credential_placeholder, BridgeStartRequest, BridgeStartResult, PlanTransportRequest,
    RouterCandidateInfo, RouterRankRequest, RouterRankResult, TransformRequestInput,
    TransformRequestResult, TransportPlan, HEADER_BRIDGE_TOKEN,
};
