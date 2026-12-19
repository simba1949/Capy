//! Built-in strictly read-only MCP server (`capy-mcp`, SPEC §2.1).
//! Speaks MCP JSON-RPC 2.0 over stdio and proxies read-only queries to `capyd` via local IPC.
//! NEVER exposes credentials, write operations, or destructive actions.

use capy_core::{CapyPaths, JsonRpcRequest, JsonRpcResponse};
use capy_gateway::ipc_call;
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn ipc_endpoint() -> String {
    let paths = CapyPaths::resolve();
    std::fs::read_to_string(paths.ipc_meta_file())
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| paths.default_ipc_endpoint())
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "capy_daemon_status",
            "description": "Read-only: inspect capyd daemon status, plugin health, and active proxy profiles.",
            "inputSchema": {"type": "object", "properties": {}}
        },
        {
            "name": "capy_quota_health",
            "description": "Read-only: inspect calibrated L1/L2/L3 quota buckets, remaining balance, and reset times.",
            "inputSchema": {"type": "object", "properties": {}}
        },
        {
            "name": "capy_available_models",
            "description": "Read-only: list projected two-level models exposed by Model Gateway.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "group": {"type": "string", "description": "Optional logical group filter"}
                }
            }
        },
        {
            "name": "capy_available_agents",
            "description": "Read-only: list subscription-backed native agents exposed by Agent Gateway.",
            "inputSchema": {"type": "object", "properties": {}}
        },
        {
            "name": "capy_usage_summary",
            "description": "Read-only: return aggregated token and cost usage summary.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "description": "Optional lookback window in days"}
                }
            }
        }
    ])
}

async fn call_tool(name: &str, args: &Value) -> Result<Value, String> {
    let ep = ipc_endpoint();
    match name {
        "capy_daemon_status" => ipc_call(&ep, "status", json!({})).await.map_err(|e| e.to_string()),
        "capy_quota_health" => {
            let res = ipc_call(&ep, "usage", json!({})).await.map_err(|e| e.to_string())?;
            Ok(json!({ "quota_buckets": res.get("quota_buckets").cloned().unwrap_or(json!([])) }))
        }
        "capy_available_models" => {
            let group = args.get("group").and_then(Value::as_str);
            ipc_call(&ep, "models/list", json!({"group": group}))
                .await
                .map_err(|e| e.to_string())
        }
        "capy_available_agents" => ipc_call(&ep, "agents/list", json!({}))
            .await
            .map_err(|e| e.to_string()),
        "capy_usage_summary" => {
            let days = args.get("days").and_then(Value::as_i64);
            let res = ipc_call(&ep, "usage", json!({"days": days}))
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({ "usage": res.get("usage").cloned().unwrap_or(json!([])) }))
        }
        other => Err(format!("unknown or disallowed read-only tool: {other}")),
    }
}

async fn handle_request(req: JsonRpcRequest) -> Option<JsonRpcResponse> {
    match req.method.as_str() {
        "notifications/initialized" => None,
        "ping" => Some(JsonRpcResponse::ok(req.id, json!({}))),
        "initialize" => Some(JsonRpcResponse::ok(
            req.id,
            json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {"listChanged": false}
                },
                "serverInfo": {
                    "name": "capy-mcp",
                    "version": "0.1.0"
                }
            }),
        )),
        "tools/list" => Some(JsonRpcResponse::ok(
            req.id,
            json!({"tools": tool_definitions()}),
        )),
        "tools/call" => {
            let name = req.params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = req.params.get("arguments").unwrap_or(&Value::Null);
            match call_tool(name, args).await {
                Ok(data) => Some(JsonRpcResponse::ok(
                    req.id,
                    json!({
                        "content": [{
                            "type": "text",
                            "text": serde_json::to_string_pretty(&data).unwrap_or_default()
                        }],
                        "isError": false
                    }),
                )),
                Err(msg) => Some(JsonRpcResponse::ok(
                    req.id,
                    json!({
                        "content": [{
                            "type": "text",
                            "text": msg
                        }],
                        "isError": true
                    }),
                )),
            }
        }
        other => Some(JsonRpcResponse::err(
            req.id,
            -32601,
            format!("method not found: {other}"),
        )),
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
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        // Ignore notifications without `id`.
        if val.get("id").is_none() {
            continue;
        }
        if let Ok(req) = serde_json::from_value::<JsonRpcRequest>(val) {
            if let Some(resp) = handle_request(req).await {
                if let Ok(mut encoded) = serde_json::to_string(&resp) {
                    encoded.push('\n');
                    if stdout.write_all(encoded.as_bytes()).await.is_err()
                        || stdout.flush().await.is_err()
                    {
                        break;
                    }
                }
            }
        }
    }
}
