//! Claude Code official subscription plugin.
//! Uses `claude -p --input-format stream-json --output-format stream-json --verbose`
//! with `--resume <session_id>` for session persistence.

use capy_core::{
    AgentCapabilities, AgentEvent, AgentPluginNotification, AgentSessionCreateRequest,
    AgentSessionResumeRequest, AgentTurnRequest, CanonicalUsage, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, PermissionDecision, PingResult,
};
use capy_protocol_acp::PermissionArbiter;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

const AGENT_ID: &str = "claude-code";

struct ClaudeSession {
    native_session_id: String,
    cwd: Option<String>,
    command_override: Option<String>,
}

#[derive(Clone)]
struct PluginState {
    sessions: Arc<Mutex<HashMap<String, ClaudeSession>>>,
    arbiter: PermissionArbiter,
    out_tx: mpsc::Sender<String>,
}

impl PluginState {
    fn emit_event(&self, session_id: &str, event: AgentEvent) {
        let notif = JsonRpcNotification::new(
            "agent/event",
            serde_json::to_value(AgentPluginNotification {
                agent_id: AGENT_ID.to_owned(),
                session_id: session_id.to_owned(),
                event,
            })
            .unwrap_or(Value::Null),
        );
        if let Ok(mut line) = serde_json::to_string(&notif) {
            line.push('\n');
            let _ = self.out_tx.try_send(line);
        }
    }

    async fn send_response(&self, resp: JsonRpcResponse) {
        if let Ok(mut line) = serde_json::to_string(&resp) {
            line.push('\n');
            let _ = self.out_tx.send(line).await;
        }
    }
}

fn find_claude_bin(override_cmd: Option<&str>) -> String {
    if let Some(c) = override_cmd {
        return c.to_owned();
    }
    if cfg!(windows) {
        "claude.cmd".to_owned()
    } else {
        "claude".to_owned()
    }
}

async fn run_claude_turn(st: &PluginState, req: &AgentTurnRequest, sess: &ClaudeSession) -> Result<String, String> {
    let bin = find_claude_bin(sess.command_override.as_deref());
    let mut cmd = Command::new(&bin);
    cmd.args([
        "-p",
        "--input-format",
        "stream-json",
        "--output-format",
        "stream-json",
        "--verbose",
    ]);
    if !sess.native_session_id.starts_with("pending_") {
        cmd.args(["--resume", &sess.native_session_id]);
    }
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(cwd) = &sess.cwd {
        cmd.current_dir(cwd);
    }
    for key in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"] {
        if let Ok(v) = std::env::var(key) {
            cmd.env(key, v);
        }
    }

    let mut child = cmd.spawn().map_err(|e| format!("failed spawning '{bin}': {e}"))?;
    if let Some(mut stdin) = child.stdin.take() {
        let user_msg = json!({
            "type": "user",
            "message": {"role": "user", "content": req.prompt}
        });
        let mut wire = serde_json::to_string(&user_msg).unwrap_or_default();
        wire.push('\n');
        let _ = stdin.write_all(wire.as_bytes()).await;
        let _ = stdin.flush().await;
    }

    let stdout = child.stdout.take().ok_or("failed capturing claude stdout")?;
    let mut lines = BufReader::new(stdout).lines();
    let mut stop_reason = "end_turn".to_owned();

    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(val) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        if let Some(sid) = val.get("session_id").and_then(Value::as_str) {
            st.sessions.lock().await.entry(req.session_id.clone()).and_modify(|s| {
                s.native_session_id = sid.to_owned();
            });
        }
        match val.get("type").and_then(Value::as_str).unwrap_or("") {
            "assistant" => {
                if let Some(arr) = val
                    .get("message")
                    .and_then(|m| m.get("content"))
                    .and_then(Value::as_array)
                {
                    for part in arr {
                        if part.get("type").and_then(Value::as_str) == Some("text") {
                            if let Some(t) = part.get("text").and_then(Value::as_str) {
                                st.emit_event(
                                    &req.session_id,
                                    AgentEvent::TextDelta {
                                        session_id: req.session_id.clone(),
                                        text: t.to_owned(),
                                    },
                                );
                            }
                        } else if part.get("type").and_then(Value::as_str) == Some("tool_use") {
                            st.emit_event(
                                &req.session_id,
                                AgentEvent::ToolCall {
                                    session_id: req.session_id.clone(),
                                    call_id: part.get("id").and_then(Value::as_str).unwrap_or("").to_owned(),
                                    name: part.get("name").and_then(Value::as_str).unwrap_or("tool").to_owned(),
                                    input: part.get("input").cloned().unwrap_or(Value::Null),
                                },
                            );
                        }
                    }
                }
            }
            "result" => {
                if let Some(u) = val.get("usage") {
                    st.emit_event(
                        &req.session_id,
                        AgentEvent::Usage {
                            session_id: req.session_id.clone(),
                            usage: CanonicalUsage {
                                input_tokens: u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0),
                                output_tokens: u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0),
                                cache_read_tokens: u.get("cache_read_input_tokens").and_then(Value::as_u64).unwrap_or(0),
                                cache_write_tokens: u.get("cache_creation_input_tokens").and_then(Value::as_u64).unwrap_or(0),
                                reasoning_tokens: 0,
                            },
                            exact: true,
                        },
                    );
                }
                if val.get("is_error").and_then(Value::as_bool) == Some(true) {
                    stop_reason = "error".to_owned();
                }
            }
            _ => {}
        }
    }

    let _ = child.wait().await;
    Ok(stop_reason)
}

async fn handle_request(st: PluginState, req: JsonRpcRequest) {
    let id = req.id.clone();
    let resp = match req.method.as_str() {
        "sys/ping" => JsonRpcResponse::ok(
            id,
            serde_json::to_value(PingResult {
                status: "ok".to_owned(),
                pid: std::process::id(),
            })
            .unwrap_or(Value::Null),
        ),
        "agent/capabilities" => JsonRpcResponse::ok(
            id,
            serde_json::to_value(AgentCapabilities {
                streaming: true,
                persistent_sessions: true,
                resume: true,
                tool_calling: true,
                hitl_approval: true,
                multimodal: false,
                mcp_injection: true,
                cancel: true,
            })
            .unwrap_or(Value::Null),
        ),
        "agent/session_create" => {
            let parsed: AgentSessionCreateRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    st.send_response(JsonRpcResponse::err(id, -32602, e.to_string())).await;
                    return;
                }
            };
            let session_id = format!("sess_{}", Uuid::new_v4().simple());
            let native_id = format!("pending_{}", Uuid::new_v4().simple());
            st.sessions.lock().await.insert(
                session_id.clone(),
                ClaudeSession {
                    native_session_id: native_id.clone(),
                    cwd: parsed.cwd,
                    command_override: parsed.command_override,
                },
            );
            st.emit_event(
                &session_id,
                AgentEvent::SessionReady {
                    session_id: session_id.clone(),
                    native_session_id: native_id.clone(),
                },
            );
            JsonRpcResponse::ok(id, json!({"session_id": session_id, "native_session_id": native_id}))
        }
        "agent/session_resume" => {
            let parsed: AgentSessionResumeRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    st.send_response(JsonRpcResponse::err(id, -32602, e.to_string())).await;
                    return;
                }
            };
            st.sessions.lock().await.insert(
                parsed.session_id.clone(),
                ClaudeSession {
                    native_session_id: parsed.native_session_id.clone(),
                    cwd: parsed.cwd,
                    command_override: parsed.command_override,
                },
            );
            JsonRpcResponse::ok(id, json!({"session_id": parsed.session_id, "resumed": true}))
        }
        "agent/turn_submit" => {
            let parsed: AgentTurnRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    st.send_response(JsonRpcResponse::err(id, -32602, e.to_string())).await;
                    return;
                }
            };
            let sess = {
                let guard = st.sessions.lock().await;
                guard.get(&parsed.session_id).map(|s| ClaudeSession {
                    native_session_id: s.native_session_id.clone(),
                    cwd: s.cwd.clone(),
                    command_override: s.command_override.clone(),
                })
            };
            let Some(sess) = sess else {
                st.send_response(JsonRpcResponse::err(id, -32004, "session not found")).await;
                return;
            };
            match run_claude_turn(&st, &parsed, &sess).await {
                Ok(stop) => {
                    st.emit_event(
                        &parsed.session_id,
                        AgentEvent::TurnCompleted {
                            session_id: parsed.session_id.clone(),
                            stop_reason: stop.clone(),
                            usage: None,
                        },
                    );
                    JsonRpcResponse::ok(id, json!({"stop_reason": stop}))
                }
                Err(e) => {
                    st.emit_event(
                        &parsed.session_id,
                        AgentEvent::Error {
                            session_id: parsed.session_id.clone(),
                            message: e.clone(),
                        },
                    );
                    JsonRpcResponse::err(id, -32000, e)
                }
            }
        }
        "agent/permission_reply" => {
            let req_id = req.params.get("request_id").and_then(Value::as_str).unwrap_or("");
            let dec: PermissionDecision = req
                .params
                .get("decision")
                .cloned()
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or(PermissionDecision::Deny {
                    reason: "invalid decision".to_owned(),
                });
            JsonRpcResponse::ok(id, json!({"delivered": st.arbiter.reply(req_id, dec)}))
        }
        "agent/turn_cancel" => JsonRpcResponse::ok(id, json!({"cancelled": true})),
        "agent/session_close" => {
            let sid = req.params.get("session_id").and_then(Value::as_str).unwrap_or("");
            st.sessions.lock().await.remove(sid);
            JsonRpcResponse::ok(id, json!({"closed": true}))
        }
        other => JsonRpcResponse::err(id, -32601, format!("method not found: {other}")),
    };
    st.send_response(resp).await;
}

#[tokio::main]
async fn main() {
    let (out_tx, mut out_rx) = mpsc::channel::<String>(256);
    tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(line) = out_rx.recv().await {
            if stdout.write_all(line.as_bytes()).await.is_err() || stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let state = PluginState {
        sessions: Arc::new(Mutex::new(HashMap::new())),
        arbiter: PermissionArbiter::new(),
        out_tx,
    };

    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(req) = serde_json::from_str::<JsonRpcRequest>(trimmed) {
            let st = state.clone();
            tokio::spawn(async move {
                handle_request(st, req).await;
            });
        }
    }
}
