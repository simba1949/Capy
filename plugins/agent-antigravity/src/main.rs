//! Antigravity subscription plugin (`agy acp`).
//! 100% reuses `capy-protocol-acp`; only wraps `agy` binary probing, args, and capability mapping.

use capy_core::{
    AgentCapabilities, AgentEvent, AgentPluginNotification, AgentSessionCreateRequest,
    AgentSessionResumeRequest, AgentTurnRequest, JsonRpcNotification, JsonRpcRequest,
    JsonRpcResponse, PermissionDecision, PermissionPolicy, PingResult,
};
use capy_protocol_acp::{AcpConnection, AcpPermissionCallback, PermissionArbiter};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, Mutex};
use uuid::Uuid;

const AGENT_ID: &str = "antigravity";

struct SessionState {
    conn: Arc<AcpConnection>,
    native_session_id: String,
    active_policy: Arc<Mutex<PermissionPolicy>>,
}

#[derive(Clone)]
struct PluginState {
    sessions: Arc<Mutex<HashMap<String, SessionState>>>,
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

fn resolve_agy_command(override_cmd: Option<&str>) -> (String, Vec<String>) {
    if let Some(cmd) = override_cmd {
        return (cmd.to_owned(), vec![]);
    }
    let bin = if cfg!(windows) { "agy.cmd" } else { "agy" };
    // Fall back to plain `agy` if `.cmd` isn't found in PATH.
    let program = std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths).find_map(|p| {
                let candidate = p.join(bin);
                if candidate.exists() {
                    return Some(candidate.to_string_lossy().into_owned());
                }
                let plain = p.join("agy");
                if plain.exists() {
                    return Some(plain.to_string_lossy().into_owned());
                }
                None
            })
        })
        .unwrap_or_else(|| "agy".to_owned());
    (program, vec!["acp".to_owned()])
}

fn forward_proxy_env() -> Vec<(String, String)> {
    let mut out = Vec::new();
    for key in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"] {
        if let Ok(v) = std::env::var(key) {
            out.push((key.to_owned(), v));
        }
    }
    out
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
        "agent/capabilities" => {
            let caps = AgentCapabilities {
                streaming: true,
                persistent_sessions: true,
                resume: true,
                tool_calling: true,
                hitl_approval: true,
                multimodal: true,
                mcp_injection: true,
                cancel: true,
            };
            JsonRpcResponse::ok(id, serde_json::to_value(caps).unwrap_or(Value::Null))
        }
        "agent/session_create" => {
            let parsed: AgentSessionCreateRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    st.send_response(JsonRpcResponse::err(id, -32602, e.to_string()))
                        .await;
                    return;
                }
            };
            let session_id = format!("sess_{}", Uuid::new_v4().simple());
            let policy = Arc::new(Mutex::new(PermissionPolicy::default()));
            let ev_st = st.clone();
            let ev_sid = session_id.clone();
            let perm_st = st.clone();
            let perm_sid = session_id.clone();
            let perm_policy = policy.clone();
            let on_perm: AcpPermissionCallback = Arc::new(move |preq| {
                let ps = perm_st.clone();
                let sid = perm_sid.clone();
                let pol = perm_policy.clone();
                Box::pin(async move {
                    let current = pol.lock().await.clone();
                    ps.arbiter
                        .arbitrate(
                            &sid,
                            &preq.tool_name,
                            preq.description,
                            preq.input,
                            &current,
                            |emitted| ps.emit_event(&sid, AgentEvent::PermissionRequest { request: emitted }),
                        )
                        .await
                })
            });
            let (program, args) = resolve_agy_command(parsed.command_override.as_deref());
            let mut env = forward_proxy_env();
            for (k, v) in parsed.env_overrides {
                env.push((k, v));
            }
            match AcpConnection::spawn(
                &program,
                &args,
                parsed.cwd.as_deref(),
                &env,
                move |mut ev| {
                    // Rewrite ACP native session id into Capy session id for unified streaming.
                    match &mut ev {
                        AgentEvent::TextDelta { session_id, .. }
                        | AgentEvent::ThinkingDelta { session_id, .. }
                        | AgentEvent::ToolCall { session_id, .. }
                        | AgentEvent::ToolResult { session_id, .. }
                        | AgentEvent::Usage { session_id, .. }
                        | AgentEvent::TurnCompleted { session_id, .. }
                        | AgentEvent::Error { session_id, .. } => *session_id = ev_sid.clone(),
                        AgentEvent::PermissionRequest { .. } => return, // emitted via on_perm with arbiter request_id
                        AgentEvent::SessionReady { session_id, .. } => *session_id = ev_sid.clone(),
                    }
                    ev_st.emit_event(&ev_sid, ev);
                },
                Some(on_perm),
            )
            .await
            {
                Ok(conn) => match conn.session_new(parsed.cwd.as_deref(), &parsed.mcp_servers).await {
                    Ok(native_id) => {
                        let caps = conn.capabilities.clone();
                        st.sessions.lock().await.insert(
                            session_id.clone(),
                            SessionState {
                                conn: Arc::new(conn),
                                native_session_id: native_id.clone(),
                                active_policy: policy,
                            },
                        );
                        st.emit_event(
                            &session_id,
                            AgentEvent::SessionReady {
                                session_id: session_id.clone(),
                                native_session_id: native_id.clone(),
                            },
                        );
                        JsonRpcResponse::ok(
                            id,
                            json!({
                                "session_id": session_id,
                                "native_session_id": native_id,
                                "capabilities": caps,
                            }),
                        )
                    }
                    Err(e) => {
                        conn.close().await;
                        JsonRpcResponse::err(id, -32000, e.to_string())
                    }
                },
                Err(e) => JsonRpcResponse::err(id, -32000, e.to_string()),
            }
        }
        "agent/session_resume" => {
            let parsed: AgentSessionResumeRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    st.send_response(JsonRpcResponse::err(id, -32602, e.to_string()))
                        .await;
                    return;
                }
            };
            let policy = Arc::new(Mutex::new(PermissionPolicy::default()));
            let ev_st = st.clone();
            let ev_sid = parsed.session_id.clone();
            let perm_st = st.clone();
            let perm_sid = parsed.session_id.clone();
            let perm_policy = policy.clone();
            let on_perm: AcpPermissionCallback = Arc::new(move |preq| {
                let ps = perm_st.clone();
                let sid = perm_sid.clone();
                let pol = perm_policy.clone();
                Box::pin(async move {
                    let current = pol.lock().await.clone();
                    ps.arbiter
                        .arbitrate(
                            &sid,
                            &preq.tool_name,
                            preq.description,
                            preq.input,
                            &current,
                            |emitted| ps.emit_event(&sid, AgentEvent::PermissionRequest { request: emitted }),
                        )
                        .await
                })
            });
            let (program, args) = resolve_agy_command(parsed.command_override.as_deref());
            match AcpConnection::spawn(
                &program,
                &args,
                parsed.cwd.as_deref(),
                &forward_proxy_env(),
                move |mut ev| {
                    match &mut ev {
                        AgentEvent::TextDelta { session_id, .. }
                        | AgentEvent::ThinkingDelta { session_id, .. }
                        | AgentEvent::ToolCall { session_id, .. }
                        | AgentEvent::ToolResult { session_id, .. }
                        | AgentEvent::Usage { session_id, .. }
                        | AgentEvent::TurnCompleted { session_id, .. }
                        | AgentEvent::Error { session_id, .. }
                        | AgentEvent::SessionReady { session_id, .. } => *session_id = ev_sid.clone(),
                        AgentEvent::PermissionRequest { .. } => return,
                    }
                    ev_st.emit_event(&ev_sid, ev);
                },
                Some(on_perm),
            )
            .await
            {
                Ok(conn) => match conn
                    .session_load(&parsed.native_session_id, parsed.cwd.as_deref(), &parsed.mcp_servers)
                    .await
                {
                    Ok(()) => {
                        st.sessions.lock().await.insert(
                            parsed.session_id.clone(),
                            SessionState {
                                conn: Arc::new(conn),
                                native_session_id: parsed.native_session_id.clone(),
                                active_policy: policy,
                            },
                        );
                        JsonRpcResponse::ok(
                            id,
                            json!({
                                "session_id": parsed.session_id,
                                "native_session_id": parsed.native_session_id,
                                "resumed": true
                            }),
                        )
                    }
                    Err(e) => {
                        conn.close().await;
                        JsonRpcResponse::err(id, -32000, e.to_string())
                    }
                },
                Err(e) => JsonRpcResponse::err(id, -32000, e.to_string()),
            }
        }
        "agent/turn_submit" => {
            let parsed: AgentTurnRequest = match serde_json::from_value(req.params) {
                Ok(p) => p,
                Err(e) => {
                    st.send_response(JsonRpcResponse::err(id, -32602, e.to_string()))
                        .await;
                    return;
                }
            };
            let (conn, native_id) = {
                let guard = st.sessions.lock().await;
                let Some(sess) = guard.get(&parsed.session_id) else {
                    st.send_response(JsonRpcResponse::err(id, -32004, "session not found"))
                        .await;
                    return;
                };
                *sess.active_policy.lock().await = parsed.permission_policy.clone();
                (sess.conn.clone(), sess.native_session_id.clone())
            };
            match conn.session_prompt(&native_id, &parsed.prompt).await {
                Ok(res) => {
                    let stop = res
                        .get("stopReason")
                        .and_then(Value::as_str)
                        .unwrap_or("end_turn")
                        .to_owned();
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
                            message: e.to_string(),
                        },
                    );
                    JsonRpcResponse::err(id, -32000, e.to_string())
                }
            }
        }
        "agent/turn_cancel" => {
            let sid = req.params.get("session_id").and_then(Value::as_str).unwrap_or("");
            let target = {
                let guard = st.sessions.lock().await;
                guard.get(sid).map(|s| (s.conn.clone(), s.native_session_id.clone()))
            };
            match target {
                Some((conn, nid)) => {
                    let _ = conn.session_cancel(&nid).await;
                    JsonRpcResponse::ok(id, json!({"cancelled": true}))
                }
                None => JsonRpcResponse::err(id, -32004, "session not found"),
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
                    reason: "invalid decision payload".to_owned(),
                });
            let ok = st.arbiter.reply(req_id, dec);
            JsonRpcResponse::ok(id, json!({"delivered": ok}))
        }
        "agent/session_close" => {
            let sid = req.params.get("session_id").and_then(Value::as_str).unwrap_or("");
            let removed = st.sessions.lock().await.remove(sid);
            if let Some(sess) = removed {
                sess.conn.close().await;
            }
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
