//! Codex official subscription plugin.
//! - Preferred channel: `codex app-server --listen stdio://` (persistent interactive JSON-RPC)
//! - Fallback channel: `codex exec --json` (one-shot JSONL with `resume <thread_id>`)
//! Reuses local `codex login` state; maps `thread_id` and `approval_request` into unified AgentEvent.
//! Note: `codex app-server` v0.179.0 omits `"jsonrpc":"2.0"` in responses, so responses are parsed leniently.

use capy_core::{
    AgentCapabilities, AgentEvent, AgentPluginNotification, AgentSessionCreateRequest,
    AgentSessionResumeRequest, AgentTurnRequest, CanonicalUsage, JsonRpcNotification,
    JsonRpcRequest, JsonRpcResponse, PermissionDecision, PingResult,
};
use capy_protocol_acp::PermissionArbiter;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use uuid::Uuid;

const AGENT_ID: &str = "codex";

struct CodexAppServer {
    stdin_tx: mpsc::Sender<String>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>,
    next_id: AtomicU64,
    _child: Arc<Mutex<Child>>,
}

impl CodexAppServer {
    async fn spawn_and_init(
        bin: &str,
        cwd: Option<&str>,
        session_id: String,
        st: PluginState,
    ) -> Result<Self, String> {
        let mut cmd = Command::new(bin);
        cmd.args(["app-server", "--listen", "stdio://"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if let Some(dir) = cwd {
            if !dir.is_empty() {
                cmd.current_dir(dir);
            }
        }
        for key in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"] {
            if let Ok(v) = std::env::var(key) {
                cmd.env(key, v);
            }
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed spawning codex app-server '{bin}': {e}"))?;
        let stdin = child.stdin.take().ok_or("failed capturing codex stdin")?;
        let stdout = child.stdout.take().ok_or("failed capturing codex stdout")?;

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(128);
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        tokio::spawn(async move {
            let mut w = stdin;
            while let Some(line) = stdin_rx.recv().await {
                if w.write_all(line.as_bytes()).await.is_err() || w.flush().await.is_err() {
                    break;
                }
            }
        });

        let pending_reader = pending.clone();
        let reply_tx = stdin_tx.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let Ok(val) = serde_json::from_str::<Value>(line.trim()) else {
                    continue;
                };
                // Response (note: codex app-server may omit `"jsonrpc"` field!).
                if let Some(id) = val.get("id").and_then(Value::as_u64) {
                    if val.get("method").is_none() {
                        if let Some(tx) = pending_reader.lock().await.remove(&id) {
                            if let Some(err) = val.get("error") {
                                let msg = err
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("app-server error")
                                    .to_owned();
                                let _ = tx.send(Err(msg));
                            } else {
                                let _ = tx.send(Ok(val.get("result").cloned().unwrap_or(Value::Null)));
                            }
                        }
                        continue;
                    }
                    // Server-initiated approval request.
                    let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                    if method.contains("approval") || method.contains("requestApproval") {
                        let params = val.get("params").cloned().unwrap_or(Value::Null);
                        let st_c = st.clone();
                        let sid_c = session_id.clone();
                        let tx_c = reply_tx.clone();
                        let req_id_val = val.get("id").cloned().unwrap_or(Value::from(id));
                        tokio::spawn(async move {
                            let tool = params
                                .get("tool")
                                .or_else(|| params.get("command"))
                                .and_then(Value::as_str)
                                .unwrap_or("codex_tool");
                            let policy = st_c
                                .sessions
                                .lock()
                                .await
                                .get(&sid_c)
                                .map(|s| s.last_policy.clone())
                                .unwrap_or_default();
                            let dec = st_c
                                .arbiter
                                .arbitrate(
                                    &sid_c,
                                    tool,
                                    params.get("reason").and_then(Value::as_str).unwrap_or(""),
                                    params.clone(),
                                    &policy,
                                    |emitted| {
                                        st_c.emit_event(
                                            &sid_c,
                                            AgentEvent::PermissionRequest { request: emitted },
                                        )
                                    },
                                )
                                .await;
                            let decision_str = match dec {
                                PermissionDecision::Allow => "accept",
                                PermissionDecision::Deny { .. } => "decline",
                            };
                            let wire = json!({"id": req_id_val, "result": {"decision": decision_str}});
                            if let Ok(mut s) = serde_json::to_string(&wire) {
                                s.push('\n');
                                let _ = tx_c.send(s).await;
                            }
                        });
                    }
                    continue;
                }

                // Server notification stream.
                if let Some(method) = val.get("method").and_then(Value::as_str) {
                    let params = val.get("params").unwrap_or(&Value::Null);
                    match method {
                        "item/agentMessage/delta" => {
                            if let Some(delta) = params.get("delta").and_then(Value::as_str) {
                                st.emit_event(
                                    &session_id,
                                    AgentEvent::TextDelta {
                                        session_id: session_id.clone(),
                                        text: delta.to_owned(),
                                    },
                                );
                            }
                        }
                        "thread/tokenUsage/updated" => {
                            if let Some(u) = params.get("tokenUsage").or_else(|| params.get("usage")) {
                                st.emit_event(
                                    &session_id,
                                    AgentEvent::Usage {
                                        session_id: session_id.clone(),
                                        usage: CanonicalUsage {
                                            input_tokens: u.get("inputTokens").or_else(|| u.get("input_tokens")).and_then(Value::as_u64).unwrap_or(0),
                                            output_tokens: u.get("outputTokens").or_else(|| u.get("output_tokens")).and_then(Value::as_u64).unwrap_or(0),
                                            cache_read_tokens: u.get("cachedInputTokens").and_then(Value::as_u64).unwrap_or(0),
                                            ..Default::default()
                                        },
                                        exact: true,
                                    },
                                );
                            }
                        }
                        _ => {}
                    }
                }
            }
            let mut guard = pending_reader.lock().await;
            for (_, tx) in guard.drain() {
                let _ = tx.send(Err("codex app-server exited".to_owned()));
            }
        });

        let srv = Self {
            stdin_tx,
            pending,
            next_id: AtomicU64::new(1),
            _child: Arc::new(Mutex::new(child)),
        };

        // Handshake verified against codex-cli 0.179.0.
        let _ = srv
            .request(
                "initialize",
                json!({"clientInfo": {"name": "capy", "version": "0.1.0"}}),
                Duration::from_secs(10),
            )
            .await?;
        Ok(srv)
    }

    async fn request(&self, method: &str, params: Value, timeout: Duration) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let msg = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let mut line = serde_json::to_string(&msg).map_err(|e| e.to_string())?;
        line.push('\n');
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        if self.stdin_tx.send(line).await.is_err() {
            self.pending.lock().await.remove(&id);
            return Err("codex app-server stdin closed".to_owned());
        }
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err("codex app-server channel dropped".to_owned()),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(format!("codex app-server '{method}' timed out"))
            }
        }
    }
}

struct CodexSession {
    thread_id: String,
    cwd: Option<String>,
    command_override: Option<String>,
    app_server: Option<Arc<CodexAppServer>>,
    last_policy: capy_core::PermissionPolicy,
}

#[derive(Clone)]
struct PluginState {
    sessions: Arc<Mutex<HashMap<String, CodexSession>>>,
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

fn find_codex_bin(override_cmd: Option<&str>) -> String {
    if let Some(c) = override_cmd {
        return c.to_owned();
    }
    if cfg!(windows) {
        "codex.cmd".to_owned()
    } else {
        "codex".to_owned()
    }
}

async fn run_codex_exec_fallback(
    st: &PluginState,
    req: &AgentTurnRequest,
    thread_id: &str,
    cwd: Option<&str>,
    command_override: Option<&str>,
) -> Result<String, String> {
    let bin = find_codex_bin(command_override);
    let mut cmd = Command::new(&bin);
    cmd.args(["exec", "--json"]);
    if !thread_id.starts_with("pending_") {
        cmd.args(["resume", thread_id]);
    }
    cmd.arg(&req.prompt)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    for key in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"] {
        if let Ok(v) = std::env::var(key) {
            cmd.env(key, v);
        }
    }

    let mut child = cmd.spawn().map_err(|e| format!("failed spawning '{bin}': {e}"))?;
    let stdout = child.stdout.take().ok_or("failed capturing codex stdout")?;
    let mut lines = BufReader::new(stdout).lines();
    let mut stop_reason = "end_turn".to_owned();

    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(val) = serde_json::from_str::<Value>(line.trim()) else {
            continue;
        };
        let ev_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        match ev_type {
            "thread.started" => {
                if let Some(tid) = val.get("thread_id").and_then(Value::as_str) {
                    st.sessions.lock().await.entry(req.session_id.clone()).and_modify(|s| {
                        s.thread_id = tid.to_owned();
                    });
                }
            }
            "item.completed" | "message" => {
                if let Some(text) = val
                    .get("item")
                    .and_then(|i| i.get("text"))
                    .or_else(|| val.get("text"))
                    .and_then(Value::as_str)
                {
                    st.emit_event(
                        &req.session_id,
                        AgentEvent::TextDelta {
                            session_id: req.session_id.clone(),
                            text: text.to_owned(),
                        },
                    );
                }
            }
            "approval_request" => {
                let tool = val.get("tool").and_then(Value::as_str).unwrap_or("codex_tool");
                let dec = st
                    .arbiter
                    .arbitrate(
                        &req.session_id,
                        tool,
                        val.get("reason").and_then(Value::as_str).unwrap_or(""),
                        val.clone(),
                        &req.permission_policy,
                        |emitted| st.emit_event(&req.session_id, AgentEvent::PermissionRequest { request: emitted }),
                    )
                    .await;
                if matches!(dec, PermissionDecision::Deny { .. }) {
                    let _ = child.kill().await;
                    stop_reason = "permission_denied".to_owned();
                    break;
                }
            }
            "turn.completed" => {
                if let Some(u) = val.get("usage") {
                    st.emit_event(
                        &req.session_id,
                        AgentEvent::Usage {
                            session_id: req.session_id.clone(),
                            usage: CanonicalUsage {
                                input_tokens: u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0),
                                output_tokens: u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0),
                                cache_read_tokens: u.get("cached_input_tokens").and_then(Value::as_u64).unwrap_or(0),
                                ..Default::default()
                            },
                            exact: true,
                        },
                    );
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
                mcp_injection: false,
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
            let thread_id = format!("pending_{}", Uuid::new_v4().simple());
            st.sessions.lock().await.insert(
                session_id.clone(),
                CodexSession {
                    thread_id: thread_id.clone(),
                    cwd: parsed.cwd,
                    command_override: parsed.command_override,
                    app_server: None,
                    last_policy: Default::default(),
                },
            );
            st.emit_event(
                &session_id,
                AgentEvent::SessionReady {
                    session_id: session_id.clone(),
                    native_session_id: thread_id.clone(),
                },
            );
            JsonRpcResponse::ok(id, json!({"session_id": session_id, "native_session_id": thread_id}))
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
                CodexSession {
                    thread_id: parsed.native_session_id.clone(),
                    cwd: parsed.cwd,
                    command_override: parsed.command_override,
                    app_server: None,
                    last_policy: Default::default(),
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
            let (mut thread_id, cwd, cmd_ov, existing_srv) = {
                let mut guard = st.sessions.lock().await;
                let Some(sess) = guard.get_mut(&parsed.session_id) else {
                    st.send_response(JsonRpcResponse::err(id, -32004, "session not found")).await;
                    return;
                };
                sess.last_policy = parsed.permission_policy.clone();
                (
                    sess.thread_id.clone(),
                    sess.cwd.clone(),
                    sess.command_override.clone(),
                    sess.app_server.clone(),
                )
            };

            // Preferred channel: `codex app-server --listen stdio://`.
            let bin = find_codex_bin(cmd_ov.as_deref());
            let app_srv = match existing_srv {
                Some(s) => Ok(s),
                None => CodexAppServer::spawn_and_init(&bin, cwd.as_deref(), parsed.session_id.clone(), st.clone())
                    .await
                    .map(Arc::new),
            };

            let turn_res = match app_srv {
                Ok(srv) => {
                    st.sessions.lock().await.entry(parsed.session_id.clone()).and_modify(|s| {
                        s.app_server = Some(srv.clone());
                    });
                    if thread_id.starts_with("pending_") {
                        if let Ok(started) = srv.request("thread/start", json!({"cwd": cwd}), Duration::from_secs(15)).await {
                            if let Some(tid) = started
                                .get("thread")
                                .and_then(|t| t.get("id"))
                                .or_else(|| started.get("threadId"))
                                .and_then(Value::as_str)
                            {
                                thread_id = tid.to_owned();
                                st.sessions.lock().await.entry(parsed.session_id.clone()).and_modify(|s| {
                                    s.thread_id = thread_id.clone();
                                });
                            }
                        }
                    }
                    match srv
                        .request(
                            "turn/start",
                            json!({
                                "threadId": thread_id,
                                "input": [{"type": "text", "text": parsed.prompt}]
                            }),
                            Duration::from_secs(300),
                        )
                        .await
                    {
                        Ok(_) => Ok("end_turn".to_owned()),
                        Err(_) => {
                            // Automatic fallback to `codex exec --json`.
                            run_codex_exec_fallback(&st, &parsed, &thread_id, cwd.as_deref(), cmd_ov.as_deref()).await
                        }
                    }
                }
                Err(_) => {
                    // Fallback to `codex exec --json` when app-server is unavailable.
                    run_codex_exec_fallback(&st, &parsed, &thread_id, cwd.as_deref(), cmd_ov.as_deref()).await
                }
            };

            match turn_res {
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
        "agent/turn_cancel" => {
            let sid = req.params.get("session_id").and_then(Value::as_str).unwrap_or("");
            let maybe = {
                let guard = st.sessions.lock().await;
                guard.get(sid).and_then(|s| s.app_server.clone().map(|srv| (srv, s.thread_id.clone())))
            };
            if let Some((srv, tid)) = maybe {
                let _ = srv
                    .request("turn/interrupt", json!({"threadId": tid}), Duration::from_secs(5))
                    .await;
            }
            JsonRpcResponse::ok(id, json!({"cancelled": true}))
        }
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
