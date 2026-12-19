//! Reusable ACP (Agent Client Protocol) JSON-RPC 2.0 over stdio adapter.
//! Shared by `agent-antigravity` (`agy acp`) and any future ACP-native agent plugin.

use capy_core::{
    AgentCapabilities, AgentEvent, AgentPermissionRequest, CanonicalUsage, CapyError, CapyResult,
    JsonRpcRequest, JsonRpcResponse, McpServerSpec, PermissionDecision,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{mpsc, oneshot, Mutex};

pub struct AcpSessionHandle {
    pub native_session_id: String,
    pub capabilities: AgentCapabilities,
}

/// Callback invoked when an ACP server sends `session/request_permission`.
pub type AcpPermissionCallback = Arc<
    dyn Fn(AgentPermissionRequest) -> std::pin::Pin<Box<dyn std::future::Future<Output = PermissionDecision> + Send>>
        + Send
        + Sync,
>;

/// Reusable stdio JSON-RPC 2.0 client speaking standard Agent Client Protocol (ACP).
pub struct AcpConnection {
    stdin_tx: mpsc::Sender<String>,
    pending: Arc<Mutex<HashMap<u64, oneshot::Sender<CapyResult<Value>>>>>,
    next_id: AtomicU64,
    child: Arc<Mutex<Child>>,
    pub capabilities: AgentCapabilities,
}

impl AcpConnection {
    pub async fn spawn<F>(
        program: &str,
        args: &[String],
        cwd: Option<&str>,
        env: &[(String, String)],
        on_event: F,
        on_permission: Option<AcpPermissionCallback>,
    ) -> CapyResult<Self>
    where
        F: Fn(AgentEvent) + Send + Sync + 'static,
    {
        let mut cmd = Command::new(program);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        if let Some(dir) = cwd {
            if !dir.is_empty() {
                cmd.current_dir(dir);
            }
        }
        for (k, v) in env {
            cmd.env(k, v);
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| CapyError::Internal(format!("failed to spawn ACP agent '{program}': {e}")))?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| CapyError::Internal("failed capturing ACP stdin".to_owned()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| CapyError::Internal("failed capturing ACP stdout".to_owned()))?;

        let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(128);
        let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<CapyResult<Value>>>>> =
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
        let event_cb = Arc::new(on_event);
        tokio::spawn(async move {
            let mut lines = BufReader::new(stdout).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };

                // Incoming request from ACP agent (e.g. `session/request_permission`).
                if val.get("method").is_some() && val.get("id").is_some() {
                    let id = val.get("id").cloned().unwrap_or(Value::Null);
                    let method = val.get("method").and_then(Value::as_str).unwrap_or("");
                    let params = val.get("params").cloned().unwrap_or(Value::Null);
                    if method == "session/request_permission" {
                        let req_cb = on_permission.clone();
                        let tx = reply_tx.clone();
                        let ev_cb = event_cb.clone();
                        tokio::spawn(async move {
                            let session_id = params
                                .get("sessionId")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            let tool_call = params.get("toolCall");
                            let tool_name = tool_call
                                .and_then(|t| t.get("title").or_else(|| t.get("name")))
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                                .to_owned();
                            let req = AgentPermissionRequest {
                                request_id: id.to_string(),
                                session_id: session_id.clone(),
                                tool_name,
                                description: tool_call
                                    .and_then(|t| t.get("kind"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned(),
                                input: params.clone(),
                                expires_at: None,
                            };
                            ev_cb(AgentEvent::PermissionRequest {
                                request: req.clone(),
                            });
                            let decision = match req_cb {
                                Some(cb) => cb(req).await,
                                None => PermissionDecision::Deny {
                                    reason: "no HITL handler attached (safe-deny)".to_owned(),
                                },
                            };
                            let outcome = match decision {
                                PermissionDecision::Allow => json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
                                PermissionDecision::Deny { .. } => json!({"outcome": {"outcome": "cancelled"}}),
                            };
                            let resp = JsonRpcResponse::ok(id, outcome);
                            if let Ok(mut encoded) = serde_json::to_string(&resp) {
                                encoded.push('\n');
                                let _ = tx.send(encoded).await;
                            }
                        });
                    }
                    continue;
                }

                // Incoming notification (e.g. `session/update`).
                if val.get("method").and_then(Value::as_str) == Some("session/update") {
                    if let Some(params) = val.get("params") {
                        let session_id = params
                            .get("sessionId")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        if let Some(ev) = translate_acp_update_to_agent_event(session_id, params) {
                            event_cb(ev);
                        }
                    }
                    continue;
                }

                // Standard JSON-RPC response (lenient if `"jsonrpc"` is omitted).
                if val.get("method").is_none() {
                    if let Some(id) = val.get("id").and_then(Value::as_u64) {
                        if let Some(tx) = pending_reader.lock().await.remove(&id) {
                            let res = if let Some(err) = val.get("error") {
                                let msg = err
                                    .get("message")
                                    .and_then(Value::as_str)
                                    .unwrap_or("ACP error");
                                Err(CapyError::Protocol(format!("ACP error: {msg}")))
                            } else {
                                Ok(val.get("result").cloned().unwrap_or(Value::Null))
                            };
                            let _ = tx.send(res);
                        }
                    }
                }
            }
            let mut guard = pending_reader.lock().await;
            for (_, tx) in guard.drain() {
                let _ = tx.send(Err(CapyError::Internal("ACP process exited".to_owned())));
            }
        });

        let mut conn = Self {
            stdin_tx,
            pending,
            next_id: AtomicU64::new(1),
            child: Arc::new(Mutex::new(child)),
            capabilities: AgentCapabilities::default(),
        };

        // Standard ACP `initialize` handshake.
        let init_res = conn
            .request(
                "initialize",
                json!({
                    "protocolVersion": 1,
                    "clientCapabilities": {
                        "fs": {"readTextFile": true, "writeTextFile": true}
                    }
                }),
                Duration::from_secs(15),
            )
            .await?;
        conn.capabilities = parse_acp_capabilities(&init_res);
        Ok(conn)
    }

    pub async fn session_new(
        &self,
        cwd: Option<&str>,
        mcp_servers: &[McpServerSpec],
    ) -> CapyResult<String> {
        let mcp_json: Vec<Value> = mcp_servers
            .iter()
            .map(|m| {
                json!({
                    "name": m.name,
                    "command": m.command,
                    "args": m.args,
                    "env": m.env.iter().map(|(k,v)| json!({"name": k, "value": v})).collect::<Vec<_>>()
                })
            })
            .collect();
        let res = self
            .request(
                "session/new",
                json!({
                    "cwd": cwd.unwrap_or("."),
                    "mcpServers": mcp_json,
                }),
                Duration::from_secs(30),
            )
            .await?;
        res.get("sessionId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| CapyError::Protocol("ACP session/new missing sessionId".to_owned()))
    }

    pub async fn session_load(
        &self,
        native_session_id: &str,
        cwd: Option<&str>,
        mcp_servers: &[McpServerSpec],
    ) -> CapyResult<()> {
        let mcp_json: Vec<Value> = mcp_servers
            .iter()
            .map(|m| {
                json!({
                    "name": m.name,
                    "command": m.command,
                    "args": m.args,
                    "env": m.env.iter().map(|(k,v)| json!({"name": k, "value": v})).collect::<Vec<_>>()
                })
            })
            .collect();
        let _ = self
            .request(
                "session/load",
                json!({
                    "sessionId": native_session_id,
                    "cwd": cwd.unwrap_or("."),
                    "mcpServers": mcp_json,
                }),
                Duration::from_secs(30),
            )
            .await?;
        Ok(())
    }

    pub async fn session_prompt(&self, native_session_id: &str, prompt: &str) -> CapyResult<Value> {
        self.request(
            "session/prompt",
            json!({
                "sessionId": native_session_id,
                "prompt": [{"type": "text", "text": prompt}]
            }),
            Duration::from_secs(300),
        )
        .await
    }

    pub async fn session_cancel(&self, native_session_id: &str) -> CapyResult<()> {
        let notif = json!({
            "jsonrpc": "2.0",
            "method": "session/cancel",
            "params": {"sessionId": native_session_id}
        });
        let mut line = serde_json::to_string(&notif).unwrap_or_default();
        line.push('\n');
        self.stdin_tx
            .send(line)
            .await
            .map_err(|_| CapyError::Internal("ACP stdin closed".to_owned()))
    }

    pub async fn request(&self, method: &str, params: Value, timeout: Duration) -> CapyResult<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let req = JsonRpcRequest::new(Value::from(id), method, params);
        let mut line = serde_json::to_string(&req)
            .map_err(|e| CapyError::Protocol(format!("serialize ACP request failed: {e}")))?;
        line.push('\n');

        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(id, tx);
        if self.stdin_tx.send(line).await.is_err() {
            self.pending.lock().await.remove(&id);
            return Err(CapyError::Internal("ACP stdin closed".to_owned()));
        }

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(CapyError::Internal("ACP response channel dropped".to_owned())),
            Err(_) => {
                self.pending.lock().await.remove(&id);
                Err(CapyError::Internal(format!("ACP '{method}' timed out")))
            }
        }
    }

    pub async fn close(&self) {
        let mut child = self.child.lock().await;
        let _ = child.kill().await;
        let _ = child.wait().await;
    }
}

pub fn parse_acp_capabilities(init_result: &Value) -> AgentCapabilities {
    let caps = init_result.get("agentCapabilities");
    AgentCapabilities {
        streaming: true,
        persistent_sessions: true,
        resume: caps
            .and_then(|c| c.get("loadSession"))
            .and_then(Value::as_bool)
            .unwrap_or(true),
        tool_calling: true,
        hitl_approval: true,
        multimodal: caps
            .and_then(|c| c.get("promptCapabilities"))
            .and_then(|p| p.get("image"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
        mcp_injection: caps
            .and_then(|c| c.get("mcpCapabilities"))
            .is_some(),
        cancel: true,
    }
}

/// Map a standard ACP `session/update` notification into Capy's unified `AgentEvent`.
pub fn translate_acp_update_to_agent_event(session_id: &str, params: &Value) -> Option<AgentEvent> {
    let update = params.get("update").unwrap_or(params);
    let kind = update
        .get("sessionUpdate")
        .or_else(|| update.get("type"))
        .and_then(Value::as_str)?;
    match kind {
        "agent_message_chunk" => {
            let text = update
                .get("content")
                .and_then(|c| c.get("text"))
                .or_else(|| update.get("text"))
                .and_then(Value::as_str)?;
            Some(AgentEvent::TextDelta {
                session_id: session_id.to_owned(),
                text: text.to_owned(),
            })
        }
        "agent_thought_chunk" => {
            let thinking = update
                .get("content")
                .and_then(|c| c.get("text"))
                .or_else(|| update.get("thinking"))
                .and_then(Value::as_str)?;
            Some(AgentEvent::ThinkingDelta {
                session_id: session_id.to_owned(),
                thinking: thinking.to_owned(),
            })
        }
        "tool_call" => Some(AgentEvent::ToolCall {
            session_id: session_id.to_owned(),
            call_id: update
                .get("toolCallId")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
            name: update
                .get("title")
                .or_else(|| update.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_owned(),
            input: update.get("rawInput").cloned().unwrap_or(Value::Null),
        }),
        "tool_call_update" => {
            let status = update.get("status").and_then(Value::as_str).unwrap_or("");
            if status == "completed" || status == "failed" {
                Some(AgentEvent::ToolResult {
                    session_id: session_id.to_owned(),
                    call_id: update
                        .get("toolCallId")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned(),
                    output: update.get("rawOutput").cloned().unwrap_or(Value::Null),
                    is_error: status == "failed",
                })
            } else {
                None
            }
        }
        "usage_update" => {
            let usage = CanonicalUsage {
                input_tokens: update.get("inputTokens").and_then(Value::as_u64).unwrap_or(0),
                output_tokens: update.get("outputTokens").and_then(Value::as_u64).unwrap_or(0),
                cache_read_tokens: update.get("cacheReadTokens").and_then(Value::as_u64).unwrap_or(0),
                cache_write_tokens: update.get("cacheWriteTokens").and_then(Value::as_u64).unwrap_or(0),
                reasoning_tokens: update.get("reasoningTokens").and_then(Value::as_u64).unwrap_or(0),
            };
            Some(AgentEvent::Usage {
                session_id: session_id.to_owned(),
                usage,
                exact: true,
            })
        }
        _ => None,
    }
}
