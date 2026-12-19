use capy_core::{
    AgentPermissionRequest, PermissionDecision, PermissionPolicy,
};
use chrono::Utc;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::oneshot;
use uuid::Uuid;

/// Async HITL permission arbiter shared by Agent Gateway and ACP/CLI adapters:
/// - Allowlist auto-approves matching tools
/// - AskCaller waits for external caller approval via oneshot channel
/// - Timeout strictly resolves to Safe-Deny
#[derive(Clone, Default)]
pub struct PermissionArbiter {
    pending: Arc<RwLock<HashMap<String, oneshot::Sender<PermissionDecision>>>>,
}

impl PermissionArbiter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn arbitrate<F>(
        &self,
        session_id: &str,
        tool_name: &str,
        description: impl Into<String>,
        input: Value,
        policy: &PermissionPolicy,
        emit_request: F,
    ) -> PermissionDecision
    where
        F: FnOnce(AgentPermissionRequest),
    {
        match policy {
            PermissionPolicy::AllowAll => PermissionDecision::Allow,
            PermissionPolicy::SafeDenyAll => PermissionDecision::Deny {
                reason: "safe_deny_all policy".to_owned(),
            },
            PermissionPolicy::AllowList { tools } => {
                if tool_matches_allowlist(tool_name, tools) {
                    PermissionDecision::Allow
                } else {
                    PermissionDecision::Deny {
                        reason: format!("tool '{tool_name}' not in allowlist"),
                    }
                }
            }
            PermissionPolicy::AskCaller {
                timeout_secs,
                allow_tools,
            } => {
                if tool_matches_allowlist(tool_name, allow_tools) {
                    return PermissionDecision::Allow;
                }
                let req_id = format!("perm_{}", Uuid::new_v4().simple());
                let timeout = Duration::from_secs((*timeout_secs).max(1));
                let expires_at = Utc::now() + chrono::Duration::seconds((*timeout_secs).max(1) as i64);
                let (tx, rx) = oneshot::channel();
                self.pending.write().unwrap().insert(req_id.clone(), tx);

                emit_request(AgentPermissionRequest {
                    request_id: req_id.clone(),
                    session_id: session_id.to_owned(),
                    tool_name: tool_name.to_owned(),
                    description: description.into(),
                    input,
                    expires_at: Some(expires_at),
                });

                match tokio::time::timeout(timeout, rx).await {
                    Ok(Ok(decision)) => decision,
                    Ok(Err(_)) => PermissionDecision::Deny {
                        reason: "permission channel dropped (safe-deny)".to_owned(),
                    },
                    Err(_) => {
                        self.pending.write().unwrap().remove(&req_id);
                        PermissionDecision::Deny {
                            reason: format!("HITL approval timed out after {timeout_secs}s (safe-deny)"),
                        }
                    }
                }
            }
        }
    }

    pub fn reply(&self, request_id: &str, decision: PermissionDecision) -> bool {
        let tx = self.pending.write().unwrap().remove(request_id);
        match tx {
            Some(sender) => sender.send(decision).is_ok(),
            None => false,
        }
    }

    pub fn pending_count(&self) -> usize {
        self.pending.read().unwrap().len()
    }
}

pub fn tool_matches_allowlist(tool_name: &str, patterns: &[String]) -> bool {
    patterns.iter().any(|p| {
        if let Some(prefix) = p.strip_suffix('*') {
            tool_name.starts_with(prefix)
        } else {
            p == tool_name
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn allowlist_and_timeout_safe_deny() {
        let arb = PermissionArbiter::new();
        let dec1 = arb
            .arbitrate(
                "s1",
                "fs_read",
                "read file",
                json!({}),
                &PermissionPolicy::AllowList {
                    tools: vec!["fs_*".to_owned()],
                },
                |_| {},
            )
            .await;
        assert!(matches!(dec1, PermissionDecision::Allow));

        let dec2 = arb
            .arbitrate(
                "s1",
                "shell_exec",
                "run rm",
                json!({}),
                &PermissionPolicy::AskCaller {
                    timeout_secs: 1,
                    allow_tools: vec![],
                },
                |_| {},
            )
            .await;
        assert!(matches!(dec2, PermissionDecision::Deny { .. }));
    }

    #[tokio::test]
    async fn ask_caller_approves_when_replied() {
        let arb = PermissionArbiter::new();
        let arb_reply = arb.clone();
        let dec = arb
            .arbitrate(
                "s1",
                "edit_file",
                "edit",
                json!({"path":"a.rs"}),
                &PermissionPolicy::AskCaller {
                    timeout_secs: 5,
                    allow_tools: vec![],
                },
                move |req| {
                    let id = req.request_id.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        arb_reply.reply(&id, PermissionDecision::Allow);
                    });
                },
            )
            .await;
        assert!(matches!(dec, PermissionDecision::Allow));
    }
}
