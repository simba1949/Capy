use crate::ir::CanonicalUsage;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// Primitive 1: Standard Agent Gateway capability declaration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentCapabilities {
    #[serde(default)]
    pub streaming: bool,
    #[serde(default)]
    pub persistent_sessions: bool,
    #[serde(default)]
    pub resume: bool,
    #[serde(default)]
    pub tool_calling: bool,
    #[serde(default)]
    pub hitl_approval: bool,
    #[serde(default)]
    pub multimodal: bool,
    #[serde(default)]
    pub mcp_injection: bool,
    #[serde(default)]
    pub cancel: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct McpServerSpec {
    pub name: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Primitive 2: Session lifecycle mapping persisted in SQLite `agent_sessions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentSessionStatus {
    Active,
    Closed,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSessionRecord {
    pub session_id: String,
    pub agent_id: String,
    pub native_session_id: String,
    pub cwd: Option<String>,
    pub status: AgentSessionStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSessionCreateRequest {
    pub agent_id: String,
    pub cwd: Option<String>,
    pub model: Option<String>,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerSpec>,
    #[serde(default)]
    pub env_overrides: BTreeMap<String, String>,
    pub command_override: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentSessionResumeRequest {
    pub agent_id: String,
    pub session_id: String,
    pub native_session_id: String,
    pub cwd: Option<String>,
    #[serde(default)]
    pub mcp_servers: Vec<McpServerSpec>,
    pub command_override: Option<String>,
}

/// Primitive 3: Task turn submission / cancellation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentTurnRequest {
    pub session_id: String,
    pub native_session_id: String,
    pub prompt: String,
    #[serde(default)]
    pub permission_policy: PermissionPolicy,
}

/// Primitive 5: HITL permission arbitration policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PermissionPolicy {
    AllowAll,
    AllowList { tools: Vec<String> },
    AskCaller {
        #[serde(default = "default_hitl_timeout")]
        timeout_secs: u64,
        #[serde(default)]
        allow_tools: Vec<String>,
    },
    SafeDenyAll,
}

impl Default for PermissionPolicy {
    fn default() -> Self {
        Self::AskCaller {
            timeout_secs: default_hitl_timeout(),
            allow_tools: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "decision", rename_all = "snake_case")]
pub enum PermissionDecision {
    Allow,
    Deny { reason: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPermissionRequest {
    pub request_id: String,
    pub session_id: String,
    pub tool_name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub input: Value,
    pub expires_at: Option<DateTime<Utc>>,
}

/// Primitive 4: Unified Agent Gateway event stream.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent {
    SessionReady {
        session_id: String,
        native_session_id: String,
    },
    TextDelta {
        session_id: String,
        text: String,
    },
    ThinkingDelta {
        session_id: String,
        thinking: String,
    },
    ToolCall {
        session_id: String,
        call_id: String,
        name: String,
        #[serde(default)]
        input: Value,
    },
    ToolResult {
        session_id: String,
        call_id: String,
        output: Value,
        #[serde(default)]
        is_error: bool,
    },
    PermissionRequest {
        request: AgentPermissionRequest,
    },
    Usage {
        session_id: String,
        usage: CanonicalUsage,
        #[serde(default = "default_true")]
        exact: bool,
    },
    TurnCompleted {
        session_id: String,
        stop_reason: String,
        #[serde(default)]
        usage: Option<CanonicalUsage>,
    },
    Error {
        session_id: String,
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPluginNotification {
    pub agent_id: String,
    pub session_id: String,
    pub event: AgentEvent,
}

fn default_hitl_timeout() -> u64 {
    60
}

fn default_true() -> bool {
    true
}
