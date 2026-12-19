use crate::domain::{DataPlaneTier, ProtocolKind};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginKind {
    Provider,
    Auth,
    Protocol,
    AgentAdapter,
    Router,
    Monitor,
    ClientIntegration,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PluginPermissions {
    #[serde(default)]
    pub network_hosts: Vec<String>,
    #[serde(default)]
    pub read_credentials: Vec<String>,
    #[serde(default)]
    pub filesystem_read: Vec<String>,
    #[serde(default)]
    pub spawn_subprocesses: bool,
}

/// Manifest stored at `~/.capy/plugins/<id>/plugin.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PluginManifest {
    pub id: String,
    pub name: String,
    pub version: String,
    pub kind: PluginKind,
    #[serde(default = "default_tier1")]
    pub tier: DataPlaneTier,
    pub runtime: String,
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub protocols: Vec<ProtocolKind>,
    #[serde(default)]
    pub permissions: PluginPermissions,
}

/// JSON-RPC 2.0 request envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: Value,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl JsonRpcRequest {
    pub fn new(id: impl Into<Value>, method: impl Into<String>, params: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id: id.into(),
            method: method.into(),
            params,
        }
    }
}

/// JSON-RPC 2.0 notification envelope (no `id` field; used for streaming `agent/event`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcNotification {
    pub jsonrpc: String,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

impl JsonRpcNotification {
    pub fn new(method: impl Into<String>, params: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            method: method.into(),
            params,
        }
    }
}

/// JSON-RPC 2.0 response envelope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

impl JsonRpcResponse {
    pub fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn err(id: Value, code: i32, message: impl Into<String>) -> Self {
        Self {
            jsonrpc: "2.0".to_owned(),
            id,
            result: None,
            error: Some(JsonRpcError {
                code,
                message: message.into(),
                data: None,
            }),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcError {
    pub code: i32,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlanTransportRequest {
    pub provider_id: String,
    pub protocol: ProtocolKind,
    pub base_url: Option<String>,
    pub endpoint_path: Option<String>,
    pub upstream_model: String,
    /// Only the credential ID is passed to Tier 1 plugins — NEVER the secret itself.
    pub credential_id: Option<String>,
    #[serde(default)]
    pub custom_headers: BTreeMap<String, String>,
    #[serde(default)]
    pub stream: bool,
}

/// Returned by Tier 1 plugins; headers may contain `{{capy:cred:<id>}}` placeholders.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransportPlan {
    pub url: String,
    pub method: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub protocol: ProtocolKind,
    #[serde(default)]
    pub tier: DataPlaneTier,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PingResult {
    pub status: String,
    pub pid: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoverModelsRequest {
    pub provider_id: String,
    pub base_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiscoverModelsResult {
    #[serde(default)]
    pub models: Vec<String>,
}

/// Tier 2A hook input: plugin may transform headers/URL/body (e.g., Vertex envelope / custom HMAC).
/// Secret values are NEVER sent — placeholders `{{capy:cred:<id>}}` stay unexpanded until kernel sends.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransformRequestInput {
    pub provider_id: String,
    pub protocol: ProtocolKind,
    pub url: String,
    pub method: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body_json: Value,
    pub upstream_model: String,
    pub credential_id: Option<String>,
    #[serde(default)]
    pub stream: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransformRequestResult {
    pub url: String,
    pub method: String,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    pub body_json: Value,
}

/// Tier 2B local bridge handshake (mandatory 256-bit `X-Capy-Bridge-Token` authentication).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BridgeStartRequest {
    pub provider_id: String,
    /// 64-char hex string representing 256 bits of CSPRNG entropy generated by `capyd`.
    pub bridge_token: String,
    pub protocol: ProtocolKind,
    pub base_url: Option<String>,
    pub upstream_model: String,
    pub credential_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BridgeStartResult {
    /// Ephemeral loopback HTTP endpoint (`http://127.0.0.1:<port>/...`).
    pub endpoint_url: String,
    pub protocol: ProtocolKind,
}

/// Custom Router Plugin metadata (strictly post-PolicyGuard; NO credentials or prompt bodies).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouterCandidateInfo {
    pub key: String,
    pub provider_id: String,
    pub group: String,
    pub model_id: String,
    pub priority: u32,
    pub input_per_1m_usd: f64,
    pub output_per_1m_usd: f64,
    pub capability_score: u32,
    pub billing_mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouterRankRequest {
    pub requested_model: String,
    pub stream: bool,
    pub candidates: Vec<RouterCandidateInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouterRankResult {
    /// Ordered list of candidate `key` strings (unknown keys are ignored by kernel).
    pub ordered_keys: Vec<String>,
}

fn default_tier1() -> DataPlaneTier {
    DataPlaneTier::Tier1Direct
}

impl Default for DataPlaneTier {
    fn default() -> Self {
        DataPlaneTier::Tier1Direct
    }
}
