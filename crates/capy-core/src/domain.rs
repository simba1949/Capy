use bitflags::bitflags;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProtocolKind {
    #[serde(rename = "openai_chat")]
    OpenAiChat,
    #[serde(rename = "openai_responses")]
    OpenAiResponses,
    AnthropicMessages,
    Gemini,
}

impl ProtocolKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ProtocolKind::OpenAiChat => "openai_chat",
            ProtocolKind::OpenAiResponses => "openai_responses",
            ProtocolKind::AnthropicMessages => "anthropic_messages",
            ProtocolKind::Gemini => "gemini",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ComplianceScope {
    ApiBilling,
    PersonalSubscription,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BillingMode {
    PayAsYouGo,
    LocalFree,
    IncludedInSubscription,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionChannel {
    ModelGateway,
    AgentGateway,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DataPlaneTier {
    Tier1Direct,
    Tier2AHook,
    Tier2BBridge,
    Tier3Managed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CredentialKind {
    ApiKey,
    OAuth,
    LocalSession,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountStatus {
    Active,
    RateLimited,
    Disabled,
    RiskFlagged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ViewMode {
    TwoLevel,
    Minimal,
    Explicit,
}

impl Default for ViewMode {
    fn default() -> Self {
        Self::TwoLevel
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingStrategy {
    Manual,
    Priority,
    SubscriptionFirst,
    CostFirst,
    CapabilityFirst,
    LatencyFirst,
    LoadBalance,
    Failover,
    Custom,
}

impl Default for RoutingStrategy {
    fn default() -> Self {
        Self::Priority
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaConfidence {
    Exact,
    Estimated,
    Exhausted,
}

impl QuotaConfidence {
    pub fn label(&self) -> &'static str {
        match self {
            QuotaConfidence::Exact => "L1 Exact",
            QuotaConfidence::Estimated => "L2 Estimated",
            QuotaConfidence::Exhausted => "L3 Exhausted",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum QuotaBucketKind {
    Balance,
    FixedCycle { cycle_secs: u64 },
    RollingWindow { window_secs: u64 },
    Unlimited,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QuotaUnit {
    Usd,
    Tokens,
    Requests,
}

/// Layer 1: Provider (protocol & common endpoint properties)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Provider {
    pub id: String,
    pub name: String,
    pub group: String,
    pub protocol: ProtocolKind,
    pub base_url: Option<String>,
    pub plugin_id: Option<String>,
    pub proxy_profile: Option<String>,
    pub endpoint_path: Option<String>,
    pub auth_header: Option<String>,
    pub auth_prefix: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Layer 2: Account (identity, pooling priority & risk status)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Account {
    pub id: String,
    pub provider_id: String,
    pub label: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_active")]
    pub status: AccountStatus,
    #[serde(default = "default_priority")]
    pub priority: u32,
    #[serde(default = "default_weight")]
    pub weight: u32,
    pub credential_id: Option<String>,
    pub subscription_id: String,
    pub proxy_profile: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
}

/// Layer 3: Credential reference (never holds plaintext secret!)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialRef {
    pub id: String,
    pub kind: CredentialKind,
    pub keychain_service: String,
    pub keychain_account: String,
}

impl CredentialRef {
    pub fn placeholder(&self) -> String {
        crate::credential_placeholder(&self.id)
    }
}

/// Layer 4: Subscription (billing plan & hard compliance scope)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Subscription {
    pub id: String,
    pub account_id: String,
    pub plan_name: String,
    pub compliance_scope: ComplianceScope,
    pub billing_mode: BillingMode,
    pub daily_budget_usd: Option<f64>,
    pub monthly_budget_usd: Option<f64>,
}

/// Layer 5: QuotaBucket (L1/L2/L3 calibrated balance or window)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaBucket {
    pub id: String,
    pub subscription_id: String,
    pub kind: QuotaBucketKind,
    pub limit: Option<f64>,
    #[serde(default)]
    pub used: f64,
    pub remaining: Option<f64>,
    pub unit: QuotaUnit,
    #[serde(default = "default_estimated")]
    pub confidence: QuotaConfidence,
    pub reset_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

/// Pricing per 1M tokens in USD.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Pricing {
    #[serde(default)]
    pub input_per_1m_usd: f64,
    #[serde(default)]
    pub output_per_1m_usd: f64,
    #[serde(default)]
    pub cache_read_per_1m_usd: f64,
    #[serde(default)]
    pub cache_write_per_1m_usd: f64,
}

impl Pricing {
    pub fn estimate_cost(
        &self,
        input_tokens: u64,
        output_tokens: u64,
        cache_read_tokens: u64,
        cache_write_tokens: u64,
    ) -> f64 {
        (input_tokens as f64 / 1_000_000.0) * self.input_per_1m_usd
            + (output_tokens as f64 / 1_000_000.0) * self.output_per_1m_usd
            + (cache_read_tokens as f64 / 1_000_000.0) * self.cache_read_per_1m_usd
            + (cache_write_tokens as f64 / 1_000_000.0) * self.cache_write_per_1m_usd
    }
}

/// Model capability matrix matched against `RequiredCapabilities`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityMatrix {
    #[serde(default = "default_true")]
    pub streaming: bool,
    #[serde(default = "default_true")]
    pub tool_calling: bool,
    #[serde(default)]
    pub reasoning: bool,
    #[serde(default)]
    pub reasoning_signature: bool,
    #[serde(default)]
    pub multimodal_image: bool,
    #[serde(default)]
    pub multimodal_pdf: bool,
    #[serde(default)]
    pub multimodal_audio_video: bool,
    #[serde(default)]
    pub caching_explicit: bool,
    #[serde(default)]
    pub caching_implicit: bool,
    #[serde(default)]
    pub structured_output: bool,
    #[serde(default)]
    pub builtin_web_search: bool,
    #[serde(default)]
    pub builtin_computer_use: bool,
    #[serde(default)]
    pub stateful_responses: bool,
}

impl Default for CapabilityMatrix {
    fn default() -> Self {
        Self {
            streaming: true,
            tool_calling: true,
            reasoning: false,
            reasoning_signature: false,
            multimodal_image: false,
            multimodal_pdf: false,
            multimodal_audio_video: false,
            caching_explicit: false,
            caching_implicit: false,
            structured_output: false,
            builtin_web_search: false,
            builtin_computer_use: false,
            stateful_responses: false,
        }
    }
}

impl CapabilityMatrix {
    pub fn score(&self) -> u32 {
        let flags = [
            self.streaming,
            self.tool_calling,
            self.reasoning,
            self.reasoning_signature,
            self.multimodal_image,
            self.multimodal_pdf,
            self.multimodal_audio_video,
            self.caching_explicit || self.caching_implicit,
            self.structured_output,
        ];
        flags.into_iter().filter(|b| *b).count() as u32
    }
}

bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
    pub struct RequiredCapabilities: u32 {
        const STREAMING              = 1 << 0;
        const TOOL_CALLING           = 1 << 1;
        const REASONING              = 1 << 2;
        const REASONING_SIGNATURE    = 1 << 3;
        const MULTIMODAL_IMAGE       = 1 << 4;
        const MULTIMODAL_PDF         = 1 << 5;
        const MULTIMODAL_AUDIO_VIDEO = 1 << 6;
        const EXPLICIT_CACHE_CONTROL = 1 << 7;
        const STRUCTURED_OUTPUT      = 1 << 8;
        const BUILTIN_WEB_SEARCH     = 1 << 9;
        const BUILTIN_COMPUTER_USE   = 1 << 10;
        const STATEFUL_CONTEXT       = 1 << 11;
    }
}

/// Layer 6a: ModelSpec (physical model instance served via Model Gateway)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelSpec {
    pub id: String,
    pub group: String,
    pub provider_id: String,
    pub upstream_model: Option<String>,
    #[serde(default = "default_model_gateway")]
    pub execution_channel: ExecutionChannel,
    #[serde(default = "default_tier1")]
    pub tier: DataPlaneTier,
    #[serde(default)]
    pub pricing: Pricing,
    #[serde(default)]
    pub capabilities: CapabilityMatrix,
    pub proxy_profile: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub context_window: Option<u32>,
    pub max_output_tokens: Option<u32>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl ModelSpec {
    pub fn canonical_id(&self) -> String {
        format!("{}/{}", self.group, self.id)
    }

    pub fn effective_upstream_model(&self) -> &str {
        self.upstream_model.as_deref().unwrap_or(&self.id)
    }
}

/// Layer 6b: NativeAgent (subscription-backed native CLI agent — Agent Gateway ONLY)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NativeAgent {
    pub id: String,
    pub group: String,
    pub account_id: String,
    pub subscription_id: String,
    pub execution_channel: ExecutionChannel,
    pub adapter: String,
    #[serde(default)]
    pub capabilities: BTreeMap<String, bool>,
}

/// A resolved physical dispatch candidate combining all 6 layers.
#[derive(Debug, Clone)]
pub struct ResolvedCandidate {
    pub provider: Provider,
    pub account: Account,
    pub credential: Option<CredentialRef>,
    pub subscription: Subscription,
    pub model: ModelSpec,
    pub resolved_proxy_profile: Option<String>,
}

impl ResolvedCandidate {
    pub fn candidate_key(&self) -> String {
        format!("{}:{}/{}", self.provider.group, self.account.label, self.model.id)
    }

    pub fn health_key(&self) -> String {
        format!("{}:{}", self.provider.id, self.account.id)
    }

    pub fn is_model_gateway_compliant(&self) -> bool {
        self.subscription.compliance_scope == ComplianceScope::ApiBilling
            && self.model.execution_channel == ExecutionChannel::ModelGateway
            && self.model.tier != DataPlaneTier::Tier3Managed
    }
}

/// OpenAI-compatible `/v1/models` projection entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectedModel {
    pub id: String,
    pub object: String,
    pub created: i64,
    pub owned_by: String,
}

/// Route definition for virtual `capy/*` models.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoutePolicy {
    pub virtual_model: String,
    #[serde(default)]
    pub strategy: RoutingStrategy,
    #[serde(default)]
    pub candidates: Vec<String>,
    pub compat_mode: Option<crate::CompatMode>,
}

/// Alias rule for client spoofing (e.g. `claude-sonnet-*` -> `capy/coding-fast`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelAliasRule {
    pub pattern: String,
    pub target: String,
    #[serde(default)]
    pub spoof_response_model: bool,
}

impl ModelAliasRule {
    pub fn matches(&self, model: &str) -> bool {
        if let Some(prefix) = self.pattern.strip_suffix('*') {
            model.starts_with(prefix)
        } else {
            self.pattern == model
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_active() -> AccountStatus {
    AccountStatus::Active
}
fn default_priority() -> u32 {
    100
}
fn default_weight() -> u32 {
    1
}
fn default_estimated() -> QuotaConfidence {
    QuotaConfidence::Estimated
}
fn default_model_gateway() -> ExecutionChannel {
    ExecutionChannel::ModelGateway
}
fn default_tier1() -> DataPlaneTier {
    DataPlaneTier::Tier1Direct
}
