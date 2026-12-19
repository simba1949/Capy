use crate::compat::CompatMode;
use crate::domain::{
    Account, AccountStatus, BillingMode, CapabilityMatrix, ComplianceScope, CredentialKind,
    CredentialRef, DataPlaneTier, ExecutionChannel, ModelAliasRule, ModelSpec, NativeAgent,
    Pricing, ProtocolKind, Provider, QuotaBucket, QuotaBucketKind, QuotaConfidence, QuotaUnit,
    RoutePolicy, RoutingStrategy, Subscription, ViewMode,
};
use crate::error::{CapyError, CapyResult};
use crate::paths::CapyPaths;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

pub const KEYCHAIN_SERVICE: &str = "capy";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ListenMode {
    Local,
    Lan,
    Public,
}

impl Default for ListenMode {
    fn default() -> Self {
        Self::Local
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    #[serde(default)]
    pub listen_mode: ListenMode,
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_true")]
    pub auth_required: bool,
    pub ipc_endpoint: Option<String>,
    /// Allowed source IPs/CIDRs when `listen_mode = "lan"` (empty = allow RFC1918 + loopback).
    #[serde(default)]
    pub lan_allowlist: Vec<String>,
    #[serde(default)]
    pub mdns_enabled: bool,
    /// TLS cert/key paths (required for `listen_mode = "public"` unless `tunnel_mode` is set).
    pub tls_cert_path: Option<String>,
    pub tls_key_path: Option<String>,
    /// Optional secure tunnel mode: `"tailscale"` or `"cloudflare_tunnel"`.
    pub tunnel_mode: Option<String>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen_mode: ListenMode::Local,
            host: default_host(),
            port: default_port(),
            auth_required: true,
            ipc_endpoint: None,
            lan_allowlist: Vec::new(),
            mdns_enabled: false,
            tls_cert_path: None,
            tls_key_path: None,
            tunnel_mode: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default = "default_flush_ms")]
    pub ledger_flush_interval_ms: u64,
    #[serde(default = "default_batch_size")]
    pub ledger_batch_size: usize,
    #[serde(default = "default_warn_ratio")]
    pub budget_warn_ratio: f64,
    #[serde(default = "default_cb_threshold")]
    pub circuit_breaker_threshold: u32,
    #[serde(default = "default_cb_cooldown")]
    pub circuit_breaker_cooldown_secs: u64,
    #[serde(default = "default_ping_interval")]
    pub plugin_ping_interval_secs: u64,
    #[serde(default = "default_ping_timeout")]
    pub plugin_ping_timeout_ms: u64,
    #[serde(default = "default_max_timeouts")]
    pub plugin_max_timeouts: u32,
    #[serde(default = "default_quarantine_crashes")]
    pub plugin_quarantine_crashes: u32,
    #[serde(default = "default_quarantine_window")]
    pub plugin_quarantine_window_secs: u64,
    #[serde(default)]
    pub allow_client_downgrade_header: bool,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            log_level: default_log_level(),
            ledger_flush_interval_ms: default_flush_ms(),
            ledger_batch_size: default_batch_size(),
            budget_warn_ratio: default_warn_ratio(),
            circuit_breaker_threshold: default_cb_threshold(),
            circuit_breaker_cooldown_secs: default_cb_cooldown(),
            plugin_ping_interval_secs: default_ping_interval(),
            plugin_ping_timeout_ms: default_ping_timeout(),
            plugin_max_timeouts: default_max_timeouts(),
            plugin_quarantine_crashes: default_quarantine_crashes(),
            plugin_quarantine_window_secs: default_quarantine_window(),
            allow_client_downgrade_header: false,
        }
    }
}

/// Top-level `config/capy.toml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CapyToml {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub view_mode: ViewMode,
    #[serde(default)]
    pub compat_mode: CompatMode,
    pub default_proxy: Option<String>,
    #[serde(default)]
    pub runtime: RuntimeConfig,
}

/// Entry in `config/proxies.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProxyProfile {
    pub url: String,
    #[serde(default)]
    pub no_proxy: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProxiesToml {
    #[serde(default)]
    pub proxies: BTreeMap<String, ProxyProfile>,
}

/// Top-level `config/routes.toml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RoutesToml {
    pub default_route: Option<String>,
    #[serde(default)]
    pub routes: BTreeMap<String, RouteEntryToml>,
    #[serde(default)]
    pub aliases: Vec<ModelAliasRule>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteEntryToml {
    #[serde(default)]
    pub strategy: RoutingStrategy,
    #[serde(default)]
    pub candidates: Vec<String>,
    pub compat_mode: Option<CompatMode>,
}

/// `config/local.override.toml` (highest priority overrides).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LocalOverrideToml {
    pub host: Option<String>,
    pub port: Option<u16>,
    pub auth_required: Option<bool>,
    pub view_mode: Option<ViewMode>,
    pub compat_mode: Option<CompatMode>,
    pub default_proxy: Option<String>,
    pub default_route: Option<String>,
    pub log_level: Option<String>,
    pub allow_client_downgrade_header: Option<bool>,
}

/// `config/providers.d/*.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderFileToml {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub group: Option<String>,
    pub protocol: ProtocolKind,
    pub base_url: Option<String>,
    pub plugin: Option<String>,
    pub proxy: Option<String>,
    pub endpoint_path: Option<String>,
    pub auth_header: Option<String>,
    pub auth_prefix: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub accounts: Vec<AccountEntryToml>,
    #[serde(default)]
    pub models: Vec<ModelEntryToml>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AccountEntryToml {
    pub id: String,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_priority")]
    pub priority: u32,
    #[serde(default = "default_weight")]
    pub weight: u32,
    pub credential_id: Option<String>,
    #[serde(default = "default_cred_kind")]
    pub credential_kind: CredentialKind,
    pub proxy: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub subscription: SubscriptionEntryToml,
    #[serde(default)]
    pub quota_buckets: Vec<QuotaBucketEntryToml>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubscriptionEntryToml {
    #[serde(default = "default_plan_name")]
    pub plan_name: String,
    #[serde(default = "default_api_billing")]
    pub compliance_scope: ComplianceScope,
    #[serde(default = "default_payg")]
    pub billing_mode: BillingMode,
    pub daily_budget_usd: Option<f64>,
    pub monthly_budget_usd: Option<f64>,
}

impl Default for SubscriptionEntryToml {
    fn default() -> Self {
        Self {
            plan_name: default_plan_name(),
            compliance_scope: ComplianceScope::ApiBilling,
            billing_mode: BillingMode::PayAsYouGo,
            daily_budget_usd: None,
            monthly_budget_usd: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuotaBucketEntryToml {
    pub id: String,
    pub kind: QuotaBucketKind,
    pub limit: Option<f64>,
    #[serde(default = "default_unit_usd")]
    pub unit: QuotaUnit,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelEntryToml {
    pub id: String,
    pub upstream_model: Option<String>,
    #[serde(default = "default_model_gateway")]
    pub execution_channel: ExecutionChannel,
    #[serde(default = "default_tier1")]
    pub tier: DataPlaneTier,
    #[serde(default)]
    pub pricing: Pricing,
    #[serde(default)]
    pub capabilities: CapabilityMatrix,
    pub proxy: Option<String>,
    #[serde(default)]
    pub aliases: Vec<String>,
    pub context_window: Option<u32>,
    pub max_output_tokens: Option<u32>,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// `config/agents.d/*.toml` (loaded for compliance registry validation; executed in Phase 2).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentFileToml {
    pub id: String,
    pub group: String,
    pub adapter: String,
    #[serde(default = "default_personal_sub")]
    pub compliance_scope: ComplianceScope,
    #[serde(default = "default_agent_gateway")]
    pub execution_channel: ExecutionChannel,
    #[serde(default)]
    pub capabilities: BTreeMap<String, bool>,
}

/// Fully validated merged configuration snapshot.
#[derive(Debug, Clone)]
pub struct LoadedConfig {
    pub core: CapyToml,
    pub proxies: BTreeMap<String, ProxyProfile>,
    pub default_route: Option<String>,
    pub routes: BTreeMap<String, RoutePolicy>,
    pub aliases: Vec<ModelAliasRule>,
    pub providers: Vec<Provider>,
    pub accounts: Vec<Account>,
    pub credentials: Vec<CredentialRef>,
    pub subscriptions: Vec<Subscription>,
    pub quota_buckets: Vec<QuotaBucket>,
    pub models: Vec<ModelSpec>,
    pub native_agents: Vec<NativeAgent>,
}

const FORBIDDEN_SECRET_KEYS: &[&str] = &[
    "api_key",
    "apikey",
    "oauth_token",
    "access_token",
    "refresh_token",
    "secret",
    "client_secret",
    "password",
    "bearer_token",
];

/// Reject any TOML document containing forbidden plaintext secret field names.
fn reject_plaintext_secret_keys(value: &toml::Value, file: &Path) -> CapyResult<()> {
    match value {
        toml::Value::Table(map) => {
            for (k, v) in map {
                let lower = k.to_lowercase();
                if FORBIDDEN_SECRET_KEYS.contains(&lower.as_str()) {
                    return Err(CapyError::Config(format!(
                        "forbidden plaintext secret field '{}' in {} — store secrets in OS keychain and reference via credential_id",
                        k,
                        file.display()
                    )));
                }
                reject_plaintext_secret_keys(v, file)?;
            }
        }
        toml::Value::Array(items) => {
            for item in items {
                reject_plaintext_secret_keys(item, file)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn read_toml<T: for<'de> Deserialize<'de>>(path: &Path) -> CapyResult<T> {
    let raw = std::fs::read_to_string(path)
        .map_err(|e| CapyError::Config(format!("failed to read {}: {e}", path.display())))?;
    let val: toml::Value = toml::from_str(&raw)
        .map_err(|e| CapyError::Config(format!("invalid TOML in {}: {e}", path.display())))?;
    reject_plaintext_secret_keys(&val, path)?;
    val.try_into()
        .map_err(|e| CapyError::Config(format!("schema error in {}: {e}", path.display())))
}

impl LoadedConfig {
    /// Load and validate all modular TOML files from `paths.config_dir`.
    pub fn load(paths: &CapyPaths) -> CapyResult<Self> {
        let mut core: CapyToml = if paths.capy_toml().exists() {
            read_toml(&paths.capy_toml())?
        } else {
            CapyToml::default()
        };

        let proxies_toml: ProxiesToml = if paths.proxies_toml().exists() {
            read_toml(&paths.proxies_toml())?
        } else {
            ProxiesToml::default()
        };

        let routes_toml: RoutesToml = if paths.routes_toml().exists() {
            read_toml(&paths.routes_toml())?
        } else {
            RoutesToml::default()
        };

        let mut default_route = routes_toml.default_route;

        if paths.local_override_toml().exists() {
            let ov: LocalOverrideToml = read_toml(&paths.local_override_toml())?;
            if let Some(h) = ov.host {
                core.server.host = h;
            }
            if let Some(p) = ov.port {
                core.server.port = p;
            }
            if let Some(a) = ov.auth_required {
                core.server.auth_required = a;
            }
            if let Some(v) = ov.view_mode {
                core.view_mode = v;
            }
            if let Some(c) = ov.compat_mode {
                core.compat_mode = c;
            }
            if let Some(dp) = ov.default_proxy {
                core.default_proxy = Some(dp);
            }
            if let Some(dr) = ov.default_route {
                default_route = Some(dr);
            }
            if let Some(ll) = ov.log_level {
                core.runtime.log_level = ll;
            }
            if let Some(allow) = ov.allow_client_downgrade_header {
                core.runtime.allow_client_downgrade_header = allow;
            }
        }

        // Validate proxies URL scheme.
        for (name, profile) in &proxies_toml.proxies {
            let u = profile.url.to_lowercase();
            let valid = u.starts_with("http://")
                || u.starts_with("https://")
                || u.starts_with("socks5://")
                || u.starts_with("socks5h://");
            if !valid {
                return Err(CapyError::Config(format!(
                    "proxy '{name}' has unsupported URL scheme: {}",
                    profile.url
                )));
            }
        }

        // Validate default proxy reference.
        if let Some(dp) = &core.default_proxy {
            if dp != "direct" && !proxies_toml.proxies.contains_key(dp) {
                return Err(CapyError::Config(format!(
                    "default_proxy '{dp}' not found in proxies.toml"
                )));
            }
        }

        // SPEC §8.2 hard security policy for LAN / Public exposure.
        match core.server.listen_mode {
            ListenMode::Lan => {
                if !core.server.auth_required {
                    return Err(CapyError::Config(
                        "listen_mode = 'lan' MUST enforce auth_required = true (remote tokens required)".to_owned(),
                    ));
                }
            }
            ListenMode::Public => {
                if !core.server.auth_required {
                    return Err(CapyError::Config(
                        "listen_mode = 'public' MUST enforce auth_required = true".to_owned(),
                    ));
                }
                let has_tls = core.server.tls_cert_path.as_deref().is_some_and(|c| Path::new(c).exists())
                    && core.server.tls_key_path.as_deref().is_some_and(|k| Path::new(k).exists());
                let has_tunnel = matches!(
                    core.server.tunnel_mode.as_deref(),
                    Some("tailscale") | Some("cloudflare_tunnel")
                );
                if !has_tls && !has_tunnel {
                    return Err(CapyError::Config(
                        "listen_mode = 'public' forbids plain HTTP — configure tls_cert_path/tls_key_path or tunnel_mode ('tailscale' | 'cloudflare_tunnel')".to_owned(),
                    ));
                }
            }
            ListenMode::Local => {}
        }

        // Load routes.
        let mut routes = BTreeMap::new();
        for (name, entry) in routes_toml.routes {
            let virtual_model = if name.starts_with(crate::VIRTUAL_MODEL_PREFIX) {
                name.clone()
            } else {
                format!("{}{name}", crate::VIRTUAL_MODEL_PREFIX)
            };
            routes.insert(
                virtual_model.clone(),
                RoutePolicy {
                    virtual_model,
                    strategy: entry.strategy,
                    candidates: entry.candidates,
                    compat_mode: entry.compat_mode,
                },
            );
        }

        let mut providers = Vec::new();
        let mut accounts = Vec::new();
        let mut credentials = Vec::new();
        let mut subscriptions = Vec::new();
        let mut quota_buckets = Vec::new();
        let mut models = Vec::new();
        let now = Utc::now();

        let providers_dir = paths.providers_dir();
        if providers_dir.exists() {
            let mut files = collect_toml_files(&providers_dir)?;
            files.sort();
            for file in files {
                let pf: ProviderFileToml = read_toml(&file)?;
                let group = pf.group.clone().unwrap_or_else(|| pf.id.clone());
                if let Some(proxy) = &pf.proxy {
                    validate_proxy_ref(proxy, &proxies_toml.proxies, &pf.id)?;
                }
                providers.push(Provider {
                    id: pf.id.clone(),
                    name: pf.name,
                    group: group.clone(),
                    protocol: pf.protocol,
                    base_url: pf.base_url,
                    plugin_id: pf.plugin,
                    proxy_profile: pf.proxy,
                    endpoint_path: pf.endpoint_path,
                    auth_header: pf.auth_header,
                    auth_prefix: pf.auth_prefix,
                    headers: pf.headers,
                    enabled: pf.enabled,
                });

                for acc in pf.accounts {
                    if let Some(proxy) = &acc.proxy {
                        validate_proxy_ref(proxy, &proxies_toml.proxies, &acc.id)?;
                    }
                    let sub_id = format!("sub:{}:{}", pf.id, acc.id);
                    let cred_id = acc.credential_id.clone();
                    if let Some(cid) = &cred_id {
                        credentials.push(CredentialRef {
                            id: cid.clone(),
                            kind: acc.credential_kind,
                            keychain_service: KEYCHAIN_SERVICE.to_owned(),
                            keychain_account: cid.clone(),
                        });
                    }
                    subscriptions.push(Subscription {
                        id: sub_id.clone(),
                        account_id: acc.id.clone(),
                        plan_name: acc.subscription.plan_name,
                        compliance_scope: acc.subscription.compliance_scope,
                        billing_mode: acc.subscription.billing_mode,
                        daily_budget_usd: acc.subscription.daily_budget_usd,
                        monthly_budget_usd: acc.subscription.monthly_budget_usd,
                    });
                    for qb in acc.quota_buckets {
                        quota_buckets.push(QuotaBucket {
                            id: qb.id,
                            subscription_id: sub_id.clone(),
                            kind: qb.kind,
                            limit: qb.limit,
                            used: 0.0,
                            remaining: qb.limit,
                            unit: qb.unit,
                            confidence: QuotaConfidence::Estimated,
                            reset_at: None,
                            updated_at: now,
                        });
                    }
                    accounts.push(Account {
                        id: acc.id.clone(),
                        provider_id: pf.id.clone(),
                        label: acc.label.unwrap_or_else(|| acc.id.clone()),
                        enabled: acc.enabled,
                        status: AccountStatus::Active,
                        priority: acc.priority,
                        weight: acc.weight.max(1),
                        credential_id: cred_id,
                        subscription_id: sub_id,
                        proxy_profile: acc.proxy,
                        headers: acc.headers,
                    });
                }

                for m in pf.models {
                    if let Some(proxy) = &m.proxy {
                        validate_proxy_ref(proxy, &proxies_toml.proxies, &m.id)?;
                    }
                    models.push(ModelSpec {
                        id: m.id,
                        group: group.clone(),
                        provider_id: pf.id.clone(),
                        upstream_model: m.upstream_model,
                        execution_channel: m.execution_channel,
                        tier: m.tier,
                        pricing: m.pricing,
                        capabilities: m.capabilities,
                        proxy_profile: m.proxy,
                        aliases: m.aliases,
                        context_window: m.context_window,
                        max_output_tokens: m.max_output_tokens,
                        enabled: m.enabled,
                    });
                }
            }
        }

        let mut native_agents = Vec::new();
        let agents_dir = paths.agents_dir();
        if agents_dir.exists() {
            let mut files = collect_toml_files(&agents_dir)?;
            files.sort();
            for file in files {
                let af: AgentFileToml = read_toml(&file)?;
                let sub_id = format!("sub:agent:{}", af.id);
                let acc_id = format!("acc:agent:{}", af.id);
                subscriptions.push(Subscription {
                    id: sub_id.clone(),
                    account_id: acc_id.clone(),
                    plan_name: af.id.clone(),
                    compliance_scope: af.compliance_scope,
                    billing_mode: BillingMode::IncludedInSubscription,
                    daily_budget_usd: None,
                    monthly_budget_usd: None,
                });
                native_agents.push(NativeAgent {
                    id: af.id,
                    group: af.group,
                    account_id: acc_id,
                    subscription_id: sub_id,
                    execution_channel: af.execution_channel,
                    adapter: af.adapter,
                    capabilities: af.capabilities,
                });
            }
        }

        Ok(Self {
            core,
            proxies: proxies_toml.proxies,
            default_route,
            routes,
            aliases: routes_toml.aliases,
            providers,
            accounts,
            credentials,
            subscriptions,
            quota_buckets,
            models,
            native_agents,
        })
    }

    /// Generate starter TOML config templates (no secrets, no hardcoded provider URLs).
    pub fn write_default_configs(paths: &CapyPaths) -> CapyResult<()> {
        paths.ensure_dirs()?;
        if !paths.capy_toml().exists() {
            let content = r#"view_mode = "two_level"
compat_mode = "strict"
# default_proxy = "clash"

[server]
listen_mode = "local"
host = "127.0.0.1"
port = 18080
auth_required = true

[runtime]
log_level = "info"
ledger_flush_interval_ms = 50
ledger_batch_size = 100
budget_warn_ratio = 0.8
circuit_breaker_threshold = 3
circuit_breaker_cooldown_secs = 30
plugin_ping_interval_secs = 10
plugin_ping_timeout_ms = 2000
plugin_max_timeouts = 3
plugin_quarantine_crashes = 5
plugin_quarantine_window_secs = 300
allow_client_downgrade_header = false
"#;
            std::fs::write(paths.capy_toml(), content)?;
        }
        if !paths.proxies_toml().exists() {
            let content = r#"# Define named proxy profiles (HTTP / HTTPS / SOCKS5).
# Priority: model override > provider > global default > direct.
#
# [proxies.clash]
# url = "http://127.0.0.1:7890"
# no_proxy = "127.0.0.1,localhost"
"#;
            std::fs::write(paths.proxies_toml(), content)?;
        }
        if !paths.routes_toml().exists() {
            let content = r#"# Virtual models exposed under capy/*
# default_route = "capy/auto"
#
# [routes.auto]
# strategy = "cost_first"
# candidates = ["openai/gpt-4o-mini", "anthropic/claude-sonnet-4-20250514"]
#
# [[aliases]]
# pattern = "claude-sonnet-*"
# target = "capy/auto"
# spoof_response_model = true
"#;
            std::fs::write(paths.routes_toml(), content)?;
        }
        let example_provider = paths.providers_dir().join("_example_openai.toml");
        if !example_provider.exists() {
            let content = r#"# Files starting with '_' or '.' are ignored.
# Copy to openai.toml and run: capy cred set openai_default
id = "openai"
name = "OpenAI Compatible"
group = "openai"
protocol = "openai_chat"
plugin = "provider-openai-compat"
base_url = "https://api.openai.com/v1"
enabled = true

[[accounts]]
id = "default"
label = "default"
priority = 100
credential_id = "openai_default"
credential_kind = "api_key"

[accounts.subscription]
plan_name = "Pay-As-You-Go"
compliance_scope = "api_billing"
billing_mode = "pay_as_you_go"
daily_budget_usd = 10.0

[[models]]
id = "gpt-4o-mini"
tier = "tier1_direct"

[models.pricing]
input_per_1m_usd = 0.15
output_per_1m_usd = 0.60

[models.capabilities]
streaming = true
tool_calling = true
multimodal_image = true
structured_output = true
"#;
            std::fs::write(example_provider, content)?;
        }
        Ok(())
    }
}

fn collect_toml_files(dir: &Path) -> CapyResult<Vec<std::path::PathBuf>> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() {
            continue;
        }
        if CapyPaths::is_ignored_fragment(&path) {
            continue;
        }
        if path.extension().and_then(|e| e.to_str()) == Some("toml") {
            files.push(path);
        }
    }
    Ok(files)
}

fn validate_proxy_ref(
    proxy: &str,
    proxies: &BTreeMap<String, ProxyProfile>,
    owner: &str,
) -> CapyResult<()> {
    if proxy != "direct" && !proxies.contains_key(proxy) {
        return Err(CapyError::Config(format!(
            "'{owner}' references unknown proxy profile '{proxy}'"
        )));
    }
    Ok(())
}

fn default_host() -> String {
    crate::DEFAULT_LISTEN_HOST.to_owned()
}
fn default_port() -> u16 {
    crate::DEFAULT_LISTEN_PORT
}
fn default_true() -> bool {
    true
}
fn default_log_level() -> String {
    "info".to_owned()
}
fn default_flush_ms() -> u64 {
    50
}
fn default_batch_size() -> usize {
    100
}
fn default_warn_ratio() -> f64 {
    0.8
}
fn default_cb_threshold() -> u32 {
    3
}
fn default_cb_cooldown() -> u64 {
    30
}
fn default_ping_interval() -> u64 {
    10
}
fn default_ping_timeout() -> u64 {
    2000
}
fn default_max_timeouts() -> u32 {
    3
}
fn default_quarantine_crashes() -> u32 {
    5
}
fn default_quarantine_window() -> u64 {
    300
}
fn default_priority() -> u32 {
    100
}
fn default_weight() -> u32 {
    1
}
fn default_cred_kind() -> CredentialKind {
    CredentialKind::ApiKey
}
fn default_plan_name() -> String {
    "Default API".to_owned()
}
fn default_api_billing() -> ComplianceScope {
    ComplianceScope::ApiBilling
}
fn default_payg() -> BillingMode {
    BillingMode::PayAsYouGo
}
fn default_unit_usd() -> QuotaUnit {
    QuotaUnit::Usd
}
fn default_model_gateway() -> ExecutionChannel {
    ExecutionChannel::ModelGateway
}
fn default_tier1() -> DataPlaneTier {
    DataPlaneTier::Tier1Direct
}
fn default_personal_sub() -> ComplianceScope {
    ComplianceScope::PersonalSubscription
}
fn default_agent_gateway() -> ExecutionChannel {
    ExecutionChannel::AgentGateway
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_plaintext_secret_in_provider_toml() {
        let dir = std::env::temp_dir().join(format!("capy-test-{}", uuid::Uuid::new_v4()));
        let paths = CapyPaths::from_root(&dir);
        paths.ensure_dirs().unwrap();
        let bad = r#"
id = "bad"
name = "Bad"
protocol = "openai_chat"
api_key = "sk-plaintext"
"#;
        std::fs::write(paths.providers_dir().join("bad.toml"), bad).unwrap();
        let err = LoadedConfig::load(&paths).unwrap_err();
        assert!(err.to_string().contains("forbidden plaintext secret"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ignores_underscore_and_dot_fragments() {
        let dir = std::env::temp_dir().join(format!("capy-test-{}", uuid::Uuid::new_v4()));
        let paths = CapyPaths::from_root(&dir);
        paths.ensure_dirs().unwrap();
        std::fs::write(
            paths.providers_dir().join("_ignored.toml"),
            "api_key = 'bad'",
        )
        .unwrap();
        std::fs::write(
            paths.providers_dir().join(".hidden.toml"),
            "api_key = 'bad'",
        )
        .unwrap();
        let cfg = LoadedConfig::load(&paths).unwrap();
        assert!(cfg.providers.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
