use capy_core::{
    Account, AccountStatus, CapyError, CapyResult, ComplianceScope, CredentialRef, LoadedConfig,
    ModelAliasRule, ModelSpec, NativeAgent, ProjectedModel, Provider, ProxyProfile, QuotaBucket,
    ResolvedCandidate, RoutePolicy, Subscription, ViewMode, VIRTUAL_MODEL_PREFIX,
};
use chrono::Utc;
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone)]
pub struct RegistrySnapshot {
    pub view_mode: ViewMode,
    pub default_proxy: Option<String>,
    pub default_route: Option<String>,
    pub proxies: BTreeMap<String, ProxyProfile>,
    pub routes: BTreeMap<String, RoutePolicy>,
    pub aliases: Vec<ModelAliasRule>,
    pub providers: BTreeMap<String, Provider>,
    pub accounts: BTreeMap<String, Account>,
    pub credentials: BTreeMap<String, CredentialRef>,
    pub subscriptions: BTreeMap<String, Subscription>,
    pub quota_buckets: BTreeMap<String, QuotaBucket>,
    pub models: Vec<ModelSpec>,
    pub native_agents: BTreeMap<String, NativeAgent>,
    pub evicted_plugins: HashSet<String>,
}

impl RegistrySnapshot {
    pub fn from_config(cfg: &LoadedConfig) -> Self {
        Self {
            view_mode: cfg.core.view_mode,
            default_proxy: cfg.core.default_proxy.clone(),
            default_route: cfg.default_route.clone(),
            proxies: cfg.proxies.clone(),
            routes: cfg.routes.clone(),
            aliases: cfg.aliases.clone(),
            providers: cfg
                .providers
                .iter()
                .map(|p| (p.id.clone(), p.clone()))
                .collect(),
            accounts: cfg
                .accounts
                .iter()
                .map(|a| (format!("{}:{}", a.provider_id, a.id), a.clone()))
                .collect(),
            credentials: cfg
                .credentials
                .iter()
                .map(|c| (c.id.clone(), c.clone()))
                .collect(),
            subscriptions: cfg
                .subscriptions
                .iter()
                .map(|s| (s.id.clone(), s.clone()))
                .collect(),
            quota_buckets: cfg
                .quota_buckets
                .iter()
                .map(|q| (format!("{}:{}", q.subscription_id, q.id), q.clone()))
                .collect(),
            models: cfg.models.clone(),
            native_agents: cfg
                .native_agents
                .iter()
                .map(|a| (a.id.clone(), a.clone()))
                .collect(),
            evicted_plugins: HashSet::new(),
        }
    }

    /// Resolve proxy profile precedence: model > account > provider > global default > direct.
    pub fn resolve_proxy_name(
        &self,
        model: &ModelSpec,
        account: &Account,
        provider: &Provider,
    ) -> Option<String> {
        let pick = model
            .proxy_profile
            .as_deref()
            .or(account.proxy_profile.as_deref())
            .or(provider.proxy_profile.as_deref())
            .or(self.default_proxy.as_deref());
        match pick {
            Some("direct") | None => None,
            Some(other) => Some(other.to_owned()),
        }
    }

    /// Resolve an alias rule if the incoming model matches.
    pub fn match_alias(&self, requested_model: &str) -> Option<&ModelAliasRule> {
        self.aliases.iter().find(|r| r.matches(requested_model))
    }

    /// Build two-level `/v1/models` projection honoring `ViewMode` and hard compliance isolation.
    pub fn project_models(&self, group_filter: Option<&str>) -> Vec<ProjectedModel> {
        let now = Utc::now().timestamp();
        let mut seen = HashSet::new();
        let mut out = Vec::new();

        // Always expose virtual capy/* routes (unless filtered to another group).
        if group_filter.is_none() || group_filter == Some("capy") {
            for virtual_id in self.routes.keys() {
                if seen.insert(virtual_id.clone()) {
                    out.push(ProjectedModel {
                        id: virtual_id.clone(),
                        object: "model".to_owned(),
                        created: now,
                        owned_by: "capy".to_owned(),
                    });
                }
            }
        }

        if self.view_mode == ViewMode::Minimal {
            return out;
        }

        for model in &self.models {
            if !model.enabled {
                continue;
            }
            if let Some(gf) = group_filter {
                if model.group != gf {
                    continue;
                }
            }
            let Some(provider) = self.providers.get(&model.provider_id) else {
                continue;
            };
            if !provider.enabled {
                continue;
            }
            if provider
                .plugin_id
                .as_deref()
                .is_some_and(|pid| self.evicted_plugins.contains(pid))
            {
                continue;
            }

            let matching_accounts: Vec<&Account> = self
                .accounts
                .values()
                .filter(|a| a.provider_id == provider.id && a.enabled && a.status != AccountStatus::Disabled)
                .filter(|a| {
                    self.subscriptions
                        .get(&a.subscription_id)
                        .is_some_and(|s| s.compliance_scope == ComplianceScope::ApiBilling)
                })
                .collect();

            if matching_accounts.is_empty() {
                continue;
            }

            // Standard two-level projection: `<group>/<model>`.
            let canonical = model.canonical_id();
            if seen.insert(canonical.clone()) {
                out.push(ProjectedModel {
                    id: canonical,
                    object: "model".to_owned(),
                    created: now,
                    owned_by: model.group.clone(),
                });
            }

            // Explicit mode also exposes `<group>:<account_label>/<model>`.
            if self.view_mode == ViewMode::Explicit {
                for acc in matching_accounts {
                    let explicit_id = format!("{}:{}/{}", model.group, acc.label, model.id);
                    if seen.insert(explicit_id.clone()) {
                        out.push(ProjectedModel {
                            id: explicit_id,
                            object: "model".to_owned(),
                            created: now,
                            owned_by: model.group.clone(),
                        });
                    }
                }
            }
        }

        out
    }

    /// Resolve all raw candidates for a requested model string (before compliance/capability filtering).
    /// Supports:
    /// - virtual routes (`capy/auto`)
    /// - explicit account addressing (`deepseek:work/deepseek-chat`)
    /// - two-level addressing (`deepseek/deepseek-chat`)
    /// - group-prefixed bare model (`deepseek-chat` when group_filter = `Some("deepseek")`)
    /// - model aliases
    pub fn resolve_raw_candidates(
        &self,
        requested_model: &str,
        group_filter: Option<&str>,
    ) -> CapyResult<(Vec<ResolvedCandidate>, Option<RoutePolicy>, Option<String>)> {
        let mut spoof_model = None;
        let mut target_model = requested_model.to_owned();

        if let Some(alias) = self.match_alias(requested_model) {
            if alias.spoof_response_model {
                spoof_model = Some(requested_model.to_owned());
            }
            target_model = alias.target.clone();
        }

        // Virtual route (`capy/*`).
        if target_model.starts_with(VIRTUAL_MODEL_PREFIX) {
            let route = self
                .routes
                .get(&target_model)
                .ok_or_else(|| CapyError::NotFound(format!("route '{target_model}' not found")))?;
            let mut candidates = Vec::new();
            for cand_ref in &route.candidates {
                if let Ok(resolved) = self.resolve_physical_candidates(cand_ref, None) {
                    candidates.extend(resolved);
                }
            }
            if candidates.is_empty() {
                return Err(CapyError::NotFound(format!(
                    "no candidates configured for route '{target_model}'"
                )));
            }
            return Ok((candidates, Some(route.clone()), spoof_model));
        }

        let scoped_target = match group_filter {
            Some(group) if !target_model.contains('/') => format!("{group}/{target_model}"),
            _ => target_model.clone(),
        };

        // Check if a native agent was erroneously targeted via Model Gateway!
        if self.native_agents.values().any(|na| {
            format!("{}/{}", na.group, na.id) == scoped_target || na.group == scoped_target
        }) {
            return Err(CapyError::ComplianceViolation(format!(
                "'{scoped_target}' is a personal-subscription NativeAgent and is strictly forbidden in Model Gateway"
            )));
        }

        let candidates = self.resolve_physical_candidates(&scoped_target, group_filter)?;
        Ok((candidates, None, spoof_model))
    }

    fn resolve_physical_candidates(
        &self,
        model_ref: &str,
        group_filter: Option<&str>,
    ) -> CapyResult<Vec<ResolvedCandidate>> {
        let (group_part, account_filter, model_part) = if let Some((lhs, rhs)) = model_ref.split_once('/') {
            if let Some((grp, acc_label)) = lhs.split_once(':') {
                (Some(grp), Some(acc_label), rhs)
            } else {
                (Some(lhs), None, rhs)
            }
        } else {
            (group_filter, None, model_ref)
        };

        let mut out = Vec::new();
        for model in &self.models {
            if !model.enabled {
                continue;
            }
            if let Some(g) = group_part {
                if model.group != g {
                    continue;
                }
            }
            let model_match = model.id == model_part
                || model.aliases.iter().any(|a| a == model_part);
            if !model_match {
                continue;
            }
            let Some(provider) = self.providers.get(&model.provider_id) else {
                continue;
            };
            if !provider.enabled {
                continue;
            }
            if provider
                .plugin_id
                .as_deref()
                .is_some_and(|pid| self.evicted_plugins.contains(pid))
            {
                continue;
            }

            let mut accs: Vec<&Account> = self
                .accounts
                .values()
                .filter(|a| a.provider_id == provider.id && a.enabled && a.status != AccountStatus::Disabled)
                .filter(|a| {
                    account_filter
                        .map(|label| a.label == label || a.id == label)
                        .unwrap_or(true)
                })
                .collect();
            accs.sort_by_key(|a| a.priority);

            for acc in accs {
                let Some(sub) = self.subscriptions.get(&acc.subscription_id) else {
                    continue;
                };
                let cred = acc
                    .credential_id
                    .as_deref()
                    .and_then(|cid| self.credentials.get(cid))
                    .cloned();
                let resolved_proxy = self.resolve_proxy_name(model, acc, provider);
                out.push(ResolvedCandidate {
                    provider: provider.clone(),
                    account: acc.clone(),
                    credential: cred,
                    subscription: sub.clone(),
                    model: model.clone(),
                    resolved_proxy_profile: resolved_proxy,
                });
            }
        }

        if out.is_empty() {
            return Err(CapyError::NotFound(format!("model '{model_ref}' not found or unavailable")));
        }
        Ok(out)
    }
}

#[derive(Clone)]
pub struct Registry {
    inner: Arc<RwLock<RegistrySnapshot>>,
}

impl Registry {
    pub fn from_config(cfg: &LoadedConfig) -> Self {
        Self {
            inner: Arc::new(RwLock::new(RegistrySnapshot::from_config(cfg))),
        }
    }

    pub fn snapshot(&self) -> RegistrySnapshot {
        self.inner.read().unwrap().clone()
    }

    /// Atomically replace registry state on validated hot reload, preserving live evicted plugin set.
    pub fn reload(&self, cfg: &LoadedConfig) {
        let mut guard = self.inner.write().unwrap();
        let evicted = guard.evicted_plugins.clone();
        let mut next = RegistrySnapshot::from_config(cfg);
        next.evicted_plugins = evicted;
        *guard = next;
    }

    /// Immediately evict all routes served by a crashed/timed-out plugin (target < 200ms).
    pub fn evict_plugin(&self, plugin_id: &str) {
        let mut guard = self.inner.write().unwrap();
        guard.evicted_plugins.insert(plugin_id.to_owned());
    }

    /// Restore routes when a plugin becomes healthy again.
    pub fn restore_plugin(&self, plugin_id: &str) {
        let mut guard = self.inner.write().unwrap();
        guard.evicted_plugins.remove(plugin_id);
    }

    pub fn is_plugin_evicted(&self, plugin_id: &str) -> bool {
        self.inner.read().unwrap().evicted_plugins.contains(plugin_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use capy_core::CapyPaths;

    #[test]
    fn duplicate_account_ids_across_providers_do_not_collide() {
        let dir = std::env::temp_dir().join(format!("capy-reg-{}", chrono::Utc::now().timestamp_nanos_opt().unwrap()));
        let paths = CapyPaths::from_root(&dir);
        paths.ensure_dirs().unwrap();
        for (id, grp, m) in [("p1", "g1", "m1"), ("p2", "g2", "m2")] {
            let content = format!(
                r#"
id = "{id}"
name = "{id}"
group = "{grp}"
protocol = "openai_chat"
base_url = "http://127.0.0.1:9999/v1"
endpoint_path = "/chat/completions"

[[accounts]]
id = "default"
[accounts.subscription]
compliance_scope = "api_billing"
billing_mode = "local_free"

[[models]]
id = "{m}"
"#
            );
            std::fs::write(paths.providers_dir().join(format!("{id}.toml")), content).unwrap();
        }
        let cfg = LoadedConfig::load(&paths).unwrap();
        let reg = Registry::from_config(&cfg);
        let snap = reg.snapshot();
        assert_eq!(snap.accounts.len(), 2);
        let ids: Vec<String> = snap.project_models(None).into_iter().map(|m| m.id).collect();
        assert!(ids.contains(&"g1/m1".to_owned()));
        assert!(ids.contains(&"g2/m2".to_owned()));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
