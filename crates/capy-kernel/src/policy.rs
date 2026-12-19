use crate::events::{EventBus, KernelEvent};
use crate::ledger::Ledger;
use capy_core::{
    evaluate_compatibility, BillingMode, CapyError, CapyResult, CompatDecision, CompatMode,
    ProtocolKind, RequiredCapabilities, ResolvedCandidate, RoutingStrategy,
};
use chrono::Utc;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct CircuitState {
    pub consecutive_5xx: u32,
    pub opened_at: Option<Instant>,
    pub half_open_probe_in_flight: bool,
}

#[derive(Debug, Clone)]
pub struct SelectedCandidate {
    pub candidate: ResolvedCandidate,
    pub compat: CompatDecision,
}

#[derive(Clone)]
pub struct PolicyGuard {
    cb_threshold: u32,
    cb_cooldown: Duration,
    budget_warn_ratio: f64,
    circuits: Arc<RwLock<HashMap<String, CircuitState>>>,
    latencies: Arc<RwLock<HashMap<String, f64>>>,
    rr_counter: Arc<AtomicUsize>,
}

impl PolicyGuard {
    pub fn new(cb_threshold: u32, cb_cooldown_secs: u64, budget_warn_ratio: f64) -> Self {
        Self {
            cb_threshold: cb_threshold.max(1),
            cb_cooldown: Duration::from_secs(cb_cooldown_secs.max(1)),
            budget_warn_ratio,
            circuits: Arc::new(RwLock::new(HashMap::new())),
            latencies: Arc::new(RwLock::new(HashMap::new())),
            rr_counter: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Stage 1-3 of the SPEC §7.2 4-stage pipeline:
    /// 1. Hard compliance & capability filter
    /// 2. 9-strategy scoring
    /// 3. Circuit breaker, quota exhaustion & budget gate
    pub fn select_candidates(
        &self,
        candidates: Vec<ResolvedCandidate>,
        source_protocol: ProtocolKind,
        required: RequiredCapabilities,
        compat_mode: CompatMode,
        strategy: RoutingStrategy,
        ledger: &Ledger,
        event_bus: &EventBus,
    ) -> CapyResult<Vec<SelectedCandidate>> {
        if candidates.is_empty() {
            return Err(CapyError::NotFound("no candidate models available".to_owned()));
        }

        let mut compliance_rejected = 0usize;
        let mut last_compat_err: Option<CapyError> = None;
        let mut budget_blocked = false;
        let mut circuit_blocked = false;
        let mut quota_blocked = false;
        let mut passed = Vec::new();

        for cand in candidates {
            // HARD RED LINE: PersonalSubscription / AgentGateway / Tier3 NEVER enter Model Gateway.
            if !cand.is_model_gateway_compliant() {
                compliance_rejected += 1;
                continue;
            }

            // Stage 1b: Capability compatibility check.
            let compat = match evaluate_compatibility(
                source_protocol,
                cand.provider.protocol,
                required,
                &cand.model.capabilities,
                compat_mode,
            ) {
                Ok(dec) => dec,
                Err(e) => {
                    last_compat_err = Some(e);
                    continue;
                }
            };

            // Stage 3a: Quota L3 exhaustion check.
            if ledger.is_subscription_exhausted(&cand.subscription.id) {
                quota_blocked = true;
                continue;
            }

            // Stage 3b: Circuit breaker check.
            if !self.is_circuit_available(&cand.health_key()) {
                circuit_blocked = true;
                continue;
            }

            // Stage 3c: Budget red-line check (paid API only).
            if cand.subscription.billing_mode == BillingMode::PayAsYouGo {
                if let Some(daily_limit) = cand.subscription.daily_budget_usd {
                    let spent = ledger.spend_today_usd(&cand.subscription.id).unwrap_or(0.0);
                    if spent >= daily_limit {
                        budget_blocked = true;
                        continue;
                    }
                    if spent >= daily_limit * self.budget_warn_ratio {
                        event_bus.publish(KernelEvent::BudgetWarning {
                            subscription_id: cand.subscription.id.clone(),
                            spend_usd: spent,
                            limit_usd: daily_limit,
                            period: "daily".to_owned(),
                            at: Utc::now(),
                        });
                    }
                }
                if let Some(monthly_limit) = cand.subscription.monthly_budget_usd {
                    let spent = ledger.spend_month_usd(&cand.subscription.id).unwrap_or(0.0);
                    if spent >= monthly_limit {
                        budget_blocked = true;
                        continue;
                    }
                    if spent >= monthly_limit * self.budget_warn_ratio {
                        event_bus.publish(KernelEvent::BudgetWarning {
                            subscription_id: cand.subscription.id.clone(),
                            spend_usd: spent,
                            limit_usd: monthly_limit,
                            period: "monthly".to_owned(),
                            at: Utc::now(),
                        });
                    }
                }
            }

            passed.push(SelectedCandidate {
                candidate: cand,
                compat,
            });
        }

        if passed.is_empty() {
            if compliance_rejected > 0 && last_compat_err.is_none() && !budget_blocked && !circuit_blocked && !quota_blocked {
                return Err(CapyError::ComplianceViolation(
                    "all matching resources are PersonalSubscription / AgentGateway and strictly forbidden in Model Gateway".to_owned(),
                ));
            }
            if let Some(err) = last_compat_err {
                return Err(err);
            }
            if budget_blocked {
                return Err(CapyError::BudgetExceeded(
                    "all eligible candidates exceeded configured budget red-line".to_owned(),
                ));
            }
            if quota_blocked {
                return Err(CapyError::RateLimited {
                    message: "all eligible candidates are in L3 Exhausted quota state".to_owned(),
                    retry_after_secs: None,
                });
            }
            if circuit_blocked {
                return Err(CapyError::CircuitOpen(
                    "all eligible candidates have open circuit breakers".to_owned(),
                ));
            }
            return Err(CapyError::NotFound("no eligible candidates after policy filtering".to_owned()));
        }

        // Stage 2: Order according to the 9 routing strategies.
        self.sort_by_strategy(&mut passed, strategy);
        Ok(passed)
    }

    fn sort_by_strategy(&self, list: &mut [SelectedCandidate], strategy: RoutingStrategy) {
        let latencies = self.latencies.read().unwrap();
        match strategy {
            RoutingStrategy::Manual | RoutingStrategy::Failover | RoutingStrategy::Custom => {
                // Preserve configured order.
            }
            RoutingStrategy::Priority => {
                list.sort_by_key(|c| c.candidate.account.priority);
            }
            RoutingStrategy::SubscriptionFirst => {
                list.sort_by_key(|c| {
                    let rank = match c.candidate.subscription.billing_mode {
                        BillingMode::LocalFree => 0,
                        BillingMode::IncludedInSubscription => 1,
                        BillingMode::PayAsYouGo => 2,
                    };
                    (rank, c.candidate.account.priority)
                });
            }
            RoutingStrategy::CostFirst => {
                list.sort_by(|a, b| {
                    let ca = a.candidate.model.pricing.input_per_1m_usd
                        + a.candidate.model.pricing.output_per_1m_usd;
                    let cb = b.candidate.model.pricing.input_per_1m_usd
                        + b.candidate.model.pricing.output_per_1m_usd;
                    ca.partial_cmp(&cb)
                        .unwrap_or(std::cmp::Ordering::Equal)
                        .then_with(|| a.candidate.account.priority.cmp(&b.candidate.account.priority))
                });
            }
            RoutingStrategy::CapabilityFirst => {
                list.sort_by(|a, b| {
                    b.candidate
                        .model
                        .capabilities
                        .score()
                        .cmp(&a.candidate.model.capabilities.score())
                        .then_with(|| a.candidate.account.priority.cmp(&b.candidate.account.priority))
                });
            }
            RoutingStrategy::LatencyFirst => {
                list.sort_by(|a, b| {
                    let la = latencies
                        .get(&a.candidate.health_key())
                        .copied()
                        .unwrap_or(f64::MAX);
                    let lb = latencies
                        .get(&b.candidate.health_key())
                        .copied()
                        .unwrap_or(f64::MAX);
                    la.partial_cmp(&lb).unwrap_or(std::cmp::Ordering::Equal)
                });
            }
            RoutingStrategy::LoadBalance => {
                let len = list.len();
                if len > 1 {
                    let shift = self.rr_counter.fetch_add(1, Ordering::Relaxed) % len;
                    list.rotate_left(shift);
                }
            }
        }
    }

    pub fn is_circuit_available(&self, health_key: &str) -> bool {
        let mut circuits = self.circuits.write().unwrap();
        let Some(state) = circuits.get_mut(health_key) else {
            return true;
        };
        if let Some(opened_at) = state.opened_at {
            if opened_at.elapsed() >= self.cb_cooldown {
                // Half-open: permit single probe.
                if !state.half_open_probe_in_flight {
                    state.half_open_probe_in_flight = true;
                    return true;
                }
                return false;
            }
            return false;
        }
        true
    }

    pub fn record_success(&self, health_key: &str, latency_ms: u64) {
        {
            let mut circuits = self.circuits.write().unwrap();
            circuits.remove(health_key);
        }
        {
            let mut lat = self.latencies.write().unwrap();
            let entry = lat.entry(health_key.to_owned()).or_insert(latency_ms as f64);
            // EWMA smoothing
            *entry = *entry * 0.7 + (latency_ms as f64) * 0.3;
        }
    }

    pub fn record_5xx_failure(&self, health_key: &str) {
        let mut circuits = self.circuits.write().unwrap();
        let state = circuits.entry(health_key.to_owned()).or_insert(CircuitState {
            consecutive_5xx: 0,
            opened_at: None,
            half_open_probe_in_flight: false,
        });
        state.consecutive_5xx += 1;
        state.half_open_probe_in_flight = false;
        if state.consecutive_5xx >= self.cb_threshold {
            state.opened_at = Some(Instant::now());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use capy_core::*;

    fn make_candidate(scope: ComplianceScope, price: f64, label: &str) -> ResolvedCandidate {
        let provider = Provider {
            id: format!("p-{label}"),
            name: label.to_owned(),
            group: "g".to_owned(),
            protocol: ProtocolKind::OpenAiChat,
            base_url: Some("http://127.0.0.1:9999/v1".to_owned()),
            plugin_id: None,
            proxy_profile: None,
            endpoint_path: None,
            auth_header: None,
            auth_prefix: None,
            headers: Default::default(),
            enabled: true,
        };
        let account = Account {
            id: format!("a-{label}"),
            provider_id: provider.id.clone(),
            label: label.to_owned(),
            enabled: true,
            status: AccountStatus::Active,
            priority: 100,
            weight: 1,
            credential_id: None,
            subscription_id: format!("s-{label}"),
            proxy_profile: None,
            headers: Default::default(),
        };
        let subscription = Subscription {
            id: format!("s-{label}"),
            account_id: account.id.clone(),
            plan_name: "plan".to_owned(),
            compliance_scope: scope,
            billing_mode: BillingMode::PayAsYouGo,
            daily_budget_usd: None,
            monthly_budget_usd: None,
        };
        let model = ModelSpec {
            id: "m".to_owned(),
            group: "g".to_owned(),
            provider_id: provider.id.clone(),
            upstream_model: None,
            execution_channel: ExecutionChannel::ModelGateway,
            tier: DataPlaneTier::Tier1Direct,
            pricing: Pricing {
                input_per_1m_usd: price,
                output_per_1m_usd: price,
                ..Default::default()
            },
            capabilities: CapabilityMatrix::default(),
            proxy_profile: None,
            aliases: vec![],
            context_window: None,
            max_output_tokens: None,
            enabled: true,
        };
        ResolvedCandidate {
            provider,
            account,
            credential: None,
            subscription,
            model,
            resolved_proxy_profile: None,
        }
    }

    #[tokio::test]
    async fn blocks_personal_subscription_from_model_gateway() {
        let guard = PolicyGuard::new(3, 30, 0.8);
        let ledger = Ledger::open_in_memory(50, 10).unwrap();
        let bus = EventBus::default();
        let err = guard
            .select_candidates(
                vec![make_candidate(ComplianceScope::PersonalSubscription, 0.0, "sub")],
                ProtocolKind::OpenAiChat,
                RequiredCapabilities::empty(),
                CompatMode::Strict,
                RoutingStrategy::Priority,
                &ledger,
                &bus,
            )
            .unwrap_err();
        assert!(matches!(err, CapyError::ComplianceViolation(_)));
        assert_eq!(err.status_code(), 403);
    }

    #[tokio::test]
    async fn circuit_breaker_opens_after_3_5xx() {
        let guard = PolicyGuard::new(3, 30, 0.8);
        assert!(guard.is_circuit_available("p:a"));
        guard.record_5xx_failure("p:a");
        guard.record_5xx_failure("p:a");
        assert!(guard.is_circuit_available("p:a"));
        guard.record_5xx_failure("p:a");
        assert!(!guard.is_circuit_available("p:a"));
    }
}
