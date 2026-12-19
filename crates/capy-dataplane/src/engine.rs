use crate::proxy_pool::ProxyPool;
use crate::quota_headers::parse_quota_headers;
use crate::translate::{
    emit_anthropic_messages_request, emit_anthropic_messages_response, emit_openai_chat_request,
    emit_openai_chat_response, parse_anthropic_messages_response, parse_openai_chat_response,
    rewrite_json_model_field, sniff_sse_usage, SseTranslator,
};
use crate::translate_ext::{
    emit_gemini_request, emit_gemini_response, emit_openai_responses_request,
    emit_openai_responses_response, parse_gemini_response, parse_openai_responses_response,
};
use bytes::Bytes;
use capy_core::{
    credential_placeholder, inject_credentials, CanonicalRequest, CanonicalUsage, CapyError,
    CapyResult, DataPlaneTier, PlanTransportRequest, ProtocolKind, QuotaConfidence,
    ResolvedCandidate, TransformRequestInput, TransportPlan, HEADER_BRIDGE_TOKEN,
};
use capy_kernel::{
    AuditEvent, CredentialVault, EventBus, KernelEvent, Ledger, LedgerEvent, PolicyGuard,
    SelectedCandidate, UsageEvent,
};
use capy_supervisor::PluginSupervisor;
use chrono::Utc;
use futures_util::{Stream, StreamExt};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, CONTENT_TYPE};
use serde_json::Value;
use std::collections::BTreeMap;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>;

pub enum DispatchBody {
    Buffered(Bytes),
    Stream(ByteStream),
}

pub struct DispatchResponse {
    pub request_id: String,
    pub status: u16,
    pub content_type: String,
    pub provider_id: String,
    pub model_id: String,
    pub degraded_header: Option<String>,
    pub body: DispatchBody,
}

#[derive(Clone)]
pub struct DataPlaneEngine {
    proxy_pool: ProxyPool,
    vault: Arc<dyn CredentialVault>,
    supervisor: PluginSupervisor,
    policy: PolicyGuard,
    ledger: Ledger,
    event_bus: EventBus,
}

impl DataPlaneEngine {
    pub fn new(
        proxy_pool: ProxyPool,
        vault: Arc<dyn CredentialVault>,
        supervisor: PluginSupervisor,
        policy: PolicyGuard,
        ledger: Ledger,
        event_bus: EventBus,
    ) -> Self {
        Self {
            proxy_pool,
            vault,
            supervisor,
            policy,
            ledger,
            event_bus,
        }
    }

    pub fn proxy_pool(&self) -> &ProxyPool {
        &self.proxy_pool
    }

    /// Execute a request across selected candidates with:
    /// - Pass-Through First zero-copy path for same protocol
    /// - Canonical IR translation for cross protocol
    /// - Pre-first-byte safe failover only (never retries after first byte or side-effect ambiguity)
    /// - In-memory `{{capy:cred:<id>}}` injection
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch(
        &self,
        request_id: String,
        source_protocol: ProtocolKind,
        raw_body: Bytes,
        canonical: CanonicalRequest,
        selected: Vec<SelectedCandidate>,
        requested_model: String,
        spoof_response_model: Option<String>,
        token_id: Option<String>,
    ) -> CapyResult<DispatchResponse> {
        let has_side_effects = canonical.has_side_effect_tools;
        let is_stateful = canonical.previous_response_id.is_some();
        let is_stream = canonical.stream;
        let total = selected.len();
        let mut last_err: Option<CapyError> = None;

        for (idx, item) in selected.into_iter().enumerate() {
            let is_last = idx + 1 == total;
            let cand = item.candidate;
            let compat = item.compat;
            let target_protocol = cand.provider.protocol;
            let upstream_model = cand.model.effective_upstream_model().to_owned();
            let pass_through = source_protocol == target_protocol
                && !compat.strip_cache_control
                && !compat.strip_thinking_signatures;

            // Emit degradation audit record if DowngradeWithAudit was triggered.
            let degraded_header = compat.degraded_header_value();
            if let Some(reason) = &degraded_header {
                self.ledger.record(LedgerEvent::Audit(AuditEvent {
                    ts: Utc::now(),
                    request_id: Some(request_id.clone()),
                    kind: "capability_degraded".to_owned(),
                    subject: cand.model.canonical_id(),
                    detail: reason.clone(),
                }));
                self.event_bus.publish(KernelEvent::CapabilityDegraded {
                    request_id: request_id.clone(),
                    model: cand.model.canonical_id(),
                    reasons: compat.degraded_reasons.clone(),
                    at: Utc::now(),
                });
            }

            // Tier 2B local bridge vs Tier 1/2A transport planning.
            let (mut plan, is_tier2b_bridge) = if cand.model.tier == DataPlaneTier::Tier2BBridge {
                let plugin_id = cand.provider.plugin_id.as_deref().ok_or_else(|| {
                    CapyError::Config(format!(
                        "Tier 2B model '{}' requires a provider plugin",
                        cand.model.canonical_id()
                    ))
                })?;
                let (bridge_res, bridge_token) = match self
                    .supervisor
                    .ensure_bridge(
                        plugin_id,
                        &cand.provider.id,
                        target_protocol,
                        cand.provider.base_url.clone(),
                        upstream_model.clone(),
                        cand.account.credential_id.clone(),
                    )
                    .await
                {
                    Ok(pair) => pair,
                    Err(e) => {
                        last_err = Some(e);
                        if is_last {
                            break;
                        }
                        continue;
                    }
                };
                let mut headers = BTreeMap::new();
                headers.insert("content-type".to_owned(), "application/json".to_owned());
                headers.insert(HEADER_BRIDGE_TOKEN.to_owned(), bridge_token);
                (
                    TransportPlan {
                        url: bridge_res.endpoint_url,
                        method: "POST".to_owned(),
                        headers,
                        protocol: bridge_res.protocol,
                        tier: DataPlaneTier::Tier2BBridge,
                    },
                    true,
                )
            } else {
                match self.build_transport_plan(&cand, &upstream_model, is_stream).await {
                    Ok(p) => (p, false),
                    Err(e) => {
                        last_err = Some(e);
                        if is_last {
                            break;
                        }
                        continue;
                    }
                }
            };

            // Prepare request payload.
            let mut payload: Bytes = if pass_through {
                rewrite_json_model_field(&raw_body, &upstream_model)
            } else {
                let mut ir = canonical.clone();
                if compat.strip_cache_control {
                    ir.strip_cache_control();
                }
                if compat.strip_thinking_signatures {
                    ir.strip_thinking_signatures();
                }
                let translated_json = match target_protocol {
                    ProtocolKind::OpenAiChat => emit_openai_chat_request(&ir, &upstream_model),
                    ProtocolKind::OpenAiResponses => {
                        emit_openai_responses_request(&ir, &upstream_model)
                    }
                    ProtocolKind::AnthropicMessages => {
                        emit_anthropic_messages_request(&ir, &upstream_model)
                    }
                    ProtocolKind::Gemini => emit_gemini_request(&ir),
                };
                Bytes::from(serde_json::to_vec(&translated_json).map_err(|e| {
                    CapyError::Protocol(format!("serialize translated body failed: {e}"))
                })?)
            };

            // Tier 2A hook: invoke `provider/transform_request` BEFORE secret injection!
            if cand.model.tier == DataPlaneTier::Tier2AHook {
                if let Some(plugin_id) = cand.provider.plugin_id.as_deref() {
                    if self.supervisor.has_plugin(plugin_id) {
                        let body_json: Value =
                            serde_json::from_slice(&payload).unwrap_or(Value::Null);
                        let hook_req = TransformRequestInput {
                            provider_id: cand.provider.id.clone(),
                            protocol: target_protocol,
                            url: plan.url.clone(),
                            method: plan.method.clone(),
                            headers: plan.headers.clone(),
                            body_json,
                            upstream_model: upstream_model.clone(),
                            credential_id: cand.account.credential_id.clone(),
                            stream: is_stream,
                        };
                        match self.supervisor.transform_request(plugin_id, &hook_req).await {
                            Ok(transformed) => {
                                plan.url = transformed.url;
                                plan.method = transformed.method;
                                plan.headers = transformed.headers;
                                if let Ok(bytes) = serde_json::to_vec(&transformed.body_json) {
                                    payload = Bytes::from(bytes);
                                }
                            }
                            Err(e) => {
                                last_err = Some(e);
                                if is_last {
                                    break;
                                }
                                continue;
                            }
                        }
                    }
                }
            }

            // Inject credentials strictly in memory right before sending.
            let headers = match self.build_injected_headers(&plan.headers) {
                Ok(h) => h,
                Err(e) => {
                    last_err = Some(e);
                    if is_last {
                        break;
                    }
                    continue;
                }
            };

            // Loopback Tier 2B bridge MUST bypass any configured external HTTP proxy.
            let proxy_key = if is_tier2b_bridge {
                None
            } else {
                cand.resolved_proxy_profile.as_deref()
            };
            let client = match self.proxy_pool.client_for(proxy_key) {
                Ok(c) => c,
                Err(e) => {
                    last_err = Some(e);
                    continue;
                }
            };

            let started = Instant::now();
            let resp = match client
                .post(&plan.url)
                .headers(headers)
                .body(payload)
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    let is_connect_err = e.is_connect();
                    if !is_connect_err && has_side_effects {
                        // AGENTS.md §1.4: do NOT blindly retry requests with potential side effects.
                        return Err(CapyError::Upstream {
                            status: 502,
                            message: format!("upstream error (no auto-retry due to tool side effects): {e}"),
                        });
                    }
                    self.policy.record_5xx_failure(&cand.health_key());
                    last_err = Some(CapyError::Upstream {
                        status: 502,
                        message: format!("upstream connect/send error: {e}"),
                    });
                    if is_last || is_stateful {
                        break;
                    }
                    continue;
                }
            };

            let status = resp.status().as_u16();
            let resp_headers = resp.headers().clone();
            let quota_sig = parse_quota_headers(status, &resp_headers);
            if quota_sig.exhausted {
                self.ledger.record(LedgerEvent::QuotaExhausted {
                    subscription_id: cand.subscription.id.clone(),
                    reset_at: quota_sig.reset_at,
                    at: Utc::now(),
                });
                self.event_bus.publish(KernelEvent::QuotaExhausted {
                    subscription_id: cand.subscription.id.clone(),
                    reset_at: quota_sig.reset_at,
                    at: Utc::now(),
                });
            } else if let Some(remaining) = quota_sig.remaining {
                self.ledger.record(LedgerEvent::QuotaExactRemaining {
                    subscription_id: cand.subscription.id.clone(),
                    remaining,
                    limit: quota_sig.limit,
                    reset_at: quota_sig.reset_at,
                    at: Utc::now(),
                });
            }

            // Pre-first-byte retry/failover on 429 or 5xx.
            if status == 429 {
                let err_body = resp.text().await.unwrap_or_default();
                last_err = Some(CapyError::RateLimited {
                    message: format!("upstream 429: {}", truncate(&err_body, 300)),
                    retry_after_secs: quota_sig.retry_after_secs,
                });
                if is_last || is_stateful {
                    break;
                }
                continue;
            }
            if status >= 500 {
                self.policy.record_5xx_failure(&cand.health_key());
                let err_body = resp.text().await.unwrap_or_default();
                last_err = Some(CapyError::Upstream {
                    status,
                    message: truncate(&err_body, 300),
                });
                // Conservative: do not blindly retry ambiguous 5xx when side-effect tools or stateful context are present.
                if is_last || has_side_effects || is_stateful {
                    break;
                }
                continue;
            }

            let resp_model_name = spoof_response_model
                .clone()
                .unwrap_or_else(|| requested_model.clone());
            let content_type = resp_headers
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/json")
                .to_owned();

            // Streaming SSE response (irreversible after first byte emitted!).
            if is_stream && (content_type.contains("event-stream") || status == 200) {
                let stream = if pass_through {
                    self.wrap_passthrough_sse_stream(
                        resp,
                        request_id.clone(),
                        cand.clone(),
                        source_protocol,
                        target_protocol,
                        status,
                        started,
                        token_id.clone(),
                        degraded_header.clone(),
                        quota_sig.remaining.is_some(),
                    )
                } else {
                    self.wrap_translated_sse_stream(
                        resp,
                        request_id.clone(),
                        cand.clone(),
                        source_protocol,
                        target_protocol,
                        resp_model_name,
                        status,
                        started,
                        token_id.clone(),
                        degraded_header.clone(),
                        quota_sig.remaining.is_some(),
                    )
                };
                return Ok(DispatchResponse {
                    request_id,
                    status,
                    content_type: "text/event-stream".to_owned(),
                    provider_id: cand.provider.id,
                    model_id: cand.model.canonical_id(),
                    degraded_header,
                    body: DispatchBody::Stream(stream),
                });
            }

            // Non-streaming response.
            let body_bytes = resp.bytes().await.map_err(|e| CapyError::Upstream {
                status: 502,
                message: format!("failed reading upstream body: {e}"),
            })?;
            let latency_ms = started.elapsed().as_millis() as u64;
            if status < 400 {
                self.policy.record_success(&cand.health_key(), latency_ms);
            }

            let (out_bytes, usage) = if pass_through {
                let usage = extract_json_usage(target_protocol, &body_bytes);
                let out = match &spoof_response_model {
                    Some(spoof) if status < 400 => rewrite_json_model_field(&body_bytes, spoof),
                    _ => body_bytes,
                };
                (out, usage)
            } else if status >= 400 {
                (body_bytes, CanonicalUsage::default())
            } else {
                let val: Value = serde_json::from_slice(&body_bytes).map_err(|e| {
                    CapyError::Protocol(format!("invalid upstream JSON response: {e}"))
                })?;
                let ir_resp = match target_protocol {
                    ProtocolKind::OpenAiChat => parse_openai_chat_response(&val)?,
                    ProtocolKind::OpenAiResponses => parse_openai_responses_response(&val)?,
                    ProtocolKind::AnthropicMessages => parse_anthropic_messages_response(&val)?,
                    ProtocolKind::Gemini => parse_gemini_response(&val, &resp_model_name)?,
                };
                let usage = ir_resp.usage.clone();
                let emitted = match source_protocol {
                    ProtocolKind::OpenAiChat => emit_openai_chat_response(&ir_resp, &resp_model_name),
                    ProtocolKind::OpenAiResponses => {
                        emit_openai_responses_response(&ir_resp, &resp_model_name)
                    }
                    ProtocolKind::AnthropicMessages => {
                        emit_anthropic_messages_response(&ir_resp, &resp_model_name)
                    }
                    ProtocolKind::Gemini => emit_gemini_response(&ir_resp),
                };
                (
                    Bytes::from(serde_json::to_vec(&emitted).unwrap_or_default()),
                    usage,
                )
            };

            let cost_usd = cand.model.pricing.estimate_cost(
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
            );
            self.ledger.record(LedgerEvent::Usage(UsageEvent {
                request_id: request_id.clone(),
                ts: Utc::now(),
                provider_id: cand.provider.id.clone(),
                account_id: cand.account.id.clone(),
                subscription_id: cand.subscription.id.clone(),
                model_id: cand.model.canonical_id(),
                protocol_in: source_protocol.as_str().to_owned(),
                protocol_out: target_protocol.as_str().to_owned(),
                status_code: status,
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                cache_read_tokens: usage.cache_read_tokens,
                cache_write_tokens: usage.cache_write_tokens,
                reasoning_tokens: usage.reasoning_tokens,
                cost_usd,
                latency_ms,
                ttft_ms: None,
                token_id,
                degraded_reason: degraded_header.clone(),
                confidence: if quota_sig.remaining.is_some() {
                    QuotaConfidence::Exact
                } else {
                    QuotaConfidence::Estimated
                },
            }));

            return Ok(DispatchResponse {
                request_id,
                status,
                content_type,
                provider_id: cand.provider.id,
                model_id: cand.model.canonical_id(),
                degraded_header,
                body: DispatchBody::Buffered(out_bytes),
            });
        }

        Err(last_err.unwrap_or_else(|| CapyError::Internal("all candidates failed".to_owned())))
    }

    async fn build_transport_plan(
        &self,
        cand: &ResolvedCandidate,
        upstream_model: &str,
        stream: bool,
    ) -> CapyResult<TransportPlan> {
        let mut custom_headers = cand.provider.headers.clone();
        for (k, v) in &cand.account.headers {
            custom_headers.insert(k.clone(), v.clone());
        }

        // Prefer out-of-process Tier 1 plugin for transport planning.
        if let Some(plugin_id) = cand.provider.plugin_id.as_deref() {
            if self.supervisor.has_plugin(plugin_id) {
                let req = PlanTransportRequest {
                    provider_id: cand.provider.id.clone(),
                    protocol: cand.provider.protocol,
                    base_url: cand.provider.base_url.clone(),
                    endpoint_path: cand.provider.endpoint_path.clone(),
                    upstream_model: upstream_model.to_owned(),
                    credential_id: cand.account.credential_id.clone(),
                    custom_headers,
                    stream,
                };
                return self.supervisor.plan_transport(plugin_id, &req).await;
            }
        }

        // Declarative fallback from `providers.d/*.toml` (zero hardcoded provider URLs in kernel).
        let base_url = cand.provider.base_url.as_deref().ok_or_else(|| {
            CapyError::Config(format!(
                "provider '{}' has no plugin running and no declarative base_url",
                cand.provider.id
            ))
        })?;
        let raw_path = cand.provider.endpoint_path.as_deref().ok_or_else(|| {
            CapyError::Config(format!(
                "provider '{}' has no plugin running and no declarative endpoint_path",
                cand.provider.id
            ))
        })?;
        let path = raw_path.replace("{model}", upstream_model);
        let url = format!("{}/{}", base_url.trim_end_matches('/'), path.trim_start_matches('/'));

        let mut headers = custom_headers;
        headers
            .entry("content-type".to_owned())
            .or_insert_with(|| "application/json".to_owned());
        if let Some(cred_id) = cand.account.credential_id.as_deref() {
            if let Some(auth_header) = cand.provider.auth_header.as_deref() {
                let prefix = cand.provider.auth_prefix.as_deref().unwrap_or("");
                headers.insert(
                    auth_header.to_owned(),
                    format!("{prefix}{}", credential_placeholder(cred_id)),
                );
            }
        }

        Ok(TransportPlan {
            url,
            method: "POST".to_owned(),
            headers,
            protocol: cand.provider.protocol,
            tier: DataPlaneTier::Tier1Direct,
        })
    }

    /// Resolve `{{capy:cred:<id>}}` placeholders strictly in memory immediately before sending.
    fn build_injected_headers(&self, raw_headers: &BTreeMap<String, String>) -> CapyResult<HeaderMap> {
        let mut map = HeaderMap::new();
        for (k, v) in raw_headers {
            let name = HeaderName::from_str(k)
                .map_err(|e| CapyError::Protocol(format!("invalid header name '{k}': {e}")))?;
            let injected = inject_credentials(v, |cred_id| self.vault.get_secret(cred_id).map(|s| s.expose().to_owned()))?;
            let value = HeaderValue::from_str(&injected).map_err(|_| {
                CapyError::Credential(format!("invalid header value constructed for '{k}'"))
            })?;
            map.insert(name, value);
        }
        Ok(map)
    }

    #[allow(clippy::too_many_arguments)]
    fn wrap_passthrough_sse_stream(
        &self,
        resp: reqwest::Response,
        request_id: String,
        cand: ResolvedCandidate,
        source_protocol: ProtocolKind,
        target_protocol: ProtocolKind,
        status: u16,
        started: Instant,
        token_id: Option<String>,
        degraded_header: Option<String>,
        exact_quota: bool,
    ) -> ByteStream {
        let ledger = self.ledger.clone();
        let policy = self.policy.clone();
        let mut upstream = resp.bytes_stream();
        let stream = async_stream_impl(move |tx| async move {
            let mut usage = CanonicalUsage::default();
            let mut buf = String::new();
            let mut ttft_ms: Option<u64> = None;

            while let Some(chunk_res) = upstream.next().await {
                match chunk_res {
                    Ok(chunk) => {
                        if ttft_ms.is_none() && !chunk.is_empty() {
                            ttft_ms = Some(started.elapsed().as_millis() as u64);
                        }
                        if let Ok(text) = std::str::from_utf8(&chunk) {
                            buf.push_str(text);
                            while let Some(pos) = buf.find('\n') {
                                let line = buf[..pos].trim_end_matches('\r').to_owned();
                                buf.drain(..=pos);
                                if let Some(data) = line.strip_prefix("data:") {
                                    sniff_sse_usage(target_protocol, data.trim(), &mut usage);
                                }
                            }
                        }
                        if tx.send(Ok(chunk)).await.is_err() {
                            break;
                        }
                    }
                    Err(e) => {
                        // Post-First-Byte: strictly NEVER retry or switch provider!
                        let _ = tx.send(Err(std::io::Error::other(e.to_string()))).await;
                        break;
                    }
                }
            }

            let latency_ms = started.elapsed().as_millis() as u64;
            policy.record_success(&cand.health_key(), latency_ms);
            let cost_usd = cand.model.pricing.estimate_cost(
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
            );
            ledger.record(LedgerEvent::Usage(UsageEvent {
                request_id,
                ts: Utc::now(),
                provider_id: cand.provider.id,
                account_id: cand.account.id,
                subscription_id: cand.subscription.id,
                model_id: cand.model.canonical_id(),
                protocol_in: source_protocol.as_str().to_owned(),
                protocol_out: target_protocol.as_str().to_owned(),
                status_code: status,
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                cache_read_tokens: usage.cache_read_tokens,
                cache_write_tokens: usage.cache_write_tokens,
                reasoning_tokens: usage.reasoning_tokens,
                cost_usd,
                latency_ms,
                ttft_ms,
                token_id,
                degraded_reason: degraded_header,
                confidence: if exact_quota {
                    QuotaConfidence::Exact
                } else {
                    QuotaConfidence::Estimated
                },
            }));
        });
        Box::pin(stream)
    }

    #[allow(clippy::too_many_arguments)]
    fn wrap_translated_sse_stream(
        &self,
        resp: reqwest::Response,
        request_id: String,
        cand: ResolvedCandidate,
        source_protocol: ProtocolKind,
        target_protocol: ProtocolKind,
        response_model: String,
        status: u16,
        started: Instant,
        token_id: Option<String>,
        degraded_header: Option<String>,
        exact_quota: bool,
    ) -> ByteStream {
        let ledger = self.ledger.clone();
        let policy = self.policy.clone();
        let mut upstream = resp.bytes_stream();
        let stream = async_stream_impl(move |tx| async move {
            let mut translator = SseTranslator::new(target_protocol, source_protocol, response_model);
            let mut buf = String::new();
            let mut ttft_ms: Option<u64> = None;

            while let Some(chunk_res) = upstream.next().await {
                match chunk_res {
                    Ok(chunk) => {
                        if let Ok(text) = std::str::from_utf8(&chunk) {
                            buf.push_str(text);
                            while let Some(pos) = buf.find('\n') {
                                let line = buf[..pos].trim_end_matches('\r').to_owned();
                                buf.drain(..=pos);
                                if let Some(data) = line.strip_prefix("data:") {
                                    for frame in translator.translate_data(data.trim()) {
                                        if ttft_ms.is_none() {
                                            ttft_ms = Some(started.elapsed().as_millis() as u64);
                                        }
                                        if tx.send(Ok(Bytes::from(frame))).await.is_err() {
                                            return;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(std::io::Error::other(e.to_string()))).await;
                        break;
                    }
                }
            }

            // Ensure terminal frame (e.g. `data: [DONE]` or `message_stop`) is emitted at EOF.
            for frame in translator.finish() {
                if tx.send(Ok(Bytes::from(frame))).await.is_err() {
                    break;
                }
            }

            let usage = translator.usage().clone();
            let latency_ms = started.elapsed().as_millis() as u64;
            policy.record_success(&cand.health_key(), latency_ms);
            let cost_usd = cand.model.pricing.estimate_cost(
                usage.input_tokens,
                usage.output_tokens,
                usage.cache_read_tokens,
                usage.cache_write_tokens,
            );
            ledger.record(LedgerEvent::Usage(UsageEvent {
                request_id,
                ts: Utc::now(),
                provider_id: cand.provider.id,
                account_id: cand.account.id,
                subscription_id: cand.subscription.id,
                model_id: cand.model.canonical_id(),
                protocol_in: source_protocol.as_str().to_owned(),
                protocol_out: target_protocol.as_str().to_owned(),
                status_code: status,
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                cache_read_tokens: usage.cache_read_tokens,
                cache_write_tokens: usage.cache_write_tokens,
                reasoning_tokens: usage.reasoning_tokens,
                cost_usd,
                latency_ms,
                ttft_ms,
                token_id,
                degraded_reason: degraded_header,
                confidence: if exact_quota {
                    QuotaConfidence::Exact
                } else {
                    QuotaConfidence::Estimated
                },
            }));
        });
        Box::pin(stream)
    }
}

fn async_stream_impl<F, Fut>(f: F) -> impl Stream<Item = Result<Bytes, std::io::Error>>
where
    F: FnOnce(tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    tokio::spawn(async move {
        f(tx).await;
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

fn extract_json_usage(protocol: ProtocolKind, bytes: &Bytes) -> CanonicalUsage {
    let Ok(val) = serde_json::from_slice::<Value>(bytes) else {
        return CanonicalUsage::default();
    };
    match protocol {
        ProtocolKind::OpenAiChat => crate::translate::parse_openai_usage(val.get("usage")),
        ProtocolKind::OpenAiResponses => crate::translate_ext::parse_openai_responses_response(&val)
            .map(|r| r.usage)
            .unwrap_or_default(),
        ProtocolKind::AnthropicMessages => {
            crate::translate::parse_anthropic_usage(val.get("usage"))
        }
        ProtocolKind::Gemini => crate::translate_ext::parse_gemini_response(&val, "")
            .map(|r| r.usage)
            .unwrap_or_default(),
    }
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_owned()
    } else {
        format!("{}...", &s[..max])
    }
}
