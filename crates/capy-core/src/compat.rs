use crate::domain::{CapabilityMatrix, ProtocolKind, RequiredCapabilities};
use crate::error::CapyError;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompatMode {
    Strict,
    DowngradeWithAudit,
}

impl Default for CompatMode {
    fn default() -> Self {
        Self::Strict
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompatDecision {
    pub degraded_reasons: Vec<String>,
    pub strip_cache_control: bool,
    pub strip_thinking_signatures: bool,
}

impl CompatDecision {
    pub fn clean() -> Self {
        Self {
            degraded_reasons: Vec::new(),
            strip_cache_control: false,
            strip_thinking_signatures: false,
        }
    }

    pub fn degraded_header_value(&self) -> Option<String> {
        if self.degraded_reasons.is_empty() {
            None
        } else {
            Some(self.degraded_reasons.join(","))
        }
    }
}

/// Evaluate compatibility between `required` capabilities and target `matrix`.
/// Enforces SPEC §5.1 and §5.2 hard rules.
pub fn evaluate_compatibility(
    source: ProtocolKind,
    target: ProtocolKind,
    required: RequiredCapabilities,
    matrix: &CapabilityMatrix,
    mode: CompatMode,
) -> Result<CompatDecision, CapyError> {
    let cross_protocol = source != target;
    let mut missing = Vec::new();
    let mut hard_reject = Vec::new();
    let mut degraded = Vec::new();
    let mut strip_cache = false;
    let mut strip_sig = false;

    // SPEC §5.2: Built-in tools are ALWAYS 422 across protocols.
    if required.contains(RequiredCapabilities::BUILTIN_WEB_SEARCH)
        && (cross_protocol || !matrix.builtin_web_search)
    {
        hard_reject.push("builtin_web_search".to_owned());
    }
    if required.contains(RequiredCapabilities::BUILTIN_COMPUTER_USE)
        && (cross_protocol || !matrix.builtin_computer_use)
    {
        hard_reject.push("builtin_computer_use".to_owned());
    }

    // SPEC §5.2: Stateful context (previous_response_id) cannot cross protocols.
    if required.contains(RequiredCapabilities::STATEFUL_CONTEXT)
        && (cross_protocol || !matrix.stateful_responses)
    {
        hard_reject.push("stateful_previous_response_id".to_owned());
    }

    if !hard_reject.is_empty() {
        return Err(CapyError::CapabilityMismatch {
            message: format!(
                "cross-protocol request uses non-translatable features: {}",
                hard_reject.join(", ")
            ),
            missing: hard_reject.clone(),
            reasons: hard_reject,
        });
    }

    // Standard capability checks.
    if required.contains(RequiredCapabilities::STREAMING) && !matrix.streaming {
        missing.push("streaming".to_owned());
    }
    if required.contains(RequiredCapabilities::TOOL_CALLING) && !matrix.tool_calling {
        missing.push("tool_calling".to_owned());
    }
    if required.contains(RequiredCapabilities::MULTIMODAL_IMAGE) && !matrix.multimodal_image {
        missing.push("multimodal_image".to_owned());
    }
    if required.contains(RequiredCapabilities::MULTIMODAL_PDF) && !matrix.multimodal_pdf {
        missing.push("multimodal_pdf".to_owned());
    }
    if required.contains(RequiredCapabilities::MULTIMODAL_AUDIO_VIDEO)
        && !matrix.multimodal_audio_video
    {
        missing.push("multimodal_audio_video".to_owned());
    }
    if required.contains(RequiredCapabilities::STRUCTURED_OUTPUT) && !matrix.structured_output {
        missing.push("structured_output".to_owned());
    }
    if required.contains(RequiredCapabilities::REASONING) && !matrix.reasoning {
        missing.push("reasoning".to_owned());
    }

    // SPEC §5.2: reasoning signature across protocols or unsupported target.
    if required.contains(RequiredCapabilities::REASONING_SIGNATURE)
        && (cross_protocol || !matrix.reasoning_signature)
    {
        match mode {
            CompatMode::Strict => missing.push("reasoning_signature".to_owned()),
            CompatMode::DowngradeWithAudit => {
                strip_sig = true;
                degraded.push("reasoning_signature_stripped".to_owned());
            }
        }
    }

    // SPEC §5.2: explicit cache_control across protocols or onto implicit/non-cached target.
    if required.contains(RequiredCapabilities::EXPLICIT_CACHE_CONTROL)
        && (cross_protocol || !matrix.caching_explicit)
    {
        match mode {
            CompatMode::Strict => missing.push("caching_explicit".to_owned()),
            CompatMode::DowngradeWithAudit => {
                strip_cache = true;
                if matrix.caching_implicit {
                    degraded.push("cache_control_downgraded_to_implicit".to_owned());
                } else {
                    degraded.push("cache_control_dropped".to_owned());
                }
            }
        }
    }

    if !missing.is_empty() {
        return Err(CapyError::CapabilityMismatch {
            message: format!(
                "target model lacks required capabilities ({} -> {}): {}",
                source.as_str(),
                target.as_str(),
                missing.join(", ")
            ),
            missing: missing.clone(),
            reasons: missing,
        });
    }

    Ok(CompatDecision {
        degraded_reasons: degraded,
        strip_cache_control: strip_cache,
        strip_thinking_signatures: strip_sig,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_tools_always_rejected_cross_protocol() {
        let matrix = CapabilityMatrix {
            builtin_web_search: true,
            ..Default::default()
        };
        let err = evaluate_compatibility(
            ProtocolKind::OpenAiResponses,
            ProtocolKind::AnthropicMessages,
            RequiredCapabilities::BUILTIN_WEB_SEARCH,
            &matrix,
            CompatMode::DowngradeWithAudit,
        )
        .unwrap_err();
        assert_eq!(err.status_code(), 422);
    }

    #[test]
    fn cache_control_strict_422_and_downgrade_audited() {
        let matrix = CapabilityMatrix {
            caching_explicit: false,
            caching_implicit: true,
            ..Default::default()
        };
        let err = evaluate_compatibility(
            ProtocolKind::AnthropicMessages,
            ProtocolKind::OpenAiChat,
            RequiredCapabilities::EXPLICIT_CACHE_CONTROL,
            &matrix,
            CompatMode::Strict,
        )
        .unwrap_err();
        assert_eq!(err.status_code(), 422);

        let dec = evaluate_compatibility(
            ProtocolKind::AnthropicMessages,
            ProtocolKind::OpenAiChat,
            RequiredCapabilities::EXPLICIT_CACHE_CONTROL,
            &matrix,
            CompatMode::DowngradeWithAudit,
        )
        .unwrap();
        assert!(dec.strip_cache_control);
        assert_eq!(
            dec.degraded_header_value().as_deref(),
            Some("cache_control_downgraded_to_implicit")
        );
    }
}
