use crate::domain::{ProtocolKind, RequiredCapabilities};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CanonicalRole {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CanonicalBlock {
    Text {
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache_control: Option<Value>,
    },
    Thinking {
        thinking: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signature: Option<String>,
    },
    Image {
        media_type: String,
        data_or_url: String,
        is_url: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache_control: Option<Value>,
    },
    Document {
        media_type: String,
        data_or_url: String,
        is_url: bool,
    },
    AudioVideo {
        media_type: String,
        data_or_url: String,
    },
    ToolUse {
        id: String,
        name: String,
        input: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache_control: Option<Value>,
    },
    ToolResult {
        tool_use_id: String,
        content: String,
        #[serde(default)]
        is_error: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache_control: Option<Value>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalMessage {
    pub role: CanonicalRole,
    pub content: Vec<CanonicalBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalTool {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default = "empty_object")]
    pub input_schema: Value,
    /// Built-in provider tool type (e.g. `web_search_preview`, `computer_use`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub builtin_type: Option<String>,
    /// Conservative flag indicating whether retrying a call to this tool may cause side effects.
    #[serde(default = "default_true")]
    pub may_have_side_effects: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_control: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CanonicalToolChoice {
    Auto,
    None,
    Required,
    Tool { name: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalThinking {
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalRequest {
    pub model: String,
    pub source_protocol: ProtocolKind,
    #[serde(default)]
    pub system: Vec<CanonicalBlock>,
    #[serde(default)]
    pub messages: Vec<CanonicalMessage>,
    #[serde(default)]
    pub tools: Vec<CanonicalTool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_choice: Option<CanonicalToolChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default)]
    pub stop: Vec<String>,
    #[serde(default)]
    pub stream: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking: Option<CanonicalThinking>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response_format: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_response_id: Option<String>,
    #[serde(default)]
    pub required_capabilities: RequiredCapabilities,
    #[serde(default)]
    pub has_side_effect_tools: bool,
    #[serde(default)]
    pub raw_extensions: BTreeMap<String, Value>,
}

impl CanonicalRequest {
    /// Automatically compute `required_capabilities` and `has_side_effect_tools`.
    pub fn compute_requirements(&mut self) {
        let mut req = RequiredCapabilities::empty();
        if self.stream {
            req |= RequiredCapabilities::STREAMING;
        }
        if !self.tools.is_empty() {
            req |= RequiredCapabilities::TOOL_CALLING;
        }
        if let Some(thinking) = &self.thinking {
            if thinking.enabled {
                req |= RequiredCapabilities::REASONING;
            }
        }
        if self.response_format.is_some() {
            req |= RequiredCapabilities::STRUCTURED_OUTPUT;
        }
        if self.previous_response_id.is_some() {
            req |= RequiredCapabilities::STATEFUL_CONTEXT;
        }

        let mut side_effect = false;
        for tool in &self.tools {
            if tool.cache_control.is_some() {
                req |= RequiredCapabilities::EXPLICIT_CACHE_CONTROL;
            }
            if tool.may_have_side_effects {
                side_effect = true;
            }
            if let Some(bt) = tool.builtin_type.as_deref() {
                if bt.contains("web_search") {
                    req |= RequiredCapabilities::BUILTIN_WEB_SEARCH;
                }
                if bt.contains("computer_use") || bt.starts_with("computer_") {
                    req |= RequiredCapabilities::BUILTIN_COMPUTER_USE;
                }
            }
        }

        for block in self
            .system
            .iter()
            .chain(self.messages.iter().flat_map(|m| m.content.iter()))
        {
            match block {
                CanonicalBlock::Text { cache_control, .. } => {
                    if cache_control.is_some() {
                        req |= RequiredCapabilities::EXPLICIT_CACHE_CONTROL;
                    }
                }
                CanonicalBlock::Thinking { signature, .. } => {
                    req |= RequiredCapabilities::REASONING;
                    if signature.as_deref().is_some_and(|s| !s.is_empty()) {
                        req |= RequiredCapabilities::REASONING_SIGNATURE;
                    }
                }
                CanonicalBlock::Image { cache_control, .. } => {
                    req |= RequiredCapabilities::MULTIMODAL_IMAGE;
                    if cache_control.is_some() {
                        req |= RequiredCapabilities::EXPLICIT_CACHE_CONTROL;
                    }
                }
                CanonicalBlock::Document { .. } => {
                    req |= RequiredCapabilities::MULTIMODAL_PDF;
                }
                CanonicalBlock::AudioVideo { .. } => {
                    req |= RequiredCapabilities::MULTIMODAL_AUDIO_VIDEO;
                }
                CanonicalBlock::ToolUse { cache_control, .. } => {
                    req |= RequiredCapabilities::TOOL_CALLING;
                    side_effect = true;
                    if cache_control.is_some() {
                        req |= RequiredCapabilities::EXPLICIT_CACHE_CONTROL;
                    }
                }
                CanonicalBlock::ToolResult { cache_control, .. } => {
                    req |= RequiredCapabilities::TOOL_CALLING;
                    if cache_control.is_some() {
                        req |= RequiredCapabilities::EXPLICIT_CACHE_CONTROL;
                    }
                }
            }
        }

        // Also detect raw thoughtSignature extension markers.
        if self.raw_extensions.contains_key("thoughtSignature") {
            req |= RequiredCapabilities::REASONING_SIGNATURE;
        }

        self.required_capabilities = req;
        self.has_side_effect_tools = side_effect;
    }

    /// Remove explicit `cache_control` fields (only called after Downgrade-with-Audit approval).
    pub fn strip_cache_control(&mut self) {
        for tool in &mut self.tools {
            tool.cache_control = None;
        }
        for block in self
            .system
            .iter_mut()
            .chain(self.messages.iter_mut().flat_map(|m| m.content.iter_mut()))
        {
            match block {
                CanonicalBlock::Text { cache_control, .. }
                | CanonicalBlock::Image { cache_control, .. }
                | CanonicalBlock::ToolUse { cache_control, .. }
                | CanonicalBlock::ToolResult { cache_control, .. } => {
                    *cache_control = None;
                }
                _ => {}
            }
        }
    }

    /// Strip thinking signatures (only called after Downgrade-with-Audit approval).
    pub fn strip_thinking_signatures(&mut self) {
        for msg in &mut self.messages {
            for block in &mut msg.content {
                if let CanonicalBlock::Thinking { signature, .. } = block {
                    *signature = None;
                }
            }
        }
        self.raw_extensions.remove("thoughtSignature");
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CanonicalUsage {
    #[serde(default)]
    pub input_tokens: u64,
    #[serde(default)]
    pub output_tokens: u64,
    #[serde(default)]
    pub cache_read_tokens: u64,
    #[serde(default)]
    pub cache_write_tokens: u64,
    #[serde(default)]
    pub reasoning_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CanonicalStopReason {
    EndTurn,
    MaxTokens,
    StopSequence,
    ToolUse,
    ContentFilter,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CanonicalResponse {
    pub id: String,
    pub model: String,
    pub content: Vec<CanonicalBlock>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_reason: Option<CanonicalStopReason>,
    #[serde(default)]
    pub usage: CanonicalUsage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CanonicalStreamEvent {
    MessageStart {
        id: String,
        model: String,
        input_tokens: u64,
    },
    TextDelta {
        text: String,
    },
    ThinkingDelta {
        thinking: String,
    },
    ThinkingSignatureDelta {
        signature: String,
    },
    ToolCallStart {
        index: usize,
        id: String,
        name: String,
    },
    ToolCallDelta {
        index: usize,
        arguments_delta: String,
    },
    ToolCallEnd {
        index: usize,
    },
    Usage {
        usage: CanonicalUsage,
    },
    MessageEnd {
        stop_reason: CanonicalStopReason,
        usage: CanonicalUsage,
    },
    Error {
        message: String,
    },
}

fn empty_object() -> Value {
    Value::Object(serde_json::Map::new())
}

fn default_true() -> bool {
    true
}
