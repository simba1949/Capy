use capy_core::{
    CanonicalBlock, CanonicalMessage, CanonicalRequest, CanonicalResponse, CanonicalRole,
    CanonicalStopReason, CanonicalStreamEvent, CanonicalThinking, CanonicalTool,
    CanonicalToolChoice, CanonicalUsage, CapyError, CapyResult, ProtocolKind,
};
use serde_json::{json, Map, Value};

/// Parse an OpenAI Chat Completions JSON request into `CanonicalRequest`.
pub fn parse_openai_chat_request(body: &Value) -> CapyResult<CanonicalRequest> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| CapyError::Protocol("missing 'model' field".to_owned()))?
        .to_owned();

    let mut system = Vec::new();
    let mut messages = Vec::new();

    if let Some(arr) = body.get("messages").and_then(Value::as_array) {
        for m in arr {
            let role_str = m.get("role").and_then(Value::as_str).unwrap_or("user");
            let role = match role_str {
                "system" | "developer" => CanonicalRole::System,
                "assistant" => CanonicalRole::Assistant,
                "tool" => CanonicalRole::Tool,
                _ => CanonicalRole::User,
            };

            let mut blocks = Vec::new();
            match m.get("content") {
                Some(Value::String(text)) => {
                    if !text.is_empty() {
                        blocks.push(CanonicalBlock::Text {
                            text: text.clone(),
                            cache_control: m.get("cache_control").cloned(),
                        });
                    }
                }
                Some(Value::Array(parts)) => {
                    for part in parts {
                        let ptype = part.get("type").and_then(Value::as_str).unwrap_or("text");
                        let cc = part.get("cache_control").cloned();
                        match ptype {
                            "text" => {
                                if let Some(t) = part.get("text").and_then(Value::as_str) {
                                    blocks.push(CanonicalBlock::Text {
                                        text: t.to_owned(),
                                        cache_control: cc,
                                    });
                                }
                            }
                            "image_url" => {
                                let url = part
                                    .get("image_url")
                                    .and_then(|v| v.get("url").or(Some(v)))
                                    .and_then(Value::as_str)
                                    .unwrap_or("");
                                if let Some(rest) = url.strip_prefix("data:") {
                                    let (media, data) = rest
                                        .split_once(";base64,")
                                        .unwrap_or(("image/png", rest));
                                    blocks.push(CanonicalBlock::Image {
                                        media_type: media.to_owned(),
                                        data_or_url: data.to_owned(),
                                        is_url: false,
                                        cache_control: cc,
                                    });
                                } else {
                                    blocks.push(CanonicalBlock::Image {
                                        media_type: "image/png".to_owned(),
                                        data_or_url: url.to_owned(),
                                        is_url: true,
                                        cache_control: cc,
                                    });
                                }
                            }
                            "file" => {
                                blocks.push(CanonicalBlock::Document {
                                    media_type: "application/pdf".to_owned(),
                                    data_or_url: part.to_string(),
                                    is_url: false,
                                });
                            }
                            "input_audio" | "audio" | "video" => {
                                blocks.push(CanonicalBlock::AudioVideo {
                                    media_type: ptype.to_owned(),
                                    data_or_url: part.to_string(),
                                });
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }

            if let Some(tcs) = m.get("tool_calls").and_then(Value::as_array) {
                for tc in tcs {
                    let id = tc.get("id").and_then(Value::as_str).unwrap_or("").to_owned();
                    let func = tc.get("function");
                    let name = func
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let args_str = func
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let input = serde_json::from_str(args_str).unwrap_or_else(|_| json!({}));
                    blocks.push(CanonicalBlock::ToolUse {
                        id,
                        name,
                        input,
                        cache_control: None,
                    });
                }
            }

            if role == CanonicalRole::Tool {
                let id = m
                    .get("tool_call_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                let content = match m.get("content") {
                    Some(Value::String(s)) => s.clone(),
                    Some(v) => v.to_string(),
                    None => String::new(),
                };
                messages.push(CanonicalMessage {
                    role,
                    content: vec![CanonicalBlock::ToolResult {
                        tool_use_id: id,
                        content,
                        is_error: false,
                        cache_control: m.get("cache_control").cloned(),
                    }],
                    name: m.get("name").and_then(Value::as_str).map(ToOwned::to_owned),
                });
            } else if role == CanonicalRole::System {
                system.extend(blocks);
            } else {
                messages.push(CanonicalMessage {
                    role,
                    content: blocks,
                    name: m.get("name").and_then(Value::as_str).map(ToOwned::to_owned),
                });
            }
        }
    }

    let mut tools = Vec::new();
    if let Some(arr) = body.get("tools").and_then(Value::as_array) {
        for t in arr {
            let ttype = t.get("type").and_then(Value::as_str).unwrap_or("function");
            if ttype == "function" {
                let func = t.get("function").unwrap_or(t);
                tools.push(CanonicalTool {
                    name: func
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or("tool")
                        .to_owned(),
                    description: func
                        .get("description")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                    input_schema: func
                        .get("parameters")
                        .cloned()
                        .unwrap_or_else(|| json!({"type":"object"})),
                    builtin_type: None,
                    may_have_side_effects: true,
                    cache_control: t.get("cache_control").cloned(),
                });
            } else {
                // Built-in tool (e.g. web_search_preview, computer_use_preview).
                tools.push(CanonicalTool {
                    name: t
                        .get("name")
                        .and_then(Value::as_str)
                        .unwrap_or(ttype)
                        .to_owned(),
                    description: None,
                    input_schema: json!({}),
                    builtin_type: Some(ttype.to_owned()),
                    may_have_side_effects: true,
                    cache_control: None,
                });
            }
        }
    }

    let tool_choice = body.get("tool_choice").and_then(|tc| match tc {
        Value::String(s) => match s.as_str() {
            "auto" => Some(CanonicalToolChoice::Auto),
            "none" => Some(CanonicalToolChoice::None),
            "required" => Some(CanonicalToolChoice::Required),
            _ => None,
        },
        Value::Object(map) => map
            .get("function")
            .and_then(|f| f.get("name"))
            .and_then(Value::as_str)
            .map(|n| CanonicalToolChoice::Tool { name: n.to_owned() }),
        _ => None,
    });

    let stop = match body.get("stop") {
        Some(Value::String(s)) => vec![s.clone()],
        Some(Value::Array(arr)) => arr
            .iter()
            .filter_map(Value::as_str)
            .map(ToOwned::to_owned)
            .collect(),
        _ => Vec::new(),
    };

    let thinking = body
        .get("reasoning_effort")
        .and_then(Value::as_str)
        .map(|effort| CanonicalThinking {
            enabled: true,
            budget_tokens: None,
            effort: Some(effort.to_owned()),
        });

    let mut raw_extensions = std::collections::BTreeMap::new();
    if let Some(sig) = body.get("thoughtSignature") {
        raw_extensions.insert("thoughtSignature".to_owned(), sig.clone());
    }

    let mut req = CanonicalRequest {
        model,
        source_protocol: ProtocolKind::OpenAiChat,
        system,
        messages,
        tools,
        tool_choice,
        temperature: body.get("temperature").and_then(Value::as_f64),
        top_p: body.get("top_p").and_then(Value::as_f64),
        max_tokens: body
            .get("max_completion_tokens")
            .or_else(|| body.get("max_tokens"))
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        stop,
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        thinking,
        response_format: body.get("response_format").cloned(),
        previous_response_id: body
            .get("previous_response_id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        required_capabilities: Default::default(),
        has_side_effect_tools: false,
        raw_extensions,
    };
    req.compute_requirements();
    Ok(req)
}

/// Parse an Anthropic Messages JSON request into `CanonicalRequest`.
pub fn parse_anthropic_messages_request(body: &Value) -> CapyResult<CanonicalRequest> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .ok_or_else(|| CapyError::Protocol("missing 'model' field".to_owned()))?
        .to_owned();

    let mut system = Vec::new();
    match body.get("system") {
        Some(Value::String(s)) => system.push(CanonicalBlock::Text {
            text: s.clone(),
            cache_control: None,
        }),
        Some(Value::Array(arr)) => {
            for part in arr {
                if let Some(text) = part.get("text").and_then(Value::as_str) {
                    system.push(CanonicalBlock::Text {
                        text: text.to_owned(),
                        cache_control: part.get("cache_control").cloned(),
                    });
                }
            }
        }
        _ => {}
    }

    let mut messages = Vec::new();
    if let Some(arr) = body.get("messages").and_then(Value::as_array) {
        for m in arr {
            let role = match m.get("role").and_then(Value::as_str).unwrap_or("user") {
                "assistant" => CanonicalRole::Assistant,
                _ => CanonicalRole::User,
            };
            let mut blocks = Vec::new();
            match m.get("content") {
                Some(Value::String(s)) => blocks.push(CanonicalBlock::Text {
                    text: s.clone(),
                    cache_control: None,
                }),
                Some(Value::Array(parts)) => {
                    for part in parts {
                        let ptype = part.get("type").and_then(Value::as_str).unwrap_or("text");
                        let cc = part.get("cache_control").cloned();
                        match ptype {
                            "text" => {
                                if let Some(t) = part.get("text").and_then(Value::as_str) {
                                    blocks.push(CanonicalBlock::Text {
                                        text: t.to_owned(),
                                        cache_control: cc,
                                    });
                                }
                            }
                            "thinking" => {
                                blocks.push(CanonicalBlock::Thinking {
                                    thinking: part
                                        .get("thinking")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_owned(),
                                    signature: part
                                        .get("signature")
                                        .and_then(Value::as_str)
                                        .map(ToOwned::to_owned),
                                });
                            }
                            "image" => {
                                let src = part.get("source");
                                let media_type = src
                                    .and_then(|s| s.get("media_type"))
                                    .and_then(Value::as_str)
                                    .unwrap_or("image/png")
                                    .to_owned();
                                let is_url = src
                                    .and_then(|s| s.get("type"))
                                    .and_then(Value::as_str)
                                    == Some("url");
                                let data_or_url = src
                                    .and_then(|s| s.get("data").or_else(|| s.get("url")))
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_owned();
                                blocks.push(CanonicalBlock::Image {
                                    media_type,
                                    data_or_url,
                                    is_url,
                                    cache_control: cc,
                                });
                            }
                            "document" => {
                                let src = part.get("source");
                                blocks.push(CanonicalBlock::Document {
                                    media_type: src
                                        .and_then(|s| s.get("media_type"))
                                        .and_then(Value::as_str)
                                        .unwrap_or("application/pdf")
                                        .to_owned(),
                                    data_or_url: src
                                        .and_then(|s| s.get("data").or_else(|| s.get("url")))
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_owned(),
                                    is_url: src
                                        .and_then(|s| s.get("type"))
                                        .and_then(Value::as_str)
                                        == Some("url"),
                                });
                            }
                            "tool_use" => {
                                blocks.push(CanonicalBlock::ToolUse {
                                    id: part
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_owned(),
                                    name: part
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_owned(),
                                    input: part.get("input").cloned().unwrap_or_else(|| json!({})),
                                    cache_control: cc,
                                });
                            }
                            "tool_result" => {
                                let content = match part.get("content") {
                                    Some(Value::String(s)) => s.clone(),
                                    Some(v) => v.to_string(),
                                    None => String::new(),
                                };
                                blocks.push(CanonicalBlock::ToolResult {
                                    tool_use_id: part
                                        .get("tool_use_id")
                                        .and_then(Value::as_str)
                                        .unwrap_or("")
                                        .to_owned(),
                                    content,
                                    is_error: part
                                        .get("is_error")
                                        .and_then(Value::as_bool)
                                        .unwrap_or(false),
                                    cache_control: cc,
                                });
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
            messages.push(CanonicalMessage {
                role,
                content: blocks,
                name: None,
            });
        }
    }

    let mut tools = Vec::new();
    if let Some(arr) = body.get("tools").and_then(Value::as_array) {
        for t in arr {
            let ttype = t.get("type").and_then(Value::as_str);
            let builtin = ttype.filter(|&ty| ty != "custom").map(ToOwned::to_owned);
            tools.push(CanonicalTool {
                name: t
                    .get("name")
                    .and_then(Value::as_str)
                    .unwrap_or("tool")
                    .to_owned(),
                description: t
                    .get("description")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
                input_schema: t
                    .get("input_schema")
                    .cloned()
                    .unwrap_or_else(|| json!({"type":"object"})),
                builtin_type: builtin,
                may_have_side_effects: true,
                cache_control: t.get("cache_control").cloned(),
            });
        }
    }

    let tool_choice = body.get("tool_choice").and_then(|tc| {
        match tc.get("type").and_then(Value::as_str)? {
            "auto" => Some(CanonicalToolChoice::Auto),
            "none" => Some(CanonicalToolChoice::None),
            "any" => Some(CanonicalToolChoice::Required),
            "tool" => tc
                .get("name")
                .and_then(Value::as_str)
                .map(|n| CanonicalToolChoice::Tool { name: n.to_owned() }),
            _ => None,
        }
    });

    let thinking = body.get("thinking").and_then(|th| {
        let enabled = th.get("type").and_then(Value::as_str) == Some("enabled");
        Some(CanonicalThinking {
            enabled,
            budget_tokens: th.get("budget_tokens").and_then(Value::as_u64).map(|v| v as u32),
            effort: None,
        })
    });

    let stop = body
        .get("stop_sequences")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default();

    let mut req = CanonicalRequest {
        model,
        source_protocol: ProtocolKind::AnthropicMessages,
        system,
        messages,
        tools,
        tool_choice,
        temperature: body.get("temperature").and_then(Value::as_f64),
        top_p: body.get("top_p").and_then(Value::as_f64),
        max_tokens: body
            .get("max_tokens")
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        stop,
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        thinking,
        response_format: None,
        previous_response_id: None,
        required_capabilities: Default::default(),
        has_side_effect_tools: false,
        raw_extensions: Default::default(),
    };
    req.compute_requirements();
    Ok(req)
}

/// Emit an OpenAI Chat Completions JSON request body from `CanonicalRequest`.
pub fn emit_openai_chat_request(req: &CanonicalRequest, upstream_model: &str) -> Value {
    let mut messages = Vec::new();
    if !req.system.is_empty() {
        let sys_text: String = req
            .system
            .iter()
            .filter_map(|b| match b {
                CanonicalBlock::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        if !sys_text.is_empty() {
            messages.push(json!({"role": "system", "content": sys_text}));
        }
    }

    for msg in &req.messages {
        let mut tool_calls = Vec::new();
        let mut tool_results = Vec::new();
        let mut parts = Vec::new();
        let mut has_non_text = false;

        for block in &msg.content {
            match block {
                CanonicalBlock::Text { text, .. } => {
                    parts.push(json!({"type": "text", "text": text}));
                }
                CanonicalBlock::Thinking { .. } => {
                    // Thinking blocks are only preserved on same-protocol fast path or stripped under audit.
                }
                CanonicalBlock::Image {
                    media_type,
                    data_or_url,
                    is_url,
                    ..
                } => {
                    has_non_text = true;
                    let url = if *is_url {
                        data_or_url.clone()
                    } else {
                        format!("data:{media_type};base64,{data_or_url}")
                    };
                    parts.push(json!({"type": "image_url", "image_url": {"url": url}}));
                }
                CanonicalBlock::ToolUse {
                    id, name, input, ..
                } => {
                    tool_calls.push(json!({
                        "id": id,
                        "type": "function",
                        "function": {
                            "name": name,
                            "arguments": input.to_string(),
                        }
                    }));
                }
                CanonicalBlock::ToolResult {
                    tool_use_id,
                    content,
                    ..
                } => {
                    tool_results.push(json!({
                        "role": "tool",
                        "tool_call_id": tool_use_id,
                        "content": content,
                    }));
                }
                _ => {}
            }
        }

        if !parts.is_empty() || !tool_calls.is_empty() {
            let role = match msg.role {
                CanonicalRole::Assistant => "assistant",
                CanonicalRole::System => "system",
                CanonicalRole::Tool => "tool",
                CanonicalRole::User => "user",
            };
            let mut obj = Map::new();
            obj.insert("role".to_owned(), json!(role));
            if has_non_text {
                obj.insert("content".to_owned(), Value::Array(parts));
            } else if !parts.is_empty() {
                let text = parts
                    .iter()
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("");
                obj.insert("content".to_owned(), json!(text));
            } else {
                obj.insert("content".to_owned(), Value::Null);
            }
            if !tool_calls.is_empty() {
                obj.insert("tool_calls".to_owned(), Value::Array(tool_calls));
            }
            messages.push(Value::Object(obj));
        }
        messages.extend(tool_results);
    }

    let mut out = Map::new();
    out.insert("model".to_owned(), json!(upstream_model));
    out.insert("messages".to_owned(), Value::Array(messages));
    out.insert("stream".to_owned(), json!(req.stream));
    if req.stream {
        out.insert("stream_options".to_owned(), json!({"include_usage": true}));
    }
    if let Some(t) = req.temperature {
        out.insert("temperature".to_owned(), json!(t));
    }
    if let Some(tp) = req.top_p {
        out.insert("top_p".to_owned(), json!(tp));
    }
    if let Some(mt) = req.max_tokens {
        out.insert("max_tokens".to_owned(), json!(mt));
    }
    if !req.stop.is_empty() {
        out.insert("stop".to_owned(), json!(req.stop));
    }
    if !req.tools.is_empty() {
        let tools: Vec<Value> = req
            .tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.input_schema,
                    }
                })
            })
            .collect();
        out.insert("tools".to_owned(), Value::Array(tools));
    }
    if let Some(tc) = &req.tool_choice {
        let v = match tc {
            CanonicalToolChoice::Auto => json!("auto"),
            CanonicalToolChoice::None => json!("none"),
            CanonicalToolChoice::Required => json!("required"),
            CanonicalToolChoice::Tool { name } => {
                json!({"type": "function", "function": {"name": name}})
            }
        };
        out.insert("tool_choice".to_owned(), v);
    }
    if let Some(rf) = &req.response_format {
        out.insert("response_format".to_owned(), rf.clone());
    }
    Value::Object(out)
}

/// Emit an Anthropic Messages JSON request body from `CanonicalRequest`.
pub fn emit_anthropic_messages_request(req: &CanonicalRequest, upstream_model: &str) -> Value {
    let mut out = Map::new();
    out.insert("model".to_owned(), json!(upstream_model));
    out.insert("max_tokens".to_owned(), json!(req.max_tokens.unwrap_or(4096)));
    out.insert("stream".to_owned(), json!(req.stream));

    if !req.system.is_empty() {
        let sys_blocks: Vec<Value> = req
            .system
            .iter()
            .filter_map(|b| match b {
                CanonicalBlock::Text {
                    text,
                    cache_control,
                } => {
                    let mut m = Map::new();
                    m.insert("type".to_owned(), json!("text"));
                    m.insert("text".to_owned(), json!(text));
                    if let Some(cc) = cache_control {
                        m.insert("cache_control".to_owned(), cc.clone());
                    }
                    Some(Value::Object(m))
                }
                _ => None,
            })
            .collect();
        if !sys_blocks.is_empty() {
            out.insert("system".to_owned(), Value::Array(sys_blocks));
        }
    }

    let mut messages = Vec::new();
    for msg in &req.messages {
        let role = match msg.role {
            CanonicalRole::Assistant => "assistant",
            _ => "user",
        };
        let mut content = Vec::new();
        for block in &msg.content {
            match block {
                CanonicalBlock::Text {
                    text,
                    cache_control,
                } => {
                    let mut m = Map::new();
                    m.insert("type".to_owned(), json!("text"));
                    m.insert("text".to_owned(), json!(text));
                    if let Some(cc) = cache_control {
                        m.insert("cache_control".to_owned(), cc.clone());
                    }
                    content.push(Value::Object(m));
                }
                CanonicalBlock::Image {
                    media_type,
                    data_or_url,
                    is_url,
                    cache_control,
                } => {
                    let source = if *is_url {
                        json!({"type": "url", "url": data_or_url})
                    } else {
                        json!({"type": "base64", "media_type": media_type, "data": data_or_url})
                    };
                    let mut m = Map::new();
                    m.insert("type".to_owned(), json!("image"));
                    m.insert("source".to_owned(), source);
                    if let Some(cc) = cache_control {
                        m.insert("cache_control".to_owned(), cc.clone());
                    }
                    content.push(Value::Object(m));
                }
                CanonicalBlock::ToolUse {
                    id,
                    name,
                    input,
                    cache_control,
                } => {
                    let mut m = Map::new();
                    m.insert("type".to_owned(), json!("tool_use"));
                    m.insert("id".to_owned(), json!(id));
                    m.insert("name".to_owned(), json!(name));
                    m.insert("input".to_owned(), input.clone());
                    if let Some(cc) = cache_control {
                        m.insert("cache_control".to_owned(), cc.clone());
                    }
                    content.push(Value::Object(m));
                }
                CanonicalBlock::ToolResult {
                    tool_use_id,
                    content: text,
                    is_error,
                    cache_control,
                } => {
                    let mut m = Map::new();
                    m.insert("type".to_owned(), json!("tool_result"));
                    m.insert("tool_use_id".to_owned(), json!(tool_use_id));
                    m.insert("content".to_owned(), json!(text));
                    if *is_error {
                        m.insert("is_error".to_owned(), json!(true));
                    }
                    if let Some(cc) = cache_control {
                        m.insert("cache_control".to_owned(), cc.clone());
                    }
                    content.push(Value::Object(m));
                }
                _ => {}
            }
        }
        if !content.is_empty() {
            messages.push(json!({"role": role, "content": content}));
        }
    }
    out.insert("messages".to_owned(), Value::Array(messages));

    if let Some(t) = req.temperature {
        out.insert("temperature".to_owned(), json!(t));
    }
    if let Some(tp) = req.top_p {
        out.insert("top_p".to_owned(), json!(tp));
    }
    if !req.stop.is_empty() {
        out.insert("stop_sequences".to_owned(), json!(req.stop));
    }
    if !req.tools.is_empty() {
        let tools: Vec<Value> = req
            .tools
            .iter()
            .map(|t| {
                let mut m = Map::new();
                m.insert("name".to_owned(), json!(t.name));
                if let Some(desc) = &t.description {
                    m.insert("description".to_owned(), json!(desc));
                }
                m.insert("input_schema".to_owned(), t.input_schema.clone());
                if let Some(cc) = &t.cache_control {
                    m.insert("cache_control".to_owned(), cc.clone());
                }
                Value::Object(m)
            })
            .collect();
        out.insert("tools".to_owned(), Value::Array(tools));
    }
    if let Some(tc) = &req.tool_choice {
        let v = match tc {
            CanonicalToolChoice::Auto => json!({"type": "auto"}),
            CanonicalToolChoice::None => json!({"type": "none"}),
            CanonicalToolChoice::Required => json!({"type": "any"}),
            CanonicalToolChoice::Tool { name } => json!({"type": "tool", "name": name}),
        };
        out.insert("tool_choice".to_owned(), v);
    }
    if let Some(th) = &req.thinking {
        if th.enabled {
            out.insert(
                "thinking".to_owned(),
                json!({
                    "type": "enabled",
                    "budget_tokens": th.budget_tokens.unwrap_or(1024),
                }),
            );
        }
    }
    Value::Object(out)
}

pub fn parse_openai_chat_response(body: &Value) -> CapyResult<CanonicalResponse> {
    let id = body
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("chatcmpl-capy")
        .to_owned();
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mut content = Vec::new();
    let mut stop_reason = None;

    if let Some(choice) = body
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|c| c.first())
    {
        if let Some(msg) = choice.get("message") {
            if let Some(r) = msg.get("reasoning_content").and_then(Value::as_str) {
                content.push(CanonicalBlock::Thinking {
                    thinking: r.to_owned(),
                    signature: None,
                });
            }
            if let Some(text) = msg.get("content").and_then(Value::as_str) {
                if !text.is_empty() {
                    content.push(CanonicalBlock::Text {
                        text: text.to_owned(),
                        cache_control: None,
                    });
                }
            }
            if let Some(tcs) = msg.get("tool_calls").and_then(Value::as_array) {
                for tc in tcs {
                    let tc_id = tc.get("id").and_then(Value::as_str).unwrap_or("").to_owned();
                    let func = tc.get("function");
                    let name = func
                        .and_then(|f| f.get("name"))
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_owned();
                    let args_str = func
                        .and_then(|f| f.get("arguments"))
                        .and_then(Value::as_str)
                        .unwrap_or("{}");
                    let input = serde_json::from_str(args_str).unwrap_or_else(|_| json!({}));
                    content.push(CanonicalBlock::ToolUse {
                        id: tc_id,
                        name,
                        input,
                        cache_control: None,
                    });
                }
            }
        }
        stop_reason = choice
            .get("finish_reason")
            .and_then(Value::as_str)
            .map(|r| match r {
                "stop" => CanonicalStopReason::EndTurn,
                "length" => CanonicalStopReason::MaxTokens,
                "tool_calls" => CanonicalStopReason::ToolUse,
                "content_filter" => CanonicalStopReason::ContentFilter,
                _ => CanonicalStopReason::EndTurn,
            });
    }

    let usage = parse_openai_usage(body.get("usage"));
    Ok(CanonicalResponse {
        id,
        model,
        content,
        stop_reason,
        usage,
    })
}

pub fn parse_anthropic_messages_response(body: &Value) -> CapyResult<CanonicalResponse> {
    let id = body
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("msg_capy")
        .to_owned();
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mut content = Vec::new();
    if let Some(arr) = body.get("content").and_then(Value::as_array) {
        for part in arr {
            match part.get("type").and_then(Value::as_str).unwrap_or("text") {
                "text" => {
                    content.push(CanonicalBlock::Text {
                        text: part
                            .get("text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        cache_control: None,
                    });
                }
                "thinking" => {
                    content.push(CanonicalBlock::Thinking {
                        thinking: part
                            .get("thinking")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        signature: part
                            .get("signature")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned),
                    });
                }
                "tool_use" => {
                    content.push(CanonicalBlock::ToolUse {
                        id: part
                            .get("id")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        name: part
                            .get("name")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_owned(),
                        input: part.get("input").cloned().unwrap_or_else(|| json!({})),
                        cache_control: None,
                    });
                }
                _ => {}
            }
        }
    }
    let stop_reason = body
        .get("stop_reason")
        .and_then(Value::as_str)
        .map(|r| match r {
            "end_turn" => CanonicalStopReason::EndTurn,
            "max_tokens" => CanonicalStopReason::MaxTokens,
            "stop_sequence" => CanonicalStopReason::StopSequence,
            "tool_use" => CanonicalStopReason::ToolUse,
            _ => CanonicalStopReason::EndTurn,
        });
    let usage = parse_anthropic_usage(body.get("usage"));
    Ok(CanonicalResponse {
        id,
        model,
        content,
        stop_reason,
        usage,
    })
}

pub fn emit_openai_chat_response(resp: &CanonicalResponse, model_name: &str) -> Value {
    let mut text = String::new();
    let mut tool_calls = Vec::new();
    let mut reasoning = String::new();
    for block in &resp.content {
        match block {
            CanonicalBlock::Text { text: t, .. } => text.push_str(t),
            CanonicalBlock::Thinking { thinking, .. } => reasoning.push_str(thinking),
            CanonicalBlock::ToolUse {
                id, name, input, ..
            } => {
                tool_calls.push(json!({
                    "id": id,
                    "type": "function",
                    "function": {
                        "name": name,
                        "arguments": input.to_string(),
                    }
                }));
            }
            _ => {}
        }
    }
    let mut message = Map::new();
    message.insert("role".to_owned(), json!("assistant"));
    message.insert(
        "content".to_owned(),
        if text.is_empty() && !tool_calls.is_empty() {
            Value::Null
        } else {
            json!(text)
        },
    );
    if !reasoning.is_empty() {
        message.insert("reasoning_content".to_owned(), json!(reasoning));
    }
    if !tool_calls.is_empty() {
        message.insert("tool_calls".to_owned(), Value::Array(tool_calls));
    }
    let finish_reason = match resp.stop_reason {
        Some(CanonicalStopReason::MaxTokens) => "length",
        Some(CanonicalStopReason::ToolUse) => "tool_calls",
        Some(CanonicalStopReason::ContentFilter) => "content_filter",
        _ => "stop",
    };
    json!({
        "id": resp.id,
        "object": "chat.completion",
        "created": chrono::Utc::now().timestamp(),
        "model": model_name,
        "choices": [{
            "index": 0,
            "message": Value::Object(message),
            "finish_reason": finish_reason,
        }],
        "usage": {
            "prompt_tokens": resp.usage.input_tokens,
            "completion_tokens": resp.usage.output_tokens,
            "total_tokens": resp.usage.input_tokens + resp.usage.output_tokens,
        }
    })
}

pub fn emit_anthropic_messages_response(resp: &CanonicalResponse, model_name: &str) -> Value {
    let mut content = Vec::new();
    for block in &resp.content {
        match block {
            CanonicalBlock::Text { text, .. } => {
                content.push(json!({"type": "text", "text": text}));
            }
            CanonicalBlock::Thinking {
                thinking,
                signature,
            } => {
                let mut m = Map::new();
                m.insert("type".to_owned(), json!("thinking"));
                m.insert("thinking".to_owned(), json!(thinking));
                if let Some(sig) = signature {
                    m.insert("signature".to_owned(), json!(sig));
                }
                content.push(Value::Object(m));
            }
            CanonicalBlock::ToolUse {
                id, name, input, ..
            } => {
                content.push(json!({
                    "type": "tool_use",
                    "id": id,
                    "name": name,
                    "input": input,
                }));
            }
            _ => {}
        }
    }
    let stop_reason = match resp.stop_reason {
        Some(CanonicalStopReason::MaxTokens) => "max_tokens",
        Some(CanonicalStopReason::StopSequence) => "stop_sequence",
        Some(CanonicalStopReason::ToolUse) => "tool_use",
        _ => "end_turn",
    };
    json!({
        "id": resp.id,
        "type": "message",
        "role": "assistant",
        "model": model_name,
        "content": content,
        "stop_reason": stop_reason,
        "stop_sequence": null,
        "usage": {
            "input_tokens": resp.usage.input_tokens,
            "output_tokens": resp.usage.output_tokens,
            "cache_read_input_tokens": resp.usage.cache_read_tokens,
            "cache_creation_input_tokens": resp.usage.cache_write_tokens,
        }
    })
}

pub fn parse_openai_usage(val: Option<&Value>) -> CanonicalUsage {
    let Some(u) = val else {
        return CanonicalUsage::default();
    };
    CanonicalUsage {
        input_tokens: u.get("prompt_tokens").and_then(Value::as_u64).unwrap_or(0),
        output_tokens: u.get("completion_tokens").and_then(Value::as_u64).unwrap_or(0),
        cache_read_tokens: u
            .get("prompt_tokens_details")
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_write_tokens: 0,
        reasoning_tokens: u
            .get("completion_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
    }
}

pub fn parse_anthropic_usage(val: Option<&Value>) -> CanonicalUsage {
    let Some(u) = val else {
        return CanonicalUsage::default();
    };
    CanonicalUsage {
        input_tokens: u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0),
        output_tokens: u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0),
        cache_read_tokens: u
            .get("cache_read_input_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_write_tokens: u
            .get("cache_creation_input_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0),
        reasoning_tokens: 0,
    }
}

/// Stateful cross-protocol SSE event translator.
pub struct SseTranslator {
    pub source: ProtocolKind, // upstream protocol
    pub target: ProtocolKind, // downstream client protocol
    pub response_model: String,
    started: bool,
    finished: bool,
    open_block_index: Option<usize>,
    next_block_index: usize,
    usage: CanonicalUsage,
}

impl SseTranslator {
    pub fn new(source: ProtocolKind, target: ProtocolKind, response_model: String) -> Self {
        Self {
            source,
            target,
            response_model,
            started: false,
            finished: false,
            open_block_index: None,
            next_block_index: 0,
            usage: CanonicalUsage::default(),
        }
    }

    pub fn usage(&self) -> &CanonicalUsage {
        &self.usage
    }

    /// Translate one SSE `data:` JSON payload into zero or more target SSE frames.
    pub fn translate_data(&mut self, data: &str) -> Vec<String> {
        if data == "[DONE]" {
            return self.finish();
        }
        let Ok(val) = serde_json::from_str::<Value>(data) else {
            return Vec::new();
        };
        let events = match self.source {
            ProtocolKind::OpenAiChat => self.parse_openai_chunk(&val),
            ProtocolKind::OpenAiResponses => self.parse_openai_responses_event(&val),
            ProtocolKind::AnthropicMessages => self.parse_anthropic_event(&val),
            ProtocolKind::Gemini => self.parse_gemini_sse_chunk(&val),
        };
        let mut frames = Vec::new();
        for ev in events {
            match self.target {
                ProtocolKind::AnthropicMessages => frames.extend(self.emit_anthropic_sse(ev)),
                ProtocolKind::OpenAiChat => frames.extend(self.emit_openai_sse(ev)),
                ProtocolKind::OpenAiResponses => {
                    frames.extend(self.emit_openai_responses_sse(ev))
                }
                ProtocolKind::Gemini => frames.extend(self.emit_gemini_sse(ev)),
            }
        }
        frames
    }

    pub fn finish(&mut self) -> Vec<String> {
        if self.finished {
            return Vec::new();
        }
        self.finished = true;
        match self.target {
            ProtocolKind::OpenAiChat => vec!["data: [DONE]\n\n".to_owned()],
            ProtocolKind::OpenAiResponses => vec![format_sse(
                "response.completed",
                &json!({
                    "type": "response.completed",
                    "response": {
                        "status": "completed",
                        "model": self.response_model,
                        "usage": {
                            "input_tokens": self.usage.input_tokens,
                            "output_tokens": self.usage.output_tokens,
                            "total_tokens": self.usage.input_tokens + self.usage.output_tokens,
                        }
                    }
                }),
            )],
            ProtocolKind::Gemini => Vec::new(),
            ProtocolKind::AnthropicMessages => {
                let mut frames = Vec::new();
                if let Some(idx) = self.open_block_index.take() {
                    frames.push(format_sse(
                        "content_block_stop",
                        &json!({"type": "content_block_stop", "index": idx}),
                    ));
                }
                frames.push(format_sse(
                    "message_stop",
                    &json!({"type": "message_stop"}),
                ));
                frames
            }
        }
    }

    fn parse_openai_chunk(&mut self, val: &Value) -> Vec<CanonicalStreamEvent> {
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            out.push(CanonicalStreamEvent::MessageStart {
                id: val
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("msg_capy")
                    .to_owned(),
                model: self.response_model.clone(),
                input_tokens: 0,
            });
        }
        if let Some(u) = val.get("usage") {
            let parsed = parse_openai_usage(Some(u));
            self.usage = parsed.clone();
            out.push(CanonicalStreamEvent::Usage { usage: parsed });
        }
        if let Some(choice) = val
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        {
            if let Some(delta) = choice.get("delta") {
                if let Some(r) = delta.get("reasoning_content").and_then(Value::as_str) {
                    if !r.is_empty() {
                        out.push(CanonicalStreamEvent::ThinkingDelta {
                            thinking: r.to_owned(),
                        });
                    }
                }
                if let Some(t) = delta.get("content").and_then(Value::as_str) {
                    if !t.is_empty() {
                        out.push(CanonicalStreamEvent::TextDelta { text: t.to_owned() });
                    }
                }
                if let Some(tcs) = delta.get("tool_calls").and_then(Value::as_array) {
                    for tc in tcs {
                        let idx = tc.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                        if let Some(id) = tc.get("id").and_then(Value::as_str) {
                            let name = tc
                                .get("function")
                                .and_then(|f| f.get("name"))
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned();
                            out.push(CanonicalStreamEvent::ToolCallStart {
                                index: idx,
                                id: id.to_owned(),
                                name,
                            });
                        }
                        if let Some(args) = tc
                            .get("function")
                            .and_then(|f| f.get("arguments"))
                            .and_then(Value::as_str)
                        {
                            if !args.is_empty() {
                                out.push(CanonicalStreamEvent::ToolCallDelta {
                                    index: idx,
                                    arguments_delta: args.to_owned(),
                                });
                            }
                        }
                    }
                }
            }
            if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
                let stop = match reason {
                    "length" => CanonicalStopReason::MaxTokens,
                    "tool_calls" => CanonicalStopReason::ToolUse,
                    "content_filter" => CanonicalStopReason::ContentFilter,
                    _ => CanonicalStopReason::EndTurn,
                };
                out.push(CanonicalStreamEvent::MessageEnd {
                    stop_reason: stop,
                    usage: self.usage.clone(),
                });
            }
        }
        out
    }

    fn parse_anthropic_event(&mut self, val: &Value) -> Vec<CanonicalStreamEvent> {
        let mut out = Vec::new();
        match val.get("type").and_then(Value::as_str).unwrap_or("") {
            "message_start" => {
                self.started = true;
                let msg = val.get("message");
                let u = parse_anthropic_usage(msg.and_then(|m| m.get("usage")));
                self.usage.input_tokens = u.input_tokens;
                self.usage.cache_read_tokens = u.cache_read_tokens;
                self.usage.cache_write_tokens = u.cache_write_tokens;
                out.push(CanonicalStreamEvent::MessageStart {
                    id: msg
                        .and_then(|m| m.get("id"))
                        .and_then(Value::as_str)
                        .unwrap_or("msg_capy")
                        .to_owned(),
                    model: self.response_model.clone(),
                    input_tokens: u.input_tokens,
                });
            }
            "content_block_start" => {
                let idx = val.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                if let Some(cb) = val.get("content_block") {
                    if cb.get("type").and_then(Value::as_str) == Some("tool_use") {
                        out.push(CanonicalStreamEvent::ToolCallStart {
                            index: idx,
                            id: cb
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned(),
                            name: cb
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_owned(),
                        });
                    }
                }
            }
            "content_block_delta" => {
                let idx = val.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                if let Some(delta) = val.get("delta") {
                    match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                        "text_delta" => {
                            if let Some(t) = delta.get("text").and_then(Value::as_str) {
                                out.push(CanonicalStreamEvent::TextDelta { text: t.to_owned() });
                            }
                        }
                        "thinking_delta" => {
                            if let Some(t) = delta.get("thinking").and_then(Value::as_str) {
                                out.push(CanonicalStreamEvent::ThinkingDelta {
                                    thinking: t.to_owned(),
                                });
                            }
                        }
                        "input_json_delta" => {
                            if let Some(j) = delta.get("partial_json").and_then(Value::as_str) {
                                out.push(CanonicalStreamEvent::ToolCallDelta {
                                    index: idx,
                                    arguments_delta: j.to_owned(),
                                });
                            }
                        }
                        _ => {}
                    }
                }
            }
            "message_delta" => {
                if let Some(u) = val.get("usage") {
                    if let Some(out_tok) = u.get("output_tokens").and_then(Value::as_u64) {
                        self.usage.output_tokens = out_tok;
                    }
                }
                let stop = val
                    .get("delta")
                    .and_then(|d| d.get("stop_reason"))
                    .and_then(Value::as_str)
                    .map(|r| match r {
                        "max_tokens" => CanonicalStopReason::MaxTokens,
                        "tool_use" => CanonicalStopReason::ToolUse,
                        "stop_sequence" => CanonicalStopReason::StopSequence,
                        _ => CanonicalStopReason::EndTurn,
                    })
                    .unwrap_or(CanonicalStopReason::EndTurn);
                out.push(CanonicalStreamEvent::MessageEnd {
                    stop_reason: stop,
                    usage: self.usage.clone(),
                });
            }
            _ => {}
        }
        out
    }

    fn emit_anthropic_sse(&mut self, ev: CanonicalStreamEvent) -> Vec<String> {
        let mut frames = Vec::new();
        match ev {
            CanonicalStreamEvent::MessageStart {
                id,
                model,
                input_tokens,
            } => {
                frames.push(format_sse(
                    "message_start",
                    &json!({
                        "type": "message_start",
                        "message": {
                            "id": id,
                            "type": "message",
                            "role": "assistant",
                            "model": model,
                            "content": [],
                            "stop_reason": null,
                            "usage": {"input_tokens": input_tokens, "output_tokens": 0}
                        }
                    }),
                ));
            }
            CanonicalStreamEvent::TextDelta { text } => {
                let idx = if let Some(cur) = self.open_block_index {
                    cur
                } else {
                    let cur = self.next_block_index;
                    self.next_block_index += 1;
                    self.open_block_index = Some(cur);
                    frames.push(format_sse(
                        "content_block_start",
                        &json!({
                            "type": "content_block_start",
                            "index": cur,
                            "content_block": {"type": "text", "text": ""}
                        }),
                    ));
                    cur
                };
                frames.push(format_sse(
                    "content_block_delta",
                    &json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": {"type": "text_delta", "text": text}
                    }),
                ));
            }
            CanonicalStreamEvent::ToolCallStart { id, name, .. } => {
                if let Some(prev) = self.open_block_index.take() {
                    frames.push(format_sse(
                        "content_block_stop",
                        &json!({"type": "content_block_stop", "index": prev}),
                    ));
                }
                let cur = self.next_block_index;
                self.next_block_index += 1;
                self.open_block_index = Some(cur);
                frames.push(format_sse(
                    "content_block_start",
                    &json!({
                        "type": "content_block_start",
                        "index": cur,
                        "content_block": {"type": "tool_use", "id": id, "name": name, "input": {}}
                    }),
                ));
            }
            CanonicalStreamEvent::ToolCallDelta {
                arguments_delta, ..
            } => {
                let idx = self.open_block_index.unwrap_or(0);
                frames.push(format_sse(
                    "content_block_delta",
                    &json!({
                        "type": "content_block_delta",
                        "index": idx,
                        "delta": {"type": "input_json_delta", "partial_json": arguments_delta}
                    }),
                ));
            }
            CanonicalStreamEvent::MessageEnd { stop_reason, usage } => {
                if let Some(idx) = self.open_block_index.take() {
                    frames.push(format_sse(
                        "content_block_stop",
                        &json!({"type": "content_block_stop", "index": idx}),
                    ));
                }
                let sr = match stop_reason {
                    CanonicalStopReason::MaxTokens => "max_tokens",
                    CanonicalStopReason::ToolUse => "tool_use",
                    CanonicalStopReason::StopSequence => "stop_sequence",
                    _ => "end_turn",
                };
                frames.push(format_sse(
                    "message_delta",
                    &json!({
                        "type": "message_delta",
                        "delta": {"stop_reason": sr, "stop_sequence": null},
                        "usage": {"output_tokens": usage.output_tokens}
                    }),
                ));
            }
            _ => {}
        }
        frames
    }

    fn emit_openai_sse(&mut self, ev: CanonicalStreamEvent) -> Vec<String> {
        let model = &self.response_model;
        match ev {
            CanonicalStreamEvent::MessageStart { id, .. } => vec![format_data(&json!({
                "id": id,
                "object": "chat.completion.chunk",
                "model": model,
                "choices": [{"index": 0, "delta": {"role": "assistant"}, "finish_reason": null}]
            }))],
            CanonicalStreamEvent::TextDelta { text } => vec![format_data(&json!({
                "object": "chat.completion.chunk",
                "model": model,
                "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
            }))],
            CanonicalStreamEvent::ThinkingDelta { thinking } => vec![format_data(&json!({
                "object": "chat.completion.chunk",
                "model": model,
                "choices": [{"index": 0, "delta": {"reasoning_content": thinking}, "finish_reason": null}]
            }))],
            CanonicalStreamEvent::ToolCallStart { index, id, name } => {
                vec![format_data(&json!({
                    "object": "chat.completion.chunk",
                    "model": model,
                    "choices": [{
                        "index": 0,
                        "delta": {
                            "tool_calls": [{
                                "index": index,
                                "id": id,
                                "type": "function",
                                "function": {"name": name, "arguments": ""}
                            }]
                        },
                        "finish_reason": null
                    }]
                }))]
            }
            CanonicalStreamEvent::ToolCallDelta {
                index,
                arguments_delta,
            } => vec![format_data(&json!({
                "object": "chat.completion.chunk",
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": {
                        "tool_calls": [{
                            "index": index,
                            "function": {"arguments": arguments_delta}
                        }]
                    },
                    "finish_reason": null
                }]
            }))],
            CanonicalStreamEvent::MessageEnd { stop_reason, usage } => {
                let fr = match stop_reason {
                    CanonicalStopReason::MaxTokens => "length",
                    CanonicalStopReason::ToolUse => "tool_calls",
                    CanonicalStopReason::ContentFilter => "content_filter",
                    _ => "stop",
                };
                vec![format_data(&json!({
                    "object": "chat.completion.chunk",
                    "model": model,
                    "choices": [{"index": 0, "delta": {}, "finish_reason": fr}],
                    "usage": {
                        "prompt_tokens": usage.input_tokens,
                        "completion_tokens": usage.output_tokens,
                        "total_tokens": usage.input_tokens + usage.output_tokens
                    }
                }))]
            }
            _ => Vec::new(),
        }
    }

    fn parse_openai_responses_event(&mut self, val: &Value) -> Vec<CanonicalStreamEvent> {
        let mut out = Vec::new();
        match val.get("type").and_then(Value::as_str).unwrap_or("") {
            "response.created" => {
                self.started = true;
                let id = val
                    .get("response")
                    .and_then(|r| r.get("id"))
                    .and_then(Value::as_str)
                    .unwrap_or("resp_capy")
                    .to_owned();
                out.push(CanonicalStreamEvent::MessageStart {
                    id,
                    model: self.response_model.clone(),
                    input_tokens: 0,
                });
            }
            "response.output_text.delta" => {
                if !self.started {
                    self.started = true;
                    out.push(CanonicalStreamEvent::MessageStart {
                        id: "resp_capy".to_owned(),
                        model: self.response_model.clone(),
                        input_tokens: 0,
                    });
                }
                if let Some(delta) = val.get("delta").and_then(Value::as_str) {
                    if !delta.is_empty() {
                        out.push(CanonicalStreamEvent::TextDelta {
                            text: delta.to_owned(),
                        });
                    }
                }
            }
            "response.reasoning_text.delta" | "response.reasoning_summary_text.delta" => {
                if let Some(delta) = val.get("delta").and_then(Value::as_str) {
                    if !delta.is_empty() {
                        out.push(CanonicalStreamEvent::ThinkingDelta {
                            thinking: delta.to_owned(),
                        });
                    }
                }
            }
            "response.completed" => {
                if let Some(u) = val.get("response").and_then(|r| r.get("usage")) {
                    self.usage = CanonicalUsage {
                        input_tokens: u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0),
                        output_tokens: u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0),
                        cache_read_tokens: u
                            .get("input_tokens_details")
                            .and_then(|d| d.get("cached_tokens"))
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                        cache_write_tokens: 0,
                        reasoning_tokens: u
                            .get("output_tokens_details")
                            .and_then(|d| d.get("reasoning_tokens"))
                            .and_then(Value::as_u64)
                            .unwrap_or(0),
                    };
                }
                out.push(CanonicalStreamEvent::MessageEnd {
                    stop_reason: CanonicalStopReason::EndTurn,
                    usage: self.usage.clone(),
                });
            }
            _ => {}
        }
        out
    }

    fn parse_gemini_sse_chunk(&mut self, val: &Value) -> Vec<CanonicalStreamEvent> {
        let mut out = Vec::new();
        if !self.started {
            self.started = true;
            out.push(CanonicalStreamEvent::MessageStart {
                id: "gem_capy".to_owned(),
                model: self.response_model.clone(),
                input_tokens: 0,
            });
        }
        if let Some(um) = val.get("usageMetadata") {
            self.usage = CanonicalUsage {
                input_tokens: um.get("promptTokenCount").and_then(Value::as_u64).unwrap_or(0),
                output_tokens: um
                    .get("candidatesTokenCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                cache_read_tokens: um
                    .get("cachedContentTokenCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
                cache_write_tokens: 0,
                reasoning_tokens: um
                    .get("thoughtsTokenCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0),
            };
        }
        if let Some(cand) = val
            .get("candidates")
            .and_then(Value::as_array)
            .and_then(|a| a.first())
        {
            if let Some(parts) = cand
                .get("content")
                .and_then(|c| c.get("parts"))
                .and_then(Value::as_array)
            {
                for p in parts {
                    if p.get("thought").and_then(Value::as_bool) == Some(true) {
                        if let Some(t) = p.get("text").and_then(Value::as_str) {
                            if !t.is_empty() {
                                out.push(CanonicalStreamEvent::ThinkingDelta {
                                    thinking: t.to_owned(),
                                });
                            }
                        }
                    } else if let Some(t) = p.get("text").and_then(Value::as_str) {
                        if !t.is_empty() {
                            out.push(CanonicalStreamEvent::TextDelta { text: t.to_owned() });
                        }
                    }
                }
            }
            if let Some(reason) = cand.get("finishReason").and_then(Value::as_str) {
                let stop = if reason == "MAX_TOKENS" {
                    CanonicalStopReason::MaxTokens
                } else {
                    CanonicalStopReason::EndTurn
                };
                out.push(CanonicalStreamEvent::MessageEnd {
                    stop_reason: stop,
                    usage: self.usage.clone(),
                });
            }
        }
        out
    }

    fn emit_openai_responses_sse(&mut self, ev: CanonicalStreamEvent) -> Vec<String> {
        match ev {
            CanonicalStreamEvent::MessageStart { id, model, .. } => vec![format_sse(
                "response.created",
                &json!({
                    "type": "response.created",
                    "response": {"id": id, "object": "response", "model": model, "status": "in_progress"}
                }),
            )],
            CanonicalStreamEvent::TextDelta { text } => vec![format_sse(
                "response.output_text.delta",
                &json!({
                    "type": "response.output_text.delta",
                    "output_index": 0,
                    "content_index": 0,
                    "delta": text,
                }),
            )],
            CanonicalStreamEvent::ThinkingDelta { thinking } => vec![format_sse(
                "response.reasoning_summary_text.delta",
                &json!({
                    "type": "response.reasoning_summary_text.delta",
                    "delta": thinking,
                }),
            )],
            CanonicalStreamEvent::MessageEnd { usage, .. } => {
                self.finished = true;
                vec![format_sse(
                    "response.completed",
                    &json!({
                        "type": "response.completed",
                        "response": {
                            "status": "completed",
                            "model": self.response_model,
                            "usage": {
                                "input_tokens": usage.input_tokens,
                                "output_tokens": usage.output_tokens,
                                "total_tokens": usage.input_tokens + usage.output_tokens,
                            }
                        }
                    }),
                )]
            }
            _ => Vec::new(),
        }
    }

    fn emit_gemini_sse(&mut self, ev: CanonicalStreamEvent) -> Vec<String> {
        match ev {
            CanonicalStreamEvent::TextDelta { text } => vec![format_data(&json!({
                "candidates": [{
                    "content": {"role": "model", "parts": [{"text": text}]},
                    "index": 0,
                }]
            }))],
            CanonicalStreamEvent::ThinkingDelta { thinking } => vec![format_data(&json!({
                "candidates": [{
                    "content": {"role": "model", "parts": [{"thought": true, "text": thinking}]},
                    "index": 0,
                }]
            }))],
            CanonicalStreamEvent::MessageEnd { stop_reason, usage } => {
                let finish = match stop_reason {
                    CanonicalStopReason::MaxTokens => "MAX_TOKENS",
                    _ => "STOP",
                };
                vec![format_data(&json!({
                    "candidates": [{
                        "content": {"role": "model", "parts": []},
                        "finishReason": finish,
                        "index": 0,
                    }],
                    "usageMetadata": {
                        "promptTokenCount": usage.input_tokens,
                        "candidatesTokenCount": usage.output_tokens,
                        "cachedContentTokenCount": usage.cache_read_tokens,
                        "thoughtsTokenCount": usage.reasoning_tokens,
                        "totalTokenCount": usage.input_tokens + usage.output_tokens,
                    }
                }))]
            }
            _ => Vec::new(),
        }
    }
}

fn format_sse(event: &str, payload: &Value) -> String {
    format!("event: {event}\ndata: {}\n\n", payload)
}

fn format_data(payload: &Value) -> String {
    format!("data: {}\n\n", payload)
}

/// Inspect a raw SSE `data:` line to opportunistically extract usage without mutating bytes.
pub fn sniff_sse_usage(protocol: ProtocolKind, data: &str, acc: &mut CanonicalUsage) {
    if data == "[DONE]" {
        return;
    }
    let Ok(val) = serde_json::from_str::<Value>(data) else {
        return;
    };
    match protocol {
        ProtocolKind::OpenAiChat => {
            if let Some(u) = val.get("usage") {
                let parsed = parse_openai_usage(Some(u));
                if parsed.input_tokens > 0 || parsed.output_tokens > 0 {
                    *acc = parsed;
                }
            }
        }
        ProtocolKind::AnthropicMessages => match val.get("type").and_then(Value::as_str) {
            Some("message_start") => {
                let u = parse_anthropic_usage(val.get("message").and_then(|m| m.get("usage")));
                if u.input_tokens > 0 {
                    acc.input_tokens = u.input_tokens;
                }
                acc.cache_read_tokens = u.cache_read_tokens;
                acc.cache_write_tokens = u.cache_write_tokens;
            }
            Some("message_delta") => {
                if let Some(out) = val
                    .get("usage")
                    .and_then(|u| u.get("output_tokens"))
                    .and_then(Value::as_u64)
                {
                    acc.output_tokens = out;
                }
            }
            _ => {}
        },
        ProtocolKind::OpenAiResponses => {
            if let Some(u) = val.get("response").and_then(|r| r.get("usage")) {
                acc.input_tokens = u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
                acc.output_tokens = u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
                acc.cache_read_tokens = u
                    .get("input_tokens_details")
                    .and_then(|d| d.get("cached_tokens"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                acc.reasoning_tokens = u
                    .get("output_tokens_details")
                    .and_then(|d| d.get("reasoning_tokens"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
            }
        }
        ProtocolKind::Gemini => {
            if let Some(um) = val.get("usageMetadata") {
                acc.input_tokens = um.get("promptTokenCount").and_then(Value::as_u64).unwrap_or(0);
                acc.output_tokens = um
                    .get("candidatesTokenCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                acc.cache_read_tokens = um
                    .get("cachedContentTokenCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                acc.reasoning_tokens = um
                    .get("thoughtsTokenCount")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
            }
        }
    }
}

/// Replace top-level `"model"` (and optionally keep everything else byte-faithful) in JSON object.
pub fn rewrite_json_model_field(raw: &bytes::Bytes, target_model: &str) -> bytes::Bytes {
    if let Ok(mut val) = serde_json::from_slice::<Value>(raw) {
        if let Some(obj) = val.as_object_mut() {
            if obj.get("model").and_then(Value::as_str) == Some(target_model) {
                return raw.clone();
            }
            obj.insert("model".to_owned(), Value::String(target_model.to_owned()));
            if let Ok(encoded) = serde_json::to_vec(&val) {
                return bytes::Bytes::from(encoded);
            }
        }
    }
    raw.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_translator_supports_responses_and_gemini_roundtrips() {
        // OpenAI Responses -> OpenAI Chat SSE
        let mut r2c = SseTranslator::new(
            ProtocolKind::OpenAiResponses,
            ProtocolKind::OpenAiChat,
            "gpt-m".to_owned(),
        );
        let f1 = r2c.translate_data(r#"{"type":"response.output_text.delta","delta":"hello "}"#);
        assert!(f1.iter().any(|s| s.contains("\"content\":\"hello \"")));
        let f2 = r2c.translate_data(
            r#"{"type":"response.completed","response":{"usage":{"input_tokens":7,"output_tokens":3}}}"#,
        );
        assert!(f2.iter().any(|s| s.contains("\"finish_reason\":\"stop\"")));
        let end = r2c.finish();
        assert_eq!(end, vec!["data: [DONE]\n\n"]);
        assert_eq!(r2c.usage().input_tokens, 7);
        assert_eq!(r2c.usage().output_tokens, 3);

        // Gemini -> OpenAI Responses SSE
        let mut g2r = SseTranslator::new(
            ProtocolKind::Gemini,
            ProtocolKind::OpenAiResponses,
            "gemini-2.5-flash".to_owned(),
        );
        let gf = g2r.translate_data(
            r#"{"candidates":[{"content":{"parts":[{"text":"hi gemini"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":12,"candidatesTokenCount":4}}"#,
        );
        assert!(gf.iter().any(|s| s.contains("response.output_text.delta")));
        assert!(gf.iter().any(|s| s.contains("hi gemini")));
        assert!(gf.iter().any(|s| s.contains("response.completed")));
        assert_eq!(g2r.usage().input_tokens, 12);
        assert_eq!(g2r.usage().output_tokens, 4);

        // OpenAI Chat -> Gemini SSE
        let mut c2g = SseTranslator::new(
            ProtocolKind::OpenAiChat,
            ProtocolKind::Gemini,
            "gemini-2.5-flash".to_owned(),
        );
        let cf = c2g.translate_data(
            r#"{"id":"c1","choices":[{"delta":{"content":"gem"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2}}"#,
        );
        assert!(cf.iter().any(|s| s.contains("\"text\":\"gem\"")));
        assert!(cf.iter().any(|s| s.contains("\"finishReason\":\"STOP\"")));
    }
}
