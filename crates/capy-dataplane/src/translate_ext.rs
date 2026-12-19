//! Phase 2 Canonical IR parsers & emitters for OpenAI Responses and Gemini protocols.

use capy_core::{
    CanonicalBlock, CanonicalMessage, CanonicalRequest, CanonicalResponse, CanonicalRole,
    CanonicalStopReason, CanonicalThinking, CanonicalTool, CanonicalUsage, CapyResult,
    ProtocolKind,
};
use serde_json::{json, Map, Value};

// ============================================================
// OpenAI Responses API (/v1/responses)
// ============================================================

pub fn parse_openai_responses_request(body: &Value) -> CapyResult<CanonicalRequest> {
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    let mut system = Vec::new();
    if let Some(inst) = body.get("instructions").and_then(Value::as_str) {
        if !inst.is_empty() {
            system.push(CanonicalBlock::Text {
                text: inst.to_owned(),
                cache_control: None,
            });
        }
    }

    let mut messages = Vec::new();
    match body.get("input") {
        Some(Value::String(s)) => {
            messages.push(CanonicalMessage {
                role: CanonicalRole::User,
                content: vec![CanonicalBlock::Text {
                    text: s.clone(),
                    cache_control: None,
                }],
                name: None,
            });
        }
        Some(Value::Array(items)) => {
            for item in items {
                let itype = item.get("type").and_then(Value::as_str).unwrap_or("message");
                match itype {
                    "function_call" => {
                        let input = item
                            .get("arguments")
                            .and_then(Value::as_str)
                            .and_then(|s| serde_json::from_str(s).ok())
                            .unwrap_or_else(|| json!({}));
                        messages.push(CanonicalMessage {
                            role: CanonicalRole::Assistant,
                            content: vec![CanonicalBlock::ToolUse {
                                id: item.get("call_id").and_then(Value::as_str).unwrap_or("").to_owned(),
                                name: item.get("name").and_then(Value::as_str).unwrap_or("").to_owned(),
                                input,
                                cache_control: None,
                            }],
                            name: None,
                        });
                    }
                    "function_call_output" => {
                        messages.push(CanonicalMessage {
                            role: CanonicalRole::Tool,
                            content: vec![CanonicalBlock::ToolResult {
                                tool_use_id: item.get("call_id").and_then(Value::as_str).unwrap_or("").to_owned(),
                                content: item.get("output").and_then(Value::as_str).unwrap_or("").to_owned(),
                                is_error: false,
                                cache_control: None,
                            }],
                            name: None,
                        });
                    }
                    _ => {
                        let role = match item.get("role").and_then(Value::as_str).unwrap_or("user") {
                            "system" | "developer" => CanonicalRole::System,
                            "assistant" => CanonicalRole::Assistant,
                            _ => CanonicalRole::User,
                        };
                        let mut blocks = Vec::new();
                        match item.get("content") {
                            Some(Value::String(t)) => blocks.push(CanonicalBlock::Text {
                                text: t.clone(),
                                cache_control: None,
                            }),
                            Some(Value::Array(parts)) => {
                                for p in parts {
                                    match p.get("type").and_then(Value::as_str).unwrap_or("input_text") {
                                        "input_text" | "output_text" | "text" => {
                                            if let Some(t) = p.get("text").and_then(Value::as_str) {
                                                blocks.push(CanonicalBlock::Text {
                                                    text: t.to_owned(),
                                                    cache_control: None,
                                                });
                                            }
                                        }
                                        "input_image" => {
                                            let url = p.get("image_url").and_then(Value::as_str).unwrap_or("");
                                            blocks.push(CanonicalBlock::Image {
                                                media_type: "image/png".to_owned(),
                                                data_or_url: url.to_owned(),
                                                is_url: !url.starts_with("data:"),
                                                cache_control: None,
                                            });
                                        }
                                        "input_file" => {
                                            blocks.push(CanonicalBlock::Document {
                                                media_type: "application/pdf".to_owned(),
                                                data_or_url: p.to_string(),
                                                is_url: false,
                                            });
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            _ => {}
                        }
                        if role == CanonicalRole::System {
                            system.extend(blocks);
                        } else if !blocks.is_empty() {
                            messages.push(CanonicalMessage {
                                role,
                                content: blocks,
                                name: None,
                            });
                        }
                    }
                }
            }
        }
        _ => {}
    }

    let mut tools = Vec::new();
    if let Some(arr) = body.get("tools").and_then(Value::as_array) {
        for t in arr {
            let ttype = t.get("type").and_then(Value::as_str).unwrap_or("function");
            if ttype == "function" {
                tools.push(CanonicalTool {
                    name: t.get("name").and_then(Value::as_str).unwrap_or("tool").to_owned(),
                    description: t.get("description").and_then(Value::as_str).map(ToOwned::to_owned),
                    input_schema: t.get("parameters").cloned().unwrap_or_else(|| json!({"type":"object"})),
                    builtin_type: None,
                    may_have_side_effects: true,
                    cache_control: None,
                });
            } else {
                tools.push(CanonicalTool {
                    name: t.get("name").and_then(Value::as_str).unwrap_or(ttype).to_owned(),
                    description: None,
                    input_schema: json!({}),
                    builtin_type: Some(ttype.to_owned()),
                    may_have_side_effects: true,
                    cache_control: None,
                });
            }
        }
    }

    let thinking = body.get("reasoning").and_then(|r| {
        Some(CanonicalThinking {
            enabled: true,
            budget_tokens: None,
            effort: r.get("effort").and_then(Value::as_str).map(ToOwned::to_owned),
        })
    });

    let mut req = CanonicalRequest {
        model,
        source_protocol: ProtocolKind::OpenAiResponses,
        system,
        messages,
        tools,
        tool_choice: None,
        temperature: body.get("temperature").and_then(Value::as_f64),
        top_p: body.get("top_p").and_then(Value::as_f64),
        max_tokens: body
            .get("max_output_tokens")
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        stop: vec![],
        stream: body.get("stream").and_then(Value::as_bool).unwrap_or(false),
        thinking,
        response_format: body.get("text").and_then(|t| t.get("format")).cloned(),
        previous_response_id: body
            .get("previous_response_id")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        required_capabilities: Default::default(),
        has_side_effect_tools: false,
        raw_extensions: Default::default(),
    };
    req.compute_requirements();
    Ok(req)
}

pub fn emit_openai_responses_request(req: &CanonicalRequest, upstream_model: &str) -> Value {
    let mut input = Vec::new();
    for msg in &req.messages {
        let role = match msg.role {
            CanonicalRole::Assistant => "assistant",
            _ => "user",
        };
        let mut parts = Vec::new();
        for b in &msg.content {
            match b {
                CanonicalBlock::Text { text, .. } => {
                    let t = if role == "assistant" { "output_text" } else { "input_text" };
                    parts.push(json!({"type": t, "text": text}));
                }
                CanonicalBlock::Image { data_or_url, is_url, media_type, .. } => {
                    let url = if *is_url {
                        data_or_url.clone()
                    } else {
                        format!("data:{media_type};base64,{data_or_url}")
                    };
                    parts.push(json!({"type": "input_image", "image_url": url}));
                }
                CanonicalBlock::ToolUse { id, name, input: args, .. } => {
                    input.push(json!({
                        "type": "function_call",
                        "call_id": id,
                        "name": name,
                        "arguments": args.to_string(),
                    }));
                }
                CanonicalBlock::ToolResult { tool_use_id, content, .. } => {
                    input.push(json!({
                        "type": "function_call_output",
                        "call_id": tool_use_id,
                        "output": content,
                    }));
                }
                _ => {}
            }
        }
        if !parts.is_empty() {
            input.push(json!({"role": role, "content": parts}));
        }
    }

    let mut out = Map::new();
    out.insert("model".to_owned(), json!(upstream_model));
    out.insert("input".to_owned(), Value::Array(input));
    out.insert("stream".to_owned(), json!(req.stream));
    if !req.system.is_empty() {
        let inst = req
            .system
            .iter()
            .filter_map(|b| match b {
                CanonicalBlock::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        if !inst.is_empty() {
            out.insert("instructions".to_owned(), json!(inst));
        }
    }
    if let Some(mt) = req.max_tokens {
        out.insert("max_output_tokens".to_owned(), json!(mt));
    }
    if let Some(t) = req.temperature {
        out.insert("temperature".to_owned(), json!(t));
    }
    if let Some(prev) = &req.previous_response_id {
        out.insert("previous_response_id".to_owned(), json!(prev));
    }
    if !req.tools.is_empty() {
        let tools: Vec<Value> = req
            .tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.input_schema,
                })
            })
            .collect();
        out.insert("tools".to_owned(), Value::Array(tools));
    }
    Value::Object(out)
}

pub fn parse_openai_responses_response(body: &Value) -> CapyResult<CanonicalResponse> {
    let id = body
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("resp_capy")
        .to_owned();
    let model = body
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let mut content = Vec::new();
    let mut saw_tool = false;
    if let Some(outputs) = body.get("output").and_then(Value::as_array) {
        for item in outputs {
            match item.get("type").and_then(Value::as_str).unwrap_or("") {
                "message" => {
                    if let Some(parts) = item.get("content").and_then(Value::as_array) {
                        for p in parts {
                            if let Some(t) = p.get("text").and_then(Value::as_str) {
                                content.push(CanonicalBlock::Text {
                                    text: t.to_owned(),
                                    cache_control: None,
                                });
                            }
                        }
                    }
                }
                "function_call" => {
                    saw_tool = true;
                    let input = item
                        .get("arguments")
                        .and_then(Value::as_str)
                        .and_then(|s| serde_json::from_str(s).ok())
                        .unwrap_or_else(|| json!({}));
                    content.push(CanonicalBlock::ToolUse {
                        id: item.get("call_id").and_then(Value::as_str).unwrap_or("").to_owned(),
                        name: item.get("name").and_then(Value::as_str).unwrap_or("").to_owned(),
                        input,
                        cache_control: None,
                    });
                }
                _ => {}
            }
        }
    }
    let u = body.get("usage");
    let usage = CanonicalUsage {
        input_tokens: u.and_then(|v| v.get("input_tokens")).and_then(Value::as_u64).unwrap_or(0),
        output_tokens: u.and_then(|v| v.get("output_tokens")).and_then(Value::as_u64).unwrap_or(0),
        cache_read_tokens: u
            .and_then(|v| v.get("input_tokens_details"))
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
        cache_write_tokens: 0,
        reasoning_tokens: u
            .and_then(|v| v.get("output_tokens_details"))
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(Value::as_u64)
            .unwrap_or(0),
    };
    Ok(CanonicalResponse {
        id,
        model,
        content,
        stop_reason: Some(if saw_tool {
            CanonicalStopReason::ToolUse
        } else {
            CanonicalStopReason::EndTurn
        }),
        usage,
    })
}

pub fn emit_openai_responses_response(resp: &CanonicalResponse, model_name: &str) -> Value {
    let mut output = Vec::new();
    let mut text_parts = Vec::new();
    for b in &resp.content {
        match b {
            CanonicalBlock::Text { text, .. } => {
                text_parts.push(json!({"type": "output_text", "text": text, "annotations": []}));
            }
            CanonicalBlock::ToolUse { id, name, input, .. } => {
                output.push(json!({
                    "type": "function_call",
                    "call_id": id,
                    "name": name,
                    "arguments": input.to_string(),
                }));
            }
            _ => {}
        }
    }
    if !text_parts.is_empty() {
        output.insert(
            0,
            json!({
                "type": "message",
                "role": "assistant",
                "status": "completed",
                "content": text_parts,
            }),
        );
    }
    json!({
        "id": resp.id,
        "object": "response",
        "model": model_name,
        "status": "completed",
        "output": output,
        "usage": {
            "input_tokens": resp.usage.input_tokens,
            "output_tokens": resp.usage.output_tokens,
            "total_tokens": resp.usage.input_tokens + resp.usage.output_tokens,
        }
    })
}

// ============================================================
// Gemini generateContent / streamGenerateContent
// ============================================================

pub fn parse_gemini_request(model: &str, stream: bool, body: &Value) -> CapyResult<CanonicalRequest> {
    let mut system = Vec::new();
    if let Some(parts) = body
        .get("systemInstruction")
        .and_then(|s| s.get("parts"))
        .and_then(Value::as_array)
    {
        for p in parts {
            if let Some(t) = p.get("text").and_then(Value::as_str) {
                system.push(CanonicalBlock::Text {
                    text: t.to_owned(),
                    cache_control: None,
                });
            }
        }
    }

    let mut messages = Vec::new();
    let mut raw_extensions = std::collections::BTreeMap::new();
    if let Some(contents) = body.get("contents").and_then(Value::as_array) {
        for c in contents {
            let role = match c.get("role").and_then(Value::as_str).unwrap_or("user") {
                "model" => CanonicalRole::Assistant,
                _ => CanonicalRole::User,
            };
            let mut blocks = Vec::new();
            if let Some(parts) = c.get("parts").and_then(Value::as_array) {
                for p in parts {
                    if let Some(sig) = p.get("thoughtSignature") {
                        raw_extensions.insert("thoughtSignature".to_owned(), sig.clone());
                    }
                    if p.get("thought").and_then(Value::as_bool) == Some(true) {
                        blocks.push(CanonicalBlock::Thinking {
                            thinking: p.get("text").and_then(Value::as_str).unwrap_or("").to_owned(),
                            signature: p.get("thoughtSignature").and_then(Value::as_str).map(ToOwned::to_owned),
                        });
                    } else if let Some(t) = p.get("text").and_then(Value::as_str) {
                        blocks.push(CanonicalBlock::Text {
                            text: t.to_owned(),
                            cache_control: None,
                        });
                    } else if let Some(inline) = p.get("inlineData") {
                        let mime = inline.get("mimeType").and_then(Value::as_str).unwrap_or("image/png");
                        let data = inline.get("data").and_then(Value::as_str).unwrap_or("");
                        if mime == "application/pdf" {
                            blocks.push(CanonicalBlock::Document {
                                media_type: mime.to_owned(),
                                data_or_url: data.to_owned(),
                                is_url: false,
                            });
                        } else if mime.starts_with("audio/") || mime.starts_with("video/") {
                            blocks.push(CanonicalBlock::AudioVideo {
                                media_type: mime.to_owned(),
                                data_or_url: data.to_owned(),
                            });
                        } else {
                            blocks.push(CanonicalBlock::Image {
                                media_type: mime.to_owned(),
                                data_or_url: data.to_owned(),
                                is_url: false,
                                cache_control: None,
                            });
                        }
                    } else if let Some(fc) = p.get("functionCall") {
                        blocks.push(CanonicalBlock::ToolUse {
                            id: fc.get("id").and_then(Value::as_str).unwrap_or("").to_owned(),
                            name: fc.get("name").and_then(Value::as_str).unwrap_or("").to_owned(),
                            input: fc.get("args").cloned().unwrap_or_else(|| json!({})),
                            cache_control: None,
                        });
                    } else if let Some(fr) = p.get("functionResponse") {
                        blocks.push(CanonicalBlock::ToolResult {
                            tool_use_id: fr.get("id").or_else(|| fr.get("name")).and_then(Value::as_str).unwrap_or("").to_owned(),
                            content: fr.get("response").map(|v| v.to_string()).unwrap_or_default(),
                            is_error: false,
                            cache_control: None,
                        });
                    }
                }
            }
            if !blocks.is_empty() {
                messages.push(CanonicalMessage {
                    role,
                    content: blocks,
                    name: None,
                });
            }
        }
    }

    let mut tools = Vec::new();
    if let Some(arr) = body.get("tools").and_then(Value::as_array) {
        for t in arr {
            if let Some(decls) = t.get("functionDeclarations").and_then(Value::as_array) {
                for d in decls {
                    tools.push(CanonicalTool {
                        name: d.get("name").and_then(Value::as_str).unwrap_or("tool").to_owned(),
                        description: d.get("description").and_then(Value::as_str).map(ToOwned::to_owned),
                        input_schema: d.get("parameters").cloned().unwrap_or_else(|| json!({"type":"object"})),
                        builtin_type: None,
                        may_have_side_effects: true,
                        cache_control: None,
                    });
                }
            }
        }
    }

    let gc = body.get("generationConfig");
    let thinking = gc.and_then(|g| g.get("thinkingConfig")).map(|tc| CanonicalThinking {
        enabled: true,
        budget_tokens: tc.get("thinkingBudget").and_then(Value::as_u64).map(|v| v as u32),
        effort: None,
    });
    let response_format = gc.and_then(|g| g.get("responseSchema").or_else(|| g.get("responseMimeType"))).cloned();

    let mut req = CanonicalRequest {
        model: model.to_owned(),
        source_protocol: ProtocolKind::Gemini,
        system,
        messages,
        tools,
        tool_choice: None,
        temperature: gc.and_then(|g| g.get("temperature")).and_then(Value::as_f64),
        top_p: gc.and_then(|g| g.get("topP")).and_then(Value::as_f64),
        max_tokens: gc
            .and_then(|g| g.get("maxOutputTokens"))
            .and_then(Value::as_u64)
            .map(|v| v as u32),
        stop: gc
            .and_then(|g| g.get("stopSequences"))
            .and_then(Value::as_array)
            .map(|a| a.iter().filter_map(Value::as_str).map(ToOwned::to_owned).collect())
            .unwrap_or_default(),
        stream,
        thinking,
        response_format,
        previous_response_id: None,
        required_capabilities: Default::default(),
        has_side_effect_tools: false,
        raw_extensions,
    };
    req.compute_requirements();
    Ok(req)
}

pub fn emit_gemini_request(req: &CanonicalRequest) -> Value {
    let mut out = Map::new();
    if !req.system.is_empty() {
        let parts: Vec<Value> = req
            .system
            .iter()
            .filter_map(|b| match b {
                CanonicalBlock::Text { text, .. } => Some(json!({"text": text})),
                _ => None,
            })
            .collect();
        if !parts.is_empty() {
            out.insert("systemInstruction".to_owned(), json!({"parts": parts}));
        }
    }
    let mut contents = Vec::new();
    for msg in &req.messages {
        let role = match msg.role {
            CanonicalRole::Assistant => "model",
            _ => "user",
        };
        let mut parts = Vec::new();
        for b in &msg.content {
            match b {
                CanonicalBlock::Text { text, .. } => parts.push(json!({"text": text})),
                CanonicalBlock::Image { media_type, data_or_url, is_url: false, .. } => {
                    parts.push(json!({"inlineData": {"mimeType": media_type, "data": data_or_url}}));
                }
                CanonicalBlock::ToolUse { name, input, .. } => {
                    parts.push(json!({"functionCall": {"name": name, "args": input}}));
                }
                CanonicalBlock::ToolResult { tool_use_id, content, .. } => {
                    parts.push(json!({
                        "functionResponse": {
                            "name": tool_use_id,
                            "response": {"content": content}
                        }
                    }));
                }
                _ => {}
            }
        }
        if !parts.is_empty() {
            contents.push(json!({"role": role, "parts": parts}));
        }
    }
    out.insert("contents".to_owned(), Value::Array(contents));

    let mut gc = Map::new();
    if let Some(t) = req.temperature {
        gc.insert("temperature".to_owned(), json!(t));
    }
    if let Some(tp) = req.top_p {
        gc.insert("topP".to_owned(), json!(tp));
    }
    if let Some(mt) = req.max_tokens {
        gc.insert("maxOutputTokens".to_owned(), json!(mt));
    }
    if !req.stop.is_empty() {
        gc.insert("stopSequences".to_owned(), json!(req.stop));
    }
    if !gc.is_empty() {
        out.insert("generationConfig".to_owned(), Value::Object(gc));
    }
    if !req.tools.is_empty() {
        let decls: Vec<Value> = req
            .tools
            .iter()
            .map(|t| {
                json!({
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.input_schema,
                })
            })
            .collect();
        out.insert("tools".to_owned(), json!([{"functionDeclarations": decls}]));
    }
    Value::Object(out)
}

pub fn parse_gemini_response(body: &Value, model_name: &str) -> CapyResult<CanonicalResponse> {
    let mut content = Vec::new();
    let mut stop_reason = Some(CanonicalStopReason::EndTurn);
    if let Some(cand) = body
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
                    content.push(CanonicalBlock::Thinking {
                        thinking: p.get("text").and_then(Value::as_str).unwrap_or("").to_owned(),
                        signature: p.get("thoughtSignature").and_then(Value::as_str).map(ToOwned::to_owned),
                    });
                } else if let Some(t) = p.get("text").and_then(Value::as_str) {
                    content.push(CanonicalBlock::Text {
                        text: t.to_owned(),
                        cache_control: None,
                    });
                } else if let Some(fc) = p.get("functionCall") {
                    stop_reason = Some(CanonicalStopReason::ToolUse);
                    content.push(CanonicalBlock::ToolUse {
                        id: fc.get("id").and_then(Value::as_str).unwrap_or("call_gem").to_owned(),
                        name: fc.get("name").and_then(Value::as_str).unwrap_or("").to_owned(),
                        input: fc.get("args").cloned().unwrap_or_else(|| json!({})),
                        cache_control: None,
                    });
                }
            }
        }
        if cand.get("finishReason").and_then(Value::as_str) == Some("MAX_TOKENS") {
            stop_reason = Some(CanonicalStopReason::MaxTokens);
        }
    }
    let um = body.get("usageMetadata");
    let usage = CanonicalUsage {
        input_tokens: um.and_then(|u| u.get("promptTokenCount")).and_then(Value::as_u64).unwrap_or(0),
        output_tokens: um.and_then(|u| u.get("candidatesTokenCount")).and_then(Value::as_u64).unwrap_or(0),
        cache_read_tokens: um.and_then(|u| u.get("cachedContentTokenCount")).and_then(Value::as_u64).unwrap_or(0),
        cache_write_tokens: 0,
        reasoning_tokens: um.and_then(|u| u.get("thoughtsTokenCount")).and_then(Value::as_u64).unwrap_or(0),
    };
    Ok(CanonicalResponse {
        id: format!("gemini_{}", uuid::Uuid::new_v4().simple()),
        model: model_name.to_owned(),
        content,
        stop_reason,
        usage,
    })
}

pub fn emit_gemini_response(resp: &CanonicalResponse) -> Value {
    let mut parts = Vec::new();
    for b in &resp.content {
        match b {
            CanonicalBlock::Text { text, .. } => parts.push(json!({"text": text})),
            CanonicalBlock::Thinking { thinking, signature } => {
                let mut m = Map::new();
                m.insert("thought".to_owned(), json!(true));
                m.insert("text".to_owned(), json!(thinking));
                if let Some(sig) = signature {
                    m.insert("thoughtSignature".to_owned(), json!(sig));
                }
                parts.push(Value::Object(m));
            }
            CanonicalBlock::ToolUse { id, name, input, .. } => {
                parts.push(json!({"functionCall": {"id": id, "name": name, "args": input}}));
            }
            _ => {}
        }
    }
    let finish = match resp.stop_reason {
        Some(CanonicalStopReason::MaxTokens) => "MAX_TOKENS",
        _ => "STOP",
    };
    json!({
        "candidates": [{
            "content": {"role": "model", "parts": parts},
            "finishReason": finish,
            "index": 0,
        }],
        "usageMetadata": {
            "promptTokenCount": resp.usage.input_tokens,
            "candidatesTokenCount": resp.usage.output_tokens,
            "cachedContentTokenCount": resp.usage.cache_read_tokens,
            "thoughtsTokenCount": resp.usage.reasoning_tokens,
            "totalTokenCount": resp.usage.input_tokens + resp.usage.output_tokens,
        }
    })
}
