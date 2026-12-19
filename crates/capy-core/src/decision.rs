//! System One Decision Gateway domain types & deterministic local evaluator (SPEC §2.1).

use crate::domain::ExecutionChannel;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DecisionIntent {
    SimpleQuery,
    CodeEdit,
    Architecture,
    MultiStepAgent,
    ToolAutomation,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionRequest {
    pub prompt: String,
    #[serde(default)]
    pub context: Option<String>,
    #[serde(default)]
    pub has_workspace_edits: bool,
    #[serde(default)]
    pub requires_persistent_session: bool,
    #[serde(default)]
    pub available_models: Vec<String>,
    #[serde(default)]
    pub available_agents: Vec<String>,
    #[serde(default)]
    pub preferred_channel: Option<ExecutionChannel>,
}

/// Typed System One decision judgment with normalized probabilities.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DecisionResponse {
    pub intent: DecisionIntent,
    pub intent_probabilities: BTreeMap<String, f64>,
    pub complexity_score: f64,
    pub recommended_channel: ExecutionChannel,
    pub recommended_target: String,
    pub confidence: f64,
    pub reasons: Vec<String>,
    pub decision_engine: String,
}

/// Deterministic, zero-latency System One classifier routing between Model Gateway and Agent Gateway.
pub fn evaluate_system_one(req: &DecisionRequest) -> DecisionResponse {
    let text = match &req.context {
        Some(ctx) if !ctx.is_empty() => format!("{}\n{}", req.prompt, ctx),
        _ => req.prompt.clone(),
    }
    .to_lowercase();

    let mut scores: BTreeMap<&'static str, f64> = BTreeMap::new();
    scores.insert("simple_query", 0.25);
    scores.insert("code_edit", 0.15);
    scores.insert("architecture", 0.10);
    scores.insert("multi_step_agent", 0.10);
    scores.insert("tool_automation", 0.10);

    let mut reasons = Vec::new();
    let mut complexity = 0.20f64;

    if text.len() > 600 {
        complexity += 0.20;
        reasons.push("extended_prompt_context".to_owned());
    } else if text.len() > 200 {
        complexity += 0.10;
    }

    let code_hits = count_keywords(&text, &["refactor", "bug", "fix", "edit", "implement", "compile", "test", "function", "rust", "typescript", "修改", "修复", "实现", "重构", "代码", "测试"]);
    if code_hits > 0 {
        *scores.get_mut("code_edit").unwrap() += 0.45 * (code_hits.min(3) as f64 / 1.5);
        complexity += 0.18;
        reasons.push("code_editing_signals".to_owned());
    }

    let arch_hits = count_keywords(&text, &["architecture", "design", "spec", "trade-off", "distributed", "security", "audit", "架构", "设计", "方案", "权衡", "安全审计"]);
    if arch_hits > 0 {
        *scores.get_mut("architecture").unwrap() += 0.55 * (arch_hits.min(3) as f64 / 1.5);
        complexity += 0.28;
        reasons.push("high_complexity_design_signals".to_owned());
    }

    let agent_hits = count_keywords(&text, &["repo", "workspace", "end-to-end", "multi-file", "terminal", "run tests", "pr", "commit", "agent", "仓库", "多文件", "端到端", "全量", "终端"]);
    if agent_hits > 0 || req.has_workspace_edits || req.requires_persistent_session {
        *scores.get_mut("multi_step_agent").unwrap() += 0.65;
        if req.has_workspace_edits {
            *scores.get_mut("multi_step_agent").unwrap() += 0.45;
            reasons.push("workspace_edits_required".to_owned());
        }
        if req.requires_persistent_session {
            *scores.get_mut("multi_step_agent").unwrap() += 0.50;
            reasons.push("persistent_session_required".to_owned());
        }
        complexity += 0.30;
    }

    let tool_hits = count_keywords(&text, &["browser", "click", "schedule", "cron", "deploy", "mcp", "pipeline", "浏览器", "部署", "定时", "自动化"]);
    if tool_hits > 0 {
        *scores.get_mut("tool_automation").unwrap() += 0.55;
        complexity += 0.20;
        reasons.push("tool_automation_signals".to_owned());
    }

    if code_hits == 0 && arch_hits == 0 && agent_hits == 0 && tool_hits == 0 && !req.has_workspace_edits && !req.requires_persistent_session {
        *scores.get_mut("simple_query").unwrap() += 0.65;
        reasons.push("lightweight_single_turn_query".to_owned());
    }

    // Soft-normalize scores into probabilities summing to 1.0.
    let total: f64 = scores.values().sum();
    let mut probs = BTreeMap::new();
    let mut best_key = "simple_query";
    let mut best_prob = -1.0f64;
    for (k, v) in scores {
        let p = ((v / total) * 1000.0).round() / 1000.0;
        if p > best_prob {
            best_prob = p;
            best_key = k;
        }
        probs.insert(k.to_owned(), p);
    }

    let intent = match best_key {
        "code_edit" => DecisionIntent::CodeEdit,
        "architecture" => DecisionIntent::Architecture,
        "multi_step_agent" => DecisionIntent::MultiStepAgent,
        "tool_automation" => DecisionIntent::ToolAutomation,
        _ => DecisionIntent::SimpleQuery,
    };

    let complexity_score = complexity.clamp(0.0, 1.0);

    let wants_agent = match req.preferred_channel {
        Some(ExecutionChannel::AgentGateway) => true,
        Some(ExecutionChannel::ModelGateway) => false,
        None => {
            !req.available_agents.is_empty()
                && (req.requires_persistent_session
                    || req.has_workspace_edits
                    || matches!(intent, DecisionIntent::MultiStepAgent | DecisionIntent::ToolAutomation))
        }
    };

    let (recommended_channel, recommended_target) = if wants_agent && !req.available_agents.is_empty() {
        reasons.push("routed_to_agent_gateway".to_owned());
        (ExecutionChannel::AgentGateway, req.available_agents[0].clone())
    } else {
        let target = pick_model_target(&req.available_models, intent, complexity_score);
        reasons.push("routed_to_model_gateway".to_owned());
        (ExecutionChannel::ModelGateway, target)
    };

    DecisionResponse {
        intent,
        intent_probabilities: probs,
        complexity_score: (complexity_score * 100.0).round() / 100.0,
        recommended_channel,
        recommended_target,
        confidence: best_prob.clamp(0.0, 1.0),
        reasons,
        decision_engine: "capy-system-one-v1".to_owned(),
    }
}

fn count_keywords(text: &str, keywords: &[&str]) -> usize {
    keywords.iter().filter(|kw| text.contains(**kw)).count()
}

fn pick_model_target(available: &[String], intent: DecisionIntent, complexity: f64) -> String {
    if available.is_empty() {
        return match (intent, complexity >= 0.6) {
            (DecisionIntent::Architecture, _) | (_, true) => "capy/reasoning-max".to_owned(),
            (DecisionIntent::CodeEdit, _) => "capy/coding-fast".to_owned(),
            _ => "capy/auto".to_owned(),
        };
    }
    let desired = match (intent, complexity >= 0.6) {
        (DecisionIntent::Architecture, _) | (_, true) => &["capy/reasoning-max", "capy/auto"][..],
        (DecisionIntent::CodeEdit, _) => &["capy/coding-fast", "capy/auto"][..],
        _ => &["capy/auto", "capy/coding-fast"][..],
    };
    for pref in desired {
        if available.iter().any(|m| m == pref) {
            return (*pref).to_owned();
        }
    }
    available[0].clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_multi_file_agent_task_to_agent_gateway_and_simple_query_to_model_gateway() {
        let r1 = evaluate_system_one(&DecisionRequest {
            prompt: "Refactor the entire repository end-to-end and run tests".to_owned(),
            context: None,
            has_workspace_edits: true,
            requires_persistent_session: true,
            available_models: vec!["capy/auto".to_owned()],
            available_agents: vec!["antigravity".to_owned()],
            preferred_channel: None,
        });
        assert_eq!(r1.recommended_channel, ExecutionChannel::AgentGateway);
        assert_eq!(r1.recommended_target, "antigravity");

        let r2 = evaluate_system_one(&DecisionRequest {
            prompt: "What is the capital of France?".to_owned(),
            context: None,
            has_workspace_edits: false,
            requires_persistent_session: false,
            available_models: vec!["capy/auto".to_owned(), "capy/coding-fast".to_owned()],
            available_agents: vec!["antigravity".to_owned()],
            preferred_channel: None,
        });
        assert_eq!(r2.recommended_channel, ExecutionChannel::ModelGateway);
        assert_eq!(r2.recommended_target, "capy/auto");
    }
}
