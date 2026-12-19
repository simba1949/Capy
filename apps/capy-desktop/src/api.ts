import { invoke } from "@tauri-apps/api/core";

export interface PluginStatus {
  id: string;
  name: string;
  version: string;
  state: "starting" | "healthy" | "degraded" | "restarting" | "quarantined" | "stopped";
  pid: number | null;
  consecutive_timeouts: number;
  crashes_in_window: number;
  last_error: string | null;
}

export interface DaemonStatus {
  status: string;
  pid: number;
  uptime_secs: number;
  providers: number;
  accounts: number;
  models: number;
  routes: number;
  proxies: string[];
  plugins: PluginStatus[];
  home: string;
}

export interface ProjectedModel {
  id: string;
  object: string;
  created: number;
  owned_by: string;
}

export interface UsageRow {
  provider_id: string;
  account_id: string;
  subscription_id: string;
  model_id: string;
  requests: number;
  input_tokens: number;
  output_tokens: number;
  cache_read_tokens: number;
  cost_usd: number;
  confidence: string;
}

export interface QuotaBucket {
  id: string;
  subscription_id: string;
  limit: number | null;
  used: number;
  remaining: number | null;
  unit: string;
  confidence: "exact" | "estimated" | "exhausted";
  reset_at: string | null;
}

export interface UsagePayload {
  usage: UsageRow[];
  quota_buckets: QuotaBucket[];
}

export interface TokenRecord {
  id: string;
  label: string;
  kind: "local" | "session" | "remote";
  prefix_hint: string;
  route_override: string | null;
  daily_budget_usd: number | null;
  allowed_models: string[];
  rpm_limit: number | null;
  allow_agents: boolean;
  revoked: boolean;
  created_at: string;
}

export interface AgentSession {
  session_id: string;
  agent_id: string;
  native_session_id: string;
  cwd: string | null;
  status: "active" | "closed" | "error";
  updated_at: string;
}

export interface AgentsPayload {
  native_agents: Array<{ id: string; group: string; adapter: string }>;
  agent_plugins: string[];
}

export interface DecisionResult {
  intent: string;
  intent_probabilities: Record<string, number>;
  complexity_score: number;
  recommended_channel: "model_gateway" | "agent_gateway";
  recommended_target: string;
  confidence: number;
  reasons: string[];
  decision_engine: string;
}

export function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

async function ipc<T>(method: string, params: Record<string, unknown> = {}): Promise<T> {
  return invoke<T>("capy_ipc", { method, params });
}

export async function fetchStatus(): Promise<DaemonStatus> {
  if (!isTauriRuntime()) {
    throw new Error("desktop-ipc-unavailable");
  }
  return ipc<DaemonStatus>("status");
}

export async function fetchModels(): Promise<ProjectedModel[]> {
  const res = await ipc<{ models: ProjectedModel[] }>("models/list");
  return res.models;
}

export async function fetchUsage(): Promise<UsagePayload> {
  return ipc<UsagePayload>("usage");
}

export async function fetchTokens(): Promise<TokenRecord[]> {
  const res = await ipc<{ tokens: TokenRecord[] }>("tokens/list");
  return res.tokens;
}

export async function createToken(input: {
  kind: "local" | "session" | "remote";
  label: string;
  daily_budget_usd?: number | null;
  rpm_limit?: number | null;
  allow_agents?: boolean;
}): Promise<{ token: string; record: TokenRecord }> {
  return ipc("tokens/create", input);
}

export async function revokeToken(target: string): Promise<void> {
  await ipc("tokens/revoke", { target });
}

export async function fetchAgents(): Promise<AgentsPayload> {
  return ipc<AgentsPayload>("agents/list");
}

export async function fetchAgentSessions(): Promise<AgentSession[]> {
  const res = await ipc<{ sessions: AgentSession[] }>("agents/sessions");
  return res.sessions;
}

export async function evaluateDecision(input: {
  prompt: string;
  has_workspace_edits: boolean;
  requires_persistent_session: boolean;
}): Promise<DecisionResult> {
  return ipc<DecisionResult>("decision/evaluate", input);
}

export async function reloadConfig(): Promise<void> {
  await ipc("config/reload");
}
