import { useCallback, useEffect, useState } from "react";
import {
  type AgentSession,
  type AgentsPayload,
  type DaemonStatus,
  type DecisionResult,
  type ProjectedModel,
  type TokenRecord,
  type UsagePayload,
  createToken,
  evaluateDecision,
  fetchAgentSessions,
  fetchAgents,
  fetchModels,
  fetchStatus,
  fetchTokens,
  fetchUsage,
  isTauriRuntime,
  reloadConfig,
  revokeToken,
} from "./api";

type Tab = "overview" | "models" | "agents" | "usage" | "tokens" | "decision";

const NAV_ITEMS: Array<{ id: Tab; label: string }> = [
  { id: "overview", label: "总览" },
  { id: "models", label: "模型与路由" },
  { id: "agents", label: "Agent Gateway" },
  { id: "usage", label: "用量与配额" },
  { id: "tokens", label: "Token 与安全" },
  { id: "decision", label: "System One 决策" },
];

export function App() {
  const [tab, setTab] = useState<Tab>("overview");
  const [status, setStatus] = useState<DaemonStatus | null>(null);
  const [models, setModels] = useState<ProjectedModel[]>([]);
  const [usage, setUsage] = useState<UsagePayload>({ usage: [], quota_buckets: [] });
  const [tokens, setTokens] = useState<TokenRecord[]>([]);
  const [agents, setAgents] = useState<AgentsPayload>({ native_agents: [], agent_plugins: [] });
  const [sessions, setSessions] = useState<AgentSession[]>([]);
  const [error, setError] = useState<string | null>(null);

  // Token creation form
  const [tokKind, setTokKind] = useState<"local" | "session" | "remote">("remote");
  const [tokLabel, setTokLabel] = useState("lan-client");
  const [tokBudget, setTokBudget] = useState("5.0");
  const [tokRpm, setTokRpm] = useState("60");
  const [tokAllowAgents, setTokAllowAgents] = useState(false);
  const [mintedToken, setMintedToken] = useState<string | null>(null);

  // Decision tester state
  const [prompt, setPrompt] = useState("重构整个仓库并运行全量测试");
  const [wsEdits, setWsEdits] = useState(true);
  const [persistent, setPersistent] = useState(false);
  const [decision, setDecision] = useState<DecisionResult | null>(null);

  const refresh = useCallback(async () => {
    if (!isTauriRuntime()) {
      setError("当前处于纯浏览器预览模式：请在 Tauri 桌面端连接本地 capyd IPC 获取实时数据。");
      return;
    }
    try {
      const [s, m, u, t, a, sess] = await Promise.all([
        fetchStatus(),
        fetchModels(),
        fetchUsage(),
        fetchTokens(),
        fetchAgents(),
        fetchAgentSessions(),
      ]);
      setStatus(s);
      setModels(m);
      setUsage(u);
      setTokens(t);
      setAgents(a);
      setSessions(sess);
      setError(null);
    } catch (e) {
      setError(`无法连接本地 capyd IPC：${e instanceof Error ? e.message : String(e)}`);
    }
  }, []);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  const handleReload = async () => {
    try {
      await reloadConfig();
      await refresh();
    } catch (e) {
      setError(`热重载失败：${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const handleCreateToken = async () => {
    try {
      const res = await createToken({
        kind: tokKind,
        label: tokLabel || "token",
        daily_budget_usd: tokBudget ? Number(tokBudget) : null,
        rpm_limit: tokRpm ? Number(tokRpm) : null,
        allow_agents: tokAllowAgents,
      });
      setMintedToken(res.token);
      await refresh();
    } catch (e) {
      setError(`签发 Token 失败：${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const handleRevoke = async (id: string) => {
    try {
      await revokeToken(id);
      await refresh();
    } catch (e) {
      setError(`吊销失败：${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const handleDecision = async () => {
    try {
      const res = await evaluateDecision({
        prompt,
        has_workspace_edits: wsEdits,
        requires_persistent_session: persistent,
      });
      setDecision(res);
    } catch (e) {
      setError(`决策评估失败：${e instanceof Error ? e.message : String(e)}`);
    }
  };

  const totalReqs = usage.usage.reduce((acc, r) => acc + r.requests, 0);
  const totalCost = usage.usage.reduce((acc, r) => acc + r.cost_usd, 0);

  return (
    <div className="shell">
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">C</div>
          <div>
            <div className="brand-title">Capy Control</div>
            <div className="brand-sub">Local AI Resource Plane</div>
          </div>
        </div>
        {NAV_ITEMS.map((item) => (
          <button
            key={item.id}
            className={`nav-btn ${tab === item.id ? "active" : ""}`}
            onClick={() => setTab(item.id)}
          >
            {item.label}
          </button>
        ))}
        <div className="sidebar-foot">
          <div>
            状态：
            {status ? (
              <span className="pill pill-ok">运行中 · PID {status.pid}</span>
            ) : (
              <span className="pill pill-neutral">未连接</span>
            )}
          </div>
          {status && <div className="mono">{status.home}</div>}
        </div>
      </aside>

      <main className="main">
        <div className="header">
          <div>
            <h1>{NAV_ITEMS.find((n) => n.id === tab)?.label}</h1>
            <p>解耦连接本地 capyd 微内核 IPC（零明文密钥落盘）</p>
          </div>
          <div className="actions">
            <button className="btn" onClick={() => void handleReload()}>
              热重载配置
            </button>
            <button className="btn btn-primary" onClick={() => void refresh()}>
              刷新
            </button>
          </div>
        </div>

        {error && <div className="banner">{error}</div>}

        {tab === "overview" && (
          <>
            <div className="kpi-grid">
              <div className="card">
                <div className="kpi-label">供应商 / 账号</div>
                <div className="kpi-value">
                  {status?.providers ?? 0} / {status?.accounts ?? 0}
                </div>
                <div className="kpi-sub">API 与本地推理资源</div>
              </div>
              <div className="card">
                <div className="kpi-label">投影模型 / 虚拟路由</div>
                <div className="kpi-value">
                  {models.length} / {status?.routes ?? 0}
                </div>
                <div className="kpi-sub">Model Gateway 两级视图</div>
              </div>
              <div className="card">
                <div className="kpi-label">累计请求</div>
                <div className="kpi-value">{totalReqs}</div>
                <div className="kpi-sub">SQLite WAL 异步账本</div>
              </div>
              <div className="card">
                <div className="kpi-label">预估费用 (USD)</div>
                <div className="kpi-value">${totalCost.toFixed(4)}</div>
                <div className="kpi-sub">L1/L2/L3 校准统计</div>
              </div>
            </div>

            <div className="card">
              <h2>独立进程插件健康度</h2>
              <table>
                <thead>
                  <tr>
                    <th>插件 ID</th>
                    <th>版本</th>
                    <th>状态</th>
                    <th>PID</th>
                    <th>连续超时</th>
                    <th>窗口崩溃</th>
                  </tr>
                </thead>
                <tbody>
                  {(status?.plugins ?? []).length === 0 ? (
                    <tr>
                      <td colSpan={6} style={{ color: "var(--ink-muted)" }}>
                        暂无已托管插件
                      </td>
                    </tr>
                  ) : (
                    status?.plugins.map((p) => (
                      <tr key={p.id}>
                        <td className="mono">{p.id}</td>
                        <td>{p.version}</td>
                        <td>
                          <span
                            className={`pill ${
                              p.state === "healthy"
                                ? "pill-ok"
                                : p.state === "quarantined"
                                ? "pill-danger"
                                : "pill-warn"
                            }`}
                          >
                            {p.state}
                          </span>
                        </td>
                        <td className="mono">{p.pid ?? "-"}</td>
                        <td>{p.consecutive_timeouts}</td>
                        <td>{p.crashes_in_window}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </>
        )}

        {tab === "models" && (
          <div className="card">
            <h2>Model Gateway 模型投影（订阅资源 100% 隔离）</h2>
            <table>
              <thead>
                <tr>
                  <th>模型 ID</th>
                  <th>逻辑分组</th>
                </tr>
              </thead>
              <tbody>
                {models.length === 0 ? (
                  <tr>
                    <td colSpan={2} style={{ color: "var(--ink-muted)" }}>
                      暂无模型暴露
                    </td>
                  </tr>
                ) : (
                  models.map((m) => (
                    <tr key={m.id}>
                      <td className="mono">{m.id}</td>
                      <td>{m.owned_by}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        )}

        {tab === "agents" && (
          <>
            <div className="card">
              <h2>已注册原生订阅 Agent（仅限 Agent Gateway）</h2>
              <table>
                <thead>
                  <tr>
                    <th>Agent ID</th>
                    <th>分组</th>
                    <th>适配器插件</th>
                  </tr>
                </thead>
                <tbody>
                  {agents.native_agents.length === 0 && agents.agent_plugins.length === 0 ? (
                    <tr>
                      <td colSpan={3} style={{ color: "var(--ink-muted)" }}>
                        暂无已加载 Agent 适配器
                      </td>
                    </tr>
                  ) : (
                    [
                      ...agents.native_agents.map((a) => (
                        <tr key={a.id}>
                          <td className="mono">{a.id}</td>
                          <td>{a.group}</td>
                          <td className="mono">{a.adapter}</td>
                        </tr>
                      )),
                      ...agents.agent_plugins
                        .filter((pid) => !agents.native_agents.some((a) => a.adapter === pid))
                        .map((pid) => (
                          <tr key={pid}>
                            <td className="mono">{pid.replace(/^agent-/, "")}</td>
                            <td>{pid.replace(/^agent-/, "")}</td>
                            <td className="mono">{pid}</td>
                          </tr>
                        )),
                    ]
                  )}
                </tbody>
              </table>
            </div>

            <div className="card">
              <h2>持久化 ACP 会话映射</h2>
              <table>
                <thead>
                  <tr>
                    <th>Session ID</th>
                    <th>Agent</th>
                    <th>原生 ID</th>
                    <th>状态</th>
                  </tr>
                </thead>
                <tbody>
                  {sessions.length === 0 ? (
                    <tr>
                      <td colSpan={4} style={{ color: "var(--ink-muted)" }}>
                        暂无会话记录
                      </td>
                    </tr>
                  ) : (
                    sessions.map((s) => (
                      <tr key={s.session_id}>
                        <td className="mono">{s.session_id}</td>
                        <td>{s.agent_id}</td>
                        <td className="mono">{s.native_session_id}</td>
                        <td>
                          <span className={`pill ${s.status === "active" ? "pill-ok" : "pill-neutral"}`}>
                            {s.status}
                          </span>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </>
        )}

        {tab === "usage" && (
          <>
            <div className="card">
              <h2>用量汇总</h2>
              <table>
                <thead>
                  <tr>
                    <th>供应商</th>
                    <th>账号</th>
                    <th>模型</th>
                    <th>请求数</th>
                    <th>输入</th>
                    <th>输出</th>
                    <th>费用 ($)</th>
                    <th>可信度</th>
                  </tr>
                </thead>
                <tbody>
                  {usage.usage.length === 0 ? (
                    <tr>
                      <td colSpan={8} style={{ color: "var(--ink-muted)" }}>
                        暂无记账记录
                      </td>
                    </tr>
                  ) : (
                    usage.usage.map((u, idx) => (
                      <tr key={`${u.provider_id}-${u.model_id}-${idx}`}>
                        <td>{u.provider_id}</td>
                        <td>{u.account_id}</td>
                        <td className="mono">{u.model_id}</td>
                        <td>{u.requests}</td>
                        <td>{u.input_tokens}</td>
                        <td>{u.output_tokens}</td>
                        <td>{u.cost_usd.toFixed(4)}</td>
                        <td>
                          <span className="pill pill-neutral">{u.confidence}</span>
                        </td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>

            <div className="card">
              <h2>配额桶（L1/L2/L3 滑动窗口校准）</h2>
              <table>
                <thead>
                  <tr>
                    <th>Bucket ID</th>
                    <th>订阅</th>
                    <th>已用</th>
                    <th>剩余</th>
                    <th>可信度</th>
                    <th>重置时间</th>
                  </tr>
                </thead>
                <tbody>
                  {usage.quota_buckets.length === 0 ? (
                    <tr>
                      <td colSpan={6} style={{ color: "var(--ink-muted)" }}>
                        未配置配额桶
                      </td>
                    </tr>
                  ) : (
                    usage.quota_buckets.map((b) => (
                      <tr key={b.id}>
                        <td className="mono">{b.id}</td>
                        <td className="mono">{b.subscription_id}</td>
                        <td>{b.used}</td>
                        <td>{b.remaining ?? "-"}</td>
                        <td>
                          <span
                            className={`pill ${
                              b.confidence === "exact"
                                ? "pill-ok"
                                : b.confidence === "exhausted"
                                ? "pill-danger"
                                : "pill-warn"
                            }`}
                          >
                            {b.confidence}
                          </span>
                        </td>
                        <td className="mono">{b.reset_at ?? "-"}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>
          </>
        )}

        {tab === "tokens" && (
          <>
            <div className="card">
              <h2>签发虚拟 Token（仅存 SHA-256 哈希）</h2>
              <div className="form-row">
                <select
                  value={tokKind}
                  onChange={(e) => setTokKind(e.target.value as "local" | "session" | "remote")}
                >
                  <option value="local">capy_local_</option>
                  <option value="session">capy_sess_</option>
                  <option value="remote">capy_remote_</option>
                </select>
                <input
                  type="text"
                  placeholder="标签"
                  value={tokLabel}
                  onChange={(e) => setTokLabel(e.target.value)}
                />
                <input
                  type="number"
                  placeholder="日预算 USD"
                  value={tokBudget}
                  onChange={(e) => setTokBudget(e.target.value)}
                  style={{ width: 120 }}
                />
                <input
                  type="number"
                  placeholder="RPM 上限"
                  value={tokRpm}
                  onChange={(e) => setTokRpm(e.target.value)}
                  style={{ width: 110 }}
                />
                <label style={{ fontSize: 12.5, display: "flex", alignItems: "center", gap: 6 }}>
                  <input
                    type="checkbox"
                    checked={tokAllowAgents}
                    onChange={(e) => setTokAllowAgents(e.target.checked)}
                  />
                  允许访问 Agent Gateway
                </label>
                <button className="btn btn-primary" onClick={() => void handleCreateToken()}>
                  签发
                </button>
              </div>
              {mintedToken && (
                <div className="banner mono">
                  仅显示一次，请立即保存：{mintedToken}
                </div>
              )}
            </div>

            <div className="card">
              <h2>Token 列表</h2>
              <table>
                <thead>
                  <tr>
                    <th>前缀</th>
                    <th>标签</th>
                    <th>类型</th>
                    <th>日预算 ($)</th>
                    <th>RPM</th>
                    <th>Agent 权限</th>
                    <th>状态</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  {tokens.map((t) => (
                    <tr key={t.id}>
                      <td className="mono">{t.prefix_hint}</td>
                      <td>{t.label}</td>
                      <td>{t.kind}</td>
                      <td>{t.daily_budget_usd ?? "-"}</td>
                      <td>{t.rpm_limit ?? "-"}</td>
                      <td>{t.allow_agents ? "允许" : "禁止"}</td>
                      <td>
                        <span className={`pill ${t.revoked ? "pill-danger" : "pill-ok"}`}>
                          {t.revoked ? "已吊销" : "有效"}
                        </span>
                      </td>
                      <td>
                        {!t.revoked && (
                          <button className="btn btn-danger" onClick={() => void handleRevoke(t.id)}>
                            吊销
                          </button>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </>
        )}

        {tab === "decision" && (
          <div className="card">
            <h2>System One 决策网关测试（/v1/decision）</h2>
            <textarea value={prompt} onChange={(e) => setPrompt(e.target.value)} />
            <div className="form-row" style={{ marginTop: 10 }}>
              <label style={{ fontSize: 13, display: "flex", alignItems: "center", gap: 6 }}>
                <input type="checkbox" checked={wsEdits} onChange={(e) => setWsEdits(e.target.checked)} />
                涉及工作区文件修改
              </label>
              <label style={{ fontSize: 13, display: "flex", alignItems: "center", gap: 6 }}>
                <input
                  type="checkbox"
                  checked={persistent}
                  onChange={(e) => setPersistent(e.target.checked)}
                />
                需要持久会话
              </label>
              <button className="btn btn-primary" onClick={() => void handleDecision()}>
                执行分流评估
              </button>
            </div>
            {decision && (
              <div style={{ marginTop: 16 }}>
                <div className="form-row">
                  <span className="pill pill-ok">目标网关：{decision.recommended_channel}</span>
                  <span className="pill pill-neutral mono">目标：{decision.recommended_target}</span>
                  <span className="pill pill-warn">复杂度：{decision.complexity_score}</span>
                  <span className="pill pill-neutral">意图：{decision.intent}</span>
                </div>
                {Object.entries(decision.intent_probabilities).map(([k, v]) => (
                  <div className="prob-bar" key={k}>
                    <span className="mono">{k}</span>
                    <div className="prob-track">
                      <div className="prob-fill" style={{ width: `${Math.round(v * 100)}%` }} />
                    </div>
                    <span className="mono">{(v * 100).toFixed(1)}%</span>
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </main>
    </div>
  );
}
