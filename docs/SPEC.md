# Capy（卡皮巴拉）本地 AI 资源控制面 —— 完整架构设计规格（SPEC）

## 1. 产品定位与核心目标

- **定位**：Local First、Security First 的个人电脑 **AI Resource Control Plane（AI 资源控制面）**，而非独立对话客户端或推理引擎。
- **跨平台**：支持 Windows 10/11（含 WSL）、macOS（Apple Silicon / Intel）、Linux（x86_64 / AArch64）。
- **核心价值**：一次接入、统一管理、按需调用、智能调度、持续扩展；不绑定任何特定供应商、模型、Agent 或 Harness。
- **运行形态**：`capyd`（独立后台守护进程）+ `capy`（CLI）先行；`Capy Desktop`（Tauri 2 + React + TypeScript）作为纯本地管理端 UI 解耦连接 `capyd`。
- **性能目标**：`capyd` 空闲常驻内存 `< 40 MB`，CPU `< 0.5%`，冷启动 `< 100 ms`，Tier 1 透传额外延迟 `< 2 ms`。

---

## 2. 总体架构与三大网关

### 2.1 分层拓扑

1. **交互与客户端层**：`capy` CLI、Capy Desktop (Tauri 2)、本地 Agent/Harness（Claude Code、Codex、OpenCode、Antigravity、Hermes、Orca 等）。
2. **三类独立网关层**：
   - **Model Gateway（模型网关）**：本地 HTTP 协议网关 + 协议伪装，支持 OpenAI Chat Completions、OpenAI Responses、Anthropic Messages、Gemini。**严格仅调度合法 API 与本地推理资源**。
   - **Decision Gateway（决策网关）**：支持 **System One** 协议（`/v1/decision`），负责意图分类、复杂度评估及在 Model Gateway 与 Agent Gateway 间分流。
   - **Agent Gateway（原生 Agent 网关）**：基于 **ACP** 的统一会话抽象，合规托管订阅制原生 Agent，完整保留持久会话、工具链与权限审批。**严禁将其伪装进 Model Gateway**。
   - **MCP 支持**：内置只读 `capy-mcp`（暴露配额健康与可用资源查询），并支持在启动原生 Agent 时注入用户统一管理的本地 MCP Servers。
3. **微内核控制面 (`capyd`)**：插件管理、资源注册表、系统密钥库代理、策略硬拦截（`PolicyGuard`）、SQLite 配额账本、异步事件总线、本地管理 IPC（UDS / Named Pipe）。
4. **三级数据面引擎**：实现“控制面全插件化、数据面按需直连”的分离架构。
5. **独立进程插件层**：多语言独立进程运行，通过 JSON-RPC 2.0（`stdio` / `UDS`）与内核通信，进程级故障隔离。

### 2.2 控制面与数据面三级分离

所有插件的**控制面**（能力发现、OAuth 刷新、额度探测、生成 `TransportPlan`）运行在独立插件进程中；拿到 `TransportPlan` 后，数据面分三级执行：

| 分级 | 适用场景 | 转发通道 | 凭证安全 |
| :--- | :--- | :--- | :--- |
| **Tier 1：内核直连** | 90% 标准 HTTP 供应商（OpenAI / Anthropic / Gemini / DeepSeek / 百炼 / OpenRouter / OpenCode Go / Ollama） | `capyd` 全局 HTTP/2 连接池直连上游，零 IPC 拷贝 | **零暴露**：插件仅返回占位符 `{{capy:cred:<id>}}`，内核发包前内存注入 |
| **Tier 2A：内核+钩子** | 自定义 HMAC/SigV4 签名或私有请求信封 | 插件 JSON-RPC `transform_request` 改写后由内核发送 | 按清单最小授权 |
| **Tier 2B：本地桥接** | 非标准流式/二进制协议（如 AWS Bedrock EventStream、gRPC） | 插件拉起临时本地 UDS/HTTP 端口（强制 256-bit `X-Capy-Bridge-Token` 校验），内核流式对接 | 按清单最小授权 |
| **Tier 3：插件全托管** | 订阅制原生 Agent（`agy acp`、`codex`、`claude`） | 插件托管子进程，通过 JSON-RPC 2.0 推送标准 ACP 事件流 | 复用本机官方登录态 |

---

## 3. 统一资源领域模型（6 层正交拆分）与两级对外投影

### 3.1 内部 6 层领域模型

严格区分以下 6 个实体，隔离变化频率、锁死合规边界与配额账本：

```text
Provider (供应商与协议共性)
  └── Account (身份归属与账号风控状态，支持多账号池化)
        ├── Credential (OS Keychain 引用 ID，支持 API Key / OAuth / Local Session)
        └── Subscription (计费计划 + ComplianceScope: ApiBilling | PersonalSubscription)
              ├── QuotaBucket[] (Balance | FixedCycle | RollingWindow | Unlimited)
              └── ModelSpec / NativeAgent (物理实例 + ExecutionChannel + Pricing)
                    └── CapabilityMatrix (streaming, tool_calling, reasoning, multimodal, caching, structured_output)
```

### 3.2 面向 Agent 的两级展示投影

外部 Agent 无需感知 `Account`、`Credential`、`Subscription`，网关将 6 层模型折叠为清爽的 **两级结构（`Group / Model`）**：

- **逻辑分组示例**：
  - `capy`：`auto`、`coding-fast`、`reasoning-max`（虚拟路由模型）
  - `deepseek`：`deepseek-chat`、`deepseek-reasoner`（内部自动多账号池化）
  - `ollama`：`qwen3-coder`
  - `antigravity` / `codex` / `claude-code`（仅在 Agent Gateway ACP 目录中展示）
- **落地机制**：
  1. `/v1/models` 规范返回 `id: "<group>/<model>"` 与 `owned_by: "<group>"`。
  2. `capy client bind` 针对支持多 Provider 的客户端（如 OpenCode、Zed），按一级分组展开写入逻辑 Provider，路由指向 `http://127.0.0.1:18080/v1/g/<group>`。
  3. 强校验客户端（如 Claude Code）支持**协议伪装别名**（如将 `claude-sonnet-*` 透明映射至目标模型并按需回填响应 `model` 字段）。
- **视图模式配置**：支持 `two_level`（默认）、`minimal`（仅暴露 `capy/*` 虚拟模型）、`explicit`（支持 `deepseek:work/deepseek-chat` 显式寻址账号）。

---

## 4. 微内核与插件体系设计

### 4.1 进程托管与防孤儿机制

- **防孤儿绑定**：Linux 使用 `PR_SET_PDEATHSIG(SIGTERM)`；Windows 使用 Win32 `Job Object` (`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`)；macOS 使用保活 Pipe EOF 监听 + PGID 进程组回收。
- **健康与自愈**：每 10s `sys/ping`，连续 3 次超时或异常退出 200ms 内摘除路由；指数退避重启（1s→2s→4s→16s），5 分钟超 5 次进入 `Quarantined` 隔离态。
- **异步记账**：数据面通过有界 `mpsc` 通道投递 `LedgerEvent`，后台协程每 50ms 或 100 条批量写入 SQLite WAL，不阻塞转发路径。

### 4.2 七大插件类型与清单规范

支持 **Provider / Auth / Protocol / Agent Adapter / Router / Monitor / Client Integration** 7 类插件。每个插件位于 `~/.capy/plugins/<id>/`，通过 `plugin.toml` 声明运行时、数据面模式及最小权限（`network_hosts`、`read_credentials`、`filesystem_read`、`spawn_subprocesses`）。SDK 采用单一 OpenRPC/JSON Schema 真相源，提供 Rust、TypeScript、Python、Go 绑定。

---

## 5. 协议适配与兼容性矩阵

### 5.1 Pass-Through First + Canonical IR Fallback

- **Fast Path（同协议直连）**：入站与出站协议一致且无需改写结构时，直接零拷贝透传字节流，100% 保留 `thinking` 签名、`cache_control` 等私有字段。
- **Translate Path（跨协议转换）**：转换为强类型 `CanonicalRequest`（含自动计算的 `required_capabilities` 位图），由 `PolicyGuard` 比对目标 `CapabilityMatrix`：
  - `Strict`（默认）：缺失能力返回 HTTP `422` 及缺失明细。
  - `Downgrade-with-Audit`（显式授权）：按规则转换并注入响应头 `X-Capy-Degraded: <reason>` 与审计日志，**绝不静默丢弃**。

### 5.2 关键跨协议边界规则

- **内置工具**（OpenAI `web_search_preview`、Anthropic `computer_use`）：跨协议直接 `422` 拒绝。
- **有状态上下文**（OpenAI Responses `previous_response_id`）：锁定同一上游实例，禁止跨协议或切换供应商。
- **多模态（PDF / 音视频）**：目标不支持时默认 `422` 拒绝。
- **推理签名（`thinking.signature` / `thoughtSignature`）**：跨协议仅在显式降级下剥离/折叠并标记 `X-Capy-Degraded`。
- **提示词缓存（`cache_control`）**：转隐式前缀缓存供应商时允许降级并打标。

---

## 6. Agent Gateway 与三大订阅合规接入

Agent Gateway 定义 5 组标准原语：**能力声明（`AgentCapabilities`）**、**会话生命周期（`create`/`resume`/`close`，映射持久化至 SQLite）**、**任务轮次（`submit`/`cancel`）**、**统一事件流**、**HITL 权限仲裁（白名单自动放行 / 转发调用方审批 / 超时 Safe-Deny）**。

| 原生 Agent | 所属订阅 | 官方合规通道 | 复用的公共层与接入细节 |
| :--- | :--- | :--- | :--- |
| **Antigravity** | Google AI Pro | `agy acp` (原生 ACP JSON-RPC over `stdio`) | 100% 复用 `capy-protocol-acp` 通用适配器；独立插件仅封装 `agy` 路径探测、启动参数与能力发现 |
| **Codex** | ChatGPT Plus/Pro | `codex app-server` (首选) / `codex exec --json` (兜底) | 复用本机 `codex login` 官方态；映射 `thread_id` 与 `approval_request` |
| **Claude Code** | Claude Pro/Max | `claude -p --input-format stream-json --output-format stream-json --verbose` | 复用官方登录态；通过 `--resume <session_id>` 恢复会话，通过官方权限回调/MCP Tool 接入 HITL 仲裁 |

---

## 7. 用量观测、智能调度与安全边界

### 7.1 配额账本与三级校准

每个订阅挂载一个或多个 `QuotaBucket`（`Balance`、`FixedCycle`、`RollingWindow` 如 5h/7d、`Unlimited`），通过三级采集校准并在 CLI (`capy usage`) / UI 标注可信度：
- **L1 (`Exact`)**：官方 Billing API、HTTP 限流响应头、ACP/CLI 返回的精确 Usage 帧。
- **L2 (`Estimated`)**：网关全量 SQLite 记账 + 可选 `Monitor Plugin` 增量读取本地官方会话日志。
- **L3 (`Exhausted`)**：触发官方 `429` / 限流错误时立即强制归零并锁定精确 `reset_at` 倒计时。

### 7.2 路由管线与安全重试红线

- **4 阶段管线**：合规与能力硬过滤 → 9 大策略打分（`manual`、`priority`、`subscription_first`、`cost_first`、`capability_first`、`latency_first`、`load_balance`、`failover`、`custom`）→ 并发与预算门控 → 执行与安全 Failover。
- **不可逆点保护**：流式首字节前允许无感重试/切备；**首字节后严禁重试或切换供应商**；含副作用工具调用严禁自动重试。
- **熔断与预算**：连续 3 次 5xx 熔断 30s（Half-Open 探针恢复）；支持日/月预算红线（80% 告警，100% 拦截付费 API 或降级本地模型）。

---

## 8. 主动探索、远程访问、代理池与客户端集成

### 8.1 主动探索（`capy discover`）
- **四维只读扫描**：系统 `PATH`/常见路径中的 Agent CLI、官方订阅登录态、已有环境变量与客户端 LLM 配置、本机推理端口（Ollama `11434` / LM Studio `1234` / vLLM `8000`）。
- **交互式确认**：严禁静默窃取密钥；用户勾选确认后迁移写入 OS Keychain，配置写入 `config/providers.d/discovered-*.toml`。

### 8.2 三级网络监听（Local / LAN / Public）
- **Local（默认）**：`127.0.0.1:18080` + 本地虚拟 Token（`capy_local_*` / `capy_sess_*`）。
- **LAN**：强制开启远程 Token（`capy_remote_*`）+ IP 白名单 + 可选 mDNS。
- **Public**：严禁裸奔明文 HTTP，强制 HTTPS/TLS 或 Tailscale / Cloudflare Tunnel 穿透；远程 Token 默认禁止管理面与高危 Agent 工具，支持独立日预算、RPM 与模型白名单。

### 8.3 精细化代理池与 CLI 代理更新
- 支持在 `config/proxies.toml` 定义多个命名代理（HTTP / HTTPS / SOCKS5，兼容 Clash Verge 等），优先级：**单模型覆盖 > 供应商级 > 全局默认 > `direct`**。
- Tier 1 维护按代理隔离的连接池；Tier 3 原生 Agent 子进程自动注入对应 `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` / `NO_PROXY`。
- `capy cli check` / `capy cli update <cli> --proxy <profile>`：识别原始安装渠道（`npm`/`pnpm`/`brew`/`winget` 等），在受控子进程注入代理执行升级，不污染全局环境变量。

### 8.4 客户端双轨集成
- **持久化绑定 (`capy client bind <agent>`)**：自动备份原始配置至 `~/.capy/data/snapshots/<agent>/` 后改写指向本地网关，支持 `unbind` 无损还原。
- **会话级包装 (`capy run --route <policy> -- <cmd>`)**：不修改磁盘配置，通过环境变量注入临时 `capy_sess_*` Token，支持多终端并发隔离策略。

---

## 9. 目录结构规范

### 9.1 源码目录结构（Rust Cargo Workspace）

```text
capy/
├── Cargo.toml
├── AGENTS.md
├── crates/
│   ├── capy-core/              # 6 层领域模型、Canonical IR、能力矩阵、多 TOML 配置模型
│   ├── capy-kernel/            # Registry、PolicyGuard、Vault(Keychain)、Ledger(SQLite)、EventBus
│   ├── capy-dataplane/         # Tier 1 多代理池 HTTP/2 引擎、Tier 2 桥接、跨协议流式状态机
│   ├── capy-discovery/         # 主动探索引擎
│   ├── capy-cli-updater/       # Agent CLI 代理检查与更新器
│   ├── capy-supervisor/        # 插件进程托管、JSON-RPC 2.0 多路复用、防孤儿回收
│   ├── capy-gateway/           # Axum 网关 (Local/LAN/Public, Remote Token, Model/Decision/Agent/MCP)
│   ├── capy-protocol-acp/      # 通用 ACP 协议适配器共享库
│   ├── capyd/                  # 微内核守护进程二进制入口
│   └── capy-cli/               # CLI 入口 (discover, run, client, usage, token, cli, config)
├── apps/
│   └── capy-desktop/           # Tauri 2 + React + TypeScript 管理端 UI
├── plugins/                    # 官方独立进程插件集 (provider-* / agent-* / client-*)
├── sdk/                        # OpenRPC Schema + Rust / TS / Python / Go Plugin SDK
├── docs/
│   └── SPEC.md
└── tests/                      # 协议契约 Golden Tests、代理分流测试、混沌故障隔离测试
```

### 9.2 安装后运行时目录结构（`~/.capy/`，支持 `CAPY_HOME` 覆写）

```text
~/.capy/
├── config/                     # 多 TOML 模块化配置（支持 notify 原子校验热重载）
│   ├── capy.toml               # 内核基础配置、网络监听与安全策略
│   ├── proxies.toml            # 代理池定义
│   ├── routes.toml             # 虚拟模型与路由策略
│   ├── providers.d/*.toml      # 供应商与自定义 LLM 分片（忽略 . 或 _ 开头文件）
│   ├── agents.d/*.toml         # 原生 Agent 订阅启动与审批配置
│   └── local.override.toml     # 本机覆盖配置（最高优先级）
├── data/
│   ├── ledger.db               # SQLite (WAL)：用量账本、配额桶、Agent 会话映射、Token 哈希
│   ├── discovery.json          # 主动探索非敏感快照
│   ├── certs/                  # LAN / 公网 TLS 证书
│   └── snapshots/              # client bind 前的客户端原始配置快照
├── plugins/                    # 已安装的独立进程插件
├── logs/                       # 按日轮转的脱敏 Tracing 日志
└── run/                        # PID 文件 / Unix Domain Socket（Windows 用 Named Pipe）
```

---

## 10. 分阶段开发路线与 MVP 验收标准

- **Phase 1 (MVP, 4~6 周)**：`capyd` + `capy-cli` + OS Keychain + SQLite WAL + 多 TOML 加载；Model Gateway（OpenAI Chat + Anthropic Messages 透传优先与基础 IR 转换、两级 `/v1/models`）；Tier 1 插件（OpenAI 兼容 + Anthropic）；代理池；`capy run` / `capy client bind`（Claude Code、OpenCode）；基础路由与 `capy usage`。
- **Phase 2 (4 周)**：`capy-protocol-acp` 与 Agent Gateway；三大官方订阅插件（`agy acp`、`codex`、`claude-code`）；L1/L2/L3 滑动窗口配额校准；OpenAI Responses & Gemini 协议补全；`capy discover` 与 `capy cli update`。
- **Phase 3 (4 周)**：Decision Gateway（System One 协议）；Capy Desktop（Tauri 2）；只读 `capy-mcp`；LAN / Public 远程 Token 治理。
- **Phase 4 (持续)**：Tier 2A/2B 异构协议支持（Bedrock/Vertex）；多语言 Plugin SDK 与插件生态；自定义 Router Plugin。

**MVP 核心验收门槛**：空载内存 `< 40 MB`；Tier 1 延迟 `< 2 ms`；强杀任意插件 200ms 内摘除且无孤儿进程残留；SQLite 与日志零明文密钥；订阅资源 100% 被禁止进入 Model Gateway；Windows / macOS / Linux 三端集成测试通过。
