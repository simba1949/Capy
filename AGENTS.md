# Capy Agent Collaboration Guide

本项目为 **Capy（卡皮巴拉）**——面向个人电脑的本地优先、微内核架构 **AI Resource Control Plane（AI 资源控制面）**。
在修改任何代码或设计前，必须先完整阅读 `docs/SPEC.md`。

## 1. 不可逾越的架构硬红线

1. **合规硬隔离（零逆向）**
   - 严禁逆向任何 AI 供应商的私有接口或绕过个人订阅限制。
   - **Model Gateway** 仅允许调度合法 API 权限资源（API Key、本地 Ollama/vLLM 等）。
   - 个人订阅制原生工具（Antigravity `agy acp`、Codex `codex app-server`/`exec --json`、Claude Code `stream-json`）**严格归口 Agent Gateway**，绝不允许伪装进入 Model Gateway。
2. **安全与隐私底线**
   - 真实 API Key / OAuth Token 必须存储于操作系统原生密钥库（`keyring` crate：OS Keychain / Windows Credential Manager / Linux Secret Service），**严禁写入 `config/` 或 SQLite 明文**。
   - 默认仅监听 `127.0.0.1`；严禁在 Tracing 日志中输出任何明文密钥或完整用户对话正文。
   - Tier 1 标准 HTTP 插件不得接触真实密钥，必须通过 `{{capy:cred:<id>}}` 占位符由内核在发包前内存注入。
3. **协议无损与禁止静默降级**
   - 同协议转发走 **Pass-Through First**（零拷贝透传，不破坏 `thinking` 签名、`cache_control` 等特性）。
   - 跨协议转换启用 Canonical IR 与能力兼容性矩阵；缺失能力默认 `Strict` 返回 `422`，仅在显式授权降级时附加 `X-Capy-Degraded` 响应头并记审计日志。
4. **流式与副作用安全边界**
   - SSE 流式请求一旦写出**首字节（Post-First-Byte）**，绝对禁止重试或切换供应商。
   - 涉及副作用的工具调用严禁盲目自动重试。
5. **微内核职责边界**
   - `capyd` 微内核不得硬编码具体供应商 URL、定价或原生 CLI 参数；可变能力均通过独立进程插件（JSON-RPC 2.0）或声明式配置扩展。
   - 桌面端（Tauri 2）与 `capyd` 守护进程严格解耦，不得将内核逻辑耦合进 Tauri 进程。

## 2. 技术栈与命名约定

- **语言与核心库**：Rust (Cargo Workspace)、Tokio、Axum、Reqwest/Hyper、SQLite (WAL 模式)、`keyring`、TOML (`serde`)、`tracing`。
- **二进制命名**：守护进程 `capyd`，命令行工具 `capy`。
- **运行时目录**：`~/.capy/`（支持 `CAPY_HOME` 覆盖），根目录严格收敛为 5 个目录：`config/`（多 TOML）、`data/`（含 `ledger.db`、`snapshots/`、`certs/`）、`plugins/`、`logs/`、`run/`。
- **对外命名**：虚拟路由模型前缀 `capy/`（如 `capy/auto`），本地虚拟 Token 前缀 `capy_local_` / `capy_sess_` / `capy_remote_`，自定义响应头前缀 `X-Capy-*`。

## 3. 当前开发阶段约束（Phase 1: MVP）

当前仅推进 **Phase 1 (MVP)**，禁止提前开发 Tauri 2 桌面端、System One 决策模型或 Tier 2B 桥接：
- 优先完成 `Cargo.toml` Workspace 骨架与 `capy-core`（6 层领域模型、Canonical IR、多 TOML 配置模型）。
- 优先跑通 `capyd` + `capy-cli` + Tier 1 直连（OpenAI Chat / Anthropic Messages 同协议透传与基础跨协议转换）+ SQLite 账本 + `capy usage` + `capy run` / `capy client bind`。
- 每次提交前必须确保 `cargo check --workspace` 与 `cargo test --workspace` 全量通过。
