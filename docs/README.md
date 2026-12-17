# Elysia-Plugins 文档总览

**`Elysia-Plugins`** 是 [Elysia-AI](../../Elysia-AI/README.md) 官方维护的通用能力插件、IM 平台适配器、LLM Provider 与零代码起步模板仓（共 **11 个官方插件 + 1 个 `apps/starter` 模板工程**），严格遵循 Elysia-AI L6 零侵入契约与三仓协作规范。

---

## 一、仓库职责与三仓分工

| 仓库 | 定位 | 包含内容 | 数据库表归属 |
|---|---|---|---|
| `Elysia-AI` | L0–L5 极简核心底座（10 个包） | `kernel`、`database`、`protocol`、`runtime`、`agent`、`bot-agent`、`webui`、`webui-client`、`cli`、`_test-utils` | **12 张核心表**（含 `identity_rebind_failures`） |
| **`Elysia-Plugins`**（本仓） | **通用 Bot/Agent 能力 + 平台适配器 + LLM Provider** | 4 个通用能力插件 + 5 个 IM 适配器 + 2 个 LLM Provider + `apps/starter` | **3 张插件表**（`memory__entries`、`memory__extraction_cursors`、`tts__channels`） |
| `Elysia-Vtuber` | B 站直播与 VTuber 套件（5 插件 + C++20 音频执行器） | `adapter-bililive`、`plugin-audio`、`plugin-live2d`、`plugin-jukebox`、`plugin-live-studio`、`native/audio-executor` | **10 张插件表**（`bililive__*`、`jukebox__*`、`live_studio__*`） |

---

## 二、本仓插件清单与设计文档导航

### 2.1 核心通用能力插件（4 个）

| npm 包名 | 目录 | 暴露服务键 | 强依赖 (`inject`) | 可选软探测 (`ctx.get(..., true)`) | 插件表 | 设计规范 |
|---|---|---|---|---|---|---|
| `@elysia-ai/plugin-memory` | `plugins/plugin-memory/` | `ctx.memory` | `['db']` | `agent`、`identity`、`llm`、`webui` | `memory__entries`、`memory__extraction_cursors` | [61-plugin-memory.md](./61-plugin-memory.md) |
| `@elysia-ai/plugin-mcp` | `plugins/plugin-mcp/` | `ctx.mcp` | `['agent']` | `permissions`、`webui` | 0 张表 | [62-plugin-mcp.md](./62-plugin-mcp.md) |
| `@elysia-ai/plugin-tts` | `plugins/plugin-tts/` | `ctx.tts` | `['db']` | `audio`、`config`、`runtime`、`permissions`、`commands`、`agent`、`webui` | `tts__channels` | [65-plugin-tts.md](./65-plugin-tts.md) |
| `@elysia-ai/plugin-tools-core` | `plugins/tools-core/` | —（注册核心工具） | `['agent']` | `permissions`、`memory`（延迟挂载） | 0 张表 | 见 Core 仓 `Elysia-AI/docs/40-modules/agent/433-tools-security-and-sandbox.md` |

### 2.2 IM 平台适配器（5 个）

| npm 包名 | 目录 | 协议/连接模式 | 设计与协议规范 |
|---|---|---|---|
| `@elysia-ai/plugin-adapter-onebot` | `plugins/adapter-onebot/` | OneBot v11 Forward WS / Reverse WS / HTTP | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/plugin-adapter-telegram` | `plugins/adapter-telegram/` | Telegram Bot API（Long Polling / Webhook + 流式编辑） | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/plugin-adapter-discord` | `plugins/adapter-discord/` | Discord Gateway v10 + REST（心跳僵尸检测 + 流式编辑） | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/plugin-adapter-lark` | `plugins/adapter-lark/` | 飞书 / Lark 开放平台（WS 长连接 / Webhook + 交互卡片；顶层 `cardAckWaitMs` 统一控制卡片回调等待窗） | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/plugin-adapter-satori` | `plugins/adapter-satori/` | Satori v1 适配器 + 跨进程双向联邦服务端/客户端 | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |

### 2.3 LLM Provider 与起步模板（3 个）

| npm 包名 | 目录 | 职责 |
|---|---|---|
| `@elysia-ai/plugin-llm-openai` | `plugins/llm-openai/` | OpenAI Responses / Chat Completions 流式 Provider（支持原生工具调用、兼容端点与 `models` 字符串 / `OpenAIModelEntrySchema` 结构化能力覆盖） |
| `@elysia-ai/plugin-llm-anthropic` | `plugins/llm-anthropic/` | Anthropic Messages 流式 Provider（支持 Prompt Caching、扩展思考块与 `models` 结构化能力覆盖） |
| `@elysia-ai/starter` | `apps/starter/` | 极简零代码起步模板工程（配合 `Elysia-AI/apps/cli` 一键启动） |

### 2.4 统一配置、密钥与命名约定

- **严格 Schema 与统一密钥引用**：全仓 5 个 IM 适配器（`adapter-discord`、`adapter-lark`、`adapter-telegram`、`adapter-onebot`、`adapter-satori`）与 2 个 LLM Provider（`llm-openai`、`llm-anthropic`）的所有配置 Schema 均启用 `.strict()` 拒绝未知键；已移除冗余 `*SecretKey` / `*SecretName` 派生字段，所有敏感凭据字段统一标注 `.meta({ secret: true })` 并使用 `${secret:...}` / `${env:...}` 占位符解析（支持 `ctx.config.getSecret()` 动态读取与自动脱敏）。
- **`adapter-lark` 卡片回调配置提升**：`cardAckWaitMs`（默认 `150ms`，上限 `2500ms`）统一提升至顶层 `LarkConfigSchema`，同时作用于 WS 长连接与 Webhook 模式的交互卡片回调（不再隶属 `webhook` 子对象）。
- **`llm-openai.models` 结构化模型覆盖**：`models` 数组同时支持模型 ID 字符串与 `OpenAIModelEntrySchema` 对象（`{ id, displayName?, contextWindow?, maxOutputTokens?, supportsVision?, supportsTools?, supportsThinking?, supportsPromptCache? }`），与 `llm-anthropic` 保持完全对称。
- **`tools-core` 键名收敛**：时区键统一为 `defaultTimezone`（取代 `defaultTimeZone`）；各工具子对象（`webFetch`、`memory`、`spillRead`、`exec`）开关统一为 `enabled`（取代 `isEnabled`）；已移除未使用的 `memory.defaultMaxItems` / `memory.defaultMaxTokens`（召回预算统一归口 `@elysia-ai/plugin-memory` 的 `recall` 配置）。

---

## 三、开发、联动与质量门禁

本仓默认通过 `link:../Elysia-AI/...` 实时软链接引用同级兄弟仓 `Elysia-AI`，任何 Core 源码构建后即时生效；`scripts/ensure-built.mjs` 会在每次类型检查和测试前自动校验同级仓产物新鲜度与锁文件一致性。

```bash
# 完整质量门禁（类型检查 / Biome / 架构依赖与能力清单 / 文档自检 / 导出烟雾 / 全量测试）
pnpm run check
pnpm run check:docs
pnpm run test:ci
pnpm run test:e2e
```
