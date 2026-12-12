# Elysia-Plugins 文档总览

**`Elysia-Plugins`** 是 [Elysia-AI](../../Elysia-AI/README.md) 官方维护的通用能力插件、IM 平台适配器、LLM Provider 与零代码起步模板仓（共 **11 个官方插件 + 1 个 `apps/starter` 模板工程**），严格遵循 Elysia-AI L6 零侵入契约与三仓协作规范。

---

## 一、仓库职责与三仓分工

| 仓库 | 定位 | 包含内容 | 数据库表归属 |
|---|---|---|---|
| `Elysia-AI` | L0–L5 极简核心底座（10 个包） | `kernel`、`database`、`protocol`、`runtime`、`agent`、`bot-agent`、`webui`、`webui-client`、`cli`、`_test-utils` | **11 张核心表** |
| **`Elysia-Plugins`**（本仓） | **通用 Bot/Agent 能力 + 平台适配器 + LLM Provider** | 4 个通用能力插件 + 5 个 IM 适配器 + 2 个 LLM Provider + `apps/starter` | **3 张插件表**（`memory__entries`、`memory__extraction_cursors`、`tts__channels`） |
| `Elysia-Vtuber` | B 站直播与 VTuber 套件（5 插件 + C++20 音频执行器） | `adapter-bililive`、`plugin-audio`、`plugin-live2d`、`plugin-jukebox`、`plugin-live-studio`、`native/audio-executor` | **10 张插件表**（`bililive__*`、`jukebox__*`、`live_studio__*`） |

---

## 二、本仓插件清单与设计文档导航

### 2.1 核心通用能力插件（4 个）

| npm 包名 | 目录 | 暴露服务键 | 强依赖 (`inject`) | 可选软探测 (`ctx.get(..., true)`) | 插件表 | 设计规范 |
|---|---|---|---|---|---|---|
| `@elysia-ai/plugin-memory` | `plugins/plugin-memory/` | `ctx.memory` | `['db']` | `agent`、`identity`、`llm`、`webui` | `memory__entries`、`memory__extraction_cursors` | [61-plugin-memory.md](./61-plugin-memory.md) |
| `@elysia-ai/plugin-mcp` | `plugins/plugin-mcp/` | `ctx.mcp` | `['agent']` | `permissions`、`webui` | 0 张表 | [62-plugin-mcp.md](./62-plugin-mcp.md) |
| `@elysia-ai/plugin-tts` | `plugins/plugin-tts/` | `ctx.tts` | `['db']` | `audio`、`filters`、`commands`、`agent`、`webui` | `tts__channels` | [65-plugin-tts.md](./65-plugin-tts.md) |
| `@elysia-ai/tools-core` | `plugins/tools-core/` | —（注册核心工具） | `['agent']` | `permissions`、`memory`、`runtime`、`protocol` | 0 张表 | 见 Core 仓 `Elysia-AI/docs/40-modules/agent/433-tools-security-and-sandbox.md` |

### 2.2 IM 平台适配器（5 个）

| npm 包名 | 目录 | 协议/连接模式 | 设计与协议规范 |
|---|---|---|---|
| `@elysia-ai/adapter-onebot` | `plugins/adapter-onebot/` | OneBot v11 Forward WS / Reverse WS | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/adapter-telegram` | `plugins/adapter-telegram/` | Telegram Bot API（Long Polling / Webhook + 流式编辑） | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/adapter-discord` | `plugins/adapter-discord/` | Discord Gateway v10 + REST（心跳僵尸检测 + 流式编辑） | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/adapter-lark` | `plugins/adapter-lark/` | 飞书 / Lark 开放平台（WS 长连接 / Webhook + 交互卡片） | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |
| `@elysia-ai/adapter-satori` | `plugins/adapter-satori/` | Satori v1 适配器 + 跨进程双向联邦服务端/客户端 | `Elysia-AI/docs/40-modules/protocol/413-onebot-and-adapters.md` |

### 2.3 LLM Provider 与起步模板（3 个）

| npm 包名 | 目录 | 职责 |
|---|---|---|
| `@elysia-ai/llm-openai` | `plugins/llm-openai/` | OpenAI Responses / Chat Completions 流式 Provider（支持原生工具调用与兼容端点） |
| `@elysia-ai/llm-anthropic` | `plugins/llm-anthropic/` | Anthropic Messages 流式 Provider（支持 Prompt Caching 与扩展思考块） |
| `@elysia-ai/starter` | `apps/starter/` | 极简零代码起步模板工程（配合 `Elysia-AI/apps/cli` 一键启动） |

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
