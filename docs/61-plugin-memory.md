# 61 · 四维长期记忆插件（`@elysia-ai/plugin-memory`）

> **所属层**：L6 官方通用能力插件（`Elysia-Plugins`）｜**npm 包**：`@elysia-ai/plugin-memory`（`plugins/plugin-memory/`）｜**暴露服务键**：`ctx.memory`

---

## 一、一句话职责与设计定位

**一句话职责**：为 Elysia-AI 提供按 **`global` / `guild` / `channel` / `user`** 四个物理隔离维度存储的持久化长期记忆系统，覆盖**召回检索、回合后增量提炼（`MemoryExtractor`）、周期性去重整合（`DreamConsolidator`）**、**跨平台用户合并重绑**以及 **WebUI 只读数据浏览与管理面板**。

**为何拆出核心底座（L6 插件化）**：
- 核心 `@elysia-ai/agent` 仅保留轻量 `AgentMemoryStore` SPI 契约与 `ctx.agent.attachMemoryProvider(...)` 挂载点，核心数据库收敛为 **11 张核心表**（零闲置记忆表）；
- 不需要长期记忆的轻量指令 Bot 无需承担额外表结构与定时提炼开销；启用本插件后自动注册 `plugin:memory` 迁移，并向 `@elysia-ai/tools-core` 延迟暴露 `core.memory_recall` / `core.memory_save` 工具。

---

## 二、包归属、服务键与依赖边界

| 维度 | 规范定义 |
|---|---|
| **npm 包与路径** | `@elysia-ai/plugin-memory`（`Elysia-Plugins/plugins/plugin-memory/`，L6） |
| **对外服务键** | `ctx.memory`（`MemoryPluginService`） |
| **强依赖（`inject`）** | `['db'] as const` |
| **可选软探测** | `ctx.get('agent', true)`（调用 `attachMemoryProvider` 挂载 `MemoryService`）、`ctx.get('identity', true)`（监听 `onUsersMerged` 同步重绑个人记忆）、`ctx.get('llm', true)`（驱动 LLM 候选记忆提炼）、`ctx.get('webui', true)`（注册只读 Data Explorer 表与 MemoryPage RPC） |
| **写入属主表（2 张）** | `memory__entries`、`memory__extraction_cursors`（迁移 Scope：`plugin:memory`） |
| **安全与隐私铁律** | 严格区分 `group` / `direct` 场景：**群聊（`group`）召回严禁读入任何单人私有 `user` 命名空间**（除非显式声明的公开跨平台身份画像策略），杜绝私人对话串入公共群聊与直播间。 |

---

## 三、核心机制：四维隔离、增量提炼、Dream 整合与身份合并重绑

### 3.1 四维命名空间隔离模型

| `namespace_type` | `namespace_id` 约定 | 典型语义 | 场景可见性 |
|---|---|---|---|
| `global` | `'global'` | Bot 全局人设、通用知识与跨群公开共识 | 私聊 / 群聊 / 直播间均可读 |
| `guild` | `<platform>:<guildId>` | 单个群组 / 社区的公共规则、群梗与项目背景 | 仅本群及下属频道可读 |
| `channel` | `<platform>:<channelId>` | 单个子频道或直播间会话上下文 | 仅本频道可读 |
| `user` | `<unifiedUserId>` | 跨平台归并后的个人偏好与私密记忆 | 默认仅私聊（`direct`）可见，公共群聊严格隔离 |

### 3.2 回合后提炼（`MemoryExtractor`）与游标推进

```mermaid
flowchart LR
  TE["agent/turn-end 事件"] --> CUR["读取 memory__extraction_cursors\n(last_extracted_seq)"]
  CUR --> DELTA["拉取新增 agent_events 增量片段"]
  DELTA --> LLM["ctx.llm / 自定义 extractor\n提取候选 fact / preference / rule / episode"]
  LLM --> DEDUP["置信度过滤 + 命名空间写保护"]
  DEDUP --> SAVE["upsert 写入 memory__entries\n并原子推进 last_extracted_seq"]
```

- **幂等增量游标**：`memory__extraction_cursors` 记录每条 `session_id` 已提炼到的最大事件序号，进程重启后从断点继续，不重复消费历史回合；
- **防泄漏优雅停机**：`ctx.effect` 清理回调在停机时于 `shutdownDrainMs` 预算内等待在途提炼任务落盘，并销毁全部周期定时器，确保零悬挂 timer。

### 3.3 周期性 Dream 整合（`DreamConsolidator`）

- 按 `dreamSweepIntervalMs`（默认 6 小时）周期扫描 `memory__entries`，执行同义条目合并、过时低置信度衰减清理与摘要压缩；
- 支持通过 `ctx.memory.dream.runDream()`（单命名空间或全量）及 `ctx.memory.dream.runForNamespace(coord)` 手动触发整合，供运维排查与测试验证。

### 3.4 跨平台身份合并重绑（`R4-N12` 幂等保障）

- 当 `ctx.identity` 通过 `redeemBindCode()` 或 `migratePlatformDomain()` 将旧影子用户 `fromUserId` 合并到主用户 `toUserId` 时，本插件直接挂载 `ctx.identity.onUsersMerged(...)` 钩子，将 `memory__entries` 中 `(namespace_type = 'user', namespace_id = fromUserId)` 的记录迁移至 `toUserId`；
- 若单次回调因插件未初始化或瞬时数据库故障失败，异常会显式捕获并记录于 `rebindFailures` 及核心表 `scheduled_jobs`（`plugin_id = 'core:identity-rebind'`，跨重启保留），运维可通过 `ctx.identity.rebindMergedUsers({ mergedPairs: [{ fromUserId, toUserId, platformUid }] })`、`ctx.identity.retryPendingRebinds()`、CLI 命令 `elysia identity rebind-failures --retry` 或 WebUI Owner RPC `identity/retryRebindFailures` 幂等重试，杜绝静默孤儿记忆。

---

## 四、核心配置 Schema 与服务 API

```ts
import { z } from 'zod'
import { Context, Service } from '@elysia-ai/kernel'
import {
  DreamConfigSchema,
  ExtractionConfigSchema,
  MemoryServiceConfigSchema,
} from '@elysia-ai/agent'

export const MemoryPluginConfigSchema = z
  .object({
    recall: MemoryServiceConfigSchema.prefault({}),
    extraction: ExtractionConfigSchema.prefault({}),
    dream: DreamConfigSchema.prefault({}),
    dreamSweepIntervalMs: z.number().int().min(10).default(6 * 60 * 60 * 1_000),
    shutdownDrainMs: z.number().int().min(0).default(5_000),
  })
  .prefault({})

export type MemoryPluginConfig = z.infer<typeof MemoryPluginConfigSchema>

export interface MemoryPluginServiceApi {
  readonly service: unknown
  readonly extractor: unknown
  readonly dream: unknown
}

declare module '@elysia-ai/kernel' {
  interface Context {
    memory: MemoryPluginServiceApi
  }
}

export class MemoryPluginService extends Service {
  static readonly provide = 'memory' as const
  static readonly inject = ['db'] as const
  static readonly Config = MemoryPluginConfigSchema

  private readonly pluginConfig: MemoryPluginConfig

  constructor(ctx: Context, config: MemoryPluginConfig) {
    super(ctx, MemoryPluginService.provide)
    this.pluginConfig = config
  }
}
```

---

## 五、插件专属 Kysely 表结构（Migration Scope: `plugin:memory`）

全部 DDL 遵循零跨写入域物理外键约束，同时兼容 SQLite（`INTEGER` / `REAL`）与 PostgreSQL 16（`BIGINT` / `DOUBLE PRECISION`）：

```sql
CREATE TABLE IF NOT EXISTS memory__entries (
  id                TEXT PRIMARY KEY,
  namespace_type    TEXT NOT NULL CHECK (namespace_type IN ('global', 'guild', 'channel', 'user')),
  namespace_id      TEXT NOT NULL,
  category          TEXT NOT NULL CHECK (category IN ('fact', 'preference', 'rule', 'summary', 'episode')),
  title             TEXT NOT NULL,
  content           TEXT NOT NULL,
  confidence        REAL NOT NULL DEFAULT 0.8,
  source_session_id TEXT,
  last_recalled_at  INTEGER,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_memory__entries_ns
  ON memory__entries(namespace_type, namespace_id, category);

CREATE INDEX IF NOT EXISTS idx_memory__entries_updated
  ON memory__entries(namespace_type, namespace_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS memory__extraction_cursors (
  session_id         TEXT PRIMARY KEY,
  last_extracted_seq INTEGER NOT NULL,
  updated_at         INTEGER NOT NULL
);
```

---

## 六、关键验收场景

1. **四维隔离红线**：同一用户私聊写入 `user` 命名空间的个人偏好，在公共群聊或 B 站直播间触发记忆召回时返回条数为 0，绝不串台泄漏；
2. **双库契约一致**：`plugin:memory` 迁移在 SQLite WAL 与真实 PostgreSQL 16 中 100% 通过校验，且不污染 Core 的 11 张核心表；
3. **身份合并无孤儿**：跨平台绑定触发 `identity/users-merged` 后，旧 `userId` 下的记忆全部重绑至主 `userId`，且重复调用 `rebindMergedUsers` 严格幂等；
4. **WebUI 端到端管理**：Playwright E2E 验证 `MemoryPage` 的分页列表、筛选、创建、编辑与删除全链路闭环。
