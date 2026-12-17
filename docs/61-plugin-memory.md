# 61 · 四维长期记忆插件（`@elysia-ai/plugin-memory`）

> **所属层**：L6 官方通用能力插件（`Elysia-Plugins`）｜**npm 包**：`@elysia-ai/plugin-memory`（`plugins/plugin-memory/`）｜**暴露服务键**：`ctx.memory`

---

## 一、一句话职责与设计定位

**一句话职责**：为 Elysia-AI 提供按 **`global` / `guild` / `channel` / `user`** 四个物理隔离维度存储的持久化长期记忆系统，覆盖**召回检索、回合后增量提炼（`MemoryExtractor`）、周期性去重整合（`DreamConsolidator`）**、**跨平台用户合并重绑**以及 **WebUI 只读数据浏览与管理面板**。

**为何拆出核心底座（L6 插件化）**：
- 核心 `@elysia-ai/agent` 仅保留轻量 `MemoryServiceApi` / `MemoryProviderBundle` SPI 契约与 `ctx.agent.attachMemoryProvider(...)` 挂载点，核心数据库收敛为 **12 张核心表**（零闲置记忆表）；
- 不需要长期记忆的轻量指令 Bot 无需承担额外表结构与定时提炼开销；启用本插件后自动注册 `plugin:memory` 迁移，并向 `@elysia-ai/plugin-tools-core` 延迟暴露 `core.memory_recall` / `core.memory_save` 工具。

---

## 二、包归属、服务键与依赖边界

| 维度 | 规范定义 |
|---|---|
| **npm 包与路径** | `@elysia-ai/plugin-memory`（`Elysia-Plugins/plugins/plugin-memory/`，L6） |
| **对外服务键** | `ctx.memory`（`MemoryPluginService`） |
| **强依赖（`inject`）** | `['db'] as const` |
| **可选软探测与热重绑** | `ctx.get('agent', true)`（调用 `attachMemoryProvider` 挂载 `MemoryService` / `MemoryExtractor` / `DreamConsolidator`）、`ctx.get('identity', true)`（注册命名监听器 `plugin-memory:entries` 同步重绑个人记忆）、`ctx.get('llm', true)`（驱动 LLM 候选记忆提炼）、`ctx.get('webui', true)`（注册 `memory__entries` 与 `memory__extraction_cursors` 只读 Data Explorer 表；`MemoryPage` 的 `agent/listMemories` 与 `agent/updateMemory` RPC 由 Core `@elysia-ai/webui` 软探测 `ctx.agent.memory` 提供）。同时监听 `internal/service` 事件实现 `agent` / `identity` / `webui` 延迟挂载与热重载自动重绑。 |
| **写入属主表（2 张）** | `memory__entries`、`memory__extraction_cursors`（迁移 Scope：`plugin:memory`，含 `0001_init_memory` 与 `0002_backfill_memory_visibility`） |
| **安全与隐私铁律** | 严格区分 `group` / `channel` / `direct` 场景，并在 SQL 层通过原生 `visibility` 列（`'private' \| 'public'`）物理隔离：**群聊与频道（`group` / `channel`）召回强制 `allowPrivate = false`，严禁读入任何 `visibility = 'private'` 的个人 `user` 记忆**（`user` 命名空间默认 fail-closed 为 `'private'`），杜绝私人对话串入公共群聊与直播间。 |

---

## 三、核心机制：四维隔离、增量提炼、Dream 整合与身份合并重绑

### 3.1 四维命名空间隔离模型

| `namespace_type` | `namespace_id` 约定 | 典型语义 | 默认 `visibility` 与场景可见性 |
|---|---|---|---|
| `global` | `'*'`（常量 `GLOBAL_NAMESPACE_ID = '*'`；`validateNamespaceCoordinate` 强校验并拒绝非 `'*'` 值，抛出 `AGENT_MEMORY_INVALID_NAMESPACE`） | Bot 全局人设、通用知识与跨群公开共识 | 默认 `'public'`；私聊 / 群聊 / 直播间均可读（仅管理员会话可提炼写入） |
| `guild` | `<platform>:<guildId>` | 单个群组 / 社区的公共规则、群梗与项目背景 | 默认 `'public'`；仅本群及下属频道可读 |
| `channel` | `<platform>:<channelId>` | 单个子频道或直播间会话上下文 | 默认 `'public'`；仅本频道可读 |
| `user` | `<unifiedUserId>` | 跨平台归并后的个人偏好与私密记忆 | 默认 `'private'`（fail-closed）；私聊（`direct`）允许 `allowPrivate = true`，公共群聊与频道仅可召回显式标记 `visibility = 'public'` 的条目 |

- **原生 `visibility` 列隔离（无前缀编码）**：记忆可见性直接持久化于 `memory__entries.visibility` 列（`CHECK (visibility IN ('private', 'public'))`），召回（`recall`）与列表查询（`list`）在未显式授权 `allowPrivate: true` 时直接下推 SQL 谓词 `WHERE visibility = 'public'`，不再依赖旧版 `content` 文本 `[visibility:public]\n` 前缀编码；历史库升级时由 `0002_backfill_memory_visibility` 幂等回填列值并剥离旧前缀。

### 3.2 回合后提炼（`MemoryExtractor`）与游标推进

```mermaid
flowchart LR
  TE["agent/turn-end 事件"] --> CUR["读取 memory__extraction_cursors\n(last_extracted_seq)"]
  CUR --> DELTA["拉取新增 agent_events 增量片段"]
  DELTA --> LLM["ctx.llm / 自定义 extractor\n提取候选 fact / preference / rule / episode"]
  LLM --> DEDUP["置信度过滤 + 命名空间写保护"]
  DEDUP --> SAVE["upsert 写入 memory__entries\n并原子推进 last_extracted_seq"]
```

- **幂等原子增量游标**：`memory__extraction_cursors` 通过 `CHECK (last_extracted_seq >= 0)` 约束合法序号，并在 `createDbBackedCursorStore()` 中以原子 `INSERT ... ON CONFLICT (session_id) DO UPDATE SET last_extracted_seq = ..., updated_at = ... WHERE memory__extraction_cursors.last_extracted_seq < targetSeq` 单调推进游标（SQLite 与 PostgreSQL 16 均原生支持），避免并发回退且在进程重启后从断点继续；
- **防泄漏优雅停机**：`ctx.effect` 清理回调在停机时于 `shutdownDrainMs` 预算内等待在途提炼任务落盘，并销毁全部周期定时器，确保零悬挂 timer。

### 3.3 周期性 Dream 整合（`DreamConsolidator`）

- 按 `dreamSweepIntervalMs`（默认 6 小时）周期扫描 `memory__entries`，严格按 `(visibility, category)` 分区执行相对日期归一化、同义条目合并、过时低置信度衰减清理与容量上限裁剪（绝不将 `private` 与 `public` 记忆混并）；
- 支持通过 `ctx.memory.dream.runDream()`（单命名空间或全量）及 `ctx.memory.dream.runForNamespace(coord)` 手动触发整合，供运维排查与测试验证。

### 3.4 跨平台身份合并重绑（`R4-N12` / `R6-N18.5` / `R6-N18.10` 幂等与 Fail-Closed 保障）

- 当 `ctx.identity` 通过 `redeemBindCode()` 或 `migratePlatformDomain()` 将旧影子用户 `fromUserId` 合并到主用户 `toUserId` 时，本插件向 `ctx.identity.onUsersMerged(handler, 'plugin-memory:entries')` 注册具名重绑监听器（并与 `identity/users-merged` 事件经 `WeakSet` 去重），在事务内将 `memory__entries` 中 `(namespace_type = 'user', namespace_id = fromUserId)` 的记录迁移至 `toUserId`；
- **未初始化可重试错误（`R6-N18.10`）**：若合并回调在 `MemoryPluginService` 尚未完成初始化时触发，处理器显式抛出 `ElysiaError`（`code: 'MEMORY_NOT_INITIALIZED'`、`domain: 'agent'`、`httpStatus: 503`、**`retryable: true`**），拒绝静默吞错；
- **持久化失败登记**：单次重绑失败会被核心 `ctx.identity` 捕获并写入独立核心表 **`identity_rebind_failures`**（`listener_name = 'plugin-memory:entries'`、`status IN ('pending', 'resolved')`，通过 `(listener_name, pairs_fingerprint) WHERE status = 'pending'` 唯一索引幂等去重，跨重启保留）。

> [!IMPORTANT]
> **运维重试操作指引（`R6-N18.5` / `R6-N18.10`）**：
> - 由于 `plugin-memory:entries` 监听器由 `@elysia-ai/plugin-memory` 在 Worker 运行时动态注册，离线 CLI 命令 `elysia identity rebind-failures --retry` 仅装配核心服务而不加载外部 L6 插件；执行该离线命令时，`ctx.identity.retryPendingRebinds()` 会按 **Fail-Closed** 原则**刻意跳过并保留** `plugin-memory:entries` 的 `pending` 失败记录（列于 `skippedMissingListenerIds`），防止在未实际迁移 `memory__entries` 的情况下误标为 `resolved`。
> - 运维处理 `plugin-memory:entries` 待重试记录时，**必须在 Worker 守护进程运行且已加载 `@elysia-ai/plugin-memory` 的状态下**，通过 WebUI Owner RPC **`identity/retryRebindFailures`**（或进程内 `ctx.identity.retryPendingRebinds()` / `ctx.identity.rebindMergedUsers({ mergedPairs })`）触发幂等重放；离线 CLI 仅用于检查待处理列表或重试核心内置监听器。

---

## 四、核心配置 Schema 与服务 API

```ts
import { z } from 'zod'
import { Context, Service } from '@elysia-ai/kernel'
import {
  type DreamConsolidatorApi,
  DreamConfigSchema,
  type MemoryExtractorApi,
  ExtractionConfigSchema,
  type MemoryServiceApi,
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
  .strict()
  .prefault({})

export type MemoryPluginConfig = z.infer<typeof MemoryPluginConfigSchema>

export interface MemoryPluginServiceApi {
  readonly service: MemoryServiceApi
  readonly extractor: MemoryExtractorApi
  readonly dream: DreamConsolidatorApi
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

全部 DDL 遵循零跨写入域物理外键约束，通过 `@elysia-ai/database` 的 `getDialectColumnTypes(dialect)` 统一生成跨方言列类型（SQLite 为 `INTEGER` / `REAL` / `TEXT`，PostgreSQL 16 为 `BIGINT` / `DOUBLE PRECISION` / `SMALLINT` / `JSONB`）：

- **`0001_init_memory`**：创建 `memory__entries`、`memory__extraction_cursors` 及全部约束与索引；
- **`0002_backfill_memory_visibility`**：幂等扫描历史条目中遗留的 `[visibility:private]\n` / `[visibility:public]\n` 正文前缀，将其规范回填至原生 `visibility` 列并从 `content` 中干净剥离，彻底移除前缀编码。

```sql
-- 0001_init_memory（SQLite 视图；PostgreSQL 16 下 confidence 为 DOUBLE PRECISION，时间戳与游标列为 BIGINT）
CREATE TABLE IF NOT EXISTS memory__entries (
  id                TEXT PRIMARY KEY,
  namespace_type    TEXT NOT NULL CHECK (namespace_type IN ('global', 'guild', 'channel', 'user')),
  namespace_id      TEXT NOT NULL,
  category          TEXT NOT NULL CHECK (category IN ('fact', 'preference', 'rule', 'summary', 'episode')),
  title             TEXT NOT NULL,
  content           TEXT NOT NULL,
  visibility        TEXT NOT NULL DEFAULT 'private' CHECK (visibility IN ('private', 'public')),
  confidence        REAL NOT NULL DEFAULT 0.8 CHECK (confidence >= 0 AND confidence <= 1),
  source_session_id TEXT,
  last_recalled_at  INTEGER,
  created_at        INTEGER NOT NULL,
  updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_memory__entries_ns
  ON memory__entries(namespace_type, namespace_id, category);

CREATE INDEX IF NOT EXISTS idx_memory__entries_ns_vis
  ON memory__entries(namespace_type, namespace_id, visibility, category);

CREATE INDEX IF NOT EXISTS idx_memory__entries_updated
  ON memory__entries(namespace_type, namespace_id, updated_at DESC);

CREATE TABLE IF NOT EXISTS memory__extraction_cursors (
  session_id         TEXT PRIMARY KEY,
  last_extracted_seq INTEGER NOT NULL CHECK (last_extracted_seq >= 0),
  updated_at         INTEGER NOT NULL
);
```

---

## 六、关键验收场景

1. **四维隔离与原生可见性红线**：同一用户私聊写入 `user` 命名空间（默认 `visibility = 'private'`）的个人偏好，在公共群聊或 B 站直播间触发记忆召回时由 SQL 层 `visibility = 'public'` 与域层双重拦截，返回条数为 0，绝不串台泄漏；同时 `global` 维度严格只接受 `namespace_id = '*'`；
2. **双库契约与迁移一致**：`plugin:memory` 的 `0001_init_memory` 与 `0002_backfill_memory_visibility` 迁移在 SQLite WAL 与 PostgreSQL 16 中 100% 通过校验，历史 `[visibility:public]\n` / `[visibility:private]\n` 前缀无损迁移且不污染 Core 的 12 张核心表；
3. **身份合并无孤儿与 Fail-Closed 重放**：跨平台绑定触发 `identity/users-merged` 后，旧 `userId` 下的记忆全部重绑至主 `userId`；未初始化时抛出 `MEMORY_NOT_INITIALIZED`（`retryable: true`）并落盘 `identity_rebind_failures`，离线 CLI 跳过保留 `pending`，运行态调用 `identity/retryRebindFailures` 幂等完成重绑；
4. **WebUI 端到端管理**：Playwright E2E 验证 `MemoryPage`（Core `agent/listMemories` & `agent/updateMemory` RPC）与 Data Explorer（`memory__entries`、`memory__extraction_cursors`）的分页列表、筛选、创建、编辑与删除全链路闭环。
