# 62 · MCP 客户端与原子热替换插件（`@elysia-ai/plugin-mcp`）

> **所属层**：L6 官方通用能力插件（`Elysia-Plugins`）｜**npm 包**：`@elysia-ai/plugin-mcp`（`plugins/plugin-mcp/`）｜**暴露服务键**：`ctx.mcp`

---

## 一、一句话职责与设计定位

**一句话职责**：将外部 **Model Context Protocol (MCP)** 服务（支持本地 `stdio` 子进程与远程 `streamable_http` 两种传输协议）安全接入 `ctx.agent` 工具目录，通过**两阶段代际原子替换（Generational Atomic Swap）**保障热重载期间零半残工具列表，并严格守卫 `mcp__` 保留命名空间与宿主进程环境变量隔离。

**核心工程价值**：
- 将 MCP 传输层管理从 `@elysia-ai/agent` 剥离至 L6 插件，核心底座仅维护只读 `McpManagerApi` SPI 与命名空间校验红线；
- 支持单个 MCP 服务热重载与失败自动回滚（保留上一代健康工具快照），避免一个不稳定外部 MCP 服务拖垮整个 Agent 工具调用链路。

---

## 二、包归属、服务键与依赖边界

| 维度 | 规范定义 |
|---|---|
| **npm 包与路径** | `@elysia-ai/plugin-mcp`（`Elysia-Plugins/plugins/plugin-mcp/`，L6） |
| **对外服务键** | `ctx.mcp`（`McpPluginService`） |
| **强依赖（`inject`）** | `['agent'] as const`（启动时校验 `ctx.agent` 具备 `getToolRegistry()` 与 `attachMcpProvider()`） |
| **可选软探测与热重绑** | `ctx.get('permissions', true)`（**单一能力注册属主**：动态同步 `mcp:<serverId>` 与 `tool:mcp__<server>__<tool>` 能力节点）、`ctx.get('webui', true)`（注册 `mcp/listServers`、`mcp/inspectServers`（均为 `observer`）与 `mcp/reloadServer`、`mcp/setServerEnabled`（均为 `owner`）共 4 个 RPC），以及 `ctx.get('config', true)`（为 `mcp/setServerEnabled` 提供 `L0_HOT_READ` 零兄弟重启的 JSONC 持久化写回，并监听 `config/reconciled` 同步外部配置变更）。监听 `internal/service` 事件在 `permissions` / `webui` 延迟挂载或重载时自动重绑并释放旧句柄。 |
| **写入属主表（0 张）** | 纯配置驱动与运行态连接管理，**零数据库表** |
| **配置与命名空间安全铁律** | `McpConfigSchema`、`McpServerConfigSchema` 及所有 WebUI RPC 入参/出参 Schema 均启用 `.strict()`；核心 `ToolRegistry` 以 `MCP_QUALIFIED_TOOL_NAME_PATTERN` 强校验 `mcp__<server>__<tool>` 格式且仅允许持有合法 Cordis `Service`（`provide === 'mcp'`）的本插件注册，任何第三方插件伪造 `mcp__` 前缀工具一律以 `403 TOOL_GUARD_DENIED` 拒绝。 |

---

## 三、核心机制：双传输协议、两阶段原子替换与宿主安全隔离

### 3.1 支持的 MCP 传输协议

| 传输模式 | 适用场景 | 关键安全与稳定性保障 |
|---|---|---|
| `stdio` | 本地 CLI / Node / Python MCP 服务 | **严格宿主环境变量白名单**（`DEFAULT_STDIO_ENV_ALLOWLIST`，不继承 `OPENAI_API_KEY`、`ANTHROPIC_API_KEY`、`DATABASE_URL`、`ELYSIA_*` 等宿主秘钥，仅注入白名单基础变量 + 配置显式声明的 `env` 覆盖项）；停机时按 `stdin EOF -> SIGTERM -> SIGKILL`（POSIX 进程组 / Windows `taskkill /T /F`）阶梯清理防僵尸子进程。 |
| `streamable_http` | 远程或局域网 HTTP/SSE MCP 网关 | 接入 `@elysia-ai/kernel` L0 `validateOutboundUrl` DNS-Pinning SSRF 防护与动态请求头解析（`resolveHeaders`，支持按请求读取 `ctx.config.getSecret()` 并脱敏）；跨源重定向自动剥离敏感头、响应体硬上限 `4 MiB`、支持独立 `GET` SSE 服务端通知流（`405` 时优雅降级）。 |

### 3.2 两阶段代际原子替换与名称/护栏对齐

```mermaid
flowchart LR
  LOAD["重载 / 连接 serverId\n(generation = N + 1)"] --> DISCOVER["拉取 tools/list\n校验名称与 JSON Schema"]
  DISCOVER --> VALID{"全部工具合法且无冲突?"}
  VALID -->|"是"| COMMIT["在安全回合边界原子切换 ToolRegistry\n并回收代际 N 旧工具句柄"]
  VALID -->|"否"| ROLLBACK["保持代际 N 完整在线\n返回 rolledBack=true + issues 列表"]
```

- **零真空窗口与回合边界延迟提交**：在新一代（`N + 1`）握手与全量工具校验通过之前，上一代（`N`）工具继续对外提供服务；若当前存在在途 Agent 回合（`beginTurn()` / `ctx.agent.isInActiveTurn()`），`notifications/tools/list_changed` 与 `reloadServer()` 仅完成 Phase 1 暂存（`hasPendingSwap(serverId) === true`），延后至安全回合边界由 `notifyTurnBoundary()` 原子提交，避免破坏在途工具调用；任一工具校验失败或冲突则整代回滚并保留上一代快照。
- **与核心正则契约严格对齐（`R6-N10c`）**：本插件直接从 `@elysia-ai/agent` 导入权威常量 `MCP_SERVER_ID_PATTERN`（`/^[a-z0-9][a-z0-9_-]{0,31}$/` 且禁止 `__`）与 `MCP_RAW_TOOL_NAME_PATTERN`（`/^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,95}$/`，支持如 `ns:read_file` 的冒号命名空间原始工具名），与核心 `ToolRegistry` 的 `MCP_QUALIFIED_TOOL_NAME_PATTERN`（`/^mcp__[a-z0-9](?:[a-z0-9-]|_(?!_)){0,31}(?<!_)__[a-zA-Z0-9][a-zA-Z0-9._:-]{0,95}$/`，总长上限 `128`）完全一致；非法字符或含空格工具名在 Phase 1 即被拦截回滚。
- **核心工具管线严格护栏**：所有 MCP 工具编译为 Zod v4 入参 Schema 并统一受核心 `ToolExecutionPipeline`（G1 入参校验 → G2 `tools/pre-execute` 单调护栏与 `ctx.permissions` 实时鉴权 → G3 审批流 → G4 带超时与 `AbortSignal` 执行）约束；风险与审批基线由 MCP `annotations` 派生：`readOnlyHint && !destructiveHint` 为 `low` / `never` / 可并发，`destructiveHint` 为 `high` / `auto`，其余默认 `medium` / `auto`。
- **单一权限能力注册属主（无 `bot-agent` 重复镜像）**：`@elysia-ai/plugin-mcp` 是动态 MCP 能力点的**唯一注册属主**——监听 `toolRegistry.onChange(...)` 与 `internal/service`（`permissions`），自动向 `ctx.permissions` 同步注册 `mcp:<serverId>` 与每个工具的 `tool:mcp__<server>__<tool>`（`defaultTier: 'admin'`，后者继承 `mcp:<serverId>`），并在服务卸载、工具下线或 `permissions` 重载时自动经 `Disposable` 精准撤销；核心 `@elysia-ai/bot-agent` 不再重复镜像 MCP 能力，杜绝重复注册冲突与热重载残留。

### 3.3 WebUI RPC、工具字段内省与 `L0` 零干扰单服务启停

- **WebUI 控制面 RPC（命名空间 `mcp`，全部启用 `.strict()` 校验）**：
  - `mcp/listServers`（`access: 'observer'`，`requiresServices: ['mcp']`，入参 `z.object({}).strict().prefault({})`）：返回 `{ servers: McpServerStatus[] }`（每项含 `id`、`state`、`generation`、`toolCount`、`lastError?`）；
  - `mcp/inspectServers`（`access: 'observer'`，`requiresServices: ['mcp']`，入参 `z.object({}).strict().prefault({})`）：面向 `@elysia-ai/plugin-mcp` 专属页面的 **`McpInspectorPanel`（MCP 服务与工具检查器）**，返回**全部已配置 MCP 服务（含 `enabled: false` 的已停用项）**的结构化内省视图 `{ servers: McpInspectedServer[] }`——每项包含 `id`、`enabled`、`transport`（`'stdio' | 'streamable_http'`）、已剥离查询串与敏感凭据的只读 `targetSummary`、实时连接态 `state`、`generation`、`toolCount`、`lastError?` 以及当前生效代际的工具清单 `tools[]`（含 `qualifiedName`、`rawName`、`description`、`riskLevel`、`isReadOnly` 与从原始 JSON Schema `properties`/`required` 提取的结构化字段表 `params: { name, type, required, description?, enumValues? }[]`）；
  - `mcp/setServerEnabled`（`access: 'owner'`，`requiresServices: ['mcp']`，入参 `{ serverId: string, enabled: boolean }`）：一键启停单个 MCP 服务。得益于 `@elysia-ai/agent` 中 `McpServerConfigSchema.shape.enabled` 显式标记为 `reloadTier: 'L0'`（`HotReloadLevel.L0_HOT_READ`），通过 `ctx.config.patch` 持久化更新 `elysia.config.json` 中对应 `servers[i].enabled` 时**绝不触发 `plugin-mcp` 的 L1 整插件卸载重挂**——其他健康的兄弟 MCP 服务保持原连接零中断，仅目标 `serverId` 立即建立连接或优雅断开并从 `ToolRegistry` 摘除工具；
  - `mcp/reloadServer`（`access: 'owner'`，`requiresServices: ['mcp']`，入参 `{ serverId: string }`）：触发指定 MCP 服务的两阶段代际原子热替换，返回 `{ ok: true, serverId, generation, previousGeneration, toolCount }` 或 `{ ok: false, serverId, attemptedGeneration, activeGeneration, rolledBack: true, issues }`。
- **MCP Apps 沙箱协同**：外部 MCP 工具返回 `ui://` 资源声明时，由核心 `@elysia-ai/webui` 以严格沙箱 `iframe`（Mode A：无同源权限、消息经 `postMessage` 桥接鉴权）渲染；所有敏感调用、单服务启停（`mcp/setServerEnabled`）与服务重载（`mcp/reloadServer`）强制要求 `owner` 权限。

---

## 四、核心配置 Schema 与服务 API

`McpConfigSchema` 与 `McpServerConfigSchema` 定义于 `@elysia-ai/agent` 且均启用 `.strict()`（拒绝未知配置键），本插件直接复用并对外暴露 `Config = McpConfigSchema`：

```ts
import { Context, Service } from '@elysia-ai/kernel'
import {
  type McpConfig,
  McpConfigSchema,
  type McpManagerApi,
  type McpServerStatus,
  type McpSwapResult,
} from '@elysia-ai/agent'

export interface McpInspectedToolParam {
  readonly name: string
  readonly type: string
  readonly required: boolean
  readonly description?: string
  readonly enumValues?: readonly string[]
}

export interface McpInspectedTool {
  readonly qualifiedName: string
  readonly rawName: string
  readonly description: string
  readonly riskLevel: 'low' | 'medium' | 'high' | 'critical'
  readonly isReadOnly: boolean
  readonly params: readonly McpInspectedToolParam[]
  readonly rawInputSchema: Readonly<Record<string, unknown>>
}

export interface McpInspectedServer {
  readonly id: string
  readonly enabled: boolean
  readonly transport: 'stdio' | 'streamable_http'
  readonly targetSummary: string
  readonly state: McpServerStatus['state']
  readonly generation: number
  readonly toolCount: number
  readonly lastError?: string
  readonly tools: readonly McpInspectedTool[]
}

export interface McpPluginServiceApi extends McpManagerApi {
  listServers(): readonly McpServerStatus[]
  inspectServers(): readonly McpInspectedServer[]
  setServerEnabled(serverId: string, isEnabled: boolean): Promise<McpInspectedServer>
  hasPendingSwap(serverId: string): boolean
  reloadServer(serverId: string): Promise<McpSwapResult>
  beginTurn(): () => void
  notifyTurnBoundary(): Promise<readonly McpSwapResult[]>
  shutdownAll(options?: { readonly graceMs?: number }): Promise<void>
}

declare module '@elysia-ai/kernel' {
  interface Context {
    mcp: McpPluginServiceApi
  }
}

export class McpPluginService extends Service {
  static readonly provide = 'mcp' as const
  static readonly inject = ['agent'] as const
  static readonly Config = McpConfigSchema

  private readonly pluginConfig: McpConfig

  constructor(ctx: Context, config: McpConfig) {
    super(ctx, McpPluginService.provide)
    this.pluginConfig = config
  }
}
```

---

## 五、关键验收场景

1. **原子替换零中断与正则对齐（`R6-N10c`）**：重载包含合法冒号工具名（如 `ns:read_file`）的 MCP 服务正常提交并同步注册 `tool:mcp__<server>__ns:read_file`；重载包含非法工具名（如含空格/感叹号）或非法 Schema 工具的 MCP 服务时，返回 `ok: false, rolledBack: true`，且上一代健康工具继续可被 Agent 调用；
2. **宿主秘钥零泄漏**：`stdio` MCP 子进程默认环境仅保留 `DEFAULT_STDIO_ENV_ALLOWLIST` 白名单变量，不包含父进程中的敏感 API Key，仅能看到显式声明的 `env` 覆盖项；
3. **顽固子进程零残留**：忽略 `stdin EOF` 与 `SIGTERM` 的 `stdio` 子进程在宽限超时后被 `SIGKILL`（Windows 为 `taskkill /T /F`）强制回收；
4. **命名空间防伪造与单一能力属主**：非 `provide === 'mcp'` 的普通插件尝试注册 `mcp__fake__exec` 工具时被核心 `ToolRegistry` 直接以 `403 TOOL_GUARD_DENIED` 拦截；卸载或重载 `plugin-mcp` 时 `mcp:*` 与 `tool:mcp__*` 能力点完整回收，无 `bot-agent` 重复镜像残留。
