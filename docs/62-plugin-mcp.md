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
| **强依赖（`inject`）** | `['agent'] as const` |
| **可选软探测** | `ctx.get('permissions', true)`（动态镜像 `mcp:<serverId>` 与 `tool:mcp__<server>__<tool>` 能力节点）、`ctx.get('webui', true)`（注册 `mcp/listServers`（`observer`）与 `mcp/reloadServer`（`owner`）RPC） |
| **写入属主表（0 张）** | 纯配置驱动与运行态连接管理，**零数据库表** |
| **命名空间安全铁律** | 核心 `ToolRegistry` 强校验 `mcp__<server>__<tool>` 格式且仅允许持有合法 Cordis `Service`（`provide === 'mcp'`）的本插件注册，任何非 MCP 第三方插件伪造 `mcp__` 前缀工具一律被拒绝。 |

---

## 三、核心机制：双传输协议、两阶段原子替换与宿主安全隔离

### 3.1 支持的 MCP 传输协议

| 传输模式 | 适用场景 | 关键安全与稳定性保障 |
|---|---|---|
| `stdio` | 本地 CLI / Node / Python MCP 服务 | **严格宿主环境变量白名单**（不继承 `OPENAI_API_KEY` 等宿主秘钥，仅注入白名单基础变量 + 配置显式声明的 `env` 覆盖项）；停机时按 `stdin EOF -> SIGTERM -> SIGKILL` 阶梯清理防僵尸子进程。 |
| `streamable_http` | 远程或局域网 HTTP/SSE MCP 网关 | 接入 DNS-Pinning SSRF 防护与可插拔动态请求头解析（支持 `${secret:...}` 鉴权头脱敏）；严格限制响应体大小与超时预算。 |

### 3.2 两阶段代际原子替换（Generational Atomic Swap）

```mermaid
flowchart LR
  LOAD["重载 / 连接 serverId\n(generation = N + 1)"] --> DISCOVER["拉取 tools/list\n校验名称与 JSON Schema"]
  DISCOVER --> VALID{"全部工具合法且无冲突?"}
  VALID -->|"是"| COMMIT["原子切换 ToolRegistry 至代际 N+1\n并回收代际 N 旧工具句柄"]
  VALID -->|"否"| ROLLBACK["保持代际 N 完整在线\n返回 rolledBack=true + issues 列表"]
```

- **零真空窗口**：在新一代（`N + 1`）握手与全量工具 Schema 校验通过之前，上一代（`N`）工具继续对外提供服务；若任一工具校验失败或握手超时，自动回滚并保留上一代快照。
- **动态权限镜像**：每当某 MCP 服务完成原子提交，自动同步向 `ctx.permissions` 注册 `mcp:<serverId>` 与每个工具的 `tool:mcp__<server>__<tool>` 能力（默认分级 `admin`，严格收口外部工具执行面），并在服务卸载或工具下线时自动通过 `Disposable` 撤销。

### 3.3 与 MCP Apps（Mode A / Mode B）的协同边界

- 外部 MCP 工具返回 `ui://` 资源声明时，由核心 `@elysia-ai/webui` 以严格沙箱 `iframe`（Mode A：无同源权限、消息经 `postMessage` 桥接鉴权）渲染；
- 所有敏感调用与服务重载（`mcp/reloadServer`）强制要求 `owner` 权限。

---

## 四、核心配置 Schema 与服务 API

```ts
import { z } from 'zod'
import { Context, Service } from '@elysia-ai/kernel'
import {
  type McpConfig,
  McpConfigSchema,
  type McpManagerApi,
  type McpServerStatus,
  type McpSwapResult,
} from '@elysia-ai/agent'

export interface McpPluginServiceApi extends McpManagerApi {
  listServers(): readonly McpServerStatus[]
  reloadServer(serverId: string): Promise<McpSwapResult>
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

1. **原子替换零中断**：重载包含非法 Schema 工具的 MCP 服务时，返回 `ok: false, rolledBack: true`，且上一代健康工具继续可被 Agent 调用；
2. **宿主秘钥零泄漏**：`stdio` MCP 子进程默认环境不包含父进程中的敏感 API Key，仅能看到显式声明的 `env` 覆盖项；
3. **顽固子进程零残留**：忽略 `stdin EOF` 与 `SIGTERM` 的 `stdio` 子进程在宽限超时后被 `SIGKILL` 强制回收；
4. **命名空间防伪造**：非 `provide === 'mcp'` 的普通插件尝试注册 `mcp__fake__exec` 工具时被核心 `ToolRegistry` 直接拦截。
