/**
 * Official L6 Cordis service plugin (`McpPluginService` / `ctx.mcp`) for `@elysia-ai/plugin-mcp`.
 *
 * Strong dependency is strictly `['agent']`. Starts configured `stdio` and `streamable_http`
 * MCP servers, attaches {@link McpManager} onto `ctx.agent` via `attachMcpProvider()`, mirrors
 * dynamic `mcp:<serverId>` / `tool:mcp__*` capabilities onto optional `ctx.permissions`, and
 * exposes `mcp/listServers` (observer) & `mcp/reloadServer` (owner) RPCs on optional `ctx.webui`.
 */

import {
  DEFAULT_MCP_SHUTDOWN_GRACE_MS,
  type McpConfig,
  McpConfigSchema,
  type McpManagerApi,
  type McpServerStatus,
  type McpSwapResult,
  type ToolEntryMetadata,
} from '@elysia-ai/agent'
import {
  type Context,
  type Disposable,
  definePlugin,
  type PluginDefinition,
  Service,
} from '@elysia-ai/kernel'
import { z } from 'zod'
import { MCP_TOOL_NAME_PREFIX } from './atomic-swap.ts'
import type { McpHeaderResolver } from './http-transport.ts'
import { McpManager, type McpManagerConfigInput, type McpTransportFactory } from './manager.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-mcp`. */
export const MCP_PACKAGE_NAME = '@elysia-ai/plugin-mcp' as const

/** Authoritative Cordis service key exposed on `ctx.mcp`. */
export const MCP_SERVICE_KEY = 'mcp' as const

const MCP_LOGGER_SCOPE = 'plugin-mcp'
const MCP_EFFECT_LABEL = 'plugin-mcp:service'
const PERMISSIONS_SERVICE_KEY = 'permissions'
const WEBUI_SERVICE_KEY = 'webui'
const WEBUI_RPC_NAMESPACE = 'mcp'
const WEBUI_ACCESS_OBSERVER = 'observer' as const
const WEBUI_ACCESS_OWNER = 'owner' as const
const MCP_SERVER_CAPABILITY_PREFIX = 'mcp:'
const MCP_TOOL_CAPABILITY_PREFIX = 'tool:'
const ADMIN_DEFAULT_TIER = 'admin' as const

const EmptyInputSchema = z.object({}).strict().prefault({})
const ReloadServerInputSchema = z.object({ serverId: z.string().trim().min(1) }).strict()

const ServerStatusOutputSchema = z
  .object({
    id: z.string(),
    state: z.string(),
    generation: z.number().int(),
    toolCount: z.number().int(),
    lastError: z.string().optional(),
  })
  .strict()

const ListServersOutputSchema = z
  .object({
    servers: z.array(ServerStatusOutputSchema),
  })
  .strict()

const SwapIssueOutputSchema = z
  .object({
    code: z.string(),
    toolName: z.string(),
    qualifiedName: z.string().optional(),
    reason: z.string(),
  })
  .strict()

const ReloadServerOutputSchema = z.discriminatedUnion('ok', [
  z
    .object({
      ok: z.literal(true),
      serverId: z.string(),
      generation: z.number().int(),
      previousGeneration: z.number().int(),
      toolCount: z.number().int(),
    })
    .strict(),
  z
    .object({
      ok: z.literal(false),
      serverId: z.string(),
      attemptedGeneration: z.number().int(),
      activeGeneration: z.number().int(),
      rolledBack: z.literal(true),
      issues: z.array(SwapIssueOutputSchema),
    })
    .strict(),
])

/** Minimal structural PermissionService seam softly probed via `ctx.get('permissions', true)`. */
export interface PermissionsMcpSeam {
  registerCapability?(spec: {
    readonly id: string
    readonly description: string
    readonly defaultTier: 'owner' | 'admin' | 'member' | 'guest'
    readonly inherits?: readonly string[]
  }): Disposable
  listCapabilities?(): readonly { readonly id: string }[]
}

/** Minimal structural WebUI RPC seam softly probed via `ctx.get('webui', true)`. */
export interface WebuiMcpRpcSeam {
  registerRpc?<TInput, TOutput>(spec: {
    readonly namespace: string
    readonly method: string
    readonly summary: string
    readonly access?: 'owner' | 'observer'
    readonly requiresServices?: readonly string[]
    readonly input: z.ZodType<TInput>
    readonly output: z.ZodType<TOutput>
    readonly handler: (input: TInput) => Promise<TOutput> | TOutput
  }): Disposable
}

/** Optional runtime seams accepted by {@link McpPluginService} and {@link createMcpPlugin}. */
export interface McpPluginRuntimeOptions {
  /** Custom transport factory overriding built-in `stdio` / `streamable_http` transports. */
  readonly transportFactory?: McpTransportFactory
  /** Dynamic HTTP header resolver for Streamable HTTP servers. */
  readonly resolveHeaders?: (serverId: string) => McpHeaderResolver | undefined
  /** Graceful transport shutdown timeout in milliseconds. */
  readonly shutdownGraceMs?: number
}

declare module '@elysia-ai/kernel' {
  interface Context {
    /** Official MCP server lifecycle & generational swap plugin service (`ctx.mcp`). */
    mcp: McpPluginService
  }
}

function isWebuiRpcSeam(value: unknown): value is WebuiMcpRpcSeam {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as WebuiMcpRpcSeam).registerRpc === 'function'
  )
}

function isPermissionsSeam(value: unknown): value is PermissionsMcpSeam {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as PermissionsMcpSeam).registerCapability === 'function'
  )
}

interface MirroredMcpCapSpec {
  readonly id: string
  readonly description: string
  readonly inherits?: readonly string[]
}

function collectDynamicMcpCapabilities(metadata: ToolEntryMetadata): readonly MirroredMcpCapSpec[] {
  if (!metadata.name.startsWith(MCP_TOOL_NAME_PREFIX)) return []
  const serverCap = metadata.requiredCapabilities.find((cap) =>
    cap.startsWith(MCP_SERVER_CAPABILITY_PREFIX),
  )
  const toolCap = metadata.requiredCapabilities.find((cap) =>
    cap.startsWith(MCP_TOOL_CAPABILITY_PREFIX),
  )
  const specs: MirroredMcpCapSpec[] = []
  if (serverCap !== undefined) {
    specs.push({
      id: serverCap,
      description: `Invoke MCP tools provided by server "${serverCap.slice(MCP_SERVER_CAPABILITY_PREFIX.length)}"`,
    })
  }
  if (toolCap !== undefined) {
    specs.push({
      id: toolCap,
      description: metadata.description,
      inherits: serverCap !== undefined ? [serverCap] : undefined,
    })
  }
  return specs
}

/**
 * Authoritative L6 MCP client service plugin mounted at `ctx.mcp`.
 */
export class McpPluginService extends Service implements McpManagerApi {
  /** Authoritative Cordis service key mounted at `ctx.mcp`. */
  static readonly provide = MCP_SERVICE_KEY
  /** Strong Cordis dependency (`permissions`, `webui`, and `config` are soft-probed). */
  static readonly inject = ['agent'] as const
  /** Synchronous Zod v4 plugin configuration schema. */
  static readonly Config = McpConfigSchema

  private readonly serviceCtx: Context
  private readonly config: McpConfig
  private readonly runtimeOptions: McpPluginRuntimeOptions
  private readonly mirroredCaps = new Map<string, Disposable>()

  private managerInstance: McpManager | null = null
  private detachWebuiRpcs: Disposable | null = null
  private isInitialized = false

  constructor(
    ctx: Context,
    rawConfig?: McpManagerConfigInput,
    runtimeOptions?: McpPluginRuntimeOptions,
  ) {
    super(ctx, McpPluginService.provide)
    this.serviceCtx = ctx
    this.config = McpConfigSchema.parse(rawConfig ?? {})
    this.runtimeOptions = runtimeOptions ?? {}
  }

  /** Underlying {@link McpManager} instance managing all configured MCP transports. */
  get manager(): McpManager {
    if (this.managerInstance === null) {
      throw new Error('McpPluginService has not been initialized yet')
    }
    return this.managerInstance
  }

  /** @inheritdoc */
  listServers(): readonly McpServerStatus[] {
    return this.manager.listServers()
  }

  /** @inheritdoc */
  hasPendingSwap(serverId: string): boolean {
    return this.manager.hasPendingSwap(serverId)
  }

  /** @inheritdoc */
  reloadServer(serverId: string): Promise<McpSwapResult> {
    return this.manager.reloadServer(serverId)
  }

  /** @inheritdoc */
  beginTurn(): () => void {
    return this.manager.beginTurn()
  }

  /** @inheritdoc */
  notifyTurnBoundary(): Promise<readonly McpSwapResult[]> {
    return this.manager.notifyTurnBoundary()
  }

  /** @inheritdoc */
  shutdownAll(options?: { readonly graceMs?: number }): Promise<void> {
    return this.manager.shutdownAll(options)
  }

  /**
   * Instantiate {@link McpManager}, attach it to `ctx.agent`, start configured servers,
   * mirror dynamic MCP capabilities onto optional `ctx.permissions`, and expose WebUI RPCs.
   */
  async [Service.init](): Promise<void> {
    await this.serviceCtx.effect(async () => {
      const logger = this.serviceCtx.logger(MCP_LOGGER_SCOPE)
      const agent = this.serviceCtx.agent
      if (
        typeof agent.getToolRegistry !== 'function' ||
        typeof agent.attachMcpProvider !== 'function'
      ) {
        throw new Error(
          'McpPluginService requires ctx.agent with getToolRegistry() and attachMcpProvider()',
        )
      }
      const toolRegistry = agent.getToolRegistry()

      const manager = new McpManager({
        config: this.config,
        toolRegistry,
        ownerCtx: this.serviceCtx,
        logger,
        transportFactory: this.runtimeOptions.transportFactory,
        resolveHeaders: this.runtimeOptions.resolveHeaders,
        isInActiveTurn: () => agent.isInActiveTurn?.() ?? false,
      })

      this.managerInstance = manager
      this.isInitialized = true
      const detachAgent = agent.attachMcpProvider(manager)

      const unsubscribeToolChanges = toolRegistry.onChange(() => {
        this.syncDynamicCapabilitiesToPermissions(toolRegistry.list())
      })

      await manager.start()
      this.syncDynamicCapabilitiesToPermissions(toolRegistry.list())
      this.attachWebuiIfAvailable()

      const unsubscribeServices = this.serviceCtx.on('internal/service', (serviceName, value) => {
        if (serviceName === WEBUI_SERVICE_KEY) {
          this.handleWebuiChanged(value)
        } else if (serviceName === PERMISSIONS_SERVICE_KEY) {
          this.disposeMirroredCapabilities()
          if (isPermissionsSeam(value)) {
            this.syncDynamicCapabilitiesToPermissions(toolRegistry.list())
          }
        }
      })

      logger.info({ serverCount: this.config.servers.length }, 'mcp plugin initialized')

      return async () => {
        this.isInitialized = false
        unsubscribeServices()
        unsubscribeToolChanges()
        this.detachWebui()
        this.disposeMirroredCapabilities()
        detachAgent()
        const graceMs = this.runtimeOptions.shutdownGraceMs ?? DEFAULT_MCP_SHUTDOWN_GRACE_MS
        await manager.shutdownAll({ graceMs })
        this.managerInstance = null
      }
    }, MCP_EFFECT_LABEL)
  }

  private syncDynamicCapabilitiesToPermissions(tools: readonly ToolEntryMetadata[]): void {
    const permissions = this.serviceCtx.get(PERMISSIONS_SERVICE_KEY, true)
    if (!isPermissionsSeam(permissions) || typeof permissions.registerCapability !== 'function') {
      return
    }
    const desired = new Map<string, MirroredMcpCapSpec>()
    for (const tool of tools) {
      for (const spec of collectDynamicMcpCapabilities(tool)) {
        if (!desired.has(spec.id)) {
          desired.set(spec.id, spec)
        }
      }
    }
    for (const [capId, dispose] of [...this.mirroredCaps.entries()]) {
      if (!desired.has(capId)) {
        this.mirroredCaps.delete(capId)
        dispose()
      }
    }
    const existingIds = new Set(permissions.listCapabilities?.().map((cap) => cap.id) ?? [])
    for (const [capId, spec] of desired.entries()) {
      if (this.mirroredCaps.has(capId) || existingIds.has(capId)) continue
      const dispose = permissions.registerCapability({
        id: spec.id,
        description: spec.description,
        defaultTier: ADMIN_DEFAULT_TIER,
        inherits: spec.inherits,
      })
      this.mirroredCaps.set(capId, dispose)
      existingIds.add(capId)
    }
  }

  private disposeMirroredCapabilities(): void {
    for (const dispose of [...this.mirroredCaps.values()].reverse()) {
      dispose()
    }
    this.mirroredCaps.clear()
  }

  private attachWebuiIfAvailable(): void {
    const webui = this.serviceCtx.get(WEBUI_SERVICE_KEY, true)
    if (isWebuiRpcSeam(webui)) {
      this.bindWebuiRpcs(webui)
    }
  }

  private handleWebuiChanged(value: unknown): void {
    if (!this.isInitialized) return
    if (isWebuiRpcSeam(value)) {
      this.bindWebuiRpcs(value)
      return
    }
    this.detachWebui()
  }

  private bindWebuiRpcs(webui: WebuiMcpRpcSeam): void {
    if (typeof webui.registerRpc !== 'function') return
    this.detachWebui()
    const registerRpc = webui.registerRpc.bind(webui)
    const disposables: Disposable[] = [
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'listServers',
        summary: 'List configured MCP servers and their live generational status',
        access: WEBUI_ACCESS_OBSERVER,
        requiresServices: [MCP_SERVICE_KEY],
        input: EmptyInputSchema,
        output: ListServersOutputSchema,
        handler: () => ({ servers: [...this.listServers()] }),
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'reloadServer',
        summary:
          'Trigger a two-phase generational atomic tool swap for one MCP server (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [MCP_SERVICE_KEY],
        input: ReloadServerInputSchema,
        output: ReloadServerOutputSchema,
        handler: async (input) => {
          const result = await this.reloadServer(input.serverId)
          if (result.ok) {
            return {
              ok: true as const,
              serverId: result.serverId,
              generation: result.generation,
              previousGeneration: result.previousGeneration,
              toolCount: result.toolCount,
            }
          }
          return {
            ok: false as const,
            serverId: result.serverId,
            attemptedGeneration: result.attemptedGeneration,
            activeGeneration: result.activeGeneration,
            rolledBack: true as const,
            issues: result.issues.map((issue) => ({
              code: issue.code,
              toolName: issue.toolName,
              qualifiedName: issue.qualifiedName,
              reason: issue.reason,
            })),
          }
        },
      }),
    ]
    this.detachWebuiRpcs = () => {
      for (const dispose of disposables.splice(0).reverse()) {
        dispose()
      }
    }
  }

  private detachWebui(): void {
    const detach = this.detachWebuiRpcs
    this.detachWebuiRpcs = null
    detach?.()
  }
}

/**
 * Factory creating a declarative Cordis {@link PluginDefinition} mounting {@link McpPluginService}
 * with optional runtime overrides (custom transport factory, dynamic header resolver).
 */
export function createMcpPlugin(
  runtimeOptions?: McpPluginRuntimeOptions,
): PluginDefinition<McpConfig> {
  return definePlugin({
    name: MCP_SERVICE_KEY,
    inject: McpPluginService.inject,
    Config: McpConfigSchema,
    async apply(ctx: Context, config: McpConfig): Promise<void> {
      class ConfiguredMcpPluginService extends McpPluginService {
        constructor(serviceCtx: Context, serviceConfig: McpConfig) {
          super(serviceCtx, serviceConfig, runtimeOptions)
        }
      }
      Object.defineProperty(ConfiguredMcpPluginService, 'name', { value: McpPluginService.name })
      await ctx.plugin(ConfiguredMcpPluginService, config)
    },
  })
}
