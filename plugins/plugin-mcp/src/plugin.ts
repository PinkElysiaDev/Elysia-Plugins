/**
 * Official L6 Cordis service plugin (`McpPluginService` / `ctx.mcp`) for `@elysia-ai/plugin-mcp`.
 *
 * Strong dependency is strictly `['agent']`. Starts configured `stdio` and `streamable_http`
 * MCP servers, attaches {@link McpManager} onto `ctx.agent` via `attachMcpProvider()`, mirrors
 * dynamic `mcp:<serverId>` / `tool:mcp__*` capabilities onto optional `ctx.permissions`, and
 * exposes `mcp/listServers` (observer), `mcp/inspectServers` (observer), `mcp/reloadServer` (owner),
 * and `mcp/setServerEnabled` (owner) RPCs on optional `ctx.webui`.
 */

import {
  DEFAULT_MCP_SHUTDOWN_GRACE_MS,
  type McpConfig,
  McpConfigSchema,
  McpIsolationMode,
  type McpManagerApi,
  McpServerState,
  type McpServerStatus,
  type McpSwapResult,
  McpTransportType,
  type ToolEntryMetadata,
  type ToolRegistry,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import {
  type Context,
  type Disposable,
  definePlugin,
  isPlainRecord,
  type PluginDefinition,
  Service,
} from '@elysia-ai/kernel'
import { z } from 'zod'
import { MCP_TOOL_NAME_PREFIX } from './atomic-swap.ts'
import type { McpHeaderResolver } from './http-transport.ts'
import {
  type McpInspectedServer,
  McpManager,
  type McpManagerConfigInput,
  type McpTransportFactory,
} from './manager.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-mcp`. */
export const MCP_PACKAGE_NAME = '@elysia-ai/plugin-mcp' as const

/** Authoritative Cordis service key exposed on `ctx.mcp`. */
export const MCP_SERVICE_KEY = 'mcp' as const

const MCP_LOGGER_SCOPE = 'plugin-mcp'
const MCP_EFFECT_LABEL = 'plugin-mcp:service'
const CONFIG_SERVICE_KEY = 'config'
const CONFIG_RECONCILED_EVENT = 'config/reconciled'
const CONFIG_APPLIED_STATUS = 'applied' as const
const INTERNAL_SERVICE_EVENT = 'internal/service'
const PERMISSIONS_SERVICE_KEY = 'permissions'
const WEBUI_SERVICE_KEY = 'webui'
const WEBUI_RPC_NAMESPACE = 'mcp'
const WEBUI_MCP_ACTOR = 'webui:mcp'
const WEBUI_ACCESS_OBSERVER = 'observer' as const
const WEBUI_ACCESS_OWNER = 'owner' as const
const MCP_SERVER_CAPABILITY_PREFIX = 'mcp:'
const MCP_TOOL_CAPABILITY_PREFIX = 'tool:'
const ADMIN_DEFAULT_TIER = 'admin' as const

const EmptyInputSchema = z.object({}).strict().prefault({})
const ReloadServerInputSchema = z.object({ serverId: z.string().trim().min(1) }).strict()
const SetServerEnabledInputSchema = z
  .object({
    serverId: z.string().trim().min(1),
    enabled: z.boolean(),
  })
  .strict()

const JsonPrimitiveSchema = z.union([z.string(), z.number(), z.boolean(), z.null()])

const McpToolParamOutputSchema = z
  .object({
    name: z.string(),
    type: z.string(),
    required: z.boolean(),
    description: z.string().optional(),
    enumValues: z.array(JsonPrimitiveSchema).optional(),
    itemsSummary: z.string().optional(),
  })
  .strict()

const McpToolAnnotationsOutputSchema = z
  .object({
    readOnlyHint: z.boolean().optional(),
    destructiveHint: z.boolean().optional(),
    idempotentHint: z.boolean().optional(),
    openWorldHint: z.boolean().optional(),
  })
  .strict()

const McpInspectedToolOutputSchema = z
  .object({
    name: z.string(),
    qualifiedName: z.string(),
    description: z.string(),
    riskLevel: z.enum([ToolRiskLevel.LOW, ToolRiskLevel.MEDIUM, ToolRiskLevel.HIGH]),
    isReadOnly: z.boolean(),
    isDestructive: z.boolean(),
    needsApproval: z.boolean(),
    isDeferred: z.boolean(),
    annotations: McpToolAnnotationsOutputSchema.optional(),
    parameters: z.array(McpToolParamOutputSchema),
    inputSchema: z.record(z.string(), z.unknown()),
  })
  .strict()

const McpInspectedServerOutputSchema = z
  .object({
    id: z.string(),
    isEnabled: z.boolean(),
    transport: z.enum([McpTransportType.STDIO, McpTransportType.STREAMABLE_HTTP]),
    targetSummary: z.string(),
    isolation: z.enum([McpIsolationMode.WORKSPACE, McpIsolationMode.PER_SESSION]),
    hasDeferredTools: z.boolean(),
    timeoutMs: z.number().int().optional(),
    state: z.enum([
      McpServerState.STOPPED,
      McpServerState.CONNECTING,
      McpServerState.READY,
      McpServerState.RECONNECTING,
      McpServerState.DEGRADED,
    ]),
    generation: z.number().int(),
    committedAt: z.number().int().optional(),
    hasPendingSwap: z.boolean(),
    reconnectAttempts: z.number().int(),
    toolCount: z.number().int(),
    lastError: z.string().optional(),
    tools: z.array(McpInspectedToolOutputSchema),
  })
  .strict()

const InspectServersOutputSchema = z
  .object({
    servers: z.array(McpInspectedServerOutputSchema),
  })
  .strict()

const SetServerEnabledOutputSchema = z
  .object({
    server: McpInspectedServerOutputSchema,
    isPersisted: z.boolean(),
  })
  .strict()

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

/** Minimal structural ConfigService seam softly probed via `ctx.get('config', true)`. */
export interface ConfigMcpPatchSeam {
  getSnapshot(): {
    readonly rev: number
    readonly data: {
      readonly entries?: readonly {
        readonly plugin: string
        readonly config?: unknown
      }[]
    }
  }
  patch(request: {
    readonly expectedRev: number
    readonly actor: string
    readonly summary: string
    readonly edits: readonly {
      readonly path: readonly (string | number)[]
      readonly value: unknown
    }[]
    readonly allowThreeWayMerge?: boolean
  }): Promise<unknown>
}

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

type ActivePermissionsSeam = PermissionsMcpSeam &
  Required<Pick<PermissionsMcpSeam, 'registerCapability'>>

type ActiveWebuiRpcSeam = WebuiMcpRpcSeam & Required<Pick<WebuiMcpRpcSeam, 'registerRpc'>>

function isConfigMcpPatchSeam(value: unknown): value is ConfigMcpPatchSeam {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as ConfigMcpPatchSeam).getSnapshot === 'function' &&
    typeof (value as ConfigMcpPatchSeam).patch === 'function'
  )
}

function isWebuiRpcSeam(value: unknown): value is ActiveWebuiRpcSeam {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as WebuiMcpRpcSeam).registerRpc === 'function'
  )
}

function isPermissionsSeam(value: unknown): value is ActivePermissionsSeam {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as PermissionsMcpSeam).registerCapability === 'function'
  )
}

function isMcpPluginEntryName(pluginName: string): boolean {
  return pluginName === MCP_PACKAGE_NAME || pluginName === MCP_SERVICE_KEY
}

function getMcpServerListEntries(
  snapshot: ReturnType<ConfigMcpPatchSeam['getSnapshot']>,
): readonly { readonly entryIdx: number; readonly servers: readonly unknown[] }[] {
  const entries = snapshot.data.entries
  if (!Array.isArray(entries)) return []
  const matched: { readonly entryIdx: number; readonly servers: readonly unknown[] }[] = []
  for (let entryIdx = 0; entryIdx < entries.length; entryIdx += 1) {
    const entry = entries[entryIdx]
    if (
      !entry ||
      !isMcpPluginEntryName(entry.plugin) ||
      !isPlainRecord(entry.config) ||
      !Array.isArray(entry.config.servers)
    ) {
      continue
    }
    matched.push({ entryIdx, servers: entry.config.servers })
  }
  return matched
}

function findMcpServerConfigLocation(
  snapshot: ReturnType<ConfigMcpPatchSeam['getSnapshot']>,
  serverId: string,
): { readonly entryIdx: number; readonly serverIdx: number } | null {
  for (const { entryIdx, servers } of getMcpServerListEntries(snapshot)) {
    const serverIdx = servers.findIndex((server) => isPlainRecord(server) && server.id === serverId)
    if (serverIdx >= 0) {
      return { entryIdx, serverIdx }
    }
  }
  return null
}

function extractConfiguredServerEnabledMap(
  snapshot: ReturnType<ConfigMcpPatchSeam['getSnapshot']>,
): ReadonlyMap<string, boolean> {
  const enabledById = new Map<string, boolean>()
  for (const { servers } of getMcpServerListEntries(snapshot)) {
    for (const server of servers) {
      if (
        isPlainRecord(server) &&
        typeof server.id === 'string' &&
        typeof server.enabled === 'boolean'
      ) {
        enabledById.set(server.id, server.enabled)
      }
    }
  }
  return enabledById
}

function formatReloadServerRpcOutput(
  result: McpSwapResult,
): z.infer<typeof ReloadServerOutputSchema> {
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
  private isSyncingFromReconciled = false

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

  /**
   * Return secret-scrubbed introspection snapshots for all configured MCP servers
   * (both enabled and disabled), including parsed tool parameter schemas.
   */
  inspectServers(): readonly McpInspectedServer[] {
    return this.manager.inspectServers()
  }

  /**
   * Live-toggle one MCP server without restarting the `plugin-mcp` fiber or sibling servers,
   * then persist `enabled` through an `L0` `ctx.config.patch()` when `ctx.config` is available.
   *
   * @param serverId - Configured MCP server identifier.
   * @param isEnabled - Desired runtime enabled flag.
   */
  async setServerEnabled(
    serverId: string,
    isEnabled: boolean,
  ): Promise<{ readonly server: McpInspectedServer; readonly isPersisted: boolean }> {
    const server = await this.manager.setServerEnabled(serverId, isEnabled)
    const isPersisted = await this.persistServerEnabledToConfig(serverId, isEnabled)
    return Object.freeze({ server, isPersisted })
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

      const unsubscribeRuntimeEvents = this.subscribeToRuntimeEvents(toolRegistry)
      logger.info({ serverCount: this.config.servers.length }, 'mcp plugin initialized')

      return async () => {
        this.isInitialized = false
        unsubscribeRuntimeEvents()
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

  private subscribeToRuntimeEvents(toolRegistry: ToolRegistry): Disposable {
    const unsubscribeServices = this.serviceCtx.on(INTERNAL_SERVICE_EVENT, (serviceName, value) => {
      if (serviceName === WEBUI_SERVICE_KEY) {
        this.handleWebuiChanged(value)
      } else if (serviceName === PERMISSIONS_SERVICE_KEY) {
        this.disposeMirroredCapabilities()
        if (isPermissionsSeam(value)) {
          this.syncDynamicCapabilitiesToPermissions(toolRegistry.list())
        }
      }
    })

    const unsubscribeConfig = this.serviceCtx.on(CONFIG_RECONCILED_EVENT, (event) => {
      if (event.status !== CONFIG_APPLIED_STATUS || event.actor === WEBUI_MCP_ACTOR) {
        return
      }
      void this.syncEnabledFlagsFromConfig()
    })

    return () => {
      unsubscribeConfig()
      unsubscribeServices()
    }
  }

  private async persistServerEnabledToConfig(
    serverId: string,
    isEnabled: boolean,
  ): Promise<boolean> {
    const configSvc = this.serviceCtx.get(CONFIG_SERVICE_KEY, true)
    if (!isConfigMcpPatchSeam(configSvc)) return false
    const snapshot = configSvc.getSnapshot()
    const location = findMcpServerConfigLocation(snapshot, serverId)
    if (location === null) return false

    try {
      await configSvc.patch({
        expectedRev: snapshot.rev,
        actor: WEBUI_MCP_ACTOR,
        summary: `${isEnabled ? 'Enable' : 'Disable'} MCP server "${serverId}"`,
        edits: [
          {
            path: [
              'entries',
              location.entryIdx,
              'config',
              'servers',
              location.serverIdx,
              'enabled',
            ],
            value: isEnabled,
          },
        ],
        allowThreeWayMerge: true,
      })
      return true
    } catch (error: unknown) {
      this.serviceCtx
        .logger(MCP_LOGGER_SCOPE)
        .warn(
          { serverId, isEnabled, err: error },
          'failed to persist MCP server enabled flag to config',
        )
      return false
    }
  }

  private async syncEnabledFlagsFromConfig(): Promise<void> {
    if (!this.isInitialized || this.managerInstance === null || this.isSyncingFromReconciled) {
      return
    }
    const configSvc = this.serviceCtx.get(CONFIG_SERVICE_KEY, true)
    if (!isConfigMcpPatchSeam(configSvc)) return

    const desiredById = extractConfiguredServerEnabledMap(configSvc.getSnapshot())
    if (desiredById.size === 0) return

    this.isSyncingFromReconciled = true
    try {
      for (const server of this.managerInstance.inspectServers()) {
        const isDesiredEnabled = desiredById.get(server.id)
        if (isDesiredEnabled === undefined || isDesiredEnabled === server.isEnabled) continue
        await this.managerInstance.setServerEnabled(server.id, isDesiredEnabled)
      }
    } catch (error: unknown) {
      this.serviceCtx
        .logger(MCP_LOGGER_SCOPE)
        .warn({ err: error }, 'failed to sync MCP server enabled flags after config/reconciled')
    } finally {
      this.isSyncingFromReconciled = false
    }
  }

  private syncDynamicCapabilitiesToPermissions(tools: readonly ToolEntryMetadata[]): void {
    const permissions = this.serviceCtx.get(PERMISSIONS_SERVICE_KEY, true)
    if (!isPermissionsSeam(permissions)) {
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

  private bindWebuiRpcs(webui: ActiveWebuiRpcSeam): void {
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
        method: 'inspectServers',
        summary:
          'Inspect all configured MCP servers (secret-scrubbed) and parsed tool parameter schemas',
        access: WEBUI_ACCESS_OBSERVER,
        requiresServices: [MCP_SERVICE_KEY],
        input: EmptyInputSchema,
        output: InspectServersOutputSchema,
        handler: () => ({ servers: [...this.inspectServers()] }),
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'setServerEnabled',
        summary:
          'Live-toggle one MCP server and persist its enabled state via L0 config patch (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [MCP_SERVICE_KEY],
        input: SetServerEnabledInputSchema,
        output: SetServerEnabledOutputSchema,
        handler: async (input) => this.setServerEnabled(input.serverId, input.enabled),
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
        handler: async (input) =>
          formatReloadServerRpcOutput(await this.reloadServer(input.serverId)),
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
