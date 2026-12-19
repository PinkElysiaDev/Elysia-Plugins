import { mkdtemp, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import {
  AgentService,
  LlmService,
  McpErrorCode,
  McpIsolationMode,
  type McpNotification,
  type McpServerConfig,
  McpServerState,
  type McpToolCallResult,
  type McpToolDescriptor,
  type McpTransport,
  McpTransportType,
} from '@elysia-ai/agent'
import { DatabaseService, SQLITE_MEMORY_PATH } from '@elysia-ai/database'
import {
  type ConfigService,
  type ConfigSnapshot,
  type Context,
  createKernel,
  type Disposable,
  ElysiaRootConfigSchema,
  HotReloadLevel,
  type KernelHandle,
  LogLevel,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import type { z } from 'zod'
import {
  createMcpPlugin,
  MCP_PACKAGE_NAME,
  type McpInspectedServer,
  type PermissionsMcpSeam,
  type WebuiMcpRpcSeam,
} from '../src/index.ts'

const TEMP_DIR_PREFIX = 'elysia-mcp-inspect-'
const SILENT_LOG_DESTINATION = { write: (): void => {} }
const RM_RETRY_COUNT = 5
const RM_RETRY_DELAY_MS = 50
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_CONFLICT = 409
const INITIAL_CONFIG_REV = 3
const SERVER_INDEX_PATH_OFFSET = 4
const SERVER_FIELD_PATH_OFFSET = 5
const DEFAULT_WAIT_TIMEOUT_MS = 2_000
const WAIT_POLL_INTERVAL_MS = 10
const ALPHA_TIMEOUT_MS = 12_000
const WEBUI_MCP_ACTOR = 'webui:mcp'
const EXTERNAL_ADMIN_ACTOR = 'webui:admin'

interface RecordedPatchCall {
  readonly expectedRev: number
  readonly actor: string
  readonly summary: string
  readonly edits: readonly {
    readonly path: readonly (string | number)[]
    readonly value: unknown
  }[]
  readonly allowThreeWayMerge?: boolean
}

class MutableConfigService extends Service {
  static readonly provide = 'config' as const
  readonly patchCalls: RecordedPatchCall[] = []
  private currentRev = INITIAL_CONFIG_REV
  private servers: McpServerConfig[]

  constructor(ctx: Context, servers: readonly McpServerConfig[]) {
    super(ctx, MutableConfigService.provide)
    this.servers = servers.map((server) => ({ ...server }))
  }

  getSnapshot(): ConfigSnapshot {
    return Object.freeze({
      rev: this.currentRev,
      snapshotHash: `mcp-rev-${String(this.currentRev)}`,
      loadedAt: Date.now(),
      data: ElysiaRootConfigSchema.parse({
        runtime: { log: { level: 'error' } },
        database: { dialect: 'sqlite', url: SQLITE_MEMORY_PATH, pool: { max: 1 } },
        entries: [
          {
            id: 'mcp-main',
            plugin: MCP_PACKAGE_NAME,
            enabled: true,
            config: {
              servers: this.servers,
            },
          },
        ],
      }),
    })
  }

  getSecret(): string | undefined {
    return undefined
  }

  async patch(request: RecordedPatchCall): Promise<{ readonly rev: number }> {
    this.patchCalls.push(request)
    for (const edit of request.edits) {
      const serverIdx = edit.path[SERVER_INDEX_PATH_OFFSET]
      if (
        typeof serverIdx === 'number' &&
        edit.path[SERVER_FIELD_PATH_OFFSET] === 'enabled' &&
        this.servers[serverIdx]
      ) {
        this.servers[serverIdx] = {
          ...this.servers[serverIdx],
          enabled: Boolean(edit.value),
        }
      }
    }
    this.emitReconciled(request.actor, request.summary)
    return { rev: this.currentRev }
  }

  simulateExternalToggle(serverId: string, isEnabled: boolean): void {
    this.servers = this.servers.map((server) =>
      server.id === serverId ? { ...server, enabled: isEnabled } : server,
    )
    this.emitReconciled(EXTERNAL_ADMIN_ACTOR, `External toggle ${serverId} -> ${String(isEnabled)}`)
  }

  private emitReconciled(actor: string, summary: string): void {
    this.currentRev += 1
    this.ctx.emit('config/reconciled', {
      status: 'applied',
      rev: this.currentRev,
      actor,
      summary,
      level: HotReloadLevel.L0_HOT_READ,
      restartRequired: false,
      snapshotHash: `mcp-rev-${String(this.currentRev)}`,
      redactedPatch: [],
      changedPointers: ['/entries/0/config/servers'],
      affectedEntryIds: ['mcp-main'],
      timestamp: Date.now(),
    })
  }
}

class StubPermissionsService extends Service implements PermissionsMcpSeam {
  static readonly provide = 'permissions' as const
  readonly registered = new Set<string>()

  constructor(ctx: Context) {
    super(ctx, StubPermissionsService.provide)
  }

  listCapabilities(): readonly { readonly id: string }[] {
    return [...this.registered].map((id) => ({ id }))
  }

  registerCapability(spec: { readonly id: string }): Disposable {
    this.registered.add(spec.id)
    return () => {
      this.registered.delete(spec.id)
    }
  }
}

interface RecordedRpc {
  readonly access?: 'owner' | 'observer'
  readonly requiresServices?: readonly string[]
  readonly input: z.ZodType
  readonly output: z.ZodType
  readonly handler: (input: unknown) => Promise<unknown> | unknown
}

class StubWebuiService extends Service implements WebuiMcpRpcSeam {
  static readonly provide = 'webui' as const
  readonly rpcs = new Map<string, RecordedRpc>()

  constructor(ctx: Context) {
    super(ctx, StubWebuiService.provide)
  }

  registerRpc<TInput, TOutput>(spec: {
    readonly namespace: string
    readonly method: string
    readonly access?: 'owner' | 'observer'
    readonly requiresServices?: readonly string[]
    readonly input: z.ZodType<TInput>
    readonly output: z.ZodType<TOutput>
    readonly handler: (input: TInput) => Promise<TOutput> | TOutput
  }): Disposable {
    const key = `${spec.namespace}/${spec.method}`
    this.rpcs.set(key, {
      access: spec.access,
      requiresServices: spec.requiresServices,
      input: spec.input,
      output: spec.output,
      handler: spec.handler as (input: unknown) => Promise<unknown> | unknown,
    })
    return () => {
      this.rpcs.delete(key)
    }
  }
}

interface FakeTransportHandle {
  readonly transport: McpTransport
  getConnectCount(): number
  getCloseCount(): number
}

function createTrackedFakeTransport(
  serverId: string,
  tools: readonly McpToolDescriptor[],
): FakeTransportHandle {
  let isConnected = false
  let connectCount = 0
  let closeCount = 0
  const transport: McpTransport = {
    serverId,
    get isConnected(): boolean {
      return isConnected
    },
    async connect(): Promise<void> {
      isConnected = true
      connectCount += 1
    },
    async listTools(): Promise<readonly McpToolDescriptor[]> {
      return tools
    },
    async callTool(): Promise<McpToolCallResult> {
      return { content: [{ type: 'text', text: 'ok' }], isError: false }
    },
    onNotification(_listener: (notification: McpNotification) => void): Disposable {
      return () => {}
    },
    onClose(_listener: (reason?: Error) => void): Disposable {
      return () => {}
    },
    async close(): Promise<void> {
      isConnected = false
      closeCount += 1
    },
  }
  return {
    transport,
    getConnectCount: () => connectCount,
    getCloseCount: () => closeCount,
  }
}

const cleanups: Array<{ readonly kernel: KernelHandle; readonly dir: string }> = []

afterEach(async () => {
  while (cleanups.length > 0) {
    const entry = cleanups.pop()
    if (!entry) continue
    await entry.kernel.shutdown().catch(() => {})
    await rm(entry.dir, {
      recursive: true,
      force: true,
      maxRetries: RM_RETRY_COUNT,
      retryDelay: RM_RETRY_DELAY_MS,
    }).catch(() => {})
  }
})

async function waitForCondition(
  predicate: () => boolean,
  timeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for condition after ${String(timeoutMs)}ms`)
    }
    await new Promise((resolve) => setTimeout(resolve, WAIT_POLL_INTERVAL_MS))
  }
}

interface McpTestHarness {
  readonly kernel: KernelHandle
  readonly configSvc: MutableConfigService
  readonly webui: StubWebuiService
  readonly perms: StubPermissionsService | undefined
  readonly mcpFiber: { dispose(): Promise<void> }
}

async function createMcpTestHarness(options: {
  readonly servers: readonly McpServerConfig[]
  readonly transportFactory: (cfg: McpServerConfig) => McpTransport
  readonly shouldMountPermissions?: boolean
}): Promise<McpTestHarness> {
  const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  const kernel = createKernel({
    rootDir: tempDir,
    logLevel: LogLevel.ERROR,
    logDestination: SILENT_LOG_DESTINATION,
  })
  cleanups.push({ kernel, dir: tempDir })

  let configSvc!: MutableConfigService
  let webui!: StubWebuiService
  let perms: StubPermissionsService | undefined

  class CaptureConfig extends MutableConfigService {
    constructor(ctx: Context) {
      super(ctx, options.servers)
      configSvc = this
    }
  }
  class CaptureWebui extends StubWebuiService {
    constructor(ctx: Context) {
      super(ctx)
      webui = this
    }
  }
  class CapturePerms extends StubPermissionsService {
    constructor(ctx: Context) {
      super(ctx)
      perms = this
    }
  }

  await kernel.mountRootChild(
    RootChildGroup.CONTROL_PLANE,
    CaptureConfig as unknown as new (
      ctx: Context,
    ) => ConfigService,
  )
  await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, CaptureWebui)
  await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
  if (options.shouldMountPermissions) {
    await kernel.mountRootChild(RootChildGroup.BUSINESS, CapturePerms)
  }
  await kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, { defaultMaxRetries: 0 })
  await kernel.mountRootChild(RootChildGroup.BUSINESS, AgentService)

  const mcpFiber = await kernel.mountRootChild(
    RootChildGroup.BUSINESS,
    createMcpPlugin({ transportFactory: options.transportFactory }),
    { servers: options.servers },
  )

  return { kernel, configSvc, webui, perms, mcpFiber }
}

async function invokeRecordedRpc<TOutput>(
  webui: StubWebuiService,
  rpcKey: string,
  rawInput: unknown,
): Promise<TOutput> {
  const rpc = webui.rpcs.get(rpcKey)
  if (!rpc) {
    throw new Error(`Expected WebUI RPC "${rpcKey}" to be registered`)
  }
  const parsedInput = rpc.input.parse(rawInput)
  const rawOutput = await rpc.handler(parsedInput)
  return rpc.output.parse(rawOutput) as TOutput
}

function listRegisteredToolNames(kernel: KernelHandle): readonly string[] {
  return kernel.root.agent.listTools().map((tool) => tool.name)
}

describe('mcp/inspectServers and mcp/setServerEnabled', () => {
  it('inspects enabled and disabled servers, scrubs secrets from targetSummary, and parses tool parameter schemas', async () => {
    const servers: readonly McpServerConfig[] = [
      {
        id: 'alpha',
        transport: McpTransportType.STDIO,
        command: 'npx',
        args: ['-y', '@acme/mcp-alpha'],
        env: { API_SECRET: 'SUPER_SECRET_ENV_VALUE' },
        cwd: '/private/tenant/secret-dir',
        isolation: McpIsolationMode.WORKSPACE,
        deferredTools: false,
        enabled: true,
        timeoutMs: ALPHA_TIMEOUT_MS,
      },
      {
        id: 'remote',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://user:pass@mcp.example.com/v1/tools?token=QUERY_SECRET#HASH_SECRET',
        headers: { Authorization: 'Bearer HEADER_SECRET' },
        isolation: McpIsolationMode.PER_SESSION,
        deferredTools: true,
        enabled: false,
      },
    ]

    const alphaTools: readonly McpToolDescriptor[] = [
      {
        name: 'query_records',
        description: 'Query filtered records',
        annotations: { readOnlyHint: true, destructiveHint: false, idempotentHint: true },
        inputSchema: {
          type: 'object',
          required: ['query', 'format'],
          properties: {
            query: { type: 'string', description: 'Search query string' },
            limit: { type: 'integer', description: 'Maximum rows to return' },
            tags: { type: 'array', items: { type: 'string' }, description: 'Tag filters' },
            format: { enum: ['json', 'csv'], description: 'Output format' },
            cursor: { type: ['string', 'null'], description: 'Pagination cursor' },
            raw: { description: 'Untyped payload' },
          },
        },
      },
    ]

    const { webui } = await createMcpTestHarness({
      servers,
      transportFactory: (cfg) => createTrackedFakeTransport(cfg.id, alphaTools).transport,
    })

    const inspectRpc = webui.rpcs.get('mcp/inspectServers')
    expect(inspectRpc).toBeDefined()
    expect(inspectRpc?.access).toBe('observer')
    expect(inspectRpc?.requiresServices).toEqual(['mcp'])

    const validated = await invokeRecordedRpc<{ readonly servers: readonly McpInspectedServer[] }>(
      webui,
      'mcp/inspectServers',
      {},
    )
    expect(validated.servers).toHaveLength(2)

    const alpha = validated.servers.find((server) => server.id === 'alpha')
    expect(alpha?.isEnabled).toBe(true)
    expect(alpha?.transport).toBe(McpTransportType.STDIO)
    expect(alpha?.targetSummary).toBe('npx -y @acme/mcp-alpha')
    expect(alpha?.targetSummary).not.toContain('SUPER_SECRET_ENV_VALUE')
    expect(alpha?.targetSummary).not.toContain('secret-dir')
    expect(alpha?.timeoutMs).toBe(ALPHA_TIMEOUT_MS)
    expect(alpha?.generation).toBe(1)
    expect(alpha?.tools).toHaveLength(1)

    const tool = alpha?.tools[0]
    expect(tool?.qualifiedName).toBe('mcp__alpha__query_records')
    expect(tool?.riskLevel).toBe('low')
    expect(tool?.isReadOnly).toBe(true)
    expect(tool?.isDestructive).toBe(false)
    expect(tool?.needsApproval).toBe(false)
    expect(tool?.isDeferred).toBe(false)
    expect(tool?.parameters).toEqual([
      { name: 'query', type: 'string', required: true, description: 'Search query string' },
      { name: 'limit', type: 'integer', required: false, description: 'Maximum rows to return' },
      {
        name: 'tags',
        type: 'string[]',
        required: false,
        description: 'Tag filters',
        itemsSummary: 'string',
      },
      {
        name: 'format',
        type: 'enum',
        required: true,
        description: 'Output format',
        enumValues: ['json', 'csv'],
      },
      {
        name: 'cursor',
        type: 'string | null',
        required: false,
        description: 'Pagination cursor',
      },
      { name: 'raw', type: 'any', required: false, description: 'Untyped payload' },
    ])

    const remote = validated.servers.find((server) => server.id === 'remote')
    expect(remote?.isEnabled).toBe(false)
    expect(remote?.transport).toBe(McpTransportType.STREAMABLE_HTTP)
    expect(remote?.isolation).toBe(McpIsolationMode.PER_SESSION)
    expect(remote?.hasDeferredTools).toBe(true)
    expect(remote?.state).toBe(McpServerState.STOPPED)
    expect(remote?.targetSummary).toBe('https://mcp.example.com/v1/tools')
    expect(remote?.targetSummary).not.toContain('user:pass')
    expect(remote?.targetSummary).not.toContain('QUERY_SECRET')
    expect(remote?.targetSummary).not.toContain('HASH_SECRET')
    expect(remote?.targetSummary).not.toContain('HEADER_SECRET')
    expect(remote?.tools).toEqual([])
  })

  it('live-toggles one server via mcp/setServerEnabled, persists via L0 patch, keeps sibling intact, and blocks reload while disabled', async () => {
    const servers: readonly McpServerConfig[] = [
      {
        id: 'alpha',
        transport: McpTransportType.STDIO,
        command: 'node',
        args: ['alpha.js'],
        isolation: McpIsolationMode.WORKSPACE,
        deferredTools: false,
        enabled: true,
      },
      {
        id: 'beta',
        transport: McpTransportType.STDIO,
        command: 'node',
        args: ['beta.js'],
        isolation: McpIsolationMode.WORKSPACE,
        deferredTools: false,
        enabled: true,
      },
    ]

    const handles = new Map<string, FakeTransportHandle>()
    const { kernel, configSvc, webui, perms, mcpFiber } = await createMcpTestHarness({
      servers,
      shouldMountPermissions: true,
      transportFactory: (cfg) => {
        const toolName = cfg.id === 'alpha' ? 'ping_alpha' : 'ping_beta'
        const handle = createTrackedFakeTransport(cfg.id, [
          {
            name: toolName,
            description: `Ping ${cfg.id}`,
            inputSchema: { type: 'object', properties: {} },
          },
        ])
        handles.set(cfg.id, handle)
        return handle.transport
      },
    })

    const originalService = kernel.root.get('mcp', true)
    expect(originalService).toBeDefined()
    const originalManager = originalService?.manager
    const toggleRpc = webui.rpcs.get('mcp/setServerEnabled')
    const reloadRpc = webui.rpcs.get('mcp/reloadServer')
    expect(toggleRpc?.access).toBe('owner')
    expect(toggleRpc?.requiresServices).toEqual(['mcp'])

    await expect(originalService?.setServerEnabled('missing', false)).rejects.toMatchObject({
      code: McpErrorCode.SERVER_NOT_FOUND,
      httpStatus: HTTP_STATUS_NOT_FOUND,
    })

    const disableOutput = await invokeRecordedRpc<{
      readonly server: McpInspectedServer
      readonly isPersisted: boolean
    }>(webui, 'mcp/setServerEnabled', { serverId: 'alpha', enabled: false })
    expect(disableOutput.isPersisted).toBe(true)
    expect(disableOutput.server.id).toBe('alpha')
    expect(disableOutput.server.isEnabled).toBe(false)
    expect(disableOutput.server.state).toBe(McpServerState.STOPPED)
    expect(disableOutput.server.generation).toBe(0)
    expect(disableOutput.server.toolCount).toBe(0)
    expect(handles.get('alpha')?.getCloseCount()).toBe(1)

    expect(configSvc.patchCalls).toHaveLength(1)
    expect(configSvc.patchCalls[0]).toMatchObject({
      expectedRev: INITIAL_CONFIG_REV,
      actor: WEBUI_MCP_ACTOR,
      allowThreeWayMerge: true,
      edits: [{ path: ['entries', 0, 'config', 'servers', 0, 'enabled'], value: false }],
    })

    expect(kernel.root.get('mcp', true)?.manager).toBe(originalManager)

    const toolNamesAfterDisable = listRegisteredToolNames(kernel)
    expect(toolNamesAfterDisable).not.toContain('mcp__alpha__ping_alpha')
    expect(toolNamesAfterDisable).toContain('mcp__beta__ping_beta')
    expect(perms?.registered.has('mcp:alpha')).toBe(false)
    expect(perms?.registered.has('tool:mcp__alpha__ping_alpha')).toBe(false)
    expect(perms?.registered.has('mcp:beta')).toBe(true)

    const betaStatus = originalService?.listServers().find((server) => server.id === 'beta')
    expect(betaStatus?.generation).toBe(1)
    expect(betaStatus?.toolCount).toBe(1)

    await expect(reloadRpc?.handler({ serverId: 'alpha' })).rejects.toMatchObject({
      code: McpErrorCode.INVALID_CONFIG,
      httpStatus: HTTP_STATUS_CONFLICT,
    })

    const enableOutput = await invokeRecordedRpc<{
      readonly server: McpInspectedServer
      readonly isPersisted: boolean
    }>(webui, 'mcp/setServerEnabled', { serverId: 'alpha', enabled: true })
    expect(enableOutput.isPersisted).toBe(true)
    expect(enableOutput.server.isEnabled).toBe(true)
    expect(enableOutput.server.state).toBe(McpServerState.READY)
    expect(enableOutput.server.generation).toBe(1)
    expect(enableOutput.server.toolCount).toBe(1)
    expect(listRegisteredToolNames(kernel)).toContain('mcp__alpha__ping_alpha')
    expect(perms?.registered.has('mcp:alpha')).toBe(true)
    expect(configSvc.patchCalls).toHaveLength(2)

    configSvc.simulateExternalToggle('beta', false)
    await waitForCondition(
      () =>
        originalService?.inspectServers().find((server) => server.id === 'beta')?.isEnabled ===
        false,
    )
    expect(configSvc.patchCalls).toHaveLength(2)
    expect(listRegisteredToolNames(kernel)).not.toContain('mcp__beta__ping_beta')

    await mcpFiber.dispose()
  })
})
