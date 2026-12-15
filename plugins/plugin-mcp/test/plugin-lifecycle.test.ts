import { mkdtemp, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import {
  AgentService,
  LlmService,
  McpIsolationMode,
  type McpNotification,
  type McpServerConfig,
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
  type KernelHandle,
  LogLevel,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import { createMcpPlugin, type PermissionsMcpSeam, type WebuiMcpRpcSeam } from '../src/index.ts'

const TEMP_DIR_PREFIX = 'elysia-mcp-plugin-'
const SILENT_LOG_DESTINATION = { write: (): void => {} }
const RM_RETRY_COUNT = 5
const RM_RETRY_DELAY_MS = 50

class StubConfigService extends Service {
  static readonly provide = 'config' as const
  private readonly snapshot: ConfigSnapshot

  constructor(ctx: Context) {
    super(ctx, StubConfigService.provide)
    this.snapshot = Object.freeze({
      rev: 1,
      snapshotHash: 'mcp-plugin-test',
      loadedAt: Date.now(),
      data: ElysiaRootConfigSchema.parse({
        runtime: { log: { level: 'error' } },
        database: { dialect: 'sqlite', url: SQLITE_MEMORY_PATH, pool: { max: 1 } },
      }),
    })
  }

  getSnapshot(): ConfigSnapshot {
    return this.snapshot
  }
  getSecret(): string | undefined {
    return undefined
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
  readonly namespace: string
  readonly method: string
  readonly access?: 'owner' | 'observer'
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
    readonly handler: (input: TInput) => Promise<TOutput> | TOutput
  }): Disposable {
    const key = `${spec.namespace}/${spec.method}`
    this.rpcs.set(key, {
      namespace: spec.namespace,
      method: spec.method,
      access: spec.access,
      handler: spec.handler as (input: unknown) => Promise<unknown> | unknown,
    })
    return () => {
      this.rpcs.delete(key)
    }
  }
}

function createFakeTransport(
  serverId: string,
  getTools: () => readonly McpToolDescriptor[],
): McpTransport {
  let isConnected = false
  return {
    serverId,
    get isConnected(): boolean {
      return isConnected
    },
    async connect(): Promise<void> {
      isConnected = true
    },
    async listTools(): Promise<readonly McpToolDescriptor[]> {
      return getTools()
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
    },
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

describe('McpPluginService lifecycle, capability mirroring, and WebUI mcp/reloadServer RPC', () => {
  it('attaches to ctx.agent, mirrors dynamic mcp:* capabilities, and exposes mcp/listServers + owner mcp/reloadServer RPCs', async () => {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
    const kernel = createKernel({
      rootDir: tempDir,
      logLevel: LogLevel.ERROR,
      logDestination: SILENT_LOG_DESTINATION,
    })
    cleanups.push({ kernel, dir: tempDir })

    let perms!: StubPermissionsService
    let webui!: StubWebuiService
    class CapturePerms extends StubPermissionsService {
      constructor(ctx: Context) {
        super(ctx)
        perms = this
      }
    }
    class CaptureWebui extends StubWebuiService {
      constructor(ctx: Context) {
        super(ctx)
        webui = this
      }
    }

    await kernel.mountRootChild(
      RootChildGroup.CONTROL_PLANE,
      StubConfigService as unknown as new (
        ctx: Context,
      ) => ConfigService,
    )
    await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, CaptureWebui)
    await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
    await kernel.mountRootChild(RootChildGroup.BUSINESS, CapturePerms)
    await kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, { defaultMaxRetries: 0 })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, AgentService)

    expect(kernel.root.agent.mcp).toBeNull()

    let currentTools: readonly McpToolDescriptor[] = [
      {
        name: 'search',
        description: 'Search docs',
        inputSchema: { type: 'object', properties: { q: { type: 'string' } } },
      },
    ]

    const serverConfig: McpServerConfig = {
      id: 'docs',
      transport: McpTransportType.STDIO,
      command: 'node',
      args: [],
      isolation: McpIsolationMode.WORKSPACE,
      deferredTools: false,
      enabled: true,
    }

    const mcpFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createMcpPlugin({
        transportFactory: (cfg) => createFakeTransport(cfg.id, () => currentTools),
      }),
      { servers: [serverConfig] },
    )

    expect(kernel.root.agent.mcp).not.toBeNull()
    expect(perms.registered.has('mcp:docs')).toBe(true)
    expect(perms.registered.has('tool:mcp__docs__search')).toBe(true)

    const listRpc = webui.rpcs.get('mcp/listServers')
    const reloadRpc = webui.rpcs.get('mcp/reloadServer')
    expect(listRpc?.access).toBe('observer')
    expect(reloadRpc?.access).toBe('owner')

    const listed = (await listRpc?.handler({})) as {
      readonly servers: ReadonlyArray<{ readonly id: string; readonly generation: number }>
    }
    expect(listed.servers).toHaveLength(1)
    expect(listed.servers[0]?.id).toBe('docs')
    expect(listed.servers[0]?.generation).toBe(1)

    currentTools = [
      ...currentTools,
      {
        name: 'read_page',
        description: 'Read a doc page',
        inputSchema: { type: 'object', properties: { slug: { type: 'string' } } },
      },
      {
        name: 'ns:read_file',
        description: 'Read a namespaced file using colon syntax (R6-N10c)',
        inputSchema: { type: 'object', properties: { path: { type: 'string' } } },
      },
    ]
    const reloaded = (await reloadRpc?.handler({ serverId: 'docs' })) as {
      readonly ok: boolean
      readonly generation: number
      readonly toolCount: number
    }
    expect(reloaded.ok).toBe(true)
    expect(reloaded.generation).toBe(2)
    expect(reloaded.toolCount).toBe(3)
    expect(perms.registered.has('tool:mcp__docs__read_page')).toBe(true)
    expect(perms.registered.has('tool:mcp__docs__ns:read_file')).toBe(true)
    expect(kernel.root.agent.listTools().map((tool) => tool.name)).toContain(
      'mcp__docs__ns:read_file',
    )

    // Verify real Core ToolRegistry rejects invalid raw MCP tool names and rolls back cleanly (R6-N10c).
    currentTools = [
      ...currentTools,
      {
        name: 'bad tool!',
        description: 'Invalid whitespace/punctuation rejected by Core ToolRegistry',
        inputSchema: { type: 'object', properties: {} },
      },
    ]
    const rejectedReload = (await reloadRpc?.handler({ serverId: 'docs' })) as {
      readonly ok: boolean
      readonly rolledBack?: boolean
      readonly activeGeneration?: number
    }
    expect(rejectedReload.ok).toBe(false)
    expect(rejectedReload.rolledBack).toBe(true)
    expect(rejectedReload.activeGeneration).toBe(2)
    expect(kernel.root.agent.listTools().map((tool) => tool.name)).toContain(
      'mcp__docs__ns:read_file',
    )

    await mcpFiber.dispose()
    expect(kernel.root.agent.mcp).toBeNull()
    expect(webui.rpcs.has('mcp/reloadServer')).toBe(false)
    expect(perms.registered.has('mcp:docs')).toBe(false)
    expect(perms.registered.has('tool:mcp__docs__ns:read_file')).toBe(false)
  })
})
