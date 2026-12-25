import {
  createToolRegistry,
  McpIsolationMode,
  McpMethod,
  type McpNotification,
  type McpServerConfig,
  McpSwapIssueCode,
  type McpToolCallResult,
  type McpToolDescriptor,
  type McpTransport,
  McpTransportType,
  type ToolLogger,
} from '@elysia-ai/agent'
import type { Disposable } from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import { createMcpManager } from '../src/index.ts'

const CONDITION_WAIT_TIMEOUT_MS = 2_000
const CONDITION_POLL_INTERVAL_MS = 5
const SERVER_ALPHA_ID = 'alpha'
const SERVER_BETA_ID = 'beta'
const INITIAL_ALPHA_TOOL = 'tool_v1'
const UPDATED_ALPHA_TOOL = 'tool_v2'
const STALE_ALPHA_TOOL = 'tool_v4_stale'
const LATEST_ALPHA_TOOL = 'tool_v5_latest'
const UPDATED_BETA_TOOL = 'beta_fresh'
const MCP_TOOL_NAME_PREFIX = 'mcp'
const MCP_TOOL_NAME_SEPARATOR = '__'
const SINGLE_REFRESH_CALL_DELTA = 1
const CONCURRENT_ALPHA_REFRESH_CALL_DELTA = 2

const MOCK_CALL_TOOL_RESULT: McpToolCallResult = Object.freeze({
  content: Object.freeze([{ type: 'text', text: 'ok' }]),
  isError: false,
})

const NOOP_LOGGER: ToolLogger = {
  debug() {},
  info() {},
  warn() {},
  error() {},
}

type McpManagerInstance = Awaited<ReturnType<typeof createMcpManager>>

function formatQualifiedToolName(serverId: string, toolName: string): string {
  return `${MCP_TOOL_NAME_PREFIX}${MCP_TOOL_NAME_SEPARATOR}${serverId}${MCP_TOOL_NAME_SEPARATOR}${toolName}`
}

function findServerGeneration(manager: McpManagerInstance, serverId: string): number | undefined {
  return manager.listServers().find((server) => server.id === serverId)?.generation
}

interface DeferredHandle<TValue> {
  readonly promise: Promise<TValue>
  resolve(value: TValue): void
  reject(reason: unknown): void
}

function createDeferred<TValue>(): DeferredHandle<TValue> {
  let resolveFn!: (value: TValue) => void
  let rejectFn!: (reason: unknown) => void
  const promise = new Promise<TValue>((resolve, reject) => {
    resolveFn = resolve
    rejectFn = reject
  })
  return { promise, resolve: resolveFn, reject: rejectFn }
}

function createToolDescriptor(name: string): McpToolDescriptor {
  return Object.freeze({
    name,
    description: `Tool ${name}`,
    inputSchema: { type: 'object', properties: {} },
  })
}

function createServerConfig(id: string): McpServerConfig {
  return Object.freeze({
    id,
    transport: McpTransportType.STDIO,
    command: process.execPath,
    args: [],
    isolation: McpIsolationMode.WORKSPACE,
    deferredTools: false,
    enabled: true,
  })
}

class QueueableListTransport implements McpTransport {
  readonly serverId: string
  defaultDescriptors: readonly McpToolDescriptor[]
  #isConnected = false
  #listCallCount = 0
  readonly #queuedDeferreds: DeferredHandle<readonly McpToolDescriptor[]>[] = []
  readonly #notificationHandlers = new Set<(notification: McpNotification) => void>()

  constructor(serverId: string, initialDescriptors: readonly McpToolDescriptor[]) {
    this.serverId = serverId
    this.defaultDescriptors = initialDescriptors
  }

  get isConnected(): boolean {
    return this.#isConnected
  }

  get totalListCalls(): number {
    return this.#listCallCount
  }

  enqueueDeferredList(): DeferredHandle<readonly McpToolDescriptor[]> {
    const deferred = createDeferred<readonly McpToolDescriptor[]>()
    this.#queuedDeferreds.push(deferred)
    return deferred
  }

  async connect(): Promise<void> {
    this.#isConnected = true
  }

  async listTools(): Promise<readonly McpToolDescriptor[]> {
    this.#listCallCount += 1
    const nextDeferred = this.#queuedDeferreds.shift()
    if (nextDeferred !== undefined) {
      return nextDeferred.promise
    }
    return this.defaultDescriptors
  }

  async callTool(): Promise<McpToolCallResult> {
    return MOCK_CALL_TOOL_RESULT
  }

  onNotification(handler: (notification: McpNotification) => void): Disposable {
    this.#notificationHandlers.add(handler)
    return () => {
      this.#notificationHandlers.delete(handler)
    }
  }

  onClose(_handler: (reason?: Error) => void): Disposable {
    return () => {}
  }

  emitToolsListChanged(): void {
    for (const handler of this.#notificationHandlers) {
      handler({ method: McpMethod.TOOLS_LIST_CHANGED })
    }
  }

  async close(): Promise<void> {
    this.#isConnected = false
  }
}

async function waitForCondition(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + CONDITION_WAIT_TIMEOUT_MS
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error('Timed out waiting for asynchronous MCP condition')
    }
    await new Promise<void>((resolve) => setTimeout(resolve, CONDITION_POLL_INTERVAL_MS))
  }
}

const cleanupTasks: (() => Promise<void>)[] = []

afterEach(async () => {
  for (const runCleanup of cleanupTasks.splice(0).reverse()) {
    await runCleanup()
  }
})

describe('McpManager turn-boundary and out-of-order refresh regressions (PL05 & PL06)', () => {
  it('keeps old tools active if a new turn starts while notifyTurnBoundary awaits an in-flight refresh (PL05)', async () => {
    const registry = createToolRegistry()
    const transport = new QueueableListTransport(SERVER_ALPHA_ID, [
      createToolDescriptor(INITIAL_ALPHA_TOOL),
    ])

    const manager = await createMcpManager({
      config: { servers: [createServerConfig(SERVER_ALPHA_ID)] },
      toolRegistry: registry,
      transportFactory: () => transport,
      logger: NOOP_LOGGER,
    })
    cleanupTasks.push(() => manager.shutdownAll())

    const initialAlphaTool = formatQualifiedToolName(SERVER_ALPHA_ID, INITIAL_ALPHA_TOOL)
    const updatedAlphaTool = formatQualifiedToolName(SERVER_ALPHA_ID, UPDATED_ALPHA_TOOL)
    expect(registry.has(initialAlphaTool)).toBe(true)

    const deferredRefresh = transport.enqueueDeferredList()
    const callsBeforeRefresh = transport.totalListCalls
    transport.emitToolsListChanged()
    await waitForCondition(
      () => transport.totalListCalls === callsBeforeRefresh + SINGLE_REFRESH_CALL_DELTA,
    )

    // Enter notifyTurnBoundary while idle, then start a new turn before the refresh resolves.
    const boundaryPromise = manager.notifyTurnBoundary()
    const releaseSecondTurn = manager.beginTurn()

    deferredRefresh.resolve([createToolDescriptor(UPDATED_ALPHA_TOOL)])
    const boundaryResults = await boundaryPromise

    expect(boundaryResults).toHaveLength(0)
    expect(manager.hasPendingSwap(SERVER_ALPHA_ID)).toBe(true)
    expect(registry.has(initialAlphaTool)).toBe(true)
    expect(registry.has(updatedAlphaTool)).toBe(false)

    // Releasing the second turn commits the staged generation at the true idle boundary.
    releaseSecondTurn()
    expect(manager.hasPendingSwap(SERVER_ALPHA_ID)).toBe(false)
    expect(registry.has(initialAlphaTool)).toBe(false)
    expect(registry.has(updatedAlphaTool)).toBe(true)
  })

  it('drops late stale v4 responses after newer v5 applied on the same server while letting distinct servers refresh concurrently (PL06)', async () => {
    const registry = createToolRegistry()
    const alphaTransport = new QueueableListTransport(SERVER_ALPHA_ID, [
      createToolDescriptor(INITIAL_ALPHA_TOOL),
    ])
    const betaTransport = new QueueableListTransport(SERVER_BETA_ID, [
      createToolDescriptor(INITIAL_ALPHA_TOOL),
    ])
    const transports = new Map<string, QueueableListTransport>([
      [SERVER_ALPHA_ID, alphaTransport],
      [SERVER_BETA_ID, betaTransport],
    ])

    const manager = await createMcpManager({
      config: {
        servers: [createServerConfig(SERVER_ALPHA_ID), createServerConfig(SERVER_BETA_ID)],
      },
      toolRegistry: registry,
      transportFactory: (serverConfig) => {
        const matchedTransport = transports.get(serverConfig.id)
        if (!matchedTransport) {
          throw new Error(`Unexpected MCP server id: ${serverConfig.id}`)
        }
        return matchedTransport
      },
      logger: NOOP_LOGGER,
    })
    cleanupTasks.push(() => manager.shutdownAll())

    // Queue slow refresh #1 (v4) and fast refresh #2 (v5) on alpha, plus parallel refresh on beta.
    const alphaSlowV4 = alphaTransport.enqueueDeferredList()
    const alphaFastV5 = alphaTransport.enqueueDeferredList()
    const betaConcurrent = betaTransport.enqueueDeferredList()

    const alphaCallsBefore = alphaTransport.totalListCalls
    const betaCallsBefore = betaTransport.totalListCalls

    const slowReloadPromise = manager.reloadServer(SERVER_ALPHA_ID)
    const fastReloadPromise = manager.reloadServer(SERVER_ALPHA_ID)
    const betaReloadPromise = manager.reloadServer(SERVER_BETA_ID)

    await waitForCondition(
      () =>
        alphaTransport.totalListCalls === alphaCallsBefore + CONCURRENT_ALPHA_REFRESH_CALL_DELTA &&
        betaTransport.totalListCalls === betaCallsBefore + SINGLE_REFRESH_CALL_DELTA,
    )

    const updatedBetaTool = formatQualifiedToolName(SERVER_BETA_ID, UPDATED_BETA_TOOL)
    const latestAlphaTool = formatQualifiedToolName(SERVER_ALPHA_ID, LATEST_ALPHA_TOOL)
    const staleAlphaTool = formatQualifiedToolName(SERVER_ALPHA_ID, STALE_ALPHA_TOOL)

    // Beta completes concurrently without waiting for alpha's slow v4 response.
    betaConcurrent.resolve([createToolDescriptor(UPDATED_BETA_TOOL)])
    const betaResult = await betaReloadPromise
    expect(betaResult.ok).toBe(true)
    expect(registry.has(updatedBetaTool)).toBe(true)

    // Alpha's newer v5 response finishes first and commits.
    alphaFastV5.resolve([createToolDescriptor(LATEST_ALPHA_TOOL)])
    const fastResult = await fastReloadPromise
    expect(fastResult.ok).toBe(true)
    expect(registry.has(latestAlphaTool)).toBe(true)
    const generationAfterV5 = findServerGeneration(manager, SERVER_ALPHA_ID)

    // Alpha's older slower v4 response finishes late and MUST be discarded.
    alphaSlowV4.resolve([createToolDescriptor(STALE_ALPHA_TOOL)])
    const slowResult = await slowReloadPromise
    expect(slowResult.ok).toBe(false)
    if (!slowResult.ok) {
      expect(slowResult.rolledBack).toBe(true)
      expect(slowResult.issues[0]?.code).toBe(McpSwapIssueCode.STALE_GENERATION)
    }

    expect(registry.has(latestAlphaTool)).toBe(true)
    expect(registry.has(staleAlphaTool)).toBe(false)
    expect(findServerGeneration(manager, SERVER_ALPHA_ID)).toBe(generationAfterV5)
  })
})
