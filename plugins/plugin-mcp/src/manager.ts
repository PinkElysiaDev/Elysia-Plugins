import {
  createMcpError,
  DEFAULT_MCP_CALL_TIMEOUT_MS,
  DEFAULT_MCP_MAX_RECONNECT_ATTEMPTS,
  DEFAULT_MCP_SHUTDOWN_GRACE_MS,
  McpErrorCode,
  McpIsolationMode,
  type McpLogger,
  type McpManagerApi,
  McpMethod,
  type McpNotification,
  type McpServerConfig,
  McpServerState,
  type McpServerStatus,
  type McpSwapResult,
  type McpToolCallMeta,
  type McpToolCallResult,
  type McpToolDescriptor,
  type McpTransport,
  McpTransportType,
  type ToolRegistry,
} from '@elysia-ai/agent'
import { type Context, type Disposable, orderedEffect } from '@elysia-ai/kernel'
import {
  McpAtomicSwapper,
  type StagedMcpGeneration,
  type StageMcpGenerationInput,
} from './atomic-swap.ts'
import { HttpMcpTransport, type McpHeaderResolver } from './http-transport.ts'
import { StdioMcpTransport } from './stdio-transport.ts'

/** Initial reconnect backoff delay in milliseconds (1 second). */
export const DEFAULT_MCP_INITIAL_RECONNECT_DELAY_MS = 1_000

/** Maximum reconnect backoff ceiling in milliseconds (60 seconds). */
export const DEFAULT_MCP_MAX_RECONNECT_DELAY_MS = 60_000

/** Default idle timeout before reaping unused `per_session` MCP transports (5 minutes). */
export const DEFAULT_MCP_PER_SESSION_IDLE_TTL_MS = 300_000

const RECONNECT_BACKOFF_FACTOR = 2
const RECONNECT_JITTER_MIN_RATIO = 0.8
const RECONNECT_JITTER_SPAN = 0.4
const MIN_RECONNECT_ATTEMPT = 1
const HTTP_STATUS_NOT_FOUND = 404
const MCP_EFFECT_LABEL = 'agent:mcp-manager'

/**
 * Factory creating a concrete {@link McpTransport} instance for a server (and optional session).
 */
export type McpTransportFactory = (
  serverConfig: McpServerConfig,
  context: { readonly sessionId?: string },
) => McpTransport

/**
 * Parameters controlling exponential backoff delay calculation in {@link computeMcpReconnectDelayMs}.
 */
export interface McpReconnectBackoffOptions {
  /** Base delay for attempt 1 in milliseconds (defaults to `1000`). */
  readonly initialDelayMs?: number
  /** Upper bound for exponential growth in milliseconds (defaults to `60000`). */
  readonly maxDelayMs?: number
  /** Optional deterministic random source returning `[0, 1)` for testability. */
  readonly randomFn?: () => number
}

/**
 * Configuration subset accepted by {@link McpManagerOptions}.
 */
export interface McpManagerConfigInput {
  /** Configured MCP server descriptors. */
  readonly servers: readonly McpServerConfig[]
  /** Optional default per-call timeout override in milliseconds. */
  readonly callTimeoutMs?: number
  /** Optional maximum reconnect attempts before marking a server `degraded`. */
  readonly maxReconnectAttempts?: number
}

/**
 * Construction options accepted by {@link McpManager} and {@link createMcpManager}.
 */
export interface McpManagerOptions {
  /** Top-level MCP server configurations and optional retry limits. */
  readonly config: McpManagerConfigInput
  /** Shared agent {@link ToolRegistry} receiving atomically swapped MCP tools. */
  readonly toolRegistry: ToolRegistry
  /** Optional Cordis {@link Context}; when provided, shutdown binds automatically to `ctx.effect`. */
  readonly ctx?: Context
  /** Optional trusted MCP plugin {@link Context} passed to `ToolRegistry` for `mcp__*` namespace authority. */
  readonly ownerCtx?: Context
  /** Optional structured logger for lifecycle, reconnect, and swap diagnostics. */
  readonly logger?: McpLogger
  /** Optional custom transport factory overriding built-in `stdio` / Streamable HTTP transports. */
  readonly transportFactory?: McpTransportFactory
  /** Optional per-server dynamic header resolver for Streamable HTTP authentication secrets. */
  readonly resolveHeaders?: (serverId: string) => McpHeaderResolver | undefined
  /** Initial reconnect delay in milliseconds (defaults to `1000`). */
  readonly initialReconnectDelayMs?: number
  /** Maximum reconnect delay ceiling in milliseconds (defaults to `60000`). */
  readonly maxReconnectDelayMs?: number
  /** Optional deterministic random generator `[0, 1)` used in reconnect jitter. */
  readonly randomFn?: () => number
  /** Idle TTL in milliseconds for `per_session` isolated transports (defaults to `300000`). */
  readonly perSessionIdleTtlMs?: number
  /** Optional shutdown grace period in milliseconds used when `ctx.effect` tears down. */
  readonly shutdownGraceMs?: number
  /** Optional predicate indicating whether an Agent Turn is currently in flight. */
  readonly isInActiveTurn?: () => boolean
}

interface SessionTransportEntry {
  readonly transport: McpTransport
  lastUsedAt: number
  idleTimer: ReturnType<typeof setTimeout> | null
}

interface ManagedServerRecord {
  readonly config: McpServerConfig
  state: McpServerState
  transport: McpTransport | null
  detachListeners: readonly Disposable[]
  reconnectAttempts: number
  reconnectTimer: ReturnType<typeof setTimeout> | null
  lastError: string | undefined
  pendingStaged: StagedMcpGeneration | null
  refreshPromise: Promise<void> | null
  hasQueuedRefresh: boolean
  readonly sessionTransports: Map<string, SessionTransportEntry>
  readonly sessionConnecting: Map<string, Promise<McpTransport>>
}

/**
 * Compute exponential backoff delay with bounded ±20% jitter for MCP reconnect attempts.
 *
 * Attempt sequence without jitter: `1s -> 2s -> 4s -> 8s -> 16s -> 32s -> 60s (cap)`.
 *
 * @param attempt - 1-based reconnect attempt number.
 * @param options - Optional base delay, ceiling, and deterministic random source.
 * @returns Non-negative integer delay in milliseconds.
 */
export function computeMcpReconnectDelayMs(
  attempt: number,
  options: McpReconnectBackoffOptions = {},
): number {
  const initialDelayMs = options.initialDelayMs ?? DEFAULT_MCP_INITIAL_RECONNECT_DELAY_MS
  const maxDelayMs = options.maxDelayMs ?? DEFAULT_MCP_MAX_RECONNECT_DELAY_MS
  const randomFn = options.randomFn ?? Math.random

  const exponent = Math.max(0, Math.trunc(attempt) - MIN_RECONNECT_ATTEMPT)
  const rawDelay = Math.min(maxDelayMs, initialDelayMs * RECONNECT_BACKOFF_FACTOR ** exponent)
  const jitterFactor = RECONNECT_JITTER_MIN_RATIO + randomFn() * RECONNECT_JITTER_SPAN
  return Math.max(0, Math.min(maxDelayMs, Math.round(rawDelay * jitterFactor)))
}

function formatErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function createDefaultTransport(
  serverConfig: McpServerConfig,
  callTimeoutMs: number,
  logger: McpLogger | undefined,
  resolveHeaders: ((serverId: string) => McpHeaderResolver | undefined) | undefined,
): McpTransport {
  if (serverConfig.transport === McpTransportType.STDIO) {
    return new StdioMcpTransport({
      config: serverConfig,
      defaultTimeoutMs: callTimeoutMs,
      logger,
    })
  }
  return new HttpMcpTransport({
    config: serverConfig,
    defaultTimeoutMs: callTimeoutMs,
    resolveHeaders: resolveHeaders?.(serverConfig.id),
    logger,
  })
}

/**
 * Multi-server MCP lifecycle coordinator implementing:
 * - Workspace-shared long-lived connection pooling (default) + optional `per_session` isolation
 * - Two-phase generational atomic swaps preserving previous generations on any conflict/schema error
 * - Safe turn-boundary deferral for `notifications/tools/list_changed`
 * - Exponential backoff reconnection with degraded-state transition after `maxReconnectAttempts`
 * - Deterministic `ctx.effect` teardown reaping all child processes and registered tools
 */
export class McpManager implements McpManagerApi {
  readonly #maxReconnectAttempts: number
  readonly #swapper: McpAtomicSwapper
  readonly #logger: McpLogger | undefined
  readonly #transportFactory: McpTransportFactory
  readonly #initialReconnectDelayMs: number
  readonly #maxReconnectDelayMs: number
  readonly #randomFn: () => number
  readonly #perSessionIdleTtlMs: number
  readonly #isInActiveTurnHook: (() => boolean) | undefined
  readonly #servers = new Map<string, ManagedServerRecord>()

  #activeTurnCount = 0
  #isShuttingDown = false

  /**
   * Construct an {@link McpManager}. Call {@link start} to connect enabled servers.
   *
   * @param options - Configuration, shared tool registry, logger, and lifecycle hooks.
   */
  constructor(options: McpManagerOptions) {
    this.#maxReconnectAttempts =
      options.config.maxReconnectAttempts ?? DEFAULT_MCP_MAX_RECONNECT_ATTEMPTS
    this.#swapper = new McpAtomicSwapper(options.toolRegistry, options.logger, options.ownerCtx)
    this.#logger = options.logger
    const defaultTimeoutMs = options.config.callTimeoutMs ?? DEFAULT_MCP_CALL_TIMEOUT_MS
    this.#transportFactory =
      options.transportFactory ??
      ((serverConfig) =>
        createDefaultTransport(
          serverConfig,
          defaultTimeoutMs,
          options.logger,
          options.resolveHeaders,
        ))
    this.#initialReconnectDelayMs =
      options.initialReconnectDelayMs ?? DEFAULT_MCP_INITIAL_RECONNECT_DELAY_MS
    this.#maxReconnectDelayMs = options.maxReconnectDelayMs ?? DEFAULT_MCP_MAX_RECONNECT_DELAY_MS
    this.#randomFn = options.randomFn ?? Math.random
    this.#perSessionIdleTtlMs = options.perSessionIdleTtlMs ?? DEFAULT_MCP_PER_SESSION_IDLE_TTL_MS
    this.#isInActiveTurnHook = options.isInActiveTurn

    for (const serverConfig of options.config.servers) {
      this.#servers.set(serverConfig.id, this.#createServerRecord(serverConfig))
    }
  }

  /**
   * Connect all enabled MCP servers and install their initial validated tool generations.
   *
   * Individual server connection failures transition that server into `reconnecting` / `degraded`
   * without blocking healthy servers from starting.
   */
  async start(): Promise<void> {
    this.#isShuttingDown = false
    const tasks: Promise<void>[] = []
    for (const record of this.#servers.values()) {
      if (!record.config.enabled) continue
      tasks.push(this.#connectAndSyncServer(record))
    }
    await Promise.all(tasks)
  }

  /**
   * List diagnostic status snapshots for all configured MCP servers.
   */
  listServers(): readonly McpServerStatus[] {
    const statuses: McpServerStatus[] = []
    for (const record of this.#servers.values()) {
      const snapshot = this.#swapper.getActiveSnapshot(record.config.id)
      statuses.push(
        Object.freeze({
          id: record.config.id,
          state: record.state,
          generation: snapshot?.generation ?? 0,
          toolCount: snapshot?.tools.length ?? 0,
          lastError: record.lastError,
        }),
      )
    }
    return Object.freeze(statuses)
  }

  /**
   * Check whether a server currently holds a staged tool generation waiting for a turn boundary.
   *
   * @param serverId - Target MCP server identifier.
   */
  hasPendingSwap(serverId: string): boolean {
    const record = this.#servers.get(serverId)
    return record !== undefined && record.pendingStaged !== null
  }

  /**
   * Acquire an active-turn lease that defers `notifications/tools/list_changed` commits until
   * all active turns conclude at a safe turn boundary.
   *
   * Disposing the final active lease synchronously commits any ready staged generations.
   *
   * @returns Idempotent {@link Disposable} releasing the turn lease.
   */
  beginTurn(): Disposable {
    let isReleased = false
    this.#activeTurnCount += 1
    return () => {
      if (isReleased) return
      isReleased = true
      this.#activeTurnCount = Math.max(0, this.#activeTurnCount - 1)
      if (!this.#isTurnActive()) {
        this.#commitAllPendingSwapsSync()
      }
    }
  }

  /**
   * Await any in-flight Phase 1 `tools/list_changed` refreshes and atomically commit all
   * pending staged generations at a safe turn/step boundary.
   *
   * @returns Committed or rolled-back {@link McpSwapResult} outcomes applied at this boundary.
   */
  async notifyTurnBoundary(): Promise<readonly McpSwapResult[]> {
    const inflightRefreshes: Promise<void>[] = []
    for (const record of this.#servers.values()) {
      if (record.refreshPromise) {
        inflightRefreshes.push(record.refreshPromise)
      }
    }
    if (inflightRefreshes.length > 0) {
      await Promise.allSettled(inflightRefreshes)
    }
    return this.#commitAllPendingSwapsSync()
  }

  /**
   * Explicitly re-fetch tools from `serverId` and apply a two-phase generational atomic swap.
   *
   * Always stages Phase 1 first; when an Agent Turn is active (`isTurnActive`), defers Phase 2
   * commit to `pendingStaged` until the turn boundary to avoid disrupting in-flight tool calls.
   * Reconnects the transport first if it is currently disconnected.
   *
   * @param serverId - Configured MCP server identifier.
   * @returns Committed, deferred-staged, or rolled-back {@link McpSwapResult}.
   * @throws {ElysiaError} With `MCP_SERVER_NOT_FOUND` (404) when `serverId` is unknown.
   */
  async reloadServer(serverId: string): Promise<McpSwapResult> {
    const record = this.#servers.get(serverId)
    if (!record) {
      throw createMcpError(
        McpErrorCode.SERVER_NOT_FOUND,
        `MCP server "${serverId}" is not registered`,
        {
          httpStatus: HTTP_STATUS_NOT_FOUND,
          details: { serverId },
        },
      )
    }

    this.#clearReconnectTimer(record)
    const transport = record.transport?.isConnected
      ? record.transport
      : await this.#establishPrimaryTransport(record)

    const descriptors = await transport.listTools()
    if (this.#isShuttingDown) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP manager shut down while reloading "${serverId}"`,
        { details: { serverId } },
      )
    }

    const stageOutcome = this.#swapper.stageGeneration(this.#buildStageInput(record, descriptors))
    if (!stageOutcome.ok) {
      return stageOutcome.result
    }
    return this.#commitOrDeferReload(record, stageOutcome.staged)
  }

  /**
   * Gracefully shut down all MCP transports (including `per_session` pooled transports),
   * cancel all reconnect and idle timers, and unregister every MCP tool from `ToolRegistry`.
   *
   * @param options - Optional graceful shutdown wait window in milliseconds.
   */
  async shutdownAll(options?: { readonly graceMs?: number }): Promise<void> {
    this.#isShuttingDown = true
    const graceMs = options?.graceMs ?? DEFAULT_MCP_SHUTDOWN_GRACE_MS
    const closeTasks: Promise<void>[] = []

    this.#swapper.clearAll()
    for (const record of this.#servers.values()) {
      this.#clearReconnectTimer(record)
      record.pendingStaged = null
      record.hasQueuedRefresh = false
      record.state = McpServerState.STOPPED

      this.#detachPrimaryListeners(record)
      if (record.transport) {
        const transport = record.transport
        record.transport = null
        closeTasks.push(transport.close({ graceMs }))
      }

      for (const entry of record.sessionTransports.values()) {
        if (entry.idleTimer !== null) clearTimeout(entry.idleTimer)
        closeTasks.push(entry.transport.close({ graceMs }))
      }
      record.sessionTransports.clear()
      record.sessionConnecting.clear()
    }

    await Promise.allSettled(closeTasks)
  }

  #createServerRecord(config: McpServerConfig): ManagedServerRecord {
    return {
      config,
      state: McpServerState.STOPPED,
      transport: null,
      detachListeners: [],
      reconnectAttempts: 0,
      reconnectTimer: null,
      lastError: undefined,
      pendingStaged: null,
      refreshPromise: null,
      hasQueuedRefresh: false,
      sessionTransports: new Map(),
      sessionConnecting: new Map(),
    }
  }

  #isTurnActive(): boolean {
    return this.#activeTurnCount > 0 || this.#isInActiveTurnHook?.() === true
  }

  #buildStageInput(
    record: ManagedServerRecord,
    descriptors: readonly McpToolDescriptor[],
  ): StageMcpGenerationInput {
    return {
      serverConfig: record.config,
      descriptors,
      invokeTool: (toolName, args, meta) => this.#invokeToolOnServer(record, toolName, args, meta),
    }
  }

  async #connectAndSyncServer(record: ManagedServerRecord): Promise<void> {
    if (this.#isShuttingDown) return
    record.state =
      record.reconnectAttempts > 0 ? McpServerState.RECONNECTING : McpServerState.CONNECTING

    try {
      const transport = await this.#establishPrimaryTransport(record)
      const descriptors = await transport.listTools()
      if (this.#isShuttingDown) return

      const stageOutcome = this.#swapper.stageGeneration(this.#buildStageInput(record, descriptors))
      if (stageOutcome.ok) {
        this.#applyOrDeferStagedSwap(record, stageOutcome.staged)
      }
      record.reconnectAttempts = 0
      record.lastError = undefined
      record.state = McpServerState.READY
    } catch (error: unknown) {
      if (this.#isShuttingDown) return
      record.lastError = formatErrorMessage(error)
      this.#logger?.warn(
        { serverId: record.config.id, err: error, attempt: record.reconnectAttempts },
        'mcp server connection failed',
      )
      this.#scheduleReconnect(record)
    }
  }

  async #establishPrimaryTransport(record: ManagedServerRecord): Promise<McpTransport> {
    this.#detachPrimaryListeners(record)
    if (record.transport) {
      const stale = record.transport
      record.transport = null
      await stale.close({ graceMs: DEFAULT_MCP_SHUTDOWN_GRACE_MS }).catch(() => {})
    }

    const transport = this.#transportFactory(record.config, {})
    record.transport = transport
    await transport.connect()
    if (this.#isShuttingDown) {
      record.transport = null
      await transport.close({ graceMs: DEFAULT_MCP_SHUTDOWN_GRACE_MS }).catch(() => {})
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP manager shut down while connecting "${record.config.id}"`,
        { details: { serverId: record.config.id } },
      )
    }

    const unsubNotification = transport.onNotification((notification) => {
      this.#handleNotification(record, notification)
    })
    const unsubClose = transport.onClose((reason) => {
      this.#handleUnexpectedDisconnect(record, transport, reason)
    })
    record.detachListeners = Object.freeze([unsubNotification, unsubClose])
    return transport
  }

  #handleNotification(record: ManagedServerRecord, notification: McpNotification): void {
    if (this.#isShuttingDown) return
    if (notification.method !== McpMethod.TOOLS_LIST_CHANGED) return
    this.#triggerBackgroundToolsRefresh(record)
  }

  #triggerBackgroundToolsRefresh(record: ManagedServerRecord): void {
    if (record.refreshPromise) {
      record.hasQueuedRefresh = true
      return
    }
    const runRefresh = async (): Promise<void> => {
      try {
        await this.#stageRefreshFromTransport(record)
      } finally {
        record.refreshPromise = null
        if (record.hasQueuedRefresh && !this.#isShuttingDown) {
          record.hasQueuedRefresh = false
          this.#triggerBackgroundToolsRefresh(record)
        }
      }
    }
    record.refreshPromise = runRefresh()
  }

  async #stageRefreshFromTransport(record: ManagedServerRecord): Promise<void> {
    const transport = record.transport
    if (!transport?.isConnected || this.#isShuttingDown) return

    try {
      const descriptors = await transport.listTools()
      if (this.#isShuttingDown) return
      const stageOutcome = this.#swapper.stageGeneration(this.#buildStageInput(record, descriptors))
      if (!stageOutcome.ok) return
      this.#applyOrDeferStagedSwap(record, stageOutcome.staged)
    } catch (error: unknown) {
      this.#logger?.warn(
        { serverId: record.config.id, err: error },
        'failed to refresh MCP tools after tools/list_changed; keeping active generation',
      )
    }
  }

  #commitOrDeferReload(record: ManagedServerRecord, staged: StagedMcpGeneration): McpSwapResult {
    if (this.#isTurnActive()) {
      record.pendingStaged = staged
      record.state = McpServerState.READY
      record.lastError = undefined
      return Object.freeze({
        ok: true,
        serverId: staged.serverId,
        generation: staged.snapshot.generation,
        previousGeneration: staged.expectedPreviousGeneration,
        toolCount: staged.snapshot.tools.length,
        snapshot: staged.snapshot,
      })
    }

    const swapResult = this.#swapper.commitStaged(staged)
    if (swapResult.ok) {
      record.pendingStaged = null
      record.state = McpServerState.READY
      record.lastError = undefined
    }
    return swapResult
  }

  #applyOrDeferStagedSwap(record: ManagedServerRecord, staged: StagedMcpGeneration): void {
    if (this.#isTurnActive()) {
      record.pendingStaged = staged
      return
    }
    record.pendingStaged = null
    this.#swapper.commitStaged(staged)
  }

  #commitAllPendingSwapsSync(): readonly McpSwapResult[] {
    const results: McpSwapResult[] = []
    for (const record of this.#servers.values()) {
      const staged = record.pendingStaged
      if (!staged) continue
      record.pendingStaged = null
      results.push(this.#swapper.commitStaged(staged))
    }
    return Object.freeze(results)
  }

  #handleUnexpectedDisconnect(
    record: ManagedServerRecord,
    closedTransport: McpTransport,
    reason?: Error,
  ): void {
    if (this.#isShuttingDown || record.transport !== closedTransport) return
    this.#detachPrimaryListeners(record)
    record.transport = null
    record.lastError = reason?.message ?? 'MCP transport closed unexpectedly'
    this.#logger?.warn(
      { serverId: record.config.id, reason: record.lastError },
      'mcp transport disconnected unexpectedly; scheduling reconnect',
    )
    this.#scheduleReconnect(record)
  }

  #scheduleReconnect(record: ManagedServerRecord): void {
    if (this.#isShuttingDown) return
    this.#clearReconnectTimer(record)
    const nextAttempt = record.reconnectAttempts + 1

    if (nextAttempt > this.#maxReconnectAttempts) {
      record.state = McpServerState.DEGRADED
      this.#logger?.error(
        {
          serverId: record.config.id,
          attempts: record.reconnectAttempts,
          lastError: record.lastError,
        },
        'mcp server exceeded maxReconnectAttempts and entered degraded state',
      )
      return
    }

    record.reconnectAttempts = nextAttempt
    record.state = McpServerState.RECONNECTING
    const delayMs = computeMcpReconnectDelayMs(nextAttempt, {
      initialDelayMs: this.#initialReconnectDelayMs,
      maxDelayMs: this.#maxReconnectDelayMs,
      randomFn: this.#randomFn,
    })

    record.reconnectTimer = setTimeout(() => {
      record.reconnectTimer = null
      void this.#connectAndSyncServer(record)
    }, delayMs)
    record.reconnectTimer.unref?.()
  }

  async #invokeToolOnServer(
    record: ManagedServerRecord,
    toolName: string,
    args: Readonly<Record<string, unknown>>,
    meta: McpToolCallMeta,
  ): Promise<McpToolCallResult> {
    if (record.config.isolation === McpIsolationMode.PER_SESSION && meta.sessionId) {
      const sessionTransport = await this.#acquireSessionTransport(record, meta.sessionId)
      return sessionTransport.callTool(toolName, args, meta)
    }

    const primary = record.transport
    if (!primary?.isConnected) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP server "${record.config.id}" is currently unavailable (${record.state})`,
        { retryable: true, details: { serverId: record.config.id, state: record.state } },
      )
    }
    return primary.callTool(toolName, args, meta)
  }

  async #acquireSessionTransport(
    record: ManagedServerRecord,
    sessionId: string,
  ): Promise<McpTransport> {
    if (this.#isShuttingDown) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP manager is shutting down; cannot acquire session transport for "${record.config.id}"`,
        { details: { serverId: record.config.id, sessionId } },
      )
    }

    const existing = record.sessionTransports.get(sessionId)
    if (existing?.transport.isConnected) {
      this.#touchSessionTransport(record, sessionId, existing)
      return existing.transport
    }
    if (existing) {
      if (existing.idleTimer !== null) clearTimeout(existing.idleTimer)
      record.sessionTransports.delete(sessionId)
    }

    const inflight = record.sessionConnecting.get(sessionId)
    if (inflight) return inflight

    const connectTask = this.#createAndConnectSessionTransport(record, sessionId)
    record.sessionConnecting.set(sessionId, connectTask)
    try {
      return await connectTask
    } finally {
      record.sessionConnecting.delete(sessionId)
    }
  }

  async #createAndConnectSessionTransport(
    record: ManagedServerRecord,
    sessionId: string,
  ): Promise<McpTransport> {
    const transport = this.#transportFactory(record.config, { sessionId })
    await transport.connect()
    if (this.#isShuttingDown) {
      await transport.close({ graceMs: DEFAULT_MCP_SHUTDOWN_GRACE_MS }).catch(() => {})
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP manager shut down while creating session transport for "${record.config.id}"`,
        { details: { serverId: record.config.id, sessionId } },
      )
    }
    const entry: SessionTransportEntry = {
      transport,
      lastUsedAt: Date.now(),
      idleTimer: null,
    }
    record.sessionTransports.set(sessionId, entry)
    this.#touchSessionTransport(record, sessionId, entry)
    return transport
  }

  #touchSessionTransport(
    record: ManagedServerRecord,
    sessionId: string,
    entry: SessionTransportEntry,
  ): void {
    entry.lastUsedAt = Date.now()
    if (entry.idleTimer !== null) clearTimeout(entry.idleTimer)
    entry.idleTimer = setTimeout(() => {
      if (record.sessionTransports.get(sessionId) !== entry) return
      record.sessionTransports.delete(sessionId)
      void entry.transport.close({ graceMs: DEFAULT_MCP_SHUTDOWN_GRACE_MS }).catch(() => {})
    }, this.#perSessionIdleTtlMs)
    entry.idleTimer.unref?.()
  }

  #detachPrimaryListeners(record: ManagedServerRecord): void {
    for (const dispose of record.detachListeners) {
      dispose()
    }
    record.detachListeners = []
  }

  #clearReconnectTimer(record: ManagedServerRecord): void {
    if (record.reconnectTimer !== null) {
      clearTimeout(record.reconnectTimer)
      record.reconnectTimer = null
    }
  }
}

/**
 * Create, start, and optionally bind an {@link McpManager} to a Cordis `ctx.effect` lifecycle
 * so disposing the context cleanly disconnects and reaps all child processes and MCP tools.
 *
 * @param options - Manager configuration, shared tool registry, and optional Cordis context.
 * @returns Started {@link McpManager} instance.
 */
export async function createMcpManager(options: McpManagerOptions): Promise<McpManager> {
  const manager = new McpManager(options)
  const graceMs = options.shutdownGraceMs ?? DEFAULT_MCP_SHUTDOWN_GRACE_MS

  if (options.ctx) {
    await orderedEffect(
      options.ctx,
      async function* () {
        await manager.start()
        yield async () => {
          await manager.shutdownAll({ graceMs })
        }
      },
      MCP_EFFECT_LABEL,
    )
    return manager
  }

  await manager.start()
  return manager
}
