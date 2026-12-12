import { type ChildProcess, spawn } from 'node:child_process'
import {
  buildMcpCallToolParams,
  buildMcpInitializeParams,
  createMcpError,
  createMcpJsonRpcError,
  DEFAULT_MCP_CALL_TIMEOUT_MS,
  DEFAULT_MCP_SHUTDOWN_GRACE_MS,
  JSONRPC_VERSION,
  type JsonRpcId,
  type JsonRpcNotification,
  type JsonRpcRequest,
  McpErrorCode,
  type McpLogger,
  McpMethod,
  type McpNotification,
  type McpServerConfig,
  type McpToolCallMeta,
  type McpToolCallResult,
  type McpToolDescriptor,
  type McpTransport,
  parseMcpToolCallResult,
  parseMcpToolsListPage,
} from '@elysia-ai/agent'
import { type Disposable, isPlainRecord } from '@elysia-ai/kernel'

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_GATEWAY_TIMEOUT = 504
const MAX_STDIO_LINE_BUFFER_BYTES = 4_194_304
const MAX_STDERR_LOG_CHARS = 512
const MAX_LIST_TOOLS_PAGES = 32
const FORCE_KILL_SETTLE_TIMEOUT_MS = 1_000
const CLEAN_EXIT_CODE = 0
const WINDOWS_PLATFORM = 'win32'
const TASKKILL_BINARY = 'taskkill'
const TASKKILL_PID_FLAG = '/PID'
const TASKKILL_TREE_FLAG = '/T'
const TASKKILL_FORCE_FLAG = '/F'
const NUL_CHAR = '\0'
const NEWLINE_CHAR = '\n'
const ABORT_EVENT_NAME = 'abort' as const
const SIGTERM_SIGNAL: NodeJS.Signals = 'SIGTERM'
const SIGKILL_SIGNAL: NodeJS.Signals = 'SIGKILL'

/**
 * Strict OS environment variable allowlist passed to spawned `stdio` MCP child processes.
 *
 * Host credentials (`OPENAI_API_KEY`, `ANTHROPIC_API_KEY`, `AWS_SECRET_ACCESS_KEY`,
 * `DATABASE_URL`, `ELYSIA_*`, etc.) are deliberately excluded by default.
 */
export const DEFAULT_STDIO_ENV_ALLOWLIST: readonly string[] = Object.freeze([
  'PATH',
  'HOME',
  'LANG',
  'LC_ALL',
  'LC_CTYPE',
  'TERM',
  'TMPDIR',
  'TMP',
  'TEMP',
  'USER',
  'LOGNAME',
  'TZ',
  'NODE_ENV',
  'NO_COLOR',
  'SYSTEMROOT',
  'COMSPEC',
  'PATHEXT',
  'WINDIR',
  'USERPROFILE',
  'HOMEDRIVE',
  'HOMEPATH',
  'APPDATA',
  'LOCALAPPDATA',
  'SYSTEMDRIVE',
])

/** Injectable child process spawn factory used for deterministic transport testing. */
export type StdioSpawnFn = (
  command: string,
  args: readonly string[],
  options: {
    readonly cwd?: string
    readonly env: NodeJS.ProcessEnv
    readonly stdio: ['pipe', 'pipe', 'pipe']
    readonly windowsHide: boolean
    readonly detached: boolean
  },
) => ChildProcess

/**
 * Construction options for {@link StdioMcpTransport}.
 */
export interface StdioMcpTransportOptions {
  /** Declarative server configuration (`transport` must be `'stdio'`). */
  readonly config: McpServerConfig
  /** Default JSON-RPC request timeout in milliseconds. */
  readonly defaultTimeoutMs?: number
  /** Optional custom allowlist overriding {@link DEFAULT_STDIO_ENV_ALLOWLIST}. */
  readonly envAllowlist?: readonly string[]
  /** Optional base environment object (defaults to `process.env`). */
  readonly baseEnv?: Readonly<Record<string, string | undefined>>
  /** Optional structured logger for child stderr and protocol diagnostics. */
  readonly logger?: McpLogger
  /** Optional injectable spawn function replacing `node:child_process.spawn`. */
  readonly spawnFn?: StdioSpawnFn
  /** Optional OS platform override for deterministic cross-platform cleanup tests. */
  readonly platform?: NodeJS.Platform
  /** Optional injectable `taskkill` spawn factory for deterministic Win32 process-tree cleanup tests. */
  readonly taskkillSpawnFn?: (
    command: string,
    args: readonly string[],
    options: {
      readonly stdio: 'ignore'
      readonly shell: false
      readonly windowsHide: true
    },
  ) => ChildProcess
}

type TaskkillSpawnFn = NonNullable<StdioMcpTransportOptions['taskkillSpawnFn']>

interface PendingRpcRequest {
  readonly method: string
  readonly resolve: (value: unknown) => void
  readonly reject: (reason: unknown) => void
  readonly cleanup: () => void
}

/**
 * Filter a host environment dictionary through an explicit allowlist and merge per-server
 * environment overrides without leaking host API keys or secrets to external MCP servers.
 *
 * @param baseEnv - Source host environment variables (typically `process.env`).
 * @param explicitEnv - Server-specific environment overrides declared in config.
 * @param allowlist - Allowed host variable names (matched case-insensitively).
 * @returns Sanitized environment object safe to pass to `child_process.spawn`.
 */
export function buildSafeStdioEnv(
  baseEnv: Readonly<Record<string, string | undefined>>,
  explicitEnv?: Readonly<Record<string, string>>,
  allowlist: readonly string[] = DEFAULT_STDIO_ENV_ALLOWLIST,
): NodeJS.ProcessEnv {
  const allowedUpperKeys = new Set(allowlist.map((key) => key.toUpperCase()))
  const sanitized: NodeJS.ProcessEnv = {}

  for (const [key, value] of Object.entries(baseEnv)) {
    if (value === undefined) continue
    if (!allowedUpperKeys.has(key.toUpperCase())) continue
    sanitized[key] = value
  }

  if (explicitEnv) {
    for (const [key, value] of Object.entries(explicitEnv)) {
      if (key.length === 0 || key.includes(NUL_CHAR) || value.includes(NUL_CHAR)) {
        throw createMcpError(
          McpErrorCode.INVALID_CONFIG,
          `Invalid stdio environment override for key "${key}"`,
          { httpStatus: HTTP_STATUS_BAD_REQUEST, details: { key } },
        )
      }
      sanitized[key] = value
    }
  }

  return sanitized
}

function defaultSpawnChild(
  command: string,
  args: readonly string[],
  options: Parameters<StdioSpawnFn>[2],
): ChildProcess {
  return spawn(command, [...args], {
    cwd: options.cwd,
    env: options.env,
    stdio: options.stdio,
    windowsHide: options.windowsHide,
    detached: options.detached,
  })
}

function defaultTaskkillSpawn(
  command: string,
  args: readonly string[],
  options: Parameters<TaskkillSpawnFn>[2],
): ChildProcess {
  return spawn(command, [...args], {
    stdio: options.stdio,
    shell: options.shell,
    windowsHide: options.windowsHide,
  })
}

function killDirectChildSafely(child: ChildProcess, signal: NodeJS.Signals): void {
  if (child.exitCode !== null || child.signalCode !== null) return
  try {
    child.kill(signal)
  } catch {
    // Child exited concurrently.
  }
}

function killWindowsProcessTree(child: ChildProcess, taskkillSpawnFn: TaskkillSpawnFn): void {
  const pid = child.pid
  if (pid === undefined || !Number.isInteger(pid) || pid <= 0) {
    killDirectChildSafely(child, SIGKILL_SIGNAL)
    return
  }
  try {
    const killer = taskkillSpawnFn(
      TASKKILL_BINARY,
      [TASKKILL_PID_FLAG, String(pid), TASKKILL_TREE_FLAG, TASKKILL_FORCE_FLAG],
      { stdio: 'ignore', shell: false, windowsHide: true },
    )
    killer.once('error', () => killDirectChildSafely(child, SIGKILL_SIGNAL))
    killer.once('exit', (code) => {
      if (code !== CLEAN_EXIT_CODE) killDirectChildSafely(child, SIGKILL_SIGNAL)
    })
    killer.unref?.()
  } catch {
    killDirectChildSafely(child, SIGKILL_SIGNAL)
  }
}

function signalChildProcess(
  child: ChildProcess,
  signal: NodeJS.Signals,
  isDetached: boolean,
  platform: NodeJS.Platform,
  taskkillSpawnFn: TaskkillSpawnFn,
): void {
  if (child.exitCode !== null || child.signalCode !== null) return
  if (platform === WINDOWS_PLATFORM && signal === SIGKILL_SIGNAL) {
    killWindowsProcessTree(child, taskkillSpawnFn)
    return
  }
  if (isDetached && platform !== WINDOWS_PLATFORM && child.pid !== undefined) {
    try {
      process.kill(-child.pid, signal)
      return
    } catch {
      // Process group may already have exited; fall back to direct child signal.
    }
  }
  killDirectChildSafely(child, signal)
}

function waitForChildExit(child: ChildProcess, timeoutMs: number): Promise<boolean> {
  if (child.exitCode !== null || child.signalCode !== null) {
    return Promise.resolve(true)
  }
  return new Promise<boolean>((resolve) => {
    const finish = (hasExited: boolean): void => {
      clearTimeout(timer)
      child.off('exit', onExit)
      child.off('close', onExit)
      resolve(hasExited)
    }
    const onExit = (): void => finish(true)
    const timer = setTimeout(() => finish(false), timeoutMs)
    timer.unref?.()
    child.once('exit', onExit)
    child.once('close', onExit)
  })
}

/**
 * Newline-delimited JSON-RPC 2.0 `stdio` MCP transport built on `node:child_process`.
 *
 * Enforces strict host environment variable allowlisting, request timeouts, `AbortSignal`
 * cancellation, and graceful EOF/`SIGTERM` shutdown with `SIGKILL` fallback.
 */
export class StdioMcpTransport implements McpTransport {
  /** Configured identifier of the owning MCP server. */
  readonly serverId: string
  readonly #command: string
  readonly #config: McpServerConfig
  readonly #defaultTimeoutMs: number
  readonly #envAllowlist: readonly string[]
  readonly #baseEnv: Readonly<Record<string, string | undefined>>
  readonly #logger: McpLogger | undefined
  readonly #spawnFn: StdioSpawnFn
  readonly #platform: NodeJS.Platform
  readonly #taskkillSpawnFn: TaskkillSpawnFn

  #child: ChildProcess | null = null
  #isDetached = false
  #isConnected = false
  #isClosing = false
  #nextRequestId = 1
  #stdoutBuffer = ''
  readonly #pending = new Map<JsonRpcId, PendingRpcRequest>()
  readonly #notificationHandlers = new Set<(notification: McpNotification) => void>()
  readonly #closeHandlers = new Set<(reason?: Error) => void>()

  /**
   * Construct a {@link StdioMcpTransport} for a configured `stdio` MCP server.
   *
   * @param options - Server config, timeout, allowlist, logger, and optional spawn factory.
   */
  constructor(options: StdioMcpTransportOptions) {
    if (!options.config.command || options.config.command.trim().length === 0) {
      throw createMcpError(
        McpErrorCode.INVALID_CONFIG,
        `Stdio MCP server "${options.config.id}" requires a non-empty "command"`,
        { httpStatus: HTTP_STATUS_BAD_REQUEST, details: { serverId: options.config.id } },
      )
    }
    this.serverId = options.config.id
    this.#command = options.config.command.trim()
    this.#config = options.config
    this.#defaultTimeoutMs =
      options.config.timeoutMs ?? options.defaultTimeoutMs ?? DEFAULT_MCP_CALL_TIMEOUT_MS
    this.#envAllowlist = options.envAllowlist ?? DEFAULT_STDIO_ENV_ALLOWLIST
    this.#baseEnv = options.baseEnv ?? process.env
    this.#logger = options.logger
    this.#spawnFn = options.spawnFn ?? defaultSpawnChild
    this.#platform = options.platform ?? process.platform
    this.#taskkillSpawnFn = options.taskkillSpawnFn ?? defaultTaskkillSpawn
  }

  /** Whether the stdio child process is alive and initialized. */
  get isConnected(): boolean {
    return this.#isConnected
  }

  /**
   * Spawn the child process with an allowlisted environment and complete the MCP
   * `initialize` + `notifications/initialized` handshake.
   *
   * @param signal - Optional cancellation signal aborting connection setup.
   */
  async connect(signal?: AbortSignal): Promise<void> {
    if (this.#isConnected) return
    signal?.throwIfAborted()

    this.#isClosing = false
    this.#stdoutBuffer = ''
    const safeEnv = buildSafeStdioEnv(this.#baseEnv, this.#config.env, this.#envAllowlist)
    this.#isDetached = this.#platform !== WINDOWS_PLATFORM

    const child = this.#spawnFn(this.#command, this.#config.args ?? [], {
      cwd: this.#config.cwd,
      env: safeEnv,
      stdio: ['pipe', 'pipe', 'pipe'],
      windowsHide: true,
      detached: this.#isDetached,
    })
    this.#child = child
    this.#attachChildListeners(child)

    try {
      await this.#sendRequest(McpMethod.INITIALIZE, buildMcpInitializeParams(), {
        signal,
        timeoutMs: this.#defaultTimeoutMs,
      })
      this.#sendNotification(McpMethod.INITIALIZED_NOTIFICATION)
      this.#isConnected = true
    } catch (error: unknown) {
      await this.close({ graceMs: FORCE_KILL_SETTLE_TIMEOUT_MS })
      throw error
    }
  }

  /**
   * Fetch all tool descriptors exposed by the stdio MCP server across paginated `tools/list` pages.
   *
   * @param signal - Optional cancellation signal.
   * @returns Frozen list of {@link McpToolDescriptor} entries.
   */
  async listTools(signal?: AbortSignal): Promise<readonly McpToolDescriptor[]> {
    this.#assertConnected()
    const collected: McpToolDescriptor[] = []
    let cursor: string | undefined

    for (let page = 0; page < MAX_LIST_TOOLS_PAGES; page += 1) {
      signal?.throwIfAborted()
      const params = cursor !== undefined ? { cursor } : undefined
      const raw = await this.#sendRequest(McpMethod.TOOLS_LIST, params, {
        signal,
        timeoutMs: this.#defaultTimeoutMs,
      })
      const parsedPage = parseMcpToolsListPage(raw, this.serverId)
      collected.push(...parsedPage.tools)
      if (!parsedPage.nextCursor) {
        return Object.freeze(collected)
      }
      cursor = parsedPage.nextCursor
    }

    throw createMcpError(
      McpErrorCode.PROTOCOL_ERROR,
      `MCP server "${this.serverId}" exceeded maximum tools/list pagination depth (${String(MAX_LIST_TOOLS_PAGES)})`,
      { details: { serverId: this.serverId } },
    )
  }

  /**
   * Invoke a remote MCP tool over JSON-RPC `tools/call`.
   *
   * @param toolName - Raw tool name declared by the MCP server.
   * @param args - Validated tool input object.
   * @param meta - Optional session metadata, timeout override, and cancellation signal.
   * @returns Normalized {@link McpToolCallResult}.
   */
  async callTool(
    toolName: string,
    args: Readonly<Record<string, unknown>>,
    meta?: McpToolCallMeta,
  ): Promise<McpToolCallResult> {
    this.#assertConnected()
    const rawResult = await this.#sendRequest(
      McpMethod.TOOLS_CALL,
      buildMcpCallToolParams(toolName, args, meta),
      {
        signal: meta?.signal,
        timeoutMs: meta?.timeoutMs ?? this.#defaultTimeoutMs,
      },
    )
    return parseMcpToolCallResult(rawResult, this.serverId, toolName)
  }

  /**
   * Subscribe to server-initiated JSON-RPC notifications (e.g. `notifications/tools/list_changed`).
   *
   * @param handler - Callback receiving each decoded {@link McpNotification}.
   * @returns Synchronous {@link Disposable} detaching the handler.
   */
  onNotification(handler: (notification: McpNotification) => void): Disposable {
    this.#notificationHandlers.add(handler)
    return () => {
      this.#notificationHandlers.delete(handler)
    }
  }

  /**
   * Subscribe to unexpected child process exits or transport errors.
   *
   * @param handler - Callback invoked when the transport drops unexpectedly.
   * @returns Synchronous {@link Disposable} detaching the handler.
   */
  onClose(handler: (reason?: Error) => void): Disposable {
    this.#closeHandlers.add(handler)
    return () => {
      this.#closeHandlers.delete(handler)
    }
  }

  /**
   * Gracefully shut down the stdio child process (closing `stdin` + `SIGTERM`), escalating to
   * `SIGKILL` if the process does not terminate within `graceMs`.
   *
   * @param options - Optional graceful shutdown wait window in milliseconds.
   */
  async close(options?: { readonly graceMs?: number }): Promise<void> {
    const child = this.#child
    this.#isClosing = true
    this.#isConnected = false
    this.#child = null

    const closedError = createMcpError(
      McpErrorCode.TRANSPORT_CLOSED,
      `MCP stdio transport "${this.serverId}" closed`,
      { details: { serverId: this.serverId } },
    )
    this.#rejectAllPending(closedError)

    if (!child) return
    const graceMs = options?.graceMs ?? DEFAULT_MCP_SHUTDOWN_GRACE_MS

    try {
      child.stdin?.end()
    } catch {
      // Stdin may already be destroyed.
    }
    if (this.#platform !== WINDOWS_PLATFORM) {
      this.#signalChild(child, SIGTERM_SIGNAL)
    }

    const hasExitedGracefully = await waitForChildExit(child, graceMs)
    if (!hasExitedGracefully) {
      this.#signalChild(child, SIGKILL_SIGNAL)
      const hasExitedAfterKill = await waitForChildExit(child, FORCE_KILL_SETTLE_TIMEOUT_MS)
      if (!hasExitedAfterKill) {
        killDirectChildSafely(child, SIGKILL_SIGNAL)
      }
    }
  }

  #signalChild(child: ChildProcess, signal: NodeJS.Signals): void {
    signalChildProcess(child, signal, this.#isDetached, this.#platform, this.#taskkillSpawnFn)
  }

  #terminateChildOnError(child: ChildProcess): void {
    if (child.exitCode !== null || child.signalCode !== null) return
    if (this.#platform === WINDOWS_PLATFORM) {
      this.#signalChild(child, SIGKILL_SIGNAL)
      return
    }
    this.#signalChild(child, SIGTERM_SIGNAL)
    const escalateTimer = setTimeout(() => {
      this.#signalChild(child, SIGKILL_SIGNAL)
    }, FORCE_KILL_SETTLE_TIMEOUT_MS)
    escalateTimer.unref?.()
    child.once('exit', () => clearTimeout(escalateTimer))
  }

  #assertConnected(): void {
    if (!this.#isConnected || !this.#child) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP stdio transport "${this.serverId}" is not connected`,
        { retryable: true, details: { serverId: this.serverId } },
      )
    }
  }

  #attachChildListeners(child: ChildProcess): void {
    child.stdin?.on('error', (error: Error) => {
      if (this.#isClosing) return
      this.#terminateChildOnError(child)
      this.#handleUnexpectedExit(
        createMcpError(
          McpErrorCode.TRANSPORT_ERROR,
          `MCP stdio stdin "${this.serverId}" error: ${error.message}`,
          { retryable: true, cause: error, details: { serverId: this.serverId } },
        ),
      )
    })

    child.stdout?.setEncoding('utf8')
    child.stdout?.on('data', (chunk: string) => {
      this.#handleStdoutChunk(chunk)
    })

    child.stderr?.setEncoding('utf8')
    child.stderr?.on('data', (chunk: string) => {
      const snippet = chunk.trim().slice(0, MAX_STDERR_LOG_CHARS)
      if (snippet.length > 0) {
        this.#logger?.debug({ serverId: this.serverId, stderr: snippet }, 'mcp stdio stderr')
      }
    })

    child.once('error', (error: Error) => {
      this.#handleUnexpectedExit(
        createMcpError(
          McpErrorCode.TRANSPORT_ERROR,
          `MCP stdio process "${this.serverId}" error: ${error.message}`,
          { retryable: true, cause: error, details: { serverId: this.serverId } },
        ),
      )
    })

    child.once('exit', (code, signal) => {
      this.#handleUnexpectedExit(
        createMcpError(
          McpErrorCode.TRANSPORT_CLOSED,
          `MCP stdio process "${this.serverId}" exited unexpectedly (code=${String(code)}, signal=${String(signal)})`,
          { retryable: true, details: { serverId: this.serverId, code, signal } },
        ),
      )
    })
  }

  #handleStdoutChunk(chunk: string): void {
    this.#stdoutBuffer += chunk
    if (Buffer.byteLength(this.#stdoutBuffer, 'utf8') > MAX_STDIO_LINE_BUFFER_BYTES) {
      this.#stdoutBuffer = ''
      const runawayChild = this.#child
      if (runawayChild) {
        this.#signalChild(runawayChild, SIGKILL_SIGNAL)
      }
      const overflowError = createMcpError(
        McpErrorCode.PROTOCOL_ERROR,
        `MCP stdio server "${this.serverId}" exceeded line buffer limit`,
        { details: { serverId: this.serverId } },
      )
      this.#handleUnexpectedExit(overflowError)
      return
    }

    let newlineIndex = this.#stdoutBuffer.indexOf(NEWLINE_CHAR)
    while (newlineIndex >= 0) {
      const rawLine = this.#stdoutBuffer.slice(0, newlineIndex).trim()
      this.#stdoutBuffer = this.#stdoutBuffer.slice(newlineIndex + 1)
      if (rawLine.length > 0) {
        this.#processInboundLine(rawLine)
      }
      newlineIndex = this.#stdoutBuffer.indexOf(NEWLINE_CHAR)
    }
  }

  #processInboundLine(rawLine: string): void {
    let parsed: unknown
    try {
      parsed = JSON.parse(rawLine)
    } catch (error: unknown) {
      this.#logger?.warn(
        { serverId: this.serverId, err: error },
        'ignoring non-JSON line from stdio MCP server',
      )
      return
    }

    if (!isPlainRecord(parsed)) return
    const hasId = typeof parsed.id === 'number' || typeof parsed.id === 'string'
    if (hasId) {
      this.#resolvePendingResponse(parsed.id as JsonRpcId, parsed)
      return
    }
    if (typeof parsed.method === 'string') {
      this.#emitNotification({
        method: parsed.method,
        params: isPlainRecord(parsed.params) ? parsed.params : undefined,
      })
    }
  }

  #resolvePendingResponse(id: JsonRpcId, message: Readonly<Record<string, unknown>>): void {
    const entry = this.#pending.get(id)
    if (!entry) return
    this.#pending.delete(id)
    entry.cleanup()

    if (isPlainRecord(message.error)) {
      entry.reject(createMcpJsonRpcError(this.serverId, entry.method, message.error))
      return
    }
    entry.resolve(message.result)
  }

  #emitNotification(notification: McpNotification): void {
    for (const handler of this.#notificationHandlers) {
      try {
        handler(notification)
      } catch (error: unknown) {
        this.#logger?.warn(
          { serverId: this.serverId, method: notification.method, err: error },
          'mcp notification handler threw',
        )
      }
    }
  }

  #handleUnexpectedExit(reason: Error): void {
    const shouldNotifyClose = !this.#isClosing && (this.#isConnected || this.#child !== null)
    this.#isConnected = false
    this.#child = null
    this.#rejectAllPending(reason)
    if (!shouldNotifyClose) return

    for (const handler of this.#closeHandlers) {
      try {
        handler(reason)
      } catch (error: unknown) {
        this.#logger?.warn({ serverId: this.serverId, err: error }, 'mcp close handler threw')
      }
    }
  }

  #rejectAllPending(reason: Error): void {
    for (const entry of this.#pending.values()) {
      entry.cleanup()
      entry.reject(reason)
    }
    this.#pending.clear()
  }

  #writeFrame(frame: JsonRpcRequest | JsonRpcNotification): void {
    const stdin = this.#child?.stdin
    if (!stdin || stdin.destroyed || !stdin.writable) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP stdio server "${this.serverId}" stdin is not writable`,
        { retryable: true, details: { serverId: this.serverId } },
      )
    }
    stdin.write(`${JSON.stringify(frame)}${NEWLINE_CHAR}`)
  }

  #sendNotification(method: string, params?: Readonly<Record<string, unknown>>): void {
    const notification: JsonRpcNotification =
      params !== undefined
        ? { jsonrpc: JSONRPC_VERSION, method, params }
        : { jsonrpc: JSONRPC_VERSION, method }
    this.#writeFrame(notification)
  }

  #sendRequest(
    method: string,
    params: Readonly<Record<string, unknown>> | undefined,
    options: { readonly signal?: AbortSignal; readonly timeoutMs: number },
  ): Promise<unknown> {
    options.signal?.throwIfAborted()
    const id = this.#nextRequestId
    this.#nextRequestId += 1

    const request: JsonRpcRequest =
      params !== undefined
        ? { jsonrpc: JSONRPC_VERSION, id, method, params }
        : { jsonrpc: JSONRPC_VERSION, id, method }

    return new Promise<unknown>((resolve, reject) => {
      const onAbort = (): void => {
        this.#cancelPendingRequest(id, 'aborted', options.signal?.reason)
      }
      const timeoutHandle = setTimeout(() => {
        const timeoutErr = createMcpError(
          McpErrorCode.REQUEST_TIMEOUT,
          `MCP stdio request "${method}" to "${this.serverId}" timed out after ${String(options.timeoutMs)}ms`,
          {
            httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
            retryable: true,
            details: { serverId: this.serverId, method, timeoutMs: options.timeoutMs },
          },
        )
        this.#cancelPendingRequest(id, 'timeout', timeoutErr)
      }, options.timeoutMs)
      timeoutHandle.unref?.()

      const cleanup = (): void => {
        clearTimeout(timeoutHandle)
        options.signal?.removeEventListener(ABORT_EVENT_NAME, onAbort)
      }

      this.#pending.set(id, { method, resolve, reject, cleanup })
      options.signal?.addEventListener(ABORT_EVENT_NAME, onAbort, { once: true })

      try {
        this.#writeFrame(request)
      } catch (error: unknown) {
        this.#pending.delete(id)
        cleanup()
        reject(error)
      }
    })
  }

  #cancelPendingRequest(id: JsonRpcId, reasonLabel: string, error: unknown): void {
    const entry = this.#pending.get(id)
    if (!entry) return
    this.#pending.delete(id)
    entry.cleanup()
    try {
      this.#sendNotification(McpMethod.CANCELLED_NOTIFICATION, {
        requestId: id,
        reason: reasonLabel,
      })
    } catch {
      // Transport may already be closed when cancellation fires.
    }
    entry.reject(error)
  }
}
