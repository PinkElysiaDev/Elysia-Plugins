import type { ChildProcess } from 'node:child_process'
import { EventEmitter } from 'node:events'
import { PassThrough } from 'node:stream'
import {
  createToolRegistry,
  McpErrorCode,
  McpIsolationMode,
  McpMethod,
  type McpNotification,
  type McpServerConfig,
  McpServerState,
  McpSwapIssueCode,
  type McpToolCallMeta,
  type McpToolCallResult,
  type McpToolDescriptor,
  type McpTransport,
  McpTransportType,
  type PrincipalRef,
  SandboxMode,
  ToolApprovalPolicy,
  type ToolEntry,
  type ToolLogger,
  ToolRiskLevel,
  type ToolRunContext,
} from '@elysia-ai/agent'
import { createRootContext, type Disposable } from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'
import {
  buildSafeStdioEnv,
  computeMcpReconnectDelayMs,
  createMcpManager,
  formatMcpToolName,
  HttpMcpTransport,
  isPrivateOrReservedIp,
  McpAtomicSwapper,
  type McpFetchFn,
  McpManager,
  type McpResolvedAddress,
  parseMcpToolName,
  StdioMcpTransport,
  validateMcpInputSchema,
} from '../src/index.ts'

const HTTP_STATUS_OK = 200
const HTTP_STATUS_ACCEPTED = 202
const HTTP_STATUS_MOVED = 302
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_GATEWAY_TIMEOUT = 504
const CONCURRENT_SESSION_COUNT = 50
const STDIO_DEFAULT_TIMEOUT_MS = 5_000
const SLOW_OP_DELAY_MS = 5_000
const CONDITION_WAIT_TIMEOUT_MS = 2_000
const CONDITION_POLL_INTERVAL_MS = 10
const SHORT_RPC_TIMEOUT_MS = 120
const FORCE_KILL_GRACE_MS = 80
const FAST_RECONNECT_INITIAL_MS = 15
const FAST_RECONNECT_MAX_MS = 60
const MAX_RECONNECT_LIMIT_TWO = 2
const PERSISTENT_OUTAGE_FAILURE_COUNT = 10
const EXPECTED_TRANSPORTS_AFTER_RECOVERY = 3
const PER_SESSION_TEST_SESSIONS = 2
const EXPECTED_PER_SESSION_TRANSPORTS = 3
const SSE_KEEPALIVE_TIMEOUT_MS = 500
const JSONRPC_INTERNAL_ERROR_CODE = -32603
const GEN_1_TOOL_COUNT = 3
const GEN_2_TOOL_COUNT = 4
const EXPECTED_BACKOFF_ATTEMPT_1_MS = 1_000
const EXPECTED_BACKOFF_ATTEMPT_2_MS = 2_000
const EXPECTED_BACKOFF_ATTEMPT_3_MS = 4_000
const EXPECTED_BACKOFF_ATTEMPT_4_MS = 8_000
const EXPECTED_BACKOFF_ATTEMPT_5_MS = 16_000
const EXPECTED_BACKOFF_ATTEMPT_6_MS = 32_000
const EXPECTED_BACKOFF_CAPPED_MS = 60_000
const DETERMINISTIC_MIDPOINT_RANDOM = 0.5
const PUBLIC_IPV4_RECORD: readonly McpResolvedAddress[] = Object.freeze([
  Object.freeze({ address: '93.184.216.34', family: 4 as const }),
])
const PRIVATE_IPV4_RECORD: readonly McpResolvedAddress[] = Object.freeze([
  Object.freeze({ address: '127.0.0.1', family: 4 as const }),
])

const TEST_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: 'user-mcp-1',
  displayName: 'MCP Tester',
  role: 'admin',
  isAdmin: true,
})

const NOOP_LOGGER: ToolLogger = {
  debug() {},
  info() {},
  warn() {},
  error() {},
}

const cleanupCallbacks: (() => Promise<void> | void)[] = []

afterEach(async () => {
  for (const cleanup of cleanupCallbacks.splice(0).reverse()) {
    await cleanup()
  }
})

function createToolRunContext(
  sessionId: string,
  signal: AbortSignal = new AbortController().signal,
): ToolRunContext {
  return Object.freeze({
    sessionId,
    turnId: `turn-${sessionId}`,
    stepId: 'step-1',
    toolCallId: `tc-${sessionId}`,
    principal: TEST_PRINCIPAL,
    signal,
    sandboxMode: SandboxMode.OFF,
    escalated: false,
    logger: NOOP_LOGGER,
  })
}

function createGithubConfig(overrides: Partial<McpServerConfig> = {}): McpServerConfig {
  return Object.freeze({
    id: overrides.id ?? 'github',
    transport: overrides.transport ?? McpTransportType.STDIO,
    command: overrides.command ?? process.execPath,
    args: overrides.args ?? [],
    env: overrides.env,
    url: overrides.url,
    headers: overrides.headers,
    isolation: overrides.isolation ?? McpIsolationMode.WORKSPACE,
    deferredTools: overrides.deferredTools ?? true,
    enabled: overrides.enabled ?? true,
    timeoutMs: overrides.timeoutMs,
    allowPrivateNetwork: overrides.allowPrivateNetwork,
  })
}

function createValidDescriptors(): readonly McpToolDescriptor[] {
  return Object.freeze([
    {
      name: 'list_prs',
      description: 'List open pull requests',
      inputSchema: {
        type: 'object',
        properties: {
          repo: { type: 'string', description: 'owner/name repository' },
          limit: { type: 'integer' },
        },
        required: ['repo'],
        additionalProperties: false,
      },
      annotations: { readOnlyHint: true },
    },
    {
      name: 'get_issue',
      description: 'Fetch a single GitHub issue',
      inputSchema: {
        type: 'object',
        properties: {
          repo: { type: 'string' },
          issueNumber: { type: 'integer' },
        },
        required: ['repo', 'issueNumber'],
      },
      annotations: { readOnlyHint: true },
    },
    {
      name: 'create_comment',
      description: 'Post a comment on an issue',
      inputSchema: {
        type: 'object',
        properties: {
          repo: { type: 'string' },
          body: { type: 'string' },
        },
        required: ['repo', 'body'],
      },
      annotations: { destructiveHint: true },
    },
  ])
}

class MockMcpTransport implements McpTransport {
  readonly serverId: string
  descriptors: readonly McpToolDescriptor[]
  connectShouldFailCount = 0
  connectCalls = 0
  closeCalls = 0
  readonly recordedCalls: {
    readonly toolName: string
    readonly args: Readonly<Record<string, unknown>>
    readonly meta?: McpToolCallMeta
  }[] = []
  #isConnected = false
  readonly #notificationHandlers = new Set<(notification: McpNotification) => void>()
  readonly #closeHandlers = new Set<(reason?: Error) => void>()

  constructor(serverId: string, descriptors: readonly McpToolDescriptor[]) {
    this.serverId = serverId
    this.descriptors = descriptors
  }

  get isConnected(): boolean {
    return this.#isConnected
  }

  async connect(): Promise<void> {
    this.connectCalls += 1
    if (this.connectShouldFailCount > 0) {
      this.connectShouldFailCount -= 1
      throw new Error('simulated connection failure')
    }
    this.#isConnected = true
  }

  async listTools(): Promise<readonly McpToolDescriptor[]> {
    return this.descriptors
  }

  async callTool(
    toolName: string,
    args: Readonly<Record<string, unknown>>,
    meta?: McpToolCallMeta,
  ): Promise<McpToolCallResult> {
    this.recordedCalls.push({ toolName, args, meta })
    return {
      content: [{ type: 'text', text: JSON.stringify({ toolName, sessionId: meta?.sessionId }) }],
      isError: false,
    }
  }

  onNotification(handler: (notification: McpNotification) => void): Disposable {
    this.#notificationHandlers.add(handler)
    return () => {
      this.#notificationHandlers.delete(handler)
    }
  }

  onClose(handler: (reason?: Error) => void): Disposable {
    this.#closeHandlers.add(handler)
    return () => {
      this.#closeHandlers.delete(handler)
    }
  }

  emitNotification(notification: McpNotification): void {
    for (const handler of this.#notificationHandlers) {
      handler(notification)
    }
  }

  simulateUnexpectedDisconnect(reason = new Error('socket reset')): void {
    this.#isConnected = false
    for (const handler of this.#closeHandlers) {
      handler(reason)
    }
  }

  async close(): Promise<void> {
    this.#isConnected = false
    this.closeCalls += 1
  }
}

async function waitForCondition(
  predicate: () => boolean,
  timeoutMs = CONDITION_WAIT_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error('Timed out waiting for expected asynchronous condition')
    }
    await new Promise<void>((resolve) => setTimeout(resolve, CONDITION_POLL_INTERVAL_MS))
  }
}

const INLINE_STDIO_MCP_SERVER_SCRIPT = `
const readline = require('node:readline');
const rl = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
function send(msg) { process.stdout.write(JSON.stringify(msg) + '\\n'); }
rl.on('line', (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-03-26', capabilities: { tools: { listChanged: true } } } });
    return;
  }
  if (msg.method === 'tools/list') {
    send({
      jsonrpc: '2.0',
      id: msg.id,
      result: {
        tools: [
          { name: 'inspect_env', description: 'Inspect child env', inputSchema: { type: 'object', properties: {} } },
          { name: 'slow_op', description: 'Slow operation', inputSchema: { type: 'object', properties: { delayMs: { type: 'integer' } } } },
          { name: 'messageless_err', description: 'Returns JSON-RPC error without message', inputSchema: { type: 'object', properties: {} } }
        ]
      }
    });
    return;
  }
  if (msg.method === 'tools/call') {
    if (msg.params.name === 'messageless_err') {
      send({ jsonrpc: '2.0', id: msg.id, error: { code: -32603 } });
      return;
    }
    if (msg.params.name === 'inspect_env') {
      send({ jsonrpc: '2.0', method: 'notifications/tools/list_changed' });
      send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: JSON.stringify(process.env) }], isError: false } });
      return;
    }
    if (msg.params.name === 'slow_op') {
      const delayMs = Number(msg.params.arguments?.delayMs ?? 5000);
      setTimeout(() => {
        send({ jsonrpc: '2.0', id: msg.id, result: { content: [{ type: 'text', text: 'done' }], isError: false } });
      }, delayMs);
    }
  }
});
`

const INLINE_STUBBORN_CHILD_SCRIPT = `
process.stdin.resume();
process.stdin.on('end', () => { /* deliberately ignore EOF to test force kill */ });
process.on('SIGTERM', () => { /* deliberately ignore SIGTERM to test SIGKILL fallback */ });
const rl = require('node:readline').createInterface({ input: process.stdin });
rl.on('line', (line) => {
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-03-26' } }) + '\\n');
  }
});
setInterval(() => {}, 60000);
`

const INLINE_OVERFLOW_CHILD_SCRIPT = `
const rl = require('node:readline').createInterface({ input: process.stdin });
rl.on('line', (line) => {
  const msg = JSON.parse(line);
  if (msg.method === 'initialize') {
    process.stdout.write(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-03-26' } }) + '\\n');
    return;
  }
  if (msg.method === 'tools/call') {
    process.stdout.write('x'.repeat(5 * 1024 * 1024));
  }
});
setInterval(() => {}, 60000);
`

describe('McpAtomicSwapper two-phase generational swap and rollback', () => {
  it('installs Gen 1 as mcp__<server>__<tool> and rolls back entire Gen 2 on invalid schema or name conflict', async () => {
    const registry = createToolRegistry()
    const swapper = new McpAtomicSwapper(registry, NOOP_LOGGER)
    const config = createGithubConfig()

    const invokerCalls: string[] = []
    const invokeTool = async (
      toolName: string,
      args: Readonly<Record<string, unknown>>,
    ): Promise<McpToolCallResult> => {
      invokerCalls.push(`${toolName}:${JSON.stringify(args)}`)
      return { content: [{ type: 'text', text: `ok:${toolName}` }], isError: false }
    }

    // Gen 1: 3 valid tools
    const gen1 = swapper.swapGeneration({
      serverConfig: config,
      descriptors: createValidDescriptors(),
      invokeTool,
    })
    expect(gen1.ok).toBe(true)
    if (gen1.ok) {
      expect(gen1.generation).toBe(1)
      expect(gen1.toolCount).toBe(GEN_1_TOOL_COUNT)
    }

    const prToolName = formatMcpToolName('github', 'list_prs')
    expect(prToolName).toBe('mcp__github__list_prs')
    expect(parseMcpToolName(prToolName)).toEqual({ serverId: 'github', toolName: 'list_prs' })
    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(registry.list()).toHaveLength(0) // deferred by default
    const defs = registry.toLlmDefinitions({ includeDeferred: true })
    expect(defs).toHaveLength(GEN_1_TOOL_COUNT)
    expect(defs.find((def) => def.name === prToolName)?.inputSchema).toMatchObject({
      type: 'object',
      required: ['repo'],
    })

    // Gen 2a: 4 tools where the 4th has an invalid JSON Schema -> whole Gen 2 rolled back!
    const invalidGen2 = swapper.swapGeneration({
      serverConfig: config,
      descriptors: [
        ...createValidDescriptors(),
        {
          name: 'broken_tool',
          description: 'Has illegal schema type',
          inputSchema: { type: 'object', properties: { bad: { type: 'not_a_json_type' } } },
        },
      ],
      invokeTool,
    })
    expect(invalidGen2.ok).toBe(false)
    if (!invalidGen2.ok) {
      expect(invalidGen2.rolledBack).toBe(true)
      expect(invalidGen2.attemptedGeneration).toBe(2)
      expect(invalidGen2.activeGeneration).toBe(1)
      expect(invalidGen2.issues[0]?.code).toBe(McpSwapIssueCode.INVALID_SCHEMA)
    }
    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(registry.has('mcp__github__broken_tool')).toBe(false)
    expect(registry.has(prToolName)).toBe(true)

    // Gen 2b: Duplicate tool name inside the same batch -> whole batch rolled back!
    const duplicateGen2 = swapper.swapGeneration({
      serverConfig: config,
      descriptors: [
        { name: 'alpha', inputSchema: { type: 'object' } },
        { name: 'alpha', inputSchema: { type: 'object' } },
      ],
      invokeTool,
    })
    expect(duplicateGen2.ok).toBe(false)
    if (!duplicateGen2.ok) {
      expect(duplicateGen2.issues[0]?.code).toBe(McpSwapIssueCode.DUPLICATE_IN_BATCH)
    }
    expect(swapper.getActiveGeneration('github')).toBe(1)
    expect(registry.has('mcp__github__alpha')).toBe(false)

    // Gen 2c: Conflict with a non-owned registered tool -> whole batch rolled back!
    const foreignTool: ToolEntry<Record<string, unknown>, Record<string, unknown>> = {
      name: 'mcp__github__reserved_foreign',
      description: 'Pre-existing non-owned tool',
      inputSchema: z.object({}).loose(),
      readOnly: true,
      destructive: false,
      concurrencySafe: true,
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [],
      needsApproval: ToolApprovalPolicy.NEVER,
      async execute() {
        return { ok: true, content: [] }
      },
    }
    const disposeForeign = registry.register(foreignTool)

    const conflictGen2 = swapper.swapGeneration({
      serverConfig: config,
      descriptors: [
        ...createValidDescriptors(),
        { name: 'reserved_foreign', inputSchema: { type: 'object' } },
      ],
      invokeTool,
    })
    expect(conflictGen2.ok).toBe(false)
    if (!conflictGen2.ok) {
      expect(conflictGen2.issues[0]?.code).toBe(McpSwapIssueCode.CONFLICT_WITH_EXISTING)
    }
    expect(swapper.getActiveGeneration('github')).toBe(1)
    expect(registry.has('mcp__github__reserved_foreign')).toBe(true)
    disposeForeign()

    // Gen 2d: Late TOCTOU conflict between Phase 1 staging and Phase 2 commit -> rolled back cleanly!
    const stagedLate = swapper.stageGeneration({
      serverConfig: config,
      descriptors: [
        ...createValidDescriptors(),
        { name: 'reserved_foreign', inputSchema: { type: 'object' } },
      ],
      invokeTool,
    })
    expect(stagedLate.ok).toBe(true)
    const disposeLateForeign = registry.register(foreignTool)
    if (stagedLate.ok) {
      const lateCommit = swapper.commitStaged(stagedLate.staged)
      expect(lateCommit.ok).toBe(false)
      expect(swapper.getActiveGeneration('github')).toBe(1)
    }
    disposeLateForeign()

    // Gen 2e: Stale staged generation from Gen 1 MUST be rejected after Gen 2 commits!
    const staleStageFromGen1 = swapper.stageGeneration({
      serverConfig: config,
      descriptors: [{ name: 'stale_tool', inputSchema: { type: 'object' } }],
      invokeTool,
    })
    expect(staleStageFromGen1.ok).toBe(true)

    // Gen 2f: Clean valid upgrade -> atomically replaces Gen 1!
    const validGen2 = swapper.swapGeneration({
      serverConfig: config,
      descriptors: [
        ...createValidDescriptors(),
        { name: 'search_code', description: 'Search code', inputSchema: { type: 'object' } },
      ],
      invokeTool,
    })
    expect(validGen2.ok).toBe(true)
    if (validGen2.ok) {
      expect(validGen2.generation).toBe(2)
      expect(validGen2.previousGeneration).toBe(1)
      expect(validGen2.toolCount).toBe(GEN_2_TOOL_COUNT)
    }
    expect(registry.size).toBe(GEN_2_TOOL_COUNT)

    if (staleStageFromGen1.ok) {
      const staleCommit = swapper.commitStaged(staleStageFromGen1.staged)
      expect(staleCommit.ok).toBe(false)
      if (!staleCommit.ok) {
        expect(staleCommit.rolledBack).toBe(true)
        expect(staleCommit.activeGeneration).toBe(2)
        expect(staleCommit.issues[0]?.code).toBe(McpSwapIssueCode.STALE_GENERATION)
      }
      expect(registry.size).toBe(GEN_2_TOOL_COUNT)
      expect(registry.has('mcp__github__stale_tool')).toBe(false)
      expect(registry.has('mcp__github__search_code')).toBe(true)
    }

    const toolEntry = registry.get(prToolName)
    expect(toolEntry).toBeDefined()
    const execResult = await toolEntry?.execute(
      { repo: 'elysia/core' },
      createToolRunContext('sess-1'),
    )
    expect(execResult?.ok).toBe(true)
    expect(invokerCalls).toEqual(['list_prs:{"repo":"elysia/core"}'])

    expect(validateMcpInputSchema({ type: 'string' })).not.toBeNull()
    expect(validateMcpInputSchema(null)).not.toBeNull()
  })
})

describe('StdioMcpTransport child process protocol, env allowlist, timeout, and shutdown', () => {
  it('filters host secrets via strict env allowlist while allowing explicit per-server env overrides', async () => {
    const leakedBaseEnv = {
      ...process.env,
      OPENAI_API_KEY: 'sk-openai-host-secret',
      ANTHROPIC_API_KEY: 'sk-ant-host-secret',
      ELYSIA_MASTER_KEY: 'elysia-host-secret',
      DATABASE_URL: 'postgres://user:pass@db/prod',
    }
    const filtered = buildSafeStdioEnv(leakedBaseEnv, { MCP_EXPLICIT_FLAG: 'enabled' })
    expect(filtered.OPENAI_API_KEY).toBeUndefined()
    expect(filtered.ANTHROPIC_API_KEY).toBeUndefined()
    expect(filtered.ELYSIA_MASTER_KEY).toBeUndefined()
    expect(filtered.DATABASE_URL).toBeUndefined()
    expect(filtered.MCP_EXPLICIT_FLAG).toBe('enabled')

    const transport = new StdioMcpTransport({
      config: createGithubConfig({
        id: 'local-stdio',
        command: process.execPath,
        args: ['-e', INLINE_STDIO_MCP_SERVER_SCRIPT],
        env: { MCP_EXPLICIT_FLAG: 'from-server-config' },
      }),
      baseEnv: leakedBaseEnv,
      defaultTimeoutMs: STDIO_DEFAULT_TIMEOUT_MS,
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => transport.close({ graceMs: FORCE_KILL_GRACE_MS }))

    const notifications: McpNotification[] = []
    transport.onNotification((notif) => notifications.push(notif))

    await transport.connect()
    expect(transport.isConnected).toBe(true)

    const tools = await transport.listTools()
    expect(tools.map((item) => item.name)).toEqual(['inspect_env', 'slow_op', 'messageless_err'])

    // JSON-RPC error missing "message" field MUST still reject with MCP_TOOL_CALL_FAILED.
    await expect(transport.callTool('messageless_err', {})).rejects.toMatchObject({
      code: McpErrorCode.TOOL_CALL_FAILED,
    })

    const envCall = await transport.callTool('inspect_env', {})
    const childEnvJson = envCall.content[0]?.text ?? '{}'
    const childEnv = JSON.parse(childEnvJson) as Record<string, string>
    expect(childEnv.OPENAI_API_KEY).toBeUndefined()
    expect(childEnv.ANTHROPIC_API_KEY).toBeUndefined()
    expect(childEnv.ELYSIA_MASTER_KEY).toBeUndefined()
    expect(childEnv.DATABASE_URL).toBeUndefined()
    expect(childEnv.MCP_EXPLICIT_FLAG).toBe('from-server-config')
    expect(notifications.some((n) => n.method === McpMethod.TOOLS_LIST_CHANGED)).toBe(true)

    // Verify per-call timeout rejects with MCP_REQUEST_TIMEOUT.
    await expect(
      transport.callTool(
        'slow_op',
        { delayMs: SLOW_OP_DELAY_MS },
        { timeoutMs: SHORT_RPC_TIMEOUT_MS },
      ),
    ).rejects.toMatchObject({
      code: McpErrorCode.REQUEST_TIMEOUT,
      httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
    })

    // Verify AbortSignal cancellation aborts promptly.
    const abortController = new AbortController()
    const pendingSlow = transport.callTool(
      'slow_op',
      { delayMs: SLOW_OP_DELAY_MS },
      { signal: abortController.signal },
    )
    abortController.abort(new Error('turn cancelled'))
    await expect(pendingSlow).rejects.toThrow('turn cancelled')

    await transport.close({ graceMs: FORCE_KILL_GRACE_MS })
    expect(transport.isConnected).toBe(false)
  })

  it('escalates to SIGKILL when a stubborn stdio child ignores stdin EOF and SIGTERM', async () => {
    const transport = new StdioMcpTransport({
      config: createGithubConfig({
        id: 'stubborn-stdio',
        command: process.execPath,
        args: ['-e', INLINE_STUBBORN_CHILD_SCRIPT],
      }),
      defaultTimeoutMs: STDIO_DEFAULT_TIMEOUT_MS,
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => transport.close({ graceMs: FORCE_KILL_GRACE_MS }))

    await transport.connect()
    expect(transport.isConnected).toBe(true)
    await transport.close({ graceMs: FORCE_KILL_GRACE_MS })
    expect(transport.isConnected).toBe(false)
  })

  it('kills runaway stdio child process on stdout line buffer overflow and handles stdin errors without crashing', async () => {
    const transport = new StdioMcpTransport({
      config: createGithubConfig({
        id: 'overflow-stdio',
        command: process.execPath,
        args: ['-e', INLINE_OVERFLOW_CHILD_SCRIPT],
      }),
      defaultTimeoutMs: STDIO_DEFAULT_TIMEOUT_MS,
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => transport.close({ graceMs: FORCE_KILL_GRACE_MS }))

    let closeReason: Error | undefined
    transport.onClose((reason) => {
      closeReason = reason
    })

    await transport.connect()
    await expect(transport.callTool('flood', {})).rejects.toMatchObject({
      code: McpErrorCode.PROTOCOL_ERROR,
    })
    expect(transport.isConnected).toBe(false)
    expect(closeReason?.message).toContain('exceeded line buffer limit')
  })

  it('uses taskkill /PID <pid> /T /F on Windows timeout and terminates child on stdin error to prevent orphans', async () => {
    const createMockStdioChild = (
      pid: number,
      onKill: (signal: NodeJS.Signals | number | undefined) => void,
    ): {
      readonly child: ChildProcess
      readonly stdin: PassThrough
      readonly stdout: PassThrough
    } => {
      const child = new EventEmitter() as ChildProcess
      const stdin = new PassThrough()
      const stdout = new PassThrough()
      const stderr = new PassThrough()
      stdin.on('data', (chunk: Buffer) => {
        for (const line of chunk.toString('utf8').split('\n')) {
          if (!line.trim()) continue
          const msg = JSON.parse(line) as { readonly id?: number; readonly method?: string }
          if (msg.method === McpMethod.INITIALIZE) {
            stdout.write(
              `${JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-03-26' } })}\n`,
            )
          }
        }
      })
      Object.assign(child, {
        pid,
        stdin,
        stdout,
        stderr,
        exitCode: null,
        signalCode: null,
        kill: (sig?: NodeJS.Signals | number) => {
          onKill(sig)
          Object.assign(child, { signalCode: 'SIGKILL' })
          queueMicrotask(() => {
            child.emit('exit', null, 'SIGKILL')
            child.emit('close', null, 'SIGKILL')
          })
          return true
        },
      })
      return { child, stdin, stdout }
    }

    // 1) Win32 graceful timeout escalates to taskkill /PID <pid> /T /F with shell:false, windowsHide:true.
    const taskkillCalls: Array<{
      readonly command: string
      readonly args: readonly string[]
      readonly options: {
        readonly stdio: 'ignore'
        readonly shell: false
        readonly windowsHide: true
      }
    }> = []
    let winChildRef!: ChildProcess
    const winTransport = new StdioMcpTransport({
      config: createGithubConfig({ id: 'win-tree-cleanup', command: 'mock-mcp' }),
      platform: 'win32',
      spawnFn: () => {
        const mock = createMockStdioChild(42424, () => {})
        winChildRef = mock.child
        return mock.child
      },
      taskkillSpawnFn: (command, args, options) => {
        taskkillCalls.push({ command, args: [...args], options })
        const killer = new EventEmitter() as ChildProcess
        Object.assign(killer, { unref: () => killer })
        queueMicrotask(() => {
          Object.assign(winChildRef, { exitCode: 1 })
          winChildRef.emit('exit', 1, null)
          winChildRef.emit('close', 1, null)
          killer.emit('exit', 0, null)
        })
        return killer
      },
      logger: NOOP_LOGGER,
    })

    await winTransport.connect()
    await winTransport.close({ graceMs: 20 })
    expect(taskkillCalls).toEqual([
      {
        command: 'taskkill',
        args: ['/PID', '42424', '/T', '/F'],
        options: { stdio: 'ignore', shell: false, windowsHide: true },
      },
    ])

    // 2) child.stdin error on Windows actively terminates the child process tree (no orphan leak).
    const stdinErrTaskkills: Array<{ readonly command: string; readonly args: readonly string[] }> =
      []
    let stdinRef!: PassThrough
    let stdinCloseReason: Error | undefined
    const winStdinErrTransport = new StdioMcpTransport({
      config: createGithubConfig({ id: 'win-stdin-err', command: 'mock-mcp' }),
      platform: 'win32',
      spawnFn: () => {
        const mock = createMockStdioChild(51515, () => {})
        stdinRef = mock.stdin
        return mock.child
      },
      taskkillSpawnFn: (command, args) => {
        stdinErrTaskkills.push({ command, args: [...args] })
        const killer = new EventEmitter() as ChildProcess
        Object.assign(killer, { unref: () => killer })
        queueMicrotask(() => killer.emit('exit', 0, null))
        return killer
      },
      logger: NOOP_LOGGER,
    })
    winStdinErrTransport.onClose((reason) => {
      stdinCloseReason = reason
    })
    await winStdinErrTransport.connect()
    stdinRef.emit('error', new Error('EPIPE broken pipe'))
    expect(winStdinErrTransport.isConnected).toBe(false)
    expect(stdinCloseReason?.message).toContain('EPIPE broken pipe')
    expect(stdinErrTaskkills).toEqual([
      { command: 'taskkill', args: ['/PID', '51515', '/T', '/F'] },
    ])

    // 3) child.stdin error on POSIX actively signals child termination (SIGTERM).
    const posixKillSignals: Array<NodeJS.Signals | number | undefined> = []
    let posixStdin!: PassThrough
    const posixStdinErrTransport = new StdioMcpTransport({
      config: createGithubConfig({ id: 'posix-stdin-err', command: 'mock-mcp' }),
      platform: 'linux',
      spawnFn: () => {
        const mock = createMockStdioChild(0, (sig) => posixKillSignals.push(sig))
        Object.assign(mock.child, { pid: undefined })
        posixStdin = mock.stdin
        return mock.child
      },
      logger: NOOP_LOGGER,
    })
    await posixStdinErrTransport.connect()
    posixStdin.emit('error', new Error('EPIPE posix'))
    expect(posixStdinErrTransport.isConnected).toBe(false)
    expect(posixKillSignals).toEqual(['SIGTERM'])
  })
})

describe('HttpMcpTransport Streamable HTTP JSON/SSE, session ID, and SSRF defenses', () => {
  it('supports JSON and SSE responses, dynamic headers, Mcp-Session-Id propagation, and DELETE teardown', async () => {
    const seenRequests: { readonly method: string; readonly headers: Record<string, string> }[] = []
    let secretToken = 'token-v1'

    const mockFetch: McpFetchFn = async (_url, init) => {
      const headers = (init.headers ?? {}) as Record<string, string>
      seenRequests.push({ method: init.method ?? 'GET', headers: { ...headers } })

      if (init.method === 'DELETE') {
        return new Response(null, { status: HTTP_STATUS_ACCEPTED })
      }
      if (init.method === 'GET') {
        return new Response(null, { status: 405 })
      }
      const payload = JSON.parse(String(init.body ?? '{}')) as {
        readonly id?: number
        readonly method: string
      }

      if (payload.method === McpMethod.INITIALIZE) {
        return new Response(
          JSON.stringify({
            jsonrpc: '2.0',
            id: payload.id,
            result: { protocolVersion: '2025-03-26' },
          }),
          {
            status: HTTP_STATUS_OK,
            headers: {
              'content-type': 'application/json',
              'mcp-session-id': 'mcp-sess-abc',
            },
          },
        )
      }
      if (payload.method === McpMethod.INITIALIZED_NOTIFICATION) {
        return new Response(null, { status: HTTP_STATUS_ACCEPTED })
      }
      if (payload.method === McpMethod.TOOLS_LIST) {
        return new Response(
          JSON.stringify({
            jsonrpc: '2.0',
            id: payload.id,
            result: {
              tools: [
                { name: 'remote_echo', description: 'Echo', inputSchema: { type: 'object' } },
              ],
            },
          }),
          { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
        )
      }
      if (payload.method === McpMethod.TOOLS_CALL) {
        const ssePayload = [
          'event: message',
          `data: ${JSON.stringify({ jsonrpc: '2.0', method: McpMethod.TOOLS_LIST_CHANGED })}`,
          '',
          'event: message',
          `data: ${JSON.stringify({
            jsonrpc: '2.0',
            id: payload.id,
            result: { content: [{ type: 'text', text: 'sse-ok' }], isError: false },
          })}`,
          '',
        ].join('\r\n')
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new TextEncoder().encode(ssePayload))
            controller.close()
          },
        })
        return new Response(stream, {
          status: HTTP_STATUS_OK,
          headers: { 'content-type': 'text/event-stream; charset=utf-8' },
        })
      }
      return new Response('unexpected', { status: HTTP_STATUS_NOT_FOUND })
    }

    const transport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'remote-http',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://mcp.example.com/v1',
        headers: { 'x-client-tag': 'elysia' },
      }),
      resolveHeaders: () => ({ authorization: `Bearer ${secretToken}` }),
      fetchFn: mockFetch,
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
      logger: NOOP_LOGGER,
    })

    const receivedNotifications: McpNotification[] = []
    transport.onNotification((notification) => receivedNotifications.push(notification))

    await transport.connect()
    expect(transport.sessionId).toBe('mcp-sess-abc')

    secretToken = 'token-v2'
    const tools = await transport.listTools()
    expect(tools).toHaveLength(1)
    const postRequests = seenRequests.filter((req) => req.method === 'POST')
    expect(postRequests[2]?.headers['mcp-session-id']).toBe('mcp-sess-abc')
    expect(postRequests[2]?.headers.authorization).toBe('Bearer token-v2')
    expect(postRequests[2]?.headers['x-client-tag']).toBe('elysia')

    const callResult = await transport.callTool('remote_echo', { text: 'hello' })
    expect(callResult.content[0]?.text).toBe('sse-ok')
    expect(receivedNotifications.map((item) => item.method)).toEqual([McpMethod.TOOLS_LIST_CHANGED])

    await transport.close()
    expect(seenRequests.at(-1)?.method).toBe('DELETE')
    expect(seenRequests.at(-1)?.headers['mcp-session-id']).toBe('mcp-sess-abc')
  })

  it('blocks private IPs, cloud metadata, IPv6 loopback, DNS rebinding, and SSRF redirects by default', async () => {
    let fetchInvocations = 0
    const neverReachFetch: McpFetchFn = async () => {
      fetchInvocations += 1
      return new Response('{}', { status: HTTP_STATUS_OK })
    }

    const blockedUrls = [
      'http://127.0.0.1:8080/mcp',
      'http://169.254.169.254/latest/meta-data/',
      'http://localhost:3000/mcp',
      'http://[::1]:8080/mcp',
      'http://[::ffff:127.0.0.1]/mcp',
      'http://10.0.0.5/mcp',
      'file:///etc/passwd',
      'https://user:secret@mcp.example.com/v1',
    ]

    for (const url of blockedUrls) {
      const transport = new HttpMcpTransport({
        config: createGithubConfig({
          id: 'ssrf-test',
          transport: McpTransportType.STREAMABLE_HTTP,
          url,
        }),
        fetchFn: neverReachFetch,
        dnsLookup: async () => PUBLIC_IPV4_RECORD,
      })
      await expect(transport.connect()).rejects.toMatchObject({
        code: McpErrorCode.SSRF_BLOCKED,
        httpStatus: HTTP_STATUS_FORBIDDEN,
      })
    }
    expect(fetchInvocations).toBe(0)

    // DNS rebinding to 127.0.0.1 MUST be blocked.
    const rebindTransport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'dns-rebind',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://rebind.example.com/mcp',
      }),
      fetchFn: neverReachFetch,
      dnsLookup: async () => PRIVATE_IPV4_RECORD,
    })
    await expect(rebindTransport.connect()).rejects.toMatchObject({
      code: McpErrorCode.SSRF_BLOCKED,
      httpStatus: HTTP_STATUS_FORBIDDEN,
    })

    // Redirect from public host to cloud metadata IP MUST be blocked before following.
    const redirectTransport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'redirect-ssrf',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://public.example.com/mcp',
      }),
      fetchFn: async (url) => {
        if (url === 'https://public.example.com/mcp') {
          return new Response(null, {
            status: HTTP_STATUS_MOVED,
            headers: { location: 'http://169.254.169.254/latest/meta-data' },
          })
        }
        throw new Error('Must never fetch redirected private metadata URL')
      },
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
    })
    await expect(redirectTransport.connect()).rejects.toMatchObject({
      code: McpErrorCode.SSRF_BLOCKED,
      httpStatus: HTTP_STATUS_FORBIDDEN,
    })

    expect(isPrivateOrReservedIp('93.184.216.34')).toBe(false)
    expect(isPrivateOrReservedIp('::ffff:169.254.169.254')).toBe(true)
  })
  it('triggers onClose on HTTP 404 session expiration and respects AbortSignal on in-flight HTTP calls', async () => {
    let shouldExpire = false
    const transport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'expiring-http',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://mcp.example.com/v1',
      }),
      fetchFn: async (_url, init) => {
        const payload = JSON.parse(String(init.body ?? '{}')) as {
          readonly id?: number
          readonly method: string
        }
        if (payload.method === McpMethod.INITIALIZE) {
          return new Response(
            JSON.stringify({
              jsonrpc: '2.0',
              id: payload.id,
              result: { protocolVersion: '2025-03-26' },
            }),
            {
              status: HTTP_STATUS_OK,
              headers: { 'content-type': 'application/json', 'mcp-session-id': 'exp-sess-1' },
            },
          )
        }
        if (payload.method === McpMethod.INITIALIZED_NOTIFICATION) {
          return new Response(null, { status: HTTP_STATUS_ACCEPTED })
        }
        if (shouldExpire) {
          return new Response('session expired', { status: HTTP_STATUS_NOT_FOUND })
        }
        return new Response(
          JSON.stringify({ jsonrpc: '2.0', id: payload.id, result: { tools: [] } }),
          { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
        )
      },
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
    })

    let closeCount = 0
    transport.onClose(() => {
      closeCount += 1
    })

    await transport.connect()
    shouldExpire = true
    await expect(transport.listTools()).rejects.toMatchObject({
      code: McpErrorCode.TRANSPORT_CLOSED,
      httpStatus: HTTP_STATUS_NOT_FOUND,
    })
    expect(closeCount).toBe(1)
    expect(transport.isConnected).toBe(false)
  })

  it('resolves keep-alive SSE immediately on matched response, handles split CRLF chunks, and rejects messageless JSON-RPC errors', async () => {
    let isKeepAliveCancelled = false
    const transport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'sse-adversarial',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://mcp.example.com/v1',
      }),
      defaultTimeoutMs: SSE_KEEPALIVE_TIMEOUT_MS,
      fetchFn: async (_url, init) => {
        const payload = JSON.parse(String(init.body ?? '{}')) as {
          readonly id?: number
          readonly method: string
          readonly params?: { readonly name?: string }
        }
        if (payload.method === McpMethod.INITIALIZE) {
          return new Response(
            JSON.stringify({
              jsonrpc: '2.0',
              id: payload.id,
              result: { protocolVersion: '2025-03-26' },
            }),
            { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
          )
        }
        if (payload.method === McpMethod.INITIALIZED_NOTIFICATION) {
          return new Response(null, { status: HTTP_STATUS_ACCEPTED })
        }
        if (payload.params?.name === 'keepalive_sse') {
          const responseFrame = JSON.stringify({
            jsonrpc: '2.0',
            id: payload.id,
            result: { content: [{ type: 'text', text: 'immediate-keepalive-ok' }], isError: false },
          })
          // Stream delivers response and stays open (never calls controller.close()).
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(new TextEncoder().encode(`data: ${responseFrame}\r\n\r\n`))
            },
            cancel() {
              isKeepAliveCancelled = true
            },
          })
          return new Response(stream, {
            status: HTTP_STATUS_OK,
            headers: { 'content-type': 'text/event-stream' },
          })
        }
        if (payload.params?.name === 'split_crlf_sse') {
          const line1 = `{"jsonrpc":"2.0","id":${String(payload.id)},`
          const line2 = `"result":{"content":[{"type":"text","text":"split-crlf-ok"}],"isError":false}}`
          const chunks = [
            `event: message\r`,
            `\ndata: ${line1}\r`,
            `\ndata: ${line2}\r`,
            `\n\r`,
            `\n`,
          ]
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              const encoder = new TextEncoder()
              for (const chunk of chunks) {
                controller.enqueue(encoder.encode(chunk))
              }
              controller.close()
            },
          })
          return new Response(stream, {
            status: HTTP_STATUS_OK,
            headers: { 'content-type': 'text/event-stream' },
          })
        }
        return new Response(
          JSON.stringify({
            jsonrpc: '2.0',
            id: payload.id,
            error: { code: JSONRPC_INTERNAL_ERROR_CODE },
          }),
          { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
        )
      },
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
    })

    await transport.connect()

    const keepAliveResult = await transport.callTool('keepalive_sse', {})
    expect(keepAliveResult.content[0]?.text).toBe('immediate-keepalive-ok')
    await waitForCondition(() => isKeepAliveCancelled)

    const splitCrlfResult = await transport.callTool('split_crlf_sse', {})
    expect(splitCrlfResult.content[0]?.text).toBe('split-crlf-ok')

    await expect(transport.callTool('messageless_err', {})).rejects.toMatchObject({
      code: McpErrorCode.TOOL_CALL_FAILED,
    })
  })

  it('strips custom credential headers like x-api-key on cross-origin 302 redirects and blocks obfuscated IPs via kernel L0 SSRF', async () => {
    const capturedByUrl = new Map<string, Record<string, string>>()

    const transport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'cross-origin-redirect',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://mcp.example.com/v1',
        headers: {
          'x-api-key': 'sk-secret-api-key',
          'x-auth-token': 'tok-custom-secret',
          'x-custom-secret': 'do-not-leak',
          cookie: 'session=topsecret',
          'user-agent': 'elysia-mcp-test/1.0',
          'last-event-id': 'evt-99',
        },
      }),
      resolveHeaders: () => ({ authorization: 'Bearer super-secret-token' }),
      fetchFn: async (url, init) => {
        const headers = (init.headers ?? {}) as Record<string, string>
        capturedByUrl.set(url, { ...headers })
        if (url === 'https://mcp.example.com/v1') {
          return new Response(null, {
            status: HTTP_STATUS_MOVED,
            headers: { location: 'https://cdn.other-origin.example/mcp' },
          })
        }
        const payload = JSON.parse(String(init.body ?? '{}')) as {
          readonly id?: number
          readonly method: string
        }
        if (payload.method === McpMethod.INITIALIZED_NOTIFICATION) {
          return new Response(null, { status: HTTP_STATUS_ACCEPTED })
        }
        return new Response(
          JSON.stringify({
            jsonrpc: '2.0',
            id: payload.id,
            result: { protocolVersion: '2025-03-26' },
          }),
          { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
        )
      },
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
    })

    await transport.connect()

    const initialHeaders = capturedByUrl.get('https://mcp.example.com/v1') ?? {}
    expect(initialHeaders['x-api-key']).toBe('sk-secret-api-key')
    expect(initialHeaders.authorization).toBe('Bearer super-secret-token')

    const redirectedHeaders = capturedByUrl.get('https://cdn.other-origin.example/mcp') ?? {}
    const redirectedKeysLower = new Set(Object.keys(redirectedHeaders).map((k) => k.toLowerCase()))
    expect(redirectedKeysLower.has('x-api-key')).toBe(false)
    expect(redirectedKeysLower.has('x-auth-token')).toBe(false)
    expect(redirectedKeysLower.has('x-custom-secret')).toBe(false)
    expect(redirectedKeysLower.has('authorization')).toBe(false)
    expect(redirectedKeysLower.has('cookie')).toBe(false)
    expect(redirectedKeysLower.has('mcp-session-id')).toBe(false)
    expect(redirectedHeaders.accept).toBe('application/json, text/event-stream')
    expect(redirectedHeaders['content-type']).toBe('application/json')
    expect(redirectedHeaders['mcp-protocol-version']).toBe('2025-03-26')
    expect(redirectedHeaders['user-agent']).toBe('elysia-mcp-test/1.0')
    expect(redirectedHeaders['last-event-id']).toBe('evt-99')

    // Verify kernel L0 SSRF guard blocks deformed IPv4 and .home.arpa hostnames too.
    for (const ssrfUrl of ['http://0x7f000001/mcp', 'http://router.home.arpa/mcp']) {
      const blocked = new HttpMcpTransport({
        config: createGithubConfig({
          id: 'ssrf-l0',
          transport: McpTransportType.STREAMABLE_HTTP,
          url: ssrfUrl,
        }),
        fetchFn: async () => {
          throw new Error('must never fetch SSRF target')
        },
        dnsLookup: async () => PUBLIC_IPV4_RECORD,
      })
      await expect(blocked.connect()).rejects.toMatchObject({
        code: McpErrorCode.SSRF_BLOCKED,
        httpStatus: HTTP_STATUS_FORBIDDEN,
      })
    }
  })
})

describe('McpManager workspace pooling, turn-boundary refresh, reconnect backoff, and ctx.effect', () => {
  it('reuses a single workspace transport across 50 concurrent sessions without spawning extra processes', async () => {
    const registry = createToolRegistry()
    const spawnedTransports: MockMcpTransport[] = []

    const manager = await createMcpManager({
      config: { servers: [createGithubConfig({ id: 'shared-mcp' })] },
      toolRegistry: registry,
      transportFactory: (serverConfig) => {
        const created = new MockMcpTransport(serverConfig.id, createValidDescriptors())
        spawnedTransports.push(created)
        return created
      },
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => manager.shutdownAll())

    const tool = registry.get('mcp__shared-mcp__list_prs')
    expect(tool).toBeDefined()

    const results = await Promise.all(
      Array.from({ length: CONCURRENT_SESSION_COUNT }, (_, index) =>
        tool?.execute(
          { repo: 'elysia/core' },
          createToolRunContext(`group-session-${String(index + 1)}`),
        ),
      ),
    )

    expect(spawnedTransports).toHaveLength(1)
    expect(results.every((item) => item?.ok === true)).toBe(true)
    expect(spawnedTransports[0]?.recordedCalls).toHaveLength(CONCURRENT_SESSION_COUNT)
  })

  it('allocates isolated transports per session when isolation is per_session and closes all on shutdown', async () => {
    const registry = createToolRegistry()
    const createdBySession: string[] = []
    const transports: MockMcpTransport[] = []

    const manager = await createMcpManager({
      config: {
        servers: [
          createGithubConfig({
            id: 'stateful-mcp',
            isolation: McpIsolationMode.PER_SESSION,
          }),
        ],
      },
      toolRegistry: registry,
      transportFactory: (serverConfig, context) => {
        createdBySession.push(context.sessionId ?? 'primary')
        const created = new MockMcpTransport(serverConfig.id, createValidDescriptors())
        transports.push(created)
        return created
      },
      logger: NOOP_LOGGER,
    })

    const tool = registry.get('mcp__stateful-mcp__list_prs')
    await Promise.all([
      tool?.execute({ repo: 'a/b' }, createToolRunContext('sess-alpha')),
      tool?.execute({ repo: 'a/b' }, createToolRunContext('sess-alpha')),
      tool?.execute({ repo: 'a/b' }, createToolRunContext('sess-beta')),
    ])

    expect(createdBySession).toHaveLength(EXPECTED_PER_SESSION_TRANSPORTS)
    expect(new Set(createdBySession).size).toBe(PER_SESSION_TEST_SESSIONS + 1)

    await manager.shutdownAll()
    expect(transports.every((item) => item.closeCalls === 1)).toBe(true)

    // Calling a captured tool entry after shutdownAll MUST reject without spawning new transports.
    const countAfterShutdown = transports.length
    await expect(
      tool?.execute({ repo: 'a/b' }, createToolRunContext('sess-after-shutdown')),
    ).rejects.toMatchObject({
      code: McpErrorCode.TRANSPORT_CLOSED,
    })
    expect(transports).toHaveLength(countAfterShutdown)
  })

  it('stages tools/list_changed mid-turn and commits atomically only at the safe turn boundary', async () => {
    const registry = createToolRegistry()
    const mockTransport = new MockMcpTransport('github', createValidDescriptors())

    const manager = await createMcpManager({
      config: { servers: [createGithubConfig({ id: 'github' })] },
      toolRegistry: registry,
      transportFactory: () => mockTransport,
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => manager.shutdownAll())

    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    const releaseTurn = manager.beginTurn()

    // Server emits tools/list_changed mid-turn with a 4th tool.
    mockTransport.descriptors = [
      ...createValidDescriptors(),
      { name: 'merge_pr', description: 'Merge PR', inputSchema: { type: 'object' } },
    ]
    mockTransport.emitNotification({ method: McpMethod.TOOLS_LIST_CHANGED })

    await waitForCondition(() => manager.hasPendingSwap('github'))
    // Mid-turn invariant: Gen 1 MUST remain active while the turn is running!
    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(registry.has('mcp__github__merge_pr')).toBe(false)
    expect(manager.listServers()[0]?.generation).toBe(1)

    // Ending the turn commits Gen 2 atomically at the turn boundary.
    releaseTurn()
    expect(manager.hasPendingSwap('github')).toBe(false)
    expect(registry.size).toBe(GEN_2_TOOL_COUNT)
    expect(registry.has('mcp__github__merge_pr')).toBe(true)
    expect(manager.listServers()[0]?.generation).toBe(2)

    // If a subsequent mid-turn list_changed contains an invalid schema, Gen 2 stays untouched!
    const releaseTurn2 = manager.beginTurn()
    mockTransport.descriptors = [{ name: 'corrupt', inputSchema: { type: 'string' } }]
    mockTransport.emitNotification({ method: McpMethod.TOOLS_LIST_CHANGED })
    await manager.notifyTurnBoundary()
    releaseTurn2()
    expect(registry.size).toBe(GEN_2_TOOL_COUNT)
    expect(manager.listServers()[0]?.generation).toBe(2)
  })

  it('defers reloadServer commit until active turn ends and commits immediately when idle', async () => {
    const registry = createToolRegistry()
    const mockTransport = new MockMcpTransport('github', createValidDescriptors())

    const manager = await createMcpManager({
      config: { servers: [createGithubConfig({ id: 'github' })] },
      toolRegistry: registry,
      transportFactory: () => mockTransport,
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => manager.shutdownAll())

    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(manager.listServers()[0]?.generation).toBe(1)

    // 1) Active turn: reloadServer stages Gen 2 in pendingStaged without mutating ToolRegistry.
    const releaseTurn = manager.beginTurn()
    mockTransport.descriptors = [
      ...createValidDescriptors(),
      { name: 'merge_pr', description: 'Merge PR', inputSchema: { type: 'object' } },
    ]
    const deferredSwap = await manager.reloadServer('github')
    expect(deferredSwap.ok).toBe(true)
    expect(manager.hasPendingSwap('github')).toBe(true)
    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(registry.has('mcp__github__merge_pr')).toBe(false)
    expect(manager.listServers()[0]?.generation).toBe(1)

    // Invalid schema reload mid-turn rolls back without discarding valid pendingStaged or Gen 1.
    mockTransport.descriptors = [{ name: 'bad_schema', inputSchema: { type: 'string' } }]
    const failedReload = await manager.reloadServer('github')
    expect(failedReload.ok).toBe(false)
    expect(manager.hasPendingSwap('github')).toBe(true)
    expect(registry.size).toBe(GEN_1_TOOL_COUNT)

    // Releasing the active turn commits the staged Gen 2 atomically at the turn boundary.
    releaseTurn()
    expect(manager.hasPendingSwap('github')).toBe(false)
    expect(registry.size).toBe(GEN_2_TOOL_COUNT)
    expect(registry.has('mcp__github__merge_pr')).toBe(true)
    expect(manager.listServers()[0]?.generation).toBe(2)

    // 2) Idle (no active turn): reloadServer commits Gen 3 immediately.
    mockTransport.descriptors = createValidDescriptors()
    const immediateSwap = await manager.reloadServer('github')
    expect(immediateSwap.ok).toBe(true)
    expect(manager.hasPendingSwap('github')).toBe(false)
    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(registry.has('mcp__github__merge_pr')).toBe(false)
    expect(manager.listServers()[0]?.generation).toBe(3)
  })

  it('reconnects with exponential backoff and enters degraded state after exceeding maxReconnectAttempts', async () => {
    const backoffOptions = { randomFn: () => DETERMINISTIC_MIDPOINT_RANDOM }
    expect(computeMcpReconnectDelayMs(1, backoffOptions)).toBe(EXPECTED_BACKOFF_ATTEMPT_1_MS)
    expect(computeMcpReconnectDelayMs(2, backoffOptions)).toBe(EXPECTED_BACKOFF_ATTEMPT_2_MS)
    expect(computeMcpReconnectDelayMs(3, backoffOptions)).toBe(EXPECTED_BACKOFF_ATTEMPT_3_MS)
    expect(computeMcpReconnectDelayMs(4, backoffOptions)).toBe(EXPECTED_BACKOFF_ATTEMPT_4_MS)
    expect(computeMcpReconnectDelayMs(5, backoffOptions)).toBe(EXPECTED_BACKOFF_ATTEMPT_5_MS)
    expect(computeMcpReconnectDelayMs(6, backoffOptions)).toBe(EXPECTED_BACKOFF_ATTEMPT_6_MS)
    expect(computeMcpReconnectDelayMs(7, backoffOptions)).toBe(EXPECTED_BACKOFF_CAPPED_MS)

    const registry = createToolRegistry()
    const createdTransports: MockMcpTransport[] = []
    let failNextAttempts = 0

    const manager = new McpManager({
      config: {
        servers: [createGithubConfig({ id: 'flaky' })],
        maxReconnectAttempts: MAX_RECONNECT_LIMIT_TWO,
      },
      toolRegistry: registry,
      initialReconnectDelayMs: FAST_RECONNECT_INITIAL_MS,
      maxReconnectDelayMs: FAST_RECONNECT_MAX_MS,
      randomFn: () => DETERMINISTIC_MIDPOINT_RANDOM,
      transportFactory: (serverConfig) => {
        const transport = new MockMcpTransport(serverConfig.id, createValidDescriptors())
        if (failNextAttempts > 0) {
          failNextAttempts -= 1
          transport.connectShouldFailCount = 1
        }
        createdTransports.push(transport)
        return transport
      },
      logger: NOOP_LOGGER,
    })
    cleanupCallbacks.push(() => manager.shutdownAll())

    await manager.start()
    expect(manager.listServers()[0]?.state).toBe(McpServerState.READY)
    expect(manager.listServers()[0]?.generation).toBe(1)

    // Disconnect: 1st reconnect fails, 2nd succeeds -> recovers to READY and bumps generation!
    failNextAttempts = 1
    createdTransports[0]?.simulateUnexpectedDisconnect(new Error('pipe broken'))
    expect(manager.listServers()[0]?.state).toBe(McpServerState.RECONNECTING)

    await waitForCondition(
      () =>
        manager.listServers()[0]?.state === McpServerState.READY &&
        createdTransports.length === EXPECTED_TRANSPORTS_AFTER_RECOVERY,
    )
    expect(manager.listServers()[0]?.generation).toBe(2)

    // Persistent outage exceeding maxReconnectAttempts (2) -> transitions to DEGRADED!
    failNextAttempts = PERSISTENT_OUTAGE_FAILURE_COUNT
    createdTransports[2]?.simulateUnexpectedDisconnect(new Error('server crashed'))
    await waitForCondition(() => manager.listServers()[0]?.state === McpServerState.DEGRADED)
    expect(manager.listServers()[0]?.lastError).toBeDefined()
  })

  it('automatically closes all transports and unregisters MCP tools when bound ctx.effect disposes', async () => {
    const rootCtx = createRootContext()
    const registry = createToolRegistry()
    const mockTransport = new MockMcpTransport('effect-bound', createValidDescriptors())

    const fiber = rootCtx.plugin(async (childCtx) => {
      await createMcpManager({
        ctx: childCtx,
        config: { servers: [createGithubConfig({ id: 'effect-bound' })] },
        toolRegistry: registry,
        transportFactory: () => mockTransport,
        logger: NOOP_LOGGER,
      })
    })
    await fiber

    expect(registry.size).toBe(GEN_1_TOOL_COUNT)
    expect(mockTransport.closeCalls).toBe(0)

    await fiber.dispose()
    expect(mockTransport.closeCalls).toBe(1)
    expect(registry.size).toBe(0)
  })

  it('A4-D7: opens standalone GET SSE notification stream, reconnects with Last-Event-ID, handles 405 gracefully, and aborts on close', async () => {
    const getRequests: { readonly headers: Record<string, string> }[] = []
    let isSecondStreamCancelled = false

    const transport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'standalone-sse',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://mcp.example.com/v1',
      }),
      notificationReconnectBaseMs: 20,
      notificationReconnectMaxMs: 50,
      fetchFn: async (_url, init) => {
        const headers = (init.headers ?? {}) as Record<string, string>
        if (init.method === 'DELETE') {
          return new Response(null, { status: HTTP_STATUS_ACCEPTED })
        }
        if (init.method === 'GET') {
          getRequests.push({ headers: { ...headers } })
          const attempt = getRequests.length
          if (attempt === 1) {
            const firstPayload = [
              'id: evt-101',
              'retry: 25',
              `data: ${JSON.stringify({ jsonrpc: '2.0', method: McpMethod.TOOLS_LIST_CHANGED })}`,
              '',
              '',
            ].join('\n')
            const stream = new ReadableStream<Uint8Array>({
              start(controller) {
                controller.enqueue(new TextEncoder().encode(firstPayload))
                controller.close()
              },
            })
            return new Response(stream, {
              status: HTTP_STATUS_OK,
              headers: { 'content-type': 'text/event-stream; charset=utf-8' },
            })
          }
          const secondPayload = [
            'id: evt-102',
            `data: ${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/resources/updated', params: { uri: 'memo://1' } })}`,
            '',
            '',
          ].join('\n')
          const stream = new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(new TextEncoder().encode(secondPayload))
            },
            cancel() {
              isSecondStreamCancelled = true
            },
          })
          return new Response(stream, {
            status: HTTP_STATUS_OK,
            headers: { 'content-type': 'text/event-stream' },
          })
        }
        const payload = JSON.parse(String(init.body ?? '{}')) as {
          readonly id?: number
          readonly method: string
        }
        if (payload.method === McpMethod.INITIALIZE) {
          return new Response(
            JSON.stringify({
              jsonrpc: '2.0',
              id: payload.id,
              result: { protocolVersion: '2025-03-26' },
            }),
            {
              status: HTTP_STATUS_OK,
              headers: { 'content-type': 'application/json', 'mcp-session-id': 'sse-sess-1' },
            },
          )
        }
        return new Response(null, { status: HTTP_STATUS_ACCEPTED })
      },
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
      logger: NOOP_LOGGER,
    })

    const received: McpNotification[] = []
    transport.onNotification((item) => received.push(item))

    await transport.connect()
    await waitForCondition(() => received.length >= 2)

    expect(received.map((n) => n.method)).toEqual([
      McpMethod.TOOLS_LIST_CHANGED,
      'notifications/resources/updated',
    ])
    expect(getRequests[0]?.headers.accept).toBe('text/event-stream')
    expect(getRequests[0]?.headers['mcp-session-id']).toBe('sse-sess-1')
    expect(getRequests[0]?.headers['last-event-id']).toBeUndefined()
    expect(getRequests[1]?.headers['last-event-id']).toBe('evt-101')

    await transport.close()
    await waitForCondition(() => isSecondStreamCancelled)

    // Verify 405 Method Not Allowed gracefully disables GET SSE without retrying
    let get405Count = 0
    const noSseTransport = new HttpMcpTransport({
      config: createGithubConfig({
        id: 'no-get-sse',
        transport: McpTransportType.STREAMABLE_HTTP,
        url: 'https://mcp.example.com/v1',
      }),
      notificationReconnectBaseMs: 10,
      fetchFn: async (_url, init) => {
        if (init.method === 'GET') {
          get405Count += 1
          return new Response(null, { status: 405 })
        }
        const payload = JSON.parse(String(init.body ?? '{}')) as {
          readonly id?: number
          readonly method: string
        }
        if (payload.method === McpMethod.INITIALIZE) {
          return new Response(
            JSON.stringify({
              jsonrpc: '2.0',
              id: payload.id,
              result: { protocolVersion: '2025-03-26' },
            }),
            { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
          )
        }
        if (payload.method === McpMethod.TOOLS_LIST) {
          return new Response(
            JSON.stringify({ jsonrpc: '2.0', id: payload.id, result: { tools: [] } }),
            { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
          )
        }
        return new Response(null, { status: HTTP_STATUS_ACCEPTED })
      },
      dnsLookup: async () => PUBLIC_IPV4_RECORD,
      logger: NOOP_LOGGER,
    })

    await noSseTransport.connect()
    await new Promise((resolve) => setTimeout(resolve, 60))
    expect(get405Count).toBe(1)
    expect(await noSseTransport.listTools()).toEqual([])
    await noSseTransport.close()
  })

  it('registers and invokes colon-delimited MCP tool names end-to-end with real ToolRegistry (R5-N2)', async () => {
    const registry = createToolRegistry()
    const swapper = new McpAtomicSwapper(registry, NOOP_LOGGER)
    const config = createGithubConfig({ id: 'github' })

    const invoked: string[] = []
    const swapResult = swapper.swapGeneration({
      serverConfig: config,
      descriptors: [
        {
          name: 'issues:list',
          description: 'List repository issues with colon-scoped name',
          inputSchema: {
            type: 'object',
            properties: { repo: { type: 'string' } },
            required: ['repo'],
          },
        },
      ],
      invokeTool: async (toolName, args) => {
        invoked.push(`${toolName}:${String(args.repo ?? '')}`)
        return { content: [{ type: 'text', text: `listed:${toolName}` }], isError: false }
      },
    })

    expect(swapResult.ok).toBe(true)
    const qualified = formatMcpToolName('github', 'issues:list')
    expect(qualified).toBe('mcp__github__issues:list')
    expect(parseMcpToolName(qualified)).toEqual({ serverId: 'github', toolName: 'issues:list' })
    const entry = registry.get(qualified)
    expect(entry).toBeDefined()
    const execRes = await entry?.execute({ repo: 'PinkElysiaDev/Elysia-AI' }, {
      sessionId: 'sess-mcp-colon',
      turnId: 'turn-mcp-colon',
      toolCallId: 'call-mcp-colon',
      signal: new AbortController().signal,
    } as never)
    expect(execRes?.ok).toBe(true)
    expect(invoked).toEqual(['issues:list:PinkElysiaDev/Elysia-AI'])
  })
})
