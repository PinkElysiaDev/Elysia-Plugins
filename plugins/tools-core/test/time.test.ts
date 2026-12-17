import {
  ContentBlockType,
  createFiveGateToolPipeline,
  createToolRegistry,
  type FiveGateToolPipeline,
  type LlmToolDefinition,
  type PrincipalRef,
  projectZodInputSchema,
  SandboxMode,
  ToolApprovalPolicy,
  type ToolEntry,
  type ToolEntryMetadata,
  ToolErrorCode,
  type ToolListFilter,
  ToolRiskLevel,
  type ToolRunContext,
} from '@elysia-ai/agent'
import {
  type Context,
  createKernel,
  type Disposable,
  type KernelHandle,
  LogLevel,
  RootChildGroup,
  Service,
  ShutdownReason,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'
import toolsCorePlugin, {
  createGetTimeTool,
  createRuntimeStatusTool,
  createToolsCorePlugin,
  type FormattedTimeSnapshot,
  formatTimeSnapshot,
  GET_TIME_CAPABILITY,
  GET_TIME_TOOL_NAME,
  isValidTimeZone,
  MAX_TIMEZONE_LENGTH,
  RUNTIME_STATUS_CAPABILITY,
  RUNTIME_STATUS_TOOL_NAME,
  type RuntimeProcessMetrics,
  type RuntimeStatusSnapshot,
  TOOLS_CORE_PACKAGE_NAME,
  TOOLS_CORE_PLUGIN_NAME,
  ToolsCoreConfigSchema,
  WEB_FETCH_TOOL_NAME,
} from '../src/index.ts'

const FIXED_EPOCH_MS = 1_700_000_000_123
const EXPECTED_UNIX_SECONDS = 1_700_000_000
const EXPECTED_UTC_ISO = '2023-11-14T22:13:20.123Z'
const CLEAN_SHUTDOWN_EXIT_CODE = 0
const BYTES_PER_MIB = 1_048_576
const SAMPLE_RSS_BYTES = 128 * BYTES_PER_MIB
const SAMPLE_HEAP_TOTAL_BYTES = 64 * BYTES_PER_MIB
const SAMPLE_HEAP_USED_BYTES = 32.5 * BYTES_PER_MIB
const SAMPLE_EXTERNAL_BYTES = 4.25 * BYTES_PER_MIB
const SAMPLE_UPTIME_SECONDS = 42.3456
const EXPECTED_ROUNDED_UPTIME_SECONDS = 42.35
const EXPECTED_RSS_MIB = 128
const EXPECTED_HEAP_TOTAL_MIB = 64
const EXPECTED_HEAP_USED_MIB = 32.5
const EXPECTED_EXTERNAL_MIB = 4.25
const EXPECTED_TOTAL_REGISTERED_TOOLS = 4
const EXPECTED_EAGER_TOOLS = 3
const CANARY_ENV_KEY = 'ELYSIA_TOOLS_CORE_TEST_CANARY_SECRET'
const CANARY_ENV_VALUE = 'sk-canary-never-leak-9f8e7d6c5b4a'
const OVERLONG_TIMEZONE_LENGTH = MAX_TIMEZONE_LENGTH + 1

const TEST_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: 'user-test-1',
  displayName: 'Test Operator',
  role: 'member',
  isAdmin: false,
})

const NOOP_LOGGER = Object.freeze({
  debug: (): void => {},
  info: (): void => {},
  warn: (): void => {},
  error: (): void => {},
})

class MockAgentToolService extends Service {
  static readonly provide = 'agent' as const
  readonly registry = createToolRegistry()
  readonly pipeline: FiveGateToolPipeline

  constructor(ctx: Context) {
    super(ctx, MockAgentToolService.provide)
    this.pipeline = createFiveGateToolPipeline(ctx, this.registry)
  }

  registerTool<TInput, TResolved = TInput>(entry: ToolEntry<TInput, TResolved>): Disposable {
    return this.registry.register(entry, this.ctx)
  }

  listTools(filter?: ToolListFilter): readonly ToolEntryMetadata[] {
    return this.registry.list(filter)
  }

  listToolDefinitions(filter?: ToolListFilter): readonly LlmToolDefinition[] {
    return this.registry.toLlmDefinitions(filter)
  }
}

const activeKernels: KernelHandle[] = []

afterEach(async () => {
  while (activeKernels.length > 0) {
    const kernel = activeKernels.pop()
    if (kernel) {
      await kernel.shutdown({
        reason: ShutdownReason.MANUAL,
        exitCode: CLEAN_SHUTDOWN_EXIT_CODE,
      })
    }
  }
})

function createTestRunContext(signal?: AbortSignal): ToolRunContext {
  return Object.freeze({
    sessionId: 'sess-time-1',
    turnId: 'turn-time-1',
    stepId: 'step-time-1',
    toolCallId: 'call-time-1',
    principal: TEST_PRINCIPAL,
    signal: signal ?? new AbortController().signal,
    sandboxMode: SandboxMode.OFF,
    escalated: false,
    logger: NOOP_LOGGER,
  })
}

function createSampleProcessMetrics(): RuntimeProcessMetrics {
  return Object.freeze({
    nodeVersion: 'v24.18.0',
    platform: 'linux',
    arch: 'x64',
    uptimeSeconds: SAMPLE_UPTIME_SECONDS,
    memoryUsage: Object.freeze({
      rss: SAMPLE_RSS_BYTES,
      heapTotal: SAMPLE_HEAP_TOTAL_BYTES,
      heapUsed: SAMPLE_HEAP_USED_BYTES,
      external: SAMPLE_EXTERNAL_BYTES,
    }),
  })
}

async function createToolsTestKernel(): Promise<{
  readonly kernel: KernelHandle
  readonly agentService: MockAgentToolService
}> {
  const kernel = createKernel({
    rootDir: '/virtual/tools-core-test',
    logLevel: LogLevel.ERROR,
    logDestination: { write: () => {} },
  })
  activeKernels.push(kernel)
  await kernel.mountRootChild(RootChildGroup.BUSINESS, MockAgentToolService)
  const agentService = kernel.root.get('agent') as unknown as MockAgentToolService
  return { kernel, agentService }
}

describe('core.get_time tool', () => {
  it('declares authoritative read-only low-risk ToolEntry metadata and valid JSON Schema', () => {
    const tool = createGetTimeTool({ now: () => FIXED_EPOCH_MS })
    expect(tool.name).toBe(GET_TIME_TOOL_NAME)
    expect(tool.readOnly).toBe(true)
    expect(tool.destructive).toBe(false)
    expect(tool.concurrencySafe).toBe(true)
    expect(tool.riskLevel).toBe(ToolRiskLevel.LOW)
    expect(tool.needsApproval).toBe(ToolApprovalPolicy.NEVER)
    expect(tool.requiredCapabilities).toEqual([GET_TIME_CAPABILITY])

    const schema = projectZodInputSchema(tool.inputSchema)
    expect(schema.type).toBe('object')
  })

  it('formats UTC, positive, negative, and half-hour IANA time zones deterministically', async () => {
    const tool = createGetTimeTool({ now: () => FIXED_EPOCH_MS })
    const runCtx = createTestRunContext()

    const utcResult = await tool.execute({ timeZone: 'UTC', locale: 'en-US' }, runCtx)
    expect(utcResult.ok).toBe(true)
    const utcMeta = utcResult.metadata as unknown as FormattedTimeSnapshot
    expect(utcMeta.timeZone).toBe('UTC')
    expect(utcMeta.utcIso).toBe(EXPECTED_UTC_ISO)
    expect(utcMeta.localIso).toBe(EXPECTED_UTC_ISO)
    expect(utcMeta.utcOffset).toBe('+00:00')
    expect(utcMeta.unixMs).toBe(FIXED_EPOCH_MS)
    expect(utcMeta.unixSeconds).toBe(EXPECTED_UNIX_SECONDS)
    expect(utcResult.content[0]).toMatchObject({ type: ContentBlockType.TEXT })

    const shanghaiResult = await tool.execute(
      { timeZone: 'Asia/Shanghai', locale: 'zh-CN' },
      runCtx,
    )
    expect(shanghaiResult.ok).toBe(true)
    const shanghaiMeta = shanghaiResult.metadata as unknown as FormattedTimeSnapshot
    expect(shanghaiMeta.timeZone).toBe('Asia/Shanghai')
    expect(shanghaiMeta.localIso).toBe('2023-11-15T06:13:20.123+08:00')
    expect(shanghaiMeta.utcOffset).toBe('+08:00')
    expect(shanghaiMeta.formatted).toContain('2023')

    const kolkataResult = await tool.execute({ timeZone: 'Asia/Kolkata' }, runCtx)
    expect(kolkataResult.ok).toBe(true)
    const kolkataMeta = kolkataResult.metadata as unknown as FormattedTimeSnapshot
    expect(kolkataMeta.localIso).toBe('2023-11-15T03:43:20.123+05:30')
    expect(kolkataMeta.utcOffset).toBe('+05:30')

    const newYorkResult = await tool.execute({ timeZone: 'America/New_York' }, runCtx)
    expect(newYorkResult.ok).toBe(true)
    const newYorkMeta = newYorkResult.metadata as unknown as FormattedTimeSnapshot
    expect(newYorkMeta.localIso).toBe('2023-11-14T17:13:20.123-05:00')
    expect(newYorkMeta.utcOffset).toBe('-05:00')
  })

  it('uses configured defaultTimezone or host time zone when input omits timeZone', async () => {
    const withDefault = createGetTimeTool({
      now: () => FIXED_EPOCH_MS,
      defaultTimezone: 'Asia/Tokyo',
    })
    const result = await withDefault.execute({}, createTestRunContext())
    expect(result.ok).toBe(true)
    const meta = result.metadata as unknown as FormattedTimeSnapshot
    expect(meta.timeZone).toBe('Asia/Tokyo')
    expect(meta.utcOffset).toBe('+09:00')

    const hostOutcome = formatTimeSnapshot(FIXED_EPOCH_MS)
    expect(hostOutcome.isOk).toBe(true)
    if (hostOutcome.isOk) {
      expect(hostOutcome.snapshot.unixMs).toBe(FIXED_EPOCH_MS)
      expect(hostOutcome.snapshot.timeZone.length).toBeGreaterThan(0)
    }
  })

  it('returns structured INVALID_INPUT errors instead of throwing on invalid timeZone or locale', async () => {
    const tool = createGetTimeTool({ now: () => FIXED_EPOCH_MS })
    const runCtx = createTestRunContext()

    for (const badZone of ['Invalid/Zone', 'Mars/Olympus_Mons', 'UTC+8', 'Asia/NotARealCity']) {
      expect(isValidTimeZone(badZone)).toBe(false)
      const result = await tool.execute({ timeZone: badZone }, runCtx)
      expect(result.ok).toBe(false)
      expect(result.errorCode).toBe(ToolErrorCode.INVALID_INPUT)
      expect(result.isRetryable).toBe(true)
    }

    expect(isValidTimeZone('')).toBe(false)
    expect(isValidTimeZone('   ')).toBe(false)
    expect(isValidTimeZone('A'.repeat(OVERLONG_TIMEZONE_LENGTH))).toBe(false)
    expect(isValidTimeZone('Asia/Shanghai')).toBe(true)

    const badLocaleResult = await tool.execute(
      { timeZone: 'UTC', locale: 'invalid_locale_!!!' },
      runCtx,
    )
    expect(badLocaleResult.ok).toBe(false)
    expect(badLocaleResult.errorCode).toBe(ToolErrorCode.INVALID_INPUT)
    expect(badLocaleResult.isRetryable).toBe(true)

    const nonFiniteOutcome = formatTimeSnapshot(Number.NaN, 'UTC')
    expect(nonFiniteOutcome.isOk).toBe(false)

    expect(ToolsCoreConfigSchema.safeParse({ defaultTimezone: 'Invalid/Zone' }).success).toBe(false)
  })
})

describe('core.runtime_status tool', () => {
  it('returns sanitized metrics and tool counts while never leaking environment variables or secrets', async () => {
    const registry = createToolRegistry()
    registry.register(createGetTimeTool({ now: () => FIXED_EPOCH_MS }))
    registry.register({
      name: 'deferred.secret_probe',
      description: 'Deferred probe tool',
      inputSchema: z.object({}),
      readOnly: true,
      destructive: false,
      concurrencySafe: true,
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [],
      needsApproval: ToolApprovalPolicy.NEVER,
      deferred: true,
      async execute() {
        return { ok: true, content: [] }
      },
    })

    const statusTool = createRuntimeStatusTool({
      listTools: (filter) => registry.list(filter),
      readProcessMetrics: createSampleProcessMetrics,
    })
    registry.register(statusTool)

    expect(statusTool.name).toBe(RUNTIME_STATUS_TOOL_NAME)
    expect(statusTool.readOnly).toBe(true)
    expect(statusTool.destructive).toBe(false)
    expect(statusTool.concurrencySafe).toBe(true)
    expect(statusTool.riskLevel).toBe(ToolRiskLevel.LOW)
    expect(statusTool.needsApproval).toBe(ToolApprovalPolicy.NEVER)
    expect(statusTool.requiredCapabilities).toEqual([RUNTIME_STATUS_CAPABILITY])

    const summaryResult = await statusTool.execute(
      { shouldIncludeToolNames: false },
      createTestRunContext(),
    )
    expect(summaryResult.ok).toBe(true)
    const snapshot = summaryResult.metadata as unknown as RuntimeStatusSnapshot
    expect(snapshot.nodeVersion).toBe('v24.18.0')
    expect(snapshot.uptimeSeconds).toBe(EXPECTED_ROUNDED_UPTIME_SECONDS)
    expect(snapshot.memory).toEqual({
      rssMib: EXPECTED_RSS_MIB,
      heapTotalMib: EXPECTED_HEAP_TOTAL_MIB,
      heapUsedMib: EXPECTED_HEAP_USED_MIB,
      externalMib: EXPECTED_EXTERNAL_MIB,
    })
    expect(snapshot.registeredToolCount).toBe(3)
    expect(snapshot.eagerToolCount).toBe(2)
    expect(snapshot.toolNames).toBeUndefined()

    const namedResult = await statusTool.execute(
      { shouldIncludeToolNames: true },
      createTestRunContext(),
    )
    expect(namedResult.ok).toBe(true)
    const namedSnapshot = namedResult.metadata as unknown as RuntimeStatusSnapshot
    expect(namedSnapshot.toolNames).toEqual([GET_TIME_TOOL_NAME, RUNTIME_STATUS_TOOL_NAME])

    // Verify default process metrics reader never exposes process.env secrets.
    process.env[CANARY_ENV_KEY] = CANARY_ENV_VALUE
    try {
      const liveTool = createRuntimeStatusTool({
        listTools: (filter) => registry.list(filter),
      })
      const liveResult = await liveTool.execute(
        { shouldIncludeToolNames: true },
        createTestRunContext(),
      )
      expect(liveResult.ok).toBe(true)
      const serialized = JSON.stringify(liveResult)
      expect(serialized).not.toContain(CANARY_ENV_KEY)
      expect(serialized).not.toContain(CANARY_ENV_VALUE)
      expect(serialized).toContain(process.version)
    } finally {
      delete process.env[CANARY_ENV_KEY]
    }
  })
})

describe('@elysia-ai/plugin-tools-core Cordis plugin lifecycle & FiveGateToolPipeline integration', () => {
  it('mounts via definePlugin({ inject: ["agent"] }), executes through FiveGateToolPipeline, and auto-unregisters via ctx.effect', async () => {
    expect(TOOLS_CORE_PACKAGE_NAME).toBe('@elysia-ai/plugin-tools-core')
    expect(toolsCorePlugin.name).toBe(TOOLS_CORE_PLUGIN_NAME)
    expect(toolsCorePlugin.inject).toEqual(['agent'])

    const defaultConfig = ToolsCoreConfigSchema.parse(undefined)
    expect(defaultConfig.webFetch.enabled).toBe(true)

    const { kernel, agentService } = await createToolsTestKernel()
    const plugin = createToolsCorePlugin({
      now: () => FIXED_EPOCH_MS,
      readProcessMetrics: createSampleProcessMetrics,
      dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
      fetchFn: async () =>
        new Response('<html><head><title>Doc</title></head><body>Hello world</body></html>', {
          status: 200,
          headers: { 'content-type': 'text/html; charset=utf-8' },
        }),
      createBoundaryNonce: () => 'fixednonce123456',
    })

    // Register one extra deferred tool to verify total vs eager counts inside runtime_status.
    agentService.registry.register({
      name: 'extra.deferred',
      description: 'Deferred extra tool',
      inputSchema: z.object({}),
      readOnly: true,
      destructive: false,
      concurrencySafe: true,
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [],
      needsApproval: ToolApprovalPolicy.NEVER,
      deferred: true,
      async execute() {
        return { ok: true, content: [] }
      },
    })

    const pluginFiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, plugin)
    const registeredNames = agentService.listTools().map((tool) => tool.name)
    expect(registeredNames).toContain(GET_TIME_TOOL_NAME)
    expect(registeredNames).toContain(WEB_FETCH_TOOL_NAME)
    expect(registeredNames).toContain(RUNTIME_STATUS_TOOL_NAME)
    expect(agentService.listToolDefinitions()).toHaveLength(EXPECTED_EAGER_TOOLS)

    const batchResults = await agentService.pipeline.executeBatch(
      [
        {
          toolCallId: 'call-1',
          toolName: GET_TIME_TOOL_NAME,
          rawInput: { timeZone: 'UTC' },
        },
        {
          toolCallId: 'call-2',
          toolName: RUNTIME_STATUS_TOOL_NAME,
          rawInput: { shouldIncludeToolNames: true },
        },
        {
          toolCallId: 'call-3',
          toolName: WEB_FETCH_TOOL_NAME,
          rawInput: { url: 'https://example.com/guide' },
        },
      ],
      {
        sessionId: 'sess-batch-1',
        turnId: 'turn-batch-1',
        stepId: 'step-batch-1',
        principal: TEST_PRINCIPAL,
        signal: new AbortController().signal,
      },
    )

    expect(batchResults).toHaveLength(EXPECTED_EAGER_TOOLS)
    expect(batchResults[0]?.result.ok).toBe(true)
    expect(batchResults[1]?.result.ok).toBe(true)
    const statusMeta = batchResults[1]?.result.metadata as RuntimeStatusSnapshot | undefined
    expect(statusMeta?.registeredToolCount).toBe(EXPECTED_TOTAL_REGISTERED_TOOLS)
    expect(batchResults[2]?.result.ok).toBe(true)

    const defaultInputResults = await agentService.pipeline.executeBatch(
      [
        {
          toolCallId: 'call-default-time',
          toolName: GET_TIME_TOOL_NAME,
          rawInput: {},
        },
        {
          toolCallId: 'call-default-status',
          toolName: RUNTIME_STATUS_TOOL_NAME,
          rawInput: {},
        },
      ],
      {
        sessionId: 'sess-batch-2',
        turnId: 'turn-batch-2',
        stepId: 'step-batch-2',
        principal: TEST_PRINCIPAL,
        signal: new AbortController().signal,
      },
    )
    expect(defaultInputResults[0]?.result.ok).toBe(true)
    expect(defaultInputResults[1]?.result.ok).toBe(true)

    // Disposing the plugin fiber must auto-unregister all 3 core tools via ctx.effect.
    await pluginFiber.dispose()
    const remainingNames = agentService.listTools().map((tool) => tool.name)
    expect(remainingNames).not.toContain(GET_TIME_TOOL_NAME)
    expect(remainingNames).not.toContain(WEB_FETCH_TOOL_NAME)
    expect(remainingNames).not.toContain(RUNTIME_STATUS_TOOL_NAME)

    // Re-mounting with webFetch disabled must succeed cleanly and omit core.web_fetch.
    const remountFiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, plugin, {
      defaultTimezone: 'UTC',
      webFetch: { enabled: false },
    })
    const remountedNames = agentService.listTools().map((tool) => tool.name)
    expect(remountedNames).toContain(GET_TIME_TOOL_NAME)
    expect(remountedNames).toContain(RUNTIME_STATUS_TOOL_NAME)
    expect(remountedNames).not.toContain(WEB_FETCH_TOOL_NAME)
    await remountFiber.dispose()
  })
})
