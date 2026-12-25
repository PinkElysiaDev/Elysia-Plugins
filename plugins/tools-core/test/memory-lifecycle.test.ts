import { mkdtempSync, rmSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import {
  type AgentMemoryEntry,
  createFiveGateToolPipeline,
  createToolRegistry,
  type FiveGateToolPipeline,
  MemoryCategory,
  MemoryScene,
  type MemoryScopeQuery,
  MemoryVisibility,
  type PrincipalRef,
  resolveDefaultMemoryVisibility,
  type ToolEntry,
  type ToolEntryMetadata,
  type ToolListFilter,
  type UpsertMemoryInput,
  validateNamespaceCoordinate,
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
import {
  createToolsCorePlugin,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_RECALL_TOOL_NAME,
  MEMORY_SAVE_CAPABILITY,
  MEMORY_SAVE_TOOL_NAME,
  type MemoryRecallToolOutput,
  type MemoryToolServiceFacade,
  type PermissionsCapabilityRegistrar,
  type PermissionsCapabilitySpec,
} from '../src/index.ts'

const CLEAN_SHUTDOWN_EXIT_CODE = 0
const FIXED_TIMESTAMP_MS = 1_765_000_000_000
const INITIAL_RECALL_MAX_ITEMS = 4
const UPDATED_RECALL_MAX_ITEMS = 2
const MIN_RECALL_ITEMS = 1
const EXPECTED_SINGLE_CALL_COUNT = 1
const SEEDED_MEMORY_COUNT = 5
const SEEDED_MEMORY_CONFIDENCE = 0.9
const DEFAULT_UPSERT_CONFIDENCE = 0.8
const GLOBAL_NAMESPACE_TYPE = 'global' as const
const GLOBAL_NAMESPACE_ID = '*'
const AGENT_SERVICE_KEY = 'agent' as const
const MEMORY_SERVICE_KEY = 'memory' as const
const PERMISSIONS_SERVICE_KEY = 'permissions' as const
const MOCK_MEMORY_ATTACH_EFFECT_LABEL = 'mock-memory:attach-agent'
const RECALL_TEST_QUERY = 'fact'
const TEST_SESSION_ID = 'sess-mem-lifecycle'
const TEST_TURN_ID = 'turn-mem-lifecycle'
const TEST_STEP_ID = 'step-mem-lifecycle'
const FIRST_MEMORY_INSTANCE_ID = 'mem-v1'
const SECOND_MEMORY_INSTANCE_ID = 'mem-v2'
const FIRST_RECALL_CALL_ID = 'call-v1'
const SECOND_RECALL_CALL_ID = 'call-v2'
const TEMP_DIR_PREFIX = 'elysia-tools-core-mem-life-'
const CONDITION_WAIT_TIMEOUT_MS = 2_000
const CONDITION_POLL_INTERVAL_MS = 5

const MOUNT_ORDER = Object.freeze({
  MEMORY_FIRST: 'memory-first',
  TOOLS_FIRST: 'tools-first',
} as const)

type MountOrder = (typeof MOUNT_ORDER)[keyof typeof MOUNT_ORDER]

const ADMIN_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: 'user-mem-admin',
  displayName: 'Memory Lifecycle Admin',
  role: 'admin',
  isAdmin: true,
})

function createSeededEntries(): AgentMemoryEntry[] {
  const entries: AgentMemoryEntry[] = []
  for (let index = 1; index <= SEEDED_MEMORY_COUNT; index += 1) {
    entries.push(
      Object.freeze({
        id: `mem-seed-${String(index)}`,
        namespaceType: GLOBAL_NAMESPACE_TYPE,
        namespaceId: GLOBAL_NAMESPACE_ID,
        category: MemoryCategory.FACT,
        title: `Fact ${String(index)}`,
        content: `Seeded fact content ${String(index)}`,
        visibility: MemoryVisibility.PUBLIC,
        confidence: SEEDED_MEMORY_CONFIDENCE,
        sourceSessionId: null,
        lastRecalledAt: null,
        createdAt: FIXED_TIMESTAMP_MS,
        updatedAt: FIXED_TIMESTAMP_MS,
      }),
    )
  }
  return entries
}

class BudgetedMemoryFacade implements MemoryToolServiceFacade {
  readonly instanceId: string
  readonly recallMaxItems: number
  readonly sharedEntries: AgentMemoryEntry[]
  recallCallCount = 0
  upsertCallCount = 0

  constructor(options: {
    readonly instanceId: string
    readonly recallMaxItems: number
    readonly sharedEntries: AgentMemoryEntry[]
  }) {
    this.instanceId = options.instanceId
    this.recallMaxItems = options.recallMaxItems
    this.sharedEntries = options.sharedEntries
  }

  async recall(query: MemoryScopeQuery): Promise<readonly AgentMemoryEntry[]> {
    this.recallCallCount += 1
    const limit = Math.max(MIN_RECALL_ITEMS, query.maxItems ?? this.recallMaxItems)
    return Object.freeze(this.sharedEntries.slice(0, limit))
  }

  async upsert(input: UpsertMemoryInput): Promise<AgentMemoryEntry> {
    this.upsertCallCount += 1
    const coordinate = validateNamespaceCoordinate(input.namespaceType, input.namespaceId)
    const entry: AgentMemoryEntry = Object.freeze({
      id: input.id ?? `mem-up-${String(this.sharedEntries.length + 1)}`,
      namespaceType: coordinate.type,
      namespaceId: coordinate.id,
      category: input.category,
      title: input.title.trim(),
      content: input.content.trim(),
      visibility: input.visibility ?? resolveDefaultMemoryVisibility(coordinate.type),
      confidence: input.confidence ?? DEFAULT_UPSERT_CONFIDENCE,
      sourceSessionId: input.sourceSessionId ?? null,
      lastRecalledAt: null,
      createdAt: FIXED_TIMESTAMP_MS,
      updatedAt: FIXED_TIMESTAMP_MS,
    })
    this.sharedEntries.push(entry)
    return entry
  }
}

class AttachableAgentService extends Service {
  static readonly provide = AGENT_SERVICE_KEY
  readonly registry = createToolRegistry()
  readonly pipeline: FiveGateToolPipeline
  memory: MemoryToolServiceFacade | null = null

  constructor(ctx: Context) {
    super(ctx, AttachableAgentService.provide)
    this.pipeline = createFiveGateToolPipeline(ctx, this.registry)
  }

  attachMemoryProvider(provider: { readonly memory: MemoryToolServiceFacade }): Disposable {
    this.memory = provider.memory
    return () => {
      if (this.memory === provider.memory) {
        this.memory = null
      }
    }
  }

  registerTool<TInput, TResolved = TInput>(entry: ToolEntry<TInput, TResolved>): Disposable {
    return this.registry.register(entry, this.ctx)
  }

  listTools(filter?: ToolListFilter): readonly ToolEntryMetadata[] {
    return this.registry.list(filter)
  }
}

interface MockMemoryServiceOptions {
  readonly facade: BudgetedMemoryFacade
}

class MockCordisMemoryService extends Service {
  static readonly provide = MEMORY_SERVICE_KEY
  readonly service: BudgetedMemoryFacade
  private readonly ownerCtx: Context

  constructor(ctx: Context, options: MockMemoryServiceOptions) {
    super(ctx, MockCordisMemoryService.provide)
    this.ownerCtx = ctx
    this.service = options.facade
  }

  async [Service.init](): Promise<void> {
    await this.ownerCtx.effect(() => {
      const agent = this.ownerCtx.get(AGENT_SERVICE_KEY, true) as AttachableAgentService | undefined
      if (!agent) return () => {}
      return agent.attachMemoryProvider({ memory: this.service })
    }, MOCK_MEMORY_ATTACH_EFFECT_LABEL)
  }
}

class TrackingPermissionsService extends Service implements PermissionsCapabilityRegistrar {
  static readonly provide = PERMISSIONS_SERVICE_KEY
  readonly activeIds = new Set<string>()

  constructor(ctx: Context) {
    super(ctx, TrackingPermissionsService.provide)
  }

  registerCapability(spec: PermissionsCapabilitySpec): Disposable {
    this.activeIds.add(spec.id)
    return () => {
      this.activeIds.delete(spec.id)
    }
  }
}

const activeKernels: KernelHandle[] = []
const createdTempDirs: string[] = []

function createTempDir(): string {
  const tempDir = mkdtempSync(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  createdTempDirs.push(tempDir)
  return tempDir
}

async function waitForCondition(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + CONDITION_WAIT_TIMEOUT_MS
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error('Timed out waiting for Cordis memory addon lifecycle transition')
    }
    await new Promise<void>((resolve) => setTimeout(resolve, CONDITION_POLL_INTERVAL_MS))
  }
}

async function executeRecallCount(agent: AttachableAgentService, callId: string): Promise<number> {
  const results = await agent.pipeline.executeBatch(
    [
      {
        toolCallId: callId,
        toolName: MEMORY_RECALL_TOOL_NAME,
        rawInput: { query: RECALL_TEST_QUERY, scene: MemoryScene.GROUP },
      },
    ],
    {
      sessionId: TEST_SESSION_ID,
      turnId: TEST_TURN_ID,
      stepId: TEST_STEP_ID,
      principal: ADMIN_PRINCIPAL,
      signal: new AbortController().signal,
    },
  )
  const firstResult = results[0]
  expect(firstResult?.result.ok).toBe(true)
  const recallOutput = firstResult?.result.metadata as unknown as MemoryRecallToolOutput
  return recallOutput.count
}

function listToolNames(agent: AttachableAgentService): string[] {
  return agent.listTools().map((tool) => tool.name)
}

function hasMemoryToolsAndCapabilities(
  agent: AttachableAgentService,
  permissions: TrackingPermissionsService,
): boolean {
  const toolNames = listToolNames(agent)
  return (
    toolNames.includes(MEMORY_RECALL_TOOL_NAME) &&
    toolNames.includes(MEMORY_SAVE_TOOL_NAME) &&
    permissions.activeIds.has(MEMORY_RECALL_CAPABILITY) &&
    permissions.activeIds.has(MEMORY_SAVE_CAPABILITY)
  )
}

function hasNoMemoryToolsOrCapabilities(
  agent: AttachableAgentService,
  permissions: TrackingPermissionsService,
): boolean {
  const toolNames = listToolNames(agent)
  return (
    !toolNames.includes(MEMORY_RECALL_TOOL_NAME) &&
    !toolNames.includes(MEMORY_SAVE_TOOL_NAME) &&
    !permissions.activeIds.has(MEMORY_RECALL_CAPABILITY) &&
    !permissions.activeIds.has(MEMORY_SAVE_CAPABILITY)
  )
}

type RootChildFiber = Awaited<ReturnType<KernelHandle['mountRootChild']>>

async function mountInitialMemoryAndTools(options: {
  readonly kernel: KernelHandle
  readonly agent: AttachableAgentService
  readonly firstFacade: BudgetedMemoryFacade
  readonly mountOrder: MountOrder
}): Promise<{ readonly firstMemoryFiber: RootChildFiber; readonly toolsFiber: RootChildFiber }> {
  const { kernel, agent, firstFacade, mountOrder } = options
  if (mountOrder === MOUNT_ORDER.MEMORY_FIRST) {
    const firstMemoryFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      MockCordisMemoryService,
      { facade: firstFacade },
    )
    const toolsFiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, createToolsCorePlugin())
    return { firstMemoryFiber, toolsFiber }
  }

  const toolsFiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, createToolsCorePlugin())
  const initialTools = listToolNames(agent)
  expect(initialTools).not.toContain(MEMORY_RECALL_TOOL_NAME)
  expect(initialTools).not.toContain(MEMORY_SAVE_TOOL_NAME)
  const firstMemoryFiber = await kernel.mountRootChild(
    RootChildGroup.BUSINESS,
    MockCordisMemoryService,
    { facade: firstFacade },
  )
  return { firstMemoryFiber, toolsFiber }
}

async function verifyUnmountAndRemountRebinding(options: {
  readonly mountOrder: MountOrder
}): Promise<void> {
  const kernel = createKernel({
    rootDir: createTempDir(),
    logLevel: LogLevel.ERROR,
    logDestination: { write: () => {} },
  })
  activeKernels.push(kernel)

  await kernel.mountRootChild(RootChildGroup.BUSINESS, AttachableAgentService)
  await kernel.mountRootChild(RootChildGroup.BUSINESS, TrackingPermissionsService)
  const agent = kernel.root.get(AGENT_SERVICE_KEY) as unknown as AttachableAgentService
  const permissions = kernel.root.get(
    PERMISSIONS_SERVICE_KEY,
  ) as unknown as TrackingPermissionsService
  const sharedEntries = createSeededEntries()

  const firstFacade = new BudgetedMemoryFacade({
    instanceId: FIRST_MEMORY_INSTANCE_ID,
    recallMaxItems: INITIAL_RECALL_MAX_ITEMS,
    sharedEntries,
  })
  const secondFacade = new BudgetedMemoryFacade({
    instanceId: SECOND_MEMORY_INSTANCE_ID,
    recallMaxItems: UPDATED_RECALL_MAX_ITEMS,
    sharedEntries,
  })

  const { firstMemoryFiber, toolsFiber } = await mountInitialMemoryAndTools({
    kernel,
    agent,
    firstFacade,
    mountOrder: options.mountOrder,
  })

  await waitForCondition(() => hasMemoryToolsAndCapabilities(agent, permissions))
  expect(await executeRecallCount(agent, FIRST_RECALL_CALL_ID)).toBe(INITIAL_RECALL_MAX_ITEMS)
  expect(firstFacade.recallCallCount).toBe(EXPECTED_SINGLE_CALL_COUNT)

  // Unmounting memory must immediately unregister both memory tools and capabilities.
  await firstMemoryFiber.dispose()
  await waitForCondition(() => hasNoMemoryToolsOrCapabilities(agent, permissions))

  // Remounting memory with a smaller recallMaxItems budget must bind tools to the fresh instance.
  const secondMemoryFiber = await kernel.mountRootChild(
    RootChildGroup.BUSINESS,
    MockCordisMemoryService,
    { facade: secondFacade },
  )
  await waitForCondition(() => hasMemoryToolsAndCapabilities(agent, permissions))

  expect(await executeRecallCount(agent, SECOND_RECALL_CALL_ID)).toBe(UPDATED_RECALL_MAX_ITEMS)
  expect(firstFacade.recallCallCount).toBe(EXPECTED_SINGLE_CALL_COUNT)
  expect(secondFacade.recallCallCount).toBe(EXPECTED_SINGLE_CALL_COUNT)

  await secondMemoryFiber.dispose()
  await waitForCondition(() => !listToolNames(agent).includes(MEMORY_RECALL_TOOL_NAME))
  await toolsFiber.dispose()
}

afterEach(async () => {
  for (const kernel of activeKernels.splice(0).reverse()) {
    await kernel.shutdown({
      reason: ShutdownReason.MANUAL,
      exitCode: CLEAN_SHUTDOWN_EXIT_CODE,
    })
  }
  for (const tempDir of createdTempDirs.splice(0).reverse()) {
    rmSync(tempDir, { recursive: true, force: true })
  }
})

describe('@elysia-ai/plugin-tools-core memory addon lifecycle (PL04)', () => {
  it('unregisters memory tools on unmount and rebinds fresh recallMaxItems when memory mounts before tools-core', async () => {
    await verifyUnmountAndRemountRebinding({ mountOrder: MOUNT_ORDER.MEMORY_FIRST })
  })

  it('unregisters memory tools on unmount and rebinds fresh recallMaxItems when memory mounts after tools-core', async () => {
    await verifyUnmountAndRemountRebinding({ mountOrder: MOUNT_ORDER.TOOLS_FIRST })
  })
})
