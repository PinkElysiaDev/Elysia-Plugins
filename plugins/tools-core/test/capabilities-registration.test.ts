import { mkdtempSync, readFileSync, rmSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import {
  type AgentMemoryEntry,
  type AgentSessionRecord,
  createFiveGateToolPipeline,
  createSpillStore,
  createToolRegistry,
  decodeMemoryContent,
  encodeMemoryContent,
  type FiveGateToolPipeline,
  GLOBAL_NAMESPACE_ID,
  MemoryCategory,
  MemoryScene,
  type MemoryScopeQuery,
  MemoryVisibility,
  type PrincipalRef,
  resolveDefaultMemoryVisibility,
  type SpillStore,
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
import toolsCorePlugin, {
  createToolsCorePlugin,
  GET_TIME_CAPABILITY,
  GET_TIME_TOOL_NAME,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_RECALL_TOOL_NAME,
  MEMORY_SAVE_CAPABILITY,
  MEMORY_SAVE_TOOL_NAME,
  type MemoryToolServiceFacade,
  type PermissionsCapabilityRegistrar,
  type PermissionsCapabilitySpec,
  RUNTIME_STATUS_CAPABILITY,
  RUNTIME_STATUS_TOOL_NAME,
  SPILL_READ_CAPABILITY,
  SPILL_READ_TOOL_NAME,
  ToolMemoryNamespace,
  WEB_FETCH_CAPABILITY,
  WEB_FETCH_TOOL_NAME,
} from '../src/index.ts'

const CLEAN_SHUTDOWN_EXIT_CODE = 0
const FIXED_TIMESTAMP_MS = 1_765_000_000_000
const EXPECTED_ALL_SIX_CAPABILITIES: readonly string[] = Object.freeze([
  GET_TIME_CAPABILITY,
  RUNTIME_STATUS_CAPABILITY,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_SAVE_CAPABILITY,
  SPILL_READ_CAPABILITY,
  WEB_FETCH_CAPABILITY,
])
const EXPECTED_FIVE_WITHOUT_WEB_FETCH: readonly string[] = Object.freeze([
  GET_TIME_CAPABILITY,
  RUNTIME_STATUS_CAPABILITY,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_SAVE_CAPABILITY,
  SPILL_READ_CAPABILITY,
])
const EXPECTED_MINIMAL_THREE_CAPABILITIES: readonly string[] = Object.freeze([
  GET_TIME_CAPABILITY,
  RUNTIME_STATUS_CAPABILITY,
  WEB_FETCH_CAPABILITY,
])
const EXPECTED_TWO_ALWAYS_ON_CAPABILITIES: readonly string[] = Object.freeze([
  GET_TIME_CAPABILITY,
  RUNTIME_STATUS_CAPABILITY,
])
const EXPECTED_MEMBER_TIER = 'member' as const
const FAIL_ON_THIRD_REGISTRATION = 3
const PACKAGE_JSON_PATH = path.resolve(import.meta.dirname, '..', 'package.json')

const ADMIN_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: 'user-cap-admin',
  displayName: 'Capability Test Admin',
  role: 'admin',
  isAdmin: true,
})

class InMemoryTestMemoryFacade implements MemoryToolServiceFacade {
  private readonly entries: AgentMemoryEntry[] = []
  private nextId = 1

  async upsert(input: UpsertMemoryInput): Promise<AgentMemoryEntry> {
    const coord = validateNamespaceCoordinate(input.namespaceType, input.namespaceId)
    const visibility = input.visibility ?? resolveDefaultMemoryVisibility(coord.type)
    const encoded = encodeMemoryContent(input.content, coord.type, visibility)
    const decoded = decodeMemoryContent(encoded, coord.type)
    const entry: AgentMemoryEntry = Object.freeze({
      id: input.id ?? `mem-cap-${String(this.nextId++)}`,
      namespaceType: coord.type,
      namespaceId: coord.id,
      category: input.category,
      title: input.title.trim(),
      content: decoded.content,
      visibility: decoded.visibility,
      confidence: input.confidence ?? 0.8,
      sourceSessionId: input.sourceSessionId ?? null,
      lastRecalledAt: null,
      createdAt: FIXED_TIMESTAMP_MS,
      updatedAt: FIXED_TIMESTAMP_MS,
    })
    this.entries.push(entry)
    return entry
  }

  async recall(query: MemoryScopeQuery): Promise<readonly AgentMemoryEntry[]> {
    const allowedKeys = new Set(query.namespaces.map((ns) => `${ns.type}:${ns.id}`))
    return Object.freeze(
      this.entries.filter((entry) =>
        allowedKeys.has(`${entry.namespaceType}:${entry.namespaceId}`),
      ),
    )
  }
}

class MockMinimalAgentService extends Service {
  static readonly provide = 'agent' as const
  readonly registry = createToolRegistry()
  readonly pipeline: FiveGateToolPipeline

  constructor(ctx: Context) {
    super(ctx, MockMinimalAgentService.provide)
    this.pipeline = createFiveGateToolPipeline(ctx, this.registry)
  }

  registerTool<TInput, TResolved = TInput>(entry: ToolEntry<TInput, TResolved>): Disposable {
    return this.registry.register(entry, this.ctx)
  }

  listTools(filter?: ToolListFilter): readonly ToolEntryMetadata[] {
    return this.registry.list(filter)
  }
}

class MockFullAgentService extends MockMinimalAgentService {
  readonly memory = new InMemoryTestMemoryFacade()
  readonly spills: SpillStore

  constructor(ctx: Context, options: { readonly spillDir: string }) {
    super(ctx)
    this.spills = createSpillStore({ rootDir: options.spillDir, now: () => FIXED_TIMESTAMP_MS })
  }

  async getSession(_sessionId: string): Promise<AgentSessionRecord | null> {
    return null
  }
}

interface CapabilityRegistryTracker {
  readonly active: Map<string, PermissionsCapabilitySpec>
  readonly registeredIds: string[]
  readonly disposedIds: string[]
  readonly registrar: PermissionsCapabilityRegistrar
}

function createCapabilityRegistryTracker(options?: {
  readonly throwOnCallIndex?: number
}): CapabilityRegistryTracker {
  const active = new Map<string, PermissionsCapabilitySpec>()
  const registeredIds: string[] = []
  const disposedIds: string[] = []
  let callCount = 0

  const registrar: PermissionsCapabilityRegistrar = {
    registerCapability(spec: PermissionsCapabilitySpec): Disposable {
      callCount += 1
      if (options?.throwOnCallIndex !== undefined && callCount === options.throwOnCallIndex) {
        throw new Error(`Simulated capability registration failure on ${spec.id}`)
      }
      active.set(spec.id, spec)
      registeredIds.push(spec.id)
      let isDisposed = false
      return () => {
        if (isDisposed) return
        isDisposed = true
        if (active.get(spec.id) === spec) {
          active.delete(spec.id)
        }
        disposedIds.push(spec.id)
      }
    },
  }

  return { active, registeredIds, disposedIds, registrar }
}

interface MockPermissionsServiceOptions {
  readonly tracker?: CapabilityRegistryTracker
  readonly initBarrier?: Promise<void>
}

class MockPermissionsService extends Service implements PermissionsCapabilityRegistrar {
  static readonly provide = 'permissions' as const
  readonly tracker: CapabilityRegistryTracker
  private readonly initBarrier: Promise<void> | undefined

  constructor(ctx: Context, options?: MockPermissionsServiceOptions) {
    super(ctx, MockPermissionsService.provide)
    this.tracker = options?.tracker ?? createCapabilityRegistryTracker()
    this.initBarrier = options?.initBarrier
  }

  async [Service.init](): Promise<void> {
    if (this.initBarrier !== undefined) {
      await this.initBarrier
    }
  }

  registerCapability(spec: PermissionsCapabilitySpec): Disposable {
    return this.tracker.registrar.registerCapability(spec)
  }
}

class MalformedPermissionsService extends Service {
  static readonly provide = 'permissions' as const

  constructor(ctx: Context) {
    super(ctx, MalformedPermissionsService.provide)
  }
}

const activeKernels: KernelHandle[] = []
const createdTempDirs: string[] = []

function createTempDir(): string {
  const dir = mkdtempSync(path.join(os.tmpdir(), 'elysia-tools-core-caps-'))
  createdTempDirs.push(dir)
  return dir
}

function createDeterministicToolsPlugin() {
  return createToolsCorePlugin({
    now: () => FIXED_TIMESTAMP_MS,
    dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
    fetchFn: async () =>
      new Response('<html><head><title>Cap Test</title></head><body>OK</body></html>', {
        status: 200,
        headers: { 'content-type': 'text/html; charset=utf-8' },
      }),
    createBoundaryNonce: () => 'capnonce12345678',
  })
}

async function createTestKernelWithFullAgent(): Promise<{
  readonly kernel: KernelHandle
  readonly agent: MockFullAgentService
}> {
  const spillDir = createTempDir()
  const kernel = createKernel({
    rootDir: spillDir,
    logLevel: LogLevel.ERROR,
    logDestination: { write: () => {} },
  })
  activeKernels.push(kernel)
  await kernel.mountRootChild(RootChildGroup.BUSINESS, MockFullAgentService, { spillDir })
  const agent = kernel.root.get('agent') as unknown as MockFullAgentService
  return { kernel, agent }
}

function buildAllSixToolCalls(spillPath: string) {
  return [
    { toolCallId: 'c1', toolName: GET_TIME_TOOL_NAME, rawInput: { timeZone: 'UTC' } },
    {
      toolCallId: 'c2',
      toolName: RUNTIME_STATUS_TOOL_NAME,
      rawInput: { shouldIncludeToolNames: true },
    },
    {
      toolCallId: 'c3',
      toolName: WEB_FETCH_TOOL_NAME,
      rawInput: { url: 'https://example.com/cap-check' },
    },
    {
      toolCallId: 'c4',
      toolName: MEMORY_SAVE_TOOL_NAME,
      rawInput: {
        namespaceType: ToolMemoryNamespace.GLOBAL,
        namespaceId: GLOBAL_NAMESPACE_ID,
        category: MemoryCategory.FACT,
        title: 'Cap Check',
        content: 'Headless execution check',
        visibility: MemoryVisibility.PUBLIC,
      },
    },
    {
      toolCallId: 'c5',
      toolName: MEMORY_RECALL_TOOL_NAME,
      rawInput: { query: 'Headless execution', scene: MemoryScene.GROUP },
    },
    { toolCallId: 'c6', toolName: SPILL_READ_TOOL_NAME, rawInput: { path: spillPath } },
  ]
}

async function executeAllSixBuiltInTools(agent: MockFullAgentService): Promise<void> {
  const spilled = await agent.spills.writeSpill('Spilled output for headless capability test')
  const results = await agent.pipeline.executeBatch(buildAllSixToolCalls(spilled.path), {
    sessionId: 'sess-caps-all6',
    turnId: 'turn-caps-all6',
    stepId: 'step-caps-all6',
    principal: ADMIN_PRINCIPAL,
    signal: new AbortController().signal,
  })

  expect(results).toHaveLength(EXPECTED_ALL_SIX_CAPABILITIES.length)
  for (const item of results) {
    expect(item.result.ok).toBe(true)
  }
}

function assertAllSixCapabilitiesRegistered(
  active: ReadonlyMap<string, PermissionsCapabilitySpec>,
): void {
  expect([...active.keys()].sort()).toEqual([...EXPECTED_ALL_SIX_CAPABILITIES].sort())
  for (const capabilityId of EXPECTED_ALL_SIX_CAPABILITIES) {
    const spec = active.get(capabilityId)
    expect(spec).toBeDefined()
    expect(spec?.defaultTier).toBe(EXPECTED_MEMBER_TIER)
    expect(spec?.description.trim().length).toBeGreaterThan(0)
  }
}

async function flushMicrotasks(): Promise<void> {
  await Promise.resolve()
  await Promise.resolve()
}

afterEach(async () => {
  while (activeKernels.length > 0) {
    const kernel = activeKernels.pop()
    if (kernel !== undefined) {
      await kernel.shutdown({
        reason: ShutdownReason.MANUAL,
        exitCode: CLEAN_SHUTDOWN_EXIT_CODE,
      })
    }
  }
  while (createdTempDirs.length > 0) {
    const dir = createdTempDirs.pop()
    if (dir !== undefined) {
      rmSync(dir, { recursive: true, force: true })
    }
  }
})

describe('@elysia-ai/tools-core optional permissions capability registration', () => {
  it('declares optional permissions in manifest without @elysia-ai/runtime dependency and runs all 6 tools headlessly', async () => {
    const manifest = JSON.parse(readFileSync(PACKAGE_JSON_PATH, 'utf8')) as {
      readonly elysia?: {
        readonly services?: {
          readonly inject?: readonly string[]
          readonly optional?: readonly string[]
        }
      }
      readonly dependencies?: Readonly<Record<string, string>>
      readonly devDependencies?: Readonly<Record<string, string>>
    }

    expect(manifest.elysia?.services?.inject).toEqual(['agent'])
    expect(manifest.elysia?.services?.optional).toContain('permissions')
    expect(manifest.dependencies?.['@elysia-ai/runtime']).toBeUndefined()
    expect(manifest.devDependencies?.['@elysia-ai/runtime']).toBeUndefined()
    expect(toolsCorePlugin.inject).toEqual(['agent'])

    const { kernel, agent } = await createTestKernelWithFullAgent()
    expect(kernel.root.get('permissions', true)).toBeUndefined()

    const pluginFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )
    expect(agent.listTools()).toHaveLength(EXPECTED_ALL_SIX_CAPABILITIES.length)
    await executeAllSixBuiltInTools(agent)

    await pluginFiber.dispose()
    expect(agent.listTools()).toHaveLength(0)
  })

  it('auto-registers all 6 member-tier capabilities when permissions mounts before tools-core and releases them on dispose', async () => {
    const { kernel, agent } = await createTestKernelWithFullAgent()
    const tracker = createCapabilityRegistryTracker()

    await kernel.mountRootChild(RootChildGroup.BUSINESS, MockPermissionsService, { tracker })
    const pluginFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )

    assertAllSixCapabilitiesRegistered(tracker.active)

    const toolRequiredCapabilities = agent
      .listTools()
      .flatMap((entry) => entry.requiredCapabilities)
      .sort()
    expect(toolRequiredCapabilities).toEqual([...tracker.active.keys()].sort())

    // Verify L1 hot-reload config update reconciles capabilities cleanly (disabling webFetch drops its capability).
    await pluginFiber.update({ webFetch: { isEnabled: false } })
    expect([...tracker.active.keys()].sort()).toEqual([...EXPECTED_FIVE_WITHOUT_WEB_FETCH].sort())

    await pluginFiber.dispose()
    expect(tracker.active.size).toBe(0)
  })

  it('waits until async permissions init completes, registers on late mount, releases on unload, and re-registers on remount', async () => {
    const { kernel, agent } = await createTestKernelWithFullAgent()
    const pluginFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )
    await executeAllSixBuiltInTools(agent)

    // 1. Late-mount permissions with an async init barrier: must stay empty while LOADING, then register on ACTIVE.
    let releaseInit: (() => void) | undefined
    const initBarrier = new Promise<void>((resolve) => {
      releaseInit = resolve
    })
    const firstTracker = createCapabilityRegistryTracker()
    const firstPermFiber = kernel.mountRootChild(RootChildGroup.BUSINESS, MockPermissionsService, {
      tracker: firstTracker,
      initBarrier,
    })
    await flushMicrotasks()
    expect(firstTracker.active.size).toBe(0)

    releaseInit?.()
    await firstPermFiber
    assertAllSixCapabilitiesRegistered(firstTracker.active)

    // 2. Unload permissions -> capabilities release cleanly while tools-core stays ACTIVE.
    await firstPermFiber.dispose()
    expect(firstTracker.active.size).toBe(0)
    expect(firstTracker.disposedIds.sort()).toEqual([...EXPECTED_ALL_SIX_CAPABILITIES].sort())
    await executeAllSixBuiltInTools(agent)

    // 3. Remount fresh permissions service -> all 6 capabilities re-register and release on plugin dispose.
    const secondTracker = createCapabilityRegistryTracker()
    await kernel.mountRootChild(RootChildGroup.BUSINESS, MockPermissionsService, {
      tracker: secondTracker,
    })
    assertAllSixCapabilitiesRegistered(secondTracker.active)

    await pluginFiber.dispose()
    expect(secondTracker.active.size).toBe(0)
    expect(secondTracker.disposedIds.sort()).toEqual([...EXPECTED_ALL_SIX_CAPABILITIES].sort())
  })

  it('works with a plain structural PermissionsCapabilityRegistrar provided via ctx.provide', async () => {
    const { kernel } = await createTestKernelWithFullAgent()
    const pluginFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )

    const tracker = createCapabilityRegistryTracker()
    const disposeProvide = kernel.root.provide('permissions', tracker.registrar)
    await flushMicrotasks()
    assertAllSixCapabilitiesRegistered(tracker.active)

    await pluginFiber.dispose()
    expect(tracker.active.size).toBe(0)
    await disposeProvide()
  })

  it('registers capabilities strictly 1:1 with enabled tools and available agent facades', async () => {
    const { kernel } = await createTestKernelWithFullAgent()
    const toggledTracker = createCapabilityRegistryTracker()
    await kernel.mountRootChild(RootChildGroup.BUSINESS, MockPermissionsService, {
      tracker: toggledTracker,
    })

    const disabledFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
      {
        webFetch: { isEnabled: false },
        memory: { isEnabled: false },
        spillRead: { isEnabled: false },
      },
    )
    expect([...toggledTracker.active.keys()].sort()).toEqual(
      [...EXPECTED_TWO_ALWAYS_ON_CAPABILITIES].sort(),
    )
    await disabledFiber.dispose()
    expect(toggledTracker.active.size).toBe(0)

    const minimalKernel = createKernel({
      rootDir: createTempDir(),
      logLevel: LogLevel.ERROR,
      logDestination: { write: () => {} },
    })
    activeKernels.push(minimalKernel)
    const minimalTracker = createCapabilityRegistryTracker()
    await minimalKernel.mountRootChild(RootChildGroup.BUSINESS, MockMinimalAgentService)
    await minimalKernel.mountRootChild(RootChildGroup.BUSINESS, MockPermissionsService, {
      tracker: minimalTracker,
    })
    const minimalPluginFiber = await minimalKernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )
    expect([...minimalTracker.active.keys()].sort()).toEqual(
      [...EXPECTED_MINIMAL_THREE_CAPABILITIES].sort(),
    )
    await minimalPluginFiber.dispose()
    expect(minimalTracker.active.size).toBe(0)
  })

  it('rolls back partial capability registrations in LIFO order on failure and ignores malformed permissions services', async () => {
    const { kernel, agent } = await createTestKernelWithFullAgent()
    const failingTracker = createCapabilityRegistryTracker({
      throwOnCallIndex: FAIL_ON_THIRD_REGISTRATION,
    })
    const failingPermFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      MockPermissionsService,
      { tracker: failingTracker },
    )
    const pluginFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )
    await flushMicrotasks()

    expect(failingTracker.registeredIds).toHaveLength(FAIL_ON_THIRD_REGISTRATION - 1)
    expect(failingTracker.active.size).toBe(0)
    expect(failingTracker.disposedIds).toEqual([...failingTracker.registeredIds].reverse())
    await executeAllSixBuiltInTools(agent)

    await failingPermFiber.dispose()
    await pluginFiber.dispose()

    const malformedKernel = createKernel({
      rootDir: createTempDir(),
      logLevel: LogLevel.ERROR,
      logDestination: { write: () => {} },
    })
    activeKernels.push(malformedKernel)
    await malformedKernel.mountRootChild(RootChildGroup.BUSINESS, MockFullAgentService, {
      spillDir: createTempDir(),
    })
    await malformedKernel.mountRootChild(RootChildGroup.BUSINESS, MalformedPermissionsService)
    const malformedAgent = malformedKernel.root.get('agent') as unknown as MockFullAgentService
    const safeFiber = await malformedKernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createDeterministicToolsPlugin(),
    )
    await executeAllSixBuiltInTools(malformedAgent)
    await safeFiber.dispose()
  })
})
