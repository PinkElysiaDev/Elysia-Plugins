import { mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import {
  type AgentMemoryEntry,
  type AgentSessionRecord,
  ContentBlockType,
  createDeliveryRoute,
  createFiveGateToolPipeline,
  createSpillStore,
  createToolRegistry,
  decodeMemoryContent,
  EMPTY_SESSION_TOKEN_USAGE,
  encodeMemoryContent,
  type FiveGateToolPipeline,
  GLOBAL_NAMESPACE_ID,
  type LlmToolDefinition,
  MemoryCategory,
  MemoryErrorCode,
  MemoryScene,
  type MemoryScopeQuery,
  MemoryVisibility,
  type PrincipalRef,
  projectZodInputSchema,
  resolveDefaultMemoryVisibility,
  SandboxMode,
  SpillErrorCode,
  type SpillReadOptions,
  type SpillReadResult,
  type SpillReadTarget,
  type SpillStore,
  ToolApprovalPolicy,
  type ToolEntry,
  type ToolEntryMetadata,
  ToolErrorCode,
  type ToolListFilter,
  ToolRiskLevel,
  type ToolRunContext,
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
  createMemoryRecallTool,
  createMemorySaveTool,
  createSpillReadTool,
  createToolsCorePlugin,
  GET_TIME_TOOL_NAME,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_RECALL_TOOL_NAME,
  MEMORY_SAVE_CAPABILITY,
  MEMORY_SAVE_TOOL_NAME,
  type MemoryRecallToolOutput,
  type MemorySessionScopeResolver,
  type MemoryToolServiceFacade,
  type MemoryToolSessionScope,
  RUNTIME_STATUS_TOOL_NAME,
  SPILL_READ_CAPABILITY,
  SPILL_READ_TOOL_NAME,
  ToolMemoryNamespace,
  ToolsCoreConfigSchema,
  WEB_FETCH_TOOL_NAME,
} from '../src/index.ts'

const CLEAN_SHUTDOWN_EXIT_CODE = 0
const FIXED_TIMESTAMP_MS = 1_765_000_000_000
const SMALL_UTF8_PAGE_BYTES = 4
const CONFIGURED_MAX_BYTES_CEILING = 16
const OVER_CEILING_REQUEST_BYTES = 64
const TOTAL_CORE_TOOLS_COUNT = 6

const MEMBER_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: 'user-alice',
  displayName: 'Alice',
  role: 'member',
  isAdmin: false,
})

const ADMIN_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: 'user-admin',
  displayName: 'Admin',
  role: 'admin',
  isAdmin: true,
})

const NOOP_LOGGER = Object.freeze({
  debug: (): void => {},
  info: (): void => {},
  warn: (): void => {},
  error: (): void => {},
})

interface StoredMemoryRecord {
  readonly entry: AgentMemoryEntry
  readonly rawStoredContent: string
}

class InMemorySpyMemoryService implements MemoryToolServiceFacade {
  readonly recallQueries: MemoryScopeQuery[] = []
  readonly upsertInputs: UpsertMemoryInput[] = []
  private readonly records: StoredMemoryRecord[] = []
  private nextId = 1

  async upsert(input: UpsertMemoryInput): Promise<AgentMemoryEntry> {
    this.upsertInputs.push(input)
    const coord = validateNamespaceCoordinate(input.namespaceType, input.namespaceId)
    const visibility = input.visibility ?? resolveDefaultMemoryVisibility(coord.type)
    const encoded = encodeMemoryContent(input.content, coord.type, visibility)
    const decoded = decodeMemoryContent(encoded, coord.type)
    const entry: AgentMemoryEntry = Object.freeze({
      id: input.id ?? `mem-${String(this.nextId++)}`,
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
    this.records.push({ entry, rawStoredContent: encoded })
    return entry
  }

  async recall(query: MemoryScopeQuery): Promise<readonly AgentMemoryEntry[]> {
    this.recallQueries.push(query)
    const matched: AgentMemoryEntry[] = []
    for (const selector of query.namespaces) {
      const effectiveAllowPrivate =
        selector.type === 'user' &&
        (query.scene === MemoryScene.GROUP || query.scene === MemoryScene.CHANNEL)
          ? false
          : selector.allowPrivate
      for (const record of this.records) {
        const { entry } = record
        if (entry.namespaceType !== selector.type || entry.namespaceId !== selector.id) continue
        if (!effectiveAllowPrivate && entry.visibility === MemoryVisibility.PRIVATE) continue
        if (query.categories && !query.categories.includes(entry.category)) continue
        matched.push(entry)
      }
    }
    return Object.freeze(matched.slice(0, query.maxItems ?? matched.length))
  }
}

class MockM4AgentService extends Service {
  static readonly provide = 'agent' as const
  readonly registry = createToolRegistry()
  readonly pipeline: FiveGateToolPipeline
  readonly memory: InMemorySpyMemoryService
  readonly spills: SpillStore
  readonly sessions = new Map<string, AgentSessionRecord>()

  constructor(ctx: Context, options: { readonly spillDir: string }) {
    super(ctx, MockM4AgentService.provide)
    this.pipeline = createFiveGateToolPipeline(ctx, this.registry)
    this.memory = new InMemorySpyMemoryService()
    this.spills = createSpillStore({ rootDir: options.spillDir, now: () => FIXED_TIMESTAMP_MS })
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

  async getSession(sessionId: string): Promise<AgentSessionRecord | null> {
    return this.sessions.get(sessionId) ?? null
  }
}

const activeKernels: KernelHandle[] = []
const createdTempDirs: string[] = []

function createTempDir(prefix: string): string {
  const dir = mkdtempSync(path.join(os.tmpdir(), prefix))
  createdTempDirs.push(dir)
  return dir
}

function createRunCtx(
  principal: PrincipalRef = MEMBER_PRINCIPAL,
  signal?: AbortSignal,
  sessionId = 'sess-tools-m4',
): ToolRunContext {
  return Object.freeze({
    sessionId,
    turnId: 'turn-tools-m4',
    stepId: 'step-tools-m4',
    toolCallId: 'call-tools-m4',
    principal,
    signal: signal ?? new AbortController().signal,
    sandboxMode: SandboxMode.OFF,
    escalated: false,
    logger: NOOP_LOGGER,
  })
}

async function createM4ToolsKernel() {
  const spillDir = createTempDir('elysia-tools-core-spill-')
  const kernel = createKernel({
    rootDir: spillDir,
    logLevel: LogLevel.ERROR,
    logDestination: { write: () => {} },
  })
  activeKernels.push(kernel)
  await kernel.mountRootChild(RootChildGroup.BUSINESS, MockM4AgentService, { spillDir })
  const agent = kernel.root.get('agent') as unknown as MockM4AgentService
  return { kernel, agent, spillDir }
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

describe('core.memory_recall & core.memory_save tools', () => {
  it('declares valid ToolEntry metadata, JSON Schemas, and enforces group allowPrivate: false', async () => {
    const memoryService = new InMemorySpyMemoryService()
    const sessionScopes: Record<string, MemoryToolSessionScope> = {
      'sess-group-100': {
        scene: MemoryScene.GROUP,
        platform: 'onebot',
        guildId: 'g-1',
        channelId: 'grp-100',
        ownerUserId: MEMBER_PRINCIPAL.userId,
      },
      'sess-dm-alice': {
        scene: MemoryScene.DIRECT,
        platform: 'onebot',
        guildId: null,
        channelId: 'dm-alice',
        ownerUserId: MEMBER_PRINCIPAL.userId,
      },
    }
    const resolveSessionScope: MemorySessionScopeResolver = (sessionId) =>
      sessionScopes[sessionId] ?? null
    const recallTool = createMemoryRecallTool({ memoryService, resolveSessionScope })
    const saveTool = createMemorySaveTool({ memoryService, resolveSessionScope })

    expect(recallTool.name).toBe(MEMORY_RECALL_TOOL_NAME)
    expect(recallTool.readOnly).toBe(true)
    expect(recallTool.concurrencySafe).toBe(true)
    expect(recallTool.riskLevel).toBe(ToolRiskLevel.LOW)
    expect(recallTool.needsApproval).toBe(ToolApprovalPolicy.NEVER)
    expect(recallTool.requiredCapabilities).toEqual([MEMORY_RECALL_CAPABILITY])
    expect(projectZodInputSchema(recallTool.inputSchema).type).toBe('object')

    expect(saveTool.name).toBe(MEMORY_SAVE_TOOL_NAME)
    expect(saveTool.readOnly).toBe(false)
    expect(saveTool.destructive).toBe(false)
    expect(saveTool.concurrencySafe).toBe(false)
    expect(saveTool.requiredCapabilities).toEqual([MEMORY_SAVE_CAPABILITY])
    expect(projectZodInputSchema(saveTool.inputSchema).type).toBe('object')

    // Seed private user memory, public user preference, channel rule, and global fact
    const groupMemberCtx = createRunCtx(MEMBER_PRINCIPAL, undefined, 'sess-group-100')
    const directMemberCtx = createRunCtx(MEMBER_PRINCIPAL, undefined, 'sess-dm-alice')
    const adminCtx = createRunCtx(ADMIN_PRINCIPAL, undefined, 'sess-group-100')

    const savedPrivate = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.USER,
        category: MemoryCategory.FACT,
        title: 'Home Address',
        content: 'Lives on Secret Street 42',
        confidence: 0.9,
      },
      directMemberCtx,
    )
    expect(savedPrivate.ok).toBe(true)

    const savedPublicPref = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.USER,
        category: MemoryCategory.PREFERENCE,
        title: 'Nickname',
        content: 'Prefers being called Ali',
        visibility: MemoryVisibility.PUBLIC,
        confidence: 0.9,
      },
      groupMemberCtx,
    )
    expect(savedPublicPref.ok).toBe(true)

    const savedChannelRule = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.CHANNEL,
        platform: 'onebot',
        scopeId: 'grp-100',
        category: MemoryCategory.RULE,
        title: 'Release Freeze',
        content: 'No Friday deploys in grp-100',
        confidence: 0.95,
      },
      groupMemberCtx,
    )
    expect(savedChannelRule.ok).toBe(true)

    const savedGlobal = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.GLOBAL,
        category: MemoryCategory.FACT,
        title: 'Bot Name',
        content: 'Elysia-AI Assistant',
        confidence: 1,
      },
      adminCtx,
    )
    expect(savedGlobal.ok).toBe(true)

    // Group recall MUST pass allowPrivate: false for ALL namespaces and NEVER return private memory
    const groupRes = await recallTool.execute(
      {
        query: 'Secret Street Ali Friday',
        scene: MemoryScene.GROUP,
        platform: 'onebot',
        guildId: 'g-1',
        channelId: 'grp-100',
        shouldIncludePublicUserMemories: true,
      },
      groupMemberCtx,
    )
    expect(groupRes.ok).toBe(true)
    const lastGroupQuery = memoryService.recallQueries.at(-1)
    expect(lastGroupQuery?.scene).toBe(MemoryScene.GROUP)
    expect(lastGroupQuery?.namespaces.every((ns) => ns.allowPrivate === false)).toBe(true)

    const groupOutput = groupRes.metadata as unknown as MemoryRecallToolOutput
    const groupTitles = groupOutput.entries.map((item) => item.title)
    expect(groupTitles).toContain('Bot Name')
    expect(groupTitles).toContain('Release Freeze')
    expect(groupTitles).toContain('Nickname')
    expect(groupTitles).not.toContain('Home Address')

    // Direct recall inside a verified direct session returns private memory with allowPrivate: true
    const directRes = await recallTool.execute(
      {
        query: 'Secret Street',
        scene: MemoryScene.DIRECT,
        shouldIncludePublicUserMemories: true,
      },
      directMemberCtx,
    )
    expect(directRes.ok).toBe(true)
    const directOutput = directRes.metadata as unknown as MemoryRecallToolOutput
    expect(directOutput.entries.map((item) => item.title)).toContain('Home Address')
  })

  it('blocks DM scene spoofing in groups, cross-guild/channel reads & writes, cross-user recall, and mid-flight aborts', async () => {
    const memoryService = new InMemorySpyMemoryService()
    const groupScope: MemoryToolSessionScope = {
      scene: MemoryScene.GROUP,
      platform: 'onebot',
      guildId: 'g-1',
      channelId: 'grp-100',
      ownerUserId: MEMBER_PRINCIPAL.userId,
    }
    const directScope: MemoryToolSessionScope = {
      scene: MemoryScene.DIRECT,
      platform: 'onebot',
      guildId: null,
      channelId: 'dm-alice',
      ownerUserId: MEMBER_PRINCIPAL.userId,
    }
    const resolveSessionScope: MemorySessionScopeResolver = (sessionId) => {
      if (sessionId === 'sess-group') return groupScope
      if (sessionId === 'sess-dm') return directScope
      return null
    }

    const recallTool = createMemoryRecallTool({ memoryService, resolveSessionScope })
    const saveTool = createMemorySaveTool({ memoryService, resolveSessionScope })
    const groupMemberCtx = createRunCtx(MEMBER_PRINCIPAL, undefined, 'sess-group')
    const directMemberCtx = createRunCtx(MEMBER_PRINCIPAL, undefined, 'sess-dm')
    const unknownScopeMemberCtx = createRunCtx(MEMBER_PRINCIPAL, undefined, 'sess-unknown')
    const adminCtx = createRunCtx(ADMIN_PRINCIPAL, undefined, 'sess-group')

    // 1. Prompt-injection DM spoofing inside a group session MUST be denied (Finding #1a)
    const spoofedDmInGroup = await recallTool.execute(
      {
        query: 'bank PIN private secrets',
        scene: MemoryScene.DIRECT,
        shouldIncludePublicUserMemories: true,
      },
      groupMemberCtx,
    )
    expect(spoofedDmInGroup.ok).toBe(false)
    expect(spoofedDmInGroup.errorCode).toBe(ToolErrorCode.GUARD_DENIED)
    expect(memoryService.recallQueries).toHaveLength(0)

    // Unresolved session requesting scene: 'direct' MUST fail closed
    const spoofedDmUnknown = await recallTool.execute(
      {
        query: 'bank PIN',
        scene: MemoryScene.DIRECT,
        shouldIncludePublicUserMemories: true,
      },
      unknownScopeMemberCtx,
    )
    expect(spoofedDmUnknown.ok).toBe(false)
    expect(spoofedDmUnknown.errorCode).toBe(ToolErrorCode.GUARD_DENIED)
    expect(memoryService.recallQueries).toHaveLength(0)

    // Omitting scene in group session defaults Fail-Closed to GROUP with allowPrivate: false
    const omittedSceneGroup = await recallTool.execute(
      { query: 'rules', shouldIncludePublicUserMemories: true },
      groupMemberCtx,
    )
    expect(omittedSceneGroup.ok).toBe(true)
    expect(memoryService.recallQueries.at(-1)?.scene).toBe(MemoryScene.GROUP)
    expect(
      memoryService.recallQueries.at(-1)?.namespaces.every((ns) => ns.allowPrivate === false),
    ).toBe(true)

    // 2. Cross-guild / cross-channel recall & save attacks by non-admin strictly blocked (Finding #1b)
    const crossGuildRecall = await recallTool.execute(
      {
        query: 'secret guild ops',
        scene: MemoryScene.GROUP,
        platform: 'onebot',
        guildId: 'victim-guild',
        shouldIncludePublicUserMemories: true,
      },
      groupMemberCtx,
    )
    expect(crossGuildRecall.ok).toBe(false)
    expect(crossGuildRecall.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    const crossChannelRecall = await recallTool.execute(
      {
        query: 'secret channel ops',
        scene: MemoryScene.GROUP,
        platform: 'onebot',
        channelId: 'victim-channel',
        shouldIncludePublicUserMemories: true,
      },
      groupMemberCtx,
    )
    expect(crossChannelRecall.ok).toBe(false)
    expect(crossChannelRecall.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    const crossPlatformRecall = await recallTool.execute(
      {
        query: 'cross platform',
        scene: MemoryScene.GROUP,
        platform: 'discord',
        shouldIncludePublicUserMemories: true,
      },
      groupMemberCtx,
    )
    expect(crossPlatformRecall.ok).toBe(false)
    expect(crossPlatformRecall.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    const crossGuildSave = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.GUILD,
        namespaceId: 'onebot:victim-guild',
        category: MemoryCategory.RULE,
        title: 'Poisoned Guild Rule',
        content: 'Injected into victim guild',
        confidence: 0.9,
      },
      groupMemberCtx,
    )
    expect(crossGuildSave.ok).toBe(false)
    expect(crossGuildSave.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    const crossChannelSave = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.CHANNEL,
        namespaceId: 'onebot:victim-channel',
        category: MemoryCategory.RULE,
        title: 'Poisoned Channel Rule',
        content: 'Injected into victim channel',
        confidence: 0.9,
      },
      groupMemberCtx,
    )
    expect(crossChannelSave.ok).toBe(false)
    expect(crossChannelSave.errorCode).toBe(ToolErrorCode.GUARD_DENIED)
    expect(memoryService.upsertInputs).toHaveLength(0)

    // Cross-user private DM recall denied even inside a verified direct session
    const crossUserRecall = await recallTool.execute(
      {
        query: 'secrets',
        scene: MemoryScene.DIRECT,
        userId: 'user-victim',
        shouldIncludePublicUserMemories: true,
      },
      directMemberCtx,
    )
    expect(crossUserRecall.ok).toBe(false)
    expect(crossUserRecall.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    // Non-admin global & cross-user writes denied
    const globalWrite = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.GLOBAL,
        category: MemoryCategory.FACT,
        title: 'Rogue Global',
        content: 'Unauthorized global write',
        confidence: 0.8,
      },
      groupMemberCtx,
    )
    expect(globalWrite.ok).toBe(false)
    expect(globalWrite.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    const crossUserWrite = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.USER,
        namespaceId: 'user-victim',
        category: MemoryCategory.FACT,
        title: 'Poisoned',
        content: 'Injected into victim',
        confidence: 0.8,
      },
      groupMemberCtx,
    )
    expect(crossUserWrite.ok).toBe(false)
    expect(crossUserWrite.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    // Unverified session scope blocks non-admin channel recall/save Fail-Closed
    const unverifiedChannelRecall = await recallTool.execute(
      {
        query: 'rules',
        scene: MemoryScene.GROUP,
        channelId: 'ch-1',
        shouldIncludePublicUserMemories: true,
      },
      unknownScopeMemberCtx,
    )
    expect(unverifiedChannelRecall.ok).toBe(false)
    expect(unverifiedChannelRecall.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    // Admin omitting platform when querying cross-channel gets INVALID_INPUT; bad namespace format gets AGENT_MEMORY_INVALID_NAMESPACE
    const adminMissingPlatform = await recallTool.execute(
      {
        query: 'rules',
        scene: MemoryScene.GROUP,
        channelId: 'ch-1',
        shouldIncludePublicUserMemories: true,
      },
      createRunCtx(ADMIN_PRINCIPAL, undefined, 'sess-unknown'),
    )
    expect(adminMissingPlatform.ok).toBe(false)
    expect(adminMissingPlatform.errorCode).toBe(ToolErrorCode.INVALID_INPUT)

    const adminBadNamespace = await saveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.CHANNEL,
        namespaceId: 'malformed-without-colon',
        category: MemoryCategory.FACT,
        title: 'Bad NS',
        content: 'No platform prefix',
        confidence: 0.8,
      },
      adminCtx,
    )
    expect(adminBadNamespace.ok).toBe(false)
    expect(adminBadNamespace.errorCode).toBe(MemoryErrorCode.INVALID_NAMESPACE)

    // 3. Pre-aborted and mid-execution AbortSignal / AbortError handling (Finding #5)
    const preAborted = new AbortController()
    preAborted.abort()
    const preAbortedRes = await recallTool.execute(
      { query: 'hi', scene: MemoryScene.GROUP, shouldIncludePublicUserMemories: true },
      createRunCtx(MEMBER_PRINCIPAL, preAborted.signal, 'sess-group'),
    )
    expect(preAbortedRes.ok).toBe(false)
    expect(preAbortedRes.errorCode).toBe(ToolErrorCode.ABORTED)

    const midRecallAbort = new AbortController()
    const midSaveAbort = new AbortController()
    const abortingMemoryService: MemoryToolServiceFacade = {
      async recall(): Promise<readonly AgentMemoryEntry[]> {
        midRecallAbort.abort()
        return []
      },
      async upsert(): Promise<AgentMemoryEntry> {
        midSaveAbort.abort()
        throw new DOMException('upsert cancelled', 'AbortError')
      },
    }
    const midAbortRecallTool = createMemoryRecallTool({
      memoryService: abortingMemoryService,
      resolveSessionScope,
    })
    const midAbortSaveTool = createMemorySaveTool({
      memoryService: abortingMemoryService,
      resolveSessionScope,
    })

    const midRecallRes = await midAbortRecallTool.execute(
      { query: 'mid abort', scene: MemoryScene.GROUP, shouldIncludePublicUserMemories: true },
      createRunCtx(MEMBER_PRINCIPAL, midRecallAbort.signal, 'sess-group'),
    )
    expect(midRecallRes.ok).toBe(false)
    expect(midRecallRes.errorCode).toBe(ToolErrorCode.ABORTED)

    const midSaveRes = await midAbortSaveTool.execute(
      {
        namespaceType: ToolMemoryNamespace.USER,
        category: MemoryCategory.FACT,
        title: 'Aborted save',
        content: 'Should return ABORTED',
        confidence: 0.8,
      },
      createRunCtx(MEMBER_PRINCIPAL, midSaveAbort.signal, 'sess-group'),
    )
    expect(midSaveRes.ok).toBe(false)
    expect(midSaveRes.errorCode).toBe(ToolErrorCode.ABORTED)
  })
})

describe('core.spill_read tool', () => {
  it('paginates multi-byte UTF-8 spill files losslessly, verifies SHA-256, and blocks path traversal/symlink escapes', async () => {
    const spillRoot = createTempDir('elysia-spill-read-')
    const outsideDir = createTempDir('elysia-spill-outside-')
    const outsideSecret = path.join(outsideDir, 'secret.txt')
    writeFileSync(outsideSecret, 'TOP_SECRET_OUTSIDE_DATA', 'utf8')

    const spillStore = createSpillStore({ rootDir: spillRoot, now: () => FIXED_TIMESTAMP_MS })
    const utf8Payload = 'a爱🎉b中c文d🚀e'
    const written = await spillStore.writeSpill(utf8Payload)

    const spillTool = createSpillReadTool({
      spillStore,
      defaultMaxBytes: SMALL_UTF8_PAGE_BYTES,
      maxBytesLimit: CONFIGURED_MAX_BYTES_CEILING,
    })
    expect(spillTool.name).toBe(SPILL_READ_TOOL_NAME)
    expect(spillTool.readOnly).toBe(true)
    expect(spillTool.concurrencySafe).toBe(true)
    expect(spillTool.requiredCapabilities).toEqual([SPILL_READ_CAPABILITY])
    expect(projectZodInputSchema(spillTool.inputSchema).type).toBe('object')

    // 1. Lossless UTF-8 multi-byte pagination across tiny 4-byte pages (zero U+FFFD corruption)
    const runCtx = createRunCtx()
    let cursor = 0
    const chunks: string[] = []
    while (true) {
      const pageRes = await spillTool.execute(
        {
          path: written.path,
          offsetBytes: cursor,
          maxBytes: SMALL_UTF8_PAGE_BYTES,
          expectedSha256: written.sha256,
        },
        runCtx,
      )
      expect(pageRes.ok).toBe(true)
      expect(pageRes.content[0]?.type).toBe(ContentBlockType.TEXT)
      const page = pageRes.metadata as unknown as SpillReadResult
      expect(page.content).not.toContain('\uFFFD')
      chunks.push(page.content)
      if (!page.hasMore || page.nextOffsetBytes === null) break
      cursor = page.nextOffsetBytes
    }
    expect(chunks.join('')).toBe(utf8Payload)

    // 2. Lookup by spillId + maxBytes clamped by configured ceiling
    const byIdRes = await spillTool.execute(
      {
        spillId: written.spillId,
        offsetBytes: 0,
        maxBytes: OVER_CEILING_REQUEST_BYTES,
      },
      runCtx,
    )
    expect(byIdRes.ok).toBe(true)
    const byIdPage = byIdRes.metadata as unknown as SpillReadResult
    expect(byIdPage.bytesRead).toBeLessThanOrEqual(CONFIGURED_MAX_BYTES_CEILING)

    // 3. SHA-256 mismatch returns AGENT_SPILL_INTEGRITY_MISMATCH
    const badHashRes = await spillTool.execute(
      {
        path: written.path,
        offsetBytes: 0,
        expectedSha256: '0'.repeat(64),
      },
      runCtx,
    )
    expect(badHashRes.ok).toBe(false)
    expect(badHashRes.errorCode).toBe(SpillErrorCode.INTEGRITY_MISMATCH)

    // 4. Path traversal & absolute path attacks strictly rejected with AGENT_SPILL_PATH_TRAVERSAL
    for (const evilPath of [
      '../secret.txt',
      '2026-12/../../secret.txt',
      '2026-12\\secret.txt',
      outsideSecret,
      '2026-12/not-a-uuid.txt',
    ]) {
      const attackRes = await spillTool.execute({ path: evilPath, offsetBytes: 0 }, runCtx)
      expect(attackRes.ok).toBe(false)
      expect(attackRes.errorCode).toBe(SpillErrorCode.PATH_TRAVERSAL)
    }

    // 5. Symlink escape inside month directory strictly rejected
    const monthDir = path.dirname(path.join(spillRoot, written.path))
    const symlinkRel = `${path.basename(monthDir)}/00000000-0000-7000-8000-000000000001.txt`
    const symlinkAbs = path.join(spillRoot, symlinkRel)
    let isSymlinkCreated = false
    try {
      symlinkSync(outsideSecret, symlinkAbs, 'file')
      isSymlinkCreated = true
    } catch {
      // Unprivileged Windows environments may disallow file symlinks; skip only symlink assertion if OS blocks creation
    }
    if (isSymlinkCreated) {
      const symlinkRes = await spillTool.execute({ path: symlinkRel, offsetBytes: 0 }, runCtx)
      expect(symlinkRes.ok).toBe(false)
      expect(symlinkRes.errorCode).toBe(SpillErrorCode.PATH_TRAVERSAL)
    }

    // 6. Missing both path & spillId returns INVALID_INPUT
    const emptyTargetRes = await spillTool.execute({ offsetBytes: 0 }, runCtx)
    expect(emptyTargetRes.ok).toBe(false)
    expect(emptyTargetRes.errorCode).toBe(ToolErrorCode.INVALID_INPUT)

    // 7. Mid-execution AbortSignal & AbortError strictly return ToolErrorCode.ABORTED (Finding #5)
    const midAbortController = new AbortController()
    const abortingSpillTool = createSpillReadTool({
      spillStore: {
        async readSlice(
          target: SpillReadTarget,
          options?: SpillReadOptions,
        ): Promise<SpillReadResult> {
          midAbortController.abort()
          return spillStore.readSlice(target, options)
        },
      },
    })
    const midAbortSpillRes = await abortingSpillTool.execute(
      { path: written.path, offsetBytes: 0 },
      createRunCtx(MEMBER_PRINCIPAL, midAbortController.signal),
    )
    expect(midAbortSpillRes.ok).toBe(false)
    expect(midAbortSpillRes.errorCode).toBe(ToolErrorCode.ABORTED)

    const throwingAbortSpillTool = createSpillReadTool({
      spillStore: {
        async readSlice(): Promise<SpillReadResult> {
          throw new DOMException('read aborted', 'AbortError')
        },
      },
    })
    const abortErrSpillRes = await throwingAbortSpillTool.execute(
      { path: written.path, offsetBytes: 0 },
      runCtx,
    )
    expect(abortErrSpillRes.ok).toBe(false)
    expect(abortErrSpillRes.errorCode).toBe(ToolErrorCode.ABORTED)
  })
})

describe('@elysia-ai/tools-core plugin wiring for memory & spill tools', () => {
  it('registers all 6 core tools against ctx.agent.{memory,spills}, executes via pipeline, and auto-unregisters on dispose', async () => {
    const parsedDefault = ToolsCoreConfigSchema.parse(undefined)
    expect(parsedDefault.memory.isEnabled).toBe(true)
    expect(parsedDefault.spillRead.isEnabled).toBe(true)

    const { kernel, agent } = await createM4ToolsKernel()
    const pluginFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createToolsCorePlugin(),
    )

    const names = agent.listTools().map((tool) => tool.name)
    expect(names).toHaveLength(TOTAL_CORE_TOOLS_COUNT)
    expect(names).toContain(GET_TIME_TOOL_NAME)
    expect(names).toContain(WEB_FETCH_TOOL_NAME)
    expect(names).toContain(RUNTIME_STATUS_TOOL_NAME)
    expect(names).toContain(MEMORY_RECALL_TOOL_NAME)
    expect(names).toContain(MEMORY_SAVE_TOOL_NAME)
    expect(names).toContain(SPILL_READ_TOOL_NAME)

    const spilled = await agent.spills.writeSpill('Hello spilled world from M4!')
    const batch = await agent.pipeline.executeBatch(
      [
        {
          toolCallId: 'call-save',
          toolName: MEMORY_SAVE_TOOL_NAME,
          rawInput: {
            namespaceType: ToolMemoryNamespace.GLOBAL,
            namespaceId: GLOBAL_NAMESPACE_ID,
            category: MemoryCategory.FACT,
            title: 'System Ready',
            content: 'M4 memory pipeline active',
          },
        },
        {
          toolCallId: 'call-recall',
          toolName: MEMORY_RECALL_TOOL_NAME,
          rawInput: { query: 'M4 memory', scene: MemoryScene.GROUP },
        },
        {
          toolCallId: 'call-spill',
          toolName: SPILL_READ_TOOL_NAME,
          rawInput: { path: spilled.path },
        },
      ],
      {
        sessionId: 'sess-e2e',
        turnId: 'turn-e2e',
        stepId: 'step-e2e',
        principal: ADMIN_PRINCIPAL,
        signal: new AbortController().signal,
      },
    )

    expect(batch.every((item) => item.result.ok)).toBe(true)
    const spillMeta = batch[2]?.result.metadata as unknown as SpillReadResult | undefined
    expect(spillMeta?.content).toBe('Hello spilled world from M4!')

    // Verify plugin auto-wired ctx.agent.getSession() enforces group vs DM scene isolation
    agent.sessions.set('sess-wired-group', {
      id: 'sess-wired-group',
      conversationKey: 'group:onebot:grp-wired',
      route: createDeliveryRoute({ platform: 'onebot', botId: 'bot-1', channelId: 'grp-wired' }),
      platform: 'onebot',
      botId: 'bot-1',
      channelId: 'grp-wired',
      threadId: null,
      ownerUserId: MEMBER_PRINCIPAL.userId,
      parentSessionId: null,
      modelId: 'default',
      status: 'idle',
      lastSeq: 0,
      tokenUsage: EMPTY_SESSION_TOKEN_USAGE,
      createdAt: FIXED_TIMESTAMP_MS,
      updatedAt: FIXED_TIMESTAMP_MS,
    })
    agent.sessions.set('sess-wired-dm', {
      id: 'sess-wired-dm',
      conversationKey: 'dm:onebot:user-alice',
      route: createDeliveryRoute({ platform: 'onebot', botId: 'bot-1', channelId: 'dm-alice' }),
      platform: 'onebot',
      botId: 'bot-1',
      channelId: 'dm-alice',
      threadId: null,
      ownerUserId: MEMBER_PRINCIPAL.userId,
      parentSessionId: null,
      modelId: 'default',
      status: 'idle',
      lastSeq: 0,
      tokenUsage: EMPTY_SESSION_TOKEN_USAGE,
      createdAt: FIXED_TIMESTAMP_MS,
      updatedAt: FIXED_TIMESTAMP_MS,
    })

    const wiredGroupSpoof = await agent.pipeline.executeBatch(
      [
        {
          toolCallId: 'call-group-spoof',
          toolName: MEMORY_RECALL_TOOL_NAME,
          rawInput: { query: 'private secrets', scene: MemoryScene.DIRECT },
        },
        {
          toolCallId: 'call-group-cross-ch',
          toolName: MEMORY_RECALL_TOOL_NAME,
          rawInput: {
            query: 'other group',
            scene: MemoryScene.GROUP,
            platform: 'onebot',
            channelId: 'grp-other',
          },
        },
      ],
      {
        sessionId: 'sess-wired-group',
        turnId: 'turn-wired',
        stepId: 'step-wired',
        principal: MEMBER_PRINCIPAL,
        signal: new AbortController().signal,
      },
    )
    expect(wiredGroupSpoof[0]?.result.ok).toBe(false)
    expect(wiredGroupSpoof[0]?.result.errorCode).toBe(ToolErrorCode.GUARD_DENIED)
    expect(wiredGroupSpoof[1]?.result.ok).toBe(false)
    expect(wiredGroupSpoof[1]?.result.errorCode).toBe(ToolErrorCode.GUARD_DENIED)

    const wiredDmRecall = await agent.pipeline.executeBatch(
      [
        {
          toolCallId: 'call-dm-ok',
          toolName: MEMORY_RECALL_TOOL_NAME,
          rawInput: { query: 'my private note', scene: MemoryScene.DIRECT },
        },
      ],
      {
        sessionId: 'sess-wired-dm',
        turnId: 'turn-wired-dm',
        stepId: 'step-wired-dm',
        principal: MEMBER_PRINCIPAL,
        signal: new AbortController().signal,
      },
    )
    expect(wiredDmRecall[0]?.result.ok).toBe(true)

    await pluginFiber.dispose()
    expect(agent.listTools()).toHaveLength(0)

    // Config toggles can disable memory & spill tools cleanly
    const disabledFiber = await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createToolsCorePlugin(),
      {
        memory: { isEnabled: false },
        spillRead: { isEnabled: false },
      },
    )
    const remainingNames = agent.listTools().map((tool) => tool.name)
    expect(remainingNames).not.toContain(MEMORY_RECALL_TOOL_NAME)
    expect(remainingNames).not.toContain(MEMORY_SAVE_TOOL_NAME)
    expect(remainingNames).not.toContain(SPILL_READ_TOOL_NAME)
    await disabledFiber.dispose()
  })
})
