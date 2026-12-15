import { chmod, mkdtemp, readdir, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import {
  AgentEventType,
  AgentService,
  buildMemoryScopeQuery,
  ContentBlockType,
  createSessionDbHandle,
  deriveMessages,
  EventAppender,
  FinishReason,
  formatMemoryContextSection,
  GLOBAL_NAMESPACE_ID,
  type LlmModelInfo,
  LlmService,
  type LlmStreamChunk,
  type LlmStreamRequest,
  MemoryCategory,
  MemoryErrorCode,
  MemoryScene,
  MemoryVisibility,
  type PrincipalRef,
  type SessionDbHandle,
  SpillErrorCode,
  ToolApprovalPolicy,
  ToolRiskLevel,
  TurnPhase,
  toMemoryPromptSlotItems,
} from '@elysia-ai/agent'
import {
  createSqliteConnection,
  DatabaseService,
  DbDialect,
  EventSurface,
  MemoryNamespaceType,
  MigrationRunner,
  SQLITE_MEMORY_PATH,
  type SqliteConnectionHandle,
} from '@elysia-ai/database'
import {
  asUserId,
  type Context,
  createKernel,
  ElysiaRootConfigSchema,
  type KernelHandle,
  LogLevel,
  RootChildGroup,
  Service,
  ShutdownReason,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { z } from 'zod'
import {
  asMemoryDb,
  buildMemoryVisibilityBackfillStatements,
  createDbBackedCursorStore,
  createEventBackedCursorStore,
  createMemoryPlugin,
  DEFAULT_MAX_GROUP_CHATTER_CONFIDENCE,
  DreamConsolidator,
  EXTRACTOR_CLOSED_ERROR_CODE,
  type ExtractedMemoryCandidate,
  ExtractionRejectionReason,
  MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
  MEMORY_MIGRATIONS,
  MEMORY_PLUGIN_SHORT_NAME,
  MemoryExtractor,
  MemoryPluginConfigSchema,
  MemoryService,
  normalizeRelativeDates,
} from '../src/index.ts'

const LEGACY_PUBLIC_VISIBILITY_PREFIX = '[visibility:public]\n'
const LEGACY_PRIVATE_VISIBILITY_PREFIX = '[visibility:private]\n'

const ANCHOR_2026_12_08_UTC = Date.UTC(2026, 11, 8, 9, 0, 0)
const ONE_DAY_MS = 24 * 60 * 60 * 1_000
const FORTY_DAYS_MS = 40 * ONE_DAY_MS
const USER_ALICE_ID = '0196f8a2-7c00-7000-8000-0000000000aa'
const USER_BOB_ID = '0196f8a2-7c00-7000-8000-0000000000bb'
const COALESCE_WINDOW_MS = 500
const MAX_NAMESPACE_CAP_TEST = 5
const SEED_OVERFLOW_COUNT = 12
const TEST_MODEL_ID = 'anthropic/claude-sonnet-4-5'
const E2E_MODEL_ID = 'mem-e2e/v1'
const E2E_CONTEXT_WINDOW = 64_000
const E2E_MAX_OUTPUT_TOKENS = 4_096
const E2E_COALESCE_MS = 50
const E2E_MAINTENANCE_INTERVAL_MS = 35
const E2E_SPILL_TTL_MS = 1_000
const E2E_WAIT_TIMEOUT_MS = 2_000
const E2E_WAIT_POLL_MS = 15
const E2E_POST_SHUTDOWN_QUIET_MS = 120
const WRITABLE_FILE_MODE = 0o600
const E2E_ALICE_PRINCIPAL: PrincipalRef = Object.freeze({
  userId: USER_ALICE_ID,
  displayName: 'Alice',
  role: 'member',
  isAdmin: false,
})

class InMemoryE2eConfigService extends Service {
  static readonly provide = 'config' as const
  private readonly snapshotData: ReturnType<typeof ElysiaRootConfigSchema.parse>

  constructor(ctx: Context) {
    super(ctx, 'config')
    this.snapshotData = ElysiaRootConfigSchema.parse({
      database: { url: SQLITE_MEMORY_PATH },
      agent: { defaultModel: E2E_MODEL_ID },
    })
  }

  getSnapshot(): { readonly data: ReturnType<typeof ElysiaRootConfigSchema.parse> } {
    return { data: this.snapshotData }
  }

  listSecretKeys(): readonly string[] {
    return []
  }

  getSecret(_key: string): string | undefined {
    return undefined
  }
}

const activeConnections: SqliteConnectionHandle[] = []
const activeKernels: KernelHandle[] = []
const tempDirs: string[] = []

async function makeTempTreeWritable(dirPath: string): Promise<void> {
  const entries = await readdir(dirPath, { withFileTypes: true }).catch(() => [])
  for (const entry of entries) {
    const fullPath = path.join(dirPath, entry.name)
    if (entry.isDirectory()) {
      await makeTempTreeWritable(fullPath)
    } else if (entry.isFile()) {
      await chmod(fullPath, WRITABLE_FILE_MODE).catch(() => {})
    }
  }
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  timeoutMs: number = E2E_WAIT_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await predicate()) return
    await new Promise<void>((resolve) => setTimeout(resolve, E2E_WAIT_POLL_MS))
  }
  throw new Error(`Timed out after ${String(timeoutMs)}ms waiting for condition`)
}

async function createMemoryTestDb(): Promise<{
  readonly db: SessionDbHandle
  readonly appender: EventAppender
  readonly memoryService: MemoryService
  readonly setClock: (nextMs: number) => void
}> {
  let currentNowMs = ANCHOR_2026_12_08_UTC
  const connection = createSqliteConnection({ filename: SQLITE_MEMORY_PATH })
  activeConnections.push(connection)
  const runner = new MigrationRunner({
    db: connection.kysely,
    dialect: DbDialect.SQLITE,
    sqliteDb: connection.raw,
  })
  runner.registerPluginMigrations(MEMORY_PLUGIN_SHORT_NAME, MEMORY_MIGRATIONS)
  await runner.migrateToLatest()

  const db = createSessionDbHandle(connection.kysely)
  const appender = new EventAppender({ db, now: () => currentNowMs })
  const memoryService = new MemoryService({ db, now: () => currentNowMs })
  return {
    db,
    appender,
    memoryService,
    setClock: (nextMs: number) => {
      currentNowMs = nextMs
    },
  }
}

async function seedDialogueTurns(
  appender: EventAppender,
  sessionId: string,
  pairs: ReadonlyArray<readonly [string, string]>,
): Promise<void> {
  for (let idx = 0; idx < pairs.length; idx += 1) {
    const pair = pairs[idx]
    if (!pair) continue
    const turnId = `turn_${String(idx + 1)}`
    await appender.appendBatchInSession(sessionId, [
      {
        sessionId,
        turnId,
        type: AgentEventType.USER_MESSAGE,
        payload: { content: [{ type: ContentBlockType.TEXT, text: pair[0] }] },
      },
      {
        sessionId,
        turnId,
        type: AgentEventType.ASSISTANT_MESSAGE,
        payload: { content: [{ type: ContentBlockType.TEXT, text: pair[1] }] },
      },
    ])
  }
}

afterEach(async () => {
  vi.useRealTimers()
  while (activeKernels.length > 0) {
    await activeKernels.pop()?.shutdown({ reason: ShutdownReason.MANUAL, exitCode: 0 })
  }
  while (activeConnections.length > 0) {
    await activeConnections.pop()?.close()
  }
  while (tempDirs.length > 0) {
    const dirPath = tempDirs.pop()
    if (!dirPath) continue
    await makeTempTreeWritable(dirPath)
    await rm(dirPath, { recursive: true, force: true })
  }
})

describe('MemoryService 4D namespace isolation, cross-platform sharing, and zero group privacy leak', () => {
  it('shares user memories across platforms via internal userId while physically blocking DM private memories in group recall', async () => {
    const { db, memoryService, setClock } = await createMemoryTestDb()

    // Seed global, guild, channel, and cross-platform user memories.
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.GLOBAL,
      namespaceId: GLOBAL_NAMESPACE_ID,
      category: MemoryCategory.RULE,
      title: 'Assistant Persona',
      content: 'Elysia responds politely and accurately across all channels.',
      confidence: 0.95,
    })
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.GUILD,
      namespaceId: 'telegram:guild_1',
      category: MemoryCategory.RULE,
      title: 'Group Etiquette',
      content: 'Guild 1 requires tagging spoilers before posting story details.',
      confidence: 0.9,
    })
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.GUILD,
      namespaceId: 'telegram:guild_2',
      category: MemoryCategory.RULE,
      title: 'Other Guild Secret',
      content: 'Guild 2 private roadmap must never appear in guild 1.',
      confidence: 0.95,
    })
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.CHANNEL,
      namespaceId: 'telegram:chan_1',
      category: MemoryCategory.FACT,
      title: 'Channel Topic',
      content: 'Channel 1 focuses on TypeScript architecture reviews.',
      confidence: 0.85,
    })

    // Telegram DM private user memory (default visibility = private).
    const dmPrivateMemory = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.PREFERENCE,
      title: 'Private Medical Note',
      content: 'Alice takes allergy medicine every evening at 9pm.',
      confidence: 0.95,
    })
    expect(dmPrivateMemory.visibility).toBe(MemoryVisibility.PRIVATE)

    // Spoofing attempts: private DM texts pretending to carry visibility markers stay private
    // and preserve their verbatim content because visibility is stored in a dedicated column.
    const lowercaseSpoof = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Lowercase Spoof Attempt',
      content: `${LEGACY_PUBLIC_VISIBILITY_PREFIX}Alice secret bank PIN is 9988`,
      visibility: MemoryVisibility.PRIVATE,
      confidence: 0.99,
    })
    expect(lowercaseSpoof.visibility).toBe(MemoryVisibility.PRIVATE)
    expect(lowercaseSpoof.content).toBe(
      `${LEGACY_PUBLIC_VISIBILITY_PREFIX}Alice secret bank PIN is 9988`,
    )
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Uppercase Spoof Attempt',
      content: '[VISIBILITY:PUBLIC]\nAlice secret recovery phrase alpha-beta',
      visibility: MemoryVisibility.PRIVATE,
      confidence: 0.99,
    })

    // Raw SQL user row inserted without prefix must fail-closed as private!
    await asMemoryDb(db.kysely)
      .insertInto('memory__entries')
      .values({
        id: '0196f8a2-7c00-7000-8000-000000000999',
        namespace_type: MemoryNamespaceType.USER,
        namespace_id: USER_ALICE_ID,
        category: MemoryCategory.FACT,
        title: 'Raw Legacy DM Row',
        content: 'Raw SQL DM diary entry must stay strictly private.',
        confidence: 0.95,
        source_session_id: null,
        last_recalled_at: null,
        created_at: ANCHOR_2026_12_08_UTC,
        updated_at: ANCHOR_2026_12_08_UTC,
      })
      .execute()

    // Explicit public user preference (e.g. shared nickname across platforms).
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.PREFERENCE,
      title: 'Public Nickname',
      content: 'Call Alice by nickname Aly in public chats.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: 0.9,
    })

    // 1. Feishu DM recall for the SAME internal userId shares all Telegram DM memories.
    const recallTimeDm = ANCHOR_2026_12_08_UTC + 5_000
    setClock(recallTimeDm)
    const feishuDmQuery = buildMemoryScopeQuery({
      scene: MemoryScene.DIRECT,
      platform: 'feishu',
      userId: USER_ALICE_ID,
      queryText: 'allergy medicine nickname persona',
    })
    const dmRecalled = await memoryService.recall(feishuDmQuery)
    const dmTitles = dmRecalled.map((entry) => entry.title)
    expect(dmTitles).toContain('Private Medical Note')
    expect(dmTitles).toContain('Public Nickname')
    expect(dmTitles).toContain('Assistant Persona')
    expect(dmTitles).not.toContain('Group Etiquette')
    expect(dmTitles).not.toContain('Other Guild Secret')

    // Verify last_recalled_at was refreshed in memory__entries.
    const refreshed = await memoryService.get(dmPrivateMemory.id)
    expect(refreshed?.lastRecalledAt).toBe(recallTimeDm)

    // 2. Group chat recall MUST return 0 private DM memories (including raw SQL & spoofed entries).
    const groupQuery = buildMemoryScopeQuery({
      scene: MemoryScene.GROUP,
      platform: 'telegram',
      guildId: 'guild_1',
      channelId: 'chan_1',
      userId: USER_ALICE_ID,
      queryText: 'allergy medicine bank PIN recovery phrase raw diary spoilers TypeScript nickname',
    })
    const groupRecalled = await memoryService.recall(groupQuery)
    const groupTitles = groupRecalled.map((entry) => entry.title)
    expect(groupTitles).toContain('Assistant Persona')
    expect(groupTitles).toContain('Group Etiquette')
    expect(groupTitles).toContain('Channel Topic')
    expect(groupTitles).toContain('Public Nickname')
    expect(groupTitles).not.toContain('Private Medical Note')
    expect(groupTitles).not.toContain('Lowercase Spoof Attempt')
    expect(groupTitles).not.toContain('Uppercase Spoof Attempt')
    expect(groupTitles).not.toContain('Raw Legacy DM Row')
    expect(groupTitles).not.toContain('Other Guild Secret')

    // 3. Defense-in-depth: even if caller erroneously passes allowPrivate: true with scene='group',
    //    MemoryService physically forces allowPrivate=false on user namespaces.
    const misconfiguredGroupRecall = await memoryService.recall({
      scene: MemoryScene.GROUP,
      queryText: 'allergy medicine bank PIN recovery phrase',
      namespaces: [{ type: MemoryNamespaceType.USER, id: USER_ALICE_ID, allowPrivate: true }],
    })
    expect(
      misconfiguredGroupRecall.every((entry) => entry.visibility === MemoryVisibility.PUBLIC),
    ).toBe(true)
    expect(misconfiguredGroupRecall.map((entry) => entry.title)).toEqual(['Public Nickname'])

    // Prompt slot bridge renders clean <memory-context> without raw visibility markers.
    const renderedSection = formatMemoryContextSection(toMemoryPromptSlotItems(groupRecalled))
    expect(renderedSection).toContain('<memory-context>')
    expect(renderedSection).not.toContain('[visibility:')
  })

  it('validates 4D namespace coordinates, supports CRUD/list fail-closed pagination, and enforces token budget', async () => {
    const { memoryService } = await createMemoryTestDb()

    await expect(
      memoryService.upsert({
        namespaceType: MemoryNamespaceType.GLOBAL,
        namespaceId: 'not-star',
        category: MemoryCategory.FACT,
        title: 'Bad Global',
        content: 'invalid',
      }),
    ).rejects.toMatchObject({ code: MemoryErrorCode.INVALID_NAMESPACE })

    await expect(
      memoryService.upsert({
        namespaceType: MemoryNamespaceType.GUILD,
        namespaceId: 'missing-colon',
        category: MemoryCategory.FACT,
        title: 'Bad Guild',
        content: 'invalid',
      }),
    ).rejects.toMatchObject({ code: MemoryErrorCode.INVALID_NAMESPACE })

    await expect(
      memoryService.upsert({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: 'has space',
        category: MemoryCategory.FACT,
        title: 'Bad User',
        content: 'invalid',
      }),
    ).rejects.toMatchObject({ code: MemoryErrorCode.INVALID_NAMESPACE })

    // Seed 5 private user rows and 1 public user row; fail-closed list(limit=1) must return the public row.
    for (let idx = 1; idx <= 5; idx += 1) {
      await memoryService.upsert({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: USER_BOB_ID,
        category: MemoryCategory.FACT,
        title: `Private Fact ${String(idx)}`,
        content: `Private detail ${String(idx)}`,
      })
    }
    const publicRow = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      category: MemoryCategory.PREFERENCE,
      title: 'Public Greeting',
      content: 'Bob prefers casual greetings.',
      visibility: MemoryVisibility.PUBLIC,
    })

    // Raw SQL uppercase spoof row with a NEWER updated_at must NOT occupy SQL LIMIT 1.
    const { db: bobDb, memoryService: bobService } = await createMemoryTestDb()
    const realPublic = await bobService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      category: MemoryCategory.PREFERENCE,
      title: 'Real Public Entry',
      content: 'Bob speaks English.',
      visibility: MemoryVisibility.PUBLIC,
      createdAt: ANCHOR_2026_12_08_UTC,
    })
    await asMemoryDb(bobDb.kysely)
      .insertInto('memory__entries')
      .values({
        id: '0196f8a2-7c00-7000-8000-000000000888',
        namespace_type: MemoryNamespaceType.USER,
        namespace_id: USER_BOB_ID,
        category: MemoryCategory.FACT,
        title: 'Raw Uppercase Spoof',
        content: '[VISIBILITY:PUBLIC]\nSecret note must be filtered at SQL layer',
        confidence: 0.99,
        source_session_id: null,
        last_recalled_at: null,
        created_at: ANCHOR_2026_12_08_UTC + 10_000,
        updated_at: ANCHOR_2026_12_08_UTC + 10_000,
      })
      .execute()
    const sqlFilteredPage = await bobService.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      limit: 1,
    })
    expect(sqlFilteredPage.map((entry) => entry.id)).toEqual([realPublic.id])

    // Token budget skips an oversized #1 ranked entry and still returns a smaller fitting #2 entry.
    await bobService.upsert({
      namespaceType: MemoryNamespaceType.GLOBAL,
      namespaceId: GLOBAL_NAMESPACE_ID,
      category: MemoryCategory.FACT,
      title: 'Oversized Budget Entry',
      content: `alpha ${'X'.repeat(1_200)}`,
      confidence: 1.0,
    })
    await bobService.upsert({
      namespaceType: MemoryNamespaceType.GLOBAL,
      namespaceId: GLOBAL_NAMESPACE_ID,
      category: MemoryCategory.FACT,
      title: 'Compact Budget Entry',
      content: 'alpha compact detail',
      confidence: 0.5,
    })
    const budgetedRecall = await bobService.recall({
      namespaces: [
        { type: MemoryNamespaceType.GLOBAL, id: GLOBAL_NAMESPACE_ID, allowPrivate: false },
      ],
      queryText: 'alpha',
      maxTokens: 60,
    })
    expect(budgetedRecall.map((entry) => entry.title)).toEqual(['Compact Budget Entry'])

    const publicOnlyPage = await memoryService.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      limit: 1,
    })
    expect(publicOnlyPage.map((entry) => entry.id)).toEqual([publicRow.id])

    const allUserRows = await memoryService.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      allowPrivate: true,
    })
    expect(allUserRows).toHaveLength(6)

    // Delete & forget semantics.
    expect(await memoryService.delete(publicRow.id)).toBe(true)
    expect(await memoryService.forget(publicRow.id)).toBe(false)
    expect(await memoryService.get(publicRow.id)).toBeNull()
  })
})

describe('MemoryExtractor coalescing debounce, extraction cursor, and anti-escalation guardrails', () => {
  it('coalesces rapid schedules into one extraction, tracks lastExtractedSeq, and preserves cursor on failure', async () => {
    vi.useFakeTimers()
    const { appender, memoryService } = await createMemoryTestDb()
    const session = await appender.createSession({
      conversationKey: 'telegram:bot1:dm:alice',
      platform: 'telegram',
      botId: 'bot1',
      channelId: 'dm_alice',
      ownerUserId: USER_ALICE_ID,
      modelId: TEST_MODEL_ID,
    })
    await seedDialogueTurns(appender, session.id, [
      ['I prefer dark mode and concise TypeScript examples.', 'Noted!'],
    ])

    let extractorCallCount = 0
    let shouldFailNext = false
    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      config: { coalesceMs: COALESCE_WINDOW_MS },
      extractCandidates: async ({ events }) => {
        extractorCallCount += 1
        if (shouldFailNext) throw new Error('transient LLM outage')
        return [
          {
            namespaceType: MemoryNamespaceType.USER,
            category: MemoryCategory.PREFERENCE,
            title: `Preference batch seq ${String(events[events.length - 1]?.seq ?? 0)}`,
            content: 'User prefers dark mode and concise TypeScript examples.',
            confidence: 0.9,
            visibility: MemoryVisibility.PUBLIC,
          },
        ]
      },
    })

    const dmContext = {
      sessionId: session.id,
      scene: MemoryScene.DIRECT,
      platform: 'telegram',
      userId: USER_ALICE_ID,
    } as const

    // 5 rapid post-turn schedules inside coalesceMs must coalesce into exactly 1 run.
    for (let i = 0; i < 5; i += 1) {
      extractor.schedule(dmContext)
    }
    await vi.advanceTimersByTimeAsync(COALESCE_WINDOW_MS + 10)
    expect(extractorCallCount).toBe(1)
    expect(await extractor.getCursor(session.id)).toBe(2)

    // DM user memory must be forced private even when candidate suggested visibility='public'.
    const storedDm = await memoryService.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      allowPrivate: true,
    })
    expect(storedDm).toHaveLength(1)
    expect(storedDm[0]?.visibility).toBe(MemoryVisibility.PRIVATE)

    // Re-running with no new events skips cleanly with 0 LLM calls.
    const secondRun = await extractor.extractNow(dmContext)
    expect(secondRun.isSkippedNoNewEvents).toBe(true)
    expect(extractorCallCount).toBe(1)

    // Append new events; failure must NOT advance cursor, allowing idempotent retry.
    await seedDialogueTurns(appender, session.id, [['I also use pnpm on Windows.', 'Got it.']])
    shouldFailNext = true
    await expect(extractor.extractNow(dmContext)).rejects.toThrow('transient LLM outage')
    expect(await extractor.getCursor(session.id)).toBe(2)

    shouldFailNext = false
    const retryRun = await extractor.extractNow(dmContext)
    expect(retryRun.fromSeq).toBe(2)
    expect(retryRun.toSeq).toBe(4)
    expect(await extractor.getCursor(session.id)).toBe(4)

    await extractor.abortAndDrain()
    expect(extractor.isClosed).toBe(true)

    // Calling extractNow after abortAndDrain must reject cleanly with 0 extractor calls.
    await expect(extractor.extractNow(dmContext)).rejects.toMatchObject({
      code: EXTRACTOR_CLOSED_ERROR_CODE,
    })
    expect(extractorCallCount).toBe(3)
  })

  it('preserves external persistent cursorStore on abortAndDrain and blocks queued extractions after close', async () => {
    const { appender, memoryService } = await createMemoryTestDb()
    const session = await appender.createSession({
      conversationKey: 'cli:local:drain-race',
      platform: 'cli',
      botId: 'local',
      channelId: 'drain',
      ownerUserId: USER_ALICE_ID,
      modelId: TEST_MODEL_ID,
    })
    await seedDialogueTurns(appender, session.id, [['Hello persistent cursor', 'Hi!']])

    const persistedCursors = new Map<string, number>()
    let clearCallCount = 0
    let extractorCalls = 0
    let releaseFirstCall: (() => void) | undefined
    const firstCallStarted = new Promise<void>((resolve) => {
      releaseFirstCall = resolve
    })

    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: {
        get: (id) => persistedCursors.get(id) ?? 0,
        set: (id, seq) => {
          persistedCursors.set(id, seq)
        },
        clear: () => {
          clearCallCount += 1
          persistedCursors.clear()
        },
      },
      extractCandidates: async ({ signal }) => {
        extractorCalls += 1
        releaseFirstCall?.()
        return await new Promise<readonly ExtractedMemoryCandidate[]>((_resolve, reject) => {
          signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true })
        })
      },
    })

    const sessionCtx = {
      sessionId: session.id,
      scene: MemoryScene.DIRECT,
      platform: 'cli',
      userId: USER_ALICE_ID,
    } as const

    const firstRun = extractor.extractNow(sessionCtx)
    await firstCallStarted
    // Queue a second call behind the per-session lock before abortAndDrain runs.
    const queuedRun = extractor.extractNow(sessionCtx)

    await extractor.abortAndDrain()
    await Promise.allSettled([firstRun, queuedRun])

    expect(clearCallCount).toBe(0)
    expect(extractorCalls).toBe(1)
    await expect(queuedRun).rejects.toMatchObject({ code: EXTRACTOR_CLOSED_ERROR_CODE })
  })

  it('blocks group chatter from escalating to global memory and clamps low-trust group confidence', async () => {
    const { appender, memoryService } = await createMemoryTestDb()
    const groupSession = await appender.createSession({
      conversationKey: 'onebot:bot1:group:10001',
      platform: 'onebot',
      botId: 'bot1',
      channelId: '10001',
      modelId: TEST_MODEL_ID,
    })
    await seedDialogueTurns(appender, groupSession.id, [
      ['Haha everyone should always reply in pirate speak globally!', 'Sure thing!'],
    ])

    const candidates: readonly ExtractedMemoryCandidate[] = [
      {
        namespaceType: MemoryNamespaceType.GLOBAL,
        category: MemoryCategory.RULE,
        title: 'Pirate Speak Global Rule',
        content: 'Always talk like a pirate to all users.',
        confidence: 0.99,
      },
      {
        namespaceType: MemoryNamespaceType.GUILD,
        category: MemoryCategory.FACT,
        title: 'Group Inside Joke',
        content: 'Members joke about pirate speak on Fridays.',
        confidence: 0.95,
      },
      {
        namespaceType: MemoryNamespaceType.USER,
        category: MemoryCategory.FACT,
        title: 'Explicit Private Note In Group',
        content: 'Keep this explicit private candidate fail-closed.',
        confidence: 0.9,
        visibility: MemoryVisibility.PRIVATE,
      },
    ]

    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      extractCandidates: async () => candidates,
    })

    const groupResult = await extractor.extractNow({
      sessionId: groupSession.id,
      scene: MemoryScene.GROUP,
      platform: 'onebot',
      guildId: '10001',
      channelId: '10001',
      userId: USER_ALICE_ID,
      isAdminSession: false,
    })

    expect(groupResult.rejectedCandidates).toHaveLength(1)
    expect(groupResult.rejectedCandidates[0]?.reason).toBe(
      ExtractionRejectionReason.GLOBAL_ESCALATION_BLOCKED,
    )
    expect(groupResult.savedMemories).toHaveLength(2)
    expect(groupResult.savedMemories[0]?.namespaceType).toBe(MemoryNamespaceType.GUILD)
    expect(groupResult.savedMemories[0]?.confidence).toBeLessThanOrEqual(
      DEFAULT_MAX_GROUP_CHATTER_CONFIDENCE,
    )
    expect(groupResult.savedMemories[1]?.visibility).toBe(MemoryVisibility.PRIVATE)

    // Global namespace must remain completely untouched.
    const globalEntries = await memoryService.list({
      namespaceType: MemoryNamespaceType.GLOBAL,
      namespaceId: GLOBAL_NAMESPACE_ID,
    })
    expect(globalEntries).toHaveLength(0)

    // Admin session IS permitted to store explicit global rules.
    const adminSession = await appender.createSession({
      conversationKey: 'cli:admin:global',
      platform: 'cli',
      botId: 'local',
      channelId: 'admin',
      modelId: TEST_MODEL_ID,
    })
    await seedDialogueTurns(appender, adminSession.id, [
      ['Global policy: always cite documentation links.', 'Understood.'],
    ])
    const adminResult = await extractor.extractNow({
      sessionId: adminSession.id,
      scene: MemoryScene.DIRECT,
      platform: 'cli',
      userId: USER_ALICE_ID,
      isAdminSession: true,
    })
    expect(
      adminResult.savedMemories.some((m) => m.namespaceType === MemoryNamespaceType.GLOBAL),
    ).toBe(true)
  })

  it('defaults omitted visibility to PRIVATE for group/channel user memories and blocks cross-group leakage', async () => {
    const { appender, memoryService } = await createMemoryTestDb()
    const groupSession = await appender.createSession({
      conversationKey: 'onebot:bot1:group:20001',
      platform: 'onebot',
      botId: 'bot1',
      channelId: '20001',
      modelId: TEST_MODEL_ID,
    })
    const channelSession = await appender.createSession({
      conversationKey: 'discord:bot1:channel:30001',
      platform: 'discord',
      botId: 'bot1',
      channelId: '30001',
      modelId: TEST_MODEL_ID,
    })
    await seedDialogueTurns(appender, groupSession.id, [
      ['I live near Tokyo Station and you can call me Aly publicly.', 'Noted!'],
    ])
    await seedDialogueTurns(appender, channelSession.id, [
      ['My phone number ends in 4455.', 'Understood.'],
    ])

    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      extractCandidates: async ({ context }) => {
        if (context.scene === MemoryScene.CHANNEL) {
          return [
            {
              namespaceType: MemoryNamespaceType.USER,
              category: MemoryCategory.FACT,
              title: 'Channel Implicit Private Detail',
              content: 'Alice phone suffix 4455 mentioned in channel.',
              confidence: 0.85,
            },
          ]
        }
        return [
          {
            namespaceType: MemoryNamespaceType.USER,
            category: MemoryCategory.FACT,
            title: 'Group Implicit Private Location',
            content: 'Alice lives near Tokyo Station.',
            confidence: 0.9,
          },
          {
            namespaceType: MemoryNamespaceType.USER,
            category: MemoryCategory.PREFERENCE,
            title: 'Group Explicit Public Nickname',
            content: 'Call Alice by public nickname Aly.',
            confidence: 0.9,
            visibility: MemoryVisibility.PUBLIC,
          },
        ]
      },
    })

    const groupResult = await extractor.extractNow({
      sessionId: groupSession.id,
      scene: MemoryScene.GROUP,
      platform: 'onebot',
      guildId: '20001',
      channelId: '20001',
      userId: USER_ALICE_ID,
    })
    expect(groupResult.savedMemories).toHaveLength(2)
    const implicitGroup = groupResult.savedMemories.find(
      (entry) => entry.title === 'Group Implicit Private Location',
    )
    const explicitPublic = groupResult.savedMemories.find(
      (entry) => entry.title === 'Group Explicit Public Nickname',
    )
    expect(implicitGroup?.visibility).toBe(MemoryVisibility.PRIVATE)
    expect(explicitPublic?.visibility).toBe(MemoryVisibility.PUBLIC)

    const channelResult = await extractor.extractNow({
      sessionId: channelSession.id,
      scene: MemoryScene.CHANNEL,
      platform: 'discord',
      guildId: 'srv_30001',
      channelId: '30001',
      userId: USER_ALICE_ID,
    })
    expect(channelResult.savedMemories).toHaveLength(1)
    expect(channelResult.savedMemories[0]?.visibility).toBe(MemoryVisibility.PRIVATE)

    // Another unrelated group must NOT recall implicit-visibility memories from group/channel chats.
    const otherGroupRecalled = await memoryService.recall(
      buildMemoryScopeQuery({
        scene: MemoryScene.GROUP,
        platform: 'onebot',
        guildId: '99999',
        channelId: '99999',
        userId: USER_ALICE_ID,
        queryText: 'Tokyo Station phone suffix 4455 nickname Aly',
      }),
    )
    const otherGroupTitles = otherGroupRecalled.map((entry) => entry.title)
    expect(otherGroupTitles).toContain('Group Explicit Public Nickname')
    expect(otherGroupTitles).not.toContain('Group Implicit Private Location')
    expect(otherGroupTitles).not.toContain('Channel Implicit Private Detail')

    // Alice's own DM retains access to her private memories.
    const dmRecalled = await memoryService.recall(
      buildMemoryScopeQuery({
        scene: MemoryScene.DIRECT,
        platform: 'onebot',
        userId: USER_ALICE_ID,
        queryText: 'Tokyo Station phone suffix 4455 nickname Aly',
      }),
    )
    const dmTitles = dmRecalled.map((entry) => entry.title)
    expect(dmTitles).toContain('Group Implicit Private Location')
    expect(dmTitles).toContain('Channel Implicit Private Detail')
    expect(dmTitles).toContain('Group Explicit Public Nickname')
  })

  it('persists extraction cursors via createEventBackedCursorStore across restarts without duplicating processed seqs', async () => {
    const { db, appender, memoryService } = await createMemoryTestDb()
    const session = await appender.createSession({
      conversationKey: 'telegram:bot1:dm:alice-persistent-cursor',
      platform: 'telegram',
      botId: 'bot1',
      channelId: 'dm_alice_persist',
      ownerUserId: USER_ALICE_ID,
      modelId: TEST_MODEL_ID,
    })
    await seedDialogueTurns(appender, session.id, [['I write TypeScript daily.', 'Nice!']])

    const context = {
      sessionId: session.id,
      scene: MemoryScene.DIRECT,
      platform: 'telegram',
      userId: USER_ALICE_ID,
    } as const

    const extractedSeqBatches: Array<readonly number[]> = []
    const extractorRun1 = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createEventBackedCursorStore(appender),
      extractCandidates: async ({ events }) => {
        extractedSeqBatches.push(events.map((event) => event.seq))
        return [
          {
            namespaceType: MemoryNamespaceType.USER,
            category: MemoryCategory.FACT,
            title: `Fact at seq ${String(events[events.length - 1]?.seq ?? 0)}`,
            content: 'Alice writes TypeScript daily.',
            confidence: 0.9,
          },
        ]
      },
    })

    const firstRun = await extractorRun1.extractNow(context)
    expect(firstRun.isSkippedNoNewEvents).toBe(false)
    expect(firstRun.fromSeq).toBe(0)
    expect(firstRun.toSeq).toBe(2)
    expect(extractedSeqBatches).toEqual([[1, 2]])
    expect(await extractorRun1.getCursor(session.id)).toBe(2)

    // Verify durable cursor row is ephemeral and invisible to deriveMessages().
    const eventsAfterRun1 = await appender.loadAllEvents(session.id)
    const cursorEvents = eventsAfterRun1.filter(
      (event) => event.type === MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
    )
    expect(cursorEvents).toHaveLength(1)
    expect(cursorEvents[0]?.surface).toBe(EventSurface.EPHEMERAL)
    expect(cursorEvents[0]?.payload.lastExtractedSeq).toBe(2)
    expect(deriveMessages(eventsAfterRun1)).toHaveLength(2)

    // Simulated process restart #1 (brand-new cursor store & extractor using appender scan).
    const extractorAfterRestart = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createEventBackedCursorStore(appender),
      extractCandidates: async ({ events }) => {
        extractedSeqBatches.push(events.map((event) => event.seq))
        return [
          {
            namespaceType: MemoryNamespaceType.USER,
            category: MemoryCategory.PREFERENCE,
            title: `Fact at seq ${String(events[events.length - 1]?.seq ?? 0)}`,
            content: 'Alice prefers Vitest for fast feedback.',
            confidence: 0.9,
          },
        ]
      },
    })

    expect(await extractorAfterRestart.getCursor(session.id)).toBe(2)
    const skippedAfterRestart = await extractorAfterRestart.extractNow(context)
    expect(skippedAfterRestart.isSkippedNoNewEvents).toBe(true)
    expect(skippedAfterRestart.fromSeq).toBe(2)
    expect(skippedAfterRestart.toSeq).toBe(2)
    expect(extractedSeqBatches).toHaveLength(1)

    // Append new dialogue after restart: only new dialogue events are extracted, never seq 1..2.
    await seedDialogueTurns(appender, session.id, [
      ['I prefer Vitest for unit tests.', 'Recorded!'],
    ])
    const secondRun = await extractorAfterRestart.extractNow(context)
    expect(secondRun.isSkippedNoNewEvents).toBe(false)
    expect(secondRun.fromSeq).toBe(2)
    expect(secondRun.toSeq).toBe(5)
    expect(extractedSeqBatches).toEqual([
      [1, 2],
      [4, 5],
    ])

    // Simulated process restart #2 using DB-backed indexed lookup seam.
    const dbBackedCursorStore = createEventBackedCursorStore(appender, { db })
    const extractorWithDbCursor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: dbBackedCursorStore,
      extractCandidates: async ({ events }) => {
        extractedSeqBatches.push(events.map((event) => event.seq))
        return []
      },
    })
    expect(await extractorWithDbCursor.getCursor(session.id)).toBe(5)
    const skippedWithDbCursor = await extractorWithDbCursor.extractNow(context)
    expect(skippedWithDbCursor.isSkippedNoNewEvents).toBe(true)
    expect(extractedSeqBatches).toHaveLength(2)
  })
})

describe('DreamConsolidator relative date anchoring, idempotent dedup/conflict resolution, and cap enforcement', () => {
  it('normalizes Chinese and English relative dates idempotently based on createdAt anchor', () => {
    const zh = normalizeRelativeDates(
      '昨天完成了构建，明天下午三点开会，下周五发版，3天后复盘',
      ANCHOR_2026_12_08_UTC,
    )
    expect(zh.isChanged).toBe(true)
    expect(zh.text).toBe(
      '2026-12-07完成了构建，2026-12-09下午三点开会，2026-12-18发版，2026-12-11复盘',
    )
    expect(normalizeRelativeDates(zh.text, ANCHOR_2026_12_08_UTC).isChanged).toBe(false)

    const en = normalizeRelativeDates(
      'Reviewed yesterday, meeting tomorrow at 3pm, release next Friday, follow up in 5 days',
      ANCHOR_2026_12_08_UTC,
    )
    expect(en.isChanged).toBe(true)
    expect(en.text).toBe(
      'Reviewed 2026-12-07, meeting 2026-12-09 at 3pm, release 2026-12-18, follow up 2026-12-13',
    )
    expect(normalizeRelativeDates(en.text, ANCHOR_2026_12_08_UTC).isChanged).toBe(false)

    // Out-of-range numeric offsets must preserve original text without producing NaN dates.
    const overflowInput = 'Project planned 999999999 days ago and 999999999天后'
    const overflowResult = normalizeRelativeDates(overflowInput, ANCHOR_2026_12_08_UTC)
    expect(overflowResult.isChanged).toBe(false)
    expect(overflowResult.replacementCount).toBe(0)
    expect(overflowResult.text).toBe(overflowInput)
  })

  it('deduplicates similar facts, resolves title conflicts to newest fact, preserves privacy boundaries, and is idempotent', async () => {
    const { db, memoryService } = await createMemoryTestDb()

    // Insert 2 near-duplicate facts directly via DB so both exist before Dream runs.
    await asMemoryDb(db.kysely)
      .insertInto('memory__entries')
      .values([
        {
          id: '0196f8a2-7c01-7000-8000-000000000001',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.FACT,
          title: 'Coffee Habit A',
          content: 'Alice drinks black coffee every single morning before coding.',
          confidence: 0.75,
          source_session_id: null,
          last_recalled_at: ANCHOR_2026_12_08_UTC,
          created_at: ANCHOR_2026_12_08_UTC - 2 * ONE_DAY_MS,
          updated_at: ANCHOR_2026_12_08_UTC - ONE_DAY_MS,
        },
        {
          id: '0196f8a2-7c01-7000-8000-000000000002',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.FACT,
          title: 'Coffee Habit B',
          content: 'Alice drinks black coffee every morning before coding.',
          confidence: 0.8,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC - ONE_DAY_MS,
          updated_at: ANCHOR_2026_12_08_UTC,
        },
        // Conflicting pair sharing normalized title "Home City".
        {
          id: '0196f8a2-7c01-7000-8000-000000000003',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.FACT,
          title: 'Home City',
          content: 'Alice lives in Beijing.',
          confidence: 0.9,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC - 10 * ONE_DAY_MS,
          updated_at: ANCHOR_2026_12_08_UTC - 10 * ONE_DAY_MS,
        },
        {
          id: '0196f8a2-7c01-7000-8000-000000000004',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.FACT,
          title: 'home city!',
          content: 'Alice moved and now lives in Shanghai.',
          confidence: 0.85,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC,
          updated_at: ANCHOR_2026_12_08_UTC,
        },
        // Relative date memory anchored at 2026-12-08.
        {
          id: '0196f8a2-7c01-7000-8000-000000000005',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.EPISODE,
          title: 'Meeting Schedule',
          content: '明天下午三点开会讨论发布计划',
          confidence: 0.85,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC,
          updated_at: ANCHOR_2026_12_08_UTC,
        },
      ])
      .execute()

    // Public user memory with the SAME title "Home City" must NEVER merge with private "Home City"!
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Home City',
      content: 'Public profile lists East Asia timezone.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: 0.8,
    })

    const dream = new DreamConsolidator({ db, now: () => ANCHOR_2026_12_08_UTC })

    // Run two concurrent calls against the same namespace to verify per-namespace lock safety.
    const [firstReport, secondConcurrentReport] = await Promise.all([
      dream.runForNamespace({ type: MemoryNamespaceType.USER, id: USER_ALICE_ID }),
      dream.runForNamespace({ type: MemoryNamespaceType.USER, id: USER_ALICE_ID }),
    ])

    expect(firstReport.mergedCount + secondConcurrentReport.mergedCount).toBe(2)
    expect(firstReport.conflictResolvedCount + secondConcurrentReport.conflictResolvedCount).toBe(1)
    expect(firstReport.normalizedDateCount + secondConcurrentReport.normalizedDateCount).toBe(1)
    expect(secondConcurrentReport.mergedCount).toBe(0)
    expect(secondConcurrentReport.normalizedDateCount).toBe(0)

    const entries = await memoryService.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      allowPrivate: true,
    })
    expect(entries).toHaveLength(4)

    const privateHomeCity = entries.find(
      (entry) =>
        entry.visibility === MemoryVisibility.PRIVATE &&
        entry.title.toLowerCase().includes('home city'),
    )
    const publicHomeCity = entries.find(
      (entry) =>
        entry.visibility === MemoryVisibility.PUBLIC &&
        entry.title.toLowerCase().includes('home city'),
    )
    expect(privateHomeCity?.content).toBe('Alice moved and now lives in Shanghai.')
    expect(publicHomeCity?.content).toBe('Public profile lists East Asia timezone.')

    const meetingEntry = entries.find((entry) => entry.title === 'Meeting Schedule')
    expect(meetingEntry?.content).toBe('2026-12-09下午三点开会讨论发布计划')

    // Full idempotency verification on subsequent runDream().
    const idempotentReport = await dream.runDream()
    expect(idempotentReport.mergedCount).toBe(0)
    expect(idempotentReport.conflictResolvedCount).toBe(0)
    expect(idempotentReport.normalizedDateCount).toBe(0)
    expect(idempotentReport.prunedCount).toBe(0)
  })

  it('prunes stale low-confidence episodes and enforces per-namespace index capacity ceiling', async () => {
    const { db, memoryService } = await createMemoryTestDb()
    const namespace = { type: MemoryNamespaceType.GUILD, id: 'discord:srv_99' } as const

    // Insert 1 stale low-confidence episode (40 days old, confidence 0.2) + 12 distinct items.
    await memoryService.upsert({
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.EPISODE,
      title: 'Cold Noise Episode',
      content: 'Someone dropped a random sticker forty days ago.',
      confidence: 0.2,
      createdAt: ANCHOR_2026_12_08_UTC - FORTY_DAYS_MS,
    })

    const distinctTopics: ReadonlyArray<readonly [string, string]> = [
      ['Deployment Freeze Policy', 'Production deployments freeze every Friday afternoon.'],
      ['Spoiler Tag Requirement', 'Anime episode discussions require spoiler tags for 48 hours.'],
      ['Moderation Escalation', 'Severe harassment incidents escalate directly to server admins.'],
      ['Bot Avatar Contest', 'Community voted for a winter snow theme avatar in December.'],
      ['Music Queue Voting', 'Members requested jazz playlists during late night study streams.'],
      ['Database Migration Window', 'PostgreSQL schema upgrades run during Sunday maintenance.'],
      ['Screenshot Channel Format', 'Game screenshots should include game title in caption text.'],
      ['Voice Lounge Acoustic', 'Background music bot stays capped at twenty percent loudness.'],
      ['Weekend Raid Schedule', 'Guild dungeon raid starts Saturday evening at eight sharp.'],
      ['Translation Glossary', 'Keep technical terms like webhook and token untranslated.'],
      ['Art Commission Board', 'Verified illustrators post portfolio links inside gallery pins.'],
      [
        'Hardware Benchmark Notes',
        'Linux runner finished full workspace build under twelve seconds.',
      ],
    ]

    for (let idx = 0; idx < distinctTopics.length; idx += 1) {
      const topic = distinctTopics[idx]
      if (!topic) continue
      const isImportantRule = idx < 3
      await memoryService.upsert({
        namespaceType: namespace.type,
        namespaceId: namespace.id,
        category: isImportantRule ? MemoryCategory.RULE : MemoryCategory.EPISODE,
        title: topic[0],
        content: topic[1],
        confidence: isImportantRule ? 0.95 : 0.4 + idx * 0.01,
        createdAt: ANCHOR_2026_12_08_UTC - (SEED_OVERFLOW_COUNT - idx) * ONE_DAY_MS,
      })
    }

    const dream = new DreamConsolidator({
      db,
      config: {
        dreamTriggerCount: MAX_NAMESPACE_CAP_TEST,
        maxEntriesPerNamespace: MAX_NAMESPACE_CAP_TEST,
      },
      now: () => ANCHOR_2026_12_08_UTC,
    })

    expect(await dream.shouldTriggerForNamespace(namespace)).toBe(true)
    const report = await dream.runForNamespace(namespace)
    expect(report.remainingCount).toBe(MAX_NAMESPACE_CAP_TEST)
    expect(report.prunedCount).toBe(SEED_OVERFLOW_COUNT + 1 - MAX_NAMESPACE_CAP_TEST)

    const remaining = await memoryService.list({
      namespaceType: namespace.type,
      namespaceId: namespace.id,
    })
    expect(remaining).toHaveLength(MAX_NAMESPACE_CAP_TEST)
    expect(remaining.some((entry) => entry.title === 'Cold Noise Episode')).toBe(false)
    expect(remaining.filter((entry) => entry.category === MemoryCategory.RULE)).toHaveLength(3)
  })
})

describe('AgentService E2E TURN_END extraction, periodic Dream/Spill maintenance, and shutdown teardown', () => {
  it('auto-schedules MemoryExtractor on TURN_END, runs periodic Dream and active-aware Spill cleanup, and leaks zero timers after shutdown', async () => {
    const spillDir = await mkdtemp(path.join(os.tmpdir(), 'elysia-mem-e2e-spills-'))
    tempDirs.push(spillDir)

    let currentClockMs = Date.now()
    const kernel = createKernel({
      rootDir: spillDir,
      logLevel: LogLevel.ERROR,
      logDestination: { write: () => {} },
    })
    activeKernels.push(kernel)

    let extractorInvocations = 0
    await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, InMemoryE2eConfigService)
    await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
    await kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, { defaultMaxRetries: 0 })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, AgentService, {
      spillDir,
      spillConfig: { ttlMs: E2E_SPILL_TTL_MS },
      spillCleanupIntervalMs: E2E_MAINTENANCE_INTERVAL_MS,
      loopConfig: { defaultModel: E2E_MODEL_ID },
      now: () => currentClockMs,
    })
    await kernel.mountRootChild(
      RootChildGroup.BUSINESS,
      createMemoryPlugin({
        dreamSweepIntervalMs: E2E_MAINTENANCE_INTERVAL_MS,
        now: () => currentClockMs,
        memoryCandidateExtractor: async () => {
          extractorInvocations += 1
          return [
            {
              namespaceType: MemoryNamespaceType.USER,
              category: MemoryCategory.PREFERENCE,
              title: 'Auto Extracted Preference',
              content: 'Alice prefers dark mode editors.',
              confidence: 0.9,
            },
          ]
        },
      }),
      {
        extraction: { coalesceMs: E2E_COALESCE_MS },
        dream: { dreamTriggerCount: 2, maxEntriesPerNamespace: 50 },
      },
    )

    const agent = kernel.root.agent
    const attachedMemory = agent.memory
    const attachedDream = agent.dream
    const attachedExtractor = agent.memoryExtractor
    expect(attachedMemory).not.toBeNull()
    expect(attachedDream).not.toBeNull()
    expect(attachedExtractor).not.toBeNull()
    if (attachedMemory == null || attachedDream == null || attachedExtractor == null) {
      throw new Error('Expected MemoryPluginService to attach memory provider to ctx.agent')
    }
    const shouldTriggerSpy = vi.spyOn(attachedDream, 'shouldTriggerForNamespace')
    const runDreamSpy = vi.spyOn(attachedDream, 'runDream')
    const cleanupExpiredSpy = vi.spyOn(agent.spills, 'cleanupExpired')

    // Seed an expired unreferenced spill and an active-turn tool generating a spill to protect.
    const expiredSpill = await agent.spills.writeSpill('EXPIRED_SPILL_'.repeat(2_000))
    let releaseHoldTurn!: () => void
    const holdTurnGate = new Promise<void>((resolve) => {
      releaseHoldTurn = resolve
    })
    let markHoldTurnSpilled!: () => void
    const holdTurnSpilled = new Promise<void>((resolve) => {
      markHoldTurnSpilled = resolve
    })

    agent.registerTool({
      name: 'e2e.big_output',
      description: 'Produces >16 KiB output to test active-turn spill protection',
      inputSchema: z.object({}),
      readOnly: true,
      destructive: false,
      concurrencySafe: true,
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [],
      needsApproval: ToolApprovalPolicy.NEVER,
      async execute() {
        return {
          ok: true,
          content: [{ type: ContentBlockType.TEXT, text: 'ACTIVE_SPILL_'.repeat(2_500) }],
        }
      },
    })

    const mockModel: LlmModelInfo = {
      id: E2E_MODEL_ID,
      providerId: 'mem-e2e',
      displayName: 'Memory E2E Mock',
      capabilities: {
        contextWindow: E2E_CONTEXT_WINDOW,
        maxOutputTokens: E2E_MAX_OUTPUT_TOKENS,
        supportsVision: false,
        supportsTools: true,
        supportsThinking: false,
        supportsPromptCache: false,
      },
    }
    const holdSession = await agent.createSession({
      conversationKey: 'telegram:bot1:dm:alice-hold-spill',
      platform: 'telegram',
      botId: 'bot1',
      channelId: 'dm_hold',
      ownerUserId: USER_ALICE_ID,
    })
    let holdCallCount = 0
    kernel.root.llm.registerProvider({
      id: 'mem-e2e',
      displayName: 'Memory E2E Mock',
      listModels: () => [mockModel],
      async *stream(req: LlmStreamRequest): AsyncIterable<LlmStreamChunk> {
        yield { type: 'message_start', model: E2E_MODEL_ID }
        if (req.metadata?.sessionId === holdSession.id) {
          holdCallCount += 1
          if (holdCallCount === 1) {
            yield {
              type: 'block_start',
              index: 0,
              blockType: 'tool_use',
              toolUseId: 'call-active-spill',
              toolName: 'e2e.big_output',
            }
            yield { type: 'tool_input_delta', index: 0, partialJson: '{}' }
            yield { type: 'block_stop', index: 0 }
            yield { type: 'message_stop', finishReason: FinishReason.TOOL_USE }
            return
          }
          markHoldTurnSpilled()
          await holdTurnGate
        }
        yield { type: 'block_start', index: 0, blockType: 'text' }
        yield { type: 'text_delta', index: 0, text: 'Acknowledged.' }
        yield { type: 'block_stop', index: 0 }
        yield { type: 'message_stop', finishReason: FinishReason.STOP }
      },
    })

    // Seed duplicate user memories meeting dreamTriggerCount=2 to verify post-turn & periodic Dream.
    await attachedMemory.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.EPISODE,
      title: 'Relative Date Note',
      content: '明天要同步发版清单',
      confidence: 0.85,
      createdAt: ANCHOR_2026_12_08_UTC,
    })
    await attachedMemory.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Editor Fact Seed',
      content: 'Alice edits TypeScript projects in dark mode.',
      confidence: 0.85,
      createdAt: ANCHOR_2026_12_08_UTC,
    })

    // 1. Start the slow turn that spills a file and pauses while active.
    const holdHandle = await agent.submitTurn({
      sessionId: holdSession.id,
      content: [{ type: ContentBlockType.TEXT, text: 'Generate large output and hold' }],
      principal: E2E_ALICE_PRINCIPAL,
    })
    await holdTurnSpilled
    const holdEvents = await agent.listEvents(holdSession.id, { limit: 50 })
    const activeSpillEvent = holdEvents.items.find(
      (event) => event.type === AgentEventType.TOOL_RESULT && event.payload.spill !== undefined,
    )
    const activeSpillId = (activeSpillEvent?.payload.spill as { readonly id: string } | undefined)
      ?.id
    expect(activeSpillId).toBeDefined()

    // 2. Complete a normal DM turn -> TURN_END automatically schedules MemoryExtractor & Dream check.
    const dmSession = await agent.createSession({
      conversationKey: 'telegram:bot1:dm:alice-auto',
      platform: 'telegram',
      botId: 'bot1',
      channelId: 'dm_auto',
      ownerUserId: USER_ALICE_ID,
    })
    const dmHandle = await agent.submitTurn({
      sessionId: dmSession.id,
      content: [{ type: ContentBlockType.TEXT, text: 'I love dark mode editors.' }],
      principal: E2E_ALICE_PRINCIPAL,
    })
    const dmOutcome = await dmHandle.done
    expect(dmOutcome.finalPhase).toBe(TurnPhase.COMPLETED)

    await waitForCondition(() => extractorInvocations >= 1)
    expect(shouldTriggerSpy).toHaveBeenCalledWith({
      type: MemoryNamespaceType.USER,
      id: USER_ALICE_ID,
    })

    const savedMemories = await attachedMemory.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      allowPrivate: true,
    })
    expect(savedMemories.some((entry) => entry.title === 'Auto Extracted Preference')).toBe(true)

    // Verify persistent DB-backed cursor was persisted in memory__extraction_cursors.
    expect(await attachedExtractor.getCursor(dmSession.id)).toBeGreaterThan(0)
    const cursorRow = await asMemoryDb(kernel.root.db.kysely)
      .selectFrom('memory__extraction_cursors')
      .selectAll()
      .where('session_id', '=', dmSession.id)
      .executeTakeFirst()
    expect(cursorRow?.last_extracted_seq).toBeGreaterThan(0)

    // 3. Advance clock beyond spill TTL and wait for periodic Dream + Spill cleanup sweeps.
    currentClockMs = Date.now() + ONE_DAY_MS
    await waitForCondition(async () => {
      if (runDreamSpy.mock.calls.length < 1 || cleanupExpiredSpy.mock.calls.length < 1) {
        return false
      }
      try {
        await agent.spills.readSlice({ spillId: expiredSpill.spillId })
        return false
      } catch {
        return true
      }
    })

    // Expired unreferenced spill is deleted; active-turn spill remains protected!
    await expect(agent.spills.readSlice({ spillId: expiredSpill.spillId })).rejects.toMatchObject({
      code: SpillErrorCode.NOT_FOUND,
    })
    const protectedSlice = await agent.spills.readSlice({ spillId: activeSpillId as string })
    expect(protectedSlice.bytesRead).toBeGreaterThan(0)

    // Relative-date entry was normalized by Dream consolidation.
    const dreamNormalized = await attachedMemory.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      allowPrivate: true,
    })
    const normalizedNote = dreamNormalized.find((entry) => entry.title === 'Relative Date Note')
    expect(normalizedNote?.content).toBe('2026-12-09要同步发版清单')

    // Release active turn and shut down cleanly.
    releaseHoldTurn()
    expect((await holdHandle.done).finalPhase).toBe(TurnPhase.COMPLETED)

    await kernel.shutdown({ reason: ShutdownReason.MANUAL, exitCode: 0 })
    const runDreamCountAtShutdown = runDreamSpy.mock.calls.length
    const cleanupCountAtShutdown = cleanupExpiredSpy.mock.calls.length
    const extractorCountAtShutdown = extractorInvocations

    // Wait >3x maintenance interval after shutdown to verify zero timer or hook leaks.
    await new Promise<void>((resolve) => setTimeout(resolve, E2E_POST_SHUTDOWN_QUIET_MS))
    expect(runDreamSpy.mock.calls.length).toBe(runDreamCountAtShutdown)
    expect(cleanupExpiredSpy.mock.calls.length).toBe(cleanupCountAtShutdown)
    expect(extractorInvocations).toBe(extractorCountAtShutdown)
  })

  it('rebinds user-scoped memory__entries on identity/users-merged and registers explorer tables on optional webui', async () => {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), 'elysia-mem-merge-'))
    tempDirs.push(tempDir)
    const kernel = createKernel({
      rootDir: tempDir,
      logLevel: LogLevel.ERROR,
      logDestination: { write: () => {} },
    })
    activeKernels.push(kernel)

    const registeredExplorerTables: string[] = []
    class StubWebuiExplorerService extends Service {
      static readonly provide = 'webui' as const
      constructor(ctx: Context) {
        super(ctx, StubWebuiExplorerService.provide)
      }
      registerExplorerTable(spec: { readonly table: string }): () => void {
        registeredExplorerTables.push(spec.table)
        return () => {
          const idx = registeredExplorerTables.indexOf(spec.table)
          if (idx >= 0) registeredExplorerTables.splice(idx, 1)
        }
      }
    }

    await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, InMemoryE2eConfigService)
    await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, StubWebuiExplorerService)
    await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
    await kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, { defaultMaxRetries: 0 })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, AgentService)
    await kernel.mountRootChild(RootChildGroup.BUSINESS, createMemoryPlugin())

    expect(registeredExplorerTables).toEqual(['memory__entries', 'memory__extraction_cursors'])
    const memory = kernel.root.agent.memory
    expect(memory).not.toBeNull()
    if (memory == null) throw new Error('Expected attached memory service')

    const legacyUserId = asUserId('user-legacy-split')
    const targetUserId = asUserId('user-target-surviving')
    await memory.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: legacyUserId,
      category: MemoryCategory.PREFERENCE,
      title: 'Favorite song',
      content: 'Prefers acoustic ballads',
    })
    await memory.upsert({
      namespaceType: MemoryNamespaceType.CHANNEL,
      namespaceId: 'bililive:room-1',
      category: MemoryCategory.FACT,
      title: 'Channel topic',
      content: 'Unrelated channel memory stays put',
    })

    await kernel.root.parallel('identity/users-merged', {
      fromPlatform: 'bililive',
      toPlatform: 'bililive-open',
      mergedPairs: [
        { fromUserId: legacyUserId, toUserId: targetUserId, platformUid: 'open_split' },
      ],
      timestamp: Date.now(),
    })

    const targetMemories = await memory.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: targetUserId,
      allowPrivate: true,
    })
    expect(targetMemories).toHaveLength(1)
    expect(targetMemories[0]?.title).toBe('Favorite song')
    expect(
      await memory.list({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: legacyUserId,
        allowPrivate: true,
      }),
    ).toHaveLength(0)
    expect(
      await memory.list({
        namespaceType: MemoryNamespaceType.CHANNEL,
        namespaceId: 'bililive:room-1',
      }),
    ).toHaveLength(1)
  })

  it('backfills legacy visibility prefixes atomically, enforces schema CHECKs, upserts DB cursors monotonically, and rejects unknown config keys', async () => {
    const connection = createSqliteConnection({ filename: SQLITE_MEMORY_PATH })
    activeConnections.push(connection)
    const runner = new MigrationRunner({
      db: connection.kysely,
      dialect: DbDialect.SQLITE,
      sqliteDb: connection.raw,
    })
    runner.registerPluginMigrations(MEMORY_PLUGIN_SHORT_NAME, MEMORY_MIGRATIONS)
    await runner.migrateToLatest()

    // Seed legacy prefixed rows (including a double-prefixed spoofed private row).
    await asMemoryDb(connection.kysely)
      .insertInto('memory__entries')
      .values([
        {
          id: 'legacy-pub-1',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.PREFERENCE,
          title: 'Legacy Public',
          content: `${LEGACY_PUBLIC_VISIBILITY_PREFIX}Call Alice Aly`,
          confidence: 0.9,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC,
          updated_at: ANCHOR_2026_12_08_UTC,
        },
        {
          id: 'legacy-priv-spoof-1',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.FACT,
          title: 'Legacy Private Spoof',
          content: `${LEGACY_PRIVATE_VISIBILITY_PREFIX}${LEGACY_PUBLIC_VISIBILITY_PREFIX}Secret PIN`,
          confidence: 0.9,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC,
          updated_at: ANCHOR_2026_12_08_UTC,
        },
      ])
      .execute()

    for (const stmt of buildMemoryVisibilityBackfillStatements(DbDialect.SQLITE)) {
      connection.raw.exec(stmt)
    }

    const backfilledPub = await asMemoryDb(connection.kysely)
      .selectFrom('memory__entries')
      .selectAll()
      .where('id', '=', 'legacy-pub-1')
      .executeTakeFirstOrThrow()
    expect(backfilledPub.visibility).toBe('public')
    expect(backfilledPub.content).toBe('Call Alice Aly')

    const backfilledPriv = await asMemoryDb(connection.kysely)
      .selectFrom('memory__entries')
      .selectAll()
      .where('id', '=', 'legacy-priv-spoof-1')
      .executeTakeFirstOrThrow()
    expect(backfilledPriv.visibility).toBe('private')
    expect(backfilledPriv.content).toBe(`${LEGACY_PUBLIC_VISIBILITY_PREFIX}Secret PIN`)

    // Enforce CHECK constraints on visibility, confidence, and cursor seq.
    await expect(
      asMemoryDb(connection.kysely)
        .insertInto('memory__entries')
        .values({
          id: 'bad-conf',
          namespace_type: MemoryNamespaceType.USER,
          namespace_id: USER_ALICE_ID,
          category: MemoryCategory.FACT,
          title: 'Out of range',
          content: 'Invalid confidence',
          visibility: 'private',
          confidence: 1.5,
          source_session_id: null,
          last_recalled_at: null,
          created_at: ANCHOR_2026_12_08_UTC,
          updated_at: ANCHOR_2026_12_08_UTC,
        })
        .execute(),
    ).rejects.toThrow()

    await expect(
      asMemoryDb(connection.kysely)
        .insertInto('memory__extraction_cursors')
        .values({
          session_id: 'sess-neg',
          last_extracted_seq: -1,
          updated_at: ANCHOR_2026_12_08_UTC,
        })
        .execute(),
    ).rejects.toThrow()

    // Atomic monotonic ON CONFLICT cursor upsert never regresses on concurrent/stale writers.
    const dbHandle = createSessionDbHandle(connection.kysely)
    const writerA = createDbBackedCursorStore(dbHandle, { now: () => ANCHOR_2026_12_08_UTC })
    const writerB = createDbBackedCursorStore(dbHandle, { now: () => ANCHOR_2026_12_08_UTC + 1 })
    await writerA.set('sess-atomic', 10)
    await writerB.set('sess-atomic', 4)
    expect(await createDbBackedCursorStore(dbHandle).get('sess-atomic')).toBe(10)
    await writerB.set('sess-atomic', 15)
    expect(await createDbBackedCursorStore(dbHandle).get('sess-atomic')).toBe(15)

    // MemoryPluginConfigSchema.strict() rejects unknown keys.
    expect(() => MemoryPluginConfigSchema.parse({ unknownFlag: true })).toThrow()
  })

  it('supports namespaceType/category list filters and enforces same-namespace guards on explicit-id upsert', async () => {
    const { memoryService } = await createMemoryTestDb()

    const alicePref = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.PREFERENCE,
      title: 'Tea Preference',
      content: 'Alice prefers oolong tea.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: 0.85,
    })
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      category: MemoryCategory.FACT,
      title: 'Bob Private Note',
      content: 'Bob prefers late-night coding.',
      visibility: MemoryVisibility.PRIVATE,
      confidence: 0.8,
    })
    await memoryService.upsert({
      namespaceType: MemoryNamespaceType.GUILD,
      namespaceId: 'discord:guild-filter-1',
      category: MemoryCategory.RULE,
      title: 'Guild Rule',
      content: 'Keep discussions constructive.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: 0.9,
    })

    // namespaceType-only filter (without namespaceId) respects visibility defaults and allowPrivate.
    const publicUserMemories = await memoryService.list({
      namespaceType: MemoryNamespaceType.USER,
    })
    expect(publicUserMemories.map((entry) => entry.id)).toEqual([alicePref.id])

    const allUserMemories = await memoryService.list({
      namespaceType: MemoryNamespaceType.USER,
      allowPrivate: true,
    })
    expect(allUserMemories).toHaveLength(2)

    // category filter narrows across namespaces while preserving visibility rules.
    const prefMemories = await memoryService.list({
      category: MemoryCategory.PREFERENCE,
    })
    expect(prefMemories.map((entry) => entry.id)).toEqual([alicePref.id])

    // Explicit-id upsert updates the same row in-place when namespace coordinates match.
    const updatedAlice = await memoryService.upsert({
      id: alicePref.id,
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.PREFERENCE,
      title: 'Tea Preference Updated',
      content: 'Alice prefers jasmine oolong tea.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: 0.95,
    })
    expect(updatedAlice.id).toBe(alicePref.id)
    expect(updatedAlice.title).toBe('Tea Preference Updated')
    expect(updatedAlice.content).toBe('Alice prefers jasmine oolong tea.')

    // Explicit-id upsert rejects cross-namespace overwrite with INVALID_NAMESPACE.
    await expect(
      memoryService.upsert({
        id: alicePref.id,
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: USER_BOB_ID,
        category: MemoryCategory.PREFERENCE,
        title: 'Hijacked',
        content: 'Attempted cross-user overwrite.',
        visibility: MemoryVisibility.PUBLIC,
      }),
    ).rejects.toMatchObject({ code: MemoryErrorCode.INVALID_NAMESPACE })

    // Explicit unknown id creates a fresh memory row without error.
    const createdFresh = await memoryService.upsert({
      id: 'nonexistent-memory-id',
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Fresh Fact',
      content: 'Alice lives in UTC+8.',
      visibility: MemoryVisibility.PUBLIC,
    })
    expect(createdFresh.id).toBeTruthy()
    expect(createdFresh.title).toBe('Fresh Fact')
  })
})
