import {
  AgentEventType,
  ContentBlockType,
  createSessionDbHandle,
  EventAppender,
  GLOBAL_NAMESPACE_ID,
  MemoryCategory,
  MemoryScene,
  MemoryVisibility,
  type SessionDbHandle,
} from '@elysia-ai/agent'
import {
  createSqliteConnection,
  DbDialect,
  MemoryNamespaceType,
  MigrationRunner,
  SQLITE_MEMORY_PATH,
  type SqliteConnectionHandle,
} from '@elysia-ai/database'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  createDbBackedCursorStore,
  DreamConsolidator,
  type ExtractedMemoryCandidate,
  ExtractionRejectionReason,
  MEMORY_MIGRATIONS,
  MEMORY_PLUGIN_SHORT_NAME,
  MemoryExtractor,
  MemoryService,
} from '../src/index.ts'

const ANCHOR_MS = Date.UTC(2026, 11, 20, 10, 0, 0)
const ONE_MINUTE_MS = 60_000
const USER_ALICE_ID = '0196f8a2-7c10-7000-8000-0000000000aa'
const USER_BOB_ID = '0196f8a2-7c10-7000-8000-0000000000bb'
const ABSORBED_MEMORY_ID = '0196f8a2-7c20-7000-8000-000000000002'
const OLDER_MEMORY_ID = '0196f8a2-7c21-7000-8000-000000000001'
const KEEPER_MEMORY_ID = '0196f8a2-7c21-7000-8000-000000000002'
const TEST_PLATFORM = 'discord'
const TEST_BOT_ID = 'bot1'
const TEST_MEMBER_ROLE = 'member'
const RAW_SHARED_GUILD_ID = 'guild-shared-1'
const RAW_SHARED_CHANNEL_ID = 'chan-shared-1'
const SHARED_GUILD_ID = `${TEST_PLATFORM}:${RAW_SHARED_GUILD_ID}`
const SHARED_CHANNEL_ID = `${TEST_PLATFORM}:${RAW_SHARED_CHANNEL_ID}`
const TEST_MODEL_ID = 'test/memory-regressions'
const COALESCE_WINDOW_MS = 5_000
const EQUILIBRIUM_CAPACITY = 100
const IDLE_SWEEP_COUNT = 20
const EXPECTED_CURSOR_AFTER_ONE_TURN = 2
const EXPECTED_CURSOR_AFTER_TWO_TURNS = 4
const CONFIDENCE_LOW = 0.5
const CONFIDENCE_MEDIUM = 0.8
const CONFIDENCE_STANDARD = 0.85
const CONFIDENCE_HIGH = 0.9
const CONFIDENCE_UPDATED = 0.95

const activeConnections: SqliteConnectionHandle[] = []

interface TestHarness {
  readonly db: SessionDbHandle
  readonly appender: EventAppender
  readonly memoryService: MemoryService
  readonly advanceClock: (deltaMs: number) => void
  readonly getClock: () => number
}

async function createTestHarness(): Promise<TestHarness> {
  let currentNowMs = ANCHOR_MS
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
    advanceClock: (deltaMs: number) => {
      currentNowMs += deltaMs
    },
    getClock: () => currentNowMs,
  }
}

async function appendTurn(
  appender: EventAppender,
  sessionId: string,
  turnId: string,
  userText: string,
  assistantText: string,
  principalUserId?: string,
): Promise<void> {
  const userPayload: Record<string, unknown> = {
    content: [{ type: ContentBlockType.TEXT, text: userText }],
    ...(principalUserId !== undefined
      ? {
          principal: {
            userId: principalUserId,
            displayName: principalUserId,
            role: TEST_MEMBER_ROLE,
            isAdmin: false,
          },
        }
      : {}),
  }
  await appender.appendBatchInSession(sessionId, [
    {
      sessionId,
      turnId,
      type: AgentEventType.USER_MESSAGE,
      payload: userPayload,
    },
    {
      sessionId,
      turnId,
      type: AgentEventType.ASSISTANT_MESSAGE,
      payload: { content: [{ type: ContentBlockType.TEXT, text: assistantText }] },
    },
  ])
}

function createSharedChannelSession(appender: EventAppender, keySuffix: string) {
  return appender.createSession({
    conversationKey: `${TEST_PLATFORM}:${TEST_BOT_ID}:channel:${keySuffix}`,
    platform: TEST_PLATFORM,
    botId: TEST_BOT_ID,
    channelId: RAW_SHARED_CHANNEL_ID,
    modelId: TEST_MODEL_ID,
  })
}

function listUserMemories(memoryService: MemoryService, userId: string) {
  return memoryService.list({
    namespaceType: MemoryNamespaceType.USER,
    namespaceId: userId,
    allowPrivate: true,
  })
}

function spyOnSelectAllCalls(db: SessionDbHandle): {
  readonly getSelectAllCount: () => number
  readonly restore: () => void
} {
  let selectAllCallCount = 0
  const originalSelectFrom = db.kysely.selectFrom.bind(db.kysely)
  const selectFromSpy = vi.spyOn(db.kysely, 'selectFrom').mockImplementation(((table: never) => {
    const builder = originalSelectFrom(table)
    return new Proxy(builder, {
      get(target, prop, receiver) {
        if (prop === 'selectAll') {
          return (...args: unknown[]) => {
            selectAllCallCount += 1
            return (target.selectAll as (...selectArgs: unknown[]) => unknown)(...args)
          }
        }
        const value = Reflect.get(target, prop, receiver)
        return typeof value === 'function' ? value.bind(target) : value
      },
    })
  }) as typeof db.kysely.selectFrom)
  return {
    getSelectAllCount: () => selectAllCallCount,
    restore: () => selectFromSpy.mockRestore(),
  }
}

function buildSharedContext(
  sessionId: string,
  turnId: string | undefined,
  userId: string,
  isAdminSession = false,
) {
  return {
    sessionId,
    scene: MemoryScene.CHANNEL,
    platform: TEST_PLATFORM,
    guildId: RAW_SHARED_GUILD_ID,
    channelId: RAW_SHARED_CHANNEL_ID,
    userId,
    ...(turnId !== undefined ? { turnId } : {}),
    isAdminSession,
  } as const
}

afterEach(async () => {
  vi.restoreAllMocks()
  while (activeConnections.length > 0) {
    await activeConnections.pop()?.close()
  }
})

describe('PL01: shared group/channel speaker segmentation during coalesced extraction', () => {
  it('attributes Alice tennis preference to Alice and zero personal memories to Bob across flush', async () => {
    const { db, appender, memoryService, getClock } = await createTestHarness()
    const session = await createSharedChannelSession(appender, 'shared-1')

    await appendTurn(
      appender,
      session.id,
      'turn_1',
      'I love playing tennis!',
      'Fun sport!',
      USER_ALICE_ID,
    )
    await appendTurn(appender, session.id, 'turn_2', 'Hello everyone!', 'Hi Bob!', USER_BOB_ID)

    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createDbBackedCursorStore(db, { now: getClock }),
      config: { coalesceMs: COALESCE_WINDOW_MS },
      extractCandidates: async ({ events }) => {
        const joined = events.map((event) => JSON.stringify(event.payload)).join(' ')
        if (joined.includes('tennis')) {
          return [
            {
              namespaceType: MemoryNamespaceType.USER,
              category: MemoryCategory.PREFERENCE,
              title: 'Favorite Sport',
              content: 'Loves playing tennis.',
              confidence: CONFIDENCE_HIGH,
              visibility: MemoryVisibility.PUBLIC,
            },
          ]
        }
        return []
      },
    })

    extractor.schedule(buildSharedContext(session.id, 'turn_1', USER_ALICE_ID))
    extractor.schedule(buildSharedContext(session.id, 'turn_2', USER_BOB_ID))
    await extractor.flush(session.id)

    const aliceMemories = await listUserMemories(memoryService, USER_ALICE_ID)
    const bobMemories = await listUserMemories(memoryService, USER_BOB_ID)

    expect(aliceMemories).toHaveLength(1)
    expect(aliceMemories[0]?.title).toBe('Favorite Sport')
    expect(aliceMemories[0]?.content).toBe('Loves playing tennis.')
    expect(bobMemories).toHaveLength(0)
    expect(await extractor.getCursor(session.id)).toBe(EXPECTED_CURSOR_AFTER_TWO_TURNS)
  })

  it('processes rapid A -> B -> A alternation strictly in chronological single-speaker segments', async () => {
    const { db, appender, memoryService, getClock } = await createTestHarness()
    const session = await createSharedChannelSession(appender, 'shared-aba')

    await appendTurn(appender, session.id, 'turn_1', 'Alice likes chess.', 'Noted.', USER_ALICE_ID)
    await appendTurn(appender, session.id, 'turn_2', 'Bob likes cycling.', 'Nice.', USER_BOB_ID)
    await appendTurn(
      appender,
      session.id,
      'turn_3',
      'Alice also likes jazz.',
      'Cool.',
      USER_ALICE_ID,
    )

    const observedSpeakers: Array<string | null | undefined> = []
    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createDbBackedCursorStore(db, { now: getClock }),
      config: { coalesceMs: COALESCE_WINDOW_MS },
      extractCandidates: async ({ context }) => {
        observedSpeakers.push(context.userId)
        return []
      },
    })

    extractor.schedule(buildSharedContext(session.id, 'turn_1', USER_ALICE_ID))
    extractor.schedule(buildSharedContext(session.id, 'turn_2', USER_BOB_ID))
    extractor.schedule(buildSharedContext(session.id, 'turn_3', USER_ALICE_ID))
    await extractor.flush(session.id)

    expect(observedSpeakers).toEqual([USER_ALICE_ID, USER_BOB_ID, USER_ALICE_ID])
  })

  it('advances cursor after Turn 1 succeeds so a Turn 2 failure retries only Turn 2', async () => {
    const { db, appender, memoryService, getClock } = await createTestHarness()
    const session = await createSharedChannelSession(appender, 'shared-retry')

    await appendTurn(appender, session.id, 'turn_1', 'Alice loves ramen.', 'Yum!', USER_ALICE_ID)
    await appendTurn(appender, session.id, 'turn_2', 'Bob loves sushi.', 'Tasty!', USER_BOB_ID)

    const seenTurnIds: string[] = []
    let shouldFailBob = true
    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createDbBackedCursorStore(db, { now: getClock }),
      config: { coalesceMs: COALESCE_WINDOW_MS },
      extractCandidates: async ({ context }) => {
        seenTurnIds.push(context.turnId ?? 'missing')
        if (context.userId === USER_BOB_ID) {
          if (shouldFailBob) throw new Error('transient bob extraction failure')
          return [
            {
              namespaceType: MemoryNamespaceType.USER,
              category: MemoryCategory.PREFERENCE,
              title: 'Sushi Preference',
              content: 'Loves sushi.',
              confidence: CONFIDENCE_HIGH,
              visibility: MemoryVisibility.PUBLIC,
            },
          ]
        }
        return [
          {
            namespaceType: MemoryNamespaceType.USER,
            category: MemoryCategory.PREFERENCE,
            title: 'Ramen Preference',
            content: 'Loves ramen.',
            confidence: CONFIDENCE_HIGH,
            visibility: MemoryVisibility.PUBLIC,
          },
        ]
      },
    })

    extractor.schedule(buildSharedContext(session.id, 'turn_1', USER_ALICE_ID))
    extractor.schedule(buildSharedContext(session.id, 'turn_2', USER_BOB_ID))
    await expect(extractor.flush(session.id)).rejects.toThrow('transient bob extraction failure')

    // Cursor committed after Alice's turn (seq 2); Alice memory is already persisted.
    expect(await extractor.getCursor(session.id)).toBe(EXPECTED_CURSOR_AFTER_ONE_TURN)
    expect(await listUserMemories(memoryService, USER_ALICE_ID)).toHaveLength(1)

    shouldFailBob = false
    await extractor.extractNow(buildSharedContext(session.id, 'turn_2', USER_BOB_ID))

    expect(seenTurnIds).toEqual(['turn_1', 'turn_2', 'turn_2'])
    expect(await extractor.getCursor(session.id)).toBe(EXPECTED_CURSOR_AFTER_TWO_TURNS)
    expect(await listUserMemories(memoryService, USER_BOB_ID)).toHaveLength(1)
  })

  it('drops user-scoped candidates from ambiguous multi-speaker turns while keeping public candidates', async () => {
    const { db, appender, memoryService, getClock } = await createTestHarness()
    const session = await createSharedChannelSession(appender, 'shared-ambiguous')

    // Multi-turn group/channel batch missing speaker principals entirely.
    await appendTurn(appender, session.id, 'turn_1', 'I prefer matcha.', 'Noted.')
    await appendTurn(appender, session.id, 'turn_2', 'Channel rule: be polite.', 'Understood.')

    const candidates: readonly ExtractedMemoryCandidate[] = [
      {
        namespaceType: MemoryNamespaceType.USER,
        category: MemoryCategory.PREFERENCE,
        title: 'Ambiguous Personal Preference',
        content: 'Should not be attributed to the last speaker.',
        confidence: CONFIDENCE_HIGH,
      },
      {
        namespaceType: MemoryNamespaceType.GUILD,
        category: MemoryCategory.RULE,
        title: 'Guild Politeness Rule',
        content: 'Be polite in the shared guild.',
        confidence: CONFIDENCE_HIGH,
      },
      {
        namespaceType: MemoryNamespaceType.CHANNEL,
        category: MemoryCategory.FACT,
        title: 'Channel Shared Fact',
        content: 'Shared channel discussion note.',
        confidence: CONFIDENCE_HIGH,
      },
      {
        namespaceType: MemoryNamespaceType.GLOBAL,
        category: MemoryCategory.RULE,
        title: 'Global Admin Rule',
        content: 'Global rule allowed for admin session.',
        confidence: CONFIDENCE_HIGH,
      },
    ]

    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createDbBackedCursorStore(db, { now: getClock }),
      extractCandidates: async () => candidates,
    })

    const result = await extractor.extractNow(
      buildSharedContext(session.id, undefined, USER_BOB_ID, true),
    )

    expect(result.rejectedCandidates).toHaveLength(1)
    expect(result.rejectedCandidates[0]?.reason).toBe(
      ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE,
    )
    expect(await listUserMemories(memoryService, USER_BOB_ID)).toHaveLength(0)
    expect(
      await memoryService.list({
        namespaceType: MemoryNamespaceType.GUILD,
        namespaceId: SHARED_GUILD_ID,
      }),
    ).toHaveLength(1)
    expect(
      await memoryService.list({
        namespaceType: MemoryNamespaceType.CHANNEL,
        namespaceId: SHARED_CHANNEL_ID,
      }),
    ).toHaveLength(1)
    expect(
      await memoryService.list({
        namespaceType: MemoryNamespaceType.GLOBAL,
        namespaceId: GLOBAL_NAMESPACE_ID,
      }),
    ).toHaveLength(1)
  })

  it('drops user-scoped candidates when a single turn contains multiple distinct principals', async () => {
    const { db, appender, memoryService, getClock } = await createTestHarness()
    const session = await createSharedChannelSession(appender, 'shared-steer')

    await appender.appendBatchInSession(session.id, [
      {
        sessionId: session.id,
        turnId: 'turn_mixed',
        type: AgentEventType.USER_MESSAGE,
        payload: {
          content: [{ type: ContentBlockType.TEXT, text: 'I love badminton.' }],
          principal: {
            userId: USER_ALICE_ID,
            displayName: 'Alice',
            role: TEST_MEMBER_ROLE,
            isAdmin: false,
          },
        },
      },
      {
        sessionId: session.id,
        turnId: 'turn_mixed',
        type: AgentEventType.USER_MESSAGE,
        payload: {
          content: [{ type: ContentBlockType.TEXT, text: 'Steer: check the weather.' }],
          principal: {
            userId: USER_BOB_ID,
            displayName: 'Bob',
            role: TEST_MEMBER_ROLE,
            isAdmin: false,
          },
        },
      },
      {
        sessionId: session.id,
        turnId: 'turn_mixed',
        type: AgentEventType.ASSISTANT_MESSAGE,
        payload: { content: [{ type: ContentBlockType.TEXT, text: 'Got both messages.' }] },
      },
    ])

    const extractor = new MemoryExtractor({
      appender,
      memoryService,
      cursorStore: createDbBackedCursorStore(db, { now: getClock }),
      extractCandidates: async () => [
        {
          namespaceType: MemoryNamespaceType.USER,
          category: MemoryCategory.PREFERENCE,
          title: 'Mixed Turn Preference',
          content: 'Should be rejected because turn has two speakers.',
          confidence: CONFIDENCE_HIGH,
        },
        {
          namespaceType: MemoryNamespaceType.CHANNEL,
          category: MemoryCategory.FACT,
          title: 'Shared Channel Fact',
          content: 'Allowed because it is channel-scoped.',
          confidence: CONFIDENCE_HIGH,
        },
      ],
    })

    const result = await extractor.extractNow(
      buildSharedContext(session.id, undefined, USER_BOB_ID),
    )
    expect(result.rejectedCandidates).toHaveLength(1)
    expect(result.rejectedCandidates[0]?.reason).toBe(
      ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE,
    )
    expect(
      await memoryService.list({
        namespaceType: MemoryNamespaceType.CHANNEL,
        namespaceId: SHARED_CHANNEL_ID,
      }),
    ).toHaveLength(1)
  })
})

describe('PL02: optimistic concurrency protection during Dream consolidation', () => {
  it('skips committing a merge cluster when an absorbed duplicate is edited during resolveCluster', async () => {
    const { db, memoryService, advanceClock, getClock } = await createTestHarness()
    const namespace = { type: MemoryNamespaceType.USER, id: USER_ALICE_ID } as const

    const keeper = await memoryService.upsert({
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.PREFERENCE,
      title: 'TeaA',
      content: 'Drink tea every morning.',
      confidence: CONFIDENCE_STANDARD,
    })
    advanceClock(ONE_MINUTE_MS)
    const absorbed = await memoryService.upsert({
      id: ABSORBED_MEMORY_ID,
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.PREFERENCE,
      title: 'TeaB',
      content: 'Drink tea every morning.',
      confidence: CONFIDENCE_MEDIUM,
    })
    // Ensure keeper has a strictly newer updated_at than absorbed before Dream scans.
    advanceClock(ONE_MINUTE_MS)
    await memoryService.upsert({
      id: keeper.id,
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.PREFERENCE,
      title: 'TeaA',
      content: 'Drink tea every morning.',
      confidence: CONFIDENCE_STANDARD,
    })

    const dream = new DreamConsolidator({
      db,
      now: getClock,
      resolveCluster: async () => {
        advanceClock(ONE_MINUTE_MS)
        await memoryService.upsert({
          id: absorbed.id,
          namespaceType: namespace.type,
          namespaceId: namespace.id,
          category: MemoryCategory.PREFERENCE,
          title: 'TeaB',
          content: 'Drink coffee',
          confidence: CONFIDENCE_UPDATED,
        })
        return {
          title: 'TeaA',
          content: 'Drink tea (merged stale)',
          confidence: CONFIDENCE_HIGH,
        }
      },
    })

    const report = await dream.runForNamespace(namespace)
    expect(report.mergedCount).toBe(0)

    const reloadedAbsorbed = await memoryService.get(absorbed.id)
    const reloadedKeeper = await memoryService.get(keeper.id)
    expect(reloadedAbsorbed?.content).toBe('Drink coffee')
    expect(reloadedKeeper?.content).toBe('Drink tea every morning.')
  })

  it('skips committing a merge cluster when the surviving keeper is edited during resolveCluster', async () => {
    const { db, memoryService, advanceClock, getClock } = await createTestHarness()
    const namespace = { type: MemoryNamespaceType.USER, id: USER_ALICE_ID } as const

    const older = await memoryService.upsert({
      id: OLDER_MEMORY_ID,
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.PREFERENCE,
      title: 'MorningTeaA',
      content: 'Drink tea every morning.',
      confidence: CONFIDENCE_MEDIUM,
    })
    advanceClock(ONE_MINUTE_MS)
    const keeper = await memoryService.upsert({
      id: KEEPER_MEMORY_ID,
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.PREFERENCE,
      title: 'MorningTeaB',
      content: 'Drink tea every morning.',
      confidence: CONFIDENCE_STANDARD,
    })

    const dream = new DreamConsolidator({
      db,
      now: getClock,
      resolveCluster: async () => {
        advanceClock(ONE_MINUTE_MS)
        await memoryService.upsert({
          id: keeper.id,
          namespaceType: namespace.type,
          namespaceId: namespace.id,
          category: MemoryCategory.PREFERENCE,
          title: 'MorningTeaB',
          content: 'Drink coffee',
          confidence: CONFIDENCE_UPDATED,
        })
        return {
          title: 'MorningTeaB',
          content: 'Drink tea (stale merge)',
          confidence: CONFIDENCE_HIGH,
        }
      },
    })

    const report = await dream.runForNamespace(namespace)
    expect(report.mergedCount).toBe(0)

    const reloadedKeeper = await memoryService.get(keeper.id)
    const reloadedOlder = await memoryService.get(older.id)
    expect(reloadedKeeper?.content).toBe('Drink coffee')
    expect(reloadedOlder?.content).toBe('Drink tea every morning.')
  })

  it('guards default consolidation updates and evictions with updated_at checks', async () => {
    const { db, memoryService, advanceClock, getClock } = await createTestHarness()
    const namespace = { type: MemoryNamespaceType.USER, id: USER_ALICE_ID } as const

    const dateEntry = await memoryService.upsert({
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: MemoryCategory.EPISODE,
      title: 'Tea Note',
      content: '明天要记得喝茶',
      confidence: CONFIDENCE_LOW,
    })

    let hasInjectedEdit = false
    const interceptedDb: SessionDbHandle = {
      ...db,
      transaction: async <TResult>(
        callback: (trx: SessionDbHandle['kysely']) => Promise<TResult>,
      ) => {
        if (!hasInjectedEdit) {
          hasInjectedEdit = true
          advanceClock(ONE_MINUTE_MS)
          await memoryService.upsert({
            id: dateEntry.id,
            namespaceType: namespace.type,
            namespaceId: namespace.id,
            category: MemoryCategory.EPISODE,
            title: 'Coffee Note',
            content: 'Drink coffee',
            confidence: CONFIDENCE_UPDATED,
          })
        }
        return db.transaction(callback)
      },
    }

    const dream = new DreamConsolidator({ db: interceptedDb, now: getClock })
    const report = await dream.runForNamespace(namespace)
    expect(report.normalizedDateCount).toBe(0)

    const reloaded = await memoryService.get(dateEntry.id)
    expect(reloaded?.content).toBe('Drink coffee')
  })
})

describe('PP01: unchanged-namespace signature gate avoids redundant Dream scans at equilibrium capacity', () => {
  it('skips 20 idle sweeps at 100 items and re-triggers after adding or updating 1 item', async () => {
    const { db, memoryService, advanceClock, getClock } = await createTestHarness()
    const namespace = { type: MemoryNamespaceType.GUILD, id: SHARED_GUILD_ID } as const

    for (let idx = 0; idx < EQUILIBRIUM_CAPACITY; idx += 1) {
      await memoryService.upsert({
        namespaceType: namespace.type,
        namespaceId: namespace.id,
        category: MemoryCategory.FACT,
        title: `UniqueTitle_${String(idx)}`,
        content: `alpha_${String(idx)} beta_${String(idx)} gamma_${String(idx)} delta_${String(idx)}`,
        confidence: CONFIDENCE_STANDARD,
      })
    }

    const dream = new DreamConsolidator({
      db,
      config: {
        dreamTriggerCount: EQUILIBRIUM_CAPACITY,
        maxEntriesPerNamespace: EQUILIBRIUM_CAPACITY,
      },
      now: getClock,
    })

    expect(await dream.shouldTriggerForNamespace(namespace)).toBe(true)
    const initialReport = await dream.runForNamespace(namespace)
    expect(initialReport.remainingCount).toBe(EQUILIBRIUM_CAPACITY)

    const selectAllSpy = spyOnSelectAllCalls(db)

    for (let sweep = 0; sweep < IDLE_SWEEP_COUNT; sweep += 1) {
      expect(await dream.shouldTriggerForNamespace(namespace)).toBe(false)
      const idleReport = await dream.runForNamespace(namespace)
      expect(idleReport.mergedCount).toBe(0)
      expect(idleReport.prunedCount).toBe(0)
    }

    // Zero full-row selectAll() scans / clustering passes during the 20 idle sweeps.
    expect(selectAllSpy.getSelectAllCount()).toBe(0)

    // Updating 1 item changes the namespace signature and re-enables Dream.
    const existing = await memoryService.list({
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      limit: 1,
    })
    const firstMemory = existing[0]
    expect(firstMemory).toBeDefined()
    if (!firstMemory) {
      selectAllSpy.restore()
      return
    }

    advanceClock(ONE_MINUTE_MS)
    await memoryService.upsert({
      id: firstMemory.id,
      namespaceType: namespace.type,
      namespaceId: namespace.id,
      category: firstMemory.category,
      title: firstMemory.title,
      content: `${firstMemory.content} refreshed`,
      confidence: firstMemory.confidence,
    })
    expect(await dream.shouldTriggerForNamespace(namespace)).toBe(true)

    const countBeforeUpdateRun = selectAllSpy.getSelectAllCount()
    const afterUpdateReport = await dream.runForNamespace(namespace)
    expect(afterUpdateReport.remainingCount).toBe(EQUILIBRIUM_CAPACITY)
    expect(selectAllSpy.getSelectAllCount()).toBe(countBeforeUpdateRun + 1)

    // Forced sweep runs even when nothing changed after consolidation.
    expect(await dream.shouldTriggerForNamespace(namespace)).toBe(false)
    const forcedReport = await dream.runForNamespace(namespace, { force: true })
    expect(forcedReport.remainingCount).toBe(EQUILIBRIUM_CAPACITY)
    expect(selectAllSpy.getSelectAllCount()).toBe(countBeforeUpdateRun + 2)
    selectAllSpy.restore()
  })
})

describe('PL11 & PL12: category update persistence and orthogonal namespaceId filtering', () => {
  it('persists category changes when updating an existing memory row by id (PL11)', async () => {
    const { memoryService, advanceClock } = await createTestHarness()
    const created = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Response Style',
      content: 'Use concise bullet points.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: CONFIDENCE_STANDARD,
    })

    advanceClock(ONE_MINUTE_MS)
    const updated = await memoryService.upsert({
      id: created.id,
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.RULE,
      title: 'Response Style',
      content: 'Always use concise bullet points.',
      visibility: MemoryVisibility.PUBLIC,
      confidence: CONFIDENCE_HIGH,
    })

    expect(updated.id).toBe(created.id)
    expect(updated.category).toBe(MemoryCategory.RULE)

    const reloaded = await memoryService.get(created.id)
    expect(reloaded?.category).toBe(MemoryCategory.RULE)

    const ruleMatches = await memoryService.list({ category: MemoryCategory.RULE })
    const factMatches = await memoryService.list({ category: MemoryCategory.FACT })
    expect(ruleMatches.map((entry) => entry.id)).toEqual([created.id])
    expect(factMatches).toHaveLength(0)
  })

  it('applies namespaceType and namespaceId as independent orthogonal filters (PL12)', async () => {
    const { memoryService } = await createTestHarness()
    const alicePublic = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_ALICE_ID,
      category: MemoryCategory.FACT,
      title: 'Alice Public',
      content: 'Alice drinks matcha.',
      visibility: MemoryVisibility.PUBLIC,
    })
    const bobPublic = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: USER_BOB_ID,
      category: MemoryCategory.FACT,
      title: 'Bob Public',
      content: 'Bob drinks espresso.',
      visibility: MemoryVisibility.PUBLIC,
    })
    const guildPublic = await memoryService.upsert({
      namespaceType: MemoryNamespaceType.GUILD,
      namespaceId: SHARED_GUILD_ID,
      category: MemoryCategory.RULE,
      title: 'Guild Rule',
      content: 'Keep channels tidy.',
      visibility: MemoryVisibility.PUBLIC,
    })

    // 1. namespaceId only (namespaceType omitted).
    const byIdOnly = await memoryService.list({ namespaceId: USER_ALICE_ID })
    expect(byIdOnly.map((entry) => entry.id)).toEqual([alicePublic.id])

    // 2. namespaceType only.
    const byTypeOnly = await memoryService.list({ namespaceType: MemoryNamespaceType.USER })
    expect(byTypeOnly.map((entry) => entry.id).sort()).toEqual(
      [alicePublic.id, bobPublic.id].sort(),
    )

    // 3. Both namespaceType and namespaceId.
    const byBoth = await memoryService.list({
      namespaceType: MemoryNamespaceType.GUILD,
      namespaceId: SHARED_GUILD_ID,
    })
    expect(byBoth.map((entry) => entry.id)).toEqual([guildPublic.id])

    // 4. Neither filter (or blank namespaceId).
    const unfiltered = await memoryService.list({ namespaceId: '   ' })
    expect(unfiltered.map((entry) => entry.id).sort()).toEqual(
      [alicePublic.id, bobPublic.id, guildPublic.id].sort(),
    )
  })
})
