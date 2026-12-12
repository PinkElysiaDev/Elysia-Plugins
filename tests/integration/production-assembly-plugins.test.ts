/**
 * General plugins production-assembly integration suite (`@elysia-ai/tools-core` +
 * `@elysia-ai/plugin-memory` mounted on real `@elysia-ai/cli` `startWorkerBootstrap`).
 */

import { type AgentService, ContentBlockType, FinishReason, TurnPhase } from '@elysia-ai/agent'
import { startWorkerBootstrap, type WorkerRuntimeHandle } from '@elysia-ai/cli'
import { MemoryNamespaceType } from '@elysia-ai/database'
import { type KernelHandle, LogLevel, RootChildGroup } from '@elysia-ai/kernel'
import { asMemoryDb, createMemoryPlugin } from '@elysia-ai/plugin-memory'
import { PolicyScopeType, PolicySubjectType } from '@elysia-ai/runtime'
import {
  createMockLlmProvider,
  createTempWorkspace,
  type MockLlmProvider,
  type TempWorkspace,
} from '@elysia-ai/test-utils'
import {
  GET_TIME_CAPABILITY,
  GET_TIME_TOOL_NAME,
  MEMORY_RECALL_TOOL_NAME,
  MEMORY_SAVE_TOOL_NAME,
  RUNTIME_STATUS_TOOL_NAME,
  SPILL_READ_TOOL_NAME,
  toolsCorePlugin,
  WEB_FETCH_TOOL_NAME,
} from '@elysia-ai/tools-core'
import { afterEach, describe, expect, it } from 'vitest'

const LOOPBACK_HOST = '127.0.0.1'
const EPHEMERAL_PORT = 0
const DEFAULT_CONFIG_PORT = 5140
const ZERO_AUDIT_GRACE_MS = 0
const JSON_INDENT_SPACES = 2
const CONFIG_FILENAME = 'elysia.config.json'
const DEFAULT_DB_RELATIVE_URL = 'file:./data/plugins-assembly.db'
const MOCK_MODEL_ID = 'mock/elysia-v1'
const ADMIN_TOKEN = 'elysia-plugins-assembly-admin-token-2026'
const CONDITION_WAIT_TIMEOUT_MS = 5_000
const CONDITION_POLL_INTERVAL_MS = 25
const EXTRACTION_COALESCE_MS = 50

const EXPECTED_TOOLS_CORE_NAMES: readonly string[] = [
  GET_TIME_TOOL_NAME,
  WEB_FETCH_TOOL_NAME,
  RUNTIME_STATUS_TOOL_NAME,
  MEMORY_RECALL_TOOL_NAME,
  MEMORY_SAVE_TOOL_NAME,
  SPILL_READ_TOOL_NAME,
]

const SILENT_LOG_DESTINATION = {
  write(): void {},
}

interface ActiveWorkerContext {
  readonly runtime: WorkerRuntimeHandle
  readonly workspace: TempWorkspace
  shutdown(): Promise<void>
}

const activeWorkers: ActiveWorkerContext[] = []

afterEach(async () => {
  while (activeWorkers.length > 0) {
    const worker = activeWorkers.pop()
    await worker?.shutdown()
  }
})

function buildConfigJson(extractionCoalesceMs?: number): string {
  const doc = {
    schemaVersion: 1,
    runtime: {
      prefixes: ['/'],
      nicknames: ['Elysia'],
      defaultLocale: 'zh-CN',
      strictSecrets: false,
      log: { level: 'warn', file: { enabled: false } },
    },
    database: { dialect: 'sqlite', url: DEFAULT_DB_RELATIVE_URL },
    webui: {
      enabled: true,
      host: LOOPBACK_HOST,
      port: DEFAULT_CONFIG_PORT,
      auth: { mode: 'both', adminToken: ADMIN_TOKEN },
    },
    agent: {
      defaultModel: MOCK_MODEL_ID,
      ...(extractionCoalesceMs !== undefined ? { memory: { extractionCoalesceMs } } : {}),
    },
    entries: [],
  }
  return `${JSON.stringify(doc, null, JSON_INDENT_SPACES)}\n`
}

async function bootWorker(options: {
  readonly mockLlm: MockLlmProvider
  readonly extractionCoalesceMs?: number
  readonly mountExtraBusiness?: (kernel: KernelHandle) => Promise<void> | void
}): Promise<ActiveWorkerContext> {
  const workspace = await createTempWorkspace({
    prefix: 'elysia-plugins-asm-',
    files: { [CONFIG_FILENAME]: buildConfigJson(options.extractionCoalesceMs) },
  })
  let runtime: WorkerRuntimeHandle
  try {
    runtime = await startWorkerBootstrap({
      configPath: workspace.resolvePath(CONFIG_FILENAME),
      webuiPort: EPHEMERAL_PORT,
      isWebuiEnabled: true,
      isSafeMode: false,
      auditGraceMs: ZERO_AUDIT_GRACE_MS,
      logLevel: LogLevel.WARN,
      logDestination: SILENT_LOG_DESTINATION,
    })
  } catch (error) {
    await workspace.cleanup()
    throw error
  }
  runtime.llm?.registerProvider(options.mockLlm)
  await options.mountExtraBusiness?.(runtime.kernel)

  let isStopped = false
  const ctx: ActiveWorkerContext = {
    runtime,
    workspace,
    async shutdown(): Promise<void> {
      if (isStopped) return
      isStopped = true
      try {
        if (!runtime.kernel.isShuttingDown()) {
          await runtime.shutdown()
        }
      } finally {
        await workspace.cleanup()
      }
    },
  }
  activeWorkers.push(ctx)
  return ctx
}

function requireAgent(runtime: WorkerRuntimeHandle): AgentService {
  if (!runtime.agent) {
    throw new Error('Expected AgentService to be mounted')
  }
  return runtime.agent
}

async function waitForCondition(
  predicate: () => Promise<boolean> | boolean,
  label: string,
): Promise<void> {
  const deadline = Date.now() + CONDITION_WAIT_TIMEOUT_MS
  while (Date.now() < deadline) {
    if (await predicate()) return
    await new Promise((resolve) => setTimeout(resolve, CONDITION_POLL_INTERVAL_MS))
  }
  throw new Error(`Timed out waiting for ${label}`)
}

describe('Elysia-Plugins Production Assembly Integration', () => {
  it('mounts all 6 tools-core tools (including late-mounted plugin-memory tools) and enforces member allow vs explicit deny', async () => {
    const mockLlm = createMockLlmProvider({
      scriptedTurns: [
        {
          toolCalls: [{ id: 'tc-time-ok', name: GET_TIME_TOOL_NAME, input: { timeZone: 'UTC' } }],
          finishReason: FinishReason.TOOL_USE,
        },
        { text: 'UTC time checked.', finishReason: FinishReason.STOP },
        {
          toolCalls: [{ id: 'tc-time-deny', name: GET_TIME_TOOL_NAME, input: { timeZone: 'UTC' } }],
          finishReason: FinishReason.TOOL_USE,
        },
        { text: 'Denied as expected.', finishReason: FinishReason.STOP },
      ],
    })

    const worker = await bootWorker({
      mockLlm,
      mountExtraBusiness: async (kernel) => {
        await Promise.resolve(kernel.mountRootChild(RootChildGroup.BUSINESS, toolsCorePlugin))
        await Promise.resolve(kernel.mountRootChild(RootChildGroup.BUSINESS, createMemoryPlugin()))
      },
    })

    const agent = requireAgent(worker.runtime)
    const toolNames = agent.listTools().map((tool) => tool.name)
    for (const expectedName of EXPECTED_TOOLS_CORE_NAMES) {
      expect(toolNames).toContain(expectedName)
    }

    const identity = worker.runtime.identity
    if (!identity) throw new Error('Expected IdentityService')
    const memberUser = await identity.resolveOrCreateAccount({
      platform: 'mock',
      platformUid: 'u-plugins-member-1',
      displayName: 'Alice Member',
    })
    const deniedUser = await identity.resolveOrCreateAccount({
      platform: 'mock',
      platformUid: 'u-plugins-denied-2',
      displayName: 'Bob Denied',
    })
    await worker.runtime.permissions?.deny({
      subjectType: PolicySubjectType.USER,
      subjectId: deniedUser.id,
      scopeType: PolicyScopeType.GLOBAL,
      scopeId: '*',
      capability: GET_TIME_CAPABILITY,
      reason: 'Explicit user deny check',
    })

    const allowedSession = await agent.createSession({
      conversationKey: 'mock:plugins:allowed',
      platform: 'mock',
      botId: 'mock-bot',
      channelId: 'ch-tools',
      ownerUserId: memberUser.id,
    })
    const allowedHandle = await agent.submitTurn({
      sessionId: allowedSession.id,
      principal: {
        userId: memberUser.id,
        displayName: 'Alice Member',
        role: 'member',
        isAdmin: false,
      },
      content: [{ type: ContentBlockType.TEXT, text: 'Check UTC time.' }],
    })
    expect((await allowedHandle.done).finalPhase).toBe(TurnPhase.COMPLETED)

    const deniedSession = await agent.createSession({
      conversationKey: 'mock:plugins:denied',
      platform: 'mock',
      botId: 'mock-bot',
      channelId: 'ch-tools',
      ownerUserId: deniedUser.id,
    })
    const deniedHandle = await agent.submitTurn({
      sessionId: deniedSession.id,
      principal: {
        userId: deniedUser.id,
        displayName: 'Bob Denied',
        role: 'member',
        isAdmin: false,
      },
      content: [{ type: ContentBlockType.TEXT, text: 'Check UTC time.' }],
    })
    expect((await deniedHandle.done).finalPhase).toBe(TurnPhase.COMPLETED)

    const deniedEvents = await agent.listEvents(deniedSession.id)
    const deniedToolResult = deniedEvents.items.find((ev) => ev.type === 'tool.result')
    expect(JSON.stringify(deniedToolResult?.payload)).toContain('TOOL_GUARD_DENIED')
  })

  it('auto-schedules MemoryExtractor on COMPLETED turn and persists memory__extraction_cursors via plugin-memory', async () => {
    const extractedPayload = JSON.stringify([
      {
        namespaceType: MemoryNamespaceType.USER,
        category: 'preference',
        title: 'Interface Preference',
        content: 'User prefers dark theme and concise technical replies.',
        confidence: 0.92,
      },
    ])
    const mockLlm = createMockLlmProvider({
      scriptedTurns: [
        { text: 'Understood, dark mode noted.', finishReason: FinishReason.STOP },
        { text: extractedPayload, finishReason: FinishReason.STOP },
      ],
    })

    const worker = await bootWorker({
      mockLlm,
      extractionCoalesceMs: EXTRACTION_COALESCE_MS,
    })
    await worker.runtime.kernel.mountRootChild(RootChildGroup.BUSINESS, createMemoryPlugin(), {
      extraction: { coalesceMs: EXTRACTION_COALESCE_MS },
    })

    const agent = requireAgent(worker.runtime)
    const memory = agent.memory
    const extractor = agent.memoryExtractor
    if (memory === null || extractor === null) {
      throw new Error('Expected plugin-memory to attach memory & extractor onto ctx.agent')
    }

    const identity = worker.runtime.identity
    if (!identity) throw new Error('Expected IdentityService')
    const member = await identity.resolveOrCreateAccount({
      platform: 'mock',
      platformUid: 'u-plugins-mem-1',
      displayName: 'Memory Tester',
    })

    const session = await agent.createSession({
      conversationKey: 'dm:mock:u-plugins-mem-1',
      platform: 'mock',
      botId: 'mock-bot',
      channelId: 'dm-u-plugins-mem-1',
      ownerUserId: member.id,
    })
    const turnHandle = await agent.submitTurn({
      sessionId: session.id,
      principal: {
        userId: member.id,
        displayName: 'Memory Tester',
        role: 'member',
        isAdmin: false,
      },
      content: [{ type: ContentBlockType.TEXT, text: 'Remember dark theme.' }],
    })
    expect((await turnHandle.done).finalPhase).toBe(TurnPhase.COMPLETED)

    await waitForCondition(
      async () => (await extractor.getCursor(session.id)) > 0,
      'persisted memory__extraction_cursors row',
    )

    const cursorRow = await asMemoryDb(worker.runtime.kernel.root.db.kysely)
      .selectFrom('memory__extraction_cursors')
      .selectAll()
      .where('session_id', '=', session.id)
      .executeTakeFirst()
    expect(Number(cursorRow?.last_extracted_seq ?? 0)).toBeGreaterThan(0)

    const saved = await memory.list({
      namespaceType: MemoryNamespaceType.USER,
      namespaceId: member.id,
      allowPrivate: true,
    })
    expect(saved.some((entry) => entry.title === 'Interface Preference')).toBe(true)
  })
})
