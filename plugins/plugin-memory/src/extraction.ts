import {
  type AgentEventRecord,
  AgentEventType,
  type AgentMemoryEntry,
  type ContentBlock,
  ContentBlockType,
  DEFAULT_EXTRACTION_COALESCE_MS,
  DEFAULT_EXTRACTION_MIN_CONFIDENCE,
  DEFAULT_MAX_CANDIDATES_PER_BATCH,
  DEFAULT_MAX_GROUP_CHATTER_CONFIDENCE,
  type EventAppender,
  type ExtractedMemoryCandidate,
  type ExtractionConfig,
  ExtractionConfigSchema,
  type ExtractionSessionContext,
  formatScopedNamespaceId,
  GLOBAL_NAMESPACE_ID,
  KeyedSerialLock,
  LlmMessageRole,
  type LlmServiceApi,
  MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
  type MemoryCandidateExtractorFn,
  type MemoryCandidateExtractorInput,
  MemoryCategory,
  type MemoryExtractorApi,
  MemoryScene,
  type MemoryServiceApi,
  MemoryVisibility,
  normalizeMemoryKeyText,
  type SessionDbHandle,
  type UpsertMemoryInput,
} from '@elysia-ai/agent'
import { EventSurface, MemoryNamespaceType } from '@elysia-ai/database'
import { ElysiaError, ErrorDomain, isPlainRecord } from '@elysia-ai/kernel'
import { z } from 'zod'
import { asMemoryDb } from './migrations.ts'

export {
  DEFAULT_EXTRACTION_COALESCE_MS,
  DEFAULT_EXTRACTION_MIN_CONFIDENCE,
  DEFAULT_MAX_CANDIDATES_PER_BATCH,
  DEFAULT_MAX_GROUP_CHATTER_CONFIDENCE,
  type ExtractedMemoryCandidate,
  type ExtractionConfig,
  ExtractionConfigSchema,
  type ExtractionSessionContext,
  MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
  type MemoryCandidateExtractorFn,
  type MemoryCandidateExtractorInput,
}

/** Default timeout waiting for in-flight extractions during teardown (5 seconds). */
export const DEFAULT_EXTRACTION_DRAIN_TIMEOUT_MS = 5_000

/** Default output token cap for the LLM memory extraction prompt. */
export const DEFAULT_EXTRACTION_MAX_OUTPUT_TOKENS = 1_024

/** Default maximum number of session cursors cached in memory by cursor stores. */
export const DEFAULT_MAX_CACHED_CURSOR_SESSIONS = 2_048

const MAX_DIALOGUE_LINE_CHARS = 1_500
const MIN_CONFIDENCE_BOUND = 0
const MAX_CONFIDENCE_BOUND = 1
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const EXTRACTION_CURSOR_TURN_ID = 'system:memory-extraction-cursor'
const CURSOR_SCAN_PAGE_SIZE = 500

/** Error code thrown when extraction is invoked or dequeued after {@link MemoryExtractor.abortAndDrain}. */
export const EXTRACTOR_CLOSED_ERROR_CODE = 'AGENT_MEMORY_EXTRACTOR_CLOSED' as const

const EXTRACTION_SYSTEM_PROMPT =
  'Extract durable, high-signal facts, user preferences, or explicit channel/guild rules from the dialogue. ' +
  'Ignore greetings, filler, and transient noise. Return ONLY a JSON array of objects with fields: ' +
  '{ "namespaceType": "global"|"guild"|"channel"|"user", "category": "fact"|"preference"|"rule"|"summary"|"episode", ' +
  '"title": string, "content": string, "confidence": number (0..1), "visibility"?: "private"|"public" }.'

/**
 * Reason codes explaining why an extracted candidate memory was dropped by trust guardrails.
 */
export const ExtractionRejectionReason = {
  GLOBAL_ESCALATION_BLOCKED: 'global_escalation_blocked',
  NAMESPACE_NOT_AVAILABLE: 'namespace_not_available',
  LOW_CONFIDENCE: 'low_confidence',
  EMPTY_TEXT: 'empty_text',
  DUPLICATE_IN_BATCH: 'duplicate_in_batch',
} as const

/** Union of all valid {@link ExtractionRejectionReason} values. */
export type ExtractionRejectionReason =
  (typeof ExtractionRejectionReason)[keyof typeof ExtractionRejectionReason]

const ExtractedCandidateSchema = z
  .object({
    namespaceType: z.enum([
      MemoryNamespaceType.GLOBAL,
      MemoryNamespaceType.GUILD,
      MemoryNamespaceType.CHANNEL,
      MemoryNamespaceType.USER,
    ]),
    category: z.enum([
      MemoryCategory.FACT,
      MemoryCategory.PREFERENCE,
      MemoryCategory.RULE,
      MemoryCategory.SUMMARY,
      MemoryCategory.EPISODE,
    ]),
    title: z.string(),
    content: z.string(),
    confidence: z.number(),
    visibility: z.enum([MemoryVisibility.PRIVATE, MemoryVisibility.PUBLIC]).optional(),
  })
  .strict()

const ExtractedCandidateListSchema = z.array(ExtractedCandidateSchema)

/**
 * Minimal logger interface accepted by {@link MemoryExtractor}.
 */
export interface ExtractionLogger {
  warn(details: unknown, message?: string): void
  debug?(details: unknown, message?: string): void
}

/**
 * Read-only session event reader satisfied by both `EventAppender` and `ctx.agent` (`AgentServiceApi`).
 */
export interface SessionEventReader {
  loadAllEvents?(sessionId: string, afterSeq?: number): Promise<readonly AgentEventRecord[]>
  listEvents?(
    sessionId: string,
    query?: { readonly afterSeq?: number; readonly limit?: number },
  ): Promise<{ readonly items: readonly AgentEventRecord[]; readonly nextCursor: string | null }>
}

/**
 * Optional persistence seam for per-session `lastExtractedSeq` cursors.
 */
export interface ExtractionCursorStore {
  get(sessionId: string): Promise<number> | number
  set(sessionId: string, seq: number): Promise<void> | void
  clear?(): Promise<void> | void
}

/**
 * Rejected candidate audit record returned in {@link ExtractionRunResult.rejectedCandidates}.
 */
export interface RejectedMemoryCandidate {
  readonly candidate: ExtractedMemoryCandidate
  readonly reason: ExtractionRejectionReason
}

/**
 * Structured report returned by {@link MemoryExtractor.extractNow}.
 */
export interface ExtractionRunResult {
  readonly sessionId: string
  readonly fromSeq: number
  readonly toSeq: number
  readonly processedEventCount: number
  readonly savedMemories: readonly AgentMemoryEntry[]
  readonly rejectedCandidates: readonly RejectedMemoryCandidate[]
  readonly isSkippedNoNewEvents: boolean
}

/**
 * Construction options for {@link MemoryExtractor}.
 */
export interface MemoryExtractorOptions {
  readonly appender: SessionEventReader
  readonly memoryService: MemoryServiceApi
  readonly extractCandidates: MemoryCandidateExtractorFn
  readonly config?: Partial<ExtractionConfig>
  readonly cursorStore?: ExtractionCursorStore
  readonly logger?: ExtractionLogger
}

interface PendingDebounceEntry {
  context: ExtractionSessionContext
  timer: ReturnType<typeof setTimeout>
  coalescedCount: number
}

/**
 * Optional configuration for {@link createEventBackedCursorStore}.
 */
export interface EventBackedCursorStoreOptions {
  /** Optional database handle enabling O(1) indexed descending cursor lookup on `agent_events`. */
  readonly db?: SessionDbHandle
  /** Maximum number of session cursors cached in memory in LRU order (defaults to `2_048`). */
  readonly maxCachedSessions?: number
}

function createInMemoryCursorStore(): ExtractionCursorStore {
  const cursors = new Map<string, number>()
  return {
    get(sessionId: string): number {
      return cursors.get(sessionId) ?? 0
    },
    set(sessionId: string, seq: number): void {
      cursors.set(sessionId, seq)
    },
    clear(): void {
      cursors.clear()
    },
  }
}

function normalizeCursorSeq(rawSeq: number): number {
  if (!Number.isFinite(rawSeq) || rawSeq < 0) return 0
  return Math.trunc(rawSeq)
}

function normalizeMaxCachedCursorSessions(rawLimit: number | undefined): number {
  if (rawLimit === undefined || !Number.isFinite(rawLimit) || rawLimit < 1) {
    return DEFAULT_MAX_CACHED_CURSOR_SESSIONS
  }
  return Math.trunc(rawLimit)
}

function parseCursorPayloadSeq(payload: unknown): number | null {
  if (!isPlainRecord(payload)) return null
  const rawSeq = payload.lastExtractedSeq
  if (typeof rawSeq !== 'number' || !Number.isFinite(rawSeq) || rawSeq < 0) {
    return null
  }
  return Math.trunc(rawSeq)
}

function readCursorSeqFromEvent(event: AgentEventRecord): number | null {
  if (
    event.type !== MEMORY_EXTRACTION_CURSOR_EVENT_TYPE ||
    event.surface !== EventSurface.EPHEMERAL ||
    event.ignorable !== 1
  ) {
    return null
  }
  return parseCursorPayloadSeq(event.payload)
}

function parseCursorPayloadJson(rawJson: string): number {
  try {
    return parseCursorPayloadSeq(JSON.parse(rawJson)) ?? 0
  } catch {
    return 0
  }
}

async function queryLatestCursorFromDb(db: SessionDbHandle, sessionId: string): Promise<number> {
  const row = await db.kysely
    .selectFrom('agent_events')
    .select(['payload_json'])
    .where('session_id', '=', sessionId)
    .where('type', '=', MEMORY_EXTRACTION_CURSOR_EVENT_TYPE)
    .where('surface', '=', EventSurface.EPHEMERAL)
    .where('ignorable', '=', 1)
    .orderBy('seq', 'desc')
    .limit(1)
    .executeTakeFirst()
  if (!row) return 0
  return parseCursorPayloadJson(row.payload_json)
}

async function scanLatestCursorFromAppender(
  appender: EventAppender,
  sessionId: string,
): Promise<number> {
  let latestSeq = 0
  let afterSeq = 0
  while (true) {
    const page = await appender.listEvents(sessionId, {
      afterSeq,
      limit: CURSOR_SCAN_PAGE_SIZE,
    })
    for (const event of page.items) {
      const extractedSeq = readCursorSeqFromEvent(event)
      if (extractedSeq !== null && extractedSeq > latestSeq) {
        latestSeq = extractedSeq
      }
    }
    if (page.nextCursor === null) break
    afterSeq = Number(page.nextCursor)
  }
  return latestSeq
}

class EventBackedCursorStore implements ExtractionCursorStore {
  readonly #appender: EventAppender
  readonly #db: SessionDbHandle | undefined
  readonly #maxCachedSessions: number
  readonly #cachedCursors = new Map<string, number>()

  constructor(appender: EventAppender, options?: EventBackedCursorStoreOptions) {
    this.#appender = appender
    this.#db = options?.db
    this.#maxCachedSessions = normalizeMaxCachedCursorSessions(options?.maxCachedSessions)
  }

  async get(sessionId: string): Promise<number> {
    const cached = this.#touchCachedCursor(sessionId)
    if (cached !== undefined) return cached
    const persisted = await this.#loadPersistedCursor(sessionId)
    this.#setCachedCursor(sessionId, persisted)
    return persisted
  }

  async set(sessionId: string, seq: number): Promise<void> {
    const targetSeq = normalizeCursorSeq(seq)
    const currentSeq =
      this.#touchCachedCursor(sessionId) ?? (await this.#loadPersistedCursor(sessionId))
    if (targetSeq <= currentSeq) {
      this.#setCachedCursor(sessionId, currentSeq)
      return
    }
    await this.#appender.append({
      sessionId,
      turnId: EXTRACTION_CURSOR_TURN_ID,
      stepId: null,
      type: MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
      surface: EventSurface.EPHEMERAL,
      ignorable: 1,
      payload: { lastExtractedSeq: targetSeq },
    })
    this.#setCachedCursor(sessionId, targetSeq)
  }

  clear(): void {
    this.#cachedCursors.clear()
  }

  #loadPersistedCursor(sessionId: string): Promise<number> {
    return this.#db
      ? queryLatestCursorFromDb(this.#db, sessionId)
      : scanLatestCursorFromAppender(this.#appender, sessionId)
  }

  #touchCachedCursor(sessionId: string): number | undefined {
    const existing = this.#cachedCursors.get(sessionId)
    if (existing === undefined) return undefined
    this.#cachedCursors.delete(sessionId)
    this.#cachedCursors.set(sessionId, existing)
    return existing
  }

  #setCachedCursor(sessionId: string, seq: number): void {
    this.#cachedCursors.delete(sessionId)
    this.#cachedCursors.set(sessionId, seq)
    while (this.#cachedCursors.size > this.#maxCachedSessions) {
      const oldestSessionId = this.#cachedCursors.keys().next().value
      if (oldestSessionId === undefined) break
      this.#cachedCursors.delete(oldestSessionId)
    }
  }
}

/**
 * Create a durable {@link ExtractionCursorStore} backed by ephemeral, ignorable checkpoint rows
 * (`type = 'memory.extraction_cursor'`, `surface = 'ephemeral'`, `ignorable = 1`) in `agent_events`.
 *
 * Ensures process restarts resume from the last persisted extraction sequence instead of re-extracting
 * from `seq = 0`, while keeping cursor checkpoints invisible to model message projection and compaction.
 *
 * @param appender - Append-only event store used to persist and scan cursor events.
 * @param options - Optional direct DB handle for indexed lookup and LRU cache capacity override.
 * @returns Durable {@link ExtractionCursorStore}.
 */
export function createEventBackedCursorStore(
  appender: EventAppender,
  options?: EventBackedCursorStoreOptions,
): ExtractionCursorStore {
  return new EventBackedCursorStore(appender, options)
}

/**
 * Options accepted by {@link createDbBackedCursorStore}.
 */
export interface DbBackedCursorStoreOptions {
  /** Maximum number of session cursors cached in memory in LRU order (defaults to `2_048`). */
  readonly maxCachedSessions?: number
  /** Optional wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Create a durable {@link ExtractionCursorStore} backed exclusively by `@elysia-ai/plugin-memory`'s
 * own `memory__extraction_cursors` table (100% Single-Writer Redline 6 compliant on SQLite + PG16).
 */
export function createDbBackedCursorStore(
  db: SessionDbHandle,
  options?: DbBackedCursorStoreOptions,
): ExtractionCursorStore {
  const maxCachedSessions = normalizeMaxCachedCursorSessions(options?.maxCachedSessions)
  const now = options?.now ?? Date.now
  const cachedCursors = new Map<string, number>()

  function touchCache(sessionId: string): number | undefined {
    const existing = cachedCursors.get(sessionId)
    if (existing === undefined) return undefined
    cachedCursors.delete(sessionId)
    cachedCursors.set(sessionId, existing)
    return existing
  }

  function setCache(sessionId: string, seq: number): void {
    cachedCursors.delete(sessionId)
    cachedCursors.set(sessionId, seq)
    while (cachedCursors.size > maxCachedSessions) {
      const oldest = cachedCursors.keys().next().value
      if (oldest === undefined) break
      cachedCursors.delete(oldest)
    }
  }

  async function loadFromDb(sessionId: string): Promise<number> {
    const row = await asMemoryDb(db.kysely)
      .selectFrom('memory__extraction_cursors')
      .select(['last_extracted_seq'])
      .where('session_id', '=', sessionId)
      .executeTakeFirst()
    return row ? normalizeCursorSeq(Number(row.last_extracted_seq)) : 0
  }

  return {
    async get(sessionId: string): Promise<number> {
      const cached = touchCache(sessionId)
      if (cached !== undefined) return cached
      const persisted = await loadFromDb(sessionId)
      setCache(sessionId, persisted)
      return persisted
    },
    async set(sessionId: string, seq: number): Promise<void> {
      const targetSeq = normalizeCursorSeq(seq)
      const currentSeq = touchCache(sessionId) ?? (await loadFromDb(sessionId))
      if (targetSeq <= currentSeq) {
        setCache(sessionId, currentSeq)
        return
      }
      const updatedAt = now()
      await db.transaction(async (trx) => {
        const memoryTrx = asMemoryDb(trx)
        const existing = await memoryTrx
          .selectFrom('memory__extraction_cursors')
          .select(['last_extracted_seq'])
          .where('session_id', '=', sessionId)
          .executeTakeFirst()
        if (existing) {
          if (Number(existing.last_extracted_seq) < targetSeq) {
            await memoryTrx
              .updateTable('memory__extraction_cursors')
              .set({ last_extracted_seq: targetSeq, updated_at: updatedAt })
              .where('session_id', '=', sessionId)
              .execute()
          }
          return
        }
        await memoryTrx
          .insertInto('memory__extraction_cursors')
          .values({
            session_id: sessionId,
            last_extracted_seq: targetSeq,
            updated_at: updatedAt,
          })
          .execute()
      })
      setCache(sessionId, targetSeq)
    },
    clear(): void {
      cachedCursors.clear()
    },
  }
}

async function loadSessionEventsAfterSeq(
  reader: SessionEventReader,
  sessionId: string,
  afterSeq: number,
): Promise<readonly AgentEventRecord[]> {
  if (typeof reader.loadAllEvents === 'function') {
    return reader.loadAllEvents(sessionId, afterSeq)
  }
  if (typeof reader.listEvents !== 'function') {
    return []
  }
  const collected: AgentEventRecord[] = []
  let cursor = afterSeq
  while (true) {
    const page = await reader.listEvents(sessionId, {
      afterSeq: cursor,
      limit: CURSOR_SCAN_PAGE_SIZE,
    })
    for (const item of page.items) {
      collected.push(item)
    }
    if (page.nextCursor === null || page.items.length === 0) break
    cursor = Number(page.nextCursor)
  }
  return collected
}

function isExtractableDialogueEvent(event: AgentEventRecord): boolean {
  if (event.ignorable === 1 || event.surface !== EventSurface.APPEND) {
    return false
  }
  return (
    event.type === AgentEventType.USER_MESSAGE || event.type === AgentEventType.ASSISTANT_MESSAGE
  )
}

function extractDialogueTextFromEvent(event: AgentEventRecord): string {
  const blocks = event.payload.content
  if (Array.isArray(blocks)) {
    const parts: string[] = []
    for (const block of blocks) {
      if (
        isPlainRecord(block) &&
        block.type === ContentBlockType.TEXT &&
        typeof block.text === 'string'
      ) {
        parts.push(block.text)
      }
    }
    if (parts.length > 0) return parts.join('\n')
  }
  return typeof event.payload.text === 'string' ? event.payload.text : ''
}

function formatDialogueTranscript(events: readonly AgentEventRecord[]): string {
  const lines: string[] = []
  for (const event of events) {
    const roleLabel = event.type === AgentEventType.USER_MESSAGE ? 'USER' : 'ASSISTANT'
    const text = extractDialogueTextFromEvent(event).trim()
    if (text.length === 0) continue
    const clamped =
      text.length > MAX_DIALOGUE_LINE_CHARS ? `${text.slice(0, MAX_DIALOGUE_LINE_CHARS)}...` : text
    lines.push(`[seq=${String(event.seq)}] ${roleLabel}: ${clamped}`)
  }
  return lines.join('\n')
}

function stripJsonCodeFence(rawText: string): string {
  const trimmed = rawText.trim()
  if (!trimmed.startsWith('```')) return trimmed
  const firstNewline = trimmed.indexOf('\n')
  const lastFence = trimmed.lastIndexOf('```')
  if (firstNewline === -1 || lastFence <= firstNewline) return trimmed
  return trimmed.slice(firstNewline + 1, lastFence).trim()
}

/**
 * Create a {@link MemoryCandidateExtractorFn} backed by `ctx.llm.complete()`.
 *
 * @param llm - Provider-neutral LLM service instance.
 * @param modelId - Canonical `<providerId>/<modelName>` model used for memory extraction.
 * @param maxOutputTokens - Optional output token ceiling (defaults to `1_024`).
 * @returns {@link MemoryCandidateExtractorFn} parsing structured JSON candidates with Zod v4.
 */
export function createLlmMemoryExtractor(
  llm: LlmServiceApi,
  modelId: string,
  maxOutputTokens: number = DEFAULT_EXTRACTION_MAX_OUTPUT_TOKENS,
): MemoryCandidateExtractorFn {
  return async (
    input: MemoryCandidateExtractorInput,
  ): Promise<readonly ExtractedMemoryCandidate[]> => {
    const transcript = formatDialogueTranscript(input.events)
    if (transcript.length === 0) return Object.freeze([])

    const sceneContextLine =
      `Scene: ${input.context.scene}, platform=${input.context.platform}, ` +
      `isAdmin=${String(input.context.isAdminSession === true)}`
    const response = await llm.complete({
      modelId,
      system: [EXTRACTION_SYSTEM_PROMPT],
      messages: [
        {
          role: LlmMessageRole.USER,
          content: [{ type: ContentBlockType.TEXT, text: `${sceneContextLine}\n\n${transcript}` }],
        },
      ],
      maxOutputTokens,
      signal: input.signal,
      metadata: { sessionId: input.context.sessionId },
    })

    const rawText = response.content
      .filter((block): block is Extract<ContentBlock, { type: 'text' }> => block.type === 'text')
      .map((block) => block.text)
      .join('\n')
    const cleaned = stripJsonCodeFence(rawText)
    const parsedJson: unknown = JSON.parse(cleaned)
    return Object.freeze(ExtractedCandidateListSchema.parse(parsedJson))
  }
}

function resolveCandidateNamespaceId(
  namespaceType: MemoryNamespaceType,
  context: ExtractionSessionContext,
):
  | { readonly isAllowed: true; readonly namespaceId: string }
  | { readonly isAllowed: false; readonly reason: ExtractionRejectionReason } {
  if (namespaceType === MemoryNamespaceType.GLOBAL) {
    if (context.isAdminSession !== true) {
      return { isAllowed: false, reason: ExtractionRejectionReason.GLOBAL_ESCALATION_BLOCKED }
    }
    return { isAllowed: true, namespaceId: GLOBAL_NAMESPACE_ID }
  }

  if (namespaceType === MemoryNamespaceType.GUILD) {
    if (
      context.scene === MemoryScene.DIRECT ||
      !context.guildId ||
      context.guildId.trim().length === 0
    ) {
      return { isAllowed: false, reason: ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE }
    }
    return {
      isAllowed: true,
      namespaceId: formatScopedNamespaceId(context.platform, context.guildId),
    }
  }

  if (namespaceType === MemoryNamespaceType.CHANNEL) {
    if (
      context.scene === MemoryScene.DIRECT ||
      !context.channelId ||
      context.channelId.trim().length === 0
    ) {
      return { isAllowed: false, reason: ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE }
    }
    return {
      isAllowed: true,
      namespaceId: formatScopedNamespaceId(context.platform, context.channelId),
    }
  }

  if (!context.userId || context.userId.trim().length === 0) {
    return { isAllowed: false, reason: ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE }
  }
  return { isAllowed: true, namespaceId: context.userId.trim() }
}

function resolveCandidateVisibility(
  namespaceType: MemoryNamespaceType,
  candidateVisibility: MemoryVisibility | undefined,
  context: ExtractionSessionContext,
): MemoryVisibility {
  if (namespaceType !== MemoryNamespaceType.USER) {
    return candidateVisibility === MemoryVisibility.PRIVATE
      ? MemoryVisibility.PRIVATE
      : MemoryVisibility.PUBLIC
  }
  const isExplicitPublic = candidateVisibility === MemoryVisibility.PUBLIC
  const isBlockedDirectPublic =
    context.scene === MemoryScene.DIRECT && context.shouldAllowPublicUserMemoryFromDirect !== true
  return isExplicitPublic && !isBlockedDirectPublic
    ? MemoryVisibility.PUBLIC
    : MemoryVisibility.PRIVATE
}

function clampCandidateConfidence(
  rawConfidence: number,
  context: ExtractionSessionContext,
  config: ExtractionConfig,
): number {
  const bounded = Math.min(MAX_CONFIDENCE_BOUND, Math.max(MIN_CONFIDENCE_BOUND, rawConfidence))
  const isUntrustedGroupChatter =
    (context.scene === MemoryScene.GROUP || context.scene === MemoryScene.CHANNEL) &&
    context.isAdminSession !== true
  return isUntrustedGroupChatter ? Math.min(bounded, config.maxGroupChatterConfidence) : bounded
}

function evaluateSingleCandidate(
  candidate: ExtractedMemoryCandidate,
  context: ExtractionSessionContext,
  config: ExtractionConfig,
  seenKeys: Set<string>,
):
  | { readonly isAccepted: true; readonly upsertInput: UpsertMemoryInput }
  | { readonly isAccepted: false; readonly reason: ExtractionRejectionReason } {
  const title = candidate.title.trim()
  const content = candidate.content.trim()
  if (title.length === 0 || content.length === 0) {
    return { isAccepted: false, reason: ExtractionRejectionReason.EMPTY_TEXT }
  }

  const routed = resolveCandidateNamespaceId(candidate.namespaceType, context)
  if (!routed.isAllowed) {
    return { isAccepted: false, reason: routed.reason }
  }

  if (!Number.isFinite(candidate.confidence) || candidate.confidence < config.minConfidence) {
    return { isAccepted: false, reason: ExtractionRejectionReason.LOW_CONFIDENCE }
  }

  const effectiveConfidence = clampCandidateConfidence(candidate.confidence, context, config)
  const visibility = resolveCandidateVisibility(
    candidate.namespaceType,
    candidate.visibility,
    context,
  )
  const dedupeKey = `${candidate.namespaceType}:${routed.namespaceId}:${candidate.category}:${visibility}:${normalizeMemoryKeyText(title)}`
  if (seenKeys.has(dedupeKey)) {
    return { isAccepted: false, reason: ExtractionRejectionReason.DUPLICATE_IN_BATCH }
  }

  seenKeys.add(dedupeKey)
  return {
    isAccepted: true,
    upsertInput: {
      namespaceType: candidate.namespaceType,
      namespaceId: routed.namespaceId,
      category: candidate.category,
      title,
      content,
      visibility,
      confidence: effectiveConfidence,
      sourceSessionId: context.sessionId,
    },
  }
}

/**
 * Validate, route, and sanitize candidate memories against namespace isolation,
 * anti-escalation, and group-chatter confidence-cap guardrails.
 *
 * @param candidates - Raw candidates emitted by an extractor.
 * @param context - Explicit provenance context of the source session.
 * @param config - Effective extraction trust configuration.
 * @returns Partitioned accepted upsert inputs and rejected audit records.
 */
export function routeExtractedCandidates(
  candidates: readonly ExtractedMemoryCandidate[],
  context: ExtractionSessionContext,
  config: ExtractionConfig,
): {
  readonly accepted: readonly UpsertMemoryInput[]
  readonly rejected: readonly RejectedMemoryCandidate[]
} {
  const accepted: UpsertMemoryInput[] = []
  const rejected: RejectedMemoryCandidate[] = []
  const seenKeys = new Set<string>()

  for (const candidate of candidates) {
    const decision = evaluateSingleCandidate(candidate, context, config, seenKeys)
    if (!decision.isAccepted) {
      rejected.push({ candidate, reason: decision.reason })
      continue
    }
    accepted.push(decision.upsertInput)
    if (accepted.length >= config.maxCandidatesPerBatch) break
  }

  return { accepted: Object.freeze(accepted), rejected: Object.freeze(rejected) }
}

/**
 * Post-turn coalescing asynchronous memory extractor maintaining per-session extraction cursors
 * (`lastExtractedSeq`), strict namespace routing, and graceful teardown draining.
 *
 * Advances `lastExtractedSeq` strictly after all accepted memories persist cleanly to
 * `agent_memories`, ensuring failed runs retry idempotently without losing dialogue history.
 */
export class MemoryExtractor implements MemoryExtractorApi {
  readonly #appender: SessionEventReader
  readonly #memoryService: MemoryServiceApi
  readonly #extractCandidates: MemoryCandidateExtractorFn
  readonly #config: ExtractionConfig
  readonly #cursorStore: ExtractionCursorStore
  readonly #isInternalCursorStore: boolean
  readonly #logger: ExtractionLogger | undefined
  readonly #sessionLocks = new KeyedSerialLock()
  readonly #pendingDebounces = new Map<string, PendingDebounceEntry>()
  readonly #inFlightControllers = new Set<AbortController>()
  readonly #inFlightTasks = new Set<Promise<unknown>>()
  #isClosed = false

  /**
   * Construct a {@link MemoryExtractor}.
   *
   * @param options - Event store, memory service, extractor callback, config, cursor store, and logger.
   */
  constructor(options: MemoryExtractorOptions) {
    this.#appender = options.appender
    this.#memoryService = options.memoryService
    this.#extractCandidates = options.extractCandidates
    this.#config = ExtractionConfigSchema.parse(options.config ?? {})
    this.#isInternalCursorStore = options.cursorStore === undefined
    this.#cursorStore = options.cursorStore ?? createInMemoryCursorStore()
    this.#logger = options.logger
  }

  /** Whether {@link abortAndDrain} has permanently stopped this extractor. */
  get isClosed(): boolean {
    return this.#isClosed
  }

  /**
   * Read the last successfully persisted extraction cursor sequence for `sessionId`.
   *
   * @param sessionId - Target Agent session identifier.
   * @returns Committed `lastExtractedSeq` (`0` if never extracted).
   */
  async getCursor(sessionId: string): Promise<number> {
    return await this.#cursorStore.get(sessionId)
  }

  /**
   * Schedule a debounced coalesced extraction for `context.sessionId`.
   *
   * Repeated calls within `coalesceMs` reset the session's timer and merge multiple completed
   * turns into a single background extraction run. No-ops once {@link abortAndDrain} is invoked.
   *
   * @param context - Explicit provenance context identifying scene and namespace coordinates.
   */
  schedule(context: ExtractionSessionContext): void {
    if (this.#isClosed) return
    const existing = this.#pendingDebounces.get(context.sessionId)
    if (existing) {
      clearTimeout(existing.timer)
      existing.context = context
      existing.coalescedCount += 1
      existing.timer = this.#createDebounceTimer(context.sessionId)
      return
    }

    this.#pendingDebounces.set(context.sessionId, {
      context,
      timer: this.#createDebounceTimer(context.sessionId),
      coalescedCount: 1,
    })
  }

  /**
   * Immediately execute extraction for all unextracted events (`seq > lastExtractedSeq`)
   * in `context.sessionId`, advancing the cursor strictly after all upserts commit.
   *
   * @param context - Explicit provenance context identifying scene and namespace coordinates.
   * @param externalSignal - Optional external cancellation signal.
   * @returns Frozen {@link ExtractionRunResult}.
   */
  async extractNow(
    context: ExtractionSessionContext,
    externalSignal?: AbortSignal,
  ): Promise<ExtractionRunResult> {
    this.#assertOpen(context.sessionId)
    this.#clearPendingDebounce(context.sessionId)
    const runPromise = this.#sessionLocks.runExclusive(context.sessionId, () =>
      this.#runLockedExtraction(context, externalSignal),
    )
    return this.#trackInFlightTask(runPromise)
  }

  /**
   * Immediately flush either one pending debounced session or all currently queued sessions.
   *
   * @param sessionId - Optional specific session to flush; flushes all queued sessions if omitted.
   * @returns Settled extraction results for flushed sessions.
   */
  async flush(sessionId?: string): Promise<readonly ExtractionRunResult[]> {
    const entries: ExtractionSessionContext[] = []
    if (sessionId !== undefined) {
      const pending = this.#pendingDebounces.get(sessionId)
      if (pending) {
        this.#clearPendingDebounce(sessionId)
        entries.push(pending.context)
      }
    } else {
      for (const [pendingSessionId, pending] of [...this.#pendingDebounces.entries()]) {
        this.#clearPendingDebounce(pendingSessionId)
        entries.push(pending.context)
      }
    }

    const results = await Promise.all(entries.map((context) => this.extractNow(context)))
    return Object.freeze(results)
  }

  /**
   * Stop scheduling new extractions, cancel pending timers, abort active LLM extraction calls,
   * wait up to `timeoutMs` for running tasks to settle, and clear transient cursor caches.
   *
   * @param timeoutMs - Maximum milliseconds to wait for in-flight tasks (defaults to `5_000`).
   */
  async abortAndDrain(timeoutMs: number = DEFAULT_EXTRACTION_DRAIN_TIMEOUT_MS): Promise<void> {
    this.#isClosed = true
    for (const pending of this.#pendingDebounces.values()) {
      clearTimeout(pending.timer)
    }
    this.#pendingDebounces.clear()

    for (const controller of this.#inFlightControllers) {
      controller.abort()
    }

    if (this.#inFlightTasks.size > 0) {
      let timeoutHandle: ReturnType<typeof setTimeout> | undefined
      const drainPromise = Promise.allSettled([...this.#inFlightTasks])
      const timeoutPromise = new Promise<void>((resolve) => {
        timeoutHandle = setTimeout(resolve, Math.max(0, timeoutMs))
        timeoutHandle.unref?.()
      })
      try {
        await Promise.race([drainPromise, timeoutPromise])
      } finally {
        if (timeoutHandle !== undefined) clearTimeout(timeoutHandle)
      }
    }

    if (this.#isInternalCursorStore) {
      await this.#cursorStore.clear?.()
    }
  }

  #assertOpen(sessionId: string): void {
    if (this.#isClosed) {
      throw new ElysiaError({
        code: EXTRACTOR_CLOSED_ERROR_CODE,
        domain: ErrorDomain.AGENT,
        message: `MemoryExtractor has already been closed for session "${sessionId}"`,
        httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
        retryable: false,
        details: { sessionId },
      })
    }
  }

  #createDebounceTimer(sessionId: string): ReturnType<typeof setTimeout> {
    const timer = setTimeout(() => {
      const pending = this.#pendingDebounces.get(sessionId)
      if (!pending || this.#isClosed) return
      this.#pendingDebounces.delete(sessionId)
      void this.extractNow(pending.context).catch((error: unknown) => {
        this.#logger?.warn(
          { err: error, sessionId },
          'background memory extraction failed; cursor preserved for next retry',
        )
      })
    }, this.#config.coalesceMs)
    timer.unref?.()
    return timer
  }

  #clearPendingDebounce(sessionId: string): void {
    const existing = this.#pendingDebounces.get(sessionId)
    if (!existing) return
    clearTimeout(existing.timer)
    this.#pendingDebounces.delete(sessionId)
  }

  async #trackInFlightTask<TResult>(promise: Promise<TResult>): Promise<TResult> {
    this.#inFlightTasks.add(promise)
    try {
      return await promise
    } finally {
      this.#inFlightTasks.delete(promise)
    }
  }

  async #runLockedExtraction(
    context: ExtractionSessionContext,
    externalSignal?: AbortSignal,
  ): Promise<ExtractionRunResult> {
    this.#assertOpen(context.sessionId)
    const cursorSeq = await this.#cursorStore.get(context.sessionId)
    const rawEvents = await loadSessionEventsAfterSeq(this.#appender, context.sessionId, cursorSeq)
    const dialogueEvents = rawEvents.filter(isExtractableDialogueEvent)
    if (dialogueEvents.length === 0) {
      return buildSkippedExtractionResult(context.sessionId, cursorSeq)
    }

    const controller = new AbortController()
    const signal = externalSignal
      ? AbortSignal.any([controller.signal, externalSignal])
      : controller.signal
    this.#inFlightControllers.add(controller)

    try {
      this.#assertOpen(context.sessionId)
      signal.throwIfAborted()
      const candidates = await this.#extractCandidates({
        context,
        events: Object.freeze(dialogueEvents),
        signal,
      })
      this.#assertOpen(context.sessionId)
      signal.throwIfAborted()

      const { accepted, rejected } = routeExtractedCandidates(candidates, context, this.#config)
      const savedMemories = await this.#persistAcceptedCandidates(accepted, signal)
      const maxProcessedSeq = dialogueEvents[dialogueEvents.length - 1]?.seq ?? cursorSeq
      await this.#cursorStore.set(context.sessionId, maxProcessedSeq)

      return Object.freeze({
        sessionId: context.sessionId,
        fromSeq: cursorSeq,
        toSeq: maxProcessedSeq,
        processedEventCount: dialogueEvents.length,
        savedMemories: Object.freeze(savedMemories),
        rejectedCandidates: rejected,
        isSkippedNoNewEvents: false,
      })
    } finally {
      this.#inFlightControllers.delete(controller)
    }
  }

  async #persistAcceptedCandidates(
    accepted: readonly UpsertMemoryInput[],
    signal: AbortSignal,
  ): Promise<AgentMemoryEntry[]> {
    const saved: AgentMemoryEntry[] = []
    for (const upsertInput of accepted) {
      this.#assertOpen(upsertInput.sourceSessionId ?? '')
      signal.throwIfAborted()
      saved.push(await this.#memoryService.upsert(upsertInput))
    }
    return saved
  }
}

function buildSkippedExtractionResult(sessionId: string, cursorSeq: number): ExtractionRunResult {
  return Object.freeze({
    sessionId,
    fromSeq: cursorSeq,
    toSeq: cursorSeq,
    processedEventCount: 0,
    savedMemories: Object.freeze([]),
    rejectedCandidates: Object.freeze([]),
    isSkippedNoNewEvents: true,
  })
}

/**
 * Factory creating a configured {@link MemoryExtractor}.
 *
 * @param options - Event store, memory service, extractor callback, config, cursor store, and logger.
 * @returns Configured {@link MemoryExtractor}.
 */
export function createMemoryExtractor(options: MemoryExtractorOptions): MemoryExtractor {
  return new MemoryExtractor(options)
}
