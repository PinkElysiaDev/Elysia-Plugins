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
  isGroupLikeMemoryScene,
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
const AGENT_EVENTS_TABLE = 'agent_events'
const MEMORY_EXTRACTION_CURSORS_TABLE = 'memory__extraction_cursors'
const USER_ROLE_LABEL = 'USER'
const ASSISTANT_ROLE_LABEL = 'ASSISTANT'
const JSON_CODE_FENCE = '```'
const TRUNCATION_ELLIPSIS = '...'
const UNKNOWN_TURN_ID = '__unknown_turn__'
const SPEAKER_SEGMENT_KEY_PREFIX = 'speaker:'
const AMBIGUOUS_SEGMENT_KEY_PREFIX = 'ambiguous:'
const AMBIGUOUS_BATCH_SCOPE = 'batch'
const EMPTY_TURN_CONTEXTS: ReadonlyMap<string, ExtractionSessionContext> = new Map()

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
  latestContext: ExtractionSessionContext
  timer: ReturnType<typeof setTimeout>
}

interface TurnEventGroup {
  readonly turnId: string
  readonly events: AgentEventRecord[]
  readonly turnContext: ExtractionSessionContext | undefined
  readonly principalIds: Set<string>
  readonly speakerId: string | null
  readonly hasAmbiguousSpeaker: boolean
  readonly isBoundFromUnkeyedQueue: boolean
}

interface ExtractionSpeakerSegment {
  readonly turnIds: string[]
  readonly events: AgentEventRecord[]
  readonly context: ExtractionSessionContext
  readonly speakerKey: string
  consumedUnkeyedCount: number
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

interface LruCursorCache {
  get(sessionId: string): number | undefined
  set(sessionId: string, seq: number): void
  clear(): void
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : null
}

function createLruCursorCache(maxCachedSessions: number): LruCursorCache {
  const entries = new Map<string, number>()
  return {
    get(sessionId: string): number | undefined {
      const existing = entries.get(sessionId)
      if (existing === undefined) return undefined
      entries.delete(sessionId)
      entries.set(sessionId, existing)
      return existing
    },
    set(sessionId: string, seq: number): void {
      entries.delete(sessionId)
      entries.set(sessionId, seq)
      while (entries.size > maxCachedSessions) {
        const oldestSessionId = entries.keys().next().value
        if (oldestSessionId === undefined) break
        entries.delete(oldestSessionId)
      }
    },
    clear(): void {
      entries.clear()
    },
  }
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
    event.surface !== EventSurface.EPHEMERAL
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
    .selectFrom(AGENT_EVENTS_TABLE)
    .select(['payload_json'])
    .where('session_id', '=', sessionId)
    .where('type', '=', MEMORY_EXTRACTION_CURSOR_EVENT_TYPE)
    .where('surface', '=', EventSurface.EPHEMERAL)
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
  readonly #cursorCache: LruCursorCache

  constructor(appender: EventAppender, options?: EventBackedCursorStoreOptions) {
    this.#appender = appender
    this.#db = options?.db
    this.#cursorCache = createLruCursorCache(
      normalizeMaxCachedCursorSessions(options?.maxCachedSessions),
    )
  }

  async get(sessionId: string): Promise<number> {
    const cached = this.#cursorCache.get(sessionId)
    if (cached !== undefined) return cached
    const persisted = await this.#loadPersistedCursor(sessionId)
    this.#cursorCache.set(sessionId, persisted)
    return persisted
  }

  async set(sessionId: string, seq: number): Promise<void> {
    const targetSeq = normalizeCursorSeq(seq)
    const currentSeq =
      this.#cursorCache.get(sessionId) ?? (await this.#loadPersistedCursor(sessionId))
    if (targetSeq <= currentSeq) {
      this.#cursorCache.set(sessionId, currentSeq)
      return
    }
    await this.#appender.append({
      sessionId,
      turnId: EXTRACTION_CURSOR_TURN_ID,
      stepId: null,
      type: MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
      surface: EventSurface.EPHEMERAL,
      payload: { lastExtractedSeq: targetSeq },
    })
    this.#cursorCache.set(sessionId, targetSeq)
  }

  clear(): void {
    this.#cursorCache.clear()
  }

  #loadPersistedCursor(sessionId: string): Promise<number> {
    return this.#db
      ? queryLatestCursorFromDb(this.#db, sessionId)
      : scanLatestCursorFromAppender(this.#appender, sessionId)
  }
}

/**
 * Create a durable {@link ExtractionCursorStore} backed by ephemeral checkpoint rows
 * (`type = 'memory.extraction_cursor'`, `surface = 'ephemeral'`) in `agent_events`.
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
  const cursorCache = createLruCursorCache(
    normalizeMaxCachedCursorSessions(options?.maxCachedSessions),
  )
  const now = options?.now ?? Date.now

  async function loadFromDb(sessionId: string): Promise<number> {
    const row = await asMemoryDb(db.kysely)
      .selectFrom(MEMORY_EXTRACTION_CURSORS_TABLE)
      .select(['last_extracted_seq'])
      .where('session_id', '=', sessionId)
      .executeTakeFirst()
    return row ? normalizeCursorSeq(Number(row.last_extracted_seq)) : 0
  }

  return {
    async get(sessionId: string): Promise<number> {
      const cached = cursorCache.get(sessionId)
      if (cached !== undefined) return cached
      const persisted = await loadFromDb(sessionId)
      cursorCache.set(sessionId, persisted)
      return persisted
    },
    async set(sessionId: string, seq: number): Promise<void> {
      const targetSeq = normalizeCursorSeq(seq)
      const currentSeq = cursorCache.get(sessionId) ?? (await loadFromDb(sessionId))
      if (targetSeq <= currentSeq) {
        cursorCache.set(sessionId, currentSeq)
        return
      }
      const updatedAt = now()
      await asMemoryDb(db.kysely)
        .insertInto(MEMORY_EXTRACTION_CURSORS_TABLE)
        .values({
          session_id: sessionId,
          last_extracted_seq: targetSeq,
          updated_at: updatedAt,
        })
        .onConflict((oc) =>
          oc
            .column('session_id')
            .doUpdateSet({
              last_extracted_seq: targetSeq,
              updated_at: updatedAt,
            })
            .where('memory__extraction_cursors.last_extracted_seq', '<', targetSeq),
        )
        .execute()
      cursorCache.set(sessionId, Math.max(cursorCache.get(sessionId) ?? 0, targetSeq))
    },
    clear(): void {
      cursorCache.clear()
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
    for (const event of page.items) {
      collected.push(event)
    }
    if (page.nextCursor === null || page.items.length === 0) break
    cursor = Number(page.nextCursor)
  }
  return collected
}

function isExtractableDialogueEvent(event: AgentEventRecord): boolean {
  if (event.surface !== EventSurface.APPEND) {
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
    const roleLabel =
      event.type === AgentEventType.USER_MESSAGE ? USER_ROLE_LABEL : ASSISTANT_ROLE_LABEL
    const text = extractDialogueTextFromEvent(event).trim()
    if (text.length === 0) continue
    const clamped =
      text.length > MAX_DIALOGUE_LINE_CHARS
        ? `${text.slice(0, MAX_DIALOGUE_LINE_CHARS)}${TRUNCATION_ELLIPSIS}`
        : text
    lines.push(`[seq=${String(event.seq)}] ${roleLabel}: ${clamped}`)
  }
  return lines.join('\n')
}

function stripJsonCodeFence(rawText: string): string {
  const trimmed = rawText.trim()
  if (!trimmed.startsWith(JSON_CODE_FENCE)) return trimmed
  const firstNewline = trimmed.indexOf('\n')
  const lastFence = trimmed.lastIndexOf(JSON_CODE_FENCE)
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
      .filter(
        (block): block is Extract<ContentBlock, { type: typeof ContentBlockType.TEXT }> =>
          block.type === ContentBlockType.TEXT,
      )
      .map((block) => block.text)
      .join('\n')
    const jsonText = stripJsonCodeFence(rawText)
    const parsedJson: unknown = JSON.parse(jsonText)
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
    const guildId = readNonEmptyString(context.guildId)
    if (context.scene === MemoryScene.DIRECT || guildId === null) {
      return { isAllowed: false, reason: ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE }
    }
    return {
      isAllowed: true,
      namespaceId: formatScopedNamespaceId(context.platform, guildId),
    }
  }

  if (namespaceType === MemoryNamespaceType.CHANNEL) {
    const channelId = readNonEmptyString(context.channelId)
    if (context.scene === MemoryScene.DIRECT || channelId === null) {
      return { isAllowed: false, reason: ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE }
    }
    return {
      isAllowed: true,
      namespaceId: formatScopedNamespaceId(context.platform, channelId),
    }
  }

  const userId = readNonEmptyString(context.userId)
  if (userId === null) {
    return { isAllowed: false, reason: ExtractionRejectionReason.NAMESPACE_NOT_AVAILABLE }
  }
  return { isAllowed: true, namespaceId: userId }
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
  readonly #turnContextsBySession = new Map<string, Map<string, ExtractionSessionContext>>()
  readonly #unkeyedScheduledContextsBySession = new Map<string, ExtractionSessionContext[]>()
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
    this.#recordScheduledTurnContext(context)
    const existing = this.#pendingDebounces.get(context.sessionId)
    if (existing) {
      clearTimeout(existing.timer)
      existing.latestContext = context
      existing.timer = this.#createDebounceTimer(context.sessionId)
      return
    }

    this.#pendingDebounces.set(context.sessionId, {
      latestContext: context,
      timer: this.#createDebounceTimer(context.sessionId),
    })
  }

  /**
   * Immediately execute extraction for all unextracted events (`seq > lastExtractedSeq`)
   * in `context.sessionId`, advancing the cursor strictly after each completed speaker segment.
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
    this.#recordSessionTurnContext(context)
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
    const targetSessionIds =
      sessionId !== undefined ? [sessionId] : [...this.#pendingDebounces.keys()]
    const pendingContexts: ExtractionSessionContext[] = []

    for (const targetSessionId of targetSessionIds) {
      const pending = this.#pendingDebounces.get(targetSessionId)
      if (!pending) continue
      this.#clearPendingDebounce(targetSessionId)
      pendingContexts.push(pending.latestContext)
    }

    const results = await Promise.all(pendingContexts.map((context) => this.extractNow(context)))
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
    this.#turnContextsBySession.clear()
    this.#unkeyedScheduledContextsBySession.clear()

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
      void this.extractNow(pending.latestContext).catch((error: unknown) => {
        this.#logger?.warn(
          { err: error, sessionId },
          'background memory extraction failed; cursor preserved for next retry',
        )
      })
    }, this.#config.coalesceMs)
    timer.unref?.()
    return timer
  }

  #recordScheduledTurnContext(context: ExtractionSessionContext): void {
    if (readNonEmptyString(context.turnId) !== null) {
      this.#recordSessionTurnContext(context)
      return
    }
    let queued = this.#unkeyedScheduledContextsBySession.get(context.sessionId)
    if (!queued) {
      queued = []
      this.#unkeyedScheduledContextsBySession.set(context.sessionId, queued)
    }
    queued.push(context)
  }

  #recordSessionTurnContext(context: ExtractionSessionContext): void {
    const turnId = readNonEmptyString(context.turnId)
    if (turnId === null) return
    let sessionTurns = this.#turnContextsBySession.get(context.sessionId)
    if (!sessionTurns) {
      sessionTurns = new Map<string, ExtractionSessionContext>()
      this.#turnContextsBySession.set(context.sessionId, sessionTurns)
    }
    sessionTurns.set(turnId, context)
  }

  #deleteConsumedTurnContexts(
    sessionId: string,
    turnIds: readonly string[],
    consumedUnkeyedCount: number,
  ): void {
    const sessionTurns = this.#turnContextsBySession.get(sessionId)
    if (sessionTurns) {
      for (const turnId of turnIds) {
        if (turnId !== UNKNOWN_TURN_ID) {
          sessionTurns.delete(turnId)
        }
      }
      if (sessionTurns.size === 0) {
        this.#turnContextsBySession.delete(sessionId)
      }
    }
    if (consumedUnkeyedCount > 0) {
      const queued = this.#unkeyedScheduledContextsBySession.get(sessionId)
      if (queued) {
        queued.splice(0, consumedUnkeyedCount)
        if (queued.length === 0) {
          this.#unkeyedScheduledContextsBySession.delete(sessionId)
        }
      }
    }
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
    const initialCursorSeq = await this.#cursorStore.get(context.sessionId)
    const rawEvents = await loadSessionEventsAfterSeq(
      this.#appender,
      context.sessionId,
      initialCursorSeq,
    )
    const dialogueEvents = rawEvents.filter(isExtractableDialogueEvent)
    if (dialogueEvents.length === 0) {
      return buildSkippedExtractionResult(context.sessionId, initialCursorSeq)
    }

    const turnContexts = this.#turnContextsBySession.get(context.sessionId) ?? EMPTY_TURN_CONTEXTS
    const unkeyedContexts = this.#unkeyedScheduledContextsBySession.get(context.sessionId) ?? []
    const segments = partitionDialogueEventsIntoSegments(
      dialogueEvents,
      turnContexts,
      unkeyedContexts,
      context,
    )

    const controller = new AbortController()
    const signal = externalSignal
      ? AbortSignal.any([controller.signal, externalSignal])
      : controller.signal
    this.#inFlightControllers.add(controller)

    try {
      let currentCursorSeq = initialCursorSeq
      let processedEventCount = 0
      const allSavedMemories: AgentMemoryEntry[] = []
      const allRejectedCandidates: RejectedMemoryCandidate[] = []

      for (const segment of segments) {
        const segmentOutcome = await this.#extractAndPersistSegment(
          context.sessionId,
          segment,
          signal,
          currentCursorSeq,
        )
        currentCursorSeq = segmentOutcome.nextCursorSeq
        processedEventCount += segment.events.length
        allSavedMemories.push(...segmentOutcome.savedMemories)
        allRejectedCandidates.push(...segmentOutcome.rejectedCandidates)
      }

      return Object.freeze({
        sessionId: context.sessionId,
        fromSeq: initialCursorSeq,
        toSeq: currentCursorSeq,
        processedEventCount,
        savedMemories: Object.freeze(allSavedMemories),
        rejectedCandidates: Object.freeze(allRejectedCandidates),
        isSkippedNoNewEvents: false,
      })
    } finally {
      this.#inFlightControllers.delete(controller)
    }
  }

  async #extractAndPersistSegment(
    sessionId: string,
    segment: ExtractionSpeakerSegment,
    signal: AbortSignal,
    currentCursorSeq: number,
  ): Promise<{
    readonly nextCursorSeq: number
    readonly savedMemories: readonly AgentMemoryEntry[]
    readonly rejectedCandidates: readonly RejectedMemoryCandidate[]
  }> {
    this.#assertOpen(sessionId)
    signal.throwIfAborted()
    const candidates = await this.#extractCandidates({
      context: segment.context,
      events: Object.freeze(segment.events),
      signal,
    })
    this.#assertOpen(sessionId)
    signal.throwIfAborted()

    const { accepted, rejected } = routeExtractedCandidates(
      candidates,
      segment.context,
      this.#config,
    )
    const savedMemories = await this.#persistAcceptedCandidates(sessionId, accepted, signal)
    const segmentMaxSeq = segment.events[segment.events.length - 1]?.seq ?? currentCursorSeq
    await this.#cursorStore.set(sessionId, segmentMaxSeq)
    this.#deleteConsumedTurnContexts(sessionId, segment.turnIds, segment.consumedUnkeyedCount)

    return {
      nextCursorSeq: Math.max(currentCursorSeq, segmentMaxSeq),
      savedMemories,
      rejectedCandidates: rejected,
    }
  }

  async #persistAcceptedCandidates(
    sessionId: string,
    accepted: readonly UpsertMemoryInput[],
    signal: AbortSignal,
  ): Promise<AgentMemoryEntry[]> {
    const saved: AgentMemoryEntry[] = []
    for (const upsertInput of accepted) {
      this.#assertOpen(sessionId)
      signal.throwIfAborted()
      saved.push(await this.#memoryService.upsert(upsertInput))
    }
    return saved
  }
}

function readPrincipalUserId(event: AgentEventRecord): string | null {
  const principal = event.payload.principal
  if (!isPlainRecord(principal)) return null
  return (
    readNonEmptyString(principal.userId) ??
    readNonEmptyString(principal.id) ??
    readNonEmptyString(principal.subject)
  )
}

function buildSegmentContext(
  fallbackContext: ExtractionSessionContext,
  turnContext: ExtractionSessionContext | undefined,
  segmentUserId: string | null,
  segmentTurnIds: readonly string[],
): ExtractionSessionContext {
  const { turnId: _ignoredTurnId, ...baseWithoutTurnId } = turnContext ?? fallbackContext
  const singleTurnId = segmentTurnIds.length === 1 ? segmentTurnIds[0] : undefined
  return Object.freeze({
    ...baseWithoutTurnId,
    sessionId: fallbackContext.sessionId,
    userId: segmentUserId,
    ...(singleTurnId !== undefined && singleTurnId !== UNKNOWN_TURN_ID
      ? { turnId: singleTurnId }
      : {}),
  })
}

function buildTurnEventGroups(
  dialogueEvents: readonly AgentEventRecord[],
  turnContexts: ReadonlyMap<string, ExtractionSessionContext>,
  unkeyedContexts: readonly ExtractionSessionContext[],
): readonly TurnEventGroup[] {
  const rawGroups: Array<{ readonly turnId: string; readonly events: AgentEventRecord[] }> = []
  for (const event of dialogueEvents) {
    const turnId = readNonEmptyString(event.turnId) ?? UNKNOWN_TURN_ID
    const previous = rawGroups[rawGroups.length - 1]
    if (previous !== undefined && previous.turnId === turnId) {
      previous.events.push(event)
      continue
    }
    rawGroups.push({ turnId, events: [event] })
  }

  const baseGroups = rawGroups.map((group) => {
    const principalIds = new Set<string>()
    for (const event of group.events) {
      if (event.type !== AgentEventType.USER_MESSAGE) continue
      const principalUserId = readPrincipalUserId(event)
      if (principalUserId !== null) {
        principalIds.add(principalUserId)
      }
    }
    const turnContext =
      group.turnId === UNKNOWN_TURN_ID ? undefined : turnContexts.get(group.turnId)
    return {
      turnId: group.turnId,
      events: group.events,
      turnContext,
      principalIds,
    }
  })

  const unattributedGroupIndices: number[] = []
  for (let index = 0; index < baseGroups.length; index += 1) {
    const candidateGroup = baseGroups[index]
    if (
      candidateGroup !== undefined &&
      candidateGroup.turnId !== UNKNOWN_TURN_ID &&
      candidateGroup.turnContext === undefined &&
      candidateGroup.principalIds.size === 0
    ) {
      unattributedGroupIndices.push(index)
    }
  }

  const canBindUnkeyedOneToOne =
    unkeyedContexts.length > 0 && unkeyedContexts.length === unattributedGroupIndices.length
  const unkeyedByGroupIndex = new Map<number, ExtractionSessionContext>()
  if (canBindUnkeyedOneToOne) {
    for (let position = 0; position < unattributedGroupIndices.length; position += 1) {
      const groupIndex = unattributedGroupIndices[position]
      const scheduledCtx = unkeyedContexts[position]
      if (groupIndex !== undefined && scheduledCtx !== undefined) {
        unkeyedByGroupIndex.set(groupIndex, scheduledCtx)
      }
    }
  }

  return baseGroups.map((group, index) => {
    const boundUnkeyed = unkeyedByGroupIndex.get(index)
    const effectiveTurnContext = group.turnContext ?? boundUnkeyed
    const contextUserId = readNonEmptyString(effectiveTurnContext?.userId)
    const hasAmbiguousSpeaker = group.principalIds.size > 1
    const singlePrincipalId =
      group.principalIds.size === 1 ? (group.principalIds.values().next().value ?? null) : null
    const speakerId = hasAmbiguousSpeaker ? null : (contextUserId ?? singlePrincipalId)

    return {
      turnId: group.turnId,
      events: group.events,
      turnContext: effectiveTurnContext,
      principalIds: group.principalIds,
      speakerId,
      hasAmbiguousSpeaker,
      isBoundFromUnkeyedQueue: boundUnkeyed !== undefined,
    }
  })
}

function partitionDialogueEventsIntoSegments(
  dialogueEvents: readonly AgentEventRecord[],
  turnContexts: ReadonlyMap<string, ExtractionSessionContext>,
  unkeyedContexts: readonly ExtractionSessionContext[],
  fallbackContext: ExtractionSessionContext,
): readonly ExtractionSpeakerSegment[] {
  const groups = buildTurnEventGroups(dialogueEvents, turnContexts, unkeyedContexts)
  const distinctTurnIds = new Set<string>()
  const distinctKnownSpeakers = new Set<string>()
  for (const group of groups) {
    distinctTurnIds.add(group.turnId)
    if (group.speakerId !== null) distinctKnownSpeakers.add(group.speakerId)
    for (const principalId of group.principalIds) distinctKnownSpeakers.add(principalId)
  }

  const fallbackUserId = readNonEmptyString(fallbackContext.userId)
  const fallbackTurnId = readNonEmptyString(fallbackContext.turnId)
  const isAmbiguousBatch =
    distinctKnownSpeakers.size > 0 ||
    (isGroupLikeMemoryScene(fallbackContext.scene) && distinctTurnIds.size > 1)

  const segments: ExtractionSpeakerSegment[] = []
  for (const group of groups) {
    const isFallbackMismatch = fallbackTurnId !== null && fallbackTurnId !== group.turnId
    const canUseFallbackSpeaker =
      !group.hasAmbiguousSpeaker &&
      group.speakerId === null &&
      !isAmbiguousBatch &&
      !isFallbackMismatch
    const resolvedUserId = group.speakerId ?? (canUseFallbackSpeaker ? fallbackUserId : null)
    const speakerKey =
      resolvedUserId !== null
        ? `${SPEAKER_SEGMENT_KEY_PREFIX}${resolvedUserId}`
        : `${AMBIGUOUS_SEGMENT_KEY_PREFIX}${group.hasAmbiguousSpeaker ? group.turnId : AMBIGUOUS_BATCH_SCOPE}`

    const unkeyedIncrement = group.isBoundFromUnkeyedQueue ? 1 : 0
    const previous = segments[segments.length - 1]
    if (previous !== undefined && previous.speakerKey === speakerKey) {
      previous.turnIds.push(group.turnId)
      previous.events.push(...group.events)
      previous.consumedUnkeyedCount += unkeyedIncrement
      continue
    }

    const turnIds = [group.turnId]
    segments.push({
      turnIds,
      events: [...group.events],
      speakerKey,
      consumedUnkeyedCount: unkeyedIncrement,
      context: buildSegmentContext(fallbackContext, group.turnContext, resolvedUserId, turnIds),
    })
  }

  return segments.map((segment) =>
    segment.turnIds.length > 1
      ? {
          ...segment,
          context: buildSegmentContext(
            fallbackContext,
            undefined,
            readNonEmptyString(segment.context.userId),
            segment.turnIds,
          ),
        }
      : segment,
  )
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
