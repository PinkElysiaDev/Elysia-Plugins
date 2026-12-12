/**
 * Four-dimensional layered long-term memory service operating exclusively on `memory__entries`.
 *
 * Guarantees strict isolation across `global`, `guild`, `channel`, and cross-platform `user`
 * namespaces, physically blocking private `user` memories from group/channel recall at both
 * SQL query and domain decoding layers while refreshing `last_recalled_at` on hit entries.
 */

import {
  type AgentMemoryEntry,
  type AgentMemoryRow,
  computeMemoryRecallScore,
  createMemoryError,
  DEFAULT_LIST_MEMORIES_LIMIT,
  encodeMemoryContent,
  extractSearchTokens,
  generateUuidV7,
  type ListMemoriesQuery,
  MAX_LIST_MEMORIES_LIMIT,
  type MemoryCategory,
  MemoryErrorCode,
  type MemoryNamespaceCoordinate,
  type MemoryScopeQuery,
  type MemoryServiceApi,
  type MemoryServiceConfig,
  MemoryServiceConfigSchema,
  MemoryVisibility,
  mapMemoryRow,
  normalizeMemoryKeyText,
  PRIVATE_VISIBILITY_PREFIX,
  PUBLIC_VISIBILITY_PREFIX,
  resolveDefaultMemoryVisibility,
  resolveEffectiveMemoryAllowPrivate,
  type SessionDbHandle,
  selectMemoriesWithinBudgets,
  type UpsertMemoryInput,
  validateMemoryCategory,
  validateMemoryConfidence,
  validateMemoryRequiredText,
  validateNamespaceCoordinate,
} from '@elysia-ai/agent'
import { MemoryNamespaceType } from '@elysia-ai/database'
import { asMemoryDb } from './migrations.ts'

const SQL_SUBSTR_START_INDEX = 1
const SQL_SUBSTR_FN = 'substr'

/** Construction options for {@link MemoryService}. */
export interface MemoryServiceOptions {
  readonly db: SessionDbHandle
  readonly config?: Partial<MemoryServiceConfig>
  readonly now?: () => number
}

/**
 * Authoritative four-dimensional long-term memory service operating exclusively on `memory__entries`.
 */
export class MemoryService implements MemoryServiceApi {
  readonly #db: SessionDbHandle
  readonly #config: MemoryServiceConfig
  readonly #now: () => number

  /**
   * Construct a {@link MemoryService}.
   *
   * @param options - Database handle, recall budget configuration, and optional clock.
   */
  constructor(options: MemoryServiceOptions) {
    this.#db = options.db
    this.#config = MemoryServiceConfigSchema.parse(options.config ?? {})
    this.#now = options.now ?? Date.now
  }

  /**
   * Recall ranked memories across allowed namespaces within `maxItems` and `maxTokens` budgets,
   * physically blocking private memories whenever `allowPrivate === false` or in group/channel scenes,
   * and refreshing `last_recalled_at` for all returned entries.
   */
  async recall(query: MemoryScopeQuery): Promise<readonly AgentMemoryEntry[]> {
    if (query.namespaces.length === 0) return Object.freeze([])

    const nowMs = this.#now()
    const maxItems = Math.max(1, query.maxItems ?? this.#config.recallMaxItems)
    const maxTokens = Math.max(1, query.maxTokens ?? this.#config.recallTokenBudget)
    const allowedCategories = query.categories ? new Set(query.categories) : null

    const candidates = await this.#fetchIsolatedCandidates(query, allowedCategories)
    if (candidates.length === 0) return Object.freeze([])

    const queryTokens = extractSearchTokens(query.queryText)
    const scored = candidates
      .map((entry) => ({ entry, score: computeMemoryRecallScore(entry, queryTokens, nowMs) }))
      .sort((left, right) => {
        if (right.score !== left.score) return right.score - left.score
        if (right.entry.updatedAt !== left.entry.updatedAt) {
          return right.entry.updatedAt - left.entry.updatedAt
        }
        return left.entry.id.localeCompare(right.entry.id)
      })
      .map((item) => item.entry)

    const selected = selectMemoriesWithinBudgets(scored, maxItems, maxTokens)
    if (selected.length === 0) return Object.freeze([])

    await this.#refreshLastRecalledAt(
      selected.map((entry) => entry.id),
      nowMs,
    )
    return Object.freeze(
      selected.map((entry) => Object.freeze({ ...entry, lastRecalledAt: nowMs })),
    )
  }

  /**
   * Insert a new memory entry or update an existing matching entry inside the same
   * `(namespaceType, namespaceId, category, normalizedTitle, visibility)` partition.
   */
  async upsert(input: UpsertMemoryInput): Promise<AgentMemoryEntry> {
    const coord = validateNamespaceCoordinate(input.namespaceType, input.namespaceId)
    const category = validateMemoryCategory(input.category)
    const title = validateMemoryRequiredText('title', input.title)
    const cleanContent = validateMemoryRequiredText('content', input.content)
    const confidence = validateMemoryConfidence(input.confidence)
    const visibility = input.visibility ?? resolveDefaultMemoryVisibility(coord.type)
    const storedContent = encodeMemoryContent(cleanContent, coord.type, visibility)
    const nowMs = input.createdAt ?? this.#now()
    const sourceSessionId = input.sourceSessionId ?? null

    return this.#db.transaction(async (trx) => {
      const existing = await this.#findUpsertTarget(trx, {
        id: input.id,
        coord,
        category,
        normalizedTitle: normalizeMemoryKeyText(title),
        visibility,
      })

      if (existing) {
        return this.#updateMemoryRow(trx, existing, {
          title,
          cleanContent,
          storedContent,
          visibility,
          confidence,
          sourceSessionId,
          updatedAt: nowMs,
        })
      }

      return this.#insertMemoryRow(trx, {
        id: input.id ?? generateUuidV7(nowMs),
        coord,
        category,
        title,
        cleanContent,
        storedContent,
        visibility,
        confidence,
        sourceSessionId,
        createdAt: nowMs,
      })
    })
  }

  /** Fetch a single persisted memory record by its UUIDv7 identifier. */
  async get(memoryId: string): Promise<AgentMemoryEntry | null> {
    const row = await asMemoryDb(this.#db.kysely)
      .selectFrom('memory__entries')
      .selectAll()
      .where('id', '=', memoryId)
      .executeTakeFirst()
    return row ? mapMemoryRow(row) : null
  }

  /** Permanently remove a memory entry from `memory__entries` by primary ID. */
  async delete(memoryId: string): Promise<boolean> {
    return this.#db.transaction(async (trx) => {
      const result = await asMemoryDb(trx)
        .deleteFrom('memory__entries')
        .where('id', '=', memoryId)
        .executeTakeFirst()
      return result.numDeletedRows > 0n
    })
  }

  /** Alias for {@link delete} aligned with the `MemoryServiceApi.forget` contract. */
  async forget(memoryId: string): Promise<boolean> {
    return this.delete(memoryId)
  }

  /** List persisted memories with fail-closed `allowPrivate` filtering and pagination. */
  async list(query: ListMemoriesQuery = {}): Promise<readonly AgentMemoryEntry[]> {
    const limit = Math.min(
      MAX_LIST_MEMORIES_LIMIT,
      Math.max(1, query.limit ?? DEFAULT_LIST_MEMORIES_LIMIT),
    )
    const offset = Math.max(0, query.offset ?? 0)
    const rows = await this.#buildListQuery(query)
      .orderBy('updated_at', 'desc')
      .orderBy('id', 'asc')
      .limit(limit)
      .offset(offset)
      .execute()
    return Object.freeze(rows.map((row) => mapMemoryRow(row)))
  }

  #buildListQuery(query: ListMemoriesQuery) {
    let builder = asMemoryDb(this.#db.kysely).selectFrom('memory__entries').selectAll()
    if (query.namespaceType !== undefined && query.namespaceId !== undefined) {
      const coord = validateNamespaceCoordinate(query.namespaceType, query.namespaceId)
      builder = builder
        .where('namespace_type', '=', coord.type)
        .where('namespace_id', '=', coord.id)
    } else if (query.namespaceType !== undefined) {
      builder = builder.where('namespace_type', '=', query.namespaceType)
    }
    if (query.category !== undefined) {
      builder = builder.where('category', '=', validateMemoryCategory(query.category))
    }
    if (query.allowPrivate === true) return builder

    return builder.where((eb) =>
      eb.or([
        eb.and([
          eb('namespace_type', '=', MemoryNamespaceType.USER),
          eb(
            eb.fn<string>(SQL_SUBSTR_FN, [
              'content',
              eb.val(SQL_SUBSTR_START_INDEX),
              eb.val(PUBLIC_VISIBILITY_PREFIX.length),
            ]),
            '=',
            PUBLIC_VISIBILITY_PREFIX,
          ),
        ]),
        eb.and([
          eb('namespace_type', '!=', MemoryNamespaceType.USER),
          eb(
            eb.fn<string>(SQL_SUBSTR_FN, [
              'content',
              eb.val(SQL_SUBSTR_START_INDEX),
              eb.val(PRIVATE_VISIBILITY_PREFIX.length),
            ]),
            '!=',
            PRIVATE_VISIBILITY_PREFIX,
          ),
        ]),
      ]),
    )
  }

  async #fetchIsolatedCandidates(
    query: MemoryScopeQuery,
    allowedCategories: ReadonlySet<MemoryCategory> | null,
  ): Promise<readonly AgentMemoryEntry[]> {
    const seenIds = new Set<string>()
    const entries: AgentMemoryEntry[] = []

    for (const selector of query.namespaces) {
      const coord = validateNamespaceCoordinate(selector.type, selector.id)
      const isPrivateAllowed = resolveEffectiveMemoryAllowPrivate(selector, query.scene)
      const rows = await this.#querySingleNamespace(coord, isPrivateAllowed)

      for (const row of rows) {
        if (seenIds.has(row.id)) continue
        const entry = mapMemoryRow(row)
        if (!isPrivateAllowed && entry.visibility !== MemoryVisibility.PUBLIC) continue
        if (allowedCategories && !allowedCategories.has(entry.category)) continue
        seenIds.add(entry.id)
        entries.push(entry)
      }
    }
    return entries
  }

  async #querySingleNamespace(
    coord: MemoryNamespaceCoordinate,
    isPrivateAllowed: boolean,
  ): Promise<readonly AgentMemoryRow[]> {
    let builder = asMemoryDb(this.#db.kysely)
      .selectFrom('memory__entries')
      .selectAll()
      .where('namespace_type', '=', coord.type)
      .where('namespace_id', '=', coord.id)

    if (!isPrivateAllowed) {
      builder =
        coord.type === MemoryNamespaceType.USER
          ? builder.where((eb) =>
              eb(
                eb.fn<string>(SQL_SUBSTR_FN, [
                  'content',
                  eb.val(SQL_SUBSTR_START_INDEX),
                  eb.val(PUBLIC_VISIBILITY_PREFIX.length),
                ]),
                '=',
                PUBLIC_VISIBILITY_PREFIX,
              ),
            )
          : builder.where((eb) =>
              eb(
                eb.fn<string>(SQL_SUBSTR_FN, [
                  'content',
                  eb.val(SQL_SUBSTR_START_INDEX),
                  eb.val(PRIVATE_VISIBILITY_PREFIX.length),
                ]),
                '!=',
                PRIVATE_VISIBILITY_PREFIX,
              ),
            )
    }

    return builder.orderBy('updated_at', 'desc').execute()
  }

  async #findUpsertTarget(
    trx: SessionDbHandle['kysely'],
    params: {
      readonly id: string | undefined
      readonly coord: MemoryNamespaceCoordinate
      readonly category: MemoryCategory
      readonly normalizedTitle: string
      readonly visibility: MemoryVisibility
    },
  ): Promise<AgentMemoryEntry | null> {
    const memoryTrx = asMemoryDb(trx)
    if (params.id !== undefined) {
      const byId = await memoryTrx
        .selectFrom('memory__entries')
        .selectAll()
        .where('id', '=', params.id)
        .executeTakeFirst()
      if (byId) {
        if (byId.namespace_type !== params.coord.type || byId.namespace_id !== params.coord.id) {
          throw createMemoryError(
            MemoryErrorCode.INVALID_NAMESPACE,
            `Memory "${params.id}" belongs to namespace "${byId.namespace_type}:${byId.namespace_id}", cannot cross-write to "${params.coord.type}:${params.coord.id}"`,
            { memoryId: params.id },
          )
        }
        return mapMemoryRow(byId)
      }
    }

    const sameCategoryRows = await memoryTrx
      .selectFrom('memory__entries')
      .selectAll()
      .where('namespace_type', '=', params.coord.type)
      .where('namespace_id', '=', params.coord.id)
      .where('category', '=', params.category)
      .execute()

    for (const row of sameCategoryRows) {
      const mapped = mapMemoryRow(row)
      if (
        mapped.visibility === params.visibility &&
        normalizeMemoryKeyText(mapped.title) === params.normalizedTitle
      ) {
        return mapped
      }
    }
    return null
  }

  async #updateMemoryRow(
    trx: SessionDbHandle['kysely'],
    existing: AgentMemoryEntry,
    update: {
      readonly title: string
      readonly cleanContent: string
      readonly storedContent: string
      readonly visibility: MemoryVisibility
      readonly confidence: number
      readonly sourceSessionId: string | null
      readonly updatedAt: number
    },
  ): Promise<AgentMemoryEntry> {
    const resolvedSessionId = update.sourceSessionId ?? existing.sourceSessionId
    await asMemoryDb(trx)
      .updateTable('memory__entries')
      .set({
        title: update.title,
        content: update.storedContent,
        confidence: update.confidence,
        source_session_id: resolvedSessionId,
        updated_at: update.updatedAt,
      })
      .where('id', '=', existing.id)
      .execute()

    return Object.freeze({
      ...existing,
      title: update.title,
      content: update.cleanContent,
      visibility: update.visibility,
      confidence: update.confidence,
      sourceSessionId: resolvedSessionId,
      updatedAt: update.updatedAt,
    })
  }

  async #insertMemoryRow(
    trx: SessionDbHandle['kysely'],
    record: {
      readonly id: string
      readonly coord: MemoryNamespaceCoordinate
      readonly category: MemoryCategory
      readonly title: string
      readonly cleanContent: string
      readonly storedContent: string
      readonly visibility: MemoryVisibility
      readonly confidence: number
      readonly sourceSessionId: string | null
      readonly createdAt: number
    },
  ): Promise<AgentMemoryEntry> {
    await asMemoryDb(trx)
      .insertInto('memory__entries')
      .values({
        id: record.id,
        namespace_type: record.coord.type,
        namespace_id: record.coord.id,
        category: record.category,
        title: record.title,
        content: record.storedContent,
        confidence: record.confidence,
        source_session_id: record.sourceSessionId,
        last_recalled_at: null,
        created_at: record.createdAt,
        updated_at: record.createdAt,
      })
      .execute()

    return Object.freeze({
      id: record.id,
      namespaceType: record.coord.type,
      namespaceId: record.coord.id,
      category: record.category,
      title: record.title,
      content: record.cleanContent,
      visibility: record.visibility,
      confidence: record.confidence,
      sourceSessionId: record.sourceSessionId,
      lastRecalledAt: null,
      createdAt: record.createdAt,
      updatedAt: record.createdAt,
    })
  }

  async #refreshLastRecalledAt(ids: readonly string[], nowMs: number): Promise<void> {
    await this.#db.transaction(async (trx) => {
      await asMemoryDb(trx)
        .updateTable('memory__entries')
        .set({ last_recalled_at: nowMs })
        .where('id', 'in', [...ids])
        .execute()
    })
  }
}

/**
 * Factory creating a configured {@link MemoryService}.
 *
 * @param options - Database handle, recall budgets, and optional clock.
 * @returns Configured {@link MemoryService}.
 */
export function createMemoryService(options: MemoryServiceOptions): MemoryService {
  return new MemoryService(options)
}
