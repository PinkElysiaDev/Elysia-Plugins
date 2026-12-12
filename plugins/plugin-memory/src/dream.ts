import {
  type AgentMemoryEntry,
  computeTokenJaccardSimilarity,
  DEFAULT_COLD_PRUNE_AGE_MS,
  DEFAULT_COLD_PRUNE_CONFIDENCE,
  DEFAULT_DEDUPE_SIMILARITY_THRESHOLD,
  DEFAULT_DREAM_TRIGGER_COUNT,
  DEFAULT_MAX_ENTRIES_PER_NAMESPACE,
  type DreamConfig,
  DreamConfigSchema,
  type DreamConsolidatorApi,
  encodeMemoryContent,
  extractSearchTokens,
  KeyedSerialLock,
  MemoryCategory,
  type MemoryNamespaceCoordinate,
  mapMemoryRow,
  normalizeMemoryKeyText,
  type SessionDbHandle,
  validateNamespaceCoordinate,
} from '@elysia-ai/agent'
import type { MemoryNamespaceType } from '@elysia-ai/database'
import { asMemoryDb } from './migrations.ts'

export {
  DEFAULT_COLD_PRUNE_AGE_MS,
  DEFAULT_COLD_PRUNE_CONFIDENCE,
  DEFAULT_DEDUPE_SIMILARITY_THRESHOLD,
  DEFAULT_DREAM_TRIGGER_COUNT,
  DEFAULT_MAX_ENTRIES_PER_NAMESPACE,
  type DreamConfig,
  DreamConfigSchema,
}

const DECIMAL_RADIX = 10
const MIN_CONFIDENCE = 0
const MAX_CONFIDENCE = 1
const CONFIDENCE_REINFORCEMENT_BONUS = 0.05
const MILLISECONDS_PER_MINUTE = 60_000
const MILLISECONDS_PER_DAY = 86_400_000
const DAYS_PER_WEEK = 7
const ISO_WEEKDAY_MODULUS = 7
const ISO_WEEKDAY_SUNDAY_SHIFT = 6
const DATE_PAD_WIDTH = 2
const YEAR_PAD_WIDTH = 4
const MONTH_OFFSET = 1
const RETENTION_RECENCY_HALF_LIFE_DAYS = 30
const RETENTION_WEIGHT_CONFIDENCE = 0.45
const RETENTION_WEIGHT_CATEGORY = 0.3
const RETENTION_WEIGHT_RECENCY = 0.25

const CATEGORY_RETENTION_WEIGHT: Readonly<Record<MemoryCategory, number>> = {
  [MemoryCategory.RULE]: 1.0,
  [MemoryCategory.PREFERENCE]: 0.85,
  [MemoryCategory.FACT]: 0.75,
  [MemoryCategory.SUMMARY]: 0.6,
  [MemoryCategory.EPISODE]: 0.3,
}

const ZH_RELATIVE_DAY_OFFSETS: Readonly<Record<string, number>> = {
  大前天: -3,
  前天: -2,
  昨天: -1,
  昨日: -1,
  今天: 0,
  今日: 0,
  明天: 1,
  明日: 1,
  后天: 2,
  大后天: 3,
}

const ZH_WEEK_PREFIX_OFFSETS: Readonly<Record<string, number>> = {
  上周: -1,
  本周: 0,
  这周: 0,
  下周: 1,
}

const ZH_WEEKDAY_MAP: Readonly<Record<string, number>> = {
  一: 1,
  二: 2,
  三: 3,
  四: 4,
  五: 5,
  六: 6,
  日: 7,
  天: 7,
}

const EN_WEEK_PREFIX_OFFSETS: Readonly<Record<string, number>> = {
  last: -1,
  this: 0,
  next: 1,
}

const EN_WEEKDAY_MAP: Readonly<Record<string, number>> = {
  monday: 1,
  tuesday: 2,
  wednesday: 3,
  thursday: 4,
  friday: 5,
  saturday: 6,
  sunday: 7,
}

const ZH_FIXED_DAY_PATTERN = /大前天|前天|昨天|昨日|今天|今日|大后天|后天|明天|明日/g
const ZH_WEEKDAY_PATTERN = /(上周|本周|这周|下周)([一二三四五六日天])/g
const ZH_DAYS_AGO_PATTERN = /(\d+)\s*天前/g
const ZH_DAYS_LATER_PATTERN = /(\d+)\s*天后/g
const EN_DAY_BEFORE_YESTERDAY_PATTERN = /\bthe\s+day\s+before\s+yesterday\b/gi
const EN_DAY_AFTER_TOMORROW_PATTERN = /\bthe\s+day\s+after\s+tomorrow\b/gi
const EN_YESTERDAY_PATTERN = /\byesterday\b/gi
const EN_TODAY_PATTERN = /\btoday\b/gi
const EN_TOMORROW_PATTERN = /\btomorrow\b/gi
const EN_WEEKDAY_PATTERN =
  /\b(last|this|next)\s+(monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b/gi
const EN_DAYS_AGO_PATTERN = /\b(\d+)\s+days?\s+ago\b/gi
const EN_IN_DAYS_PATTERN = /\bin\s+(\d+)\s+days?\b/gi

const OFFSET_DAY_BEFORE_YESTERDAY = -2
const OFFSET_YESTERDAY = -1
const OFFSET_TODAY = 0
const OFFSET_TOMORROW = 1
const OFFSET_DAY_AFTER_TOMORROW = 2
const MAX_RELATIVE_DAY_OFFSET = 36_500

/**
 * Result returned by {@link normalizeRelativeDates}.
 */
export interface RelativeDateNormalizationResult {
  readonly text: string
  readonly isChanged: boolean
  readonly replacementCount: number
}

/**
 * Optional custom conflict/duplicate cluster resolver hook (for example LLM-assisted merging).
 */
export type DreamClusterResolverFn = (params: {
  readonly namespace: MemoryNamespaceCoordinate
  readonly entries: readonly AgentMemoryEntry[]
  readonly isConflict: boolean
}) => Promise<{
  readonly title: string
  readonly content: string
  readonly confidence: number
}>

/**
 * Construction options for {@link DreamConsolidator}.
 */
export interface DreamConsolidatorOptions {
  readonly db: SessionDbHandle
  readonly config?: Partial<DreamConfig>
  readonly resolveCluster?: DreamClusterResolverFn
  readonly now?: () => number
}

/**
 * Per-namespace summary returned by {@link DreamConsolidator.runForNamespace}.
 */
export interface NamespaceDreamReport {
  readonly namespaceType: MemoryNamespaceType
  readonly namespaceId: string
  readonly mergedCount: number
  readonly conflictResolvedCount: number
  readonly normalizedDateCount: number
  readonly prunedCount: number
  readonly remainingCount: number
}

/**
 * Aggregate summary returned by {@link DreamConsolidator.runDream}.
 */
export interface DreamConsolidationReport {
  readonly namespacesProcessed: number
  readonly mergedCount: number
  readonly conflictResolvedCount: number
  readonly normalizedDateCount: number
  readonly prunedCount: number
  readonly reports: readonly NamespaceDreamReport[]
}

interface WorkingMemoryEntry {
  readonly id: string
  readonly namespaceType: MemoryNamespaceType
  readonly namespaceId: string
  readonly category: MemoryCategory
  title: string
  content: string
  readonly visibility: AgentMemoryEntry['visibility']
  confidence: number
  readonly sourceSessionId: string | null
  lastRecalledAt: number | null
  createdAt: number
  updatedAt: number
  isDirty: boolean
}

function formatIsoCalendarDate(
  anchorTimestampMs: number,
  offsetDays: number,
  utcOffsetMinutes: number,
): string | null {
  if (!Number.isFinite(offsetDays) || Math.abs(offsetDays) > MAX_RELATIVE_DAY_OFFSET) {
    return null
  }
  const shiftedMs = anchorTimestampMs + utcOffsetMinutes * MILLISECONDS_PER_MINUTE
  const anchor = new Date(shiftedMs)
  if (Number.isNaN(anchor.getTime())) return null

  const resolved = new Date(
    Date.UTC(anchor.getUTCFullYear(), anchor.getUTCMonth(), anchor.getUTCDate() + offsetDays),
  )
  if (Number.isNaN(resolved.getTime())) return null

  const year = String(resolved.getUTCFullYear()).padStart(YEAR_PAD_WIDTH, '0')
  const month = String(resolved.getUTCMonth() + MONTH_OFFSET).padStart(DATE_PAD_WIDTH, '0')
  const day = String(resolved.getUTCDate()).padStart(DATE_PAD_WIDTH, '0')
  return `${year}-${month}-${day}`
}

function computeWeekdayOffsetDays(
  anchorTimestampMs: number,
  utcOffsetMinutes: number,
  weekOffset: number,
  targetIsoWeekday: number,
): number {
  const shifted = new Date(anchorTimestampMs + utcOffsetMinutes * MILLISECONDS_PER_MINUTE)
  const currentIsoWeekday =
    ((shifted.getUTCDay() + ISO_WEEKDAY_SUNDAY_SHIFT) % ISO_WEEKDAY_MODULUS) + 1
  return weekOffset * DAYS_PER_WEEK + (targetIsoWeekday - currentIsoWeekday)
}

function replaceWithCounter(
  source: string,
  pattern: RegExp,
  replacer: (...args: string[]) => string | null,
): { readonly text: string; readonly count: number } {
  let count = 0
  const text = source.replace(pattern, (...args: unknown[]) => {
    const offsetIndex = args.findIndex((item) => typeof item === 'number')
    const captureArgs = (offsetIndex === -1 ? args : args.slice(0, offsetIndex)).map((item) =>
      typeof item === 'string' ? item : '',
    )
    const replacement = replacer(...captureArgs)
    if (replacement === null) return captureArgs[0] ?? ''
    count += 1
    return replacement
  })
  return { text, count }
}

function normalizeChineseRelativeDates(
  rawText: string,
  anchorTimestampMs: number,
  utcOffsetMinutes: number,
): { readonly text: string; readonly count: number } {
  let totalCount = 0
  let current = rawText

  const fixed = replaceWithCounter(current, ZH_FIXED_DAY_PATTERN, (matched) => {
    const offset = ZH_RELATIVE_DAY_OFFSETS[matched] ?? 0
    return formatIsoCalendarDate(anchorTimestampMs, offset, utcOffsetMinutes)
  })
  current = fixed.text
  totalCount += fixed.count

  const weekday = replaceWithCounter(current, ZH_WEEKDAY_PATTERN, (_match, weekKey, dayKey) => {
    const weekOffset = ZH_WEEK_PREFIX_OFFSETS[weekKey ?? ''] ?? 0
    const targetDay = ZH_WEEKDAY_MAP[dayKey ?? ''] ?? 1
    const offset = computeWeekdayOffsetDays(
      anchorTimestampMs,
      utcOffsetMinutes,
      weekOffset,
      targetDay,
    )
    return formatIsoCalendarDate(anchorTimestampMs, offset, utcOffsetMinutes)
  })
  current = weekday.text
  totalCount += weekday.count

  const ago = replaceWithCounter(current, ZH_DAYS_AGO_PATTERN, (_match, rawDays) =>
    formatIsoCalendarDate(
      anchorTimestampMs,
      -Number.parseInt(rawDays ?? '0', DECIMAL_RADIX),
      utcOffsetMinutes,
    ),
  )
  current = ago.text
  totalCount += ago.count

  const later = replaceWithCounter(current, ZH_DAYS_LATER_PATTERN, (_match, rawDays) =>
    formatIsoCalendarDate(
      anchorTimestampMs,
      Number.parseInt(rawDays ?? '0', DECIMAL_RADIX),
      utcOffsetMinutes,
    ),
  )
  return { text: later.text, count: totalCount + later.count }
}

const EN_FIXED_DATE_RULES: ReadonlyArray<readonly [RegExp, number]> = [
  [EN_DAY_BEFORE_YESTERDAY_PATTERN, OFFSET_DAY_BEFORE_YESTERDAY],
  [EN_DAY_AFTER_TOMORROW_PATTERN, OFFSET_DAY_AFTER_TOMORROW],
  [EN_YESTERDAY_PATTERN, OFFSET_YESTERDAY],
  [EN_TODAY_PATTERN, OFFSET_TODAY],
  [EN_TOMORROW_PATTERN, OFFSET_TOMORROW],
]

function normalizeEnglishFixedDates(
  rawText: string,
  anchorTimestampMs: number,
  utcOffsetMinutes: number,
): { readonly text: string; readonly count: number } {
  let totalCount = 0
  let current = rawText
  for (const [pattern, offset] of EN_FIXED_DATE_RULES) {
    const applied = replaceWithCounter(current, pattern, () =>
      formatIsoCalendarDate(anchorTimestampMs, offset, utcOffsetMinutes),
    )
    current = applied.text
    totalCount += applied.count
  }
  return { text: current, count: totalCount }
}

function normalizeEnglishRelativeDates(
  rawText: string,
  anchorTimestampMs: number,
  utcOffsetMinutes: number,
): { readonly text: string; readonly count: number } {
  const fixed = normalizeEnglishFixedDates(rawText, anchorTimestampMs, utcOffsetMinutes)
  let totalCount = fixed.count
  let current = fixed.text

  const weekday = replaceWithCounter(current, EN_WEEKDAY_PATTERN, (_match, weekKey, dayKey) => {
    const weekOffset = EN_WEEK_PREFIX_OFFSETS[(weekKey ?? '').toLowerCase()] ?? 0
    const targetDay = EN_WEEKDAY_MAP[(dayKey ?? '').toLowerCase()] ?? 1
    const offset = computeWeekdayOffsetDays(
      anchorTimestampMs,
      utcOffsetMinutes,
      weekOffset,
      targetDay,
    )
    return formatIsoCalendarDate(anchorTimestampMs, offset, utcOffsetMinutes)
  })
  current = weekday.text
  totalCount += weekday.count

  const ago = replaceWithCounter(current, EN_DAYS_AGO_PATTERN, (_match, rawDays) =>
    formatIsoCalendarDate(
      anchorTimestampMs,
      -Number.parseInt(rawDays ?? '0', DECIMAL_RADIX),
      utcOffsetMinutes,
    ),
  )
  current = ago.text
  totalCount += ago.count

  const future = replaceWithCounter(current, EN_IN_DAYS_PATTERN, (_match, rawDays) =>
    formatIsoCalendarDate(
      anchorTimestampMs,
      Number.parseInt(rawDays ?? '0', DECIMAL_RADIX),
      utcOffsetMinutes,
    ),
  )
  return { text: future.text, count: totalCount + future.count }
}

/**
 * Normalize relative Chinese and English date expressions (such as `"昨天"`, `"明天"`, `"下周五"`,
 * `"yesterday"`, `"tomorrow"`) into absolute ISO calendar dates (`YYYY-MM-DD`) anchored on
 * `anchorTimestampMs`.
 *
 * Strictly idempotent: running a second time over already normalized text makes zero changes.
 *
 * @param text - Memory title or body text to normalize.
 * @param anchorTimestampMs - UTC millisecond timestamp representing when the memory was created.
 * @param utcOffsetMinutes - Optional calendar timezone offset in minutes from UTC (defaults to `0`).
 * @returns Frozen {@link RelativeDateNormalizationResult}.
 */
export function normalizeRelativeDates(
  text: string,
  anchorTimestampMs: number,
  utcOffsetMinutes: number = 0,
): RelativeDateNormalizationResult {
  const afterZh = normalizeChineseRelativeDates(text, anchorTimestampMs, utcOffsetMinutes)
  const afterEn = normalizeEnglishRelativeDates(afterZh.text, anchorTimestampMs, utcOffsetMinutes)
  const replacementCount = afterZh.count + afterEn.count
  return Object.freeze({
    text: afterEn.text,
    isChanged: afterEn.text !== text,
    replacementCount,
  })
}

function toWorkingEntry(entry: AgentMemoryEntry): WorkingMemoryEntry {
  return {
    id: entry.id,
    namespaceType: entry.namespaceType,
    namespaceId: entry.namespaceId,
    category: entry.category,
    title: entry.title,
    content: entry.content,
    visibility: entry.visibility,
    confidence: entry.confidence,
    sourceSessionId: entry.sourceSessionId,
    lastRecalledAt: entry.lastRecalledAt,
    createdAt: entry.createdAt,
    updatedAt: entry.updatedAt,
    isDirty: false,
  }
}

function normalizeEntriesDates(entries: WorkingMemoryEntry[], utcOffsetMinutes: number): number {
  let normalizedDateCount = 0
  for (const entry of entries) {
    const titleNorm = normalizeRelativeDates(entry.title, entry.createdAt, utcOffsetMinutes)
    const contentNorm = normalizeRelativeDates(entry.content, entry.createdAt, utcOffsetMinutes)
    if (!titleNorm.isChanged && !contentNorm.isChanged) continue
    entry.title = titleNorm.text
    entry.content = contentNorm.text
    entry.isDirty = true
    normalizedDateCount += 1
  }
  return normalizedDateCount
}

function isRelatedMemoryPair(
  left: WorkingMemoryEntry,
  right: WorkingMemoryEntry,
  leftTokens: { readonly content: ReadonlySet<string>; readonly combined: ReadonlySet<string> },
  rightTokens: { readonly content: ReadonlySet<string>; readonly combined: ReadonlySet<string> },
  similarityThreshold: number,
): boolean {
  const leftTitle = normalizeMemoryKeyText(left.title)
  const rightTitle = normalizeMemoryKeyText(right.title)
  if (leftTitle.length > 0 && leftTitle === rightTitle) return true

  const leftContent = normalizeMemoryKeyText(left.content)
  const rightContent = normalizeMemoryKeyText(right.content)
  if (leftContent.length > 0 && leftContent === rightContent) return true

  const contentSimilarity = computeTokenJaccardSimilarity(leftTokens.content, rightTokens.content)
  const combinedSimilarity = computeTokenJaccardSimilarity(
    leftTokens.combined,
    rightTokens.combined,
  )
  return Math.max(contentSimilarity, combinedSimilarity) >= similarityThreshold
}

function findDisjointRoot(parents: number[], index: number): number {
  let cursor = index
  while (parents[cursor] !== cursor) {
    const parent = parents[cursor] ?? cursor
    parents[cursor] = parents[parent] ?? parent
    cursor = parent
  }
  return cursor
}

function clusterPartitionEntries(
  bucket: readonly WorkingMemoryEntry[],
  similarityThreshold: number,
): readonly (readonly WorkingMemoryEntry[])[] {
  const count = bucket.length
  const parents = Array.from({ length: count }, (_, idx) => idx)
  const tokenSets = bucket.map((entry) => ({
    content: extractSearchTokens(entry.content),
    combined: extractSearchTokens(`${entry.title} ${entry.content}`),
  }))

  for (let i = 0; i < count; i += 1) {
    const left = bucket[i]
    const leftTokens = tokenSets[i]
    if (!left || !leftTokens) continue
    for (let j = i + 1; j < count; j += 1) {
      const right = bucket[j]
      const rightTokens = tokenSets[j]
      if (!right || !rightTokens) continue
      if (!isRelatedMemoryPair(left, right, leftTokens, rightTokens, similarityThreshold)) continue
      const rootLeft = findDisjointRoot(parents, i)
      const rootRight = findDisjointRoot(parents, j)
      if (rootLeft !== rootRight) parents[rootRight] = rootLeft
    }
  }

  const grouped = new Map<number, WorkingMemoryEntry[]>()
  for (let i = 0; i < count; i += 1) {
    const entry = bucket[i]
    if (!entry) continue
    const root = findDisjointRoot(parents, i)
    const list = grouped.get(root)
    if (list) list.push(entry)
    else grouped.set(root, [entry])
  }
  return [...grouped.values()]
}

function compareClusterMembers(left: WorkingMemoryEntry, right: WorkingMemoryEntry): number {
  if (right.updatedAt !== left.updatedAt) return right.updatedAt - left.updatedAt
  if (right.confidence !== left.confidence) return right.confidence - left.confidence
  if (right.createdAt !== left.createdAt) return right.createdAt - left.createdAt
  return left.id.localeCompare(right.id)
}

function isConflictingCluster(sortedCluster: readonly WorkingMemoryEntry[]): boolean {
  const primary = sortedCluster[0]
  if (!primary) return false
  const primaryTitleNorm = normalizeMemoryKeyText(primary.title)
  const primaryContentNorm = normalizeMemoryKeyText(primary.content)

  for (let idx = 1; idx < sortedCluster.length; idx += 1) {
    const other = sortedCluster[idx]
    if (!other) continue
    const otherTitleNorm = normalizeMemoryKeyText(other.title)
    const otherContentNorm = normalizeMemoryKeyText(other.content)
    if (otherTitleNorm !== primaryTitleNorm || otherContentNorm === primaryContentNorm) continue
    const isSupersetOrSubset =
      primaryContentNorm.includes(otherContentNorm) || otherContentNorm.includes(primaryContentNorm)
    if (!isSupersetOrSubset) return true
  }
  return false
}

function selectDuplicateContent(sortedCluster: readonly WorkingMemoryEntry[]): string {
  const primary = sortedCluster[0] as WorkingMemoryEntry
  let chosen = primary.content
  for (let idx = 1; idx < sortedCluster.length; idx += 1) {
    const candidate = sortedCluster[idx]
    if (!candidate) continue
    if (candidate.updatedAt === primary.updatedAt && candidate.content.length > chosen.length) {
      chosen = candidate.content
    }
  }
  return chosen
}

function collectClusterSummary(sorted: readonly WorkingMemoryEntry[]): {
  readonly absorbedIds: readonly string[]
  readonly earliestCreatedAt: number
  readonly latestRecalledAt: number | null
  readonly highestConfidence: number
} {
  const primary = sorted[0] as WorkingMemoryEntry
  let earliestCreatedAt = primary.createdAt
  let latestRecalledAt = primary.lastRecalledAt
  let highestConfidence = primary.confidence
  const absorbedIds: string[] = []

  for (let idx = 1; idx < sorted.length; idx += 1) {
    const other = sorted[idx] as WorkingMemoryEntry
    absorbedIds.push(other.id)
    earliestCreatedAt = Math.min(earliestCreatedAt, other.createdAt)
    highestConfidence = Math.max(highestConfidence, other.confidence)
    if (
      other.lastRecalledAt !== null &&
      (latestRecalledAt === null || other.lastRecalledAt > latestRecalledAt)
    ) {
      latestRecalledAt = other.lastRecalledAt
    }
  }
  return { absorbedIds, earliestCreatedAt, latestRecalledAt, highestConfidence }
}

function computeRetentionScore(entry: WorkingMemoryEntry, nowMs: number): number {
  const categoryWeight = CATEGORY_RETENTION_WEIGHT[entry.category]
  const anchorTime = entry.lastRecalledAt ?? entry.updatedAt
  const ageDays = Math.max(0, (nowMs - anchorTime) / MILLISECONDS_PER_DAY)
  const recency = 1 / (1 + ageDays / RETENTION_RECENCY_HALF_LIFE_DAYS)
  return (
    entry.confidence * RETENTION_WEIGHT_CONFIDENCE +
    categoryWeight * RETENTION_WEIGHT_CATEGORY +
    recency * RETENTION_WEIGHT_RECENCY
  )
}

function applyColdAndCapacityPruning(
  survivors: readonly WorkingMemoryEntry[],
  config: DreamConfig,
  nowMs: number,
): { readonly kept: readonly WorkingMemoryEntry[]; readonly prunedIds: readonly string[] } {
  const prunedIds: string[] = []
  const afterColdPrune: WorkingMemoryEntry[] = []

  for (const entry of survivors) {
    const ageMs = nowMs - (entry.lastRecalledAt ?? entry.updatedAt)
    const isColdLowValueEpisode =
      entry.category === MemoryCategory.EPISODE &&
      entry.confidence < config.coldPruneConfidenceThreshold &&
      ageMs >= config.coldPruneMaxAgeMs

    if (isColdLowValueEpisode) {
      prunedIds.push(entry.id)
      continue
    }
    afterColdPrune.push(entry)
  }

  if (afterColdPrune.length <= config.maxEntriesPerNamespace) {
    return { kept: afterColdPrune, prunedIds }
  }

  const ranked = [...afterColdPrune].sort((left, right) => {
    const scoreDiff = computeRetentionScore(right, nowMs) - computeRetentionScore(left, nowMs)
    if (scoreDiff !== 0) return scoreDiff
    if (right.updatedAt !== left.updatedAt) return right.updatedAt - left.updatedAt
    return left.id.localeCompare(right.id)
  })

  const kept = ranked.slice(0, config.maxEntriesPerNamespace)
  for (const overflow of ranked.slice(config.maxEntriesPerNamespace)) {
    prunedIds.push(overflow.id)
  }
  return { kept, prunedIds }
}

/**
 * Periodic memory consolidator (`Dream`) providing per-namespace locked deduplication,
 * conflict resolution, absolute ISO date normalization, and index size cap enforcement.
 *
 * Strictly partitions `private` vs `public` entries inside `user` namespaces so consolidation
 * can never merge a private DM memory into a public entry.
 */
export class DreamConsolidator implements DreamConsolidatorApi {
  readonly #db: SessionDbHandle
  readonly #config: DreamConfig
  readonly #resolveCluster: DreamClusterResolverFn | undefined
  readonly #now: () => number
  readonly #namespaceLocks = new KeyedSerialLock()

  /**
   * Construct a {@link DreamConsolidator}.
   *
   * @param options - Database handle, Dream thresholds, optional cluster resolver, and clock.
   */
  constructor(options: DreamConsolidatorOptions) {
    this.#db = options.db
    this.#config = DreamConfigSchema.parse(options.config ?? {})
    this.#resolveCluster = options.resolveCluster
    this.#now = options.now ?? Date.now
  }

  /**
   * Check whether a namespace has accumulated at least `dreamTriggerCount` rows.
   *
   * @param namespace - Target 4D namespace coordinate.
   * @returns `true` if the namespace count meets or exceeds `dreamTriggerCount`.
   */
  async shouldTriggerForNamespace(namespace: MemoryNamespaceCoordinate): Promise<boolean> {
    const coord = validateNamespaceCoordinate(namespace.type, namespace.id)
    const rows = await asMemoryDb(this.#db.kysely)
      .selectFrom('memory__entries')
      .select(['id'])
      .where('namespace_type', '=', coord.type)
      .where('namespace_id', '=', coord.id)
      .limit(this.#config.dreamTriggerCount)
      .execute()
    return rows.length >= this.#config.dreamTriggerCount
  }

  /**
   * Run consolidation for one namespace (if specified) or across every populated namespace
   * under independent per-namespace locks.
   *
   * @param namespace - Optional single namespace target; consolidates all namespaces when omitted.
   * @returns Frozen {@link DreamConsolidationReport}.
   */
  async runDream(namespace?: MemoryNamespaceCoordinate): Promise<DreamConsolidationReport> {
    const targets =
      namespace !== undefined
        ? [validateNamespaceCoordinate(namespace.type, namespace.id)]
        : await this.#listDistinctNamespaces()

    const reports = await Promise.all(targets.map((target) => this.runForNamespace(target)))
    let mergedCount = 0
    let conflictResolvedCount = 0
    let normalizedDateCount = 0
    let prunedCount = 0

    for (const report of reports) {
      mergedCount += report.mergedCount
      conflictResolvedCount += report.conflictResolvedCount
      normalizedDateCount += report.normalizedDateCount
      prunedCount += report.prunedCount
    }

    return Object.freeze({
      namespacesProcessed: reports.length,
      mergedCount,
      conflictResolvedCount,
      normalizedDateCount,
      prunedCount,
      reports: Object.freeze(reports),
    })
  }

  /**
   * Acquire the independent per-namespace lock and run date normalization, deduplication,
   * conflict resolution, cold pruning, and capacity enforcement atomically for one namespace.
   *
   * @param namespace - Target 4D namespace coordinate.
   * @returns Frozen {@link NamespaceDreamReport}.
   */
  async runForNamespace(namespace: MemoryNamespaceCoordinate): Promise<NamespaceDreamReport> {
    const coord = validateNamespaceCoordinate(namespace.type, namespace.id)
    const lockKey = `${coord.type}:${coord.id}`
    return this.#namespaceLocks.runExclusive(lockKey, () => this.#consolidateLockedNamespace(coord))
  }

  async #listDistinctNamespaces(): Promise<readonly MemoryNamespaceCoordinate[]> {
    const rows = await asMemoryDb(this.#db.kysely)
      .selectFrom('memory__entries')
      .select(['namespace_type', 'namespace_id'])
      .distinct()
      .orderBy('namespace_type', 'asc')
      .orderBy('namespace_id', 'asc')
      .execute()
    return rows.map((row) => Object.freeze({ type: row.namespace_type, id: row.namespace_id }))
  }

  async #consolidateLockedNamespace(
    coord: MemoryNamespaceCoordinate,
  ): Promise<NamespaceDreamReport> {
    const nowMs = this.#now()
    const rawRows = await asMemoryDb(this.#db.kysely)
      .selectFrom('memory__entries')
      .selectAll()
      .where('namespace_type', '=', coord.type)
      .where('namespace_id', '=', coord.id)
      .orderBy('updated_at', 'desc')
      .orderBy('id', 'asc')
      .execute()

    if (rawRows.length === 0) {
      return Object.freeze({
        namespaceType: coord.type,
        namespaceId: coord.id,
        mergedCount: 0,
        conflictResolvedCount: 0,
        normalizedDateCount: 0,
        prunedCount: 0,
        remainingCount: 0,
      })
    }

    const workingEntries = rawRows.map((row) => toWorkingEntry(mapMemoryRow(row)))
    const normalizedDateCount = normalizeEntriesDates(workingEntries, this.#config.utcOffsetMinutes)
    const mergedResult = await this.#deduplicateAndResolveClusters(coord, workingEntries, nowMs)
    const prunedResult = applyColdAndCapacityPruning(mergedResult.survivors, this.#config, nowMs)
    const deleteIds = [...mergedResult.absorbedIds, ...prunedResult.prunedIds]
    const dirtyUpdates = prunedResult.kept.filter((entry) => entry.isDirty)

    await this.#persistNamespaceChanges(dirtyUpdates, deleteIds)

    return Object.freeze({
      namespaceType: coord.type,
      namespaceId: coord.id,
      mergedCount: mergedResult.mergedCount,
      conflictResolvedCount: mergedResult.conflictResolvedCount,
      normalizedDateCount,
      prunedCount: prunedResult.prunedIds.length,
      remainingCount: prunedResult.kept.length,
    })
  }

  async #deduplicateAndResolveClusters(
    coord: MemoryNamespaceCoordinate,
    entries: readonly WorkingMemoryEntry[],
    nowMs: number,
  ): Promise<{
    readonly survivors: readonly WorkingMemoryEntry[]
    readonly absorbedIds: readonly string[]
    readonly mergedCount: number
    readonly conflictResolvedCount: number
  }> {
    const partitions = new Map<string, WorkingMemoryEntry[]>()
    for (const entry of entries) {
      // Partition by visibility + category so private memories can never merge with public ones.
      const key = `${entry.visibility}:${entry.category}`
      const bucket = partitions.get(key)
      if (bucket) bucket.push(entry)
      else partitions.set(key, [entry])
    }

    const survivors: WorkingMemoryEntry[] = []
    const absorbedIds: string[] = []
    let mergedCount = 0
    let conflictResolvedCount = 0

    for (const bucket of partitions.values()) {
      const clusters = clusterPartitionEntries(bucket, this.#config.similarityThreshold)
      for (const cluster of clusters) {
        if (cluster.length === 1) {
          survivors.push(cluster[0] as WorkingMemoryEntry)
          continue
        }
        const resolved = await this.#mergeSingleCluster(coord, cluster, nowMs)
        survivors.push(resolved.survivor)
        absorbedIds.push(...resolved.absorbedIds)
        mergedCount += resolved.absorbedIds.length
        if (resolved.isConflict) conflictResolvedCount += 1
      }
    }

    return { survivors, absorbedIds, mergedCount, conflictResolvedCount }
  }

  async #mergeSingleCluster(
    coord: MemoryNamespaceCoordinate,
    cluster: readonly WorkingMemoryEntry[],
    nowMs: number,
  ): Promise<{
    readonly survivor: WorkingMemoryEntry
    readonly absorbedIds: readonly string[]
    readonly isConflict: boolean
  }> {
    const sorted = [...cluster].sort(compareClusterMembers)
    const primary = sorted[0] as WorkingMemoryEntry
    const isConflict = isConflictingCluster(sorted)
    const summary = collectClusterSummary(sorted)

    if (this.#resolveCluster) {
      const custom = await this.#resolveCluster({
        namespace: coord,
        entries: sorted.map((entry) => Object.freeze({ ...entry })),
        isConflict,
      })
      primary.title = custom.title.trim()
      primary.content = custom.content.trim()
      primary.confidence = Math.min(MAX_CONFIDENCE, Math.max(MIN_CONFIDENCE, custom.confidence))
    } else if (!isConflict) {
      primary.content = selectDuplicateContent(sorted)
      primary.confidence = Math.min(
        MAX_CONFIDENCE,
        summary.highestConfidence + CONFIDENCE_REINFORCEMENT_BONUS,
      )
    }

    primary.createdAt = summary.earliestCreatedAt
    primary.lastRecalledAt = summary.latestRecalledAt
    primary.updatedAt = Math.max(primary.updatedAt, nowMs)
    primary.isDirty = true

    return { survivor: primary, absorbedIds: summary.absorbedIds, isConflict }
  }

  async #persistNamespaceChanges(
    dirtyUpdates: readonly WorkingMemoryEntry[],
    deleteIds: readonly string[],
  ): Promise<void> {
    if (dirtyUpdates.length === 0 && deleteIds.length === 0) return

    await this.#db.transaction(async (trx) => {
      const memoryTrx = asMemoryDb(trx)
      for (const entry of dirtyUpdates) {
        await memoryTrx
          .updateTable('memory__entries')
          .set({
            title: entry.title,
            content: encodeMemoryContent(entry.content, entry.namespaceType, entry.visibility),
            confidence: entry.confidence,
            last_recalled_at: entry.lastRecalledAt,
            created_at: entry.createdAt,
            updated_at: entry.updatedAt,
          })
          .where('id', '=', entry.id)
          .execute()
      }

      if (deleteIds.length > 0) {
        await memoryTrx
          .deleteFrom('memory__entries')
          .where('id', 'in', [...deleteIds])
          .execute()
      }
    })
  }
}

/**
 * Factory creating a configured {@link DreamConsolidator}.
 *
 * @param options - Database handle, thresholds, optional cluster resolver, and clock.
 * @returns Configured {@link DreamConsolidator}.
 */
export function createDreamConsolidator(options: DreamConsolidatorOptions): DreamConsolidator {
  return new DreamConsolidator(options)
}
