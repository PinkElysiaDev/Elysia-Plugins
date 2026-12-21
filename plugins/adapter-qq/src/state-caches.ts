/**
 * Bounded in-memory caches for QQ protocol state:
 * - {@link BoundedEventDeduplicator}: LRU + TTL replay deduplication for event IDs.
 * - {@link PassiveReplyTracker}: 5m-2s passive `msg_id` / `event_id` window with monotonic `msg_seq`.
 * - {@link MessageReferenceCache}: 2-minute bidirectional `(channelId, messageId) <-> REFIDX_*` map.
 */

import type { QQPassiveReplyToken } from './types.ts'

/** QQ passive reply window (`5 minutes - 2 seconds` safety margin). */
export const PASSIVE_REPLY_TTL_MS = 298_000

/** Default TTL for `REFIDX_*` quote correlation entries (`2 minutes`). */
export const DEFAULT_REF_CACHE_TTL_MS = 120_000

/** Default capacity for `REFIDX_*` quote correlation cache (`2048` entries). */
export const DEFAULT_REF_CACHE_MAX_ENTRIES = 2_048

const DEFAULT_PASSIVE_MAX_ENTRIES = 4_096
const INITIAL_PASSIVE_SEQ = 1
const CHANNEL_MESSAGE_KEY_SEPARATOR = '\0'
const MSG_IDX_PREFIX = 'msg_idx='
const REF_MSG_IDX_PREFIX = 'ref_msg_idx='

interface BoundedCacheOptions {
  readonly ttlMs?: number
  readonly maxEntries?: number
  readonly now?: () => number
}

interface ExpiringCacheRecord {
  readonly expiresAt: number
}

function evictOldestMapEntry<K, V>(map: Map<K, V>, maxEntries: number): void {
  while (map.size >= maxEntries) {
    const oldestKey = map.keys().next().value
    if (oldestKey === undefined) break
    map.delete(oldestKey)
  }
}

function setBoundedMapEntry<K, V>(map: Map<K, V>, key: K, value: V, maxEntries: number): void {
  map.delete(key)
  evictOldestMapEntry(map, maxEntries)
  map.set(key, value)
}

function pruneExpiredRecordMap<K, V extends ExpiringCacheRecord>(
  map: Map<K, V>,
  nowMs: number,
): void {
  for (const [key, record] of map) {
    if (nowMs >= record.expiresAt) map.delete(key)
  }
}

/**
 * Configuration options for {@link BoundedEventDeduplicator}.
 */
export interface EventDeduplicatorOptions {
  /** Maximum committed event IDs retained in memory. */
  readonly maxEntries: number
  /** Expiration window in milliseconds for each recorded event ID. */
  readonly ttlMs: number
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Bounded LRU + TTL deduplicator preventing replayed or retried QQ events
 * from being dispatched more than once while guaranteeing bounded memory usage.
 */
export class BoundedEventDeduplicator {
  private readonly maxEntries: number
  private readonly ttlMs: number
  private readonly now: () => number
  private readonly entries = new Map<string, number>()
  private readonly inFlight = new Set<string>()

  constructor(options: EventDeduplicatorOptions) {
    this.maxEntries = options.maxEntries
    this.ttlMs = options.ttlMs
    this.now = options.now ?? Date.now
  }

  /** Number of currently tracked committed and in-flight entries. */
  get size(): number {
    return this.entries.size + this.inFlight.size
  }

  /**
   * Attempt to reserve `eventId` for exclusive processing prior to dispatch.
   */
  tryReserve(eventId: string): boolean {
    const currentMs = this.now()
    this.pruneExpiredEntries(currentMs)
    if (this.inFlight.has(eventId)) return false

    const existingExpiry = this.entries.get(eventId)
    if (existingExpiry !== undefined) {
      this.entries.delete(eventId)
      this.entries.set(eventId, existingExpiry)
      return false
    }
    this.inFlight.add(eventId)
    return true
  }

  /**
   * Permanently record a reserved `eventId` after successful dispatch.
   */
  commit(eventId: string): void {
    this.inFlight.delete(eventId)
    const currentMs = this.now()
    this.pruneExpiredEntries(currentMs)
    setBoundedMapEntry(this.entries, eventId, currentMs + this.ttlMs, this.maxEntries)
  }

  /**
   * Release an in-flight reservation after a failed dispatch so retries are accepted.
   */
  release(eventId: string): void {
    this.inFlight.delete(eventId)
  }

  /** Clear all tracked committed and in-flight entries. */
  clear(): void {
    this.entries.clear()
    this.inFlight.clear()
  }

  private pruneExpiredEntries(currentMs: number): void {
    for (const [key, expiresAt] of this.entries) {
      if (currentMs < expiresAt) continue
      this.entries.delete(key)
    }
  }
}

interface PassiveRecord extends ExpiringCacheRecord {
  readonly id: string
  readonly kind: 'msg' | 'event'
  nextSeq: number
}

/**
 * Tracks active passive reply windows (`msg_id` / `event_id`) per conversation target
 * and per message ID, allocating monotonically increasing `msg_seq` values (`1, 2, 3...`)
 * required by QQ Open Platform v2 endpoints.
 */
export class PassiveReplyTracker {
  private readonly ttlMs: number
  private readonly maxEntries: number
  private readonly now: () => number
  private readonly latestByTarget = new Map<string, PassiveRecord>()
  private readonly byMessageId = new Map<string, PassiveRecord>()

  constructor(options?: BoundedCacheOptions) {
    this.ttlMs = options?.ttlMs ?? PASSIVE_REPLY_TTL_MS
    this.maxEntries = options?.maxEntries ?? DEFAULT_PASSIVE_MAX_ENTRIES
    this.now = options?.now ?? Date.now
  }

  /**
   * Record an inbound passive `msg_id` for `targetKey` (and index by `msgId`).
   */
  recordMessage(targetKey: string, msgId: string, nowMs: number = this.now()): void {
    if (msgId.length === 0) return
    this.pruneExpired(nowMs)
    const record: PassiveRecord = {
      id: msgId,
      kind: 'msg',
      expiresAt: nowMs + this.ttlMs,
      nextSeq: INITIAL_PASSIVE_SEQ,
    }
    setBoundedMapEntry(this.latestByTarget, targetKey, record, this.maxEntries)
    setBoundedMapEntry(this.byMessageId, msgId, record, this.maxEntries)
  }

  /**
   * Record an inbound passive `event_id` (interactions, friend add, group robot add).
   */
  recordEvent(targetKey: string, eventId: string, nowMs: number = this.now()): void {
    if (eventId.length === 0) return
    this.pruneExpired(nowMs)
    const record: PassiveRecord = {
      id: eventId,
      kind: 'event',
      expiresAt: nowMs + this.ttlMs,
      nextSeq: INITIAL_PASSIVE_SEQ,
    }
    setBoundedMapEntry(this.latestByTarget, targetKey, record, this.maxEntries)
  }

  /**
   * Allocate the next passive reply token and monotonic `msg_seq` for `targetKey`.
   *
   * Prefers `preferredMessageId` when it is still inside its passive window.
   */
  allocatePassiveReply(
    targetKey: string,
    preferredMessageId?: string,
    nowMs: number = this.now(),
  ): QQPassiveReplyToken {
    this.pruneExpired(nowMs)
    const preferred =
      preferredMessageId !== undefined ? this.byMessageId.get(preferredMessageId) : undefined
    const candidate = preferred ?? this.latestByTarget.get(targetKey)
    if (candidate === undefined) return {}

    const msgSeq = candidate.nextSeq
    candidate.nextSeq += 1
    if (candidate.kind === 'event') {
      return { eventId: candidate.id, msgSeq }
    }
    return { msgId: candidate.id, msgSeq }
  }

  /**
   * Allocate the next higher `msg_seq` for an existing `msgId` (used on `40054005` retries).
   */
  nextSequenceForMessage(msgId: string, currentSeq: number): number {
    const record = this.byMessageId.get(msgId)
    const nextSeq = Math.max(currentSeq + 1, record?.nextSeq ?? 0)
    if (record !== undefined) {
      record.nextSeq = nextSeq + 1
    }
    return nextSeq
  }

  /** Clear all tracked passive tokens. */
  clear(): void {
    this.latestByTarget.clear()
    this.byMessageId.clear()
  }

  private pruneExpired(nowMs: number): void {
    pruneExpiredRecordMap(this.latestByTarget, nowMs)
    pruneExpiredRecordMap(this.byMessageId, nowMs)
  }
}

interface RefCacheEntry extends ExpiringCacheRecord {
  readonly refIdx: string
  readonly messageId: string
  readonly channelId: string
}

function buildChannelMessageKey(channelId: string, messageId: string): string {
  return `${channelId}${CHANNEL_MESSAGE_KEY_SEPARATOR}${messageId}`
}

function extractExtValue(ext: readonly string[] | undefined, prefix: string): string | undefined {
  if (ext === undefined) return undefined
  for (const entry of ext) {
    if (entry.startsWith(prefix)) {
      const value = entry.slice(prefix.length).trim()
      if (value.length > 0) return value
    }
  }
  return undefined
}

/**
 * Extract the message's own `REFIDX_*` from `message_scene.ext` (`msg_idx=`).
 */
export function extractReferenceFromExt(ext: readonly string[] | undefined): string | undefined {
  return extractExtValue(ext, MSG_IDX_PREFIX)
}

/**
 * Extract the quoted target's `REFIDX_*` from `message_scene.ext` (`ref_msg_idx=`).
 */
export function extractQuotedReferenceFromExt(
  ext: readonly string[] | undefined,
): string | undefined {
  return extractExtValue(ext, REF_MSG_IDX_PREFIX)
}

/**
 * Bounded bidirectional cache mapping `(channelId, messageId) <-> REFIDX_*`
 * for QQ v2 quote/reply correlation.
 */
export class MessageReferenceCache {
  private readonly ttlMs: number
  private readonly maxEntries: number
  private readonly now: () => number
  private readonly byMessageKey = new Map<string, RefCacheEntry>()
  private readonly byRefIdx = new Map<string, RefCacheEntry>()

  constructor(options?: BoundedCacheOptions) {
    this.ttlMs = options?.ttlMs ?? DEFAULT_REF_CACHE_TTL_MS
    this.maxEntries = options?.maxEntries ?? DEFAULT_REF_CACHE_MAX_ENTRIES
    this.now = options?.now ?? Date.now
  }

  /**
   * Store a bidirectional mapping between `(channelId, messageId)` and `refIdx`.
   */
  record(channelId: string, messageId: string, refIdx: string, nowMs: number = this.now()): void {
    if (channelId.length === 0 || messageId.length === 0 || refIdx.length === 0) return
    this.pruneExpired(nowMs)
    const entry: RefCacheEntry = {
      refIdx,
      messageId,
      channelId,
      expiresAt: nowMs + this.ttlMs,
    }
    const messageKey = buildChannelMessageKey(channelId, messageId)
    setBoundedMapEntry(this.byMessageKey, messageKey, entry, this.maxEntries)
    setBoundedMapEntry(this.byRefIdx, refIdx, entry, this.maxEntries)
  }

  /**
   * Look up the `REFIDX_*` associated with `(channelId, messageId)`.
   */
  getRefIdx(channelId: string, messageId: string, nowMs: number = this.now()): string | undefined {
    this.pruneExpired(nowMs)
    return this.byMessageKey.get(buildChannelMessageKey(channelId, messageId))?.refIdx
  }

  /**
   * Look up the local `messageId` associated with a quoted `REFIDX_*`.
   */
  getMessageId(refIdx: string, nowMs: number = this.now()): string | undefined {
    this.pruneExpired(nowMs)
    return this.byRefIdx.get(refIdx)?.messageId
  }

  /** Clear all cached reference entries. */
  clear(): void {
    this.byMessageKey.clear()
    this.byRefIdx.clear()
  }

  private pruneExpired(nowMs: number): void {
    pruneExpiredRecordMap(this.byMessageKey, nowMs)
    pruneExpiredRecordMap(this.byRefIdx, nowMs)
  }
}
