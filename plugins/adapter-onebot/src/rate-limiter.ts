/**
 * Per-guild isolated token-bucket outbound rate limiter and exponential risk-control
 * cooldown tracker for OneBot 11 (`3 msg/s`, `burst: 5`, `10s -> 30s -> 60s` backoff).
 */

import { type ChannelTarget, createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import {
  DEFAULT_BURST,
  DEFAULT_MAX_QUEUE_PER_GUILD,
  DEFAULT_RATE_PER_SEC,
  DEFAULT_RISK_BACKOFF_BASE_MS,
  DEFAULT_RISK_BACKOFF_MAX_MS,
  type OneBotRateLimitConfig,
} from './config.ts'

const MS_PER_SECOND = 1_000
const RISK_BACKOFF_MULTIPLIER = 3
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const ABORT_ERROR_NAME = 'AbortError'
const DEFAULT_ABORT_MESSAGE = 'Rate limit wait aborted'
const GUILD_BUCKET_PREFIX = 'guild:'
const DIRECT_BUCKET_PREFIX = 'dm:'

/**
 * Configuration accepted by {@link OneBotGuildRateLimiter}.
 */
export interface GuildRateLimiterOptions extends Partial<OneBotRateLimitConfig> {
  /** Optional monotonic clock provider for deterministic unit tests (defaults to `Date.now`). */
  readonly now?: () => number
}

interface QueuedPermitWaiter {
  readonly resolve: () => void
  readonly reject: (error: unknown) => void
  readonly detachAbort: () => void
}

interface GuildBucketState {
  tokens: number
  lastRefillAt: number
  cooldownUntil: number
  riskStrikeCount: number
  drainTimer: ReturnType<typeof setTimeout> | null
  readonly queue: QueuedPermitWaiter[]
}

function assertPositiveFinite(name: string, value: number): number {
  if (!Number.isFinite(value) || value <= 0) {
    throw createProtocolError({
      code: ProtocolErrorCode.RATE_LIMITED,
      message: `Rate limiter option "${name}" must be a positive finite number (received ${String(value)})`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
    })
  }
  return value
}

function createRateLimitedError(bucketKey: string, retryAfterMs: number, reason: string): Error {
  return createProtocolError({
    code: ProtocolErrorCode.RATE_LIMITED,
    message: `OneBot outbound rate limit triggered for ${bucketKey}: ${reason}`,
    httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
    retryable: true,
    details: { bucketKey, retryAfterMs: Math.max(1, Math.ceil(retryAfterMs)), reason },
  })
}

/**
 * Compute the isolated rate-limit bucket key for a {@link ChannelTarget}.
 *
 * Group conversations isolate by `guild:<guildId>` while direct chats isolate by
 * `dm:<channelId>` so traffic spikes in one group never delay another.
 *
 * @param target - Validated outbound {@link ChannelTarget}.
 * @returns Stable bucket identifier.
 */
export function resolveRateLimitBucketKey(target: ChannelTarget): string {
  if (target.isDirect) {
    return `${DIRECT_BUCKET_PREFIX}${target.channelId}`
  }
  return `${GUILD_BUCKET_PREFIX}${target.guildId ?? target.channelId}`
}

/**
 * Isolated per-guild token bucket limiter with `AbortSignal`-aware queueing,
 * overflow rejection, and exponential QQ risk-control cooldown backoff.
 */
export class OneBotGuildRateLimiter {
  private readonly ratePerSec: number
  private readonly burst: number
  private readonly maxQueuePerGuild: number
  private readonly riskBackoffBaseMs: number
  private readonly riskBackoffMaxMs: number
  private readonly now: () => number
  private readonly buckets = new Map<string, GuildBucketState>()

  /**
   * Construct a new {@link OneBotGuildRateLimiter}.
   *
   * @param options - Optional rate, burst, queue cap, backoff, and clock overrides.
   */
  constructor(options: GuildRateLimiterOptions = {}) {
    this.ratePerSec = assertPositiveFinite('ratePerSec', options.ratePerSec ?? DEFAULT_RATE_PER_SEC)
    this.burst = assertPositiveFinite('burst', options.burst ?? DEFAULT_BURST)
    this.maxQueuePerGuild = assertPositiveFinite(
      'maxQueuePerGuild',
      options.maxQueuePerGuild ?? DEFAULT_MAX_QUEUE_PER_GUILD,
    )
    this.riskBackoffBaseMs = assertPositiveFinite(
      'riskBackoffBaseMs',
      options.riskBackoffBaseMs ?? DEFAULT_RISK_BACKOFF_BASE_MS,
    )
    const validatedMaxMs = assertPositiveFinite(
      'riskBackoffMaxMs',
      options.riskBackoffMaxMs ?? DEFAULT_RISK_BACKOFF_MAX_MS,
    )
    this.riskBackoffMaxMs = Math.max(this.riskBackoffBaseMs, validatedMaxMs)
    this.now = options.now ?? (() => Date.now())
  }

  /**
   * Acquire a single outbound send permit for `bucketKey`, waiting in FIFO order when
   * burst tokens are exhausted or failing fast during risk-control cooldown / overflow.
   *
   * @param bucketKey - Bucket key produced by {@link resolveRateLimitBucketKey}.
   * @param signal - Optional cancellation signal immediately removing queued waiters.
   */
  async acquire(bucketKey: string, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted()
    const bucket = this.getOrCreateBucket(bucketKey)
    const currentMs = this.now()

    if (bucket.cooldownUntil > currentMs) {
      throw createRateLimitedError(bucketKey, bucket.cooldownUntil - currentMs, 'risk-cooldown')
    }

    this.refillTokens(bucket, currentMs)
    if (bucket.queue.length === 0 && bucket.tokens >= 1) {
      bucket.tokens -= 1
      return
    }

    if (bucket.queue.length >= this.maxQueuePerGuild) {
      const retryAfterMs = this.computeNextTokenDelayMs(bucket)
      throw createRateLimitedError(bucketKey, retryAfterMs, 'queue-overflow')
    }

    return this.enqueueWaiter(bucketKey, bucket, signal)
  }

  /**
   * Record a platform risk-control / `retcode: 1200` rejection for `bucketKey`,
   * entering an exponentially growing cooldown window (`10s -> 30s -> 60s`) and
   * fast-failing queued sends for that bucket.
   *
   * @param bucketKey - Bucket identifier impacted by risk control.
   * @returns Computed cooldown duration in milliseconds.
   */
  recordRiskControl(bucketKey: string): number {
    const bucket = this.getOrCreateBucket(bucketKey)
    const cooldownMs = Math.min(
      this.riskBackoffMaxMs,
      Math.round(this.riskBackoffBaseMs * RISK_BACKOFF_MULTIPLIER ** bucket.riskStrikeCount),
    )
    bucket.riskStrikeCount += 1
    bucket.cooldownUntil = this.now() + cooldownMs
    this.clearBucketTimer(bucket)

    const queuedWaiters = bucket.queue.splice(0, bucket.queue.length)
    const cooldownError = createRateLimitedError(bucketKey, cooldownMs, 'risk-cooldown')
    for (const waiter of queuedWaiters) {
      waiter.detachAbort()
      waiter.reject(cooldownError)
    }
    return cooldownMs
  }

  /**
   * Reset consecutive risk-control strikes for `bucketKey` after a healthy send.
   *
   * @param bucketKey - Bucket identifier that succeeded.
   */
  recordSuccess(bucketKey: string): void {
    const bucket = this.buckets.get(bucketKey)
    if (bucket !== undefined && bucket.cooldownUntil <= this.now()) {
      bucket.riskStrikeCount = 0
    }
  }

  /**
   * Inspect remaining cooldown duration in milliseconds for `bucketKey` (`0` if clear).
   *
   * @param bucketKey - Bucket identifier.
   * @returns Remaining cooldown milliseconds (`0` when not cooling down).
   */
  getCooldownRemainingMs(bucketKey: string): number {
    const bucket = this.buckets.get(bucketKey)
    if (bucket === undefined) return 0
    return Math.max(0, bucket.cooldownUntil - this.now())
  }

  /**
   * Cancel all drain timers and reject every queued waiter with `PROTO_BOT_OFFLINE`.
   */
  dispose(): void {
    const offlineError = createProtocolError({
      code: ProtocolErrorCode.BOT_OFFLINE,
      message: 'OneBot guild rate limiter disposed',
      httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
      retryable: true,
    })

    for (const bucket of this.buckets.values()) {
      this.clearBucketTimer(bucket)
      const waiters = bucket.queue.splice(0, bucket.queue.length)
      for (const waiter of waiters) {
        waiter.detachAbort()
        waiter.reject(offlineError)
      }
    }
    this.buckets.clear()
  }

  private getOrCreateBucket(bucketKey: string): GuildBucketState {
    const existing = this.buckets.get(bucketKey)
    if (existing !== undefined) return existing
    const created: GuildBucketState = {
      tokens: this.burst,
      lastRefillAt: this.now(),
      cooldownUntil: 0,
      riskStrikeCount: 0,
      drainTimer: null,
      queue: [],
    }
    this.buckets.set(bucketKey, created)
    return created
  }

  private refillTokens(bucket: GuildBucketState, currentMs: number): void {
    const elapsedMs = Math.max(0, currentMs - bucket.lastRefillAt)
    if (elapsedMs === 0) return
    const gainedTokens = (elapsedMs / MS_PER_SECOND) * this.ratePerSec
    bucket.tokens = Math.min(this.burst, bucket.tokens + gainedTokens)
    bucket.lastRefillAt = currentMs
  }

  private computeNextTokenDelayMs(bucket: GuildBucketState): number {
    const deficit = Math.max(0, 1 - bucket.tokens)
    return Math.max(1, Math.ceil((deficit / this.ratePerSec) * MS_PER_SECOND))
  }

  private enqueueWaiter(
    bucketKey: string,
    bucket: GuildBucketState,
    signal?: AbortSignal,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const waiter: QueuedPermitWaiter = {
        resolve,
        reject,
        detachAbort: () => {
          signal?.removeEventListener('abort', onAbort)
        },
      }
      const onAbort = (): void => {
        const index = bucket.queue.indexOf(waiter)
        if (index >= 0) bucket.queue.splice(index, 1)
        if (bucket.queue.length === 0) this.clearBucketTimer(bucket)
        reject(signal?.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME))
      }

      signal?.addEventListener('abort', onAbort, { once: true })
      bucket.queue.push(waiter)
      this.scheduleDrain(bucketKey, bucket)
    })
  }

  private scheduleDrain(bucketKey: string, bucket: GuildBucketState): void {
    if (bucket.drainTimer !== null || bucket.queue.length === 0) return
    const delayMs = this.computeNextTokenDelayMs(bucket)
    bucket.drainTimer = setTimeout(() => {
      bucket.drainTimer = null
      this.drainBucket(bucketKey, bucket)
    }, delayMs)
    bucket.drainTimer.unref?.()
  }

  private drainBucket(bucketKey: string, bucket: GuildBucketState): void {
    const currentMs = this.now()
    if (bucket.cooldownUntil > currentMs) return
    this.refillTokens(bucket, currentMs)

    while (bucket.queue.length > 0 && bucket.tokens >= 1) {
      const waiter = bucket.queue.shift()
      if (waiter === undefined) break
      bucket.tokens -= 1
      waiter.detachAbort()
      waiter.resolve()
    }

    if (bucket.queue.length > 0) {
      this.scheduleDrain(bucketKey, bucket)
    }
  }

  private clearBucketTimer(bucket: GuildBucketState): void {
    if (bucket.drainTimer !== null) {
      clearTimeout(bucket.drainTimer)
      bucket.drainTimer = null
    }
  }
}
