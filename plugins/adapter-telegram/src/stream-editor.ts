/**
 * Per-message streaming `editMessageText` throttler and content deduplicator
 * preventing Telegram `400 message is not modified` errors and `429 retry_after`
 * rate-limit storms while preserving trailing-edge final output.
 */

import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import { TELEGRAM_MIN_EDIT_INTERVAL_MS } from './config.ts'

const DEFAULT_MAX_TRACKED_MESSAGES = 512
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const ABORT_ERROR_NAME = 'AbortError'
const DEFAULT_ABORT_MESSAGE = 'Telegram streaming edit aborted'

/**
 * Configuration options accepted by {@link TelegramEditThrottler}.
 */
export interface TelegramEditThrottlerOptions {
  /** Minimum interval in milliseconds between consecutive edits to the same message. */
  readonly minIntervalMs?: number
  /** Maximum tracked message states kept in memory before FIFO eviction (defaults to `512`). */
  readonly maxTrackedMessages?: number
  /** Injectable monotonic clock provider for deterministic tests (defaults to `Date.now`). */
  readonly now?: () => number
}

interface EditWaiter {
  readonly resolve: (isApplied: boolean) => void
  readonly reject: (error: unknown) => void
  readonly detachAbort: () => void
}

interface PendingEditBatch {
  signature: string
  executeEdit: () => Promise<void>
  readonly waiters: EditWaiter[]
}

interface MessageEditState {
  lastCommittedSignature: string | null
  lastEditAt: number
  inFlightPromise: Promise<void> | null
  pendingBatch: PendingEditBatch | null
  timer: ReturnType<typeof setTimeout> | null
}

function createDisposedError(): Error {
  return createProtocolError({
    code: ProtocolErrorCode.BOT_OFFLINE,
    message: 'Telegram edit throttler disposed',
    httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
    retryable: true,
  })
}

/**
 * Build a stable cache key for per-message edit throttling and content deduplication.
 *
 * @param chatId - Telegram destination `chat_id`.
 * @param messageId - Telegram numeric or string `message_id`.
 * @returns Composite `<chatId>:<messageId>` key.
 */
export function buildTelegramMessageKey(chatId: string, messageId: string): string {
  return `${chatId}:${messageId}`
}

/**
 * Coordinates content deduplication and trailing-edge frequency throttling for
 * Telegram in-place streaming `editMessageText` calls.
 */
export class TelegramEditThrottler {
  private readonly minIntervalMs: number
  private readonly maxTrackedMessages: number
  private readonly now: () => number
  private readonly states = new Map<string, MessageEditState>()
  private isDisposed = false

  /**
   * Construct a {@link TelegramEditThrottler}.
   *
   * @param options - Minimum edit interval, cache capacity, and clock override.
   */
  constructor(options: TelegramEditThrottlerOptions = {}) {
    this.minIntervalMs = Math.max(0, options.minIntervalMs ?? TELEGRAM_MIN_EDIT_INTERVAL_MS)
    this.maxTrackedMessages = Math.max(
      1,
      options.maxTrackedMessages ?? DEFAULT_MAX_TRACKED_MESSAGES,
    )
    this.now = options.now ?? (() => Date.now())
  }

  /**
   * Seed the initial rendered payload signature for a newly sent message so immediate
   * redundant edits with identical text are skipped without hitting Telegram's API.
   *
   * @param messageKey - Key returned by {@link buildTelegramMessageKey}.
   * @param signature - Canonical payload signature of the sent message.
   */
  recordInitialContent(messageKey: string, signature: string): void {
    if (this.isDisposed) return
    const state = this.getOrCreateState(messageKey)
    state.lastCommittedSignature = signature
  }

  /**
   * Schedule an in-place message edit with deduplication and trailing-edge coalescing.
   *
   * @param messageKey - Key returned by {@link buildTelegramMessageKey}.
   * @param signature - Canonical payload signature for deduplication.
   * @param executeEdit - Callback invoking Telegram `editMessageText`.
   * @param signal - Optional cancellation signal aborting this waiter.
   * @returns `true` if an edit was dispatched, or `false` if skipped as unchanged.
   */
  scheduleEdit(
    messageKey: string,
    signature: string,
    executeEdit: () => Promise<void>,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (this.isDisposed) {
      return Promise.reject(createDisposedError())
    }
    if (signal?.aborted) {
      return Promise.reject(
        signal.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME),
      )
    }

    const state = this.getOrCreateState(messageKey)
    if (
      state.inFlightPromise === null &&
      state.pendingBatch === null &&
      state.lastCommittedSignature === signature
    ) {
      return Promise.resolve(false)
    }

    const elapsedMs = this.now() - state.lastEditAt
    if (
      state.inFlightPromise === null &&
      state.pendingBatch === null &&
      elapsedMs >= this.minIntervalMs
    ) {
      return this.runImmediateEdit(messageKey, state, signature, executeEdit)
    }

    return this.enqueueCoalescedEdit(messageKey, state, signature, executeEdit, signal)
  }

  /**
   * Remove tracked state and cancel any pending edit timer for a deleted message.
   *
   * @param messageKey - Key returned by {@link buildTelegramMessageKey}.
   */
  evictMessage(messageKey: string): void {
    const state = this.states.get(messageKey)
    if (state === undefined) return
    this.clearStateTimer(state)
    this.rejectPendingWaiters(state, createDisposedError())
    this.states.delete(messageKey)
  }

  /**
   * Cancel all pending edit timers and reject waiting callers during adapter shutdown.
   */
  dispose(): void {
    this.isDisposed = true
    const error = createDisposedError()
    for (const state of this.states.values()) {
      this.clearStateTimer(state)
      this.rejectPendingWaiters(state, error)
    }
    this.states.clear()
  }

  private getOrCreateState(messageKey: string): MessageEditState {
    const existing = this.states.get(messageKey)
    if (existing !== undefined) return existing
    this.evictOldestIfFull()
    const created: MessageEditState = {
      lastCommittedSignature: null,
      lastEditAt: Number.NEGATIVE_INFINITY,
      inFlightPromise: null,
      pendingBatch: null,
      timer: null,
    }
    this.states.set(messageKey, created)
    return created
  }

  private evictOldestIfFull(): void {
    if (this.states.size < this.maxTrackedMessages) return
    for (const [key, state] of this.states) {
      if (state.inFlightPromise === null && state.pendingBatch === null && state.timer === null) {
        this.states.delete(key)
        return
      }
    }
  }

  private async runImmediateEdit(
    messageKey: string,
    state: MessageEditState,
    signature: string,
    executeEdit: () => Promise<void>,
  ): Promise<boolean> {
    state.lastEditAt = this.now()
    const task = executeEdit()
    state.inFlightPromise = task.catch(() => undefined)
    try {
      await task
      state.lastCommittedSignature = signature
      return true
    } finally {
      state.lastEditAt = this.now()
      state.inFlightPromise = null
      this.schedulePendingFlushIfNeeded(messageKey, state)
    }
  }

  private enqueueCoalescedEdit(
    messageKey: string,
    state: MessageEditState,
    signature: string,
    executeEdit: () => Promise<void>,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (state.pendingBatch === null) {
      state.pendingBatch = { signature, executeEdit, waiters: [] }
    } else {
      state.pendingBatch.signature = signature
      state.pendingBatch.executeEdit = executeEdit
    }
    const batch = state.pendingBatch

    const promise = new Promise<boolean>((resolve, reject) => {
      const waiter: EditWaiter = {
        resolve,
        reject,
        detachAbort: () => {
          signal?.removeEventListener('abort', onAbort)
        },
      }
      const onAbort = (): void => {
        const index = batch.waiters.indexOf(waiter)
        if (index >= 0) batch.waiters.splice(index, 1)
        if (batch.waiters.length === 0 && state.pendingBatch === batch) {
          state.pendingBatch = null
          this.clearStateTimer(state)
        }
        reject(signal?.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME))
      }
      signal?.addEventListener('abort', onAbort, { once: true })
      batch.waiters.push(waiter)
    })

    this.schedulePendingFlushIfNeeded(messageKey, state)
    return promise
  }

  private schedulePendingFlushIfNeeded(messageKey: string, state: MessageEditState): void {
    if (this.isDisposed || state.inFlightPromise !== null || state.pendingBatch === null) return
    if (state.timer !== null) return

    const remainingMs = Math.max(0, this.minIntervalMs - (this.now() - state.lastEditAt))
    state.timer = setTimeout(() => {
      state.timer = null
      void this.flushPendingBatch(messageKey, state)
    }, remainingMs)
    state.timer.unref?.()
  }

  private async flushPendingBatch(messageKey: string, state: MessageEditState): Promise<void> {
    const batch = state.pendingBatch
    state.pendingBatch = null
    if (batch === null || batch.waiters.length === 0) return

    if (state.lastCommittedSignature === batch.signature) {
      this.resolveWaiters(batch.waiters, false)
      return
    }

    state.lastEditAt = this.now()
    const task = batch.executeEdit()
    state.inFlightPromise = task.catch(() => undefined)
    try {
      await task
      state.lastCommittedSignature = batch.signature
      this.resolveWaiters(batch.waiters, true)
    } catch (error: unknown) {
      this.rejectWaiters(batch.waiters, error)
    } finally {
      state.lastEditAt = this.now()
      state.inFlightPromise = null
      this.schedulePendingFlushIfNeeded(messageKey, state)
    }
  }

  private resolveWaiters(waiters: EditWaiter[], isApplied: boolean): void {
    for (const waiter of waiters.splice(0, waiters.length)) {
      waiter.detachAbort()
      waiter.resolve(isApplied)
    }
  }

  private rejectWaiters(waiters: EditWaiter[], error: unknown): void {
    for (const waiter of waiters.splice(0, waiters.length)) {
      waiter.detachAbort()
      waiter.reject(error)
    }
  }

  private rejectPendingWaiters(state: MessageEditState, error: unknown): void {
    if (state.pendingBatch === null) return
    const batch = state.pendingBatch
    state.pendingBatch = null
    this.rejectWaiters(batch.waiters, error)
  }

  private clearStateTimer(state: MessageEditState): void {
    if (state.timer !== null) {
      clearTimeout(state.timer)
      state.timer = null
    }
  }
}
