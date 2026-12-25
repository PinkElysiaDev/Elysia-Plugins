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
const NOT_FOUND_INDEX = -1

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

/** Callback invoking Telegram `editMessageText` with a batch-scoped abort signal. */
export type TelegramEditExecutor = (signal: AbortSignal) => Promise<void>

interface EditWaiter {
  readonly signature: string
  readonly executeEdit: TelegramEditExecutor
  readonly resolve: (isApplied: boolean) => void
  readonly reject: (error: unknown) => void
  readonly detachAbort: () => void
}

interface PendingEditBatch {
  readonly waiters: EditWaiter[]
}

interface InFlightEditBatch {
  readonly controller: AbortController
  readonly waiters: EditWaiter[]
}

interface MessageEditState {
  lastCommittedSignature: string | null
  lastEditAt: number
  inFlight: InFlightEditBatch | null
  pendingBatch: PendingEditBatch | null
  timer: ReturnType<typeof setTimeout> | null
}

function createAbortError(signal?: AbortSignal): unknown {
  return signal?.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME)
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
    executeEdit: TelegramEditExecutor,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (this.isDisposed) {
      return Promise.reject(createDisposedError())
    }
    if (signal?.aborted) {
      return Promise.reject(createAbortError(signal))
    }

    const state = this.getOrCreateState(messageKey)
    const isIdle = state.inFlight === null && state.pendingBatch === null
    if (isIdle && state.lastCommittedSignature === signature) {
      return Promise.resolve(false)
    }

    const elapsedMs = this.now() - state.lastEditAt
    if (isIdle && elapsedMs >= this.minIntervalMs) {
      return this.runImmediateEdit(messageKey, state, signature, executeEdit, signal)
    }

    return this.enqueueCoalescedEdit(messageKey, state, signature, executeEdit, signal)
  }

  /**
   * Remove tracked state and cancel any pending or in-flight edit for a deleted message.
   *
   * @param messageKey - Key returned by {@link buildTelegramMessageKey}.
   */
  evictMessage(messageKey: string): void {
    const state = this.states.get(messageKey)
    if (state === undefined) return
    this.cancelStateBatches(state, createDisposedError())
    this.states.delete(messageKey)
  }

  /**
   * Cancel all pending edit timers and reject waiting callers during adapter shutdown.
   */
  dispose(): void {
    this.isDisposed = true
    const error = createDisposedError()
    for (const state of this.states.values()) {
      this.cancelStateBatches(state, error)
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
      inFlight: null,
      pendingBatch: null,
      timer: null,
    }
    this.states.set(messageKey, created)
    return created
  }

  private evictOldestIfFull(): void {
    if (this.states.size < this.maxTrackedMessages) return
    for (const [key, state] of this.states) {
      if (state.inFlight === null && state.pendingBatch === null && state.timer === null) {
        this.states.delete(key)
        return
      }
    }
  }

  private createWaiter(
    state: MessageEditState,
    signature: string,
    executeEdit: TelegramEditExecutor,
    signal: AbortSignal | undefined,
    resolve: (isApplied: boolean) => void,
    reject: (error: unknown) => void,
  ): EditWaiter {
    const waiter: EditWaiter = {
      signature,
      executeEdit,
      resolve,
      reject,
      detachAbort: () => {
        signal?.removeEventListener('abort', onAbort)
      },
    }
    const onAbort = (): void => {
      this.handleWaiterAbort(state, waiter, signal)
    }
    signal?.addEventListener('abort', onAbort, { once: true })
    return waiter
  }

  private handleWaiterAbort(
    state: MessageEditState,
    waiter: EditWaiter,
    signal: AbortSignal | undefined,
  ): void {
    const reason = createAbortError(signal)
    const pendingIndex = state.pendingBatch?.waiters.indexOf(waiter) ?? NOT_FOUND_INDEX
    if (state.pendingBatch !== null && pendingIndex >= 0) {
      state.pendingBatch.waiters.splice(pendingIndex, 1)
      if (state.pendingBatch.waiters.length === 0) {
        state.pendingBatch = null
        this.clearStateTimer(state)
      }
      waiter.reject(reason)
      return
    }
    const inFlightIndex = state.inFlight?.waiters.indexOf(waiter) ?? NOT_FOUND_INDEX
    if (state.inFlight !== null && inFlightIndex >= 0) {
      state.inFlight.waiters.splice(inFlightIndex, 1)
      // Cancel the shared in-flight request only once every awaiting caller has aborted.
      if (state.inFlight.waiters.length === 0) {
        state.inFlight.controller.abort(reason)
      }
      waiter.reject(reason)
    }
  }

  private runImmediateEdit(
    messageKey: string,
    state: MessageEditState,
    signature: string,
    executeEdit: TelegramEditExecutor,
    signal?: AbortSignal,
  ): Promise<boolean> {
    return new Promise<boolean>((resolve, reject) => {
      const waiter = this.createWaiter(state, signature, executeEdit, signal, resolve, reject)
      this.executeInFlightBatch(messageKey, state, waiter, [waiter])
    })
  }

  private enqueueCoalescedEdit(
    messageKey: string,
    state: MessageEditState,
    signature: string,
    executeEdit: TelegramEditExecutor,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (state.pendingBatch === null) {
      state.pendingBatch = { waiters: [] }
    }
    const batch = state.pendingBatch
    const promise = new Promise<boolean>((resolve, reject) => {
      const waiter = this.createWaiter(state, signature, executeEdit, signal, resolve, reject)
      batch.waiters.push(waiter)
    })

    this.schedulePendingFlushIfNeeded(messageKey, state)
    return promise
  }

  private schedulePendingFlushIfNeeded(messageKey: string, state: MessageEditState): void {
    if (
      this.isDisposed ||
      state.inFlight !== null ||
      state.pendingBatch === null ||
      state.timer !== null
    ) {
      return
    }

    const remainingMs = Math.max(0, this.minIntervalMs - (this.now() - state.lastEditAt))
    state.timer = setTimeout(() => {
      state.timer = null
      this.flushPendingBatch(messageKey, state)
    }, remainingMs)
    state.timer.unref?.()
  }

  private flushPendingBatch(messageKey: string, state: MessageEditState): void {
    const batch = state.pendingBatch
    state.pendingBatch = null
    // Pick the newest remaining un-aborted waiter so an aborted trailing caller never poisons the batch.
    const latestWaiter = batch?.waiters.at(-1)
    if (batch === null || latestWaiter === undefined) return
    if (state.lastCommittedSignature === latestWaiter.signature) {
      this.resolveWaiters(batch.waiters, false)
      return
    }
    this.executeInFlightBatch(messageKey, state, latestWaiter, batch.waiters)
  }

  private executeInFlightBatch(
    messageKey: string,
    state: MessageEditState,
    latestWaiter: EditWaiter,
    waiters: EditWaiter[],
  ): void {
    const controller = new AbortController()
    let task: Promise<void>
    try {
      task = latestWaiter.executeEdit(controller.signal)
    } catch (error: unknown) {
      this.rejectWaiters(waiters, error)
      return
    }
    const inFlight: InFlightEditBatch = { controller, waiters }
    state.inFlight = inFlight
    state.lastEditAt = this.now()
    void this.settleInFlightBatch(messageKey, state, inFlight, latestWaiter.signature, task)
  }

  private async settleInFlightBatch(
    messageKey: string,
    state: MessageEditState,
    inFlight: InFlightEditBatch,
    signature: string,
    task: Promise<void>,
  ): Promise<void> {
    try {
      await task
      state.lastCommittedSignature = signature
      this.resolveWaiters(inFlight.waiters, true)
    } catch (error: unknown) {
      this.rejectWaiters(inFlight.waiters, error)
    } finally {
      state.lastEditAt = this.now()
      state.inFlight = null
      this.schedulePendingFlushIfNeeded(messageKey, state)
    }
  }

  private cancelStateBatches(state: MessageEditState, error: unknown): void {
    this.clearStateTimer(state)
    this.rejectPendingWaiters(state, error)
    if (state.inFlight !== null) {
      const inFlight = state.inFlight
      state.inFlight = null
      inFlight.controller.abort(error)
      this.rejectWaiters(inFlight.waiters, error)
    }
  }

  private settleWaiters(waiters: EditWaiter[], settle: (waiter: EditWaiter) => void): void {
    for (const waiter of waiters.splice(0, waiters.length)) {
      waiter.detachAbort()
      settle(waiter)
    }
  }

  private resolveWaiters(waiters: EditWaiter[], isApplied: boolean): void {
    this.settleWaiters(waiters, (waiter) => waiter.resolve(isApplied))
  }

  private rejectWaiters(waiters: EditWaiter[], error: unknown): void {
    this.settleWaiters(waiters, (waiter) => waiter.reject(error))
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
