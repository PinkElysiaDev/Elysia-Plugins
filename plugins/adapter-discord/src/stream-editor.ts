/**
 * Per-message streaming `PATCH` edit throttler and content deduplicator for
 * `@elysia-ai/plugin-adapter-discord`, coalescing rapid intermediate edits within
 * `minEditIntervalMs` into a single trailing-edge `PATCH` while ensuring
 * zero-leak timer teardown on `dispose()`.
 */

import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import { DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS } from './constants.ts'
import type { SleepFn } from './types.ts'

const DEFAULT_MAX_TRACKED_MESSAGES = 512
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const ABORT_ERROR_NAME = 'AbortError'
const DEFAULT_ABORT_MESSAGE = 'Discord streaming edit aborted'

/**
 * Configuration options accepted by {@link DiscordStreamEditor}.
 */
export interface DiscordStreamEditorOptions {
  /** Minimum interval in milliseconds between consecutive `PATCH` edits to the same message. */
  readonly minIntervalMs?: number
  /** Maximum tracked message states kept in memory before FIFO eviction (defaults to `512`). */
  readonly maxTrackedMessages?: number
  /** Injectable monotonic clock provider for deterministic tests (defaults to `Date.now`). */
  readonly now?: () => number
  /** Optional injectable sleep override used by deterministic clock-advancing unit tests. */
  readonly sleep?: SleepFn
}

interface EditWaiter {
  readonly resolve: (isApplied: boolean) => void
  readonly reject: (error: unknown) => void
  readonly detachAbort: () => void
}

interface PendingEditBatch {
  signature: string
  executeEdit: (signal?: AbortSignal) => Promise<void>
  readonly waiters: EditWaiter[]
}

interface MessageEditState {
  lastCommittedSignature: string | null
  lastEditAt: number
  inFlightPromise: Promise<void> | null
  pendingBatch: PendingEditBatch | null
  timer: ReturnType<typeof setTimeout> | null
  sleepAbortController: AbortController | null
}

function createDisposedError(): Error {
  return createProtocolError({
    code: ProtocolErrorCode.BOT_OFFLINE,
    message: 'Discord stream editor disposed',
    httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
    retryable: true,
  })
}

/**
 * Build a stable cache key for per-message Discord edit throttling and deduplication.
 *
 * @param channelId - Discord REST channel or thread snowflake ID.
 * @param messageId - Discord message snowflake ID.
 * @returns Composite `<channelId>:<messageId>` key.
 */
export function buildDiscordMessageKey(channelId: string, messageId: string): string {
  return `${channelId}:${messageId}`
}

/**
 * Coordinates payload deduplication and trailing-edge frequency throttling for
 * Discord in-place streaming `PATCH /channels/:id/messages/:msgId` edits.
 */
export class DiscordStreamEditor {
  private readonly minIntervalMs: number
  private readonly maxTrackedMessages: number
  private readonly now: () => number
  private readonly sleep: SleepFn | undefined
  private readonly states = new Map<string, MessageEditState>()
  private isDisposed = false

  /**
   * Construct a {@link DiscordStreamEditor}.
   *
   * @param options - Minimum edit interval, cache capacity, and optional clock/sleep seams.
   */
  constructor(options: DiscordStreamEditorOptions = {}) {
    this.minIntervalMs = Math.max(0, options.minIntervalMs ?? DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS)
    this.maxTrackedMessages = Math.max(
      1,
      options.maxTrackedMessages ?? DEFAULT_MAX_TRACKED_MESSAGES,
    )
    this.now = options.now ?? (() => Date.now())
    this.sleep = options.sleep
  }

  /**
   * Seed the initial rendered payload signature for a newly sent message so immediate
   * redundant `editMessage` calls with identical payloads are skipped without hitting REST.
   *
   * @param messageKey - Key returned by {@link buildDiscordMessageKey}.
   * @param signature - Canonical payload signature of the sent message.
   */
  recordInitialContent(messageKey: string, signature: string): void {
    if (this.isDisposed) return
    const state = this.getOrCreateState(messageKey)
    state.lastCommittedSignature = signature
  }

  /**
   * Schedule an in-place Discord message edit with payload deduplication and
   * trailing-edge coalescing within `minIntervalMs`.
   *
   * @param messageKey - Key returned by {@link buildDiscordMessageKey}.
   * @param signature - Canonical payload signature for deduplication.
   * @param executeEdit - Callback dispatching the Discord `PATCH` request.
   * @param signal - Optional cancellation signal aborting this waiter.
   * @returns `true` if a `PATCH` was dispatched, or `false` if skipped as unchanged.
   */
  scheduleEdit(
    messageKey: string,
    signature: string,
    executeEdit: (signal?: AbortSignal) => Promise<void>,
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
      return this.runImmediateEdit(messageKey, state, signature, executeEdit, signal)
    }

    return this.enqueueCoalescedEdit(messageKey, state, signature, executeEdit, signal)
  }

  /**
   * Remove tracked state and cancel any pending edit timer for a deleted message.
   *
   * @param messageKey - Key returned by {@link buildDiscordMessageKey}.
   */
  evictMessage(messageKey: string): void {
    const state = this.states.get(messageKey)
    if (state === undefined) return
    this.clearStateTimer(state)
    this.rejectPendingWaiters(state, createDisposedError())
    this.states.delete(messageKey)
  }

  /**
   * Cancel all pending edit timers and reject waiting callers during bot/adapter shutdown.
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
      sleepAbortController: null,
    }
    this.states.set(messageKey, created)
    return created
  }

  private evictOldestIfFull(): void {
    if (this.states.size < this.maxTrackedMessages) return
    for (const [key, state] of this.states) {
      if (
        state.inFlightPromise === null &&
        state.pendingBatch === null &&
        state.timer === null &&
        state.sleepAbortController === null
      ) {
        this.states.delete(key)
        return
      }
    }
  }

  private async runImmediateEdit(
    messageKey: string,
    state: MessageEditState,
    signature: string,
    executeEdit: (signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal,
  ): Promise<boolean> {
    state.lastEditAt = this.now()
    const task = executeEdit(signal)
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
    executeEdit: (signal?: AbortSignal) => Promise<void>,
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
    if (state.timer !== null || state.sleepAbortController !== null) return

    const remainingMs = Math.max(0, this.minIntervalMs - (this.now() - state.lastEditAt))
    if (this.sleep !== undefined) {
      const controller = new AbortController()
      state.sleepAbortController = controller
      void this.sleep(remainingMs, controller.signal).then(
        () => {
          if (state.sleepAbortController === controller) {
            state.sleepAbortController = null
          }
          if (!controller.signal.aborted && !this.isDisposed) {
            void this.flushPendingBatch(messageKey, state)
          }
        },
        () => {
          if (state.sleepAbortController === controller) {
            state.sleepAbortController = null
          }
        },
      )
      return
    }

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
    const task = batch.executeEdit(undefined)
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
    if (state.sleepAbortController !== null) {
      state.sleepAbortController.abort()
      state.sleepAbortController = null
    }
  }
}
