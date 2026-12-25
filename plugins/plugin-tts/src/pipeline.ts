/**
 * Sentence-level parallel pre-synthesis queue and strict in-order `voice` bus playback
 * pipeline with generation-fenced barge-in (`interrupt: true`) cancellation.
 */

import { randomUUID } from 'node:crypto'
import { realpath } from 'node:fs/promises'
import { pathToFileURL } from 'node:url'
import { computeExponentialBackoffMs, ElysiaError, sleepWithAbort } from '@elysia-ai/kernel'
import { computeChannelCacheFingerprint, computeTtsCacheKey, type TtsDiskCache } from './cache.ts'
import {
  createTtsError,
  DEFAULT_MIN_SEGMENT_PLAYBACK_MS,
  DEFAULT_SYNTHESIS_MAX_RETRIES,
  MAX_SEGMENT_PLAYBACK_MS,
  MIN_SPEECH_SPEED,
  type TtsAudioFormat,
  type TtsChannelKind,
  type TtsChannelRecord,
  TtsErrorCode,
  type TtsUtteranceEndedEvent,
  TtsUtteranceEndReason,
  type TtsUtteranceStartedEvent,
} from './config.ts'
import type { TtsDriver, TtsDriverRuntimeContext, TtsSynthesisResult } from './drivers/types.ts'

const UTTERANCE_ID_PREFIX = 'tts_'
const AUDIO_VOICE_BUS = 'voice' as const
const AUDIO_ENDED_REASON_STOPPED = 'stopped' as const
const AUDIO_ENDED_REASON_ERROR = 'error' as const
const ESTIMATED_MS_PER_CHAR = 350
const WATCHDOG_DURATION_MULTIPLIER = 3
const DEFAULT_SYNTHESIS_RETRY_BASE_MS = 200
const DEFAULT_SYNTHESIS_RETRY_MAX_MS = 2_000
const MIN_WATCHDOG_MS = 1
const DEFAULT_EXECUTOR_DISCONNECT_MESSAGE = 'Audio executor disconnected during voice playback'
const ERROR_ACTION_SKIP_SENTENCE = 'skip-failed-sentence'
const ERROR_ACTION_SYNTHESIS_RETRY = 'synthesis-retry'
const ERROR_ACTION_EXECUTOR_ERROR = 'executor-error'
const ERROR_ACTION_WATCHDOG_TIMEOUT = 'playback-watchdog-timeout'
const ERROR_ACTION_STOP_VOICE_BUS = 'audio.stop(voice)'

const SegmentPlaybackOutcome = {
  COMPLETED: 'completed',
  INTERRUPTED: 'interrupted',
  EXECUTOR_ERROR: 'executor-error',
  WATCHDOG_TIMEOUT: 'watchdog-timeout',
} as const

type SegmentPlaybackOutcome = (typeof SegmentPlaybackOutcome)[keyof typeof SegmentPlaybackOutcome]

/**
 * Local structural seam matching `ctx.audio.play(req)` without importing `@elysia-ai/plugin-audio`.
 */
export interface AudioPlayRequestSeam {
  readonly channel: 'music' | 'voice'
  readonly url?: string
  readonly audioBase64?: string
  readonly format?: 'mp3' | 'wav' | 'ogg' | 'flac' | 'pcm'
  readonly title?: string
  readonly headers?: Readonly<Record<string, string>>
  readonly positionMs?: number
}

/**
 * Local structural seam matching `audio/ended` event payloads from `@elysia-ai/plugin-audio`.
 */
export interface AudioEndedEventSeam {
  readonly channel: 'music' | 'voice'
  readonly url: string
  readonly reason: 'completed' | 'stopped' | 'error'
  readonly playbackId?: number
  readonly executorGeneration?: number
  readonly error?: string
}

/**
 * Local structural seam matching `audio/executor-state` event payloads from `@elysia-ai/plugin-audio`.
 */
export interface AudioExecutorStateEventSeam {
  readonly state: 'stopped' | 'starting' | 'online' | 'reconnecting' | 'error'
  readonly message?: string
}

/**
 * Local structural seam matching the `ctx.audio` playback and interruption methods used by TTS.
 */
export interface AudioServiceSeam {
  /** Start playback on the `voice` bus (automatically ducking `music` and driving lip-sync). */
  play(req: AudioPlayRequestSeam): Promise<void>
  /** Stop playback on the `voice` bus immediately without affecting `music`. */
  stop(channel: 'music' | 'voice'): Promise<void>
}

/**
 * Configuration and dependency hooks required by {@link TtsPlaybackPipeline}.
 */
export interface TtsPlaybackPipelineOptions {
  readonly audio: AudioServiceSeam
  readonly cache: TtsDiskCache
  readonly drivers: Readonly<Record<TtsChannelKind, TtsDriver>>
  readonly runtimeContext: TtsDriverRuntimeContext
  readonly prefetchConcurrency: number
  readonly maxQueueItems: number
  readonly requestTimeoutMs: number
  /** Optional explicit per-segment playback watchdog ceiling in milliseconds. */
  readonly maxSegmentPlaybackMs?: number
  /** Maximum retries per sentence on retryable synthesis errors (defaults to `2`). */
  readonly maxSynthesisRetries?: number
  /** Base exponential backoff delay in milliseconds for synthesis retries (defaults to `200`). */
  readonly synthesisRetryBaseMs?: number
  /** Maximum exponential backoff delay in milliseconds for synthesis retries (defaults to `2000`). */
  readonly synthesisRetryMaxMs?: number
  readonly onUtteranceStarted: (event: TtsUtteranceStartedEvent) => void
  readonly onUtteranceEnded: (event: TtsUtteranceEndedEvent) => void
  readonly onError?: (error: unknown, context: Readonly<Record<string, unknown>>) => void
}

/**
 * Enqueue request accepted by {@link TtsPlaybackPipeline.enqueue}.
 */
export interface EnqueueUtteranceInput {
  readonly channel: TtsChannelRecord
  readonly parsedConfig: Readonly<Record<string, unknown>>
  readonly text: string
  readonly sentences: readonly string[]
  readonly voice: string
  readonly emotion?: string
  readonly speed: number
  readonly priority: number
  readonly isInterrupt: boolean
  readonly signal?: AbortSignal
}

interface QueuedUtterance {
  readonly utteranceId: string
  readonly channel: TtsChannelRecord
  readonly parsedConfig: Readonly<Record<string, unknown>>
  readonly text: string
  readonly sentences: readonly string[]
  readonly voice: string
  readonly emotion?: string
  readonly speed: number
  readonly priority: number
  readonly epoch: number
  readonly abortController: AbortController
  readonly detachExternalAbort: () => void
  hasStartedEmitted: boolean
  hasEndedEmitted: boolean
}

interface ActivePlaybackWaiter {
  readonly utteranceId: string
  readonly expectedUrl: string
  readonly resolve: (event: AudioEndedEventSeam) => void
}

interface PrefetchWindowState {
  readonly segmentPromises: Array<Promise<string> | undefined>
  currentPlayIndex: number
  nextPrefetchIndex: number
  inFlightCount: number
}

interface PlaybackWaitOutcome {
  readonly event?: AudioEndedEventSeam
  readonly isTimedOut: boolean
}

function createSynthesisAbortedError(message: string, cause?: unknown): Error {
  return createTtsError({
    code: TtsErrorCode.SYNTHESIS_ABORTED,
    message,
    cause,
  })
}

function suppressUnhandledRejection(promise: Promise<string>): void {
  // Prevent Node unhandledRejection while a prefetched segment settles after barge-in or earlier error.
  promise.catch(() => {})
}

function isRetryableSynthesisError(error: unknown): boolean {
  if (ElysiaError.is(error)) {
    return error.retryable === true
  }
  return (
    error !== null &&
    typeof error === 'object' &&
    'retryable' in error &&
    (error as { readonly retryable?: unknown }).retryable === true
  )
}

function resolveSegmentWatchdogMs(
  sentenceText: string,
  speed: number,
  explicitMaxMs: number | undefined,
): number {
  if (explicitMaxMs !== undefined && Number.isFinite(explicitMaxMs) && explicitMaxMs > 0) {
    return Math.max(MIN_WATCHDOG_MS, Math.floor(explicitMaxMs))
  }
  const effectiveSpeed = Math.max(MIN_SPEECH_SPEED, speed)
  const estimatedDurationMs = Math.ceil(
    (Array.from(sentenceText).length * ESTIMATED_MS_PER_CHAR) / effectiveSpeed,
  )
  return Math.min(
    MAX_SEGMENT_PLAYBACK_MS,
    Math.max(DEFAULT_MIN_SEGMENT_PLAYBACK_MS, estimatedDurationMs * WATCHDOG_DURATION_MULTIPLIER),
  )
}

function awaitPlaybackWithWatchdog(
  endedPromise: Promise<AudioEndedEventSeam>,
  timeoutMs: number,
): Promise<PlaybackWaitOutcome> {
  return new Promise<PlaybackWaitOutcome>((resolve) => {
    let isSettled = false
    const timer = setTimeout(() => {
      if (isSettled) return
      isSettled = true
      resolve({ isTimedOut: true })
    }, timeoutMs)
    timer.unref?.()

    void endedPromise.then((event) => {
      if (isSettled) return
      isSettled = true
      clearTimeout(timer)
      resolve({ event, isTimedOut: false })
    })
  })
}

function insertByPriorityDescending(queue: QueuedUtterance[], utterance: QueuedUtterance): void {
  const insertAt = queue.findIndex((existing) => existing.priority < utterance.priority)
  if (insertAt === -1) {
    queue.push(utterance)
    return
  }
  queue.splice(insertAt, 0, utterance)
}

/**
 * Bounded concurrent pre-synthesis and ordered `voice` bus playback coordinator.
 *
 * Uses a monotonic generation epoch so `interrupt: true` (barge-in) cancels in-flight
 * HTTP/WebSocket syntheses, drains the waiting queue, stops `ctx.audio('voice')`, and
 * guarantees zero stale segments leak into playback.
 */
export class TtsPlaybackPipeline {
  private readonly options: TtsPlaybackPipelineOptions
  private readonly queue: QueuedUtterance[] = []
  private readonly idleWaiters: Array<() => void> = []
  private readonly inFlightSyntheses = new Map<string, Promise<string>>()

  private activeEpoch = 0
  private activeUtterance: QueuedUtterance | null = null
  private activeWaiter: ActivePlaybackWaiter | null = null
  private lastEndedPlaybackId = 0
  private lastExecutorGeneration = 0
  private stopInFlight: Promise<void> = Promise.resolve()
  private isDraining = false
  private isDisposed = false

  /**
   * Construct a {@link TtsPlaybackPipeline}.
   *
   * @param options - Audio seam, disk cache, drivers, concurrency limits, and event hooks.
   */
  constructor(options: TtsPlaybackPipelineOptions) {
    this.options = options
  }

  /** Number of utterances waiting in the queue (excluding any actively playing utterance). */
  get queuedCount(): number {
    return this.queue.length
  }

  /** Whether an utterance is currently synthesizing or playing, or queued items remain. */
  get isBusy(): boolean {
    return this.isDraining || this.activeUtterance !== null || this.queue.length > 0
  }

  /**
   * Enqueue a sentence-segmented utterance for parallel prefetch and ordered `voice` playback.
   *
   * When `input.isInterrupt` is `true`, immediately aborts in-flight syntheses, clears queued
   * items, stops `voice` playback, and starts the new utterance under a fresh epoch.
   *
   * @param input - Sanitized utterance sentences, channel metadata, and playback controls.
   * @returns Assigned `utteranceId` and queued sentence count.
   */
  async enqueue(
    input: EnqueueUtteranceInput,
  ): Promise<{ readonly utteranceId: string; readonly queuedSentences: number }> {
    if (this.isDisposed) {
      throw createSynthesisAbortedError('TTS playback pipeline has been disposed')
    }
    if (input.signal?.aborted) {
      throw createSynthesisAbortedError('TTS speak request was aborted before enqueue')
    }

    if (input.isInterrupt) {
      await this.clearQueue()
    }
    if (input.sentences.length === 0) {
      return { utteranceId: '', queuedSentences: 0 }
    }
    if (this.queue.length >= this.options.maxQueueItems) {
      throw createTtsError({
        code: TtsErrorCode.QUEUE_FULL,
        message: `TTS playback queue reached capacity (${String(this.options.maxQueueItems)})`,
        details: { maxQueueItems: this.options.maxQueueItems },
      })
    }

    const utterance = this.createQueuedUtterance(input)
    insertByPriorityDescending(this.queue, utterance)
    this.ensureDrainLoop()
    return {
      utteranceId: utterance.utteranceId,
      queuedSentences: utterance.sentences.length,
    }
  }

  /**
   * Interrupt only the currently active utterance while letting subsequent queued utterances play.
   */
  async stopCurrent(): Promise<void> {
    const current = this.activeUtterance
    if (current === null) return

    current.abortController.abort()
    await this.stopVoiceBusSafely()
    this.emitEndedOnce(current, TtsUtteranceEndReason.INTERRUPTED)
    this.resolveActiveWaiterAsStopped(current.utteranceId)
  }

  /**
   * Immediately abort all in-flight syntheses, clear all queued utterances, and stop `voice` playback.
   */
  async clearQueue(): Promise<void> {
    this.activeEpoch += 1

    const current = this.activeUtterance
    if (current !== null) {
      current.abortController.abort()
    }

    const dropped = this.queue.splice(0, this.queue.length)
    for (const utterance of dropped) {
      utterance.abortController.abort()
      utterance.detachExternalAbort()
    }

    await this.stopVoiceBusSafely()
    if (current !== null) {
      this.emitEndedOnce(current, TtsUtteranceEndReason.INTERRUPTED)
      this.resolveActiveWaiterAsStopped(current.utteranceId)
    }
  }

  /**
   * Forward an `audio/ended` event from `ctx.audio` to unblock the awaiting playback segment.
   *
   * Ignores `music` bus events and mismatched stale URLs.
   *
   * @param event - Incoming `audio/ended` event payload.
   */
  handleAudioEnded(event: AudioEndedEventSeam): void {
    if (event.channel !== AUDIO_VOICE_BUS) return
    if (
      event.executorGeneration !== undefined &&
      event.executorGeneration !== this.lastExecutorGeneration
    ) {
      this.lastExecutorGeneration = event.executorGeneration
      this.lastEndedPlaybackId = 0
    }
    const waiter = this.activeWaiter
    if (
      waiter === null ||
      (event.playbackId !== undefined && event.playbackId <= this.lastEndedPlaybackId) ||
      (event.url.length > 0 && event.url !== waiter.expectedUrl)
    ) {
      return
    }
    if (event.playbackId !== undefined) {
      this.lastEndedPlaybackId = event.playbackId
    }
    this.activeWaiter = null
    waiter.resolve(event)
  }

  /**
   * Immediately unblock any pending `voice` playback waiter when the audio executor transitions to
   * `error`, `reconnecting`, or `stopped` without emitting `audio/ended`, preventing `isBusy` lockup.
   *
   * @param detail - Optional diagnostic detail reported by `audio/executor-state`.
   */
  handleExecutorDisconnected(detail?: string): void {
    // Always reset watermark even while idle so a restarted executor's playbackId=1 is never dropped.
    this.lastEndedPlaybackId = 0
    const waiter = this.activeWaiter
    if (waiter === null) return
    this.activeWaiter = null
    waiter.resolve({
      channel: AUDIO_VOICE_BUS,
      url: waiter.expectedUrl,
      reason: AUDIO_ENDED_REASON_ERROR,
      error: detail ?? DEFAULT_EXECUTOR_DISCONNECT_MESSAGE,
    })
  }

  /**
   * Resolve when all active and queued utterances have completed or been interrupted.
   */
  waitForIdle(): Promise<void> {
    if (!this.isBusy) return Promise.resolve()
    return new Promise((resolve) => {
      this.idleWaiters.push(resolve)
    })
  }

  /**
   * Permanently dispose this pipeline, canceling all in-flight work and clearing pending queues.
   */
  async dispose(): Promise<void> {
    this.isDisposed = true
    await this.clearQueue()
    this.notifyIdleWaiters()
  }

  private createQueuedUtterance(input: EnqueueUtteranceInput): QueuedUtterance {
    const utteranceId = `${UTTERANCE_ID_PREFIX}${randomUUID()}`
    const abortController = new AbortController()
    const onExternalAbort = (): void => {
      abortController.abort()
      if (this.activeUtterance?.utteranceId === utteranceId) {
        void this.stopVoiceBusSafely().finally(() => {
          this.resolveActiveWaiterAsStopped(utteranceId)
        })
        return
      }
      this.removeQueuedUtterance(utteranceId)
    }

    if (input.signal !== undefined) {
      input.signal.addEventListener('abort', onExternalAbort, { once: true })
    }

    return {
      utteranceId,
      channel: input.channel,
      parsedConfig: input.parsedConfig,
      text: input.text,
      sentences: input.sentences,
      voice: input.voice,
      emotion: input.emotion,
      speed: input.speed,
      priority: input.priority,
      epoch: this.activeEpoch,
      abortController,
      detachExternalAbort: () => {
        input.signal?.removeEventListener('abort', onExternalAbort)
      },
      hasStartedEmitted: false,
      hasEndedEmitted: false,
    }
  }

  private removeQueuedUtterance(utteranceId: string): void {
    const queueIndex = this.queue.findIndex((utterance) => utterance.utteranceId === utteranceId)
    if (queueIndex === -1) return
    const [removed] = this.queue.splice(queueIndex, 1)
    removed?.detachExternalAbort()
    if (!this.isBusy) {
      this.notifyIdleWaiters()
    }
  }

  private ensureDrainLoop(): void {
    if (this.isDraining) return
    this.isDraining = true
    void this.runDrainLoop()
  }

  private async runDrainLoop(): Promise<void> {
    try {
      while (!this.isDisposed) {
        const nextUtterance = this.queue.shift()
        if (nextUtterance === undefined) break
        if (this.isUtteranceCancelled(nextUtterance)) {
          nextUtterance.detachExternalAbort()
          continue
        }
        await this.executeUtterance(nextUtterance)
      }
    } finally {
      this.isDraining = false
      if (!this.isBusy) this.notifyIdleWaiters()
    }
  }

  private async runUtteranceSegments(utterance: QueuedUtterance): Promise<TtsUtteranceEndReason> {
    const windowState: PrefetchWindowState = {
      segmentPromises: new Array<Promise<string> | undefined>(utterance.sentences.length),
      currentPlayIndex: 0,
      nextPrefetchIndex: 0,
      inFlightCount: 0,
    }

    let completedCount = 0
    for (let index = 0; index < utterance.sentences.length; index += 1) {
      if (this.isUtteranceCancelled(utterance)) return TtsUtteranceEndReason.INTERRUPTED
      windowState.currentPlayIndex = index
      this.schedulePrefetchWindow(utterance, windowState)
      const segmentPromise = windowState.segmentPromises[index]
      if (segmentPromise === undefined) break

      const filePath = await this.awaitSynthesizedSegmentOrSkip(utterance, index, segmentPromise)
      if (filePath === null) {
        if (this.isUtteranceCancelled(utterance)) return TtsUtteranceEndReason.INTERRUPTED
        continue
      }

      const segmentOutcome = await this.playSynthesizedSegment(
        utterance,
        filePath,
        utterance.sentences[index] ?? '',
        index,
      )
      if (segmentOutcome === SegmentPlaybackOutcome.INTERRUPTED) {
        return TtsUtteranceEndReason.INTERRUPTED
      }
      if (segmentOutcome === SegmentPlaybackOutcome.EXECUTOR_ERROR) {
        return TtsUtteranceEndReason.ERROR
      }
      if (segmentOutcome === SegmentPlaybackOutcome.COMPLETED) {
        completedCount += 1
      }
    }

    if (this.isUtteranceCancelled(utterance)) return TtsUtteranceEndReason.INTERRUPTED
    return completedCount > 0 ? TtsUtteranceEndReason.COMPLETED : TtsUtteranceEndReason.ERROR
  }

  private async awaitSynthesizedSegmentOrSkip(
    utterance: QueuedUtterance,
    sentenceIndex: number,
    segmentPromise: Promise<string>,
  ): Promise<string | null> {
    try {
      return await segmentPromise
    } catch (error: unknown) {
      if (!this.isUtteranceCancelled(utterance)) {
        this.options.onError?.(error, {
          utteranceId: utterance.utteranceId,
          channelId: utterance.channel.id,
          sentenceIndex,
          totalSentences: utterance.sentences.length,
          action: ERROR_ACTION_SKIP_SENTENCE,
        })
      }
      return null
    }
  }

  private async executeUtterance(utterance: QueuedUtterance): Promise<void> {
    this.activeUtterance = utterance
    this.emitStartedOnce(utterance)

    let endReason: TtsUtteranceEndReason = TtsUtteranceEndReason.COMPLETED
    try {
      endReason = await this.runUtteranceSegments(utterance)
      if (endReason !== TtsUtteranceEndReason.COMPLETED) {
        utterance.abortController.abort()
      }
    } catch (error: unknown) {
      endReason = this.isUtteranceCancelled(utterance)
        ? TtsUtteranceEndReason.INTERRUPTED
        : TtsUtteranceEndReason.ERROR
      if (endReason === TtsUtteranceEndReason.ERROR) {
        utterance.abortController.abort()
        this.options.onError?.(error, {
          utteranceId: utterance.utteranceId,
          channelId: utterance.channel.id,
        })
      }
    } finally {
      utterance.detachExternalAbort()
      if (this.activeUtterance?.utteranceId === utterance.utteranceId) {
        this.activeUtterance = null
      }
      this.emitEndedOnce(utterance, endReason)
    }
  }

  private schedulePrefetchWindow(
    utterance: QueuedUtterance,
    windowState: PrefetchWindowState,
  ): void {
    const concurrency = this.options.prefetchConcurrency
    const lookaheadLimit = Math.min(
      utterance.sentences.length,
      windowState.currentPlayIndex + concurrency + 1,
    )

    while (
      !this.isUtteranceCancelled(utterance) &&
      windowState.nextPrefetchIndex < lookaheadLimit &&
      windowState.inFlightCount < concurrency
    ) {
      const sentenceIndex = windowState.nextPrefetchIndex
      windowState.nextPrefetchIndex += 1
      windowState.inFlightCount += 1

      const sentence = utterance.sentences[sentenceIndex] ?? ''
      const synthesisPromise = this.synthesizeOrLoadCachedSegment(
        utterance,
        sentenceIndex,
        sentence,
      ).finally(() => {
        windowState.inFlightCount -= 1
        this.schedulePrefetchWindow(utterance, windowState)
      })
      suppressUnhandledRejection(synthesisPromise)
      windowState.segmentPromises[sentenceIndex] = synthesisPromise
    }
  }

  private async synthesizeOrLoadCachedSegment(
    utterance: QueuedUtterance,
    sentenceIndex: number,
    sentence: string,
  ): Promise<string> {
    if (this.isUtteranceCancelled(utterance)) {
      throw createSynthesisAbortedError('TTS utterance was interrupted before synthesis started')
    }

    const format: TtsAudioFormat = utterance.channel.format
    const cacheKey = computeTtsCacheKey({
      channelId: utterance.channel.id,
      revision: utterance.channel.revision,
      voice: utterance.voice,
      format,
      speed: utterance.speed,
      emotion: utterance.emotion,
      text: sentence,
      channelFingerprint: computeChannelCacheFingerprint(utterance.channel),
    })

    const cachedPath = await this.options.cache.get(cacheKey, format)
    if (cachedPath !== null) return cachedPath

    const dedupeKey = `${utterance.utteranceId}:${cacheKey}.${format}`
    const existingInFlight = this.inFlightSyntheses.get(dedupeKey)
    if (existingInFlight !== undefined) {
      return existingInFlight
    }

    const synthesisTask = (async (): Promise<string> => {
      const synthesisResult = await this.synthesizeSegmentWithRetry(
        utterance,
        sentenceIndex,
        sentence,
        format,
      )

      if (this.isUtteranceCancelled(utterance)) {
        throw createSynthesisAbortedError('TTS utterance was interrupted before caching audio')
      }
      return this.options.cache.put(cacheKey, synthesisResult.format, synthesisResult.audioBytes)
    })()

    this.inFlightSyntheses.set(dedupeKey, synthesisTask)
    try {
      return await synthesisTask
    } finally {
      if (this.inFlightSyntheses.get(dedupeKey) === synthesisTask) {
        this.inFlightSyntheses.delete(dedupeKey)
      }
    }
  }

  private async synthesizeSegmentWithRetry(
    utterance: QueuedUtterance,
    sentenceIndex: number,
    sentence: string,
    format: TtsAudioFormat,
  ): Promise<TtsSynthesisResult> {
    const driver = this.options.drivers[utterance.channel.kind]
    const maxRetries = Math.max(
      0,
      Math.floor(this.options.maxSynthesisRetries ?? DEFAULT_SYNTHESIS_MAX_RETRIES),
    )

    for (let attempt = 0; ; attempt += 1) {
      if (this.isUtteranceCancelled(utterance)) {
        throw createSynthesisAbortedError('TTS utterance was interrupted before synthesis attempt')
      }
      try {
        return await driver.synthesize(
          {
            channel: utterance.channel,
            parsedConfig: utterance.parsedConfig,
            text: sentence,
            voice: utterance.voice,
            emotion: utterance.emotion,
            speed: utterance.speed,
            format,
            signal: utterance.abortController.signal,
            timeoutMs: this.options.requestTimeoutMs,
          },
          this.options.runtimeContext,
        )
      } catch (error: unknown) {
        if (this.isUtteranceCancelled(utterance)) {
          throw createSynthesisAbortedError('TTS synthesis aborted during retry loop', error)
        }
        if (attempt >= maxRetries || !isRetryableSynthesisError(error)) {
          throw error
        }
        await this.delayBeforeSynthesisRetry(utterance, sentenceIndex, attempt, maxRetries, error)
      }
    }
  }

  private async delayBeforeSynthesisRetry(
    utterance: QueuedUtterance,
    sentenceIndex: number,
    attempt: number,
    maxRetries: number,
    error: unknown,
  ): Promise<void> {
    const retryDelayMs = computeExponentialBackoffMs(attempt, {
      baseMs: this.options.synthesisRetryBaseMs ?? DEFAULT_SYNTHESIS_RETRY_BASE_MS,
      maxMs: this.options.synthesisRetryMaxMs ?? DEFAULT_SYNTHESIS_RETRY_MAX_MS,
    })
    this.options.onError?.(error, {
      utteranceId: utterance.utteranceId,
      channelId: utterance.channel.id,
      sentenceIndex,
      attempt: attempt + 1,
      maxRetries,
      retryDelayMs,
      action: ERROR_ACTION_SYNTHESIS_RETRY,
    })
    try {
      await sleepWithAbort(retryDelayMs, utterance.abortController.signal)
    } catch (abortError: unknown) {
      throw createSynthesisAbortedError('TTS synthesis retry backoff interrupted', abortError)
    }
  }

  private async playSynthesizedSegment(
    utterance: QueuedUtterance,
    filePath: string,
    sentenceText: string,
    sentenceIndex: number,
  ): Promise<SegmentPlaybackOutcome> {
    // Wait for any in-flight voice bus stop to finish before starting the next utterance.
    await this.stopInFlight
    if (this.isUtteranceCancelled(utterance)) return SegmentPlaybackOutcome.INTERRUPTED

    const canonicalFilePath = await realpath(filePath).catch(() => filePath)
    const releasePin = this.options.cache.pin(canonicalFilePath)
    const fileUrl = pathToFileURL(canonicalFilePath).href
    const endedPromise = this.registerPlaybackWaiter(utterance.utteranceId, fileUrl)

    try {
      try {
        await this.options.audio.play({
          channel: AUDIO_VOICE_BUS,
          url: fileUrl,
          format: utterance.channel.format,
          title: sentenceText,
        })
      } catch (error: unknown) {
        this.clearWaiterIfMatching(utterance.utteranceId, fileUrl)
        throw createTtsError({
          code: TtsErrorCode.AUDIO_PLAYBACK_FAILED,
          message: 'Failed to dispatch synthesized TTS segment to ctx.audio voice bus',
          cause: error,
        })
      }

      const watchdogMs = resolveSegmentWatchdogMs(
        sentenceText,
        utterance.speed,
        this.options.maxSegmentPlaybackMs,
      )
      const waitOutcome = await awaitPlaybackWithWatchdog(endedPromise, watchdogMs)
      return await this.resolveSegmentPlaybackOutcome(
        utterance,
        waitOutcome,
        fileUrl,
        sentenceIndex,
        watchdogMs,
      )
    } finally {
      releasePin()
    }
  }

  private async resolveSegmentPlaybackOutcome(
    utterance: QueuedUtterance,
    waitOutcome: PlaybackWaitOutcome,
    fileUrl: string,
    sentenceIndex: number,
    watchdogMs: number,
  ): Promise<SegmentPlaybackOutcome> {
    if (waitOutcome.isTimedOut) {
      return this.handleSegmentWatchdogTimeout(utterance, fileUrl, sentenceIndex, watchdogMs)
    }
    const endedEvent = waitOutcome.event
    if (this.isUtteranceCancelled(utterance) || endedEvent?.reason === AUDIO_ENDED_REASON_STOPPED) {
      return SegmentPlaybackOutcome.INTERRUPTED
    }
    if (endedEvent?.reason === AUDIO_ENDED_REASON_ERROR) {
      this.options.onError?.(
        createTtsError({
          code: TtsErrorCode.AUDIO_PLAYBACK_FAILED,
          message: endedEvent.error ?? DEFAULT_EXECUTOR_DISCONNECT_MESSAGE,
        }),
        {
          utteranceId: utterance.utteranceId,
          channelId: utterance.channel.id,
          sentenceIndex,
          action: ERROR_ACTION_EXECUTOR_ERROR,
        },
      )
      return SegmentPlaybackOutcome.EXECUTOR_ERROR
    }
    return SegmentPlaybackOutcome.COMPLETED
  }

  private async handleSegmentWatchdogTimeout(
    utterance: QueuedUtterance,
    fileUrl: string,
    sentenceIndex: number,
    watchdogMs: number,
  ): Promise<SegmentPlaybackOutcome> {
    this.clearWaiterIfMatching(utterance.utteranceId, fileUrl)
    this.options.onError?.(
      createTtsError({
        code: TtsErrorCode.AUDIO_PLAYBACK_FAILED,
        message: `TTS voice segment playback timed out after ${String(watchdogMs)}ms`,
      }),
      {
        utteranceId: utterance.utteranceId,
        channelId: utterance.channel.id,
        sentenceIndex,
        watchdogMs,
        action: ERROR_ACTION_WATCHDOG_TIMEOUT,
      },
    )
    await this.stopVoiceBusSafely()
    return this.isUtteranceCancelled(utterance)
      ? SegmentPlaybackOutcome.INTERRUPTED
      : SegmentPlaybackOutcome.WATCHDOG_TIMEOUT
  }

  private registerPlaybackWaiter(
    utteranceId: string,
    expectedUrl: string,
  ): Promise<AudioEndedEventSeam> {
    return new Promise<AudioEndedEventSeam>((resolve) => {
      this.activeWaiter = { utteranceId, expectedUrl, resolve }
    })
  }

  private clearWaiterIfMatching(utteranceId: string, expectedUrl: string): void {
    if (
      this.activeWaiter?.utteranceId === utteranceId &&
      this.activeWaiter.expectedUrl === expectedUrl
    ) {
      this.activeWaiter = null
    }
  }

  private resolveActiveWaiterAsStopped(expectedUtteranceId?: string): void {
    const waiter = this.activeWaiter
    if (
      waiter === null ||
      (expectedUtteranceId !== undefined && waiter.utteranceId !== expectedUtteranceId)
    ) {
      return
    }
    this.activeWaiter = null
    waiter.resolve({
      channel: AUDIO_VOICE_BUS,
      url: waiter.expectedUrl,
      reason: AUDIO_ENDED_REASON_STOPPED,
    })
  }

  private async stopVoiceBusSafely(): Promise<void> {
    const stopTask = this.stopInFlight
      .catch(() => {})
      .then(async () => {
        try {
          await this.options.audio.stop(AUDIO_VOICE_BUS)
        } catch (error: unknown) {
          this.options.onError?.(error, { action: ERROR_ACTION_STOP_VOICE_BUS })
        }
      })
    this.stopInFlight = stopTask
    await stopTask
  }

  private isUtteranceCancelled(utterance: QueuedUtterance): boolean {
    return (
      this.isDisposed ||
      utterance.epoch !== this.activeEpoch ||
      utterance.abortController.signal.aborted
    )
  }

  private emitStartedOnce(utterance: QueuedUtterance): void {
    if (utterance.hasStartedEmitted) return
    utterance.hasStartedEmitted = true
    this.options.onUtteranceStarted({
      utteranceId: utterance.utteranceId,
      text: utterance.text,
      channelId: utterance.channel.id,
    })
  }

  private emitEndedOnce(utterance: QueuedUtterance, reason: TtsUtteranceEndReason): void {
    if (utterance.hasEndedEmitted || !utterance.hasStartedEmitted) return
    utterance.hasEndedEmitted = true
    this.options.onUtteranceEnded({
      utteranceId: utterance.utteranceId,
      reason,
    })
  }

  private notifyIdleWaiters(): void {
    const waiters = this.idleWaiters.splice(0, this.idleWaiters.length)
    for (const resolve of waiters) {
      resolve()
    }
  }
}
