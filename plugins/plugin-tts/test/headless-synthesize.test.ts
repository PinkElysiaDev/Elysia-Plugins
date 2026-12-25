import { mkdtemp, readFile, rm } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { DatabaseService, SQLITE_MEMORY_PATH } from '@elysia-ai/database'
import {
  type ConfigService,
  type ConfigSnapshot,
  type Context,
  createKernel,
  ElysiaError,
  ElysiaRootConfigSchema,
  type KernelHandle,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import {
  type AudioEndedEventSeam,
  type AudioPlayRequestSeam,
  type AudioServiceSeam,
  createTtsPlugin,
  TtsAudioFormat,
  TtsChannelKind,
  type TtsDriver,
  TtsErrorCode,
  type TtsService,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const TEMP_DIR_PREFIX = 'elysia-tts-headless-'
const HEADLESS_CHANNEL_ID = 'headless-ch'
const OPENAI_SPEECH_ENDPOINT = 'https://api.openai.com/v1/audio/speech'
const DEFAULT_VOICE = 'alloy'
const AUDIO_ENDED_EVENT = 'audio/ended'
const MODEL_V1 = 'tts-1'
const MODEL_V2 = 'gpt-4o-mini-tts'
const EXPECTED_RETRY_CALL_COUNT = 2
const SAMPLE_WAV_BYTES = new Uint8Array([
  0x52, 0x49, 0x46, 0x46, 0x24, 0x00, 0x00, 0x00, 0x57, 0x41,
])
const RM_RETRY_COUNT = 5
const RM_RETRY_DELAY_MS = 50
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const CONCURRENT_CALLER_COUNT = 8
const WAIT_TIMEOUT_MS = 2_000
const POLL_INTERVAL_MS = 5
const MODEL_ONE_BYTES = new Uint8Array([0x52, 0x49, 0x46, 0x46, 0x01, 0x00, 0x00, 0x00])
const MODEL_TWO_BYTES = new Uint8Array([0x52, 0x49, 0x46, 0x46, 0x02, 0x00, 0x00, 0x00])

interface Deferred<T> {
  readonly promise: Promise<T>
  readonly resolve: (value: T) => void
  readonly reject: (error: unknown) => void
}

function createDeferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void
  let reject!: (error: unknown) => void
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, resolve, reject }
}

function emitAudioEndedEvent(ctx: Context, event: AudioEndedEventSeam): void {
  ;(ctx as unknown as { emit(name: string, payload: unknown): void }).emit(AUDIO_ENDED_EVENT, event)
}

async function recreateHeadlessChannel(
  tts: TtsService,
  name: string,
  model: string,
): Promise<void> {
  await tts.deleteChannel(HEADLESS_CHANNEL_ID)
  await tts.createChannel({
    id: HEADLESS_CHANNEL_ID,
    name,
    kind: TtsChannelKind.OPENAI_SPEECH,
    endpoint: OPENAI_SPEECH_ENDPOINT,
    format: TtsAudioFormat.WAV,
    enabled: true,
    config: { model, voice: DEFAULT_VOICE },
  })
  await tts.setActiveChannel(HEADLESS_CHANNEL_ID)
}

async function waitForCondition(
  predicate: () => boolean,
  description: string,
  timeoutMs = WAIT_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for condition: ${description}`)
    }
    await new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS))
  }
}

class MinimalMemoryConfigService extends Service {
  static readonly provide = 'config' as const
  private readonly snapshot: ConfigSnapshot

  constructor(ctx: Context) {
    super(ctx, MinimalMemoryConfigService.provide)
    this.snapshot = Object.freeze({
      rev: 1,
      snapshotHash: 'tts-headless-test',
      loadedAt: Date.now(),
      data: ElysiaRootConfigSchema.parse({
        runtime: { log: { level: 'error' } },
        database: { dialect: 'sqlite', url: SQLITE_MEMORY_PATH, pool: { max: 1 } },
      }),
    })
  }

  getSnapshot(): ConfigSnapshot {
    return this.snapshot
  }

  getSecret(): string | undefined {
    return undefined
  }
}

interface CleanupTarget {
  readonly kernel: KernelHandle
  readonly tempDir: string
}

const activeCleanups: CleanupTarget[] = []

async function createHeadlessHarness(options?: {
  readonly audioSink?: AudioServiceSeam
  readonly driver?: TtsDriver
}): Promise<{
  readonly kernel: KernelHandle
  readonly tts: TtsService
  readonly synthCalls: string[]
}> {
  const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  const kernel = createKernel({
    rootDir: tempDir,
    logDestination: SILENT_LOG_DESTINATION,
  })
  activeCleanups.push({ kernel, tempDir })

  await kernel.mountRootChild(
    RootChildGroup.CONTROL_PLANE,
    MinimalMemoryConfigService as unknown as new (
      ctx: Context,
    ) => ConfigService,
  )
  await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)

  const synthCalls: string[] = []
  const stubDriver: TtsDriver = options?.driver ?? {
    kind: TtsChannelKind.OPENAI_SPEECH,
    resolveVoice: () => DEFAULT_VOICE,
    synthesize: async (request) => {
      synthCalls.push(request.text)
      return {
        audioBytes: SAMPLE_WAV_BYTES,
        format: request.format,
        voice: request.voice,
      }
    },
  }

  await kernel.mountRootChild(
    RootChildGroup.BUSINESS,
    createTtsPlugin({
      rootDir: tempDir,
      audioSink: options?.audioSink,
      driverOverrides: {
        [TtsChannelKind.OPENAI_SPEECH]: stubDriver,
      },
    }),
    { cacheDir: 'cache', activeChannelId: null },
  )

  const tts = kernel.root.tts as unknown as TtsService
  await tts.createChannel({
    id: HEADLESS_CHANNEL_ID,
    name: 'Headless OpenAI Speech',
    kind: TtsChannelKind.OPENAI_SPEECH,
    endpoint: OPENAI_SPEECH_ENDPOINT,
    format: TtsAudioFormat.WAV,
    enabled: true,
    config: { voice: DEFAULT_VOICE },
  })
  await tts.setActiveChannel(HEADLESS_CHANNEL_ID)

  return { kernel, tts, synthCalls }
}

afterEach(async () => {
  while (activeCleanups.length > 0) {
    const target = activeCleanups.pop()
    if (target === undefined) continue
    await target.kernel.shutdown().catch(() => {})
    await rm(target.tempDir, {
      recursive: true,
      force: true,
      maxRetries: RM_RETRY_COUNT,
      retryDelay: RM_RETRY_DELAY_MS,
    }).catch(() => {})
  }
})

describe('TtsService headless decoupling from ctx.audio (Seam 2)', () => {
  it('boots with only db (no ctx.audio), synthesizes with SHA-256 disk cache, and reports unavailable local playback on speak()', async () => {
    const { tts, synthCalls } = await createHeadlessHarness()

    expect(tts.hasLocalAudioPlayback()).toBe(false)

    const first = await tts.synthesize({ text: 'Hello headless bot!' })
    expect(first.cacheHit).toBe(false)
    expect(first.format).toBe(TtsAudioFormat.WAV)
    expect(first.channelId).toBe(HEADLESS_CHANNEL_ID)
    expect(first.text).toBe('Hello headless bot!')
    expect(Buffer.compare(first.audioBuffer, Buffer.from(SAMPLE_WAV_BYTES))).toBe(0)
    expect(Buffer.compare(await readFile(first.filePath), first.audioBuffer)).toBe(0)
    expect(synthCalls).toEqual(['Hello headless bot!'])

    const second = await tts.synthesize({ text: 'Hello headless bot!' })
    expect(second.cacheHit).toBe(true)
    expect(second.filePath).toBe(first.filePath)
    expect(Buffer.compare(second.audioBuffer, first.audioBuffer)).toBe(0)
    expect(synthCalls).toHaveLength(1)

    await expect(tts.stopCurrent()).resolves.toBeUndefined()
    await expect(tts.clearQueue()).resolves.toBeUndefined()

    await expect(tts.speak({ text: 'Should require local audio' })).rejects.toSatisfy(
      (error: unknown) =>
        ElysiaError.is(error) &&
        error.code === TtsErrorCode.AUDIO_UNAVAILABLE &&
        error.httpStatus === HTTP_STATUS_SERVICE_UNAVAILABLE,
    )
  })

  it('activates local playback automatically when ctx.audio mounts late and detaches when ctx.audio disposes', async () => {
    const { kernel, tts } = await createHeadlessHarness()
    expect(tts.hasLocalAudioPlayback()).toBe(false)

    const playedRequests: AudioPlayRequestSeam[] = []

    class LateMockAudioService extends Service implements AudioServiceSeam {
      static readonly provide = 'audio' as const
      private readonly audioCtx: Context
      constructor(ctx: Context) {
        super(ctx, 'audio')
        this.audioCtx = ctx
      }
      async play(request: AudioPlayRequestSeam): Promise<void> {
        playedRequests.push(request)
        queueMicrotask(() => {
          emitAudioEndedEvent(this.audioCtx, {
            channel: 'voice',
            url: request.url ?? '',
            reason: 'completed',
          })
        })
      }
      async stop(): Promise<void> {}
    }

    const audioFiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, LateMockAudioService)
    expect(tts.hasLocalAudioPlayback()).toBe(true)

    const spoken = await tts.speak({ text: 'Late audio mounted.' })
    expect(spoken.queuedSentences).toBe(1)
    await tts.waitForIdle()
    expect(playedRequests).toHaveLength(1)
    expect(playedRequests[0]?.channel).toBe('voice')

    await audioFiber.dispose()
    expect(tts.hasLocalAudioPlayback()).toBe(false)
    await expect(tts.speak({ text: 'After audio unmount' })).rejects.toSatisfy(
      (error: unknown) => ElysiaError.is(error) && error.code === TtsErrorCode.AUDIO_UNAVAILABLE,
    )
  })

  it('supports custom audioSink override without mounting Cordis ctx.audio', async () => {
    const played: AudioPlayRequestSeam[] = []
    let emitEnded: ((url: string) => void) | undefined

    const customSink: AudioServiceSeam = {
      async play(request) {
        played.push(request)
        queueMicrotask(() => {
          emitEnded?.(request.url ?? '')
        })
      },
      async stop() {},
    }

    const { kernel, tts } = await createHeadlessHarness({ audioSink: customSink })
    emitEnded = (url) => {
      emitAudioEndedEvent(kernel.root, { channel: 'voice', url, reason: 'completed' })
    }

    expect(tts.hasLocalAudioPlayback()).toBe(true)
    const speakResult = await tts.speak({ text: 'Custom sink playback.' })
    expect(speakResult.queuedSentences).toBe(1)
    await tts.waitForIdle()
    expect(played).toHaveLength(1)
  })

  it('PL07: misses stale disk cache when a channel is deleted and recreated with the same ID/voice/format and a new model', async () => {
    const requestedModels: string[] = []
    const modelAwareDriver: TtsDriver = {
      kind: TtsChannelKind.OPENAI_SPEECH,
      resolveVoice: (driverConfig) =>
        typeof driverConfig.voice === 'string' ? driverConfig.voice : DEFAULT_VOICE,
      synthesize: async (request) => {
        const model =
          typeof request.parsedConfig.model === 'string' ? request.parsedConfig.model : 'default'
        requestedModels.push(model)
        return {
          audioBytes: model === MODEL_V2 ? MODEL_TWO_BYTES : MODEL_ONE_BYTES,
          format: request.format,
          voice: request.voice,
        }
      },
    }

    const { tts } = await createHeadlessHarness({ driver: modelAwareDriver })
    await recreateHeadlessChannel(tts, 'Recreated Model V1', MODEL_V1)

    const v1First = await tts.synthesize({ text: 'Cache fingerprint check.' })
    const v1Second = await tts.synthesize({ text: 'Cache fingerprint check.' })
    expect(v1First.cacheHit).toBe(false)
    expect(v1Second.cacheHit).toBe(true)
    expect(requestedModels).toEqual([MODEL_V1])
    expect(Buffer.compare(v1First.audioBuffer, Buffer.from(MODEL_ONE_BYTES))).toBe(0)

    // Delete and recreate with identical ID, voice, format (revision resets to 1), but new model.
    await recreateHeadlessChannel(tts, 'Recreated Model V2', MODEL_V2)

    const v2First = await tts.synthesize({ text: 'Cache fingerprint check.' })
    const v2Second = await tts.synthesize({ text: 'Cache fingerprint check.' })
    expect(v2First.cacheHit).toBe(false)
    expect(v2Second.cacheHit).toBe(true)
    expect(v2First.filePath).not.toBe(v1First.filePath)
    expect(requestedModels).toEqual([MODEL_V1, MODEL_V2])
    expect(Buffer.compare(v2First.audioBuffer, Buffer.from(MODEL_TWO_BYTES))).toBe(0)
  })

  it('PP02: coalesces concurrent cold-cache synthesize() calls, runs distinct keys in parallel, isolates per-caller aborts, and allows retry after failure', async () => {
    const flightController = createSingleflightDriverFixture()
    const { tts } = await createHeadlessHarness({ driver: flightController.driver })

    await verifyColdCacheCoalescing(tts, flightController)
    await verifyParallelDistinctKeys(tts, flightController)
    await verifyPartialCallerAbort(tts, flightController)
    await verifyFullCallerAbort(tts, flightController)
    await verifyRetryAfterFailure(tts, flightController)
  })
})

interface SingleflightDriverFixture {
  readonly driver: TtsDriver
  readonly gatesByText: Map<string, Deferred<Uint8Array>>
  readonly callsByText: Map<string, number>
  readonly signalsByText: Map<string, AbortSignal>
  failNextSynthesis(): void
}

function createSingleflightDriverFixture(): SingleflightDriverFixture {
  const gatesByText = new Map<string, Deferred<Uint8Array>>()
  const callsByText = new Map<string, number>()
  const signalsByText = new Map<string, AbortSignal>()
  let shouldFailNext = false

  const driver: TtsDriver = {
    kind: TtsChannelKind.OPENAI_SPEECH,
    resolveVoice: () => DEFAULT_VOICE,
    synthesize: async (request) => {
      callsByText.set(request.text, (callsByText.get(request.text) ?? 0) + 1)
      signalsByText.set(request.text, request.signal)
      if (shouldFailNext) {
        shouldFailNext = false
        throw new Error('upstream transient failure')
      }
      const gate = createDeferred<Uint8Array>()
      gatesByText.set(request.text, gate)
      request.signal.addEventListener('abort', () => gate.reject(new Error('driver aborted')), {
        once: true,
      })
      const audioBytes = await gate.promise
      return { audioBytes, format: request.format, voice: request.voice }
    },
  }

  return {
    driver,
    gatesByText,
    callsByText,
    signalsByText,
    failNextSynthesis(): void {
      shouldFailNext = true
    },
  }
}

async function verifyColdCacheCoalescing(
  tts: TtsService,
  fixture: SingleflightDriverFixture,
): Promise<void> {
  const phrase = 'Singleflight phrase.'
  const identicalPromises = Array.from({ length: CONCURRENT_CALLER_COUNT }, () =>
    tts.synthesize({ text: phrase }),
  )
  await waitForCondition(
    () => fixture.gatesByText.has(phrase),
    'shared cold-cache synthesis started',
  )
  expect(fixture.callsByText.get(phrase)).toBe(1)

  fixture.gatesByText.get(phrase)?.resolve(SAMPLE_WAV_BYTES)
  const identicalResults = await Promise.all(identicalPromises)
  expect(identicalResults).toHaveLength(CONCURRENT_CALLER_COUNT)
  expect(fixture.callsByText.get(phrase)).toBe(1)
  for (const synthResult of identicalResults) {
    expect(Buffer.compare(synthResult.audioBuffer, Buffer.from(SAMPLE_WAV_BYTES))).toBe(0)
    expect(synthResult.filePath).toBe(identicalResults[0]?.filePath)
  }
}

async function verifyParallelDistinctKeys(
  tts: TtsService,
  fixture: SingleflightDriverFixture,
): Promise<void> {
  const phraseA = 'Parallel key A.'
  const phraseB = 'Parallel key B.'
  const keyAPromise = tts.synthesize({ text: phraseA })
  const keyBPromise = tts.synthesize({ text: phraseB })
  await waitForCondition(
    () => fixture.gatesByText.has(phraseA) && fixture.gatesByText.has(phraseB),
    'distinct keys run in parallel',
  )
  fixture.gatesByText.get(phraseA)?.resolve(MODEL_ONE_BYTES)
  fixture.gatesByText.get(phraseB)?.resolve(MODEL_TWO_BYTES)
  const [resultA, resultB] = await Promise.all([keyAPromise, keyBPromise])
  expect(Buffer.compare(resultA.audioBuffer, Buffer.from(MODEL_ONE_BYTES))).toBe(0)
  expect(Buffer.compare(resultB.audioBuffer, Buffer.from(MODEL_TWO_BYTES))).toBe(0)
}

async function verifyPartialCallerAbort(
  tts: TtsService,
  fixture: SingleflightDriverFixture,
): Promise<void> {
  const phrase = 'Partial abort test.'
  const callerOneAbort = new AbortController()
  const callerTwoAbort = new AbortController()
  const callerOnePromise = tts.synthesize({ text: phrase, signal: callerOneAbort.signal })
  const callerTwoPromise = tts.synthesize({ text: phrase, signal: callerTwoAbort.signal })
  await waitForCondition(() => fixture.gatesByText.has(phrase), 'partial abort flight started')
  callerOneAbort.abort()
  await expect(callerOnePromise).rejects.toSatisfy(
    (error: unknown) => ElysiaError.is(error) && error.code === TtsErrorCode.SYNTHESIS_ABORTED,
  )
  expect(fixture.signalsByText.get(phrase)?.aborted).toBe(false)

  fixture.gatesByText.get(phrase)?.resolve(SAMPLE_WAV_BYTES)
  const callerTwoResult = await callerTwoPromise
  expect(Buffer.compare(callerTwoResult.audioBuffer, Buffer.from(SAMPLE_WAV_BYTES))).toBe(0)
}

async function verifyFullCallerAbort(
  tts: TtsService,
  fixture: SingleflightDriverFixture,
): Promise<void> {
  const phrase = 'Full abort test.'
  const allAbortOne = new AbortController()
  const allAbortTwo = new AbortController()
  const allPromiseOne = tts.synthesize({ text: phrase, signal: allAbortOne.signal })
  const allPromiseTwo = tts.synthesize({ text: phrase, signal: allAbortTwo.signal })
  await waitForCondition(() => fixture.gatesByText.has(phrase), 'full abort flight started')
  allAbortOne.abort()
  expect(fixture.signalsByText.get(phrase)?.aborted).toBe(false)
  allAbortTwo.abort()
  await expect(allPromiseOne).rejects.toSatisfy(
    (error: unknown) => ElysiaError.is(error) && error.code === TtsErrorCode.SYNTHESIS_ABORTED,
  )
  await expect(allPromiseTwo).rejects.toSatisfy(
    (error: unknown) => ElysiaError.is(error) && error.code === TtsErrorCode.SYNTHESIS_ABORTED,
  )
  expect(fixture.signalsByText.get(phrase)?.aborted).toBe(true)
}

async function verifyRetryAfterFailure(
  tts: TtsService,
  fixture: SingleflightDriverFixture,
): Promise<void> {
  const phrase = 'Retry after fail.'
  fixture.failNextSynthesis()
  await expect(tts.synthesize({ text: phrase })).rejects.toThrow('upstream transient failure')
  const retryPromise = tts.synthesize({ text: phrase })
  await waitForCondition(() => fixture.gatesByText.has(phrase), 'retry synthesis started')
  fixture.gatesByText.get(phrase)?.resolve(SAMPLE_WAV_BYTES)
  const retryResult = await retryPromise
  expect(Buffer.compare(retryResult.audioBuffer, Buffer.from(SAMPLE_WAV_BYTES))).toBe(0)
  expect(fixture.callsByText.get(phrase)).toBe(EXPECTED_RETRY_CALL_COUNT)
}
