import { createHash } from 'node:crypto'
import { mkdtemp, rm } from 'node:fs/promises'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import { DatabaseService, SQLITE_MEMORY_PATH } from '@elysia-ai/database'
import {
  type ConfigService,
  type ConfigSnapshot,
  type Context,
  createKernel,
  createSecretRedactor,
  type Disposable,
  ElysiaRootConfigSchema,
  type KernelHandle,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import { type CommandSpec, parseCommandArgs, tokenizeCommandElements } from '@elysia-ai/runtime'
import { afterEach, describe, expect, it } from 'vitest'
import { type RawData, WebSocketServer } from 'ws'
import {
  type AudioEndedEventSeam,
  type AudioExecutorStateEventSeam,
  type AudioPlayRequestSeam,
  type AudioServiceSeam,
  createTtsError,
  createTtsPlugin,
  EDGE_SEC_MS_GEC_VERSION,
  EDGE_TRUSTED_CLIENT_TOKEN,
  edgeTtsDriver,
  generateSecMsGecToken,
  HttpTemplateBodyType,
  HttpTemplateResponseMode,
  TTS_EVENT_UTTERANCE_ENDED,
  TTS_EVENT_UTTERANCE_STARTED,
  TtsAudioFormat,
  TtsChannelKind,
  type TtsChannelRecord,
  TtsDiskCache,
  type TtsDriver,
  TtsErrorCode,
  TtsPlaybackPipeline,
  type TtsService,
  type TtsServiceRuntimeOptions,
  type TtsUtteranceEndedEvent,
  TtsUtteranceEndReason,
  type TtsUtteranceStartedEvent,
  type TtsWebSocketLike,
  type WebuiTtsRpcSpecLike,
  type WebuiTtsSeam,
} from '../src/index.ts'

const FAST_WATCHDOG_MS = 80
const VT_L9_WATCHDOG_MS = 500
const VT_L9_RESOLVE_LIMIT_MS = 300
const TEST_REQUEST_TIMEOUT_MS = 5_000
const FAST_RETRY_BASE_MS = 10
const FAST_RETRY_MAX_MS = 40
const LONG_RETRY_BASE_MS = 10_000
const KNOWN_GEC_TIMESTAMP_MS = 1_735_000_000_000
const KNOWN_GEC_SAME_BUCKET_OFFSET_MS = 199_000
const KNOWN_GEC_NEXT_BUCKET_OFFSET_MS = 200_000
const MS_PER_SECOND = 1_000
const WINDOWS_EPOCH_OFFSET_SECONDS = 11_644_473_600
const GEC_BUCKET_SECONDS = 300
const WINDOWS_TICKS_PER_SECOND = 10_000_000n
const MUID_COOKIE_PATTERN = /^muid=[0-9A-F]{32}$/
const SHA256_UPPER_HEX_PATTERN = /^[0-9A-F]{64}$/

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const TEMP_DIR_PREFIX = 'elysia-tts-pipeline-test-'
const PIN_TEMP_DIR_PREFIX = 'elysia-tts-pin-'
const VTL4_TEMP_DIR_PREFIX = 'elysia-tts-vtl4-'
const VTL9_TEMP_DIR_PREFIX = 'elysia-tts-vtl9-'
const LOOPBACK_HOST = '127.0.0.1'
const EPHEMERAL_PORT = 0
const PREFETCH_CONCURRENCY_TWO = 2
const HTTP_STATUS_OK = 200
const DEFAULT_VOICE = 'alloy'
const OPENAI_SPEECH_ENDPOINT = 'https://api.openai.com/v1/audio/speech'
const TEST_PUBLIC_IP_EXAMPLE = '93.184.216.34'
const TEST_PUBLIC_IP_EDGE = '204.79.197.200'
const SYNTH_PAYLOAD_HEADER = new Uint8Array([0x52, 0x49, 0x46, 0x46, 0x24, 0x00, 0x00, 0x00])
const EDGE_AUDIO_CHUNK = new Uint8Array([0xff, 0xf3, 0x44, 0xc4, 0x01, 0x02, 0x03, 0x04])
const EDGE_MP3_SAMPLE_BYTES = new Uint8Array([0xff, 0xfb, 0x90, 0x00])
const DEDUPE_AUDIO_BYTES = new Uint8Array([0x52, 0x49, 0x46, 0x46, 1, 2, 3, 4])
const PIN_SAMPLE_BYTES_A = new Uint8Array([1, 2, 3, 4])
const PIN_SAMPLE_BYTES_B = new Uint8Array([5, 6, 7, 8])
const BINARY_HEADER_PREFIX_BYTES = 2
const WAIT_TIMEOUT_MS = 2_000
const POLL_INTERVAL_MS = 5
const ASYNC_STOP_DELAY_MS = 30
const DEDUPE_DELAY_MS = 35
const PIN_CACHE_MAX_BYTES = 1_024
const SHA256_HEX_LENGTH = 64
const EDGE_SKEW_BASE_TIME_MS = 1_760_000_098_000
const TEST_SPEECH_SPEED = 1.25
const LOW_PRIORITY = 1
const HIGH_PRIORITY = 10
const MAX_SYNTHESIS_RETRIES_TWO = 2
const VT_L4_MAX_QUEUE_ITEMS = 2
const VT_L9_MAX_QUEUE_ITEMS = 4
const PLAYBACK_ID_GEN1_INITIAL = 5
const PLAYBACK_ID_GEN1_HIGH = 10
const PLAYBACK_ID_RESTARTED = 1
const EXECUTOR_GEN_ONE = 1
const EXECUTOR_GEN_TWO = 2
const OPENAI_SECRET_REF = `\${secret:tts.openai}`
const CUSTOM_SECRET_REF = `\${secret:tts.custom}`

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

function createStaticSuccessDriver(): TtsDriver {
  return {
    kind: TtsChannelKind.OPENAI_SPEECH,
    resolveVoice: () => DEFAULT_VOICE,
    async synthesize(request) {
      return {
        audioBytes: SYNTH_PAYLOAD_HEADER,
        format: request.format,
        voice: request.voice,
      }
    },
  }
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

class StubConfigService extends Service implements ConfigService {
  static readonly provide = 'config' as const
  private readonly snapshot: ConfigSnapshot
  private readonly secrets: ReadonlyMap<string, string>

  constructor(ctx: Context, secrets: ReadonlyMap<string, string>) {
    super(ctx, StubConfigService.provide)
    this.secrets = secrets
    this.snapshot = Object.freeze({
      rev: 1,
      snapshotHash: 'tts-pipeline-test',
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
  getMaskedSnapshot() {
    return { rev: 1, snapshotHash: 'tts-pipeline-test', rawJsonc: '{}', data: {} }
  }
  getSecret(key: string): string | undefined {
    return this.secrets.get(key)
  }
  async setSecret(): Promise<void> {}
  async deleteSecret(): Promise<boolean> {
    return false
  }
  listSecretKeys(): readonly string[] {
    return [...this.secrets.keys()]
  }
  validate() {
    return { ok: true, issues: [] }
  }
  async patch(): Promise<never> {
    throw new Error('not implemented')
  }
  async reloadFromDisk(): Promise<never> {
    throw new Error('not implemented')
  }
  watch() {
    return () => {}
  }
}

interface RecordedAudioPlay {
  readonly req: AudioPlayRequestSeam
}

class StubAudioService extends Service implements AudioServiceSeam {
  static readonly provide = 'audio' as const
  readonly played: RecordedAudioPlay[] = []
  readonly stoppedChannels: string[] = []
  readonly timeline: string[] = []
  private readonly hostCtx: Context
  private isAutoComplete: boolean
  private stopDelayMs: number

  constructor(ctx: Context, isAutoComplete = false, stopDelayMs = 0) {
    super(ctx, StubAudioService.provide)
    this.hostCtx = ctx
    this.isAutoComplete = isAutoComplete
    this.stopDelayMs = stopDelayMs
  }

  async play(req: AudioPlayRequestSeam): Promise<void> {
    this.played.push({ req })
    this.timeline.push(`play:${req.title ?? ''}`)
    if (this.isAutoComplete) {
      queueMicrotask(() => {
        this.emitEnded({
          channel: req.channel,
          url: req.url ?? '',
          reason: 'completed',
        })
      })
    }
  }

  async stop(channel: 'music' | 'voice'): Promise<void> {
    this.stoppedChannels.push(channel)
    this.timeline.push(`stop-start:${channel}`)
    if (this.stopDelayMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, this.stopDelayMs))
    }
    this.timeline.push(`stop-end:${channel}`)
  }

  emitEnded(event: AudioEndedEventSeam): void {
    ;(
      this.hostCtx as unknown as { emit(name: 'audio/ended', payload: AudioEndedEventSeam): void }
    ).emit('audio/ended', event)
  }

  emitExecutorState(event: AudioExecutorStateEventSeam): void {
    ;(
      this.hostCtx as unknown as {
        emit(name: 'audio/executor-state', payload: AudioExecutorStateEventSeam): void
      }
    ).emit('audio/executor-state', event)
  }
}

class StubWebuiService extends Service implements WebuiTtsSeam {
  static readonly provide = 'webui' as const
  readonly registeredRpcs: WebuiTtsRpcSpecLike[] = []

  constructor(ctx: Context) {
    super(ctx, StubWebuiService.provide)
  }

  registerRpc<TInput, TOutput>(spec: WebuiTtsRpcSpecLike<TInput, TOutput>): Disposable {
    this.registeredRpcs.push(spec as WebuiTtsRpcSpecLike)
    return () => {
      const rpcIndex = this.registeredRpcs.indexOf(spec as WebuiTtsRpcSpecLike)
      if (rpcIndex >= 0) this.registeredRpcs.splice(rpcIndex, 1)
    }
  }
}

interface TestHarness {
  readonly kernel: KernelHandle
  readonly tts: TtsService
  readonly audio: StubAudioService
  readonly webui: StubWebuiService
  readonly tempDir: string
  readonly startedEvents: TtsUtteranceStartedEvent[]
  readonly endedEvents: TtsUtteranceEndedEvent[]
}

const activeHarnesses: TestHarness[] = []
const activeServers: Array<() => Promise<void>> = []

interface HarnessOptions {
  readonly isAudioAutoComplete?: boolean
  readonly stopDelayMs?: number
  readonly secrets?: Readonly<Record<string, string>>
  readonly runtimeOptions?: TtsServiceRuntimeOptions
  readonly pluginConfig?: Record<string, unknown>
}

async function mountCoreTestServices(
  kernel: KernelHandle,
  options: HarnessOptions | undefined,
): Promise<{ readonly audio: StubAudioService; readonly webui: StubWebuiService }> {
  const secretMap = new Map(Object.entries(options?.secrets ?? {}))
  let audio!: StubAudioService
  let webui!: StubWebuiService

  class ConfiguredConfig extends StubConfigService {
    constructor(ctx: Context) {
      super(ctx, secretMap)
    }
  }
  class ConfiguredAudio extends StubAudioService {
    constructor(ctx: Context) {
      super(ctx, options?.isAudioAutoComplete ?? false, options?.stopDelayMs ?? 0)
      audio = this
    }
  }
  class ConfiguredWebui extends StubWebuiService {
    constructor(ctx: Context) {
      super(ctx)
      webui = this
    }
  }

  await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, ConfiguredConfig)
  await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, ConfiguredWebui)
  await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
  await kernel.mountRootChild(RootChildGroup.BUSINESS, ConfiguredAudio)
  return { audio, webui }
}

async function createTtsHarness(options?: HarnessOptions): Promise<TestHarness> {
  const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  const kernel = createKernel({ rootDir: tempDir, logDestination: SILENT_LOG_DESTINATION })
  const { audio, webui } = await mountCoreTestServices(kernel, options)

  await kernel.mountRootChild(
    RootChildGroup.BUSINESS,
    createTtsPlugin({ rootDir: tempDir, ...options?.runtimeOptions }),
    {
      cacheDir: 'cache',
      prefetchConcurrency: PREFETCH_CONCURRENCY_TWO,
      ...options?.pluginConfig,
    },
  )

  const startedEvents: TtsUtteranceStartedEvent[] = []
  const endedEvents: TtsUtteranceEndedEvent[] = []
  kernel.root.on(TTS_EVENT_UTTERANCE_STARTED, (event) => startedEvents.push(event))
  kernel.root.on(TTS_EVENT_UTTERANCE_ENDED, (event) => endedEvents.push(event))

  const harness: TestHarness = {
    kernel,
    tts: kernel.root.tts as unknown as TtsService,
    audio,
    webui,
    tempDir,
    startedEvents,
    endedEvents,
  }
  activeHarnesses.push(harness)
  return harness
}

async function startLocalHttpServer(
  handler: (request: IncomingMessage, body: string, response: ServerResponse) => void,
): Promise<{ readonly port: number; readonly server: Server }> {
  const server = createServer((request, response) => {
    const chunks: Buffer[] = []
    request.on('data', (chunk: Buffer) => chunks.push(chunk))
    request.on('end', () => {
      handler(request, Buffer.concat(chunks).toString('utf8'), response)
    })
  })
  await new Promise<void>((resolve) => {
    server.listen(EPHEMERAL_PORT, LOOPBACK_HOST, () => resolve())
  })
  const address = server.address() as AddressInfo
  activeServers.push(
    () =>
      new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()))
      }),
  )
  return { port: address.port, server }
}

async function startLocalWebSocketServer(): Promise<{
  readonly port: number
  readonly server: WebSocketServer
}> {
  const wsServer = new WebSocketServer({ host: LOOPBACK_HOST, port: EPHEMERAL_PORT })
  await new Promise<void>((resolve) => {
    wsServer.once('listening', () => resolve())
  })
  const address = wsServer.address() as AddressInfo
  activeServers.push(
    () =>
      new Promise<void>((resolve, reject) => {
        wsServer.close((error) => (error ? reject(error) : resolve()))
      }),
  )
  return { port: address.port, server: wsServer }
}

function buildEdgeBinaryAudioFrame(audioPayload: Uint8Array): Buffer {
  const headerBytes = Buffer.from('Path:audio\r\nContent-Type:audio/mpeg\r\n', 'utf8')
  const lengthPrefix = Buffer.alloc(BINARY_HEADER_PREFIX_BYTES)
  lengthPrefix.writeUInt16BE(headerBytes.byteLength, 0)
  return Buffer.concat([lengthPrefix, headerBytes, Buffer.from(audioPayload)])
}

interface DirectPipelineFixture {
  readonly pipeline: TtsPlaybackPipeline
  readonly played: AudioPlayRequestSeam[]
  readonly stopped: string[]
  readonly endedEvents: TtsUtteranceEndedEvent[]
  readonly channel: TtsChannelRecord
  readonly cleanup: () => Promise<void>
}

async function createDirectPipelineFixture(options: {
  readonly tempDirPrefix: string
  readonly channelId: string
  readonly channelName: string
  readonly maxQueueItems: number
  readonly maxSegmentPlaybackMs?: number
}): Promise<DirectPipelineFixture> {
  const cacheDir = await mkdtemp(path.join(os.tmpdir(), options.tempDirPrefix))
  const cache = new TtsDiskCache({ cacheDir })
  await cache.init()

  const played: AudioPlayRequestSeam[] = []
  const stopped: string[] = []
  const endedEvents: TtsUtteranceEndedEvent[] = []
  const stubDriver = createStaticSuccessDriver()

  const pipeline = new TtsPlaybackPipeline({
    audio: {
      async play(request) {
        played.push(request)
      },
      async stop(channel) {
        stopped.push(channel)
      },
    },
    cache,
    drivers: {
      [TtsChannelKind.OPENAI_SPEECH]: stubDriver,
      [TtsChannelKind.GPT_SOVITS]: stubDriver,
      [TtsChannelKind.HTTP_TEMPLATE]: stubDriver,
      [TtsChannelKind.EDGE_TTS]: stubDriver,
    },
    runtimeContext: {
      resolveSecret: () => undefined,
      redactor: createSecretRedactor(),
      ssrfPolicy: {
        isLoopbackAllowed: true,
        isPrivateNetworkAllowed: true,
        isInsecureHttpAllowed: false,
      },
      now: () => Date.now(),
    },
    prefetchConcurrency: 1,
    maxQueueItems: options.maxQueueItems,
    requestTimeoutMs: TEST_REQUEST_TIMEOUT_MS,
    maxSegmentPlaybackMs: options.maxSegmentPlaybackMs,
    onUtteranceStarted: () => {},
    onUtteranceEnded: (event) => endedEvents.push(event),
  })

  const nowMs = Date.now()
  const channel: TtsChannelRecord = {
    id: options.channelId,
    name: options.channelName,
    kind: TtsChannelKind.OPENAI_SPEECH,
    endpoint: OPENAI_SPEECH_ENDPOINT,
    format: TtsAudioFormat.WAV,
    enabled: true,
    configJson: JSON.stringify({ voice: DEFAULT_VOICE }),
    revision: 1,
    createdAt: nowMs,
    updatedAt: nowMs,
  }

  return {
    pipeline,
    played,
    stopped,
    endedEvents,
    channel,
    cleanup: async () => {
      await pipeline.dispose()
      await rm(cacheDir, { recursive: true, force: true })
    },
  }
}

function enqueueSingleSentence(
  pipeline: TtsPlaybackPipeline,
  channel: TtsChannelRecord,
  text: string,
  signal?: AbortSignal,
): Promise<{ readonly utteranceId: string; readonly queuedSentences: number }> {
  return pipeline.enqueue({
    channel,
    parsedConfig: { voice: DEFAULT_VOICE },
    text,
    sentences: [text],
    voice: DEFAULT_VOICE,
    speed: 1,
    priority: 0,
    isInterrupt: false,
    signal,
  })
}

afterEach(async () => {
  while (activeHarnesses.length > 0) {
    const harness = activeHarnesses.pop()
    if (harness !== undefined) {
      await harness.kernel.shutdown()
      await rm(harness.tempDir, { recursive: true, force: true })
    }
  }
  while (activeServers.length > 0) {
    const closeServer = activeServers.pop()
    if (closeServer !== undefined) {
      await closeServer()
    }
  }
})

describe('TtsPlaybackPipeline parallel prefetch, ordering, cache hits, and barge-in', () => {
  it('prefetches with bounded concurrency=2 and plays sentences in strict order even on out-of-order synthesis', async () => {
    let activeSynthCount = 0
    let maxConcurrentSynth = 0
    const gatesByText = new Map<string, Deferred<Uint8Array>>()
    const synthCalls: string[] = []

    const controllableDriver: TtsDriver = {
      kind: TtsChannelKind.OPENAI_SPEECH,
      resolveVoice: () => 'alloy',
      async synthesize(req) {
        synthCalls.push(req.text)
        activeSynthCount += 1
        maxConcurrentSynth = Math.max(maxConcurrentSynth, activeSynthCount)
        const gate = createDeferred<Uint8Array>()
        gatesByText.set(req.text, gate)
        try {
          const audioBytes = await gate.promise
          return { audioBytes, format: req.format, voice: req.voice }
        } finally {
          activeSynthCount -= 1
        }
      },
    }

    const harness = await createTtsHarness({
      runtimeOptions: { driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: controllableDriver } },
    })
    await harness.tts.createChannel({
      id: 'openai-main',
      name: 'OpenAI Main',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
      config: { voice: 'alloy' },
    })
    await harness.tts.setActiveChannel('openai-main')

    const result = await harness.tts.speak({ text: '第一句。第二句。第三句。第四句。' })
    expect(result.queuedSentences).toBe(4)

    await waitForCondition(() => synthCalls.length === 2, 'first 2 prefetches start concurrently')
    expect(maxConcurrentSynth).toBe(PREFETCH_CONCURRENCY_TWO)
    expect(synthCalls).toEqual(['第一句。', '第二句。'])

    // Resolve sentence 2 BEFORE sentence 1 to verify strict in-order playback.
    gatesByText.get('第二句。')?.resolve(SYNTH_PAYLOAD_HEADER)
    await waitForCondition(() => synthCalls.length === 3, 'sentence 3 prefetches once slot frees')
    expect(harness.audio.played.length).toBe(0)
    expect(maxConcurrentSynth).toBe(PREFETCH_CONCURRENCY_TWO)

    gatesByText.get('第一句。')?.resolve(SYNTH_PAYLOAD_HEADER)
    await waitForCondition(() => harness.audio.played.length === 1, 'sentence 1 starts playing')
    expect(harness.audio.played[0]?.req.channel).toBe('voice')
    expect(harness.audio.played[0]?.req.title).toBe('第一句。')
    expect(harness.audio.played[0]?.req.url?.startsWith('file://')).toBe(true)

    // Unrelated music bus audio/ended must never advance the voice bus.
    harness.audio.emitEnded({ channel: 'music', url: 'file:///bgm.mp3', reason: 'completed' })
    await Promise.resolve()
    expect(harness.audio.played.length).toBe(1)

    // Completing sentence 1 immediately plays already-prefetched sentence 2 and starts sentence 4.
    gatesByText.get('第三句。')?.resolve(SYNTH_PAYLOAD_HEADER)
    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[0]?.req.url ?? '',
      reason: 'completed',
    })
    await waitForCondition(() => harness.audio.played.length === 2, 'sentence 2 plays immediately')
    expect(harness.audio.played[1]?.req.title).toBe('第二句。')

    await waitForCondition(() => synthCalls.length === 4, 'sentence 4 prefetches in lookahead')
    gatesByText.get('第四句。')?.resolve(SYNTH_PAYLOAD_HEADER)

    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[1]?.req.url ?? '',
      reason: 'completed',
    })
    await waitForCondition(() => harness.audio.played.length === 3, 'sentence 3 plays')
    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[2]?.req.url ?? '',
      reason: 'completed',
    })
    await waitForCondition(() => harness.audio.played.length === 4, 'sentence 4 plays')
    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[3]?.req.url ?? '',
      reason: 'completed',
    })

    await harness.tts.waitForIdle()
    expect(harness.audio.played.map((entry) => entry.req.title)).toEqual([
      '第一句。',
      '第二句。',
      '第三句。',
      '第四句。',
    ])
    expect(maxConcurrentSynth).toBe(PREFETCH_CONCURRENCY_TWO)
    expect(harness.startedEvents).toHaveLength(1)
    expect(harness.endedEvents).toEqual([
      { utteranceId: result.utteranceId, reason: TtsUtteranceEndReason.COMPLETED },
    ])

    // Second identical speak call must hit SHA-256 disk cache with zero new driver calls.
    const countBeforeCacheReplay = synthCalls.length
    await harness.tts.speak({ text: '第一句。' })
    await waitForCondition(() => harness.audio.played.length === 5, 'cached replay plays')
    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[4]?.req.url ?? '',
      reason: 'completed',
    })
    await harness.tts.waitForIdle()
    expect(synthCalls.length).toBe(countBeforeCacheReplay)
  })

  it('interrupt: true immediately aborts in-flight synthesis, stops voice bus, and leaks zero stale segments', async () => {
    const observedSignals = new Map<string, AbortSignal>()
    const pendingByText = new Map<string, Deferred<Uint8Array>>()

    const abortableDriver: TtsDriver = {
      kind: TtsChannelKind.OPENAI_SPEECH,
      resolveVoice: () => 'alloy',
      async synthesize(req) {
        observedSignals.set(req.text, req.signal)
        if (req.text === '旧第一句。' || req.text === '紧急插播！') {
          return { audioBytes: SYNTH_PAYLOAD_HEADER, format: req.format, voice: req.voice }
        }
        const gate = createDeferred<Uint8Array>()
        pendingByText.set(req.text, gate)
        req.signal.addEventListener('abort', () => gate.reject(new Error('aborted')), {
          once: true,
        })
        const audioBytes = await gate.promise
        return { audioBytes, format: req.format, voice: req.voice }
      },
    }

    const harness = await createTtsHarness({
      runtimeOptions: { driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: abortableDriver } },
    })
    await harness.tts.createChannel({
      id: 'openai-barge',
      name: 'OpenAI Barge',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
      config: { voice: 'alloy' },
    })
    await harness.tts.setActiveChannel('openai-barge')

    const oldUtterance = await harness.tts.speak({ text: '旧第一句。旧第二句。旧第三句。' })
    await waitForCondition(
      () => harness.audio.played.length === 1 && observedSignals.has('旧第二句。'),
      'old utterance playing first sentence with second prefetch in flight',
    )

    const urgentUtterance = await harness.tts.speak({ text: '紧急插播！', interrupt: true })
    expect(harness.audio.stoppedChannels).toContain('voice')
    expect(observedSignals.get('旧第二句。')?.aborted).toBe(true)

    await waitForCondition(
      () => harness.audio.played.some((entry) => entry.req.title === '紧急插播！'),
      'urgent barge-in utterance plays immediately',
    )
    const urgentPlay = harness.audio.played.find((entry) => entry.req.title === '紧急插播！')
    harness.audio.emitEnded({
      channel: 'voice',
      url: urgentPlay?.req.url ?? '',
      reason: 'completed',
    })
    await harness.tts.waitForIdle()

    // No stale segments from oldUtterance may ever reach ctx.audio.play.
    const playedTitles = harness.audio.played.map((entry) => entry.req.title)
    expect(playedTitles).toEqual(['旧第一句。', '紧急插播！'])
    expect(harness.endedEvents).toEqual([
      { utteranceId: oldUtterance.utteranceId, reason: TtsUtteranceEndReason.INTERRUPTED },
      { utteranceId: urgentUtterance.utteranceId, reason: TtsUtteranceEndReason.COMPLETED },
    ])
  })

  it('supports stopCurrent() preserving queued items and priority ordering', async () => {
    const harness = await createTtsHarness({
      runtimeOptions: {
        driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: createStaticSuccessDriver() },
      },
    })
    await harness.tts.createChannel({
      id: 'prio',
      name: 'Priority Channel',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
      config: { voice: DEFAULT_VOICE },
    })
    await harness.tts.setActiveChannel('prio')

    await harness.tts.speak({ text: '当前播放。' })
    await waitForCondition(() => harness.audio.played.length === 1, 'initial utterance starts')

    await harness.tts.speak({ text: '低优排队。', priority: LOW_PRIORITY })
    await harness.tts.speak({ text: '高优插队。', priority: HIGH_PRIORITY })

    await harness.tts.stopCurrent()
    await waitForCondition(() => harness.audio.played.length === 2, 'high priority plays next')
    expect(harness.audio.played[1]?.req.title).toBe('高优插队。')

    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[1]?.req.url ?? '',
      reason: 'completed',
    })
    await waitForCondition(() => harness.audio.played.length === 3, 'low priority plays after')
    expect(harness.audio.played[2]?.req.title).toBe('低优排队。')

    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[2]?.req.url ?? '',
      reason: 'completed',
    })
    await harness.tts.waitForIdle()
  })

  it('stopCurrent() awaits async audio.stop(voice) before launching the next queued utterance', async () => {
    const harness = await createTtsHarness({
      stopDelayMs: ASYNC_STOP_DELAY_MS,
      runtimeOptions: {
        driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: createStaticSuccessDriver() },
      },
    })
    await harness.tts.createChannel({
      id: 'stop-order',
      name: 'Stop Order Channel',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
      config: { voice: DEFAULT_VOICE },
    })
    await harness.tts.setActiveChannel('stop-order')

    await harness.tts.speak({ text: 'Utterance A.' })
    await waitForCondition(() => harness.audio.played.length === 1, 'Utterance A playing')
    await harness.tts.speak({ text: 'Utterance B.' })

    await harness.tts.stopCurrent()
    await waitForCondition(() => harness.audio.played.length === 2, 'Utterance B starts after stop')
    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[1]?.req.url ?? '',
      reason: 'completed',
    })
    await harness.tts.waitForIdle()

    expect(harness.audio.timeline).toEqual([
      'play:Utterance A.',
      'stop-start:voice',
      'stop-end:voice',
      'play:Utterance B.',
    ])
  })
})

describe('All 4 standardized TTS drivers end-to-end (HTTP + WebSocket)', () => {
  it('executes openai-speech, gpt-sovits (real loopback HTTP), and http-template (JSON/base64)', async () => {
    const receivedGptPayload: Array<Record<string, unknown>> = []
    const localGptServer = await startLocalHttpServer((_req, body, res) => {
      receivedGptPayload.push(JSON.parse(body) as Record<string, unknown>)
      res.writeHead(HTTP_STATUS_OK, { 'Content-Type': 'audio/wav' })
      res.end(Buffer.from(SYNTH_PAYLOAD_HEADER))
    })

    const receivedRequests: Array<{ url: string; headers: Record<string, string>; body: string }> =
      []
    const harness = await createTtsHarness({
      isAudioAutoComplete: true,
      secrets: {
        'tts.openai': 'sk-openai-real-secret-value-999',
        'tts.custom': 'custom-token-real-secret-888',
      },
      runtimeOptions: {
        dnsLookup: async () => [{ address: TEST_PUBLIC_IP_EXAMPLE, family: 4 }],
        fetchFn: async (url, init) => {
          if (url.startsWith(`http://${LOOPBACK_HOST}:${String(localGptServer.port)}`)) {
            return globalThis.fetch(url, init)
          }
          const headers = (init.headers ?? {}) as Record<string, string>
          receivedRequests.push({
            url,
            headers,
            body: typeof init.body === 'string' ? init.body : '',
          })
          if (url.includes('template-b64.example.com')) {
            const payload = JSON.stringify({
              data: { audio: Buffer.from(SYNTH_PAYLOAD_HEADER).toString('base64') },
            })
            return new Response(payload, {
              status: HTTP_STATUS_OK,
              headers: { 'Content-Type': 'application/json' },
            })
          }
          return new Response(SYNTH_PAYLOAD_HEADER, {
            status: HTTP_STATUS_OK,
            headers: { 'Content-Type': 'audio/ogg' },
          })
        },
      },
    })

    // 1. openai-speech
    await harness.tts.createChannel({
      id: 'oa',
      name: 'OpenAI',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.OGG,
      config: { model: 'gpt-4o-mini-tts', voice: 'nova', apiKey: OPENAI_SECRET_REF },
    })
    await harness.tts.speak({
      channelId: 'oa',
      text: '你好。',
      emotion: 'cheerful',
      speed: TEST_SPEECH_SPEED,
    })
    await harness.tts.waitForIdle()

    expect(receivedRequests[0]?.url).toBe('https://api.openai.com/v1/audio/speech')
    expect(receivedRequests[0]?.headers.Authorization).toBe(
      'Bearer sk-openai-real-secret-value-999',
    )
    expect(JSON.parse(receivedRequests[0]?.body ?? '{}')).toMatchObject({
      model: 'gpt-4o-mini-tts',
      input: '你好。',
      voice: 'nova',
      response_format: 'opus',
      speed: TEST_SPEECH_SPEED,
      instructions: 'Emotion: cheerful',
    })

    // 2. gpt-sovits against real local HTTP server on dynamic port 0
    await harness.tts.createChannel({
      id: 'sovits',
      name: 'Local SoVITS',
      kind: TtsChannelKind.GPT_SOVITS,
      endpoint: `http://${LOOPBACK_HOST}:${String(localGptServer.port)}/tts`,
      format: TtsAudioFormat.WAV,
      config: {
        voice: 'elysia',
        textLang: 'zh',
        refAudioPath: '/refs/neutral.wav',
        emotionPresets: {
          happy: { refAudioPath: '/refs/happy.wav', promptText: '太开心啦', promptLang: 'zh' },
        },
      },
    })
    await harness.tts.speak({ channelId: 'sovits', text: '欢迎光临！', emotion: 'happy' })
    await harness.tts.waitForIdle()

    expect(receivedGptPayload[0]).toMatchObject({
      text: '欢迎光临！',
      text_lang: 'zh',
      ref_audio_path: '/refs/happy.wav',
      prompt_text: '太开心啦',
      prompt_lang: 'zh',
      media_type: 'wav',
    })

    // 3. http-template with JSON template interpolation & json-base64 extraction
    await harness.tts.createChannel({
      id: 'tmpl',
      name: 'Custom JSON Template',
      kind: TtsChannelKind.HTTP_TEMPLATE,
      endpoint: 'https://template-b64.example.com/synth?voice={{voice}}',
      format: TtsAudioFormat.WAV,
      config: {
        voice: 'alice',
        headers: { 'X-Api-Key': CUSTOM_SECRET_REF },
        bodyType: HttpTemplateBodyType.JSON,
        bodyTemplate: {
          text: '{{text}}',
          speaker: '{{voice}}',
          rate: '{{speed}}',
          mood: '{{emotion}}',
        },
        responseMode: HttpTemplateResponseMode.JSON_BASE64,
        responseAudioPath: 'data.audio',
      },
    })
    await harness.tts.speak({
      channelId: 'tmpl',
      text: '他说"你好"！',
      emotion: 'warm',
      speed: TEST_SPEECH_SPEED,
    })
    await harness.tts.waitForIdle()

    expect(receivedRequests[1]?.url).toBe('https://template-b64.example.com/synth?voice=alice')
    expect(receivedRequests[1]?.headers['X-Api-Key']).toBe('custom-token-real-secret-888')
    expect(JSON.parse(receivedRequests[1]?.body ?? '{}')).toEqual({
      text: '他说"你好"！',
      speaker: 'alice',
      rate: TEST_SPEECH_SPEED,
      mood: 'warm',
    })
  })

  it('executes edge-tts over a real local WebSocketServer (dynamic port 0) and parses binary audio frames', async () => {
    const receivedFrames: string[] = []
    const { port, server: wsServer } = await startLocalWebSocketServer()

    wsServer.on('connection', (socket) => {
      socket.on('message', (rawMessage: RawData) => {
        const text =
          typeof rawMessage === 'string'
            ? rawMessage
            : Buffer.from(rawMessage as Buffer).toString('utf8')
        receivedFrames.push(text)
        if (text.includes('Path:ssml')) {
          socket.send(buildEdgeBinaryAudioFrame(EDGE_AUDIO_CHUNK), { binary: true })
          socket.send('X-RequestId:ok\r\nPath:turn.end\r\n\r\n', { binary: false })
        }
      })
    })

    const harness = await createTtsHarness({ isAudioAutoComplete: true })
    await harness.tts.createChannel({
      id: 'edge-local',
      name: 'Edge Local WS',
      kind: TtsChannelKind.EDGE_TTS,
      endpoint: `ws://${LOOPBACK_HOST}:${String(port)}/edge`,
      format: TtsAudioFormat.MP3,
      config: { voice: 'zh-CN-XiaoxiaoNeural' },
    })

    await harness.tts.speak({
      channelId: 'edge-local',
      text: 'A & B <测试>',
      speed: TEST_SPEECH_SPEED,
    })
    await harness.tts.waitForIdle()

    expect(receivedFrames).toHaveLength(2)
    expect(receivedFrames[0]).toContain('Path:speech.config')
    expect(receivedFrames[0]).toContain('audio-24khz-48kbitrate-mono-mp3')
    expect(receivedFrames[1]).toContain('Path:ssml')
    expect(receivedFrames[1]).toContain(`rate='+25%'`)
    expect(receivedFrames[1]).toContain('A &amp; B &lt;测试&gt;')
    expect(harness.audio.played).toHaveLength(1)
    expect(harness.webui.registeredRpcs.some((rpc) => rpc.method === 'setActiveChannel')).toBe(true)
  })

  it('aborts edge-tts WebSocket cleanly on AbortSignal, supports form templates, and clears active channel on delete', async () => {
    let isServerConnected = false
    let isServerSocketClosed = false
    const { port, server: wsServer } = await startLocalWebSocketServer()

    wsServer.on('connection', (socket) => {
      isServerConnected = true
      socket.on('close', () => {
        isServerSocketClosed = true
      })
    })

    const receivedFormBodies: string[] = []
    const harness = await createTtsHarness({
      isAudioAutoComplete: true,
      runtimeOptions: {
        dnsLookup: async () => [{ address: TEST_PUBLIC_IP_EXAMPLE, family: 4 }],
        fetchFn: async (_url, init) => {
          receivedFormBodies.push(typeof init.body === 'string' ? init.body : '')
          return new Response(SYNTH_PAYLOAD_HEADER, { status: HTTP_STATUS_OK })
        },
      },
    })

    await harness.tts.createChannel({
      id: 'edge-abort',
      name: 'Edge Stall',
      kind: TtsChannelKind.EDGE_TTS,
      endpoint: `ws://${LOOPBACK_HOST}:${String(port)}/stall`,
      format: TtsAudioFormat.MP3,
    })

    const abortController = new AbortController()
    const stalled = await harness.tts.speak({
      channelId: 'edge-abort',
      text: '正在等待合成。',
      signal: abortController.signal,
    })
    await waitForCondition(() => isServerConnected, 'edge-tts client connected to local WS server')
    abortController.abort()
    await harness.tts.waitForIdle()
    await waitForCondition(() => isServerSocketClosed, 'stalled WebSocket closed on abort')
    expect(harness.endedEvents).toEqual([
      { utteranceId: stalled.utteranceId, reason: TtsUtteranceEndReason.INTERRUPTED },
    ])

    await harness.tts.createChannel({
      id: 'form-ch',
      name: 'Form Template',
      kind: TtsChannelKind.HTTP_TEMPLATE,
      endpoint: 'https://form.example.com/tts',
      format: TtsAudioFormat.WAV,
      config: {
        voice: 'luna',
        bodyType: HttpTemplateBodyType.FORM,
        bodyTemplate: { msg: '{{text}}', spk: '{{voice}}' },
      },
    })
    await harness.tts.setActiveChannel('form-ch')
    await harness.tts.speak({ text: '表单测试。' })
    await harness.tts.waitForIdle()
    expect(receivedFormBodies[0]).toContain('spk=luna')
    expect(receivedFormBodies[0]).toContain('msg=')

    expect(await harness.tts.deleteChannel('form-ch')).toBe(true)
    expect(harness.tts.getActiveChannelId()).toBeNull()
  })

  it('starts cleanly without optional commands/agent/webui services and soft-probes them when present', async () => {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
    const minimalKernel = createKernel({ rootDir: tempDir, logDestination: SILENT_LOG_DESTINATION })

    const registeredCommands: CommandSpec[] = []
    const registeredTools: string[] = []
    class StubCommandsService extends Service {
      static readonly provide = 'commands' as const
      constructor(ctx: Context) {
        super(ctx, StubCommandsService.provide)
      }
      register(spec: CommandSpec): Disposable {
        registeredCommands.push(spec)
        return () => {}
      }
    }
    class StubAgentService extends Service {
      static readonly provide = 'agent' as const
      constructor(ctx: Context) {
        super(ctx, StubAgentService.provide)
      }
      registerTool(entry: { readonly name: string }): Disposable {
        registeredTools.push(entry.name)
        return () => {}
      }
    }
    class MinimalConfig extends StubConfigService {
      constructor(ctx: Context) {
        super(ctx, new Map())
      }
    }

    try {
      await minimalKernel.mountRootChild(RootChildGroup.CONTROL_PLANE, MinimalConfig)
      await minimalKernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
      await minimalKernel.mountRootChild(RootChildGroup.BUSINESS, StubAudioService)
      await minimalKernel.mountRootChild(RootChildGroup.BUSINESS, StubCommandsService)
      await minimalKernel.mountRootChild(RootChildGroup.BUSINESS, StubAgentService)
      await minimalKernel.mountRootChild(
        RootChildGroup.BUSINESS,
        createTtsPlugin({ rootDir: tempDir }),
        { cacheDir: 'cache' },
      )

      expect(registeredCommands.map((spec) => spec.name)).toEqual(['tts speak'])
      expect(registeredTools).toEqual(['tts.speak'])
      expect(minimalKernel.root.tts.getActiveChannelId()).toBeNull()

      // Verify /朗读 positional rest argument & -i short flag parse cleanly with @elysia-ai/runtime.
      const speakSpec = registeredCommands[0]
      expect(speakSpec?.args).toBeDefined()
      if (speakSpec?.args !== undefined) {
        const plainTokens = tokenizeCommandElements([
          { type: 'text', attrs: { content: '你好 世界' }, children: [] },
        ])
        expect(parseCommandArgs(speakSpec.args, plainTokens)).toEqual({ text: '你好 世界' })

        const interruptTokens = tokenizeCommandElements([
          { type: 'text', attrs: { content: '-i 紧急 插播' }, children: [] },
        ])
        expect(parseCommandArgs(speakSpec.args, interruptTokens)).toEqual({
          text: '紧急 插播',
          interrupt: true,
        })
      }
    } finally {
      await minimalKernel.shutdown()
      await rm(tempDir, { recursive: true, force: true })
    }
  })

  it('keeps /朗读 background playback alive after CommandService aborts invocation.signal on handler return', async () => {
    const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
    const cmdKernel = createKernel({ rootDir: tempDir, logDestination: SILENT_LOG_DESTINATION })
    const registeredCommands: CommandSpec[] = []
    const synthTexts: string[] = []

    class CapturingCommandsService extends Service {
      static readonly provide = 'commands' as const
      constructor(ctx: Context) {
        super(ctx, CapturingCommandsService.provide)
      }
      register(spec: CommandSpec): Disposable {
        registeredCommands.push(spec)
        return () => {}
      }
    }
    class AutoCompleteStubAudio extends StubAudioService {
      constructor(ctx: Context) {
        super(ctx, true)
      }
    }
    class LocalConfig extends StubConfigService {
      constructor(ctx: Context) {
        super(ctx, new Map())
      }
    }

    try {
      await cmdKernel.mountRootChild(RootChildGroup.CONTROL_PLANE, LocalConfig)
      await cmdKernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
      await cmdKernel.mountRootChild(RootChildGroup.BUSINESS, AutoCompleteStubAudio)
      await cmdKernel.mountRootChild(RootChildGroup.BUSINESS, CapturingCommandsService)
      await cmdKernel.mountRootChild(
        RootChildGroup.BUSINESS,
        createTtsPlugin({
          rootDir: tempDir,
          fetchFn: async (_url, init) => {
            const parsed = JSON.parse(String(init.body ?? '{}')) as { readonly text?: string }
            if (typeof parsed.text === 'string') synthTexts.push(parsed.text)
            return new Response(SYNTH_PAYLOAD_HEADER, { status: HTTP_STATUS_OK })
          },
        }),
        { cacheDir: 'cache' },
      )

      const stubAudio = cmdKernel.root.get('audio', true) as StubAudioService
      await cmdKernel.root.tts.createChannel({
        id: 'cmd-sovits',
        name: 'Command SoVITS',
        kind: TtsChannelKind.GPT_SOVITS,
        endpoint: 'http://127.0.0.1:9880/tts',
        format: TtsAudioFormat.WAV,
      })
      await cmdKernel.root.tts.setActiveChannel('cmd-sovits')

      const speakSpec = registeredCommands[0]
      expect(speakSpec).toBeDefined()
      const baseInvocation = {
        source: 'command' as const,
        commandName: 'tts speak',
        target: { platform: 'onebot', botId: 'b1', channelId: 'c1', isDirect: false },
        principal: {
          userId: null,
          platform: 'onebot',
          platformUid: 'u1',
          displayName: 'Admin',
          level: 100,
          levelId: 'admin',
          flags: 0,
          locale: null,
          isBound: false,
          isSelf: false,
          isBot: false,
          roles: [] as readonly string[],
        },
        locale: 'zh-CN',
        session: null,
        t: (translationKey: string) => translationKey,
        render: () => [],
      }

      const preAborted = new AbortController()
      preAborted.abort()
      const skipped = await speakSpec?.handler({
        ...baseInvocation,
        args: { text: '已取消命令' },
        signal: preAborted.signal,
      })
      expect(skipped).toEqual({ utteranceId: '', queuedSentences: 0 })

      const invocationAbort = new AbortController()
      const outcome = await speakSpec?.handler({
        ...baseInvocation,
        args: { text: '命令返回后继续播报' },
        signal: invocationAbort.signal,
      })
      // Mimic CommandServiceImpl.createBoundInvocationSignal finally { cleanup() } aborting on return
      invocationAbort.abort()

      expect(outcome).toMatchObject({ queuedSentences: 1 })
      await (cmdKernel.root.get('tts', true) as TtsService).waitForIdle()
      expect(synthTexts).toEqual(['命令返回后继续播报'])
      expect(stubAudio.played).toHaveLength(1)
      expect(stubAudio.stoppedChannels).toHaveLength(0)
    } finally {
      await cmdKernel.shutdown()
      await rm(tempDir, { recursive: true, force: true })
    }
  })
})

describe('Disconnect recovery, playback watchdog, Edge Sec-MS-GEC, and retry/skip fault tolerance', () => {
  it('immediately unlocks pipeline when audio executor enters error/reconnecting/stopped without audio/ended and recovers subsequent speech', async () => {
    const harness = await createTtsHarness({
      runtimeOptions: {
        driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: createStaticSuccessDriver() },
      },
    })
    await harness.tts.createChannel({
      id: 'disconnect-ch',
      name: 'Disconnect Recovery',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
    })
    await harness.tts.setActiveChannel('disconnect-ch')

    for (const state of ['error', 'reconnecting', 'stopped'] as const) {
      const brokenUtterance = await harness.tts.speak({ text: `断连场景 ${state}。第二句。` })
      await waitForCondition(
        () => harness.audio.played.some((entry) => entry.req.title === `断连场景 ${state}。`),
        `segment playing before ${state}`,
      )

      // Executor transitions directly to disconnected state WITHOUT emitting audio/ended.
      harness.audio.emitExecutorState({ state, message: `executor ${state}` })
      await harness.tts.waitForIdle()
      expect(harness.endedEvents.at(-1)).toEqual({
        utteranceId: brokenUtterance.utteranceId,
        reason: TtsUtteranceEndReason.ERROR,
      })
    }

    // Subsequent speech after executor comes back online completes normally.
    const recoveredUtterance = await harness.tts.speak({ text: '恢复播报成功。' })
    await waitForCondition(
      () => harness.audio.played.some((entry) => entry.req.title === '恢复播报成功。'),
      'recovered utterance dispatched',
    )
    const recoveredPlay = harness.audio.played.find((entry) => entry.req.title === '恢复播报成功。')
    harness.audio.emitEnded({
      channel: 'voice',
      url: recoveredPlay?.req.url ?? '',
      reason: 'completed',
    })
    await harness.tts.waitForIdle()
    expect(harness.endedEvents.at(-1)).toEqual({
      utteranceId: recoveredUtterance.utteranceId,
      reason: TtsUtteranceEndReason.COMPLETED,
    })
  })

  it('releases hung playback via watchdog timeout, issues audio.stop(voice), and advances to the next sentence', async () => {
    const harness = await createTtsHarness({
      runtimeOptions: {
        driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: createStaticSuccessDriver() },
        maxSegmentPlaybackMs: FAST_WATCHDOG_MS,
      },
    })
    await harness.tts.createChannel({
      id: 'watchdog-ch',
      name: 'Watchdog Channel',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
    })
    await harness.tts.setActiveChannel('watchdog-ch')

    // Sentence 1 hangs (no audio/ended ever emitted); watchdog must stop voice bus and advance to sentence 2.
    const utterance = await harness.tts.speak({ text: '卡死第一句。正常第二句。' })
    await waitForCondition(() => harness.audio.played.length === 1, 'hung sentence 1 started')
    await waitForCondition(
      () => harness.audio.played.length === 2,
      'watchdog unlocked queue and dispatched sentence 2',
    )
    expect(harness.audio.stoppedChannels).toContain('voice')
    expect(harness.audio.played[1]?.req.title).toBe('正常第二句。')

    harness.audio.emitEnded({
      channel: 'voice',
      url: harness.audio.played[1]?.req.url ?? '',
      reason: 'completed',
    })
    await harness.tts.waitForIdle()
    expect(harness.endedEvents).toEqual([
      { utteranceId: utterance.utteranceId, reason: TtsUtteranceEndReason.COMPLETED },
    ])
  })

  it('generates deterministic 64-char uppercase SHA-256 Sec-MS-GEC tokens and attaches Sec-MS-GEC + MUID on Edge TTS handshake', async () => {
    const rawWinSeconds =
      Math.floor(KNOWN_GEC_TIMESTAMP_MS / MS_PER_SECOND) + WINDOWS_EPOCH_OFFSET_SECONDS
    const flooredWinSeconds = rawWinSeconds - (rawWinSeconds % GEC_BUCKET_SECONDS)
    const expectedTicks = `${(BigInt(flooredWinSeconds) * WINDOWS_TICKS_PER_SECOND).toString()}${EDGE_TRUSTED_CLIENT_TOKEN}`
    const expectedDigest = createHash('sha256')
      .update(expectedTicks, 'utf8')
      .digest('hex')
      .toUpperCase()

    const tokenAtBase = generateSecMsGecToken(KNOWN_GEC_TIMESTAMP_MS)
    expect(tokenAtBase).toMatch(SHA256_UPPER_HEX_PATTERN)
    expect(tokenAtBase).toBe(expectedDigest)
    expect(generateSecMsGecToken(KNOWN_GEC_TIMESTAMP_MS + KNOWN_GEC_SAME_BUCKET_OFFSET_MS)).toBe(
      tokenAtBase,
    )
    expect(
      generateSecMsGecToken(KNOWN_GEC_TIMESTAMP_MS + KNOWN_GEC_NEXT_BUCKET_OFFSET_MS),
    ).not.toBe(tokenAtBase)

    const capturedHandshakes: Array<{
      readonly url: string
      readonly headers: Readonly<Record<string, string>> | undefined
    }> = []

    const createMockEdgeSocket = (
      url: string,
      options: { readonly headers?: Readonly<Record<string, string>> },
    ): TtsWebSocketLike => {
      capturedHandshakes.push({ url, headers: options.headers })
      let onOpen: (() => void) | undefined
      let onMessage: ((data: Uint8Array | string, isBinary: boolean) => void) | undefined
      return {
        send(data) {
          if (typeof data === 'string' && data.includes('Path:ssml')) {
            queueMicrotask(() => {
              onMessage?.(new Uint8Array(buildEdgeBinaryAudioFrame(EDGE_AUDIO_CHUNK)), true)
              onMessage?.('X-RequestId:ok\r\nPath:turn.end\r\n\r\n', false)
            })
          }
        },
        close() {},
        on(event, listener) {
          if (event === 'open') {
            onOpen = listener as () => void
            queueMicrotask(() => onOpen?.())
          } else if (event === 'message') {
            onMessage = listener as (data: Uint8Array | string, isBinary: boolean) => void
          }
        },
        removeAllListeners() {
          onOpen = undefined
          onMessage = undefined
        },
      }
    }

    const harness = await createTtsHarness({
      isAudioAutoComplete: true,
      runtimeOptions: {
        now: () => KNOWN_GEC_TIMESTAMP_MS,
        dnsLookup: async () => [{ address: TEST_PUBLIC_IP_EDGE, family: 4 }],
        createWebSocket: createMockEdgeSocket,
      },
    })

    await harness.tts.createChannel({
      id: 'edge-default',
      name: 'Default Microsoft Edge',
      kind: TtsChannelKind.EDGE_TTS,
      format: TtsAudioFormat.MP3,
      config: { voice: 'zh-CN-XiaoxiaoNeural' },
    })
    await harness.tts.speak({ channelId: 'edge-default', text: '测试令牌。' })
    await harness.tts.waitForIdle()

    expect(capturedHandshakes).toHaveLength(1)
    const parsedWsUrl = new URL(capturedHandshakes[0]?.url ?? '')
    expect(parsedWsUrl.searchParams.get('Sec-MS-GEC')).toBe(expectedDigest)
    expect(parsedWsUrl.searchParams.get('Sec-MS-GEC-Version')).toBe(EDGE_SEC_MS_GEC_VERSION)
    expect(capturedHandshakes[0]?.headers?.Cookie).toMatch(MUID_COOKIE_PATTERN)

    // Explicit opt-out disables Sec-MS-GEC query params while keeping MUID cookie.
    await harness.tts.createChannel({
      id: 'edge-no-gec',
      name: 'Edge Without GEC',
      kind: TtsChannelKind.EDGE_TTS,
      format: TtsAudioFormat.MP3,
      config: { voice: 'zh-CN-XiaoxiaoNeural', shouldAttachSecMsGec: false },
    })
    await harness.tts.speak({ channelId: 'edge-no-gec', text: '关闭令牌。' })
    await harness.tts.waitForIdle()

    const optOutUrl = new URL(capturedHandshakes[1]?.url ?? '')
    expect(optOutUrl.searchParams.has('Sec-MS-GEC')).toBe(false)
    expect(optOutUrl.searchParams.has('Sec-MS-GEC-Version')).toBe(false)
  })

  it('retries transient sentence failure, skips permanently failed sentence 2, and finishes sentence 3; aborts promptly during retry backoff', async () => {
    const attemptCountByText = new Map<string, number>()

    const flakyDriver: TtsDriver = {
      kind: TtsChannelKind.OPENAI_SPEECH,
      resolveVoice: () => 'alloy',
      async synthesize(req) {
        const nextAttempt = (attemptCountByText.get(req.text) ?? 0) + 1
        attemptCountByText.set(req.text, nextAttempt)

        if (req.text === '第一句临时故障。' && nextAttempt === 1) {
          throw createTtsError({
            code: TtsErrorCode.DRIVER_NETWORK_ERROR,
            message: 'transient upstream reset',
            isRetryable: true,
          })
        }
        if (req.text === '第二句永久失败。') {
          throw createTtsError({
            code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
            message: 'permanent unsupported input',
            isRetryable: false,
          })
        }
        if (req.text === '全部永久失败。') {
          throw createTtsError({
            code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
            message: 'all sentences broken',
            isRetryable: false,
          })
        }
        return { audioBytes: SYNTH_PAYLOAD_HEADER, format: req.format, voice: req.voice }
      },
    }

    const harness = await createTtsHarness({
      isAudioAutoComplete: true,
      runtimeOptions: {
        driverOverrides: { [TtsChannelKind.OPENAI_SPEECH]: flakyDriver },
        maxSynthesisRetries: MAX_SYNTHESIS_RETRIES_TWO,
        synthesisRetryBaseMs: FAST_RETRY_BASE_MS,
        synthesisRetryMaxMs: FAST_RETRY_MAX_MS,
      },
    })
    await harness.tts.createChannel({
      id: 'retry-ch',
      name: 'Retry Fault Tolerance',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
    })
    await harness.tts.setActiveChannel('retry-ch')

    const partialResult = await harness.tts.speak({
      text: '第一句临时故障。第二句永久失败。第三句正常播完。',
    })
    await harness.tts.waitForIdle()

    expect(attemptCountByText.get('第一句临时故障。')).toBe(2)
    expect(attemptCountByText.get('第二句永久失败。')).toBe(1)
    expect(attemptCountByText.get('第三句正常播完。')).toBe(1)
    expect(harness.audio.played.map((entry) => entry.req.title)).toEqual([
      '第一句临时故障。',
      '第三句正常播完。',
    ])
    expect(harness.endedEvents[0]).toEqual({
      utteranceId: partialResult.utteranceId,
      reason: TtsUtteranceEndReason.COMPLETED,
    })

    // When every sentence in an utterance fails permanently, the utterance ends with ERROR.
    const allFailed = await harness.tts.speak({ text: '全部永久失败。' })
    await harness.tts.waitForIdle()
    expect(harness.endedEvents[1]).toEqual({
      utteranceId: allFailed.utteranceId,
      reason: TtsUtteranceEndReason.ERROR,
    })

    // Aborting during retry backoff cancels immediately without waiting for the backoff timer.
    let backoffAttempts = 0
    const backoffHarness = await createTtsHarness({
      runtimeOptions: {
        driverOverrides: {
          [TtsChannelKind.OPENAI_SPEECH]: {
            kind: TtsChannelKind.OPENAI_SPEECH,
            resolveVoice: () => 'alloy',
            async synthesize() {
              backoffAttempts += 1
              throw createTtsError({
                code: TtsErrorCode.DRIVER_TIMEOUT,
                message: 'timeout triggering long retry backoff',
                isRetryable: true,
              })
            },
          },
        },
        maxSynthesisRetries: MAX_SYNTHESIS_RETRIES_TWO,
        synthesisRetryBaseMs: LONG_RETRY_BASE_MS,
        synthesisRetryMaxMs: LONG_RETRY_BASE_MS,
      },
    })
    await backoffHarness.tts.createChannel({
      id: 'backoff-abort-ch',
      name: 'Backoff Abort Channel',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
    })
    await backoffHarness.tts.setActiveChannel('backoff-abort-ch')

    const abortController = new AbortController()
    const abortedUtterance = await backoffHarness.tts.speak({
      text: '退避中断测试。',
      signal: abortController.signal,
    })
    await waitForCondition(() => backoffAttempts === 1, 'first attempt failed and entered backoff')
    const abortStartMs = Date.now()
    abortController.abort()
    await backoffHarness.tts.waitForIdle()
    expect(Date.now() - abortStartMs).toBeLessThan(WAIT_TIMEOUT_MS)
    expect(backoffAttempts).toBe(1)
    expect(backoffHarness.endedEvents).toEqual([
      { utteranceId: abortedUtterance.utteranceId, reason: TtsUtteranceEndReason.INTERRUPTED },
    ])
  })

  it('V4-L1/L2/N4: deduplicates identical in-flight sentences, pins active cache files from LRU eviction, and retries Edge TTS on clock-skew 403', async () => {
    // 1. In-flight synthesis deduplication for identical repeated sentences in one utterance
    let synthCount = 0
    const dedupeHarness = await createTtsHarness({
      isAudioAutoComplete: true,
      runtimeOptions: {
        driverOverrides: {
          [TtsChannelKind.OPENAI_SPEECH]: {
            kind: TtsChannelKind.OPENAI_SPEECH,
            resolveVoice: () => DEFAULT_VOICE,
            async synthesize() {
              synthCount += 1
              await new Promise((resolve) => setTimeout(resolve, DEDUPE_DELAY_MS))
              return {
                audioBytes: DEDUPE_AUDIO_BYTES,
                format: TtsAudioFormat.WAV,
                voice: DEFAULT_VOICE,
              }
            },
          },
        },
      },
    })
    await dedupeHarness.tts.createChannel({
      id: 'dedupe-ch',
      name: 'Dedupe Channel',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
    })
    await dedupeHarness.tts.setActiveChannel('dedupe-ch')

    await dedupeHarness.tts.speak({ text: '重复句子。重复句子。' })
    await dedupeHarness.tts.waitForIdle()
    expect(synthCount).toBe(1)
    expect(dedupeHarness.audio.played).toHaveLength(2)

    // 2. Cache pin prevents LRU eviction of an actively playing file
    const pinCacheDir = await mkdtemp(path.join(os.tmpdir(), PIN_TEMP_DIR_PREFIX))
    const pinCache = new TtsDiskCache({
      cacheDir: pinCacheDir,
      maxCacheEntries: 1,
      maxCacheBytes: PIN_CACHE_MAX_BYTES,
    })
    await pinCache.init()
    const keyA = 'a'.repeat(SHA256_HEX_LENGTH)
    const keyB = 'b'.repeat(SHA256_HEX_LENGTH)
    const pathA = await pinCache.put(keyA, TtsAudioFormat.WAV, PIN_SAMPLE_BYTES_A)
    const unpinA = pinCache.pin(pathA)
    await pinCache.put(keyB, TtsAudioFormat.WAV, PIN_SAMPLE_BYTES_B)
    // Key A must survive despite maxCacheEntries=1 because it is pinned!
    expect(await pinCache.get(keyA, TtsAudioFormat.WAV)).toBe(pathA)
    unpinA()
    await rm(pinCacheDir, { recursive: true, force: true })

    // 3. Edge TTS retries once with +5s Sec-MS-GEC timestamp on 403 handshake failure
    const seenUrls: string[] = []
    const synthesisResult = await edgeTtsDriver.synthesize(
      {
        channel: {
          id: 'edge-skew',
          name: 'Edge Skew',
          kind: TtsChannelKind.EDGE_TTS,
          endpoint: 'wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1',
          format: TtsAudioFormat.MP3,
          configJson: '{}',
          revision: 1,
          enabled: true,
          createdAt: EDGE_SKEW_BASE_TIME_MS,
          updatedAt: EDGE_SKEW_BASE_TIME_MS,
        },
        parsedConfig: { voice: 'zh-CN-XiaoxiaoNeural', shouldAttachSecMsGec: true },
        text: '测试时钟偏移',
        voice: 'zh-CN-XiaoxiaoNeural',
        speed: 1,
        format: TtsAudioFormat.MP3,
        signal: new AbortController().signal,
        timeoutMs: TEST_REQUEST_TIMEOUT_MS,
      },
      {
        resolveSecret: () => undefined,
        redactor: createSecretRedactor(),
        ssrfPolicy: {
          isLoopbackAllowed: true,
          isPrivateNetworkAllowed: true,
          isInsecureHttpAllowed: false,
        },
        dnsLookup: async () => [{ address: TEST_PUBLIC_IP_EDGE, family: 4 }],
        now: () => EDGE_SKEW_BASE_TIME_MS,
        createWebSocket: (url) => {
          seenUrls.push(url)
          const handlers = new Map<string, (...args: unknown[]) => void>()
          const attempt = seenUrls.length
          queueMicrotask(() => {
            if (attempt === 1) {
              handlers.get('error')?.(new Error('Unexpected server response: 403'))
              return
            }
            handlers.get('open')?.()
            const audioHeader = new TextEncoder().encode('Path:audio\r\n')
            const binFrame = new Uint8Array(
              BINARY_HEADER_PREFIX_BYTES + audioHeader.length + EDGE_MP3_SAMPLE_BYTES.length,
            )
            new DataView(binFrame.buffer).setUint16(0, audioHeader.length, false)
            binFrame.set(audioHeader, BINARY_HEADER_PREFIX_BYTES)
            binFrame.set(EDGE_MP3_SAMPLE_BYTES, BINARY_HEADER_PREFIX_BYTES + audioHeader.length)
            handlers.get('message')?.(binFrame, true)
            handlers.get('message')?.('Path:turn.end\r\n\r\n', false)
          })
          return {
            send: () => {},
            close: () => {},
            on: ((event: string, listener: (...args: unknown[]) => void) => {
              handlers.set(event, listener)
            }) as never,
            removeAllListeners: () => {
              handlers.clear()
            },
          }
        },
      },
    )
    expect(seenUrls).toHaveLength(2)
    expect(seenUrls[0]).not.toBe(seenUrls[1])
    expect(synthesisResult.audioBytes.byteLength).toBe(EDGE_MP3_SAMPLE_BYTES.byteLength)
  })

  it('VT-L4: immediately removes an aborted queued non-active utterance without interrupting active playback', async () => {
    const fixture = await createDirectPipelineFixture({
      tempDirPrefix: VTL4_TEMP_DIR_PREFIX,
      channelId: 'vtl4-ch',
      channelName: 'VT-L4 Channel',
      maxQueueItems: VT_L4_MAX_QUEUE_ITEMS,
    })
    const { pipeline, played, stopped, endedEvents, channel } = fixture

    try {
      const active = await enqueueSingleSentence(pipeline, channel, '正在播放。')
      await waitForCondition(() => played.length === 1, 'active utterance begins playing')

      const queuedAbort = new AbortController()
      await enqueueSingleSentence(pipeline, channel, '排队待取消。', queuedAbort.signal)
      await enqueueSingleSentence(pipeline, channel, '排队保留。')
      expect(pipeline.queuedCount).toBe(VT_L4_MAX_QUEUE_ITEMS)

      // Abort the queued non-active utterance: capacity frees immediately without stopping active.
      queuedAbort.abort()
      expect(pipeline.queuedCount).toBe(1)
      expect(stopped).toHaveLength(0)

      // A replacement utterance fits immediately because the aborted item was removed.
      await enqueueSingleSentence(pipeline, channel, '新补位。')
      expect(pipeline.queuedCount).toBe(VT_L4_MAX_QUEUE_ITEMS)

      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[0]?.url ?? '',
        reason: 'completed',
      })
      await waitForCondition(() => played.length === 2, 'retained queued utterance plays')
      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[1]?.url ?? '',
        reason: 'completed',
      })
      await waitForCondition(() => played.length === 3, 'replacement utterance plays')
      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[2]?.url ?? '',
        reason: 'completed',
      })
      await pipeline.waitForIdle()

      expect(played.map((playedRequest) => playedRequest.title)).toEqual([
        '正在播放。',
        '排队保留。',
        '新补位。',
      ])
      expect(endedEvents[0]).toEqual({
        utteranceId: active.utteranceId,
        reason: TtsUtteranceEndReason.COMPLETED,
      })
    } finally {
      await fixture.cleanup()
    }
  })

  it('VT-L9: resets lastEndedPlaybackId on idle handleExecutorDisconnected() and on executorGeneration change', async () => {
    const fixture = await createDirectPipelineFixture({
      tempDirPrefix: VTL9_TEMP_DIR_PREFIX,
      channelId: 'vtl9-ch',
      channelName: 'VT-L9 Channel',
      maxQueueItems: VT_L9_MAX_QUEUE_ITEMS,
      maxSegmentPlaybackMs: VT_L9_WATCHDOG_MS,
    })
    const { pipeline, played, channel } = fixture

    try {
      // 1. Advance watermark to playbackId=5 in generation 1.
      await enqueueSingleSentence(pipeline, channel, 'Gen1.')
      await waitForCondition(() => played.length === 1, 'gen1 utterance starts')
      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[0]?.url ?? '',
        reason: 'completed',
        playbackId: PLAYBACK_ID_GEN1_INITIAL,
        executorGeneration: EXECUTOR_GEN_ONE,
      })
      await pipeline.waitForIdle()

      // 2. Executor disconnects while idle; restarted playbackId=1 must resolve immediately.
      pipeline.handleExecutorDisconnected('executor restarted while idle')
      await enqueueSingleSentence(pipeline, channel, 'AfterIdleDisconnect.')
      await waitForCondition(() => played.length === 2, 'post-disconnect utterance starts')
      const disconnectStartMs = Date.now()
      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[1]?.url ?? '',
        reason: 'completed',
        playbackId: PLAYBACK_ID_RESTARTED,
        executorGeneration: EXECUTOR_GEN_ONE,
      })
      await pipeline.waitForIdle()
      expect(Date.now() - disconnectStartMs).toBeLessThan(VT_L9_RESOLVE_LIMIT_MS)

      // 3. Bump watermark to playbackId=10 in generation 1, then deliver generation 2 playbackId=1.
      await enqueueSingleSentence(pipeline, channel, 'Gen1High.')
      await waitForCondition(() => played.length === 3, 'gen1 high watermark starts')
      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[2]?.url ?? '',
        reason: 'completed',
        playbackId: PLAYBACK_ID_GEN1_HIGH,
        executorGeneration: EXECUTOR_GEN_ONE,
      })
      await pipeline.waitForIdle()

      await enqueueSingleSentence(pipeline, channel, 'Gen2Restart.')
      await waitForCondition(() => played.length === 4, 'gen2 utterance starts')
      const genBumpStartMs = Date.now()
      pipeline.handleAudioEnded({
        channel: 'voice',
        url: played[3]?.url ?? '',
        reason: 'completed',
        playbackId: PLAYBACK_ID_RESTARTED,
        executorGeneration: EXECUTOR_GEN_TWO,
      })
      await pipeline.waitForIdle()
      expect(Date.now() - genBumpStartMs).toBeLessThan(VT_L9_RESOLVE_LIMIT_MS)
    } finally {
      await fixture.cleanup()
    }
  })
})
