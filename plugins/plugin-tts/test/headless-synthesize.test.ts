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
  TtsAccessRole,
  TtsAudioFormat,
  TtsChannelKind,
  type TtsDriver,
  TtsErrorCode,
  type TtsService,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const TEMP_DIR_PREFIX = 'elysia-tts-headless-'
const OWNER_ACTOR = Object.freeze({ role: TtsAccessRole.OWNER, actorId: 'headless-owner' })
const SAMPLE_WAV_BYTES = new Uint8Array([
  0x52, 0x49, 0x46, 0x46, 0x24, 0x00, 0x00, 0x00, 0x57, 0x41,
])
const RM_RETRY_COUNT = 5
const RM_RETRY_DELAY_MS = 50
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503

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
    resolveVoice: () => 'alloy',
    synthesize: async (req) => {
      synthCalls.push(req.text)
      return {
        audioBytes: SAMPLE_WAV_BYTES,
        format: req.format,
        voice: req.voice,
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
  await tts.createChannel(
    {
      id: 'headless-ch',
      name: 'Headless OpenAI Speech',
      kind: TtsChannelKind.OPENAI_SPEECH,
      endpoint: 'https://api.openai.com/v1/audio/speech',
      format: TtsAudioFormat.WAV,
      enabled: true,
      config: { voice: 'alloy' },
    },
    OWNER_ACTOR,
  )
  await tts.setActiveChannel('headless-ch', OWNER_ACTOR)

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
    expect(first.channelId).toBe('headless-ch')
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
      (err: unknown) =>
        ElysiaError.is(err) &&
        err.code === TtsErrorCode.AUDIO_UNAVAILABLE &&
        err.httpStatus === HTTP_STATUS_SERVICE_UNAVAILABLE,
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
      async play(req: AudioPlayRequestSeam): Promise<void> {
        playedRequests.push(req)
        queueMicrotask(() => {
          const event: AudioEndedEventSeam = {
            channel: 'voice',
            url: req.url ?? '',
            reason: 'completed',
          }
          ;(this.audioCtx as unknown as { emit(name: string, payload: unknown): void }).emit(
            'audio/ended',
            event,
          )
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
      (err: unknown) => ElysiaError.is(err) && err.code === TtsErrorCode.AUDIO_UNAVAILABLE,
    )
  })

  it('supports custom audioSink override without mounting Cordis ctx.audio', async () => {
    const played: AudioPlayRequestSeam[] = []
    let emitEnded: ((url: string) => void) | undefined

    const customSink: AudioServiceSeam = {
      async play(req) {
        played.push(req)
        queueMicrotask(() => {
          emitEnded?.(req.url ?? '')
        })
      },
      async stop() {},
    }

    const { kernel, tts } = await createHeadlessHarness({ audioSink: customSink })
    emitEnded = (url) => {
      ;(kernel.root as unknown as { emit(name: string, payload: unknown): void }).emit(
        'audio/ended',
        { channel: 'voice', url, reason: 'completed' },
      )
    }

    expect(tts.hasLocalAudioPlayback()).toBe(true)
    const result = await tts.speak({ text: 'Custom sink playback.' })
    expect(result.queuedSentences).toBe(1)
    await tts.waitForIdle()
    expect(played).toHaveLength(1)
  })
})
