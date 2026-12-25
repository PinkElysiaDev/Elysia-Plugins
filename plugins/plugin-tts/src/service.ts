/**
 * Multi-channel text-to-speech service (`TtsService` / `ctx.tts`) for `@elysia-ai/plugin-tts`.
 *
 * Exposes `provide = 'tts'`, `inject = ['db']`, manages `tts__channels` via isolated
 * `plugin:tts` migrations, provides headless `synthesize()` backed by SHA-256 disk LRU cache,
 * and soft-probes optional `audio` (local `voice` bus playback + Auto-Ducking), `commands`,
 * `agent`, and `webui` services.
 */

import { readFile } from 'node:fs/promises'
import path from 'node:path'
import {
  type AgentServiceApi,
  ContentBlockType,
  ToolApprovalPolicy,
  type ToolEntry,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import {
  type ConfigService,
  type Context,
  createSecretRedactor,
  type Disposable,
  definePlugin,
  type PluginDefinition,
  type SecretRedactor,
  Service,
} from '@elysia-ai/kernel'
import type { CommandService, PermissionService } from '@elysia-ai/runtime'
import { z } from 'zod'
import {
  computeChannelCacheFingerprint,
  computeTtsCacheKey,
  TtsDiskCache,
  type TtsDiskCacheStats,
} from './cache.ts'
import {
  createTtsError,
  DEFAULT_SPEECH_SPEED,
  DEFAULT_TTS_SAMPLE_TEXT,
  formatTtsErrorMessage,
  MAX_SPEECH_SPEED,
  MIN_SPEECH_SPEED,
  parseDriverConfigForKind,
  resolveChannelEndpoint,
  TTS_EVENT_UTTERANCE_ENDED,
  TTS_EVENT_UTTERANCE_STARTED,
  TTS_PLUGIN_SHORT_NAME,
  TTS_SERVICE_KEY,
  type TtsChannelCreateInput,
  TtsChannelCreateInputSchema,
  TtsChannelKind,
  type TtsChannelRecord,
  type TtsChannelUpdateInput,
  TtsChannelUpdateInputSchema,
  TtsErrorCode,
  TtsPluginConfig,
  type TtsPluginConfigInput,
  type TtsServiceApi,
  type TtsSpeakOptions,
  type TtsSpeakResult,
  type TtsSynthesizeOptions,
  type TtsSynthesizeResult,
  type TtsTestChannelResult,
  type TtsUtteranceEndedEvent,
  type TtsUtteranceStartedEvent,
} from './config.ts'
import {
  createTtsDriverRegistry,
  type TtsDriver,
  type TtsWebSocketFactory,
} from './drivers/index.ts'
import {
  deleteTtsChannelRow,
  findTtsChannelRow,
  insertTtsChannelRow,
  listTtsChannelRows,
  TTS_MIGRATIONS,
  updateTtsChannelRow,
} from './migrations.ts'
import {
  type AudioEndedEventSeam,
  type AudioExecutorStateEventSeam,
  type AudioServiceSeam,
  TtsPlaybackPipeline,
} from './pipeline.ts'
import {
  assertOriginChangeSafe,
  type SecretResolverFn,
  type TtsDnsLookupFn,
  type TtsFetchFn,
  type TtsSsrfPolicy,
  validateChannelSecretsForStorage,
  validateTtsEndpointUrl,
  WEBSOCKET_ALLOWED_PROTOCOLS,
} from './security.ts'
import { sanitizeTtsText, splitTtsSentences } from './text-splitter.ts'

const TTS_LOGGER_SCOPE = 'plugin-tts'
const TTS_SERVICE_EFFECT_LABEL = 'plugin-tts:service'
const DB_SERVICE_KEY = 'db' as const
const AUDIO_SERVICE_KEY = 'audio'
const RUNTIME_SERVICE_KEY = 'runtime'
const AUDIO_ENDED_EVENT = 'audio/ended' as const
const AUDIO_EXECUTOR_STATE_EVENT = 'audio/executor-state' as const
const DISCONNECTED_EXECUTOR_STATES: ReadonlySet<AudioExecutorStateEventSeam['state']> = new Set([
  'error',
  'reconnecting',
  'stopped',
])
const CONFIG_SERVICE_KEY = 'config'
const COMMANDS_SERVICE_KEY = 'commands'
const PERMISSIONS_SERVICE_KEY = 'permissions' as const
const AGENT_SERVICE_KEY = 'agent'
const WEBUI_SERVICE_KEY = 'webui'
const WEBUI_RPC_NAMESPACE = 'tts'
const WEBUI_ACCESS_OWNER = 'owner' as const
const WEBUI_ACCESS_OBSERVER = 'observer' as const
const TTS_CHANNELS_TABLE = 'tts__channels'
const WEBUI_EXPLORER_SORT_COLUMN = 'updated_at'
const WEBUI_EXPLORER_SORT_DIRECTION = 'desc' as const
const TTS_SPEAK_CAPABILITY = 'tts:speak'
const TTS_COMMAND_SPEAK_CAPABILITY = 'tts:command.speak'
const TTS_PERMISSIONS_PLUGIN_NAME = 'plugin-tts:permissions' as const
const TTS_PERMISSIONS_EFFECT_LABEL = 'plugin-tts:permissions'
const MEMBER_DEFAULT_TIER = 'member' as const
const ADMIN_DEFAULT_TIER = 'admin' as const
const TTS_AGENT_TOOL_NAME = 'tts.speak'
const TTS_COMMAND_NAME = 'tts speak'
const TTS_COMMAND_ALIAS_ZH = '朗读'
const TEMPLATE_PLACEHOLDER_PATTERN = /\{\{[a-z]+\}\}/g
const TEMPLATE_PREVIEW_PLACEHOLDER = 'sample'
const UNIQUE_CONSTRAINT_FRAGMENT = 'unique constraint'
const DUPLICATE_KEY_FRAGMENT = 'duplicate key'
const SYNTHESIS_ABORTED_MESSAGE = 'TTS synthesis request was aborted'

const TTS_CAPABILITY_SPECS = Object.freeze([
  {
    id: TTS_SPEAK_CAPABILITY,
    description: 'Synthesize and speak short natural responses through TTS via Agent tool',
    defaultTier: MEMBER_DEFAULT_TIER,
  },
  {
    id: TTS_COMMAND_SPEAK_CAPABILITY,
    description: 'Manually trigger TTS speech playback via /朗读 (/tts speak) chat command',
    defaultTier: ADMIN_DEFAULT_TIER,
  },
] as const)
const DEFAULT_PRIORITY = 0
const MAX_SAMPLE_TEXT_LENGTH = 200

const EmptyRpcInputSchema = z.object({}).strict().prefault({})
const RpcOkOutputSchema = z.object({ ok: z.literal(true) }).strict()
const RpcDeleteOutputSchema = z.object({ isDeleted: z.boolean() }).strict()

const ChannelRecordOutputSchema = z
  .object({
    id: z.string(),
    name: z.string(),
    kind: z.string(),
    endpoint: z.string(),
    format: z.string(),
    enabled: z.boolean(),
    configJson: z.string(),
    revision: z.number().int(),
    createdAt: z.number(),
    updatedAt: z.number(),
  })
  .strict()

const ChannelListOutputSchema = z
  .object({
    items: z.array(ChannelRecordOutputSchema),
  })
  .strict()

const ActiveChannelOutputSchema = z.object({
  channelId: z.string().nullable(),
})

const SetActiveChannelRpcInputSchema = z
  .object({
    channelId: z.string().nullable(),
  })
  .strict()

const UpdateChannelRpcInputSchema = TtsChannelUpdateInputSchema.extend({
  id: z.string().trim().min(1),
}).strict()

const DeleteChannelRpcInputSchema = z
  .object({
    id: z.string().trim().min(1),
  })
  .strict()

const TestChannelRpcInputSchema = z
  .object({
    channelId: z.string().trim().min(1),
    sampleText: z.string().trim().min(1).max(MAX_SAMPLE_TEXT_LENGTH).optional(),
  })
  .strict()

const TestChannelOutputSchema = z.object({
  ok: z.boolean(),
  latencyMs: z.number(),
  error: z.string().optional(),
})

const SpeakRpcInputSchema = z
  .object({
    text: z.string().min(1),
    channelId: z.string().min(1).optional(),
    emotion: z.string().min(1).optional(),
    speed: z.number().min(MIN_SPEECH_SPEED).max(MAX_SPEECH_SPEED).optional(),
    interrupt: z.boolean().optional(),
    priority: z.number().int().optional(),
  })
  .strict()

const SpeakRpcOutputSchema = z.object({
  utteranceId: z.string(),
  queuedSentences: z.number().int(),
})

const SpeakCommandArgsSchema = z.object({
  text: z.string().min(1).meta({ positional: 0, rest: true, placeholder: 'text' }),
  interrupt: z.boolean().optional().meta({ short: 'i' }),
})

/**
 * Minimal structural RPC request context matching `ctx.webui.registerRpc` without importing `@elysia-ai/webui`.
 */
export interface WebuiRpcRequestContextLike {
  readonly principal?: { readonly role: string; readonly subject?: string }
  readonly requestId?: string
  readonly signal?: AbortSignal
}

/**
 * Structural RPC method specification compatible with `ctx.webui.registerRpc`.
 */
export interface WebuiTtsRpcSpecLike<TInput = unknown, TOutput = unknown> {
  readonly namespace: string
  readonly method: string
  readonly summary: string
  readonly access?: 'owner' | 'observer'
  readonly requiresServices?: readonly string[]
  readonly input: z.ZodType<TInput>
  readonly output: z.ZodType<TOutput>
  readonly handler: (
    input: TInput,
    rpcCtx?: WebuiRpcRequestContextLike,
  ) => Promise<TOutput> | TOutput
}

/**
 * Minimal structural WebUI seam softly probed via `ctx.get('webui', true)`.
 */
export interface WebuiTtsSeam {
  registerRpc?<TInput, TOutput>(spec: WebuiTtsRpcSpecLike<TInput, TOutput>): Disposable
  registerExplorerTable?(spec: {
    readonly table: string
    readonly defaultSortColumn: string
    readonly defaultSortDirection?: 'asc' | 'desc'
  }): Disposable
}

/**
 * Optional runtime overrides accepted by {@link TtsService} and {@link createTtsPlugin}
 * for deterministic tests, custom transports, or workspace paths.
 */
export interface TtsServiceRuntimeOptions {
  /** Workspace root directory used to resolve relative `cacheDir` (defaults to `process.cwd()`). */
  readonly rootDir?: string
  /** Optional explicit byte ceiling overriding `config.maxCacheMb`. */
  readonly maxCacheBytes?: number
  /** Injectable HTTP `fetch` transport for tests (omitted in production to use L0 DNS-pinned fetch). */
  readonly fetchFn?: TtsFetchFn
  /** Injectable DNS resolver for SSRF validation. */
  readonly dnsLookup?: TtsDnsLookupFn
  /** Injectable WebSocket factory used by `edge-tts`. */
  readonly createWebSocket?: TtsWebSocketFactory
  /** Optional secret resolver overriding `ctx.config.getSecret`. */
  readonly resolveSecret?: SecretResolverFn
  /** Optional custom driver overrides keyed by {@link TtsChannelKind}. */
  readonly driverOverrides?: Partial<Readonly<Record<TtsChannelKind, TtsDriver>>>
  /** Optional shared secret redactor scrubbing error strings and logs. */
  readonly redactor?: SecretRedactor
  /** Injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
  /** Optional explicit per-segment playback watchdog timeout override in milliseconds. */
  readonly maxSegmentPlaybackMs?: number
  /** Optional override for per-sentence synthesis retry count. */
  readonly maxSynthesisRetries?: number
  /** Optional base exponential backoff delay in milliseconds for synthesis retries. */
  readonly synthesisRetryBaseMs?: number
  /** Optional max exponential backoff delay in milliseconds for synthesis retries. */
  readonly synthesisRetryMaxMs?: number
  /**
   * Optional custom local audio sink used by `speak()` when `ctx.audio` is not mounted.
   * When omitted, `TtsService` softly tracks `ctx.audio` via `internal/service`.
   */
  readonly audioSink?: AudioServiceSeam
}

interface AudioEventBusSeam {
  on(
    eventName: typeof AUDIO_ENDED_EVENT,
    listener: (event: AudioEndedEventSeam) => void,
  ): Disposable
  on(
    eventName: typeof AUDIO_EXECUTOR_STATE_EVENT,
    listener: (event: AudioExecutorStateEventSeam) => void,
  ): Disposable
}

declare module '@elysia-ai/kernel' {
  interface Context {
    /** Multi-channel TTS synthesis & voice-bus speech queue service. */
    tts: TtsServiceApi
  }

  interface Events {
    /** Emitted when a queued TTS utterance starts synthesis/playback. */
    [TTS_EVENT_UTTERANCE_STARTED](event: TtsUtteranceStartedEvent): void
    /** Emitted when a TTS utterance completes, is interrupted, or errors. */
    [TTS_EVENT_UTTERANCE_ENDED](event: TtsUtteranceEndedEvent): void
  }
}

function parseStoredConfigJson(configJson: string): Readonly<Record<string, unknown>> {
  let parsed: unknown
  try {
    parsed = JSON.parse(configJson)
  } catch (error: unknown) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: 'Stored TTS channel config_json is malformed JSON',
      cause: error,
    })
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: 'Stored TTS channel config_json must be a JSON object',
    })
  }
  return parsed as Readonly<Record<string, unknown>>
}

function parseChannelDriverConfig(channel: TtsChannelRecord): Readonly<Record<string, unknown>> {
  return parseDriverConfigForKind(channel.kind, parseStoredConfigJson(channel.configJson))
}

function parseChannelSchemaOrThrow<TSchema extends z.ZodType>(
  schema: TSchema,
  rawInput: unknown,
  label: string,
): z.infer<TSchema> {
  const parsed = schema.safeParse(rawInput)
  if (!parsed.success) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: `Invalid TTS ${label}: ${parsed.error.issues[0]?.message ?? parsed.error.message}`,
    })
  }
  return parsed.data
}

function validateSpeedValue(speed: number | undefined): number {
  const effectiveSpeed = speed ?? DEFAULT_SPEECH_SPEED
  if (
    !Number.isFinite(effectiveSpeed) ||
    effectiveSpeed < MIN_SPEECH_SPEED ||
    effectiveSpeed > MAX_SPEECH_SPEED
  ) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_ARGUMENT,
      message: `TTS speed must be within [${String(MIN_SPEECH_SPEED)}, ${String(MAX_SPEECH_SPEED)}]`,
      details: { speed: effectiveSpeed },
    })
  }
  return effectiveSpeed
}

function isAudioServiceSeam(candidate: unknown): candidate is AudioServiceSeam {
  return (
    candidate !== null &&
    typeof candidate === 'object' &&
    typeof (candidate as AudioServiceSeam).play === 'function' &&
    typeof (candidate as AudioServiceSeam).stop === 'function'
  )
}

function isWebuiTtsSeam(candidate: unknown): candidate is WebuiTtsSeam {
  return (
    candidate !== null &&
    typeof candidate === 'object' &&
    (typeof (candidate as WebuiTtsSeam).registerRpc === 'function' ||
      typeof (candidate as WebuiTtsSeam).registerExplorerTable === 'function')
  )
}

interface SharedSynthesisResult {
  readonly filePath: string
  readonly audioBytes: Uint8Array
}

interface SharedSynthesisFlightParams {
  readonly cacheKey: string
  readonly channel: TtsChannelRecord
  readonly parsedConfig: Readonly<Record<string, unknown>>
  readonly sanitizedText: string
  readonly voice: string
  readonly emotion?: string
  readonly speed: number
}

interface SharedSynthesisFlight {
  readonly controller: AbortController
  readonly promise: Promise<SharedSynthesisResult>
  activeWaiterCount: number
}

function createSynthesisAbortedError(): Error {
  return createTtsError({
    code: TtsErrorCode.SYNTHESIS_ABORTED,
    message: SYNTHESIS_ABORTED_MESSAGE,
  })
}

function createEmptySpeakResult(): TtsSpeakResult {
  return { utteranceId: '', queuedSentences: 0 }
}

function buildSynthesisFlightKey(cacheKey: string, format: TtsChannelRecord['format']): string {
  return `${cacheKey}.${format}`
}

function isUniqueConstraintError(error: unknown): boolean {
  const message = formatTtsErrorMessage(error).toLowerCase()
  return message.includes(UNIQUE_CONSTRAINT_FRAGMENT) || message.includes(DUPLICATE_KEY_FRAGMENT)
}

/**
 * Authoritative L6 multi-channel TTS service mounted at `ctx.tts`.
 *
 * Strong dependency is strictly `['db']`; local playback (`audio`) and optional
 * integrations (`commands`, `agent`, `webui`) are soft-probed via `ctx.get(..., true)`.
 */
export class TtsService extends Service implements TtsServiceApi {
  /** Authoritative Cordis service key mounted at `ctx.tts`. */
  static readonly provide = TTS_SERVICE_KEY
  /** Strong Cordis service dependencies required before initialization. */
  static readonly inject = [DB_SERVICE_KEY] as const
  /** Synchronous Zod v4 plugin configuration schema. */
  static readonly Config = TtsPluginConfig

  // TS `private` fields remain Proxy-safe under Cordis's caller-tracking Service Proxy.
  private readonly serviceCtx: Context
  private readonly config: TtsPluginConfig
  private readonly runtimeOptions: TtsServiceRuntimeOptions
  private readonly drivers: Readonly<Record<TtsChannelKind, TtsDriver>>
  private readonly cache: TtsDiskCache
  private readonly redactor: SecretRedactor
  private readonly now: () => number
  private readonly ssrfPolicy: TtsSsrfPolicy

  private readonly inFlightSyntheses = new Map<string, SharedSynthesisFlight>()

  private activeChannelId: string | null
  private isInitialized = false
  private rawAudioTarget: unknown = null
  private pipeline: TtsPlaybackPipeline | null = null
  private detachFromWebui: Disposable | null = null

  /**
   * Construct a new {@link TtsService} bound to the owning Cordis {@link Context}.
   *
   * @param ctx - Active Cordis context with `audio` and `db` injected.
   * @param rawConfig - Plugin configuration validated through {@link TtsPluginConfig}.
   * @param runtimeOptions - Optional workspace path, transport, and secret hooks.
   */
  constructor(
    ctx: Context,
    rawConfig?: TtsPluginConfigInput,
    runtimeOptions?: TtsServiceRuntimeOptions,
  ) {
    super(ctx, TtsService.provide)
    this.serviceCtx = ctx
    this.config = TtsPluginConfig.parse(rawConfig ?? {})
    this.runtimeOptions = runtimeOptions ?? {}
    this.activeChannelId = this.config.activeChannelId
    this.drivers = createTtsDriverRegistry(this.runtimeOptions.driverOverrides)
    this.redactor = this.runtimeOptions.redactor ?? createSecretRedactor()
    this.now = this.runtimeOptions.now ?? (() => Date.now())
    this.ssrfPolicy = Object.freeze({
      isLoopbackAllowed: this.config.isLoopbackAllowed,
      isPrivateNetworkAllowed: this.config.isPrivateNetworkAllowed,
      isInsecureHttpAllowed: this.config.isInsecureHttpAllowed,
    })

    const resolvedCacheDir = path.resolve(
      this.runtimeOptions.rootDir ?? process.cwd(),
      this.config.cacheDir,
    )
    this.cache = new TtsDiskCache({
      cacheDir: resolvedCacheDir,
      maxCacheBytes: this.runtimeOptions.maxCacheBytes,
      maxCacheMb: this.config.maxCacheMb,
      maxCacheEntries: this.config.maxCacheEntries,
      now: this.now,
    })
  }

  /**
   * Run `plugin:tts` database migration, initialize the disk LRU cache, attach the optional
   * local audio playback pipeline (watching `internal/service` for late `ctx.audio` mounts),
   * and register optional extensions.
   */
  async [Service.init](): Promise<void> {
    await this.serviceCtx.effect(async () => {
      await this.serviceCtx.db.registerPluginMigrations(TTS_PLUGIN_SHORT_NAME, TTS_MIGRATIONS)
      await this.cache.init()
      this.isInitialized = true
      this.attachInitialAudioSeam()
      this.attachWebuiIfAvailable()

      const unsubscribeServiceEvents = this.serviceCtx.on(
        'internal/service',
        (serviceName, value) => {
          if (serviceName === AUDIO_SERVICE_KEY) {
            this.handleAudioServiceChanged(value)
          } else if (serviceName === WEBUI_SERVICE_KEY) {
            this.handleWebuiServiceChanged(value)
          }
        },
      )

      const audioBus = this.serviceCtx as unknown as AudioEventBusSeam
      const unsubscribeAudioEnded = audioBus.on(AUDIO_ENDED_EVENT, (event) => {
        this.pipeline?.handleAudioEnded(event)
      })
      const unsubscribeExecutorState = audioBus.on(AUDIO_EXECUTOR_STATE_EVENT, (event) => {
        if (DISCONNECTED_EXECUTOR_STATES.has(event.state)) {
          this.pipeline?.handleExecutorDisconnected(event.message)
        }
      })

      const optionalDisposables = this.registerOptionalIntegrations()
      this.serviceCtx
        .logger(TTS_LOGGER_SCOPE)
        .info(
          { cacheDir: this.cache.directory, hasLocalAudio: this.pipeline !== null },
          'tts plugin initialized',
        )

      return async () => {
        for (const dispose of optionalDisposables) {
          dispose()
        }
        this.detachWebui()
        unsubscribeExecutorState()
        unsubscribeAudioEnded()
        unsubscribeServiceEvents()
        this.isInitialized = false
        this.rawAudioTarget = null
        this.abortAllInFlightSyntheses()
        const activePipeline = this.pipeline
        this.pipeline = null
        if (activePipeline !== null) {
          await activePipeline.dispose()
        }
      }
    }, TTS_SERVICE_EFFECT_LABEL)
  }

  /**
   * Return whether a local `voice` playback bus (`ctx.audio` or custom `audioSink`) is currently bound.
   */
  hasLocalAudioPlayback(): boolean {
    return this.pipeline !== null
  }

  /**
   * Moderate, sanitize, and synthesize text directly into a cached audio file and Buffer
   * without requiring a local `ctx.audio` playback bus.
   *
   * @param options - Raw input text and optional channel, emotion, speed, and abort overrides.
   * @returns Synthesized {@link TtsSynthesizeResult} with `audioBuffer`, `filePath`, and `cacheHit`.
   */
  async synthesize(options: TtsSynthesizeOptions): Promise<TtsSynthesizeResult> {
    this.assertInitialized()
    const sanitizedText = this.prepareSynthesizeText(options.text)
    if (options.signal?.aborted) {
      throw createSynthesisAbortedError()
    }

    const { channel, parsedConfig, speed, voice } = await this.resolveSynthesisPlan(
      options.channelId,
      options.speed,
    )
    const cacheKey = computeTtsCacheKey({
      channelId: channel.id,
      revision: channel.revision,
      voice,
      format: channel.format,
      speed,
      emotion: options.emotion,
      text: sanitizedText,
      channelFingerprint: computeChannelCacheFingerprint(channel),
    })

    const cachedPath = await this.cache.get(cacheKey, channel.format)
    if (cachedPath !== null) {
      return this.readCachedAudioResult(cachedPath, channel, sanitizedText)
    }
    if (options.signal?.aborted) {
      throw createSynthesisAbortedError()
    }

    const flightKey = buildSynthesisFlightKey(cacheKey, channel.format)
    const existingFlight = this.inFlightSyntheses.get(flightKey)
    const isCoalesced = existingFlight !== undefined && !existingFlight.controller.signal.aborted
    const flight = isCoalesced
      ? existingFlight
      : this.createSharedSynthesisFlight(flightKey, {
          cacheKey,
          channel,
          parsedConfig,
          sanitizedText,
          voice,
          emotion: options.emotion,
          speed,
        })

    const flightResult = await this.awaitSharedSynthesisFlight(flightKey, flight, options.signal)
    return {
      audioBuffer: Buffer.from(flightResult.audioBytes),
      filePath: flightResult.filePath,
      format: channel.format,
      channelId: channel.id,
      text: sanitizedText,
      cacheHit: isCoalesced,
    }
  }

  private prepareSynthesizeText(rawText: string): string {
    const moderatedText = this.moderateSpokenText(rawText)
    if (moderatedText === null) {
      throw createTtsError({
        code: TtsErrorCode.INVALID_ARGUMENT,
        message: 'TTS input text was blocked by outbound moderation',
      })
    }
    const sanitizedText = sanitizeTtsText(moderatedText, this.config.maxTextLength)
    if (sanitizedText.length === 0) {
      throw createTtsError({
        code: TtsErrorCode.INVALID_ARGUMENT,
        message: 'TTS input text is empty after sanitization',
      })
    }
    return sanitizedText
  }

  private async readCachedAudioResult(
    cachedPath: string,
    channel: TtsChannelRecord,
    sanitizedText: string,
  ): Promise<TtsSynthesizeResult> {
    const releasePin = this.cache.pin(cachedPath)
    try {
      const audioBuffer = await readFile(cachedPath)
      return {
        audioBuffer,
        filePath: cachedPath,
        format: channel.format,
        channelId: channel.id,
        text: sanitizedText,
        cacheHit: true,
      }
    } finally {
      releasePin()
    }
  }

  private createSharedSynthesisFlight(
    flightKey: string,
    flightParams: SharedSynthesisFlightParams,
  ): SharedSynthesisFlight {
    const controller = new AbortController()
    const driver = this.drivers[flightParams.channel.kind]
    const runSynthesis = async (): Promise<SharedSynthesisResult> => {
      const synthesis = await driver.synthesize(
        {
          channel: flightParams.channel,
          parsedConfig: flightParams.parsedConfig,
          text: flightParams.sanitizedText,
          voice: flightParams.voice,
          emotion: flightParams.emotion,
          speed: flightParams.speed,
          format: flightParams.channel.format,
          signal: controller.signal,
          timeoutMs: this.config.requestTimeoutMs,
        },
        this.buildDriverRuntimeContext(),
      )
      if (controller.signal.aborted) {
        throw createSynthesisAbortedError()
      }
      const filePath = await this.cache.put(
        flightParams.cacheKey,
        flightParams.channel.format,
        synthesis.audioBytes,
      )
      return { filePath, audioBytes: synthesis.audioBytes }
    }

    let flight!: SharedSynthesisFlight
    const promise = runSynthesis().finally(() => {
      this.removeInFlightSynthesis(flightKey, flight)
    })
    flight = {
      controller,
      activeWaiterCount: 0,
      promise,
    }
    this.inFlightSyntheses.set(flightKey, flight)
    return flight
  }

  private awaitSharedSynthesisFlight(
    flightKey: string,
    flight: SharedSynthesisFlight,
    callerSignal?: AbortSignal,
  ): Promise<SharedSynthesisResult> {
    flight.activeWaiterCount += 1
    if (callerSignal === undefined) {
      return flight.promise.finally(() => {
        this.decrementFlightWaiterCount(flight)
      })
    }

    return new Promise<SharedSynthesisResult>((resolve, reject) => {
      let isSettled = false
      const releaseWaiter = (): void => {
        callerSignal.removeEventListener('abort', onCallerAbort)
        this.decrementFlightWaiterCount(flight)
      }
      const onCallerAbort = (): void => {
        if (isSettled) return
        isSettled = true
        releaseWaiter()
        if (flight.activeWaiterCount === 0) {
          this.removeInFlightSynthesis(flightKey, flight)
          flight.controller.abort()
        }
        reject(createSynthesisAbortedError())
      }

      callerSignal.addEventListener('abort', onCallerAbort, { once: true })
      void flight.promise.then(
        (synthesisResult) => {
          if (isSettled) return
          isSettled = true
          releaseWaiter()
          resolve(synthesisResult)
        },
        (error: unknown) => {
          if (isSettled) return
          isSettled = true
          releaseWaiter()
          reject(error)
        },
      )
    })
  }

  private removeInFlightSynthesis(flightKey: string, flight: SharedSynthesisFlight): void {
    if (this.inFlightSyntheses.get(flightKey) === flight) {
      this.inFlightSyntheses.delete(flightKey)
    }
  }

  private decrementFlightWaiterCount(flight: SharedSynthesisFlight): void {
    flight.activeWaiterCount = Math.max(0, flight.activeWaiterCount - 1)
  }

  private abortAllInFlightSyntheses(): void {
    const flights = [...this.inFlightSyntheses.values()]
    this.inFlightSyntheses.clear()
    for (const flight of flights) {
      flight.controller.abort()
    }
  }

  /**
   * Sanitize, split into sentences, prefetch in parallel, and enqueue spoken playback
   * onto `ctx.audio` (`voice` bus) or a configured custom `audioSink`.
   *
   * @param options - Spoken text, optional channel/emotion/speed overrides, and barge-in flag.
   * @returns Assigned utterance ID and count of enqueued sentences.
   */
  async speak(options: TtsSpeakOptions): Promise<TtsSpeakResult> {
    const pipeline = this.requirePlaybackPipeline()
    const isInterrupt = options.interrupt === true
    const moderatedText = this.moderateSpokenText(options.text)
    const sentences =
      moderatedText === null
        ? []
        : splitTtsSentences(moderatedText, { maxTextLength: this.config.maxTextLength })
    if (sentences.length === 0) {
      if (isInterrupt) await pipeline.clearQueue()
      return createEmptySpeakResult()
    }

    const { channel, parsedConfig, speed, voice } = await this.resolveSynthesisPlan(
      options.channelId,
      options.speed,
    )

    return pipeline.enqueue({
      channel,
      parsedConfig,
      text: sentences.join(' '),
      sentences,
      voice,
      emotion: options.emotion,
      speed,
      priority: options.priority ?? DEFAULT_PRIORITY,
      isInterrupt,
      signal: options.signal,
    })
  }

  /**
   * Stop only the currently playing utterance while preserving queued items.
   * Safe no-op when no local audio bus is mounted.
   */
  async stopCurrent(): Promise<void> {
    this.assertInitialized()
    if (this.pipeline === null) return
    await this.pipeline.stopCurrent()
  }

  /**
   * Immediately abort all in-flight syntheses, empty the queue, and stop `voice` playback.
   * Safe no-op when no local audio bus is mounted.
   */
  async clearQueue(): Promise<void> {
    this.assertInitialized()
    if (this.pipeline === null) return
    await this.pipeline.clearQueue()
  }

  /**
   * Wait until all active and queued speech utterances have finished or stopped.
   */
  async waitForIdle(): Promise<void> {
    await this.pipeline?.waitForIdle()
  }

  /**
   * Return immutable disk cache occupancy statistics.
   *
   * @returns Frozen {@link TtsDiskCacheStats}.
   */
  getCacheStats(): TtsDiskCacheStats {
    return this.cache.getStats()
  }

  /**
   * Return the active default channel ID (`null` when TTS is muted globally).
   */
  getActiveChannelId(): string | null {
    return this.activeChannelId
  }

  /**
   * List all persisted TTS channels from `tts__channels` (never containing plaintext secrets).
   */
  async listChannels(): Promise<readonly TtsChannelRecord[]> {
    return listTtsChannelRows(this.serviceCtx.db)
  }

  /**
   * Fetch a single TTS channel by ID, or `null` if not found.
   *
   * @param channelId - Channel identifier.
   */
  async getChannel(channelId: string): Promise<TtsChannelRecord | null> {
    return findTtsChannelRow(this.serviceCtx.db, channelId)
  }

  /**
   * Set the active default channel ID, or pass `null` to mute global TTS playback.
   *
   * @param channelId - Target enabled channel ID or `null`.
   */
  async setActiveChannel(channelId: string | null): Promise<void> {
    if (channelId === null) {
      this.activeChannelId = null
      return
    }
    const channel = await this.requireChannelRow(channelId)
    if (!channel.enabled) {
      throw createTtsError({
        code: TtsErrorCode.CHANNEL_DISABLED,
        message: `TTS channel "${channelId}" is disabled and cannot be activated`,
        details: { channelId },
      })
    }
    this.activeChannelId = channelId
  }

  /**
   * Create a new TTS channel after enforcing secret-reference storage rules,
   * schema validation, and static SSRF endpoint validation.
   *
   * @param rawInput - Channel creation payload.
   * @returns Newly persisted {@link TtsChannelRecord}.
   */
  async createChannel(rawInput: TtsChannelCreateInput): Promise<TtsChannelRecord> {
    const input = parseChannelSchemaOrThrow(
      TtsChannelCreateInputSchema,
      rawInput,
      'channel payload',
    )
    validateChannelSecretsForStorage(input.config, input.endpoint)
    const validatedConfig = parseDriverConfigForKind(input.kind, input.config)
    await this.validateChannelEndpointForStorage(input.kind, input.endpoint)

    try {
      return await insertTtsChannelRow(this.serviceCtx.db, {
        id: input.id,
        name: input.name,
        kind: input.kind,
        endpoint: input.endpoint,
        format: input.format,
        isEnabled: input.enabled,
        configJson: JSON.stringify(validatedConfig),
        timestampMs: this.now(),
      })
    } catch (error: unknown) {
      if (isUniqueConstraintError(error)) {
        throw createTtsError({
          code: TtsErrorCode.CHANNEL_ALREADY_EXISTS,
          message: `TTS channel "${input.id}" already exists`,
          details: { channelId: input.id },
          cause: error,
        })
      }
      throw error
    }
  }

  /**
   * Update an existing TTS channel after enforcing secret storage checks,
   * origin-change credential exfiltration guards, static SSRF validation,
   * and optimistic `revision` CAS.
   *
   * @param channelId - Target channel identifier.
   * @param rawPatch - Partial fields to update.
   * @returns Updated {@link TtsChannelRecord} with incremented `revision`.
   */
  async updateChannel(
    channelId: string,
    rawPatch: TtsChannelUpdateInput,
  ): Promise<TtsChannelRecord> {
    const patch = parseChannelSchemaOrThrow(
      TtsChannelUpdateInputSchema,
      rawPatch,
      'channel update payload',
    )
    const existing = await this.requireChannelRow(channelId)
    const expectedRevision = patch.expectedRevision ?? existing.revision
    const merged = await this.prepareUpdatedChannelPayload(existing, patch)

    const updated = await updateTtsChannelRow(this.serviceCtx.db, {
      id: channelId,
      name: patch.name ?? existing.name,
      kind: merged.kind,
      endpoint: merged.endpoint,
      format: patch.format ?? existing.format,
      isEnabled: patch.enabled ?? existing.enabled,
      configJson: JSON.stringify(merged.config),
      expectedRevision,
      nextRevision: expectedRevision + 1,
      updatedAt: this.now(),
    })
    if (updated === null) {
      throw createTtsError({
        code: TtsErrorCode.CHANNEL_NOT_FOUND,
        message: `TTS channel "${channelId}" no longer exists`,
      })
    }
    if (!updated.enabled && this.activeChannelId === channelId) {
      this.activeChannelId = null
    }
    return updated
  }

  private async requireChannelRow(channelId: string): Promise<TtsChannelRecord> {
    const existing = await findTtsChannelRow(this.serviceCtx.db, channelId)
    if (existing === null) {
      throw createTtsError({
        code: TtsErrorCode.CHANNEL_NOT_FOUND,
        message: `TTS channel "${channelId}" does not exist`,
        details: { channelId },
      })
    }
    return existing
  }

  private async prepareUpdatedChannelPayload(
    existing: TtsChannelRecord,
    patch: z.infer<typeof TtsChannelUpdateInputSchema>,
  ): Promise<{
    readonly kind: TtsChannelKind
    readonly endpoint: string
    readonly config: Readonly<Record<string, unknown>>
  }> {
    const existingConfig = parseStoredConfigJson(existing.configJson)
    const nextKind = patch.kind ?? existing.kind
    const nextEndpoint = patch.endpoint ?? existing.endpoint
    const nextRawConfig = patch.config ?? existingConfig

    validateChannelSecretsForStorage(nextRawConfig, nextEndpoint)
    assertOriginChangeSafe({
      existingEndpoint: resolveChannelEndpoint(existing.kind, existing.endpoint),
      nextEndpoint: resolveChannelEndpoint(nextKind, nextEndpoint),
      existingConfig,
      nextConfig: nextRawConfig,
      isOriginChangeConfirmed: patch.isOriginChangeConfirmed,
    })

    const validatedConfig = parseDriverConfigForKind(nextKind, nextRawConfig)
    await this.validateChannelEndpointForStorage(nextKind, nextEndpoint)
    return { kind: nextKind, endpoint: nextEndpoint, config: validatedConfig }
  }

  /**
   * Delete a persisted TTS channel and deactivate it if it was the active channel.
   *
   * @param channelId - Channel identifier to delete.
   * @returns `true` if a row was deleted, or `false` if not found.
   */
  async deleteChannel(channelId: string): Promise<boolean> {
    const isDeleted = await deleteTtsChannelRow(this.serviceCtx.db, channelId)
    if (isDeleted && this.activeChannelId === channelId) {
      this.activeChannelId = null
    }
    return isDeleted
  }

  /**
   * Perform an end-to-end synthesis test against a configured channel without leaking secrets.
   *
   * @param channelId - Target channel identifier to test.
   * @param sampleText - Optional short phrase (defaults to built-in Chinese test phrase).
   * @returns Latency and sanitized pass/fail outcome.
   */
  async testChannel(channelId: string, sampleText?: string): Promise<TtsTestChannelResult> {
    const startedAt = this.now()
    const channel = await findTtsChannelRow(this.serviceCtx.db, channelId)
    if (channel === null) {
      return { ok: false, latencyMs: 0, error: `channel "${channelId}" not found` }
    }

    const controller = new AbortController()
    try {
      const parsedConfig = parseChannelDriverConfig(channel)
      const driver = this.drivers[channel.kind]
      const voice = driver.resolveVoice(parsedConfig)
      await driver.synthesize(
        {
          channel,
          parsedConfig,
          text: sampleText?.trim() || DEFAULT_TTS_SAMPLE_TEXT,
          voice,
          speed: DEFAULT_SPEECH_SPEED,
          format: channel.format,
          signal: controller.signal,
          timeoutMs: this.config.requestTimeoutMs,
        },
        this.buildDriverRuntimeContext(),
      )
      return { ok: true, latencyMs: Math.max(0, this.now() - startedAt) }
    } catch (error: unknown) {
      return {
        ok: false,
        latencyMs: Math.max(0, this.now() - startedAt),
        error: this.redactor.redactString(formatTtsErrorMessage(error)),
      }
    }
  }

  private attachInitialAudioSeam(): void {
    if (this.runtimeOptions.audioSink !== undefined) {
      this.rawAudioTarget = this.runtimeOptions.audioSink
      this.pipeline = this.createPlaybackPipeline(this.runtimeOptions.audioSink)
      return
    }
    const audio = this.serviceCtx.get(AUDIO_SERVICE_KEY, true)
    if (isAudioServiceSeam(audio)) {
      this.pipeline = this.createPlaybackPipeline(audio)
    }
  }

  private handleAudioServiceChanged(rawService: unknown): void {
    if (!this.isInitialized || this.runtimeOptions.audioSink !== undefined) return
    const nextSeam = isAudioServiceSeam(rawService) ? rawService : null
    if (nextSeam !== null && this.pipeline !== null && rawService === this.rawAudioTarget) {
      return
    }
    const previousPipeline = this.pipeline
    this.rawAudioTarget = nextSeam
    this.pipeline = nextSeam !== null ? this.createPlaybackPipeline(nextSeam) : null

    if (previousPipeline !== null) {
      void previousPipeline.dispose().catch((error: unknown) => {
        this.serviceCtx
          .logger(TTS_LOGGER_SCOPE)
          .warn(
            { error: this.redactor.redactString(formatTtsErrorMessage(error)) },
            'failed to dispose detached tts playback pipeline',
          )
      })
    }
  }

  private async resolveSynthesisPlan(
    requestedChannelId: string | undefined,
    requestedSpeed: number | undefined,
  ): Promise<{
    readonly channel: TtsChannelRecord
    readonly parsedConfig: Readonly<Record<string, unknown>>
    readonly speed: number
    readonly voice: string
  }> {
    const channel = await this.resolveTargetChannel(requestedChannelId)
    const parsedConfig = parseChannelDriverConfig(channel)
    const speed = validateSpeedValue(requestedSpeed)
    const voice = this.drivers[channel.kind].resolveVoice(parsedConfig)
    return { channel, parsedConfig, speed, voice }
  }

  private resolveSecretValue(key: string): string | undefined {
    if (this.runtimeOptions.resolveSecret !== undefined) {
      return this.runtimeOptions.resolveSecret(key)
    }
    const configService = this.serviceCtx.get(CONFIG_SERVICE_KEY, true) as ConfigService | undefined
    return configService?.getSecret(key)
  }

  private buildDriverRuntimeContext() {
    return {
      fetchFn: this.runtimeOptions.fetchFn,
      dnsLookup: this.runtimeOptions.dnsLookup,
      createWebSocket: this.runtimeOptions.createWebSocket,
      resolveSecret: (key: string) => this.resolveSecretValue(key),
      redactor: this.redactor,
      ssrfPolicy: this.ssrfPolicy,
      now: this.now,
    }
  }

  private createPlaybackPipeline(audioSeam: AudioServiceSeam): TtsPlaybackPipeline {
    return new TtsPlaybackPipeline({
      audio: audioSeam,
      cache: this.cache,
      drivers: this.drivers,
      runtimeContext: this.buildDriverRuntimeContext(),
      prefetchConcurrency: this.config.prefetchConcurrency,
      maxQueueItems: this.config.maxQueueItems,
      requestTimeoutMs: this.config.requestTimeoutMs,
      maxSegmentPlaybackMs:
        this.runtimeOptions.maxSegmentPlaybackMs ?? this.config.maxSegmentPlaybackMs,
      maxSynthesisRetries:
        this.runtimeOptions.maxSynthesisRetries ?? this.config.maxSynthesisRetries,
      synthesisRetryBaseMs: this.runtimeOptions.synthesisRetryBaseMs,
      synthesisRetryMaxMs: this.runtimeOptions.synthesisRetryMaxMs,
      onUtteranceStarted: (event) => {
        this.serviceCtx.emit(TTS_EVENT_UTTERANCE_STARTED, event)
      },
      onUtteranceEnded: (event) => {
        this.serviceCtx.emit(TTS_EVENT_UTTERANCE_ENDED, event)
      },
      onError: (error, context) => {
        this.serviceCtx
          .logger(TTS_LOGGER_SCOPE)
          .warn(
            { ...context, error: this.redactor.redactString(formatTtsErrorMessage(error)) },
            'tts synthesis or playback segment failed',
          )
      },
    })
  }

  private async resolveTargetChannel(requestedChannelId?: string): Promise<TtsChannelRecord> {
    const channelId = requestedChannelId ?? this.activeChannelId
    if (channelId === null || channelId.trim().length === 0) {
      throw createTtsError({
        code: TtsErrorCode.NO_ACTIVE_CHANNEL,
        message: 'No active TTS channel is configured',
      })
    }
    const channel = await this.requireChannelRow(channelId)
    if (!channel.enabled) {
      throw createTtsError({
        code: TtsErrorCode.CHANNEL_DISABLED,
        message: `TTS channel "${channelId}" is disabled`,
        details: { channelId },
      })
    }
    return channel
  }

  private async validateChannelEndpointForStorage(
    kind: TtsChannelKind,
    rawEndpoint: string,
  ): Promise<void> {
    const effectiveEndpoint = resolveChannelEndpoint(kind, rawEndpoint)
    if (kind === TtsChannelKind.EDGE_TTS) {
      if (effectiveEndpoint.length === 0) return
      await validateTtsEndpointUrl(effectiveEndpoint, {
        ...this.ssrfPolicy,
        allowedProtocols: WEBSOCKET_ALLOWED_PROTOCOLS,
      })
      return
    }
    if (kind === TtsChannelKind.HTTP_TEMPLATE && effectiveEndpoint.length === 0) {
      throw createTtsError({
        code: TtsErrorCode.INVALID_CHANNEL,
        message: 'http-template channels must declare a non-empty endpoint URL',
      })
    }
    const previewEndpoint = effectiveEndpoint.replaceAll(
      TEMPLATE_PLACEHOLDER_PATTERN,
      TEMPLATE_PREVIEW_PLACEHOLDER,
    )
    await validateTtsEndpointUrl(previewEndpoint, this.ssrfPolicy)
  }

  private assertInitialized(): void {
    if (!this.isInitialized) {
      throw createTtsError({
        code: TtsErrorCode.INVALID_CONFIG,
        message: 'TtsService has not been initialized yet',
      })
    }
  }

  private requirePlaybackPipeline(): TtsPlaybackPipeline {
    this.assertInitialized()
    if (this.pipeline === null) {
      throw createTtsError({
        code: TtsErrorCode.AUDIO_UNAVAILABLE,
        message:
          'Local TTS playback requires ctx.audio (@elysia-ai/plugin-audio) or a custom audioSink; use ctx.tts.synthesize() for headless audio generation',
      })
    }
    return this.pipeline
  }

  private registerOptionalIntegrations(): readonly Disposable[] {
    this.mountPermissionsSubPlugin()
    return [...this.registerOptionalCommand(), ...this.registerOptionalAgentTool()]
  }

  private mountPermissionsSubPlugin(): void {
    this.serviceCtx.plugin(
      definePlugin({
        name: TTS_PERMISSIONS_PLUGIN_NAME,
        inject: [PERMISSIONS_SERVICE_KEY] as const,
        apply(subCtx: Context): void {
          const permissions = subCtx.get(PERMISSIONS_SERVICE_KEY, true) as
            | PermissionService
            | undefined
          if (typeof permissions?.registerCapability !== 'function') return
          subCtx.effect(() => {
            const disposables = TTS_CAPABILITY_SPECS.map((spec) =>
              permissions.registerCapability(spec),
            )
            return () => {
              for (const dispose of disposables.splice(0).reverse()) {
                dispose()
              }
            }
          }, TTS_PERMISSIONS_EFFECT_LABEL)
        },
      }),
    )
  }

  private registerOptionalCommand(): readonly Disposable[] {
    const commands = this.serviceCtx.get(COMMANDS_SERVICE_KEY, true) as CommandService | undefined
    if (typeof commands?.register !== 'function') return []

    return [
      commands.register({
        name: TTS_COMMAND_NAME,
        aliases: [TTS_COMMAND_ALIAS_ZH],
        description: '使用当前激活的 TTS 通道朗读指定文本',
        args: SpeakCommandArgsSchema,
        defaultTier: ADMIN_DEFAULT_TIER,
        requiredCapabilities: [TTS_COMMAND_SPEAK_CAPABILITY],
        handler: async (invocation) => {
          if (invocation.signal.aborted) {
            const emptyResult = createEmptySpeakResult()
            return {
              utteranceId: emptyResult.utteranceId,
              queuedSentences: emptyResult.queuedSentences,
            }
          }
          // Do not bind queued background playback to the short-lived command invocation signal,
          // which CommandService aborts as soon as this handler returns; teardown is handled by
          // TtsPlaybackPipeline.dispose().
          const speakResult = await this.speak({
            text: invocation.args.text,
            interrupt: invocation.args.interrupt,
          })
          return {
            utteranceId: speakResult.utteranceId,
            queuedSentences: speakResult.queuedSentences,
          }
        },
      }),
    ]
  }

  private registerOptionalAgentTool(): readonly Disposable[] {
    const agent = this.serviceCtx.get(AGENT_SERVICE_KEY, true) as AgentServiceApi | undefined
    if (typeof agent?.registerTool !== 'function') return []

    const toolEntry: ToolEntry<z.infer<typeof SpeakRpcInputSchema>> = {
      name: TTS_AGENT_TOOL_NAME,
      description:
        'Speak short natural text through the active TTS channel on the voice audio bus.',
      inputSchema: SpeakRpcInputSchema,
      readOnly: false,
      destructive: false,
      concurrencySafe: false,
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [TTS_SPEAK_CAPABILITY],
      needsApproval: ToolApprovalPolicy.NEVER,
      execute: async (input, runCtx) => {
        const speakResult = await this.speak({
          text: input.text,
          channelId: input.channelId,
          emotion: input.emotion,
          speed: input.speed,
          interrupt: input.interrupt,
          priority: input.priority,
          signal: runCtx.signal,
        })
        return {
          ok: true,
          content: [
            {
              type: ContentBlockType.TEXT,
              text: `Queued ${String(speakResult.queuedSentences)} TTS sentence(s) (${speakResult.utteranceId}).`,
            },
          ],
          metadata: {
            utteranceId: speakResult.utteranceId,
            queuedSentences: speakResult.queuedSentences,
          },
        }
      },
    }
    return [agent.registerTool(toolEntry)]
  }

  private attachWebuiIfAvailable(): void {
    const webui = this.serviceCtx.get(WEBUI_SERVICE_KEY, true)
    if (isWebuiTtsSeam(webui)) {
      this.bindToWebui(webui)
    }
  }

  private handleWebuiServiceChanged(rawService: unknown): void {
    if (!this.isInitialized) return
    if (isWebuiTtsSeam(rawService)) {
      this.bindToWebui(rawService)
      return
    }
    this.detachWebui()
  }

  private bindToWebui(webui: WebuiTtsSeam): void {
    this.detachWebui()
    const disposables: Disposable[] = []
    if (typeof webui.registerRpc === 'function') {
      const registerRpc = webui.registerRpc.bind(webui)
      disposables.push(
        ...this.registerWebuiReadRpcs(registerRpc),
        ...this.registerWebuiChannelCrudRpcs(registerRpc),
        ...this.registerWebuiChannelControlRpcs(registerRpc),
        ...this.registerWebuiPlaybackRpcs(registerRpc),
      )
    }
    if (typeof webui.registerExplorerTable === 'function') {
      disposables.push(
        webui.registerExplorerTable({
          table: TTS_CHANNELS_TABLE,
          defaultSortColumn: WEBUI_EXPLORER_SORT_COLUMN,
          defaultSortDirection: WEBUI_EXPLORER_SORT_DIRECTION,
        }),
      )
    }
    this.detachFromWebui = () => {
      for (const dispose of disposables.splice(0).reverse()) {
        dispose()
      }
    }
  }

  private detachWebui(): void {
    const detach = this.detachFromWebui
    this.detachFromWebui = null
    detach?.()
  }

  private registerWebuiReadRpcs(
    registerRpc: NonNullable<WebuiTtsSeam['registerRpc']>,
  ): readonly Disposable[] {
    return [
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'listChannels',
        summary: 'List configured TTS channels (secrets stored as references only)',
        access: WEBUI_ACCESS_OBSERVER,
        requiresServices: [TTS_SERVICE_KEY],
        input: EmptyRpcInputSchema,
        output: ChannelListOutputSchema,
        handler: async () => ({ items: [...(await this.listChannels())] }),
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'getActiveChannel',
        summary: 'Read currently active TTS channel ID',
        access: WEBUI_ACCESS_OBSERVER,
        requiresServices: [TTS_SERVICE_KEY],
        input: EmptyRpcInputSchema,
        output: ActiveChannelOutputSchema,
        handler: () => ({ channelId: this.getActiveChannelId() }),
      }),
    ]
  }

  private registerWebuiChannelCrudRpcs(
    registerRpc: NonNullable<WebuiTtsSeam['registerRpc']>,
  ): readonly Disposable[] {
    return [
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'createChannel',
        summary: 'Create a TTS synthesis channel (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: TtsChannelCreateInputSchema,
        output: ChannelRecordOutputSchema,
        handler: async (input) => this.createChannel(input),
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'updateChannel',
        summary: 'Update a TTS synthesis channel with origin-change guard (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: UpdateChannelRpcInputSchema,
        output: ChannelRecordOutputSchema,
        handler: async (input) => {
          const { id, ...patch } = input
          return this.updateChannel(id, patch)
        },
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'deleteChannel',
        summary: 'Delete a TTS synthesis channel (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: DeleteChannelRpcInputSchema,
        output: RpcDeleteOutputSchema,
        handler: async (input) => ({
          isDeleted: await this.deleteChannel(input.id),
        }),
      }),
    ]
  }

  private registerWebuiChannelControlRpcs(
    registerRpc: NonNullable<WebuiTtsSeam['registerRpc']>,
  ): readonly Disposable[] {
    return [
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'setActiveChannel',
        summary: 'Activate a TTS channel or pass null to mute global TTS (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: SetActiveChannelRpcInputSchema,
        output: RpcOkOutputSchema,
        handler: async (input) => {
          await this.setActiveChannel(input.channelId)
          return { ok: true }
        },
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'testChannel',
        summary: 'Test synthesis against a TTS channel without leaking secrets (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: TestChannelRpcInputSchema,
        output: TestChannelOutputSchema,
        handler: async (input) => this.testChannel(input.channelId, input.sampleText),
      }),
    ]
  }

  private registerWebuiPlaybackRpcs(
    registerRpc: NonNullable<WebuiTtsSeam['registerRpc']>,
  ): readonly Disposable[] {
    return [
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'speak',
        summary: 'Enqueue spoken TTS utterance on voice bus (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: SpeakRpcInputSchema,
        output: SpeakRpcOutputSchema,
        handler: async (input) => this.speak(input),
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'stopCurrent',
        summary: 'Interrupt currently playing TTS utterance (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: EmptyRpcInputSchema,
        output: RpcOkOutputSchema,
        handler: async () => {
          await this.stopCurrent()
          return { ok: true }
        },
      }),
      registerRpc({
        namespace: WEBUI_RPC_NAMESPACE,
        method: 'clearQueue',
        summary: 'Abort all in-flight TTS synthesis and clear queue (owner only)',
        access: WEBUI_ACCESS_OWNER,
        requiresServices: [TTS_SERVICE_KEY],
        input: EmptyRpcInputSchema,
        output: RpcOkOutputSchema,
        handler: async () => {
          await this.clearQueue()
          return { ok: true }
        },
      }),
    ]
  }

  private moderateSpokenText(rawText: string): string | null {
    if (rawText.length === 0) return rawText
    const runtimeModerator = this.serviceCtx.get(RUNTIME_SERVICE_KEY, true) as
      | {
          readonly moderateOutboundText?: (
            text: string,
          ) =>
            | { readonly isBlocked: true; readonly reason: string }
            | { readonly isBlocked: false; readonly text: string }
        }
      | undefined
    if (typeof runtimeModerator?.moderateOutboundText === 'function') {
      const moderationResult = runtimeModerator.moderateOutboundText(rawText)
      return moderationResult.isBlocked ? null : moderationResult.text
    }
    return this.redactor.redactString(rawText)
  }
}

/**
 * Create a declarative Cordis {@link PluginDefinition} mounting {@link TtsService}
 * with custom runtime options (workspace root, transport overrides, or secret hooks).
 *
 * @param runtimeOptions - Optional workspace path and injectable test/runtime hooks.
 * @returns Strongly typed {@link PluginDefinition} for `@elysia-ai/plugin-tts`.
 */
export function createTtsPlugin(
  runtimeOptions?: TtsServiceRuntimeOptions,
): PluginDefinition<TtsPluginConfig> {
  return definePlugin({
    name: TTS_SERVICE_KEY,
    inject: TtsService.inject,
    Config: TtsPluginConfig,
    async apply(ctx: Context, config: TtsPluginConfig): Promise<void> {
      class ConfiguredTtsService extends TtsService {
        constructor(serviceCtx: Context, serviceConfig: TtsPluginConfig) {
          super(serviceCtx, serviceConfig, runtimeOptions)
        }
      }
      await ctx.plugin(ConfiguredTtsService, config)
    },
  })
}
