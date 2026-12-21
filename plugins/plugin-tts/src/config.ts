/**
 * Synchronous Zod v4 configuration schemas, canonical TTS domain contracts,
 * driver configuration schemas, and structured error helpers for `@elysia-ai/plugin-tts`.
 */

import { ElysiaError, ErrorDomain } from '@elysia-ai/kernel'
import { z } from 'zod'

/** Canonical workspace package identifier for `@elysia-ai/plugin-tts`. */
export const TTS_PACKAGE_NAME = '@elysia-ai/plugin-tts' as const

/** Authoritative Cordis service key exposed on `ctx.tts`. */
export const TTS_SERVICE_KEY = 'tts' as const

/** Plugin short name used to form `plugin:tts` migration scope and `tts__*` table prefix. */
export const TTS_PLUGIN_SHORT_NAME = 'tts' as const

/** Exact Cordis event name emitted when an utterance starts synthesis/playback. */
export const TTS_EVENT_UTTERANCE_STARTED = 'tts/utterance-started' as const

/** Exact Cordis event name emitted when an utterance completes, is interrupted, or errors. */
export const TTS_EVENT_UTTERANCE_ENDED = 'tts/utterance-ended' as const

/** Default relative directory where SHA-256 cached TTS audio files are stored. */
export const DEFAULT_TTS_CACHE_DIR = 'data/cache/tts'

/** Minimum configurable disk cache budget in MiB. */
export const MIN_CACHE_MB = 10

/** Maximum configurable disk cache budget in MiB. */
export const MAX_CACHE_MB = 4_096

/** Default disk cache budget in MiB (`512 MiB`). */
export const DEFAULT_MAX_CACHE_MB = 512

/** Minimum configurable cached file count ceiling. */
export const MIN_CACHE_ENTRIES = 1

/** Maximum configurable cached file count ceiling. */
export const MAX_CACHE_ENTRIES = 50_000

/** Default cached file count ceiling (`2000` files). */
export const DEFAULT_MAX_CACHE_ENTRIES = 2_000

/** Minimum parallel sentence prefetch concurrency (`1`). */
export const MIN_PREFETCH_CONCURRENCY = 1

/** Maximum parallel sentence prefetch concurrency (`4`). */
export const MAX_PREFETCH_CONCURRENCY = 4

/** Default parallel sentence prefetch concurrency (`2`). */
export const DEFAULT_PREFETCH_CONCURRENCY = 2

/** Minimum sanitized input text length ceiling (`50` characters). */
export const MIN_TEXT_LENGTH = 50

/** Maximum sanitized input text length ceiling (`2000` characters). */
export const MAX_TEXT_LENGTH = 2_000

/** Default sanitized input text length ceiling (`400` characters). */
export const DEFAULT_MAX_TEXT_LENGTH = 400

/** Minimum queued utterance limit (`1`). */
export const MIN_QUEUE_ITEMS = 1

/** Maximum queued utterance limit (`100`). */
export const MAX_QUEUE_ITEMS = 100

/** Default queued utterance limit (`20`). */
export const DEFAULT_MAX_QUEUE_ITEMS = 20

/** Minimum per-request upstream TTS timeout in milliseconds (`1000ms`). */
export const MIN_REQUEST_TIMEOUT_MS = 1_000

/** Maximum per-request upstream TTS timeout in milliseconds (`60000ms`). */
export const MAX_REQUEST_TIMEOUT_MS = 60_000

/** Default per-request upstream TTS timeout in milliseconds (`15000ms`). */
export const DEFAULT_REQUEST_TIMEOUT_MS = 15_000

/** Minimum configurable segment playback watchdog timeout in milliseconds (`5000ms`). */
export const MIN_SEGMENT_PLAYBACK_MS = 5_000

/** Maximum configurable segment playback watchdog timeout in milliseconds (`300000ms`). */
export const MAX_SEGMENT_PLAYBACK_MS = 300_000

/** Default minimum segment playback watchdog floor in milliseconds (`30000ms`). */
export const DEFAULT_MIN_SEGMENT_PLAYBACK_MS = 30_000

/** Minimum configurable per-sentence synthesis retry count (`0`). */
export const MIN_SYNTHESIS_MAX_RETRIES = 0

/** Maximum configurable per-sentence synthesis retry count (`5`). */
export const MAX_SYNTHESIS_MAX_RETRIES = 5

/** Default per-sentence retry count for retryable synthesis errors (`2`). */
export const DEFAULT_SYNTHESIS_MAX_RETRIES = 2

/** Minimum speech playback rate multiplier (`0.25x`). */
export const MIN_SPEECH_SPEED = 0.25

/** Maximum speech playback rate multiplier (`4.0x`). */
export const MAX_SPEECH_SPEED = 4

/** Default speech playback rate multiplier (`1.0x`). */
export const DEFAULT_SPEECH_SPEED = 1

/** Default sample phrase synthesized by `testChannel` when omitted. */
export const DEFAULT_TTS_SAMPLE_TEXT = '你好，这是语音合成通道测试。'

/** Default OpenAI-compatible speech synthesis model identifier. */
export const DEFAULT_OPENAI_SPEECH_MODEL = 'gpt-4o-mini-tts'

/** Default OpenAI-compatible voice name. */
export const DEFAULT_OPENAI_SPEECH_VOICE = 'alloy'

/** Default OpenAI-compatible `/v1/audio/speech` endpoint URL. */
export const DEFAULT_OPENAI_SPEECH_ENDPOINT = 'https://api.openai.com/v1/audio/speech'

/** Default local GPT-SoVITS v2/v3 `/tts` endpoint URL. */
export const DEFAULT_GPT_SOVITS_ENDPOINT = 'http://127.0.0.1:9880/tts'

/** Default GPT-SoVITS text/prompt language code. */
export const DEFAULT_GPT_SOVITS_LANG = 'zh'

/** Default Microsoft Edge neural voice identifier. */
export const DEFAULT_EDGE_TTS_VOICE = 'zh-CN-XiaoxiaoNeural'

const DEFAULT_VOICE_NAME = 'default'
const MAX_CHANNEL_ID_LENGTH = 64
const MAX_CHANNEL_NAME_LENGTH = 120
const MAX_ENDPOINT_LENGTH = 2_048
const CHANNEL_ID_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/
const CHANNEL_ID_ERROR_MESSAGE =
  '通道标识须以字母或数字开头，且只能包含字母、数字、点、下划线或短横线'

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_CONFLICT = 409
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const HTTP_STATUS_GATEWAY_TIMEOUT = 504

/**
 * Supported TTS backend driver kinds (`as const`).
 */
export const TtsChannelKind = {
  OPENAI_SPEECH: 'openai-speech',
  GPT_SOVITS: 'gpt-sovits',
  HTTP_TEMPLATE: 'http-template',
  EDGE_TTS: 'edge-tts',
} as const

/** Union of canonical {@link TtsChannelKind} literals. */
export type TtsChannelKind = (typeof TtsChannelKind)[keyof typeof TtsChannelKind]

/**
 * Supported synthesized audio output formats stored in `tts__channels.format` (`as const`).
 */
export const TtsAudioFormat = {
  MP3: 'mp3',
  WAV: 'wav',
  OGG: 'ogg',
} as const

/** Union of supported {@link TtsAudioFormat} literals. */
export type TtsAudioFormat = (typeof TtsAudioFormat)[keyof typeof TtsAudioFormat]

/**
 * Terminal lifecycle reasons emitted on `tts/utterance-ended` (`as const`).
 */
export const TtsUtteranceEndReason = {
  COMPLETED: 'completed',
  INTERRUPTED: 'interrupted',
  ERROR: 'error',
} as const

/** Union of supported {@link TtsUtteranceEndReason} literals. */
export type TtsUtteranceEndReason =
  (typeof TtsUtteranceEndReason)[keyof typeof TtsUtteranceEndReason]

/**
 * Machine-readable error codes emitted by `@elysia-ai/plugin-tts` (`as const`).
 */
export const TtsErrorCode = {
  INVALID_CONFIG: 'TTS_INVALID_CONFIG',
  INVALID_CHANNEL: 'TTS_INVALID_CHANNEL',
  CHANNEL_ALREADY_EXISTS: 'TTS_CHANNEL_ALREADY_EXISTS',
  CHANNEL_CONFLICT: 'TTS_CHANNEL_CONFLICT',
  CHANNEL_NOT_FOUND: 'TTS_CHANNEL_NOT_FOUND',
  CHANNEL_DISABLED: 'TTS_CHANNEL_DISABLED',
  NO_ACTIVE_CHANNEL: 'TTS_NO_ACTIVE_CHANNEL',
  INVALID_ARGUMENT: 'TTS_INVALID_ARGUMENT',
  QUEUE_FULL: 'TTS_QUEUE_FULL',
  SECURITY_FORBIDDEN: 'TTS_SECURITY_FORBIDDEN',
  SSRF_BLOCKED: 'TTS_SSRF_BLOCKED',
  CREDENTIAL_LEAK_BLOCKED: 'TTS_CREDENTIAL_LEAK_BLOCKED',
  PLAINTEXT_SECRET_FORBIDDEN: 'TTS_PLAINTEXT_SECRET_FORBIDDEN',
  SECRET_MISSING: 'TTS_SECRET_MISSING',
  DRIVER_HTTP_ERROR: 'TTS_DRIVER_HTTP_ERROR',
  DRIVER_NETWORK_ERROR: 'TTS_DRIVER_NETWORK_ERROR',
  DRIVER_PROTOCOL_ERROR: 'TTS_DRIVER_PROTOCOL_ERROR',
  DRIVER_TIMEOUT: 'TTS_DRIVER_TIMEOUT',
  SYNTHESIS_ABORTED: 'TTS_SYNTHESIS_ABORTED',
  CACHE_IO_ERROR: 'TTS_CACHE_IO_ERROR',
  CACHE_PATH_FORBIDDEN: 'TTS_CACHE_PATH_FORBIDDEN',
  AUDIO_UNAVAILABLE: 'TTS_AUDIO_UNAVAILABLE',
  AUDIO_PLAYBACK_FAILED: 'TTS_AUDIO_PLAYBACK_FAILED',
} as const

/** Union of canonical {@link TtsErrorCode} string values. */
export type TtsErrorCode = (typeof TtsErrorCode)[keyof typeof TtsErrorCode]

/**
 * Supported HTTP methods for declarative `http-template` channels (`as const`).
 */
export const HttpTemplateMethod = {
  GET: 'GET',
  POST: 'POST',
  PUT: 'PUT',
} as const

/** Union of supported {@link HttpTemplateMethod} values. */
export type HttpTemplateMethod = (typeof HttpTemplateMethod)[keyof typeof HttpTemplateMethod]

/**
 * Body serialization formats for declarative `http-template` channels (`as const`).
 */
export const HttpTemplateBodyType = {
  JSON: 'json',
  FORM: 'form',
  TEXT: 'text',
  NONE: 'none',
} as const

/** Union of supported {@link HttpTemplateBodyType} values. */
export type HttpTemplateBodyType = (typeof HttpTemplateBodyType)[keyof typeof HttpTemplateBodyType]

/**
 * Response audio extraction modes for declarative `http-template` channels (`as const`).
 */
export const HttpTemplateResponseMode = {
  BINARY: 'binary',
  JSON_BASE64: 'json-base64',
  JSON_URL: 'json-url',
} as const

/** Union of supported {@link HttpTemplateResponseMode} values. */
export type HttpTemplateResponseMode =
  (typeof HttpTemplateResponseMode)[keyof typeof HttpTemplateResponseMode]

/**
 * Synchronous Zod v4 configuration schema for `@elysia-ai/plugin-tts`.
 */
export const TtsPluginConfig = z
  .object({
    /** Default active channel identifier (`null` disables global TTS playback). */
    activeChannelId: z.string().nullable().default(null).meta({
      title: '默认激活语音通道 ID',
      description: '留空表示关闭全局主动语音播报',
      placeholder: 'openai-default',
      group: 'general',
    }),
    /** Directory path (relative to workspace root or absolute) for SHA-256 disk LRU cache. */
    cacheDir: z.string().min(1).default(DEFAULT_TTS_CACHE_DIR).meta({
      title: '语音缓存目录',
      group: 'cache',
    }),
    /** Maximum disk cache capacity in MiB (`10..4096`, default `512`). */
    maxCacheMb: z
      .number()
      .int()
      .min(MIN_CACHE_MB)
      .max(MAX_CACHE_MB)
      .default(DEFAULT_MAX_CACHE_MB)
      .meta({
        title: '最大磁盘缓存容量',
        description: '超出容量后自动清理最早缓存的语音文件',
        unit: 'MiB',
        group: 'cache',
      }),
    /** Maximum cached audio files retained before LRU eviction (`1..50000`, default `2000`). */
    maxCacheEntries: z
      .number()
      .int()
      .min(MIN_CACHE_ENTRIES)
      .max(MAX_CACHE_ENTRIES)
      .default(DEFAULT_MAX_CACHE_ENTRIES)
      .meta({
        title: '最大缓存文件数量',
        group: 'cache',
        advanced: true,
      }),
    /** Parallel sentence pre-synthesis pool concurrency (`1..4`, default `2`). */
    prefetchConcurrency: z
      .number()
      .int()
      .min(MIN_PREFETCH_CONCURRENCY)
      .max(MAX_PREFETCH_CONCURRENCY)
      .default(DEFAULT_PREFETCH_CONCURRENCY)
      .meta({
        title: '句级预合成并发数',
        description: '长文本拆句后同时请求合成的最大并发数',
        group: 'general',
      }),
    /** Maximum sanitized characters spoken per `speak()` call (`50..2000`, default `400`). */
    maxTextLength: z
      .number()
      .int()
      .min(MIN_TEXT_LENGTH)
      .max(MAX_TEXT_LENGTH)
      .default(DEFAULT_MAX_TEXT_LENGTH)
      .meta({
        title: '单次播报最大字数',
        group: 'general',
      }),
    /** Maximum queued utterances awaiting playback (`1..100`, default `20`). */
    maxQueueItems: z
      .number()
      .int()
      .min(MIN_QUEUE_ITEMS)
      .max(MAX_QUEUE_ITEMS)
      .default(DEFAULT_MAX_QUEUE_ITEMS)
      .meta({
        title: '播报队列上限',
        group: 'general',
      }),
    /** Per-sentence upstream HTTP/WS request timeout in milliseconds (`1000..60000`, default `15000`). */
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .max(MAX_REQUEST_TIMEOUT_MS)
      .default(DEFAULT_REQUEST_TIMEOUT_MS)
      .meta({
        title: '单句合成请求超时',
        unit: 'ms',
        group: 'network',
      }),
    /** Optional explicit per-segment playback watchdog ceiling in milliseconds (`5000..300000`). */
    maxSegmentPlaybackMs: z
      .number()
      .int()
      .min(MIN_SEGMENT_PLAYBACK_MS)
      .max(MAX_SEGMENT_PLAYBACK_MS)
      .optional()
      .meta({
        title: '单段播报最长时间',
        description: '避免异常音频长时间占用播放队列',
        unit: 'ms',
        group: 'network',
        advanced: true,
      }),
    /** Maximum retries per sentence on retryable synthesis errors (`0..5`, default `2`). */
    maxSynthesisRetries: z
      .number()
      .int()
      .min(MIN_SYNTHESIS_MAX_RETRIES)
      .max(MAX_SYNTHESIS_MAX_RETRIES)
      .default(DEFAULT_SYNTHESIS_MAX_RETRIES)
      .meta({
        title: '失败自动重试次数',
        group: 'network',
      }),
    /** Whether loopback targets (`127.0.0.1` / `localhost` / `::1`) are permitted (default `true`). */
    isLoopbackAllowed: z.boolean().default(true).meta({
      title: '允许访问本机回环端点',
      description: '开启后可连接 127.0.0.1 / localhost，例如本地部署的 GPT-SoVITS',
      group: 'network',
    }),
    /** Whether RFC1918/ULA private LAN targets are permitted (default `false`; metadata always blocked). */
    isPrivateNetworkAllowed: z.boolean().default(false).meta({
      title: '允许访问局域网私网端点',
      description: '仅当语音服务部署在可信局域网内时开启',
      group: 'network',
      advanced: true,
    }),
    /** Whether plaintext `http://` is permitted on public hosts (default `false`; HTTPS required). */
    isInsecureHttpAllowed: z.boolean().default(false).meta({
      title: '允许公网明文 HTTP',
      description: '默认要求公网服务使用 HTTPS，非必要不建议开启',
      group: 'network',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: '多通道语音合成 (TTS) 配置',
    uiGroups: [
      { id: 'general', title: '常规与队列' },
      { id: 'cache', title: '语音缓存' },
      {
        id: 'network',
        title: '网络与访问限制',
        collapsed: true,
      },
    ],
  })

/** Resolved validated configuration type for `@elysia-ai/plugin-tts`. */
export type TtsPluginConfig = z.infer<typeof TtsPluginConfig>

/** Raw configuration input accepted by {@link TtsPluginConfig}. */
export type TtsPluginConfigInput = z.input<typeof TtsPluginConfig>

/**
 * Zod v4 schema for `openai-speech` channel `config_json`.
 */
export const OpenAiSpeechChannelConfigSchema = z.object({
  model: z.string().min(1).default(DEFAULT_OPENAI_SPEECH_MODEL).meta({ title: '语音模型' }),
  voice: z.string().min(1).default(DEFAULT_OPENAI_SPEECH_VOICE).meta({ title: '音色名称' }),
  apiKey: z.string().optional().meta({
    title: 'API 密钥',
    secret: true,
    secretKeyHint: 'tts_openai_api_key',
  }),
  speed: z
    .number()
    .min(MIN_SPEECH_SPEED)
    .max(MAX_SPEECH_SPEED)
    .default(DEFAULT_SPEECH_SPEED)
    .meta({ title: '语速倍率' }),
  instructions: z.string().optional().meta({ title: '合成风格指令' }),
  headers: z.record(z.string(), z.string()).default({}).meta({ title: '自定义请求头' }),
})

/** Validated configuration object for `openai-speech` channels. */
export type OpenAiSpeechChannelConfig = z.infer<typeof OpenAiSpeechChannelConfigSchema>

/**
 * Zod v4 schema for an emotion-specific reference audio preset in `gpt-sovits`.
 */
export const GptSovitsEmotionPresetSchema = z.object({
  refAudioPath: z.string().min(1).meta({ title: '参考音频路径' }),
  promptText: z.string().default('').meta({ title: '参考音频文本' }),
  promptLang: z.string().min(1).optional().meta({ title: '参考音频语言' }),
})

/** Validated emotion preset entry for `gpt-sovits`. */
export type GptSovitsEmotionPreset = z.infer<typeof GptSovitsEmotionPresetSchema>

/**
 * Zod v4 schema for `gpt-sovits` channel `config_json`.
 */
export const GptSovitsChannelConfigSchema = z.object({
  voice: z.string().min(1).default(DEFAULT_VOICE_NAME).meta({ title: '音色名称' }),
  textLang: z.string().min(1).default(DEFAULT_GPT_SOVITS_LANG).meta({ title: '目标文本语言' }),
  refAudioPath: z.string().default('').meta({ title: '参考音频路径' }),
  promptText: z.string().default('').meta({ title: '参考音频文本' }),
  promptLang: z.string().min(1).default(DEFAULT_GPT_SOVITS_LANG).meta({ title: '参考音频语言' }),
  speedFactor: z
    .number()
    .min(MIN_SPEECH_SPEED)
    .max(MAX_SPEECH_SPEED)
    .default(DEFAULT_SPEECH_SPEED)
    .meta({ title: '语速倍率' }),
  emotionPresets: z
    .record(z.string(), GptSovitsEmotionPresetSchema)
    .default({})
    .meta({ title: '情绪参考预设' }),
  apiKey: z.string().optional().meta({
    title: 'API 密钥',
    secret: true,
    secretKeyHint: 'tts_gptsovits_api_key',
  }),
  headers: z.record(z.string(), z.string()).default({}).meta({ title: '自定义请求头' }),
  extraParams: z.record(z.string(), z.unknown()).default({}).meta({ title: '附加请求参数' }),
})

/** Validated configuration object for `gpt-sovits` channels. */
export type GptSovitsChannelConfig = z.infer<typeof GptSovitsChannelConfigSchema>

/**
 * Zod v4 schema for `http-template` channel `config_json`.
 */
export const HttpTemplateChannelConfigSchema = z.object({
  method: z
    .enum([HttpTemplateMethod.GET, HttpTemplateMethod.POST, HttpTemplateMethod.PUT])
    .default(HttpTemplateMethod.POST)
    .meta({ title: '请求方法' }),
  voice: z.string().min(1).default(DEFAULT_VOICE_NAME).meta({ title: '音色名称' }),
  headers: z.record(z.string(), z.string()).default({}).meta({ title: '自定义请求头' }),
  bodyType: z
    .enum([
      HttpTemplateBodyType.JSON,
      HttpTemplateBodyType.FORM,
      HttpTemplateBodyType.TEXT,
      HttpTemplateBodyType.NONE,
    ])
    .default(HttpTemplateBodyType.JSON)
    .meta({ title: '请求体格式' }),
  bodyTemplate: z
    .union([z.string(), z.record(z.string(), z.unknown())])
    .optional()
    .meta({ title: '请求体模板' }),
  responseMode: z
    .enum([
      HttpTemplateResponseMode.BINARY,
      HttpTemplateResponseMode.JSON_BASE64,
      HttpTemplateResponseMode.JSON_URL,
    ])
    .default(HttpTemplateResponseMode.BINARY)
    .meta({ title: '响应解析模式' }),
  responseAudioPath: z.string().min(1).optional().meta({ title: '响应音频字段路径' }),
  speed: z
    .number()
    .min(MIN_SPEECH_SPEED)
    .max(MAX_SPEECH_SPEED)
    .default(DEFAULT_SPEECH_SPEED)
    .meta({ title: '语速倍率' }),
})

/** Validated configuration object for `http-template` channels. */
export type HttpTemplateChannelConfig = z.infer<typeof HttpTemplateChannelConfigSchema>

/**
 * Zod v4 schema for `edge-tts` channel `config_json`.
 */
export const EdgeTtsChannelConfigSchema = z.object({
  voice: z.string().min(1).default(DEFAULT_EDGE_TTS_VOICE).meta({ title: '音色名称' }),
  rate: z.string().optional().meta({ title: '语速调整' }),
  pitch: z.string().optional().meta({ title: '音调调整' }),
  volume: z.string().optional().meta({ title: '音量调整' }),
  outputFormat: z.string().min(1).optional().meta({ title: '输出音频格式' }),
  /** Whether to attach `Sec-MS-GEC` & `Sec-MS-GEC-Version` query params (defaults to `true` on Microsoft Edge endpoints). */
  shouldAttachSecMsGec: z.boolean().optional().meta({ title: '附加安全校验参数 (Sec-MS-GEC)' }),
})

/** Validated configuration object for `edge-tts` channels. */
export type EdgeTtsChannelConfig = z.infer<typeof EdgeTtsChannelConfigSchema>

/**
 * Zod v4 schema validating channel identifiers (`id`), names, kinds, endpoints, and formats.
 */
export const TtsChannelKindSchema = z.enum([
  TtsChannelKind.OPENAI_SPEECH,
  TtsChannelKind.GPT_SOVITS,
  TtsChannelKind.HTTP_TEMPLATE,
  TtsChannelKind.EDGE_TTS,
])

/**
 * Zod v4 schema validating supported audio output formats.
 */
export const TtsAudioFormatSchema = z.enum([
  TtsAudioFormat.MP3,
  TtsAudioFormat.WAV,
  TtsAudioFormat.OGG,
])

/**
 * Zod v4 schema validating inputs to channel creation.
 */
export const TtsChannelCreateInputSchema = z
  .object({
    id: z
      .string()
      .trim()
      .min(1)
      .max(MAX_CHANNEL_ID_LENGTH)
      .regex(CHANNEL_ID_PATTERN, CHANNEL_ID_ERROR_MESSAGE),
    name: z.string().trim().min(1).max(MAX_CHANNEL_NAME_LENGTH),
    kind: TtsChannelKindSchema,
    endpoint: z.string().trim().max(MAX_ENDPOINT_LENGTH).default(''),
    format: TtsAudioFormatSchema.default(TtsAudioFormat.WAV),
    enabled: z.boolean().default(true),
    config: z.record(z.string(), z.unknown()).default({}),
  })
  .strict()

/** Input payload accepted by {@link TtsServiceApi.createChannel}. */
export type TtsChannelCreateInput = z.input<typeof TtsChannelCreateInputSchema>

/**
 * Zod v4 schema validating inputs to channel updates.
 */
export const TtsChannelUpdateInputSchema = z
  .object({
    name: z.string().trim().min(1).max(MAX_CHANNEL_NAME_LENGTH).optional(),
    kind: TtsChannelKindSchema.optional(),
    endpoint: z.string().trim().max(MAX_ENDPOINT_LENGTH).optional(),
    format: TtsAudioFormatSchema.optional(),
    enabled: z.boolean().optional(),
    config: z.record(z.string(), z.unknown()).optional(),
    expectedRevision: z.number().int().min(1).optional(),
    isOriginChangeConfirmed: z.boolean().optional(),
  })
  .strict()

/** Input payload accepted by {@link TtsServiceApi.updateChannel}. */
export type TtsChannelUpdateInput = z.input<typeof TtsChannelUpdateInputSchema>

/**
 * Options accepted by {@link TtsServiceApi.speak}.
 */
export interface TtsSpeakOptions {
  /** Raw input text to sanitize, sentence-split, synthesize, and speak. */
  readonly text: string
  /** Optional channel override (defaults to active configured channel). */
  readonly channelId?: string
  /** Optional emotion preset or instruction hint forwarded to the channel driver. */
  readonly emotion?: string
  /** Optional speech rate multiplier in `[0.25, 4.0]`. */
  readonly speed?: number
  /** When `true`, immediately aborts in-flight synthesis, clears queued audio, and interrupts playback. */
  readonly interrupt?: boolean
  /** Optional queue priority (higher values play earlier among queued utterances). */
  readonly priority?: number
  /** Optional external abort signal canceling this utterance if triggered. */
  readonly signal?: AbortSignal
}

/**
 * Options accepted by {@link TtsServiceApi.synthesize} for headless audio generation
 * without requiring a local `ctx.audio` playback bus.
 */
export interface TtsSynthesizeOptions {
  /** Raw input text to moderate, sanitize, and synthesize into a single audio payload. */
  readonly text: string
  /** Optional channel override (defaults to active configured channel). */
  readonly channelId?: string
  /** Optional emotion preset or instruction hint forwarded to the channel driver. */
  readonly emotion?: string
  /** Optional speech rate multiplier in `[0.25, 4.0]`. */
  readonly speed?: number
  /** Optional external abort signal canceling upstream synthesis if triggered. */
  readonly signal?: AbortSignal
}

/**
 * Synthesized audio artifact returned by {@link TtsServiceApi.synthesize}.
 */
export interface TtsSynthesizeResult {
  /** Raw synthesized audio bytes ready for IM voice messages or custom sinks. */
  readonly audioBuffer: Buffer
  /** Canonical path to the cached audio file inside the TTS disk LRU cache. */
  readonly filePath: string
  /** Audio container format (`mp3`, `wav`, or `ogg`). */
  readonly format: TtsAudioFormat
  /** Channel identifier that produced this synthesis result. */
  readonly channelId: string
  /** Moderated and sanitized text actually synthesized. */
  readonly text: string
  /** Whether the audio payload was served directly from the SHA-256 disk LRU cache. */
  readonly cacheHit: boolean
}

/**
 * Result returned by {@link TtsServiceApi.speak}.
 */
export interface TtsSpeakResult {
  /** Stable identifier assigned to the queued utterance (`""` when nothing was queued). */
  readonly utteranceId: string
  /** Number of sanitized non-empty sentences enqueued for synthesis and playback. */
  readonly queuedSentences: number
}

/**
 * Persisted TTS channel descriptor stored in `tts__channels`.
 */
export interface TtsChannelRecord {
  readonly id: string
  readonly name: string
  readonly kind: TtsChannelKind
  readonly endpoint: string
  readonly format: TtsAudioFormat
  readonly enabled: boolean
  readonly configJson: string
  readonly revision: number
  readonly createdAt: number
  readonly updatedAt: number
}

/**
 * Diagnostic result returned by {@link TtsServiceApi.testChannel}.
 */
export interface TtsTestChannelResult {
  readonly ok: boolean
  readonly latencyMs: number
  readonly error?: string
}

/**
 * Payload emitted on `tts/utterance-started`.
 */
export interface TtsUtteranceStartedEvent {
  readonly utteranceId: string
  readonly text: string
  readonly channelId: string
}

/**
 * Payload emitted on `tts/utterance-ended`.
 */
export interface TtsUtteranceEndedEvent {
  readonly utteranceId: string
  readonly reason: TtsUtteranceEndReason
}

/**
 * Public service contract exposed on `ctx.tts` by `@elysia-ai/plugin-tts`.
 */
export interface TtsServiceApi {
  /**
   * Moderate, sanitize, and synthesize text directly into a cached audio file and Buffer
   * without requiring a local `ctx.audio` playback bus.
   */
  synthesize(options: TtsSynthesizeOptions): Promise<TtsSynthesizeResult>
  /** Return whether local `voice` bus playback (`ctx.audio` or custom `audioSink`) is active. */
  hasLocalAudioPlayback(): boolean
  /** Sanitize, split, prefetch, and enqueue spoken text on the `voice` audio bus. */
  speak(options: TtsSpeakOptions): Promise<TtsSpeakResult>
  /** Immediately interrupt only the currently playing utterance while preserving queued items. */
  stopCurrent(): Promise<void>
  /** Immediately abort all in-flight synthesis, clear queued utterances, and stop voice playback. */
  clearQueue(): Promise<void>
  /** Return all configured TTS channels ordered by enabled status and recency (zero plaintext secrets). */
  listChannels(): Promise<readonly TtsChannelRecord[]>
  /** Fetch a single TTS channel by ID, or `null` if not found. */
  getChannel(channelId: string): Promise<TtsChannelRecord | null>
  /** Return the currently active default TTS channel ID (`null` when globally muted). */
  getActiveChannelId(): string | null
  /** Set or clear (`null`) the active default TTS channel. */
  setActiveChannel(channelId: string | null): Promise<void>
  /** Create a validated TTS channel with strict secret-reference and SSRF checks. */
  createChannel(input: TtsChannelCreateInput): Promise<TtsChannelRecord>
  /** Update an existing TTS channel with origin-change anti-exfiltration and CAS revision checks. */
  updateChannel(channelId: string, patch: TtsChannelUpdateInput): Promise<TtsChannelRecord>
  /** Delete a TTS channel by ID. */
  deleteChannel(channelId: string): Promise<boolean>
  /** Synthesize a test phrase against a configured channel without leaking secrets. */
  testChannel(channelId: string, sampleText?: string): Promise<TtsTestChannelResult>
}

/**
 * Options accepted by {@link createTtsError}.
 */
export interface CreateTtsErrorOptions {
  readonly code: TtsErrorCode
  readonly message: string
  readonly httpStatus?: number
  readonly isRetryable?: boolean
  readonly details?: Readonly<Record<string, unknown>>
  readonly cause?: unknown
}

const DEFAULT_HTTP_STATUS_BY_CODE: Readonly<Record<TtsErrorCode, number>> = {
  [TtsErrorCode.INVALID_CONFIG]: HTTP_STATUS_BAD_REQUEST,
  [TtsErrorCode.INVALID_CHANNEL]: HTTP_STATUS_BAD_REQUEST,
  [TtsErrorCode.CHANNEL_ALREADY_EXISTS]: HTTP_STATUS_CONFLICT,
  [TtsErrorCode.CHANNEL_CONFLICT]: HTTP_STATUS_CONFLICT,
  [TtsErrorCode.CHANNEL_NOT_FOUND]: HTTP_STATUS_NOT_FOUND,
  [TtsErrorCode.CHANNEL_DISABLED]: HTTP_STATUS_CONFLICT,
  [TtsErrorCode.NO_ACTIVE_CHANNEL]: HTTP_STATUS_SERVICE_UNAVAILABLE,
  [TtsErrorCode.INVALID_ARGUMENT]: HTTP_STATUS_BAD_REQUEST,
  [TtsErrorCode.QUEUE_FULL]: HTTP_STATUS_TOO_MANY_REQUESTS,
  [TtsErrorCode.SECURITY_FORBIDDEN]: HTTP_STATUS_FORBIDDEN,
  [TtsErrorCode.SSRF_BLOCKED]: HTTP_STATUS_FORBIDDEN,
  [TtsErrorCode.CREDENTIAL_LEAK_BLOCKED]: HTTP_STATUS_FORBIDDEN,
  [TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN]: HTTP_STATUS_BAD_REQUEST,
  [TtsErrorCode.SECRET_MISSING]: HTTP_STATUS_BAD_REQUEST,
  [TtsErrorCode.DRIVER_HTTP_ERROR]: HTTP_STATUS_BAD_GATEWAY,
  [TtsErrorCode.DRIVER_NETWORK_ERROR]: HTTP_STATUS_BAD_GATEWAY,
  [TtsErrorCode.DRIVER_PROTOCOL_ERROR]: HTTP_STATUS_BAD_GATEWAY,
  [TtsErrorCode.DRIVER_TIMEOUT]: HTTP_STATUS_GATEWAY_TIMEOUT,
  [TtsErrorCode.SYNTHESIS_ABORTED]: HTTP_STATUS_BAD_REQUEST,
  [TtsErrorCode.CACHE_IO_ERROR]: HTTP_STATUS_INTERNAL_ERROR,
  [TtsErrorCode.CACHE_PATH_FORBIDDEN]: HTTP_STATUS_FORBIDDEN,
  [TtsErrorCode.AUDIO_UNAVAILABLE]: HTTP_STATUS_SERVICE_UNAVAILABLE,
  [TtsErrorCode.AUDIO_PLAYBACK_FAILED]: HTTP_STATUS_BAD_GATEWAY,
}

const DEFAULT_RETRYABLE_BY_CODE: Readonly<Record<TtsErrorCode, boolean>> = {
  [TtsErrorCode.INVALID_CONFIG]: false,
  [TtsErrorCode.INVALID_CHANNEL]: false,
  [TtsErrorCode.CHANNEL_ALREADY_EXISTS]: false,
  [TtsErrorCode.CHANNEL_CONFLICT]: false,
  [TtsErrorCode.CHANNEL_NOT_FOUND]: false,
  [TtsErrorCode.CHANNEL_DISABLED]: false,
  [TtsErrorCode.NO_ACTIVE_CHANNEL]: false,
  [TtsErrorCode.INVALID_ARGUMENT]: false,
  [TtsErrorCode.QUEUE_FULL]: true,
  [TtsErrorCode.SECURITY_FORBIDDEN]: false,
  [TtsErrorCode.SSRF_BLOCKED]: false,
  [TtsErrorCode.CREDENTIAL_LEAK_BLOCKED]: false,
  [TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN]: false,
  [TtsErrorCode.SECRET_MISSING]: false,
  [TtsErrorCode.DRIVER_HTTP_ERROR]: true,
  [TtsErrorCode.DRIVER_NETWORK_ERROR]: true,
  [TtsErrorCode.DRIVER_PROTOCOL_ERROR]: false,
  [TtsErrorCode.DRIVER_TIMEOUT]: true,
  [TtsErrorCode.SYNTHESIS_ABORTED]: false,
  [TtsErrorCode.CACHE_IO_ERROR]: true,
  [TtsErrorCode.CACHE_PATH_FORBIDDEN]: false,
  [TtsErrorCode.AUDIO_UNAVAILABLE]: false,
  [TtsErrorCode.AUDIO_PLAYBACK_FAILED]: true,
}

/**
 * Create a structured {@link ElysiaError} in {@link ErrorDomain.RUNTIME} for `@elysia-ai/plugin-tts`.
 *
 * @param options - Machine-readable error code, message, and optional status/details/cause.
 * @returns Structured {@link ElysiaError}.
 */
export function createTtsError(options: CreateTtsErrorOptions): ElysiaError {
  return new ElysiaError({
    code: options.code,
    domain: ErrorDomain.RUNTIME,
    message: options.message,
    httpStatus: options.httpStatus ?? DEFAULT_HTTP_STATUS_BY_CODE[options.code],
    retryable: options.isRetryable ?? DEFAULT_RETRYABLE_BY_CODE[options.code],
    details: options.details,
    cause: options.cause,
  })
}

/**
 * Format an unknown caught error into a concise message string.
 *
 * @param error - Unknown caught value.
 * @returns Message text suitable for redaction and diagnostics.
 */
export function formatTtsErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

/**
 * Parse and validate a driver-specific `config` object according to `kind`.
 *
 * @param kind - Target TTS driver kind.
 * @param rawConfig - Raw parsed JSON object stored in or written to `tts__channels.config_json`.
 * @returns Validated driver configuration object.
 * @throws {ElysiaError} With `TTS_INVALID_CHANNEL` when validation fails.
 */
export function parseDriverConfigForKind(
  kind: TtsChannelKind,
  rawConfig: unknown,
): Readonly<Record<string, unknown>> {
  const schemaByKind: Readonly<Record<TtsChannelKind, z.ZodType<Record<string, unknown>>>> = {
    [TtsChannelKind.OPENAI_SPEECH]: OpenAiSpeechChannelConfigSchema,
    [TtsChannelKind.GPT_SOVITS]: GptSovitsChannelConfigSchema,
    [TtsChannelKind.HTTP_TEMPLATE]: HttpTemplateChannelConfigSchema,
    [TtsChannelKind.EDGE_TTS]: EdgeTtsChannelConfigSchema,
  }
  const result = schemaByKind[kind].safeParse(rawConfig)
  if (!result.success) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: `Invalid "${kind}" channel config: ${result.error.issues[0]?.message ?? result.error.message}`,
      details: { kind, issues: result.error.issues },
    })
  }
  return result.data
}

/**
 * Resolve the effective default endpoint URL for a channel kind when `endpoint` is left empty.
 *
 * @param kind - Target TTS driver kind.
 * @param endpoint - Explicit channel endpoint string.
 * @returns Explicit trimmed endpoint or driver default endpoint (may be empty for `edge-tts`).
 */
export function resolveChannelEndpoint(kind: TtsChannelKind, endpoint: string): string {
  const trimmed = endpoint.trim()
  if (trimmed.length > 0) return trimmed
  if (kind === TtsChannelKind.OPENAI_SPEECH) return DEFAULT_OPENAI_SPEECH_ENDPOINT
  if (kind === TtsChannelKind.GPT_SOVITS) return DEFAULT_GPT_SOVITS_ENDPOINT
  return ''
}
