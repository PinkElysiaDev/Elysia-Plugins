/**
 * Synchronous Zod v4 configuration schema, capability baseline, and mode constants
 * for `@elysia-ai/plugin-adapter-onebot`.
 */

import type { BotCapabilities } from '@elysia-ai/protocol'
import { z } from 'zod'

const KIBIBYTE = 1024
const MEBIBYTE = KIBIBYTE * KIBIBYTE

/** Canonical platform identifier registered with `ctx.protocol`. */
export const ONEBOT_PLATFORM = 'onebot' as const

/** Default bind host for reverse WebSocket or HTTP webhook listeners. */
export const DEFAULT_LISTEN_HOST = '127.0.0.1'

/** Default bind port for reverse WebSocket or HTTP webhook listeners. */
export const DEFAULT_LISTEN_PORT = 8080

/** Default reverse WebSocket endpoint path. */
export const DEFAULT_WS_REVERSE_PATH = '/onebot/v11/ws'

/** Default steady-state per-guild outbound rate (`3 msg/s`). */
export const DEFAULT_RATE_PER_SEC = 3

/** Default per-guild short burst bucket capacity (`5` messages). */
export const DEFAULT_BURST = 5

/** Default maximum queued sends per guild before fast-failing (`32`). */
export const DEFAULT_MAX_QUEUE_PER_GUILD = 32

/** Default base risk-control cooldown in milliseconds (`10s`). */
export const DEFAULT_RISK_BACKOFF_BASE_MS = 10_000

/** Default maximum risk-control cooldown ceiling in milliseconds (`60s`). */
export const DEFAULT_RISK_BACKOFF_MAX_MS = 60_000

/** Default maximum raw byte size accepted for OneBot JSON/XML cards (`32 KiB`). */
export const DEFAULT_MAX_CARD_BYTES = 32 * KIBIBYTE

/** Default maximum byte size for cached OneBot media (`16 MiB`). */
export const DEFAULT_MEDIA_MAX_BYTES = 16 * MEBIBYTE

/** Default TTL for cached OneBot media (`10` minutes). */
export const DEFAULT_MEDIA_TTL_MS = 600_000

/** Default size threshold for `eager-small` automatic inbound media caching (`2 MiB`). */
export const DEFAULT_EAGER_MEDIA_THRESHOLD_BYTES = 2 * MEBIBYTE

/** Default remote media download timeout (`10s`). */
export const DEFAULT_MEDIA_FETCH_TIMEOUT_MS = 10_000

/** Default OneBot action echo timeout (`15s`). */
export const DEFAULT_ACTION_TIMEOUT_MS = 15_000

/** Default QQ CDN hostnames permitted for media cache downloads. */
export const DEFAULT_ALLOWED_MEDIA_HOSTS: readonly string[] = Object.freeze([
  'gchat.qpic.cn',
  'multimedia.nt.qq.com.cn',
  'c2cpicdw.qpic.cn',
])

const MIN_PORT = 0
const MAX_PORT = 65_535
const MAX_RATE_PER_SEC = 20
const MAX_BURST = 20
const MAX_QUEUE_LIMIT = 200
const MIN_RISK_BACKOFF_MS = 1_000
const MIN_CARD_BYTES = KIBIBYTE
const MIN_MEDIA_BYTES = KIBIBYTE
const MIN_MEDIA_TTL_MS = 10_000
const MIN_FETCH_TIMEOUT_MS = 500
const MIN_ACTION_TIMEOUT_MS = 500
const ONEBOT_HARD_MAX_TEXT_LENGTH = 4_500
const ONEBOT_SAFE_CHUNK_LENGTH = 1_500
const LOOPBACK_BIND_HOSTS: ReadonlySet<string> = new Set(['127.0.0.1', 'localhost', '::1', '[::1]'])
const FORWARD_WS_PROTOCOLS: readonly string[] = ['ws:', 'wss:']
const HTTP_ENDPOINT_PROTOCOLS: readonly string[] = ['http:', 'https:']
const INSECURE_LOCAL_NON_LOOPBACK_ERROR =
  '仅当监听地址为本机回环地址（127.0.0.1、::1 或 localhost）时才允许开启本机免密模式'
const WS_REVERSE_AUTH_REQUIRED_ERROR =
  '反向 WebSocket 模式需要配置访问令牌（Access Token），或在本机回环监听地址下开启本机免密模式'
const HTTP_AUTH_REQUIRED_ERROR =
  'HTTP 模式需要配置 Webhook 密钥或访问令牌，或在本机回环监听地址下开启本机免密模式'
const FORWARD_WS_ENDPOINT_REQUIRED_ERROR = '正向 WebSocket 模式需要填写 ws:// 或 wss:// 连接地址'
const HTTP_ENDPOINT_REQUIRED_ERROR = 'HTTP 模式需要填写 http:// 或 https:// 连接地址'

/**
 * Supported OneBot 11 transport connection modes (`as const` replacing TS `enum`).
 */
export const OneBotMode = {
  WS: 'ws',
  WS_REVERSE: 'ws-reverse',
  HTTP: 'http',
} as const

/** Union of all valid {@link OneBotMode} string literals. */
export type OneBotMode = (typeof OneBotMode)[keyof typeof OneBotMode]

/**
 * Security policies applied to inbound OneBot JSON/XML cards (`as const`).
 */
export const CardSecurityMode = {
  REDACT_SUMMARY: 'redact-summary',
  DROP: 'drop',
} as const

/** Union of all valid {@link CardSecurityMode} values. */
export type CardSecurityMode = (typeof CardSecurityMode)[keyof typeof CardSecurityMode]

/**
 * Inbound media preservation strategies countering short-lived QQ CDN URLs.
 */
export const MediaCachePolicy = {
  OFF: 'off',
  ON_DEMAND: 'on-demand',
  EAGER_SMALL: 'eager-small',
} as const

/** Union of all valid {@link MediaCachePolicy} values. */
export type MediaCachePolicy = (typeof MediaCachePolicy)[keyof typeof MediaCachePolicy]

/**
 * Authoritative static capability baseline for OneBot 11 bots (aligned with `413` §4.4).
 */
export const ONEBOT_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: false,
  minEditIntervalMs: null,
  nativeQuote: true,
  nativeThread: false,
  nativeButtons: false,
  nativeMarkdown: false,
  maxTextLength: ONEBOT_HARD_MAX_TEXT_LENGTH,
  safeChunkLength: ONEBOT_SAFE_CHUNK_LENGTH,
  recommendedRatePerSec: DEFAULT_RATE_PER_SEC,
})

/**
 * Zod v4 schema for reverse WebSocket or HTTP webhook listener configuration.
 */
export const OneBotListenConfigSchema = z
  .object({
    host: z.string().min(1).default(DEFAULT_LISTEN_HOST).meta({ title: '监听地址' }),
    port: z
      .number()
      .int()
      .min(MIN_PORT)
      .max(MAX_PORT)
      .default(DEFAULT_LISTEN_PORT)
      .meta({ title: '监听端口' }),
    path: z.string().min(1).default(DEFAULT_WS_REVERSE_PATH).meta({ title: '监听路径' }),
    mountOnWebui: z.boolean().default(false).meta({ title: '复用 WebUI 端口挂载' }),
  })
  .strict()

/**
 * Zod v4 schema for per-guild token bucket rate limiting and risk-control backoff.
 */
export const OneBotRateLimitConfigSchema = z
  .object({
    ratePerSec: z
      .number()
      .positive()
      .max(MAX_RATE_PER_SEC)
      .default(DEFAULT_RATE_PER_SEC)
      .meta({ title: '每秒发送速率上限' }),
    burst: z
      .number()
      .int()
      .min(1)
      .max(MAX_BURST)
      .default(DEFAULT_BURST)
      .meta({ title: '突发消息容量' }),
    maxQueuePerGuild: z
      .number()
      .int()
      .min(1)
      .max(MAX_QUEUE_LIMIT)
      .default(DEFAULT_MAX_QUEUE_PER_GUILD)
      .meta({ title: '单群最大排队数' }),
    riskBackoffBaseMs: z
      .number()
      .int()
      .min(MIN_RISK_BACKOFF_MS)
      .default(DEFAULT_RISK_BACKOFF_BASE_MS)
      .meta({ title: '风控初始退避时长', unit: 'ms' }),
    riskBackoffMaxMs: z
      .number()
      .int()
      .min(MIN_RISK_BACKOFF_MS)
      .default(DEFAULT_RISK_BACKOFF_MAX_MS)
      .meta({ title: '风控最大退避时长', unit: 'ms' }),
  })
  .strict()

/**
 * Zod v4 schema controlling inbound OneBot JSON/XML card phishing sanitization.
 */
export const OneBotCardSecurityConfigSchema = z
  .object({
    mode: z
      .enum([CardSecurityMode.REDACT_SUMMARY, CardSecurityMode.DROP])
      .default(CardSecurityMode.REDACT_SUMMARY)
      .meta({ title: '卡片处理策略' }),
    allowRawCards: z.boolean().default(false).meta({ title: '允许保留原始卡片内容' }),
    maxCardBytes: z
      .number()
      .int()
      .min(MIN_CARD_BYTES)
      .default(DEFAULT_MAX_CARD_BYTES)
      .meta({ title: '单卡片最大字节数', unit: 'bytes' }),
  })
  .strict()

/**
 * Zod v4 schema controlling temporary caching of short-lived OneBot CDN media URLs.
 */
export const OneBotMediaCacheConfigSchema = z
  .object({
    policy: z
      .enum([MediaCachePolicy.OFF, MediaCachePolicy.ON_DEMAND, MediaCachePolicy.EAGER_SMALL])
      .default(MediaCachePolicy.ON_DEMAND)
      .meta({ title: '媒体缓存策略' }),
    maxBytes: z
      .number()
      .int()
      .min(MIN_MEDIA_BYTES)
      .default(DEFAULT_MEDIA_MAX_BYTES)
      .meta({ title: '缓存最大字节数', unit: 'bytes' }),
    ttlMs: z
      .number()
      .int()
      .min(MIN_MEDIA_TTL_MS)
      .default(DEFAULT_MEDIA_TTL_MS)
      .meta({ title: '缓存有效期', unit: 'ms' }),
    eagerThresholdBytes: z
      .number()
      .int()
      .min(MIN_MEDIA_BYTES)
      .default(DEFAULT_EAGER_MEDIA_THRESHOLD_BYTES)
      .meta({ title: '小文件预缓存阈值', unit: 'bytes' }),
    fetchTimeoutMs: z
      .number()
      .int()
      .min(MIN_FETCH_TIMEOUT_MS)
      .default(DEFAULT_MEDIA_FETCH_TIMEOUT_MS)
      .meta({ title: '媒体下载超时', unit: 'ms' }),
    allowedHosts: z
      .array(z.string().min(1))
      .default([...DEFAULT_ALLOWED_MEDIA_HOSTS])
      .meta({ title: '允许下载的 CDN 域名列表' }),
  })
  .strict()

function hasAllowedProtocol(rawUrl: string, allowedProtocols: readonly string[]): boolean {
  try {
    const parsed = new URL(rawUrl)
    return allowedProtocols.includes(parsed.protocol)
  } catch {
    return false
  }
}

function hasNonEmptyCredential(value: string | undefined): boolean {
  return value !== undefined && value.trim().length > 0
}

/**
 * Determine whether a listener bind host restricts binding strictly to the local loopback interface.
 *
 * @param host - Configured listener bind host string.
 * @returns `true` when `host` is `127.0.0.1`, `::1`, `[::1]`, or `localhost` (case-insensitive).
 */
export function isLoopbackBindHost(host: string): boolean {
  return LOOPBACK_BIND_HOSTS.has(host.trim().toLowerCase())
}

function validateOneBotInboundSecurity(
  value: {
    readonly mode: OneBotMode
    readonly listen?: { readonly host: string }
    readonly accessToken?: string
    readonly webhookSecret?: string
    readonly allowInsecureLocalOnly: boolean
  },
  issueCtx: z.RefinementCtx,
): void {
  const bindHost = value.listen?.host ?? DEFAULT_LISTEN_HOST
  const isLoopbackHost = isLoopbackBindHost(bindHost)
  if (value.allowInsecureLocalOnly && !isLoopbackHost) {
    issueCtx.addIssue({
      code: 'custom',
      path: ['allowInsecureLocalOnly'],
      message: INSECURE_LOCAL_NON_LOOPBACK_ERROR,
    })
  }
  const isInsecureLocalAllowed = value.allowInsecureLocalOnly && isLoopbackHost
  if (value.mode === OneBotMode.WS_REVERSE && !hasNonEmptyCredential(value.accessToken)) {
    if (!isInsecureLocalAllowed) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['accessToken'],
        message: WS_REVERSE_AUTH_REQUIRED_ERROR,
      })
    }
    return
  }
  if (
    value.mode === OneBotMode.HTTP &&
    !hasNonEmptyCredential(value.webhookSecret) &&
    !hasNonEmptyCredential(value.accessToken) &&
    !isInsecureLocalAllowed
  ) {
    issueCtx.addIssue({
      code: 'custom',
      path: ['webhookSecret'],
      message: HTTP_AUTH_REQUIRED_ERROR,
    })
  }
}

/**
 * Complete synchronous Zod v4 configuration schema for `@elysia-ai/plugin-adapter-onebot`.
 *
 * Uses `.prefault({})` on all nested objects per Zod v4 conventions and marks
 * `accessToken` and `webhookSecret` with `.meta({ secret: true })`.
 */
export const OneBotConfigSchema = z
  .object({
    mode: z
      .enum([OneBotMode.WS, OneBotMode.WS_REVERSE, OneBotMode.HTTP])
      .default(OneBotMode.WS)
      .meta({
        title: '接入模式',
        widget: 'segmented',
        group: 'connection',
      }),
    endpoint: z
      .url()
      .optional()
      .meta({
        title: '服务端端点 URL',
        description: '上游 OneBot 服务的连接地址',
        placeholder: 'ws://127.0.0.1:3001',
        group: 'connection',
        visibleWhen: { field: 'mode', op: 'in', value: [OneBotMode.WS, OneBotMode.HTTP] },
      }),
    listen: OneBotListenConfigSchema.optional().meta({
      title: '本地监听配置',
      group: 'connection',
      visibleWhen: { field: 'mode', op: 'in', value: [OneBotMode.WS_REVERSE, OneBotMode.HTTP] },
    }),
    accessToken: z.string().min(1).optional().meta({
      title: '访问令牌 (Access Token)',
      secret: true,
      secretKeyHint: 'onebot_access_token',
      group: 'connection',
    }),
    webhookSecret: z
      .string()
      .min(1)
      .optional()
      .meta({
        title: 'HTTP Webhook 验签密钥',
        description: '用于校验 HTTP 回调请求的 X-Signature 签名',
        secret: true,
        secretKeyHint: 'onebot_webhook_secret',
        group: 'connection',
        visibleWhen: { field: 'mode', op: 'eq', value: OneBotMode.HTTP },
      }),
    allowInsecureLocalOnly: z.boolean().default(false).meta({
      title: '允许本机回环免鉴权（仅开发）',
      description: '仅当监听地址为 127.0.0.1 或 localhost 时可跳过令牌校验',
      group: 'security',
      advanced: true,
    }),
    selfId: z.string().min(1).optional().meta({
      title: '机器人 QQ 号 (selfId)',
      description: '留空时连接后自动获取',
      group: 'connection',
    }),
    actionTimeoutMs: z
      .number()
      .int()
      .min(MIN_ACTION_TIMEOUT_MS)
      .default(DEFAULT_ACTION_TIMEOUT_MS)
      .meta({
        title: 'API 调用超时',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    rateLimit: OneBotRateLimitConfigSchema.prefault({}).meta({
      title: '群聊限流与风控退避',
      group: 'advanced',
      advanced: true,
    }),
    cardSecurity: OneBotCardSecurityConfigSchema.prefault({}).meta({
      title: '卡片消息防钓鱼处理',
      group: 'security',
      advanced: true,
    }),
    mediaCache: OneBotMediaCacheConfigSchema.prefault({}).meta({
      title: '短期 CDN 媒体缓存策略',
      group: 'advanced',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: 'OneBot v11 协议适配器配置',
    uiGroups: [
      { id: 'connection', title: '连接与鉴权' },
      {
        id: 'security',
        title: '安全与防钓鱼',
        collapsed: true,
      },
      {
        id: 'advanced',
        title: '限流与媒体缓存',
        collapsed: true,
      },
    ],
  })
  .superRefine((value, issueCtx) => {
    validateOneBotInboundSecurity(value, issueCtx)
    if (value.mode === OneBotMode.WS) {
      if (
        value.endpoint === undefined ||
        !hasAllowedProtocol(value.endpoint, FORWARD_WS_PROTOCOLS)
      ) {
        issueCtx.addIssue({
          code: 'custom',
          path: ['endpoint'],
          message: FORWARD_WS_ENDPOINT_REQUIRED_ERROR,
        })
      }
      return
    }
    if (
      value.mode === OneBotMode.HTTP &&
      (value.endpoint === undefined || !hasAllowedProtocol(value.endpoint, HTTP_ENDPOINT_PROTOCOLS))
    ) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['endpoint'],
        message: HTTP_ENDPOINT_REQUIRED_ERROR,
      })
    }
  })

/** Resolved OneBot listener configuration type. */
export type OneBotListenConfig = z.infer<typeof OneBotListenConfigSchema>

/** Resolved OneBot per-guild rate-limit configuration type. */
export type OneBotRateLimitConfig = z.infer<typeof OneBotRateLimitConfigSchema>

/** Resolved OneBot card security configuration type. */
export type OneBotCardSecurityConfig = z.infer<typeof OneBotCardSecurityConfigSchema>

/** Resolved OneBot media cache configuration type. */
export type OneBotMediaCacheConfig = z.infer<typeof OneBotMediaCacheConfigSchema>

/** Resolved validated configuration type for `@elysia-ai/plugin-adapter-onebot`. */
export type OneBotConfig = z.infer<typeof OneBotConfigSchema>

/** Raw input configuration type accepted by {@link OneBotConfigSchema}. */
export type OneBotConfigInput = z.input<typeof OneBotConfigSchema>
