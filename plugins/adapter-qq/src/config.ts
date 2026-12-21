/**
 * Synchronous Zod v4 configuration schema, capability baseline, dynamic secret resolution
 * (`ctx.config.getSecret()`), and secret scrubbing utilities for `@elysia-ai/plugin-adapter-qq`.
 */

import {
  ConfigErrorCode,
  type ConfigService,
  type Context,
  ElysiaError,
  ErrorDomain,
  parseExactSecretReference,
} from '@elysia-ai/kernel'
import type { BotCapabilities } from '@elysia-ai/protocol'
import { z } from 'zod'
import { DEFAULT_QQ_INTENTS, QQBotType, QQMode } from './types.ts'

const KIBIBYTE = 1024
const MEBIBYTE = KIBIBYTE * KIBIBYTE
const MIN_NON_EMPTY_LENGTH = 1
const DEFAULT_SHARD_ID = 0
const MIN_SHARD_COUNT = 1
const DEFAULT_SHARD_COUNT = 1
const MIN_PORT = 0
const MAX_PORT = 65_535
const MIN_WEBHOOK_BODY_BYTES = KIBIBYTE
const MAX_WEBHOOK_BODY_BYTES = 16 * MEBIBYTE
const MIN_EVENT_DEDUPE_CAPACITY = 16
const MAX_EVENT_DEDUPE_CAPACITY = 100_000
const MIN_EVENT_DEDUPE_TTL_MS = 1_000
const MIN_HEARTBEAT_TIMEOUT_MS = 50
const MIN_RECONNECT_DELAY_MS = 50
const MIN_REQUEST_TIMEOUT_MS = 50
const MIN_BASE64_IMAGE_MIB = 0
const MAX_BASE64_IMAGE_MIB = 5
const HTTP_STATUS_INTERNAL_ERROR = 500
const QQ_HARD_MAX_TEXT_LENGTH = 4_000
const QQ_SAFE_CHUNK_LENGTH = 3_500
const QQ_RECOMMENDED_RATE_PER_SEC = 5
const UI_GROUP_ORDER_AUTH = 10
const UI_GROUP_ORDER_TRANSPORT = 20
const UI_GROUP_ORDER_MESSAGING = 30

const ALLOWED_HTTP_PROTOCOLS: ReadonlySet<string> = new Set(['http:', 'https:'])
const ALLOWED_WS_PROTOCOLS: ReadonlySet<string> = new Set(['ws:', 'wss:'])
const LOOPBACK_BIND_HOSTS: ReadonlySet<string> = new Set(['127.0.0.1', 'localhost', '::1', '[::1]'])
const QQBOT_TOKEN_PATTERN = /\bQQBot\s+[A-Za-z0-9._~+/-]+=*/gi
const BEARER_TOKEN_PATTERN = /\bBearer\s+[A-Za-z0-9._~+/-]+=*/gi
const URL_USERINFO_PATTERN = /(https?:\/\/|wss?:\/\/)([^/\s@]+)@/gi
const REDACTED_MARKER = '***'
const QQBOT_TOKEN_REPLACEMENT = `QQBot ${REDACTED_MARKER}`
const BEARER_TOKEN_REPLACEMENT = `Bearer ${REDACTED_MARKER}`
const URL_USERINFO_REPLACEMENT = `$1${REDACTED_MARKER}@`
const CONFIG_SERVICE_KEY = 'config'
const SECRET_REF_SOURCE_STORE = 'secret'
const DEFAULT_SECRET_REF_LABEL = 'secret'
const CUSTOM_ZOD_ISSUE_CODE = 'custom' as const

const APP_ID_REQUIRED_ERROR = '请填写 QQ 开放平台 AppID'
const APP_SECRET_REQUIRED_ERROR = '请填写 QQ 开放平台 AppSecret'
const ENDPOINT_PROTOCOL_ERROR = 'QQ API 接口地址必须使用 http:// 或 https:// 协议'
const TOKEN_ENDPOINT_PROTOCOL_ERROR = 'QQ 令牌接口地址必须使用 http:// 或 https:// 协议'
const GATEWAY_URL_PROTOCOL_ERROR = 'QQ WebSocket 网关地址必须使用 ws:// 或 wss:// 协议'
const INSECURE_LOCAL_WEBUI_MOUNT_ERROR =
  '复用 WebUI 端口挂载 Webhook 时不能开启本机免验签模式，请改为独立本机回环端口监听'
const INSECURE_LOCAL_NON_LOOPBACK_ERROR =
  '仅当 Webhook 监听地址为本机回环地址（127.0.0.1、::1 或 localhost）时才允许开启本机免验签模式'
const SHARD_ID_RANGE_ERROR = '分片编号 shardId 必须小于 shardCount'

/** Canonical platform identifier registered with `ctx.protocol`. */
export const QQ_PLATFORM = 'qq' as const

/** Default QQ Open Platform REST API origin. */
export const DEFAULT_QQ_ENDPOINT = 'https://api.sgroup.qq.com'

/** Default QQ Open Platform AppAccessToken endpoint. */
export const DEFAULT_QQ_TOKEN_ENDPOINT = 'https://bots.qq.com/app/getAppAccessToken'

/** Default QQ webhook HTTP bind host. */
export const DEFAULT_QQ_WEBHOOK_HOST = '127.0.0.1'

/** Default QQ webhook HTTP bind port (`0` selects an ephemeral OS port). */
export const DEFAULT_QQ_WEBHOOK_PORT = 8080

/** Default QQ webhook HTTP route path. */
export const DEFAULT_QQ_WEBHOOK_PATH = '/qq/webhook'

/** Default maximum QQ webhook request body size (`1 MiB`). */
export const DEFAULT_QQ_WEBHOOK_MAX_BODY_BYTES = MEBIBYTE

/** Default bounded LRU capacity for webhook/gateway event deduplication. */
export const DEFAULT_QQ_EVENT_DEDUPE_CAPACITY = 2_048

/** Default TTL in milliseconds for event deduplication entries (`5` minutes). */
export const DEFAULT_QQ_EVENT_DEDUPE_TTL_MS = 300_000

/** Default WebSocket reconnect base delay (`1s`). */
export const DEFAULT_QQ_RECONNECT_BASE_DELAY_MS = 1_000

/** Default WebSocket reconnect max delay (`60s`). */
export const DEFAULT_QQ_RECONNECT_MAX_DELAY_MS = 60_000

/** Default WebSocket heartbeat ACK timeout (`10s`). */
export const DEFAULT_QQ_HEARTBEAT_TIMEOUT_MS = 10_000

/** Default REST HTTP request timeout (`30s`). */
export const DEFAULT_QQ_REQUEST_TIMEOUT_MS = 30_000

/** Default maximum inline base64 image size (`5 MiB`). */
export const DEFAULT_QQ_BASE64_IMAGE_MAX_MIB = 5

/** Default allowlisted QQ media CDN domain suffixes for SSRF-guarded inbound downloads. */
export const DEFAULT_QQ_ALLOWED_MEDIA_HOSTS: readonly string[] = [
  'myqcloud.com',
  'qpic.cn',
  'gtimg.cn',
  'qq.com',
  'qlogo.cn',
]

/**
 * Static 6-dimension capability baseline for QQ Open Platform bots.
 */
export const QQ_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: false,
  minEditIntervalMs: null,
  nativeQuote: true,
  nativeThread: false,
  nativeButtons: true,
  nativeMarkdown: true,
  maxTextLength: QQ_HARD_MAX_TEXT_LENGTH,
  safeChunkLength: QQ_SAFE_CHUNK_LENGTH,
  recommendedRatePerSec: QQ_RECOMMENDED_RATE_PER_SEC,
})

function hasAllowedProtocol(rawUrl: string, allowedProtocols: ReadonlySet<string>): boolean {
  try {
    return allowedProtocols.has(new URL(rawUrl).protocol)
  } catch {
    return false
  }
}

function createProtocolUrlSchema(allowedProtocols: ReadonlySet<string>, message: string) {
  return z
    .string()
    .url()
    .refine((value) => hasAllowedProtocol(value, allowedProtocols), { message })
}

function isNonEmptyString(value: string | undefined): value is string {
  return value !== undefined && value.length > 0
}

/**
 * Determine whether a webhook bind host targets only the local loopback interface.
 *
 * @param host - Configured webhook bind host string.
 * @returns `true` for `127.0.0.1`, `localhost`, `::1`, or `[::1]` (case-insensitive).
 */
export function isLoopbackBindHost(host: string): boolean {
  return LOOPBACK_BIND_HOSTS.has(host.trim().toLowerCase())
}

/**
 * Zod v4 schema for QQ WebSocket gateway connection settings.
 */
export const QQWsConfigSchema = z
  .object({
    intents: z
      .number()
      .int()
      .nonnegative()
      .default(DEFAULT_QQ_INTENTS)
      .meta({ title: '事件订阅 Intents 位图', widget: 'number' }),
    shardId: z
      .number()
      .int()
      .nonnegative()
      .default(DEFAULT_SHARD_ID)
      .meta({ title: '分片编号 (shardId)', widget: 'number' }),
    shardCount: z
      .number()
      .int()
      .min(MIN_SHARD_COUNT)
      .default(DEFAULT_SHARD_COUNT)
      .meta({ title: '分片总数 (shardCount)', widget: 'number' }),
    gatewayUrl: createProtocolUrlSchema(ALLOWED_WS_PROTOCOLS, GATEWAY_URL_PROTOCOL_ERROR)
      .optional()
      .meta({ title: '自定义 WebSocket 网关地址', advanced: true }),
    reconnectBaseDelayMs: z
      .number()
      .int()
      .min(MIN_RECONNECT_DELAY_MS)
      .default(DEFAULT_QQ_RECONNECT_BASE_DELAY_MS)
      .meta({ title: '重连基础退避延迟', unit: 'ms', widget: 'number', advanced: true }),
    reconnectMaxDelayMs: z
      .number()
      .int()
      .min(MIN_RECONNECT_DELAY_MS)
      .default(DEFAULT_QQ_RECONNECT_MAX_DELAY_MS)
      .meta({ title: '重连最大退避延迟', unit: 'ms', widget: 'number', advanced: true }),
    heartbeatTimeoutMs: z
      .number()
      .int()
      .min(MIN_HEARTBEAT_TIMEOUT_MS)
      .default(DEFAULT_QQ_HEARTBEAT_TIMEOUT_MS)
      .meta({ title: '心跳 ACK 超时', unit: 'ms', widget: 'number', advanced: true }),
  })
  .strict()

/**
 * Zod v4 schema for QQ HTTP Webhook callback listener settings.
 */
export const QQWebhookConfigSchema = z
  .object({
    mountOnWebui: z.boolean().default(false).meta({ title: '复用 WebUI 端口挂载' }),
    host: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .default(DEFAULT_QQ_WEBHOOK_HOST)
      .meta({ title: '监听地址' }),
    port: z
      .number()
      .int()
      .min(MIN_PORT)
      .max(MAX_PORT)
      .default(DEFAULT_QQ_WEBHOOK_PORT)
      .meta({ title: '监听端口', widget: 'number' }),
    path: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .default(DEFAULT_QQ_WEBHOOK_PATH)
      .meta({ title: '回调路径' }),
    maxBodyBytes: z
      .number()
      .int()
      .min(MIN_WEBHOOK_BODY_BYTES)
      .max(MAX_WEBHOOK_BODY_BYTES)
      .default(DEFAULT_QQ_WEBHOOK_MAX_BODY_BYTES)
      .meta({ title: '最大请求体大小', unit: 'bytes', widget: 'number', advanced: true }),
    allowInsecureLocalOnly: z
      .boolean()
      .default(false)
      .meta({ title: '允许本机回环免验签（仅开发）', advanced: true }),
    eventDedupeCapacity: z
      .number()
      .int()
      .min(MIN_EVENT_DEDUPE_CAPACITY)
      .max(MAX_EVENT_DEDUPE_CAPACITY)
      .default(DEFAULT_QQ_EVENT_DEDUPE_CAPACITY)
      .meta({ title: '事件去重缓存容量', widget: 'number', advanced: true }),
    eventDedupeTtlMs: z
      .number()
      .int()
      .min(MIN_EVENT_DEDUPE_TTL_MS)
      .default(DEFAULT_QQ_EVENT_DEDUPE_TTL_MS)
      .meta({ title: '事件去重保留时长', unit: 'ms', widget: 'number', advanced: true }),
  })
  .strict()

/**
 * Zod v4 schema for QQ messaging, media upload, and retry recovery behavior.
 */
export const QQMessagingConfigSchema = z
  .object({
    preferBase64Image: z.boolean().default(false).meta({ title: '优先使用 Base64 上传图片' }),
    base64ImageMaxMiB: z
      .number()
      .min(MIN_BASE64_IMAGE_MIB)
      .max(MAX_BASE64_IMAGE_MIB)
      .default(DEFAULT_QQ_BASE64_IMAGE_MAX_MIB)
      .meta({ title: 'Base64 图片大小上限', unit: 'MiB' }),
    preferActiveDirectImage: z
      .boolean()
      .default(false)
      .meta({ title: '主动直发图片（失败回退被动）' }),
    retryExpiredReplyAsActive: z
      .boolean()
      .default(false)
      .meta({ title: '被动回复过期后自动降级为主动消息重试' }),
    retryErrorCodes: z
      .array(z.number().int())
      .default([])
      .meta({ title: '允许自动重试一次的 QQ 错误码列表' }),
    shouldUseMarkdownForAt: z
      .boolean()
      .default(true)
      .meta({ title: '群聊/单聊 @ 提及自动升级为原生 Markdown' }),
    shouldAutoAcknowledgeInteractions: z
      .boolean()
      .default(true)
      .meta({ title: '收到交互回调后自动调用 ACK 接口' }),
    allowedMediaHosts: z
      .array(z.string().min(MIN_NON_EMPTY_LENGTH))
      .default([...DEFAULT_QQ_ALLOWED_MEDIA_HOSTS])
      .meta({ title: '入站附件下载允许的 CDN 域名后缀', advanced: true }),
  })
  .strict()

/**
 * Complete synchronous Zod v4 configuration schema for `@elysia-ai/plugin-adapter-qq`.
 *
 * Uses `.prefault({})` on all nested objects per Zod v4 conventions and marks
 * `secret` with `.meta({ secret: true })`.
 */
export const QQConfigSchema = z
  .object({
    appId: z.string().trim().min(MIN_NON_EMPTY_LENGTH, APP_ID_REQUIRED_ERROR).meta({
      title: 'AppID',
      description: 'QQ 开放平台机器人应用 ID',
      group: 'auth',
    }),
    secret: z.string().min(MIN_NON_EMPTY_LENGTH, APP_SECRET_REQUIRED_ERROR).meta({
      title: 'AppSecret',
      description: 'QQ 开放平台机器人密钥（用于获取令牌与 Webhook Ed25519 签名验证）',
      secret: true,
      secretKeyHint: 'qq_app_secret',
      group: 'auth',
    }),
    botType: z.enum([QQBotType.PRIVATE, QQBotType.PUBLIC]).default(QQBotType.PRIVATE).meta({
      title: '机器人类型',
      description: 'private 为私域机器人；public 为公域机器人',
      widget: 'segmented',
      group: 'auth',
    }),
    isSandbox: z.boolean().default(false).meta({
      title: '沙箱环境',
      description: '启用后自动将 API 域名重写为 sandbox.api.sgroup.qq.com',
      group: 'auth',
    }),
    endpoint: createProtocolUrlSchema(ALLOWED_HTTP_PROTOCOLS, ENDPOINT_PROTOCOL_ERROR)
      .default(DEFAULT_QQ_ENDPOINT)
      .meta({
        title: 'REST API 地址',
        group: 'auth',
        advanced: true,
      }),
    tokenEndpoint: createProtocolUrlSchema(ALLOWED_HTTP_PROTOCOLS, TOKEN_ENDPOINT_PROTOCOL_ERROR)
      .default(DEFAULT_QQ_TOKEN_ENDPOINT)
      .meta({
        title: 'AppAccessToken 接口地址',
        group: 'auth',
        advanced: true,
      }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .default(DEFAULT_QQ_REQUEST_TIMEOUT_MS)
      .meta({
        title: 'API 请求超时',
        unit: 'ms',
        widget: 'number',
        group: 'transport',
        advanced: true,
      }),
    mode: z.enum([QQMode.WEBSOCKET, QQMode.WEBHOOK]).default(QQMode.WEBSOCKET).meta({
      title: '事件接入模式',
      description: 'websocket 主动长连接无需公网域名；webhook 支持 Ed25519 验签回调',
      widget: 'segmented',
      group: 'transport',
    }),
    ws: QQWsConfigSchema.prefault({}).meta({
      title: 'WebSocket 网关配置',
      group: 'transport',
      visibleWhen: { field: 'mode', eq: QQMode.WEBSOCKET },
    }),
    webhook: QQWebhookConfigSchema.prefault({}).meta({
      title: 'Webhook 回调配置',
      group: 'transport',
      visibleWhen: { field: 'mode', eq: QQMode.WEBHOOK },
    }),
    messaging: QQMessagingConfigSchema.prefault({}).meta({
      title: '消息与媒体发送策略',
      group: 'messaging',
    }),
  })
  .strict()
  .meta({
    title: 'QQ 官方机器人适配器配置',
    uiGroups: [
      { id: 'auth', title: '应用凭证与环境', order: UI_GROUP_ORDER_AUTH },
      { id: 'transport', title: '接入传输通道', order: UI_GROUP_ORDER_TRANSPORT },
      {
        id: 'messaging',
        title: '消息与媒体策略',
        order: UI_GROUP_ORDER_MESSAGING,
        collapsible: true,
        defaultCollapsed: true,
      },
    ],
  })
  .superRefine(validateQQConfigCrossFields)

function validateQQConfigCrossFields(
  config: {
    readonly secret: string
    readonly ws: { readonly shardId: number; readonly shardCount: number }
    readonly webhook: {
      readonly allowInsecureLocalOnly: boolean
      readonly mountOnWebui: boolean
      readonly host: string
    }
  },
  issueCtx: z.RefinementCtx,
): void {
  if (config.secret.trim().length === 0) {
    issueCtx.addIssue({
      code: CUSTOM_ZOD_ISSUE_CODE,
      path: ['secret'],
      message: APP_SECRET_REQUIRED_ERROR,
    })
  }
  if (config.ws.shardId >= config.ws.shardCount) {
    issueCtx.addIssue({
      code: CUSTOM_ZOD_ISSUE_CODE,
      path: ['ws', 'shardId'],
      message: SHARD_ID_RANGE_ERROR,
    })
  }
  if (!config.webhook.allowInsecureLocalOnly) return
  if (config.webhook.mountOnWebui) {
    issueCtx.addIssue({
      code: CUSTOM_ZOD_ISSUE_CODE,
      path: ['webhook', 'allowInsecureLocalOnly'],
      message: INSECURE_LOCAL_WEBUI_MOUNT_ERROR,
    })
    return
  }
  if (!isLoopbackBindHost(config.webhook.host)) {
    issueCtx.addIssue({
      code: CUSTOM_ZOD_ISSUE_CODE,
      path: ['webhook', 'allowInsecureLocalOnly'],
      message: INSECURE_LOCAL_NON_LOOPBACK_ERROR,
    })
  }
}

/** Resolved QQ WebSocket configuration type. */
export type QQWsConfig = z.infer<typeof QQWsConfigSchema>

/** Resolved QQ Webhook configuration type. */
export type QQWebhookConfig = z.infer<typeof QQWebhookConfigSchema>

/** Resolved QQ messaging & media configuration type. */
export type QQMessagingConfig = z.infer<typeof QQMessagingConfigSchema>

/** Resolved validated configuration type for `@elysia-ai/plugin-adapter-qq`. */
export type QQConfig = z.infer<typeof QQConfigSchema>

/** Raw input configuration type accepted by {@link QQConfigSchema}. */
export type QQConfigInput = z.input<typeof QQConfigSchema>

/** Dynamic secret lookup callback backed by `ctx.config.getSecret()`. */
export type QQSecretLookupFn = (secretKey: string) => string | undefined

/**
 * Create a live {@link QQSecretLookupFn} soft-probing `ctx.config.getSecret()`.
 *
 * @param ctx - Owning adapter plugin context.
 * @returns Dynamic secret lookup callback.
 */
export function createQQSecretLookup(ctx: Context): QQSecretLookupFn {
  return (secretKey: string) => {
    const configService = ctx.get(CONFIG_SERVICE_KEY as never, true) as
      | Pick<ConfigService, 'getSecret'>
      | undefined
    return configService?.getSecret(secretKey)
  }
}

function createMissingSecretError(refLabel: string): ElysiaError {
  return new ElysiaError({
    code: ConfigErrorCode.SECRET_NOT_FOUND,
    domain: ErrorDomain.CONFIG,
    message: `QQ secret (${refLabel}) is not available`,
    httpStatus: HTTP_STATUS_INTERNAL_ERROR,
    retryable: false,
  })
}

/**
 * Resolve a QQ secret string via exact secret/env placeholder reference or literal value.
 *
 * @param ctx - Owning plugin context used to soft-probe `ctx.config.getSecret()`.
 * @param configuredSecret - Configured `secret` field (may be a secret/env placeholder).
 * @param secretLookup - Optional override lookup function for deterministic tests.
 * @returns Non-empty resolved secret string.
 * @throws {ElysiaError} With `CONFIG_SECRET_NOT_FOUND` (500) when unavailable.
 */
export function resolveQQSecret(
  ctx: Context,
  configuredSecret: string,
  secretLookup?: QQSecretLookupFn,
): string {
  const secretRef = parseExactSecretReference(configuredSecret)
  if (!secretRef) {
    const trimmed = configuredSecret.trim()
    if (trimmed.length === 0) {
      throw createMissingSecretError(DEFAULT_SECRET_REF_LABEL)
    }
    return trimmed
  }
  const lookup = secretLookup ?? createQQSecretLookup(ctx)
  const resolved =
    secretRef.source === SECRET_REF_SOURCE_STORE
      ? lookup(secretRef.key)
      : process.env[secretRef.key]
  const trimmed = resolved?.trim()
  if (!isNonEmptyString(trimmed)) {
    throw createMissingSecretError(`${secretRef.source}:${secretRef.key}`)
  }
  return trimmed
}

/**
 * Best-effort collect known QQ secrets and ephemeral tokens strictly for redaction scrubbing.
 */
export function collectQQSecretsForScrubbing(
  ctx: Context,
  config: QQConfig,
  extraSecrets: readonly (string | undefined)[] = [],
  secretLookup?: QQSecretLookupFn,
): readonly string[] {
  const candidates: Array<string | undefined> = [...extraSecrets]
  try {
    candidates.push(resolveQQSecret(ctx, config.secret, secretLookup))
  } catch {
    // Unresolved secrets cannot appear in outbound/error strings.
  }
  return candidates.filter(isNonEmptyString)
}

/**
 * Scrub QQ credentials, `QQBot` / `Bearer` tokens, and URL userinfo from diagnostic text.
 */
export function scrubQQSecrets(rawText: string, secrets: readonly (string | undefined)[]): string {
  let sanitized = rawText
    .replace(QQBOT_TOKEN_PATTERN, QQBOT_TOKEN_REPLACEMENT)
    .replace(BEARER_TOKEN_PATTERN, BEARER_TOKEN_REPLACEMENT)
    .replace(URL_USERINFO_PATTERN, URL_USERINFO_REPLACEMENT)
  for (const secret of secrets) {
    if (isNonEmptyString(secret)) {
      sanitized = sanitized.replaceAll(secret, REDACTED_MARKER)
    }
  }
  return sanitized
}

/**
 * Sanitize an error message or thrown value so secrets never leak into logs or thrown errors.
 */
export function sanitizeQQErrorMessage(
  rawMessage: string,
  secrets: readonly (string | undefined)[],
): string {
  return scrubQQSecrets(rawMessage, secrets)
}

/**
 * Clone and sanitize an arbitrary thrown error without leaking QQ secrets in `message` or `stack`.
 */
export function sanitizeQQError(error: unknown, secrets: readonly (string | undefined)[]): unknown {
  if (error instanceof Error) {
    const safeMessage = scrubQQSecrets(error.message, secrets)
    const safeCause = error.cause !== undefined ? sanitizeQQError(error.cause, secrets) : undefined
    const cloned = new Error(
      safeMessage,
      safeCause !== undefined ? { cause: safeCause } : undefined,
    )
    cloned.name = error.name
    if (error.stack !== undefined) {
      cloned.stack = scrubQQSecrets(error.stack, secrets)
    }
    return cloned
  }
  if (typeof error === 'string') return scrubQQSecrets(error, secrets)
  if (typeof error === 'object' && error !== null) {
    try {
      return scrubQQSecrets(JSON.stringify(error), secrets)
    } catch {
      return scrubQQSecrets(String(error), secrets)
    }
  }
  return error
}
