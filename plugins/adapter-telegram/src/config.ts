/**
 * Synchronous Zod v4 configuration schema, static capability baseline, dynamic
 * `ctx.config.getSecret()` resolution, and zero-leak Bot Token redaction helpers
 * for `@elysia-ai/plugin-adapter-telegram`.
 */

import {
  ConfigErrorCode,
  type ConfigService,
  ElysiaError,
  ErrorDomain,
  parseExactSecretReference,
} from '@elysia-ai/kernel'
import { type BotCapabilities, redactUrlCredentials } from '@elysia-ai/protocol'
import { z } from 'zod'
import type { SecretLookupFn } from './types.ts'

const KIBIBYTE = 1_024
const MEBIBYTE = KIBIBYTE * KIBIBYTE
const MIN_PORT = 0
const MAX_PORT = 65_535
const MIN_REQUEST_TIMEOUT_MS = 500
const MIN_POLLING_TIMEOUT_SEC = 0
const MAX_POLLING_TIMEOUT_SEC = 60
const MIN_POLLING_LIMIT = 1
const MAX_POLLING_LIMIT = 100
const MIN_BACKOFF_MS = 10
const MIN_BACKOFF_MAX_MS = 100
const MIN_RETRY_AFTER_CAP_MS = 100
const MAX_CONFIGURED_RETRIES = 10
const MIN_WEBHOOK_BODY_BYTES = KIBIBYTE
const MAX_ERROR_SANITIZE_DEPTH = 5
const HTTP_STATUS_INTERNAL_ERROR = 500
const ALLOWED_HTTP_PROTOCOLS: readonly string[] = Object.freeze(['http:', 'https:'])
const TELEGRAM_BOT_PATH_TOKEN_PATTERN = /(\/(?:file\/)?bot)([^/?#\s]+)/gi
const TELEGRAM_REDACTED_MARKER = '***'
const BOT_TOKEN_REQUIRED_ERROR = '请填写 Telegram 机器人令牌（Bot Token）'
const API_BASE_URL_PROTOCOL_ERROR = 'Telegram 接口地址必须使用 http:// 或 https:// 协议'
const WEBHOOK_SECRET_REQUIRED_ERROR = 'Telegram Webhook 模式需要填写回调校验密钥（Secret Token）'
const WEBHOOK_PUBLIC_URL_PROTOCOL_ERROR =
  'Telegram Webhook 公网地址必须使用 http:// 或 https:// 协议'

/** Canonical platform identifier registered with `ctx.protocol`. */
export const TELEGRAM_PLATFORM = 'telegram' as const

/** Default Telegram Bot API base URL. */
export const DEFAULT_TELEGRAM_API_BASE_URL = 'https://api.telegram.org'

/** Default HTTP request timeout in milliseconds (`15s`). */
export const DEFAULT_REQUEST_TIMEOUT_MS = 15_000

/** Default grace period before sending an empty fallback `answerCallbackQuery` (`2500ms`). */
export const DEFAULT_CALLBACK_ANSWER_FALLBACK_DELAY_MS = 2_500

/** Default minimum interval between streaming `editMessageText` calls (`900ms`, within `413` 800-1000ms). */
export const TELEGRAM_MIN_EDIT_INTERVAL_MS = 900

/** Hard Telegram text character limit per `sendMessage` / `editMessageText` (`4096`). */
export const TELEGRAM_MAX_TEXT_LENGTH = 4_096

/** Recommended safe chunk length for streaming projection (`3200`, aligned with `413` §4.4). */
export const TELEGRAM_SAFE_CHUNK_LENGTH = 3_200

/** Hard Telegram caption character limit for photo/audio/video/document sends (`1024`). */
export const TELEGRAM_MAX_CAPTION_LENGTH = 1_024

/** Recommended steady-state outbound rate per chat (`1 msg/s`, aligned with `413` §4.4). */
export const TELEGRAM_RECOMMENDED_RATE_PER_SEC = 1

/** Default automatic retry count when Telegram returns `429 retry_after`. */
export const DEFAULT_MAX_RETRIES = 2

/** Default maximum `retry_after` wait duration accepted for transparent auto-retry (`30s`). */
export const DEFAULT_MAX_RETRY_AFTER_MS = 30_000

/** Default long-polling timeout passed to Telegram `getUpdates` (`30s`). */
export const DEFAULT_POLLING_TIMEOUT_SEC = 30

/** Default maximum updates requested per `getUpdates` call (`100`). */
export const DEFAULT_POLLING_LIMIT = 100

/** Default exponential backoff base delay after polling failures (`1s`). */
export const DEFAULT_POLLING_BACKOFF_BASE_MS = 1_000

/** Default exponential backoff maximum delay after polling failures (`30s`). */
export const DEFAULT_POLLING_BACKOFF_MAX_MS = 30_000

/** Default Telegram `allowed_updates` subscribed in polling/webhook modes. */
export const DEFAULT_ALLOWED_UPDATES: readonly string[] = Object.freeze([
  'message',
  'edited_message',
  'callback_query',
])

/** Default bind host for standalone Telegram webhook HTTP servers. */
export const DEFAULT_WEBHOOK_HOST = '127.0.0.1'

/** Default bind port for standalone Telegram webhook HTTP servers. */
export const DEFAULT_WEBHOOK_PORT = 8_443

/** Default HTTP route path for Telegram webhook POST callbacks. */
export const DEFAULT_WEBHOOK_PATH = '/telegram/webhook'

/** Default maximum accepted webhook request body byte length (`1 MiB`). */
export const DEFAULT_WEBHOOK_MAX_BYTES = MEBIBYTE

/**
 * Supported Telegram Bot API ingress modes (`as const` union replacing TS `enum`).
 */
export const TelegramMode = {
  POLLING: 'polling',
  WEBHOOK: 'webhook',
} as const

/** Union of all valid {@link TelegramMode} string literals. */
export type TelegramMode = (typeof TelegramMode)[keyof typeof TelegramMode]

/**
 * Authoritative static capability baseline for Telegram bots (aligned with `413` §4.4).
 */
export const TELEGRAM_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: true,
  minEditIntervalMs: TELEGRAM_MIN_EDIT_INTERVAL_MS,
  nativeQuote: true,
  nativeThread: true,
  nativeButtons: true,
  nativeMarkdown: true,
  maxTextLength: TELEGRAM_MAX_TEXT_LENGTH,
  safeChunkLength: TELEGRAM_SAFE_CHUNK_LENGTH,
  recommendedRatePerSec: TELEGRAM_RECOMMENDED_RATE_PER_SEC,
})

function hasAllowedHttpProtocol(rawUrl: string): boolean {
  try {
    const parsed = new URL(rawUrl)
    return ALLOWED_HTTP_PROTOCOLS.includes(parsed.protocol)
  } catch {
    return false
  }
}

/**
 * Zod v4 schema for Telegram `getUpdates` long-polling settings.
 */
export const TelegramPollingConfigSchema = z
  .object({
    timeoutSec: z
      .number()
      .int()
      .min(MIN_POLLING_TIMEOUT_SEC)
      .max(MAX_POLLING_TIMEOUT_SEC)
      .default(DEFAULT_POLLING_TIMEOUT_SEC)
      .meta({ title: '长轮询超时', unit: 's' }),
    limit: z
      .number()
      .int()
      .min(MIN_POLLING_LIMIT)
      .max(MAX_POLLING_LIMIT)
      .default(DEFAULT_POLLING_LIMIT)
      .meta({ title: '单次拉取更新上限' }),
    allowedUpdates: z
      .array(z.string().min(1))
      .default([...DEFAULT_ALLOWED_UPDATES])
      .meta({ title: '订阅的事件类型列表' }),
    backoffBaseMs: z
      .number()
      .int()
      .min(MIN_BACKOFF_MS)
      .default(DEFAULT_POLLING_BACKOFF_BASE_MS)
      .meta({ title: '初始退避延迟', unit: 'ms' }),
    backoffMaxMs: z
      .number()
      .int()
      .min(MIN_BACKOFF_MAX_MS)
      .default(DEFAULT_POLLING_BACKOFF_MAX_MS)
      .meta({ title: '最大退避延迟', unit: 'ms' }),
    shouldDropPendingUpdates: z.boolean().default(false).meta({ title: '启动时丢弃积压更新' }),
  })
  .strict()

/**
 * Zod v4 schema for Telegram Webhook HTTP listener and `secret_token` authentication settings.
 */
export const TelegramWebhookConfigSchema = z
  .object({
    host: z.string().min(1).default(DEFAULT_WEBHOOK_HOST).meta({ title: '监听地址' }),
    port: z
      .number()
      .int()
      .min(MIN_PORT)
      .max(MAX_PORT)
      .default(DEFAULT_WEBHOOK_PORT)
      .meta({ title: '监听端口' }),
    path: z.string().min(1).default(DEFAULT_WEBHOOK_PATH).meta({ title: '回调路径' }),
    secretToken: z.string().min(1).optional().meta({
      title: 'Webhook 密钥令牌 (secret_token)',
      secret: true,
      secretKeyHint: 'telegram_webhook_secret',
    }),
    publicUrl: z.url().optional().meta({ title: 'Webhook 公网回调地址' }),
    shouldRegisterWebhook: z.boolean().default(false).meta({ title: '启动时自动注册 Webhook' }),
    maxBodyBytes: z
      .number()
      .int()
      .min(MIN_WEBHOOK_BODY_BYTES)
      .default(DEFAULT_WEBHOOK_MAX_BYTES)
      .meta({ title: '最大请求体大小', unit: 'bytes' }),
    mountOnWebui: z.boolean().default(false).meta({ title: '复用 WebUI 端口挂载' }),
  })
  .strict()

/**
 * Complete synchronous Zod v4 configuration schema for `@elysia-ai/plugin-adapter-telegram`.
 *
 * Uses `.prefault({})` on nested config objects per Zod v4 rules and marks secret
 * fields with `.meta({ secret: true })`.
 */
export const TelegramConfigSchema = z
  .object({
    mode: z.enum([TelegramMode.POLLING, TelegramMode.WEBHOOK]).default(TelegramMode.POLLING).meta({
      title: '接收模式',
      description: '长轮询 (polling) 无需公网域名；webhook 适合公网反代或挂载到 WebUI',
      widget: 'segmented',
      group: 'connection',
    }),
    botToken: z.string().min(1).meta({
      title: '机器人令牌 (Bot Token)',
      description: '向 @BotFather 申请的机器人令牌',
      secret: true,
      secretKeyHint: 'telegram_bot_token',
      group: 'connection',
    }),
    apiBaseUrl: z.url().default(DEFAULT_TELEGRAM_API_BASE_URL).meta({
      title: 'Bot API 地址',
      description: '默认使用官方地址，也可填写自建 Bot API 服务器地址',
      placeholder: 'https://api.telegram.org',
      group: 'connection',
      advanced: true,
    }),
    selfId: z.string().min(1).optional().meta({
      title: '机器人 ID (可选)',
      description: '留空时启动后自动获取',
      group: 'connection',
      advanced: true,
    }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .default(DEFAULT_REQUEST_TIMEOUT_MS)
      .meta({
        title: 'API 请求超时',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    streamingEditMinIntervalMs: z
      .number()
      .int()
      .min(0)
      .default(TELEGRAM_MIN_EDIT_INTERVAL_MS)
      .meta({
        title: '流式消息编辑最小间隔',
        description: '控制流式更新消息的频率，避免触发 Telegram 限流',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    callbackAnswerFallbackDelayMs: z
      .number()
      .int()
      .min(0)
      .default(DEFAULT_CALLBACK_ANSWER_FALLBACK_DELAY_MS)
      .meta({
        title: '内联按钮回调自动应答延迟',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    maxRetries: z
      .number()
      .int()
      .min(0)
      .max(MAX_CONFIGURED_RETRIES)
      .default(DEFAULT_MAX_RETRIES)
      .meta({
        title: '最大重试次数',
        group: 'advanced',
        advanced: true,
      }),
    maxRetryAfterMs: z
      .number()
      .int()
      .min(MIN_RETRY_AFTER_CAP_MS)
      .default(DEFAULT_MAX_RETRY_AFTER_MS)
      .meta({
        title: '限流退避上限',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    polling: TelegramPollingConfigSchema.prefault({}).meta({
      title: '长轮询参数',
      group: 'transport',
      visibleWhen: { field: 'mode', op: 'eq', value: TelegramMode.POLLING },
    }),
    webhook: TelegramWebhookConfigSchema.prefault({}).meta({
      title: 'Webhook 监听参数',
      group: 'transport',
      visibleWhen: { field: 'mode', op: 'eq', value: TelegramMode.WEBHOOK },
    }),
  })
  .strict()
  .meta({
    title: 'Telegram Bot 协议适配器配置',
    uiGroups: [
      { id: 'connection', title: '连接与令牌' },
      { id: 'transport', title: '轮询 / Webhook 传输配置' },
      {
        id: 'advanced',
        title: '流式与限流参数',
        collapsed: true,
      },
    ],
  })
  .superRefine((value, issueCtx) => {
    if (value.botToken.trim().length === 0) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['botToken'],
        message: BOT_TOKEN_REQUIRED_ERROR,
      })
    }
    if (!hasAllowedHttpProtocol(value.apiBaseUrl)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['apiBaseUrl'],
        message: API_BASE_URL_PROTOCOL_ERROR,
      })
    }
    if (
      value.mode === TelegramMode.WEBHOOK &&
      (value.webhook.secretToken === undefined || value.webhook.secretToken.trim().length === 0)
    ) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['webhook', 'secretToken'],
        message: WEBHOOK_SECRET_REQUIRED_ERROR,
      })
    }
    if (value.webhook.publicUrl !== undefined && !hasAllowedHttpProtocol(value.webhook.publicUrl)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['webhook', 'publicUrl'],
        message: WEBHOOK_PUBLIC_URL_PROTOCOL_ERROR,
      })
    }
  })

/** Resolved Telegram polling configuration type. */
export type TelegramPollingConfig = z.infer<typeof TelegramPollingConfigSchema>

/** Resolved Telegram webhook configuration type. */
export type TelegramWebhookConfig = z.infer<typeof TelegramWebhookConfigSchema>

/** Resolved validated configuration type for `@elysia-ai/plugin-adapter-telegram`. */
export type TelegramConfig = z.infer<typeof TelegramConfigSchema>

/** Raw input configuration accepted by {@link TelegramConfigSchema}. */
export type TelegramConfigInput = z.input<typeof TelegramConfigSchema>

function createMissingSecretError(message: string): ElysiaError {
  return new ElysiaError({
    code: ConfigErrorCode.SECRET_NOT_FOUND,
    domain: ErrorDomain.CONFIG,
    message,
    httpStatus: HTTP_STATUS_INTERNAL_ERROR,
    retryable: false,
  })
}

function resolveManagedSecretValue(
  rawValue: string | undefined,
  label: string,
  getSecret?: SecretLookupFn,
): string {
  if (rawValue === undefined) {
    throw createMissingSecretError(`Telegram ${label} is not configured`)
  }
  const ref = parseExactSecretReference(rawValue)
  if (ref === undefined) {
    const literal = rawValue.trim()
    if (literal.length > 0) return literal
    throw createMissingSecretError(`Telegram ${label} must not be blank`)
  }
  const resolved = (ref.source === 'secret' ? getSecret?.(ref.key) : process.env[ref.key])?.trim()
  if (resolved !== undefined && resolved.length > 0) return resolved
  throw createMissingSecretError(
    `Referenced ${ref.source} "${ref.key}" for Telegram ${label} is not configured`,
  )
}

/**
 * Dynamically resolve the active Telegram Bot Token per request without caching plaintext tokens.
 *
 * @param config - Validated {@link TelegramConfig}.
 * @param getSecret - Optional dynamic secret lookup backed by `ctx.config.getSecret()`.
 * @returns Non-empty Telegram Bot Token string.
 * @throws {ElysiaError} With `CONFIG_SECRET_NOT_FOUND` (500) if the secret cannot be resolved.
 */
export function resolveTelegramBotToken(
  config: TelegramConfig,
  getSecret?: SecretLookupFn,
): string {
  return resolveManagedSecretValue(config.botToken, 'botToken', getSecret)
}

/**
 * Dynamically resolve the active Telegram Webhook `secret_token` for request authentication.
 *
 * @param config - Validated {@link TelegramConfig}.
 * @param getSecret - Optional dynamic secret lookup backed by `ctx.config.getSecret()`.
 * @returns Non-empty webhook secret token string.
 * @throws {ElysiaError} With `CONFIG_SECRET_NOT_FOUND` (500) if the secret cannot be resolved.
 */
export function resolveTelegramWebhookSecret(
  config: TelegramConfig,
  getSecret?: SecretLookupFn,
): string {
  return resolveManagedSecretValue(config.webhook.secretToken, 'webhook.secretToken', getSecret)
}

/**
 * Create a dynamic {@link SecretLookupFn} backed by `ctx.config.getSecret()`.
 *
 * @param configService - Active `ConfigService` instance.
 * @returns Dynamic lookup function.
 */
export function createConfigSecretLookup(
  configService: Pick<ConfigService, 'getSecret'>,
): SecretLookupFn {
  return (secretKey: string) => configService.getSecret(secretKey)
}

/**
 * Redact Telegram `/bot<token>/` path segments, `/file/bot<token>/` path segments,
 * embedded URL credentials, and sensitive query parameters from a URL string.
 *
 * @param rawUrl - Candidate Telegram API URL.
 * @returns Sanitized URL safe for logs and error diagnostics.
 */
export function redactTelegramUrl(rawUrl: string): string {
  const pathRedacted = rawUrl.replace(
    TELEGRAM_BOT_PATH_TOKEN_PATTERN,
    `$1${TELEGRAM_REDACTED_MARKER}`,
  )
  return redactUrlCredentials(pathRedacted)
}

/**
 * Scrub Telegram `/bot<token>` URL segments and any known secret strings (raw and URL-encoded)
 * from arbitrary diagnostic text or error stack traces.
 *
 * @param text - Raw message or stack string.
 * @param knownSecrets - Active secret strings to scrub defensively.
 * @returns Sanitized text guaranteed free of known Bot Tokens.
 */
export function redactTelegramText(text: string, knownSecrets: readonly string[] = []): string {
  let sanitized = text.replace(TELEGRAM_BOT_PATH_TOKEN_PATTERN, `$1${TELEGRAM_REDACTED_MARKER}`)
  for (const secret of knownSecrets) {
    if (secret.length === 0) continue
    sanitized = sanitized.replaceAll(secret, TELEGRAM_REDACTED_MARKER)
    const encoded = encodeURIComponent(secret)
    if (encoded !== secret) {
      sanitized = sanitized.replaceAll(encoded, TELEGRAM_REDACTED_MARKER)
    }
  }
  return sanitized
}

/**
 * Clone an arbitrary thrown error and its `cause` chain with all Telegram Bot Token
 * occurrences scrubbed from `message` and `stack` so downstream logs never leak tokens.
 *
 * @param error - Raw caught error value.
 * @param knownSecrets - Active secret values to redact alongside `/bot<token>` paths.
 * @param depth - Internal recursion guard counter.
 * @returns Sanitized {@link Error} instance safe to attach as an `ElysiaError` cause.
 */
export function sanitizeTelegramError(
  error: unknown,
  knownSecrets: readonly string[] = [],
  depth = 0,
): Error {
  const rawMessage = error instanceof Error ? error.message : String(error)
  const sanitizedMessage = redactTelegramText(rawMessage, knownSecrets)
  const causeValue =
    error instanceof Error && error.cause !== undefined && depth < MAX_ERROR_SANITIZE_DEPTH
      ? sanitizeTelegramError(error.cause, knownSecrets, depth + 1)
      : undefined
  const sanitized = new Error(
    sanitizedMessage,
    causeValue !== undefined ? { cause: causeValue } : undefined,
  )
  if (error instanceof Error) {
    sanitized.name = error.name
    if (error.stack !== undefined) {
      sanitized.stack = redactTelegramText(error.stack, knownSecrets)
    }
  }
  return sanitized
}
