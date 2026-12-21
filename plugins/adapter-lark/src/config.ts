/**
 * Synchronous Zod v4 configuration schema, capability baseline, dynamic secret resolution
 * (`ctx.config.getSecret()`), and secret scrubbing utilities for `@elysia-ai/plugin-adapter-lark`.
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

const KIBIBYTE = 1024
const MEBIBYTE = KIBIBYTE * KIBIBYTE
const MIN_NON_EMPTY_LENGTH = 1
const MIN_PORT = 0
const MAX_PORT = 65_535
const MIN_WEBHOOK_BODY_BYTES = KIBIBYTE
const MAX_WEBHOOK_BODY_BYTES = 16 * MEBIBYTE
const MIN_EVENT_DEDUPE_CAPACITY = 16
const MAX_EVENT_DEDUPE_CAPACITY = 100_000
const MIN_EVENT_DEDUPE_TTL_MS = 1_000
const MIN_HEARTBEAT_MS = 50
const MIN_EDIT_INTERVAL_MS = 0
const MAX_EDIT_INTERVAL_MS = 10_000
const MIN_REFRESH_SKEW_MS = 1_000
const MIN_REQUEST_TIMEOUT_MS = 50
const MAX_CARD_ACK_WAIT_MS = 2_500
const HTTP_STATUS_INTERNAL_ERROR = 500
const LARK_HARD_MAX_TEXT_LENGTH = 10_000
const LARK_SAFE_CHUNK_LENGTH = 3_500
const LARK_RECOMMENDED_RATE_PER_SEC = 5
const ALLOWED_HTTP_PROTOCOLS: ReadonlySet<string> = new Set(['http:', 'https:'])
const ALLOWED_WS_PROTOCOLS: ReadonlySet<string> = new Set(['ws:', 'wss:'])
const LOOPBACK_BIND_HOSTS: ReadonlySet<string> = new Set(['127.0.0.1', 'localhost', '::1', '[::1]'])
const BEARER_TOKEN_PATTERN = /\bBearer\s+[A-Za-z0-9._~+/-]+=*/gi
const URL_USERINFO_PATTERN = /(https?:\/\/|wss?:\/\/)([^/\s@]+)@/gi
const REDACTED_MARKER = '***'
const CONFIG_SERVICE_KEY = 'config'
const INSECURE_LOCAL_WEBUI_MOUNT_ERROR =
  '复用 WebUI 端口挂载 Webhook 时不能开启本机免密模式，请配置加密密钥或校验令牌，或改为独立本机端口监听'
const INSECURE_LOCAL_NON_LOOPBACK_ERROR =
  '仅当 Webhook 监听地址为本机回环地址（127.0.0.1、::1 或 localhost）时才允许开启本机免密模式'
const WEBHOOK_CREDENTIAL_REQUIRED_ERROR =
  '飞书 Webhook 模式需要配置加密密钥（Encrypt Key）或校验令牌（Verification Token）'
const API_BASE_URL_PROTOCOL_ERROR = '飞书接口地址必须使用 http:// 或 https:// 协议'
const WS_ENDPOINT_PROTOCOL_ERROR = '飞书长连接地址必须使用 ws:// 或 wss:// 协议'
const APP_SECRET_REQUIRED_ERROR = '请填写飞书应用密钥（App Secret）'

/** Canonical platform identifier registered with `ctx.protocol`. */
export const LARK_PLATFORM = 'lark' as const

/** Default Feishu/Lark Open Platform REST API origin. */
export const DEFAULT_LARK_API_BASE_URL = 'https://open.feishu.cn'

/** Default webhook HTTP bind host. */
export const DEFAULT_LARK_WEBHOOK_HOST = '127.0.0.1'

/** Default webhook HTTP bind port (`0` selects an ephemeral OS port). */
export const DEFAULT_LARK_WEBHOOK_PORT = 8088

/** Default webhook HTTP route path. */
export const DEFAULT_LARK_WEBHOOK_PATH = '/lark/webhook'

/** Default maximum HTTP webhook body size (`1 MiB`). */
export const DEFAULT_LARK_WEBHOOK_MAX_BODY_BYTES = MEBIBYTE

/** Default bounded LRU capacity for `event_id` replay deduplication. */
export const DEFAULT_LARK_EVENT_DEDUPE_CAPACITY = 2_048

/** Default TTL in milliseconds for `event_id` deduplication entries (`5` minutes). */
export const DEFAULT_LARK_EVENT_DEDUPE_TTL_MS = 300_000

/** Default long-connection WebSocket heartbeat interval (`30s`). */
export const DEFAULT_LARK_WS_HEARTBEAT_INTERVAL_MS = 30_000

/** Default long-connection WebSocket pong timeout (`10s`). */
export const DEFAULT_LARK_WS_HEARTBEAT_TIMEOUT_MS = 10_000

/** Default minimum interval between throttled interactive card streaming edits (`400ms`). */
export const DEFAULT_LARK_STREAMING_EDIT_INTERVAL_MS = 400

/** Default proactive refresh window before `tenant_access_token` expiry (`5` minutes). */
export const DEFAULT_LARK_TOKEN_REFRESH_SKEW_MS = 300_000

/** Default Lark HTTP API request timeout (`15s`). */
export const DEFAULT_LARK_REQUEST_TIMEOUT_MS = 15_000

/** Default synchronous grace window waiting for `replyInteraction` during card callbacks (`150ms`). */
export const DEFAULT_LARK_CARD_ACK_WAIT_MS = 150

/** Default cache TTL in milliseconds for enterprise group role/manager snapshots (`5` minutes). */
export const DEFAULT_LARK_CHAT_ROLE_CACHE_TTL_MS = 300_000

/**
 * Supported Lark/Feishu inbound transport modes (`as const` replacing TS `enum`).
 */
export const LarkMode = {
  WEBHOOK: 'webhook',
  WS: 'ws',
} as const

/** Union of all valid {@link LarkMode} string literals. */
export type LarkMode = (typeof LarkMode)[keyof typeof LarkMode]

/**
 * Authoritative 6-dimension capability baseline for Lark/Feishu bots (aligned with `413` §4.4).
 */
export const LARK_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: true,
  minEditIntervalMs: DEFAULT_LARK_STREAMING_EDIT_INTERVAL_MS,
  nativeQuote: true,
  nativeThread: true,
  nativeButtons: true,
  nativeMarkdown: true,
  maxTextLength: LARK_HARD_MAX_TEXT_LENGTH,
  safeChunkLength: LARK_SAFE_CHUNK_LENGTH,
  recommendedRatePerSec: LARK_RECOMMENDED_RATE_PER_SEC,
})

function hasAllowedProtocol(rawUrl: string, allowed: ReadonlySet<string>): boolean {
  try {
    return allowed.has(new URL(rawUrl).protocol)
  } catch {
    return false
  }
}

function hasNonEmptyCredential(value: string | undefined): boolean {
  return value !== undefined && value.trim().length > 0
}

/**
 * Determine whether a webhook listener bind host targets only the local loopback interface.
 *
 * @param host - Configured webhook bind host string.
 * @returns `true` when `host` is `127.0.0.1`, `::1`, `[::1]`, or `localhost` (case-insensitive).
 */
export function isLoopbackBindHost(host: string): boolean {
  return LOOPBACK_BIND_HOSTS.has(host.trim().toLowerCase())
}

function validateLarkWebhookSecurity(
  value: {
    readonly mode: LarkMode
    readonly encryptKey?: string
    readonly verificationToken?: string
    readonly allowInsecureLocalOnly: boolean
    readonly webhook: { readonly host: string; readonly mountOnWebui: boolean }
  },
  issueCtx: z.RefinementCtx,
): void {
  const isLoopbackHost = isLoopbackBindHost(value.webhook.host)
  if (value.allowInsecureLocalOnly && value.webhook.mountOnWebui) {
    issueCtx.addIssue({
      code: 'custom',
      path: ['allowInsecureLocalOnly'],
      message: INSECURE_LOCAL_WEBUI_MOUNT_ERROR,
    })
  }
  if (value.allowInsecureLocalOnly && !value.webhook.mountOnWebui && !isLoopbackHost) {
    issueCtx.addIssue({
      code: 'custom',
      path: ['allowInsecureLocalOnly'],
      message: INSECURE_LOCAL_NON_LOOPBACK_ERROR,
    })
  }
  if (value.mode !== LarkMode.WEBHOOK) return
  const hasWebhookCredential =
    hasNonEmptyCredential(value.encryptKey) || hasNonEmptyCredential(value.verificationToken)
  const isStandaloneLoopbackInsecure =
    value.allowInsecureLocalOnly && !value.webhook.mountOnWebui && isLoopbackHost
  if (!hasWebhookCredential && !isStandaloneLoopbackInsecure) {
    issueCtx.addIssue({
      code: 'custom',
      path: ['encryptKey'],
      message: WEBHOOK_CREDENTIAL_REQUIRED_ERROR,
    })
  }
}

/**
 * Check whether `rawUrl` is a well-formed `http://` or `https://` URL, rejecting
 * dangerous schemes such as `javascript:` or `data:`.
 *
 * @param rawUrl - Candidate URL string.
 * @returns `true` when `rawUrl` uses `http:` or `https:`.
 */
export function isSafeHttpUrl(rawUrl: string): boolean {
  return hasAllowedProtocol(rawUrl, ALLOWED_HTTP_PROTOCOLS)
}

/**
 * Zod v4 schema for Lark HTTP webhook listener configuration.
 */
export const LarkWebhookConfigSchema = z
  .object({
    host: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .default(DEFAULT_LARK_WEBHOOK_HOST)
      .meta({ title: '监听地址' }),
    port: z
      .number()
      .int()
      .min(MIN_PORT)
      .max(MAX_PORT)
      .default(DEFAULT_LARK_WEBHOOK_PORT)
      .meta({ title: '监听端口' }),
    path: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .default(DEFAULT_LARK_WEBHOOK_PATH)
      .meta({ title: '回调路径' }),
    mountOnWebui: z.boolean().default(false).meta({ title: '复用 WebUI 端口挂载' }),
    maxBodyBytes: z
      .number()
      .int()
      .min(MIN_WEBHOOK_BODY_BYTES)
      .max(MAX_WEBHOOK_BODY_BYTES)
      .default(DEFAULT_LARK_WEBHOOK_MAX_BODY_BYTES)
      .meta({ title: '最大请求体大小', unit: 'bytes' }),
    eventDedupeCapacity: z
      .number()
      .int()
      .min(MIN_EVENT_DEDUPE_CAPACITY)
      .max(MAX_EVENT_DEDUPE_CAPACITY)
      .default(DEFAULT_LARK_EVENT_DEDUPE_CAPACITY)
      .meta({ title: '事件去重缓存容量' }),
    eventDedupeTtlMs: z
      .number()
      .int()
      .min(MIN_EVENT_DEDUPE_TTL_MS)
      .default(DEFAULT_LARK_EVENT_DEDUPE_TTL_MS)
      .meta({ title: '事件去重保留时长', unit: 'ms' }),
  })
  .strict()

/**
 * Zod v4 schema for Lark long-connection WebSocket heartbeat settings.
 */
export const LarkWsConfigSchema = z
  .object({
    heartbeatIntervalMs: z
      .number()
      .int()
      .min(MIN_HEARTBEAT_MS)
      .default(DEFAULT_LARK_WS_HEARTBEAT_INTERVAL_MS)
      .meta({ title: '心跳发送间隔', unit: 'ms' }),
    heartbeatTimeoutMs: z
      .number()
      .int()
      .min(MIN_HEARTBEAT_MS)
      .default(DEFAULT_LARK_WS_HEARTBEAT_TIMEOUT_MS)
      .meta({ title: '心跳响应超时', unit: 'ms' }),
  })
  .strict()

/**
 * Zod v4 schema for interactive card streaming edit throttling settings.
 */
export const LarkStreamingConfigSchema = z
  .object({
    minEditIntervalMs: z
      .number()
      .int()
      .min(MIN_EDIT_INTERVAL_MS)
      .max(MAX_EDIT_INTERVAL_MS)
      .default(DEFAULT_LARK_STREAMING_EDIT_INTERVAL_MS)
      .meta({ title: '卡片编辑最小间隔', unit: 'ms' }),
    useInteractiveCardForStreaming: z
      .boolean()
      .default(true)
      .meta({ title: '使用交互式卡片流式输出' }),
  })
  .strict()

/**
 * Zod v4 schema for `tenant_access_token` cache and proactive refresh settings.
 */
export const LarkTokenConfigSchema = z
  .object({
    refreshSkewMs: z
      .number()
      .int()
      .min(MIN_REFRESH_SKEW_MS)
      .default(DEFAULT_LARK_TOKEN_REFRESH_SKEW_MS)
      .meta({ title: '令牌提前刷新窗口', unit: 'ms' }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .default(DEFAULT_LARK_REQUEST_TIMEOUT_MS)
      .meta({ title: '令牌请求超时', unit: 'ms' }),
  })
  .strict()

/**
 * Zod v4 schema for enterprise group role/admin metadata normalization settings.
 */
export const LarkEnterpriseConfigSchema = z
  .object({
    syncChatRoles: z.boolean().default(false).meta({ title: '同步企业群角色信息' }),
    chatRoleCacheTtlMs: z
      .number()
      .int()
      .min(MIN_EVENT_DEDUPE_TTL_MS)
      .default(DEFAULT_LARK_CHAT_ROLE_CACHE_TTL_MS)
      .meta({ title: '群角色缓存有效期', unit: 'ms' }),
  })
  .strict()

/**
 * Complete synchronous Zod v4 configuration schema for `@elysia-ai/plugin-adapter-lark`.
 *
 * Uses `.prefault({})` on all nested objects per Zod v4 conventions and marks
 * `appSecret`, `encryptKey`, and `verificationToken` with `.meta({ secret: true })`.
 */
export const LarkConfigSchema = z
  .object({
    mode: z.enum([LarkMode.WEBHOOK, LarkMode.WS]).default(LarkMode.WS).meta({
      title: '事件订阅模式',
      description: '长连接 (ws) 无需公网回调域名（推荐）；webhook 适用于传统 HTTP 回调',
      widget: 'segmented',
      group: 'connection',
    }),
    appId: z.string().trim().min(MIN_NON_EMPTY_LENGTH).meta({
      title: '飞书 App ID',
      description: '飞书开放平台应用凭证中的 App ID（以 cli_ 开头）',
      placeholder: 'cli_xxxxxxxxxxxx',
      group: 'connection',
    }),
    botId: z.string().trim().min(MIN_NON_EMPTY_LENGTH).optional().meta({
      title: '机器人 Open ID (可选)',
      description: '留空时启动后自动获取',
      group: 'connection',
      advanced: true,
    }),
    appSecret: z.string().min(MIN_NON_EMPTY_LENGTH).meta({
      title: '飞书 App Secret',
      secret: true,
      secretKeyHint: 'lark_app_secret',
      group: 'connection',
    }),
    encryptKey: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .optional()
      .meta({
        title: '加密密钥 (Encrypt Key)',
        description: 'Webhook 模式下启用事件加密与验签时填写',
        secret: true,
        secretKeyHint: 'lark_encrypt_key',
        group: 'transport',
        visibleWhen: { field: 'mode', op: 'eq', value: LarkMode.WEBHOOK },
      }),
    verificationToken: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .optional()
      .meta({
        title: '校验令牌 (Verification Token)',
        secret: true,
        secretKeyHint: 'lark_verification_token',
        group: 'transport',
        visibleWhen: { field: 'mode', op: 'eq', value: LarkMode.WEBHOOK },
      }),
    allowInsecureLocalOnly: z
      .boolean()
      .default(false)
      .meta({
        title: '允许本机回环免验签（仅开发）',
        group: 'transport',
        advanced: true,
        visibleWhen: { field: 'mode', op: 'eq', value: LarkMode.WEBHOOK },
      }),
    apiBaseUrl: z
      .url()
      .refine((value) => hasAllowedProtocol(value, ALLOWED_HTTP_PROTOCOLS), {
        message: API_BASE_URL_PROTOCOL_ERROR,
      })
      .default(DEFAULT_LARK_API_BASE_URL)
      .meta({
        title: '开放平台 API 根地址',
        description:
          '飞书国内版为 https://open.feishu.cn；国际版 Lark 可填 https://open.larksuite.com',
        group: 'connection',
        advanced: true,
      }),
    wsEndpoint: z
      .url()
      .refine((value) => hasAllowedProtocol(value, ALLOWED_WS_PROTOCOLS), {
        message: WS_ENDPOINT_PROTOCOL_ERROR,
      })
      .optional()
      .meta({
        title: '自定义 WS 长连接地址',
        group: 'transport',
        advanced: true,
        visibleWhen: { field: 'mode', op: 'eq', value: LarkMode.WS },
      }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .default(DEFAULT_LARK_REQUEST_TIMEOUT_MS)
      .meta({
        title: 'API 请求超时',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    cardAckWaitMs: z
      .number()
      .int()
      .min(0)
      .max(MAX_CARD_ACK_WAIT_MS)
      .default(DEFAULT_LARK_CARD_ACK_WAIT_MS)
      .meta({
        title: '交互式卡片回调等待时长',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    webhook: LarkWebhookConfigSchema.prefault({}).meta({
      title: 'Webhook 监听配置',
      group: 'transport',
      visibleWhen: { field: 'mode', op: 'eq', value: LarkMode.WEBHOOK },
    }),
    ws: LarkWsConfigSchema.prefault({}).meta({
      title: 'WS 长连接心跳配置',
      group: 'transport',
      visibleWhen: { field: 'mode', op: 'eq', value: LarkMode.WS },
    }),
    streaming: LarkStreamingConfigSchema.prefault({}).meta({
      title: '卡片流式更新节流',
      group: 'advanced',
      advanced: true,
    }),
    token: LarkTokenConfigSchema.prefault({}).meta({
      title: 'Tenant Access Token 刷新策略',
      group: 'advanced',
      advanced: true,
    }),
    enterprise: LarkEnterpriseConfigSchema.prefault({}).meta({
      title: '企业群角色同步',
      group: 'advanced',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: '飞书 / Lark 开放平台适配器配置',
    uiGroups: [
      {
        id: 'connection',
        title: '应用凭证与接入模式',
      },
      {
        id: 'transport',
        title: '传输通道参数',
      },
      {
        id: 'advanced',
        title: '卡片流式与企业权限',
        collapsed: true,
      },
    ],
  })
  .superRefine((value, issueCtx) => {
    if (!hasNonEmptyCredential(value.appSecret)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['appSecret'],
        message: APP_SECRET_REQUIRED_ERROR,
      })
    }
    validateLarkWebhookSecurity(value, issueCtx)
  })

/** Resolved Lark webhook listener configuration type. */
export type LarkWebhookConfig = z.infer<typeof LarkWebhookConfigSchema>

/** Resolved Lark WebSocket heartbeat configuration type. */
export type LarkWsConfig = z.infer<typeof LarkWsConfigSchema>

/** Resolved Lark streaming card update configuration type. */
export type LarkStreamingConfig = z.infer<typeof LarkStreamingConfigSchema>

/** Resolved Lark tenant access token configuration type. */
export type LarkTokenConfig = z.infer<typeof LarkTokenConfigSchema>

/** Resolved Lark enterprise group role configuration type. */
export type LarkEnterpriseConfig = z.infer<typeof LarkEnterpriseConfigSchema>

/** Resolved validated configuration type for `@elysia-ai/plugin-adapter-lark`. */
export type LarkConfig = z.infer<typeof LarkConfigSchema>

/** Raw input configuration type accepted by {@link LarkConfigSchema}. */
export type LarkConfigInput = z.input<typeof LarkConfigSchema>

/** Dynamic secret lookup callback backed by `ctx.config.getSecret()`. */
export type LarkSecretLookupFn = (secretKey: string) => string | undefined

/**
 * Create a live {@link LarkSecretLookupFn} soft-probing `ctx.config.getSecret()`.
 *
 * @param ctx - Owning adapter plugin context.
 * @returns Dynamic secret lookup callback.
 */
export function createLarkSecretLookup(ctx: Context): LarkSecretLookupFn {
  return (secretKey: string) => {
    const configService = ctx.get(CONFIG_SERVICE_KEY as never, true) as
      | Pick<ConfigService, 'getSecret'>
      | undefined
    return configService?.getSecret(secretKey)
  }
}

function createMissingSecretError(fieldName: string, refLabel: string): ElysiaError {
  return new ElysiaError({
    code: ConfigErrorCode.SECRET_NOT_FOUND,
    domain: ErrorDomain.CONFIG,
    message: `Lark secret "${fieldName}" (${refLabel}) is not available`,
    httpStatus: HTTP_STATUS_INTERNAL_ERROR,
    retryable: false,
  })
}

function resolveOptionalSecretField(
  fieldName: string,
  rawValue: string | undefined,
  getSecret: LarkSecretLookupFn,
): string | undefined {
  if (rawValue === undefined) return undefined
  const secretRef = parseExactSecretReference(rawValue)
  if (!secretRef) {
    const trimmed = rawValue.trim()
    return trimmed.length > 0 ? trimmed : undefined
  }

  const resolved =
    secretRef.source === 'secret' ? getSecret(secretRef.key) : process.env[secretRef.key]
  const trimmed = resolved?.trim()
  if (trimmed === undefined || trimmed.length === 0) {
    throw createMissingSecretError(fieldName, `${secretRef.source}:${secretRef.key}`)
  }
  return trimmed
}

/**
 * Dynamically resolve the Lark `appSecret` via `${secret:...}` / `${env:...}` or pre-resolved value.
 *
 * @param config - Validated {@link LarkConfig}.
 * @param getSecret - Dynamic secret lookup callback.
 * @returns Non-empty resolved `appSecret`.
 * @throws {ElysiaError} With `CONFIG_SECRET_NOT_FOUND` (500) if unavailable.
 */
export function resolveLarkAppSecret(config: LarkConfig, getSecret: LarkSecretLookupFn): string {
  const resolved = resolveOptionalSecretField('appSecret', config.appSecret, getSecret)
  if (resolved === undefined) {
    throw createMissingSecretError('appSecret', 'appSecret')
  }
  return resolved
}

/**
 * Dynamically resolve the optional Lark webhook `encryptKey`.
 *
 * @param config - Validated {@link LarkConfig}.
 * @param getSecret - Dynamic secret lookup callback.
 * @returns Resolved `encryptKey`, or `undefined` when unconfigured.
 */
export function resolveLarkEncryptKey(
  config: LarkConfig,
  getSecret: LarkSecretLookupFn,
): string | undefined {
  return resolveOptionalSecretField('encryptKey', config.encryptKey, getSecret)
}

/**
 * Dynamically resolve the optional Lark webhook `verificationToken`.
 *
 * @param config - Validated {@link LarkConfig}.
 * @param getSecret - Dynamic secret lookup callback.
 * @returns Resolved `verificationToken`, or `undefined` when unconfigured.
 */
export function resolveLarkVerificationToken(
  config: LarkConfig,
  getSecret: LarkSecretLookupFn,
): string | undefined {
  return resolveOptionalSecretField('verificationToken', config.verificationToken, getSecret)
}

/**
 * Collect currently resolvable Lark secret strings (best-effort) strictly for redaction scrubbing.
 *
 * @param config - Validated {@link LarkConfig}.
 * @param getSecret - Dynamic secret lookup callback.
 * @param extraSecrets - Additional ephemeral tokens (such as active `tenant_access_token`).
 * @returns Non-empty secret strings to scrub from diagnostic text.
 */
export function collectLarkSecretsForScrubbing(
  config: LarkConfig,
  getSecret: LarkSecretLookupFn,
  extraSecrets: readonly (string | undefined)[] = [],
): readonly string[] {
  const candidates: Array<string | undefined> = [...extraSecrets]
  const resolvers = [
    () => resolveLarkAppSecret(config, getSecret),
    () => resolveLarkEncryptKey(config, getSecret),
    () => resolveLarkVerificationToken(config, getSecret),
  ]
  for (const resolveFn of resolvers) {
    try {
      candidates.push(resolveFn())
    } catch {
      // Missing optional/unavailable secret cannot leak if unresolved.
    }
  }
  return candidates.filter((item): item is string => item !== undefined && item.length > 0)
}

/**
 * Scrub all known Lark credentials, URL userinfo, and `Bearer` tokens from diagnostic text.
 *
 * @param rawText - Candidate diagnostic string.
 * @param secrets - Sensitive secret values to erase.
 * @returns Redacted string guaranteed not to expose listed secrets.
 */
export function scrubLarkSecrets(
  rawText: string,
  secrets: readonly (string | undefined)[],
): string {
  let sanitized = rawText
    .replace(BEARER_TOKEN_PATTERN, `Bearer ${REDACTED_MARKER}`)
    .replace(URL_USERINFO_PATTERN, `$1${REDACTED_MARKER}@`)
  for (const secret of secrets) {
    if (secret !== undefined && secret.length > 0) {
      sanitized = sanitized.replaceAll(secret, REDACTED_MARKER)
    }
  }
  return sanitized
}

/**
 * Clone and sanitize an arbitrary thrown error (including `AbortError` / `DOMException`)
 * so caller-aborted or upstream exceptions never leak Lark secrets in `message` or `stack`.
 *
 * @param error - Original thrown error or abort reason.
 * @param secrets - Sensitive secret values to erase.
 * @returns Sanitized error preserving `name` when `error` is an `Error` instance.
 */
export function sanitizeLarkError(
  error: unknown,
  secrets: readonly (string | undefined)[],
): unknown {
  if (error instanceof Error) {
    const safeMessage = scrubLarkSecrets(error.message, secrets)
    const safeCause =
      error.cause !== undefined ? sanitizeLarkError(error.cause, secrets) : undefined
    const cloned = new Error(
      safeMessage,
      safeCause !== undefined ? { cause: safeCause } : undefined,
    )
    cloned.name = error.name
    if (error.stack !== undefined) {
      cloned.stack = scrubLarkSecrets(error.stack, secrets)
    }
    return cloned
  }
  if (typeof error === 'string') return scrubLarkSecrets(error, secrets)
  if (typeof error === 'object' && error !== null) {
    try {
      return scrubLarkSecrets(JSON.stringify(error), secrets)
    } catch {
      return scrubLarkSecrets(String(error), secrets)
    }
  }
  return error
}
