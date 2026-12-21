/**
 * Synchronous Zod v4 configuration schema, dynamic `ctx.config.getSecret()` token
 * resolution, secret scrubbing, and capability builder for `@elysia-ai/plugin-adapter-discord`.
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
import {
  DISCORD_CAPABILITIES,
  DISCORD_DEFAULT_API_BASE_URL,
  DISCORD_DEFAULT_INTENTS,
  DISCORD_DEFAULT_INVALID_SESSION_MAX_MS,
  DISCORD_DEFAULT_INVALID_SESSION_MIN_MS,
  DISCORD_DEFAULT_MAX_RATE_LIMIT_RETRIES,
  DISCORD_DEFAULT_MAX_RETRY_AFTER_MS,
  DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS,
  DISCORD_DEFAULT_REQUEST_TIMEOUT_MS,
  DISCORD_DEFAULT_RETRY_AFTER_MS,
  DiscordApplicationCommandOptionType,
  DiscordGatewayIntent,
} from './constants.ts'
import type {
  DiscordSlashCommandDefinition,
  DiscordSlashCommandOptionDefinition,
  SecretLookupFn,
} from './types.ts'

const CONFIG_SERVICE_KEY = 'config' as const
const HTTP_STATUS_INTERNAL_ERROR = 500
const MIN_REQUEST_TIMEOUT_MS = 100
const MAX_RATE_LIMIT_RETRIES = 10
const MIN_RETRY_AFTER_MS = 1
const MAX_STREAMING_EDIT_INTERVAL_MS = 10_000
const MAX_SLASH_NAME_LENGTH = 32
const MAX_SLASH_DESCRIPTION_LENGTH = 100
const SLASH_NAME_PATTERN = /^[a-z0-9_-]{1,32}$/
const REDACTED_MARKER = '***'
const BOT_AUTH_HEADER_PATTERN = /\bBot\s+[A-Za-z0-9._-]{8,}/g
const DISCORD_PATH_TOKEN_PATTERN = /(\/(?:interactions|webhooks)\/[^/\s]+\/)([^/\s?]+)/g
const ALLOWED_HTTP_PROTOCOLS: readonly string[] = ['http:', 'https:']
const ALLOWED_WS_PROTOCOLS: readonly string[] = ['ws:', 'wss:']
const SLASH_NAME_ERROR_MESSAGE = '指令名称只能包含 1-32 位小写字母、数字、短横线或下划线'
const GATEWAY_URL_PROTOCOL_ERROR = 'Discord 网关地址必须使用 ws:// 或 wss:// 协议'
const SHARD_RANGE_ERROR = '当前分片编号必须小于总分片数'
const SESSION_DELAY_RANGE_ERROR = '最大重连等待时间不能小于最小重连等待时间'
const TOKEN_REQUIRED_ERROR = '请填写 Discord 机器人令牌（Bot Token）'
const API_BASE_URL_PROTOCOL_ERROR = 'Discord 接口地址必须使用 http:// 或 https:// 协议'

/** Automatic component interaction acknowledgement policies (`as const`). */
export const DiscordComponentAckMode = {
  DEFERRED_UPDATE: 'deferred_update',
  NONE: 'none',
} as const

/** Union of supported {@link DiscordComponentAckMode} values. */
export type DiscordComponentAckMode =
  (typeof DiscordComponentAckMode)[keyof typeof DiscordComponentAckMode]

const VALID_OPTION_TYPE_VALUES = Object.values(DiscordApplicationCommandOptionType) as [
  DiscordApplicationCommandOptionType,
  ...DiscordApplicationCommandOptionType[],
]

/** Synchronous Zod v4 schema for a Discord Slash Command choice entry. */
export const DiscordSlashCommandChoiceSchema = z
  .object({
    name: z.string().min(1).max(MAX_SLASH_DESCRIPTION_LENGTH).meta({ title: '选项显示名称' }),
    value: z.union([z.string().min(1), z.number()]).meta({ title: '选项值' }),
  })
  .strict()

/** Synchronous Zod v4 schema for a recursive Discord Slash Command option. */
export const DiscordSlashCommandOptionSchema: z.ZodType<DiscordSlashCommandOptionDefinition> =
  z.lazy(() =>
    z
      .object({
        name: z
          .string()
          .min(1)
          .max(MAX_SLASH_NAME_LENGTH)
          .regex(SLASH_NAME_PATTERN, SLASH_NAME_ERROR_MESSAGE)
          .meta({ title: '参数名称' }),
        description: z
          .string()
          .min(1)
          .max(MAX_SLASH_DESCRIPTION_LENGTH)
          .meta({ title: '参数描述' }),
        type: z
          .union(
            VALID_OPTION_TYPE_VALUES.map((optionType) => z.literal(optionType)) as [
              z.ZodLiteral<DiscordApplicationCommandOptionType>,
              z.ZodLiteral<DiscordApplicationCommandOptionType>,
              ...z.ZodLiteral<DiscordApplicationCommandOptionType>[],
            ],
          )
          .meta({ title: '参数类型' }),
        required: z.boolean().optional().meta({ title: '是否必填' }),
        choices: z.array(DiscordSlashCommandChoiceSchema).optional().meta({ title: '预设选项' }),
        options: z.array(DiscordSlashCommandOptionSchema).optional().meta({ title: '子参数列表' }),
      })
      .strict(),
  )

/** Synchronous Zod v4 schema for a declarative Discord Slash Command definition. */
export const DiscordSlashCommandSchema: z.ZodType<DiscordSlashCommandDefinition> = z
  .object({
    name: z
      .string()
      .min(1)
      .max(MAX_SLASH_NAME_LENGTH)
      .regex(SLASH_NAME_PATTERN, SLASH_NAME_ERROR_MESSAGE)
      .meta({ title: '指令名称' }),
    description: z.string().min(1).max(MAX_SLASH_DESCRIPTION_LENGTH).meta({ title: '指令描述' }),
    options: z.array(DiscordSlashCommandOptionSchema).optional().meta({ title: '参数列表' }),
    dm_permission: z.boolean().optional().meta({ title: '允许私信调用' }),
  })
  .strict()

/** Synchronous Zod v4 schema for opt-in Discord privileged Gateway intent toggles. */
export const DiscordPrivilegedIntentsConfigSchema = z
  .object({
    messageContent: z
      .boolean()
      .default(false)
      .meta({ title: '读取消息正文权限 (Message Content)' }),
    guildMembers: z.boolean().default(false).meta({ title: '读取服务器成员列表 (Guild Members)' }),
  })
  .strict()

/** Synchronous Zod v4 schema for Discord Gateway v10 transport and heartbeat settings. */
export const DiscordGatewayConfigSchema = z
  .object({
    url: z.url().optional().meta({ title: '网关 WebSocket 地址' }),
    intents: z
      .number()
      .int()
      .nonnegative()
      .default(DISCORD_DEFAULT_INTENTS)
      .meta({ title: '网关订阅位掩码 (Intents)' }),
    privilegedIntents: DiscordPrivilegedIntentsConfigSchema.prefault({}).meta({
      title: '特权订阅意图',
    }),
    shard: z
      .tuple([z.number().int().nonnegative(), z.number().int().positive()])
      .optional()
      .meta({ title: '分片配置 [编号, 总数]' }),
    heartbeatJitterRatio: z.number().min(0).max(1).optional().meta({ title: '心跳抖动比例' }),
    invalidSessionDelayMinMs: z
      .number()
      .int()
      .nonnegative()
      .default(DISCORD_DEFAULT_INVALID_SESSION_MIN_MS)
      .meta({ title: '会话失效最小重连等待', unit: 'ms' }),
    invalidSessionDelayMaxMs: z
      .number()
      .int()
      .nonnegative()
      .default(DISCORD_DEFAULT_INVALID_SESSION_MAX_MS)
      .meta({ title: '会话失效最大重连等待', unit: 'ms' }),
    autoAckComponentMode: z
      .enum([DiscordComponentAckMode.DEFERRED_UPDATE, DiscordComponentAckMode.NONE])
      .default(DiscordComponentAckMode.DEFERRED_UPDATE)
      .meta({ title: '组件交互自动确认模式' }),
  })
  .strict()
  .superRefine((value, issueCtx) => {
    if (value.url !== undefined && !hasAllowedProtocol(value.url, ALLOWED_WS_PROTOCOLS)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['url'],
        message: GATEWAY_URL_PROTOCOL_ERROR,
      })
    }
    if (value.shard !== undefined && value.shard[0] >= value.shard[1]) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['shard'],
        message: SHARD_RANGE_ERROR,
      })
    }
    if (value.invalidSessionDelayMaxMs < value.invalidSessionDelayMinMs) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['invalidSessionDelayMaxMs'],
        message: SESSION_DELAY_RANGE_ERROR,
      })
    }
  })

/** Synchronous Zod v4 schema for Discord REST per-route rate limiting and `429` retries. */
export const DiscordRateLimitConfigSchema = z
  .object({
    maxRetries: z
      .number()
      .int()
      .nonnegative()
      .max(MAX_RATE_LIMIT_RETRIES)
      .default(DISCORD_DEFAULT_MAX_RATE_LIMIT_RETRIES)
      .meta({ title: '限流最大重试次数' }),
    defaultRetryAfterMs: z
      .number()
      .int()
      .min(MIN_RETRY_AFTER_MS)
      .default(DISCORD_DEFAULT_RETRY_AFTER_MS)
      .meta({ title: '默认重试等待时长', unit: 'ms' }),
    maxRetryAfterMs: z
      .number()
      .int()
      .min(MIN_RETRY_AFTER_MS)
      .default(DISCORD_DEFAULT_MAX_RETRY_AFTER_MS)
      .meta({ title: '最大重试等待时长', unit: 'ms' }),
  })
  .strict()

/** Synchronous Zod v4 schema for Discord in-place streaming edit throttling. */
export const DiscordStreamingConfigSchema = z
  .object({
    minEditIntervalMs: z
      .number()
      .int()
      .nonnegative()
      .max(MAX_STREAMING_EDIT_INTERVAL_MS)
      .default(DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS)
      .meta({ title: '流式消息编辑最小间隔', unit: 'ms' }),
  })
  .strict()

/**
 * Complete synchronous Zod v4 configuration schema for `@elysia-ai/plugin-adapter-discord`.
 *
 * Uses `.prefault({})` on all nested config sections per Zod v4 conventions and annotates
 * `token` with `.meta({ secret: true })` for redaction and strict-secret enforcement.
 */
export const DiscordConfigSchema = z
  .object({
    token: z.string().min(1).meta({
      title: '机器人令牌 (Bot Token)',
      description: '在 Discord 开发者后台创建的机器人令牌',
      secret: true,
      secretKeyHint: 'discord_bot_token',
      group: 'connection',
    }),
    applicationId: z.string().min(1).optional().meta({
      title: '应用 ID (Application ID)',
      description: '注册斜杠命令所需的应用 ID；留空时连接后自动获取',
      group: 'connection',
    }),
    apiBaseUrl: z.url().default(DISCORD_DEFAULT_API_BASE_URL).meta({
      title: 'REST API 基础地址',
      group: 'connection',
      advanced: true,
    }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .default(DISCORD_DEFAULT_REQUEST_TIMEOUT_MS)
      .meta({
        title: 'REST 请求超时',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    slashCommands: z.array(DiscordSlashCommandSchema).default([]).meta({
      title: '声明式斜杠命令列表',
      description: '启动后自动同步到 Discord 的斜杠命令',
      group: 'commands',
    }),
    slashCommandGuildIds: z.array(z.string().min(1)).default([]).meta({
      title: '斜杠命令限定服务器 ID',
      description: '留空注册为全局命令；填写测试服务器 ID 可立即生效',
      group: 'commands',
    }),
    gateway: DiscordGatewayConfigSchema.prefault({}).meta({
      title: 'Gateway WebSocket 与 Intents',
      group: 'advanced',
      advanced: true,
    }),
    rateLimit: DiscordRateLimitConfigSchema.prefault({}).meta({
      title: 'REST 限流与 429 重试',
      group: 'advanced',
      advanced: true,
    }),
    streaming: DiscordStreamingConfigSchema.prefault({}).meta({
      title: '流式消息编辑节流',
      group: 'advanced',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: 'Discord 协议适配器配置',
    uiGroups: [
      { id: 'connection', title: '令牌与基础连接' },
      {
        id: 'commands',
        title: '斜杠命令同步',
        collapsed: true,
      },
      {
        id: 'advanced',
        title: 'Gateway 与限流参数',
        description: '权限、分片与消息编辑频率',
        collapsed: true,
      },
    ],
  })
  .superRefine((value, issueCtx) => {
    if (value.token.trim().length === 0) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['token'],
        message: TOKEN_REQUIRED_ERROR,
      })
    }
    if (!hasAllowedProtocol(value.apiBaseUrl, ALLOWED_HTTP_PROTOCOLS)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['apiBaseUrl'],
        message: API_BASE_URL_PROTOCOL_ERROR,
      })
    }
  })

/** Resolved opt-in Discord privileged Gateway intent toggles. */
export type DiscordPrivilegedIntentsConfig = z.infer<typeof DiscordPrivilegedIntentsConfigSchema>

/** Resolved Discord Gateway configuration type. */
export type DiscordGatewayConfig = z.infer<typeof DiscordGatewayConfigSchema>

/** Resolved Discord REST rate-limit configuration type. */
export type DiscordRateLimitConfig = z.infer<typeof DiscordRateLimitConfigSchema>

/** Resolved Discord streaming configuration type. */
export type DiscordStreamingConfig = z.infer<typeof DiscordStreamingConfigSchema>

/** Resolved validated configuration type for `@elysia-ai/plugin-adapter-discord`. */
export type DiscordConfig = z.infer<typeof DiscordConfigSchema>

/** Raw input configuration accepted by {@link DiscordConfigSchema}. */
export type DiscordConfigInput = z.input<typeof DiscordConfigSchema>

function hasAllowedProtocol(rawUrl: string, allowedProtocols: readonly string[]): boolean {
  try {
    return allowedProtocols.includes(new URL(rawUrl).protocol)
  } catch {
    return false
  }
}

function createMissingSecretError(message: string): ElysiaError {
  return new ElysiaError({
    code: ConfigErrorCode.SECRET_NOT_FOUND,
    domain: ErrorDomain.CONFIG,
    message,
    httpStatus: HTTP_STATUS_INTERNAL_ERROR,
    retryable: false,
  })
}

/**
 * Create a dynamic secret lookup callback softly probing `ctx.get('config', true)`
 * without introducing a hard `inject` dependency on `config`.
 *
 * @param ctx - Owning adapter plugin {@link Context}.
 * @returns Live secret lookup callback reading from `ctx.config.getSecret()`.
 */
export function createDiscordSecretLookup(ctx: Context): SecretLookupFn {
  return (secretKey: string): string | undefined => {
    const configService = ctx.get(CONFIG_SERVICE_KEY, true) as ConfigService | undefined
    return configService?.getSecret(secretKey)
  }
}

/**
 * Dynamically resolve the active Discord Bot token for a single REST request or Gateway
 * handshake without caching plaintext credentials in long-lived adapter fields.
 *
 * Supports `${secret:key}` / `${env:VAR}` placeholders as well as Core pre-resolved `config.token`.
 *
 * @param config - Validated {@link DiscordConfig}.
 * @param getSecret - Dynamic secret lookup backed by `ctx.config.getSecret()`.
 * @returns Non-empty Discord Bot token string.
 * @throws {ElysiaError} With `CONFIG_SECRET_NOT_FOUND` (500) if missing or empty.
 */
export function resolveDiscordBotToken(config: DiscordConfig, getSecret?: SecretLookupFn): string {
  const rawToken = config.token
  const secretRef = parseExactSecretReference(rawToken)
  if (secretRef === undefined) {
    const trimmed = rawToken.trim()
    if (trimmed.length > 0) return trimmed
    throw createMissingSecretError('Discord bot token is empty')
  }

  const resolved =
    secretRef.source === 'secret' ? getSecret?.(secretRef.key) : process.env[secretRef.key]
  const trimmed = resolved?.trim()
  if (trimmed !== undefined && trimmed.length > 0) return trimmed
  throw createMissingSecretError(
    `Referenced ${secretRef.source} "${secretRef.key}" for Discord bot token is not configured`,
  )
}

/**
 * Scrub any literal bot/interaction tokens, `Bot <token>` headers, and token-bearing
 * interaction/webhook URL paths from diagnostic text so credentials never leak.
 *
 * @param rawText - Untrusted error or diagnostic message string.
 * @param secrets - Optional active secret string or list of secrets to erase verbatim.
 * @returns Sanitized string with secrets replaced by `***`.
 */
export function scrubDiscordSecret(rawText: string, secrets?: string | readonly string[]): string {
  let sanitized = rawText
    .replace(BOT_AUTH_HEADER_PATTERN, `Bot ${REDACTED_MARKER}`)
    .replace(DISCORD_PATH_TOKEN_PATTERN, `$1${REDACTED_MARKER}`)
  if (secrets === undefined) return sanitized

  const secretList = typeof secrets === 'string' ? [secrets] : secrets
  for (const secret of secretList) {
    if (secret.length > 0) {
      sanitized = sanitized.replaceAll(secret, REDACTED_MARKER)
    }
  }
  return sanitized
}

/**
 * Clone and sanitize an arbitrary thrown error (such as an `AbortError` or network
 * exception) so neither `message` nor `stack` can expose bot or interaction tokens.
 *
 * @param error - Caught unknown exception.
 * @param secrets - Active secret values to erase verbatim.
 * @returns Sanitized `Error` (preserving `DOMException` for abort reasons).
 */
export function sanitizeDiscordError(error: unknown, secrets: readonly string[]): Error {
  if (error instanceof DOMException) {
    return new DOMException(scrubDiscordSecret(error.message, secrets), error.name)
  }
  if (error instanceof Error) {
    const sanitized = new Error(scrubDiscordSecret(error.message, secrets))
    sanitized.name = error.name
    if (error.stack !== undefined) {
      sanitized.stack = scrubDiscordSecret(error.stack, secrets)
    }
    return sanitized
  }
  return new Error(scrubDiscordSecret(String(error), secrets))
}

/**
 * Resolve the effective Discord Gateway v10 intent bitmask sent in `OP 2 IDENTIFY` by
 * combining `gateway.intents` (preserving explicit integer overrides) with any opt-in
 * `gateway.privilegedIntents` toggles (`messageContent`, `guildMembers`).
 *
 * @param gateway - Resolved {@link DiscordGatewayConfig} intents and privileged toggles.
 * @returns Effective non-negative Gateway intent bitmask integer.
 */
export function resolveDiscordGatewayIntents(
  gateway: Pick<DiscordGatewayConfig, 'intents' | 'privilegedIntents'>,
): number {
  let mask = gateway.intents
  if (gateway.privilegedIntents.messageContent) {
    mask |= DiscordGatewayIntent.MESSAGE_CONTENT
  }
  if (gateway.privilegedIntents.guildMembers) {
    mask |= DiscordGatewayIntent.GUILD_MEMBERS
  }
  return mask
}

/**
 * Construct a frozen {@link BotCapabilities} snapshot reflecting configured edit throttling.
 *
 * @param minEditIntervalMs - Effective minimum streaming edit interval in milliseconds.
 * @returns Frozen Discord {@link BotCapabilities}.
 */
export function buildDiscordCapabilities(minEditIntervalMs: number): BotCapabilities {
  return Object.freeze({
    ...DISCORD_CAPABILITIES,
    minEditIntervalMs,
  })
}
