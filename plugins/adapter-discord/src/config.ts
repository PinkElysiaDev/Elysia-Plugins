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
    name: z.string().min(1).max(MAX_SLASH_DESCRIPTION_LENGTH),
    value: z.union([z.string().min(1), z.number()]),
  })
  .strict()

/** Synchronous Zod v4 schema for a recursive Discord Slash Command option. */
export const DiscordSlashCommandOptionSchema: z.ZodType<DiscordSlashCommandOptionDefinition> =
  z.lazy(() =>
    z
      .object({
        name: z.string().min(1).max(MAX_SLASH_NAME_LENGTH).regex(SLASH_NAME_PATTERN),
        description: z.string().min(1).max(MAX_SLASH_DESCRIPTION_LENGTH),
        type: z.union(
          VALID_OPTION_TYPE_VALUES.map((optionType) => z.literal(optionType)) as [
            z.ZodLiteral<DiscordApplicationCommandOptionType>,
            z.ZodLiteral<DiscordApplicationCommandOptionType>,
            ...z.ZodLiteral<DiscordApplicationCommandOptionType>[],
          ],
        ),
        required: z.boolean().optional(),
        choices: z.array(DiscordSlashCommandChoiceSchema).optional(),
        options: z.array(DiscordSlashCommandOptionSchema).optional(),
      })
      .strict(),
  )

/** Synchronous Zod v4 schema for a declarative Discord Slash Command definition. */
export const DiscordSlashCommandSchema: z.ZodType<DiscordSlashCommandDefinition> = z
  .object({
    name: z.string().min(1).max(MAX_SLASH_NAME_LENGTH).regex(SLASH_NAME_PATTERN),
    description: z.string().min(1).max(MAX_SLASH_DESCRIPTION_LENGTH),
    options: z.array(DiscordSlashCommandOptionSchema).optional(),
    dm_permission: z.boolean().optional(),
  })
  .strict()

/** Synchronous Zod v4 schema for opt-in Discord privileged Gateway intent toggles. */
export const DiscordPrivilegedIntentsConfigSchema = z
  .object({
    messageContent: z.boolean().default(false),
    guildMembers: z.boolean().default(false),
  })
  .strict()

/** Synchronous Zod v4 schema for Discord Gateway v10 transport and heartbeat settings. */
export const DiscordGatewayConfigSchema = z
  .object({
    url: z.url().optional(),
    intents: z.number().int().nonnegative().default(DISCORD_DEFAULT_INTENTS),
    privilegedIntents: DiscordPrivilegedIntentsConfigSchema.prefault({}),
    shard: z.tuple([z.number().int().nonnegative(), z.number().int().positive()]).optional(),
    heartbeatJitterRatio: z.number().min(0).max(1).optional(),
    invalidSessionDelayMinMs: z
      .number()
      .int()
      .nonnegative()
      .default(DISCORD_DEFAULT_INVALID_SESSION_MIN_MS),
    invalidSessionDelayMaxMs: z
      .number()
      .int()
      .nonnegative()
      .default(DISCORD_DEFAULT_INVALID_SESSION_MAX_MS),
    autoAckComponentMode: z
      .enum([DiscordComponentAckMode.DEFERRED_UPDATE, DiscordComponentAckMode.NONE])
      .default(DiscordComponentAckMode.DEFERRED_UPDATE),
  })
  .strict()
  .superRefine((value, issueCtx) => {
    if (value.url !== undefined && !hasAllowedProtocol(value.url, ALLOWED_WS_PROTOCOLS)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['url'],
        message: 'Discord gateway.url must use ws:// or wss:// protocol',
      })
    }
    if (value.shard !== undefined && value.shard[0] >= value.shard[1]) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['shard'],
        message: 'Discord gateway.shard[0] must be strictly less than shard[1]',
      })
    }
    if (value.invalidSessionDelayMaxMs < value.invalidSessionDelayMinMs) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['invalidSessionDelayMaxMs'],
        message: 'invalidSessionDelayMaxMs must be >= invalidSessionDelayMinMs',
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
      .default(DISCORD_DEFAULT_MAX_RATE_LIMIT_RETRIES),
    defaultRetryAfterMs: z
      .number()
      .int()
      .min(MIN_RETRY_AFTER_MS)
      .default(DISCORD_DEFAULT_RETRY_AFTER_MS),
    maxRetryAfterMs: z
      .number()
      .int()
      .min(MIN_RETRY_AFTER_MS)
      .default(DISCORD_DEFAULT_MAX_RETRY_AFTER_MS),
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
      .default(DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS),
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
      title: 'Discord Bot Token',
      description: '在 Discord Developer Portal 创建的机器人令牌',
      secret: true,
      secretKeyHint: 'discord_bot_token',
      group: 'connection',
    }),
    applicationId: z.string().min(1).optional().meta({
      title: 'Application ID',
      description: '注册斜杠命令时所需的应用 ID（留空时自动从 Ready 事件解析）',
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
      description: '启动时自动同步到 Discord 的 Application Commands',
      group: 'commands',
    }),
    slashCommandGuildIds: z.array(z.string().min(1)).default([]).meta({
      title: '斜杠命令限定服务器 ID',
      description: '留空注册为全局命令；填写测试服 Guild ID 可立即生效',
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
      title: '流式消息原位编辑节流',
      group: 'advanced',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: 'Discord 协议适配器配置',
    description: '接入 Discord Gateway v10 与 REST，支持子区 Thread、ActionRow 交互按钮与流式编辑',
    uiGroups: [
      { id: 'connection', title: '令牌与基础连接', description: 'Bot Token 与 Application ID' },
      {
        id: 'commands',
        title: '斜杠命令同步',
        description: '配置自动注册的斜杠命令与生效服务器',
        collapsed: true,
      },
      {
        id: 'advanced',
        title: 'Gateway 与限流参数',
        description: 'Intents 权限位、分片与编辑节流',
        collapsed: true,
      },
    ],
  })
  .superRefine((value, issueCtx) => {
    if (value.token.trim().length === 0) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['token'],
        message: 'Discord adapter requires a non-empty token',
      })
    }
    if (!hasAllowedProtocol(value.apiBaseUrl, ALLOWED_HTTP_PROTOCOLS)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['apiBaseUrl'],
        message: 'Discord apiBaseUrl must use http:// or https:// protocol',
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
