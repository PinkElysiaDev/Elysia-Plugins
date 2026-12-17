/**
 * Authoritative Discord API v10 and Gateway v10 wire constants, capability baseline,
 * and protocol identifiers for `@elysia-ai/plugin-adapter-discord`.
 */

import type { BotCapabilities } from '@elysia-ai/protocol'

/** Canonical workspace package identifier for `@elysia-ai/plugin-adapter-discord`. */
export const DISCORD_ADAPTER_PACKAGE_NAME = '@elysia-ai/plugin-adapter-discord' as const

/** Canonical platform key registered by `@elysia-ai/plugin-adapter-discord`. */
export const DISCORD_PLATFORM_KEY = 'discord' as const

/** Supported Discord REST and Gateway protocol version. */
export const DISCORD_API_VERSION = 10

/** Default Discord REST API v10 base URL. */
export const DISCORD_DEFAULT_API_BASE_URL = 'https://discord.com/api/v10'

/** Default Discord Gateway v10 WebSocket endpoint URL. */
export const DISCORD_DEFAULT_GATEWAY_URL = 'wss://gateway.discord.gg/?v=10&encoding=json'

/** Standard `User-Agent` header required by Discord REST API v10. */
export const DISCORD_USER_AGENT = 'DiscordBot (https://github.com/elysia-ai, 0.1.0)'

/** Hard Discord plain message character limit (`2,000` characters). */
export const DISCORD_MAX_TEXT_LENGTH = 2_000

/** Recommended safe chunk length leaving margin for mentions and code fences (`1,800`). */
export const DISCORD_SAFE_CHUNK_LENGTH = 1_800

/** Hard Discord embed description character limit (`4,096` characters). */
export const DISCORD_MAX_EMBED_DESCRIPTION_LENGTH = 4_096

/** Hard Discord button label character limit (`80` characters). */
export const DISCORD_MAX_BUTTON_LABEL_LENGTH = 80

/** Hard Discord component `custom_id` character limit (`100` characters). */
export const DISCORD_MAX_CUSTOM_ID_LENGTH = 100

/** Prefix for lossless hashed `custom_id` tokens replacing >100-char action IDs. */
export const DISCORD_CUSTOM_ID_TOKEN_PREFIX = 'ecid:' as const

/** Maximum interactive buttons placed in a single Discord ActionRow (`5`). */
export const DISCORD_MAX_COMPONENTS_PER_ROW = 5

/** Maximum ActionRow containers attached to a single Discord message (`5`). */
export const DISCORD_MAX_ACTION_ROWS = 5

/** Default minimum interval between in-place streaming edits (`600ms`, within `500~800ms`). */
export const DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS = 600

/** Recommended steady-state outbound rate per Discord channel (`5 msg / 5s = 1 msg/s`). */
export const DISCORD_RECOMMENDED_RATE_PER_SEC = 1

/** Default HTTP request timeout in milliseconds (`15s`). */
export const DISCORD_DEFAULT_REQUEST_TIMEOUT_MS = 15_000

/** Default maximum automatic retries after HTTP `429 Too Many Requests`. */
export const DISCORD_DEFAULT_MAX_RATE_LIMIT_RETRIES = 3

/** Default fallback retry backoff when a `429` omits `retry_after` (`1s`). */
export const DISCORD_DEFAULT_RETRY_AFTER_MS = 1_000

/** Maximum retry delay automatically awaited before surfacing `PROTO_RATE_LIMITED` (`30s`). */
export const DISCORD_DEFAULT_MAX_RETRY_AFTER_MS = 30_000

/** Minimum random wait after `OP 9 INVALID_SESSION` per Discord Gateway v10 (`1s`). */
export const DISCORD_DEFAULT_INVALID_SESSION_MIN_MS = 1_000

/** Maximum random wait after `OP 9 INVALID_SESSION` per Discord Gateway v10 (`5s`). */
export const DISCORD_DEFAULT_INVALID_SESSION_MAX_MS = 5_000

/** Discord Gateway v10 opcodes (`as const` replacing TS `enum`). */
export const DiscordGatewayOpcode = {
  DISPATCH: 0,
  HEARTBEAT: 1,
  IDENTIFY: 2,
  PRESENCE_UPDATE: 3,
  VOICE_STATE_UPDATE: 4,
  RESUME: 6,
  RECONNECT: 7,
  REQUEST_GUILD_MEMBERS: 8,
  INVALID_SESSION: 9,
  HELLO: 10,
  HEARTBEAT_ACK: 11,
} as const

/** Union of all canonical {@link DiscordGatewayOpcode} numeric values. */
export type DiscordGatewayOpcode = (typeof DiscordGatewayOpcode)[keyof typeof DiscordGatewayOpcode]

/** Discord Gateway v10 WebSocket close codes (`as const`). */
export const DiscordGatewayCloseCode = {
  UNKNOWN_ERROR: 4000,
  UNKNOWN_OPCODE: 4001,
  DECODE_ERROR: 4002,
  NOT_AUTHENTICATED: 4003,
  AUTHENTICATION_FAILED: 4004,
  ALREADY_AUTHENTICATED: 4005,
  INVALID_SEQ: 4007,
  RATE_LIMITED: 4008,
  SESSION_TIMED_OUT: 4009,
  INVALID_SHARD: 4010,
  SHARDING_REQUIRED: 4011,
  INVALID_API_VERSION: 4012,
  INVALID_INTENTS: 4013,
  DISALLOWED_INTENTS: 4014,
} as const

/** Union of all canonical {@link DiscordGatewayCloseCode} numeric values. */
export type DiscordGatewayCloseCode =
  (typeof DiscordGatewayCloseCode)[keyof typeof DiscordGatewayCloseCode]

/** Non-recoverable Discord Gateway close codes that MUST halt automatic reconnection. */
export const DISCORD_FATAL_GATEWAY_CLOSE_CODES: readonly number[] = Object.freeze([
  DiscordGatewayCloseCode.AUTHENTICATION_FAILED,
  DiscordGatewayCloseCode.INVALID_SHARD,
  DiscordGatewayCloseCode.SHARDING_REQUIRED,
  DiscordGatewayCloseCode.INVALID_API_VERSION,
  DiscordGatewayCloseCode.INVALID_INTENTS,
  DiscordGatewayCloseCode.DISALLOWED_INTENTS,
])

/** Recoverable Discord Gateway close codes requiring a fresh `IDENTIFY` instead of `RESUME`. */
export const DISCORD_NON_RESUMABLE_CLOSE_CODES: readonly number[] = Object.freeze([
  DiscordGatewayCloseCode.NOT_AUTHENTICATED,
  DiscordGatewayCloseCode.INVALID_SEQ,
  DiscordGatewayCloseCode.SESSION_TIMED_OUT,
])

/** Discord Gateway v10 intent bitflags (`as const`). */
export const DiscordGatewayIntent = {
  GUILDS: 1 << 0,
  GUILD_MEMBERS: 1 << 1,
  GUILD_PRESENCES: 1 << 8,
  GUILD_MESSAGES: 1 << 9,
  GUILD_MESSAGE_REACTIONS: 1 << 10,
  DIRECT_MESSAGES: 1 << 12,
  DIRECT_MESSAGE_REACTIONS: 1 << 13,
  MESSAGE_CONTENT: 1 << 15,
} as const

/** Union of all {@link DiscordGatewayIntent} bitflag values. */
export type DiscordGatewayIntent = (typeof DiscordGatewayIntent)[keyof typeof DiscordGatewayIntent]

/** Default non-privileged Gateway intents enabling guild/DM messaging, threads, and reactions. */
export const DISCORD_DEFAULT_INTENTS =
  DiscordGatewayIntent.GUILDS |
  DiscordGatewayIntent.GUILD_MESSAGES |
  DiscordGatewayIntent.GUILD_MESSAGE_REACTIONS |
  DiscordGatewayIntent.DIRECT_MESSAGES

/** Discord numeric channel types (`as const`). */
export const DiscordChannelType = {
  GUILD_TEXT: 0,
  DM: 1,
  GUILD_VOICE: 2,
  GROUP_DM: 3,
  GUILD_CATEGORY: 4,
  GUILD_ANNOUNCEMENT: 5,
  ANNOUNCEMENT_THREAD: 10,
  PUBLIC_THREAD: 11,
  PRIVATE_THREAD: 12,
  GUILD_STAGE_VOICE: 13,
  GUILD_FORUM: 15,
  GUILD_MEDIA: 16,
} as const

/** Union of all {@link DiscordChannelType} numeric values. */
export type DiscordChannelType = (typeof DiscordChannelType)[keyof typeof DiscordChannelType]

const DISCORD_THREAD_CHANNEL_TYPE_SET: ReadonlySet<number> = new Set([
  DiscordChannelType.ANNOUNCEMENT_THREAD,
  DiscordChannelType.PUBLIC_THREAD,
  DiscordChannelType.PRIVATE_THREAD,
])

/**
 * Determine whether a Discord numeric channel type represents a thread
 * (`ANNOUNCEMENT_THREAD`, `PUBLIC_THREAD`, or `PRIVATE_THREAD`).
 *
 * @param channelType - Candidate Discord channel type integer.
 * @returns `true` when `channelType` is one of Discord's three thread channel types.
 */
export function isDiscordThreadChannelType(channelType: number | undefined): boolean {
  return channelType !== undefined && DISCORD_THREAD_CHANNEL_TYPE_SET.has(channelType)
}

/** Discord message component types (`as const`). */
export const DiscordComponentType = {
  ACTION_ROW: 1,
  BUTTON: 2,
} as const

/** Union of supported {@link DiscordComponentType} numeric values. */
export type DiscordComponentType = (typeof DiscordComponentType)[keyof typeof DiscordComponentType]

/** Discord interactive button style constants (`as const`). */
export const DiscordButtonStyle = {
  PRIMARY: 1,
  SECONDARY: 2,
  SUCCESS: 3,
  DANGER: 4,
  LINK: 5,
} as const

/** Union of all {@link DiscordButtonStyle} numeric values. */
export type DiscordButtonStyle = (typeof DiscordButtonStyle)[keyof typeof DiscordButtonStyle]

/** Discord Gateway interaction payload types (`as const`). */
export const DiscordInteractionType = {
  PING: 1,
  APPLICATION_COMMAND: 2,
  MESSAGE_COMPONENT: 3,
  APPLICATION_COMMAND_AUTOCOMPLETE: 4,
  MODAL_SUBMIT: 5,
} as const

/** Union of all {@link DiscordInteractionType} numeric values. */
export type DiscordInteractionType =
  (typeof DiscordInteractionType)[keyof typeof DiscordInteractionType]

/** Discord interaction HTTP callback response types (`as const`). */
export const DiscordInteractionCallbackType = {
  PONG: 1,
  CHANNEL_MESSAGE_WITH_SOURCE: 4,
  DEFERRED_CHANNEL_MESSAGE_WITH_SOURCE: 5,
  DEFERRED_UPDATE_MESSAGE: 6,
  UPDATE_MESSAGE: 7,
} as const

/** Union of all {@link DiscordInteractionCallbackType} numeric values. */
export type DiscordInteractionCallbackType =
  (typeof DiscordInteractionCallbackType)[keyof typeof DiscordInteractionCallbackType]

/** Discord application (slash) command option types (`as const`). */
export const DiscordApplicationCommandOptionType = {
  SUB_COMMAND: 1,
  SUB_COMMAND_GROUP: 2,
  STRING: 3,
  INTEGER: 4,
  BOOLEAN: 5,
  USER: 6,
  CHANNEL: 7,
  ROLE: 8,
  MENTIONABLE: 9,
  NUMBER: 10,
  ATTACHMENT: 11,
} as const

/** Union of all {@link DiscordApplicationCommandOptionType} numeric values. */
export type DiscordApplicationCommandOptionType =
  (typeof DiscordApplicationCommandOptionType)[keyof typeof DiscordApplicationCommandOptionType]

/** Discord message flag bitmasks (`as const`). */
export const DiscordMessageFlag = {
  EPHEMERAL: 1 << 6,
} as const

/** Authoritative default capability profile for Discord bots (aligned with `413` §4.4). */
export const DISCORD_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: true,
  minEditIntervalMs: DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS,
  nativeQuote: true,
  nativeThread: true,
  nativeButtons: true,
  nativeMarkdown: true,
  maxTextLength: DISCORD_MAX_TEXT_LENGTH,
  safeChunkLength: DISCORD_SAFE_CHUNK_LENGTH,
  recommendedRatePerSec: DISCORD_RECOMMENDED_RATE_PER_SEC,
})
