/**
 * Satori v1 wire protocol constants, discriminated signaling frames, entity types,
 * and synchronous Zod v4 configuration schemas for `@elysia-ai/protocol/satori`.
 */

import { z } from 'zod'

const KIBIBYTE = 1024
const MEBIBYTE = KIBIBYTE * KIBIBYTE

/** Canonical Satori wire protocol version supported by `@elysia-ai/protocol/satori`. */
export const SATORI_PROTOCOL_VERSION = 1 as const

/** Canonical package subpath identifier for the Satori bidirectional bridge. */
export const SATORI_SUBPATH_ID = '@elysia-ai/protocol/satori' as const

/** Default bind host for standalone {@link SatoriServer} HTTP/WS listeners. */
export const DEFAULT_SATORI_HOST = '127.0.0.1'

/** Default bind port for standalone {@link SatoriServer} listeners (`0` enables dynamic OS port). */
export const DEFAULT_SATORI_PORT = 5500

/** Default URL path prefix prepended before `/v1/*` routes (`''` exposes `/v1/*` at root). */
export const DEFAULT_SATORI_BASE_PATH = ''

/** Default bounded event replay retention window (`5` minutes). */
export const DEFAULT_SATORI_REPLAY_WINDOW_MS = 300_000

/** Default maximum number of Satori events retained in the replay ring buffer. */
export const DEFAULT_SATORI_MAX_BUFFERED_EVENTS = 5_000

/** Default maximum JSON request body size accepted by `POST /v1/:method` (`1 MiB`). */
export const DEFAULT_SATORI_MAX_JSON_BODY_BYTES = MEBIBYTE

/** Default maximum multipart upload body size accepted by `POST /v1/upload.create` (`16 MiB`). */
export const DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES = 16 * MEBIBYTE

/** Default maximum response byte size forwarded by `GET /v1/proxy/:url` (`32 MiB`). */
export const DEFAULT_SATORI_MAX_PROXY_BYTES = 32 * MEBIBYTE

/** Default upstream fetch timeout for `GET /v1/proxy/:url` (`15s`). */
export const DEFAULT_SATORI_PROXY_TIMEOUT_MS = 15_000

/** Default slow-consumer backpressure threshold on WebSocket clients (`4 MiB`). */
export const DEFAULT_SATORI_MAX_WS_BUFFERED_BYTES = 4 * MEBIBYTE

/** Default grace timeout awaiting initial `IDENTIFY` after WS upgrade (`10s`). */
export const DEFAULT_SATORI_IDENTIFY_TIMEOUT_MS = 10_000

/** Default client WebSocket heartbeat `PING` interval (`15s`). */
export const DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS = 15_000

/** Default client WebSocket `PONG` timeout before forcing reconnect (`10s`). */
export const DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS = 10_000

/** Default client HTTP `POST /v1/:method` request timeout (`15s`). */
export const DEFAULT_SATORI_REQUEST_TIMEOUT_MS = 15_000

const MIN_PORT = 0
const MAX_PORT = 65_535
const MIN_REPLAY_WINDOW_MS = 1_000
const MAX_REPLAY_WINDOW_MS = 1_800_000
const MIN_BUFFERED_EVENTS = 1
const MAX_BUFFERED_EVENTS = 50_000
const MIN_PROXY_BYTES = KIBIBYTE
const MIN_BODY_BYTES = KIBIBYTE
const MIN_TIMEOUT_MS = 500
const MIN_HEARTBEAT_INTERVAL_MS = 1_000
const MAX_PLATFORM_PREFIX_LENGTH = 32
const MIN_SERVER_TOKEN_LENGTH = 16

/**
 * Satori v1 WebSocket signaling opcodes (`as const` union replacing TS `enum`).
 */
export const SatoriOpcode = {
  EVENT: 0,
  PING: 1,
  PONG: 2,
  IDENTIFY: 3,
  READY: 4,
  META: 5,
} as const

/** Union of all canonical {@link SatoriOpcode} numeric values. */
export type SatoriOpcode = (typeof SatoriOpcode)[keyof typeof SatoriOpcode]

/**
 * Satori v1 WebSocket close codes used for auth rejection and backpressure shedding.
 */
export const SatoriCloseCode = {
  NORMAL: 1000,
  UNAUTHORIZED: 4001,
  FORBIDDEN: 4003,
  NOT_FOUND: 4004,
  SLOW_CONSUMER: 4009,
} as const

/** Union of all canonical {@link SatoriCloseCode} numeric values. */
export type SatoriCloseCode = (typeof SatoriCloseCode)[keyof typeof SatoriCloseCode]

/**
 * Satori v1 wire login lifecycle status codes (`0..4`).
 */
export const SatoriLoginStatus = {
  OFFLINE: 0,
  ONLINE: 1,
  CONNECT: 2,
  DISCONNECT: 3,
  RECONNECT: 4,
} as const

/** Union of all canonical {@link SatoriLoginStatus} numeric values. */
export type SatoriLoginStatus = (typeof SatoriLoginStatus)[keyof typeof SatoriLoginStatus]

/**
 * Satori v1 wire channel classification codes (`0..3`).
 */
export const SatoriChannelType = {
  TEXT: 0,
  DIRECT: 1,
  CATEGORY: 2,
  VOICE: 3,
} as const

/** Union of all canonical {@link SatoriChannelType} numeric values. */
export type SatoriChannelType = (typeof SatoriChannelType)[keyof typeof SatoriChannelType]

/**
 * Standard Satori v1 wire event type names mapped from/to Elysia's 7 protocol events.
 */
export const SatoriEventType = {
  MESSAGE_CREATED: 'message-created',
  MESSAGE_UPDATED: 'message-updated',
  MESSAGE_DELETED: 'message-deleted',
  INTERACTION_BUTTON: 'interaction/button',
  INTERACTION_COMMAND: 'interaction/command',
  LOGIN_ADDED: 'login-added',
  LOGIN_REMOVED: 'login-removed',
  LOGIN_UPDATED: 'login-updated',
  GUILD_MEMBER_ADDED: 'guild-member-added',
  GUILD_MEMBER_REMOVED: 'guild-member-removed',
  GUILD_MEMBER_UPDATED: 'guild-member-updated',
  FRIEND_REQUEST: 'friend-request',
  GUILD_REQUEST: 'guild-request',
  GUILD_MEMBER_REQUEST: 'guild-member-request',
} as const

/** Union of all canonical {@link SatoriEventType} string values. */
export type SatoriEventType = (typeof SatoriEventType)[keyof typeof SatoriEventType]

/**
 * Satori v1 wire user entity.
 */
export interface SatoriUser {
  /** Platform-unique user identifier. */
  readonly id: string
  /** Optional username or handle. */
  readonly name?: string
  /** Optional display nickname. */
  readonly nick?: string
  /** Optional avatar URL. */
  readonly avatar?: string
  /** Whether the user is a bot account (`is_bot` in Satori v1 wire format). */
  readonly is_bot?: boolean
}

/**
 * Satori v1 wire channel entity.
 */
export interface SatoriChannel {
  /** Platform-unique channel identifier. */
  readonly id: string
  /** Wire channel classification code. */
  readonly type: SatoriChannelType
  /** Optional channel display name. */
  readonly name?: string
  /** Optional parent channel or thread parent identifier. */
  readonly parent_id?: string
}

/**
 * Satori v1 wire guild entity.
 */
export interface SatoriGuild {
  /** Platform-unique guild identifier. */
  readonly id: string
  /** Optional guild display name. */
  readonly name?: string
  /** Optional guild avatar URL. */
  readonly avatar?: string
}

/**
 * Satori v1 wire guild membership entity.
 */
export interface SatoriGuildMember {
  /** Optional embedded user profile. */
  readonly user?: SatoriUser
  /** Optional guild-scoped display nickname. */
  readonly nick?: string
  /** Optional guild-scoped avatar URL. */
  readonly avatar?: string
  /** Optional UTC epoch milliseconds when the user joined. */
  readonly joined_at?: number
  /** Optional assigned role IDs. */
  readonly roles?: readonly string[]
}

/**
 * Satori v1 wire login snapshot describing one federated bot account.
 */
export interface SatoriLogin {
  /** Optional monotonic login sequence number. */
  readonly sn?: number
  /** Platform identifier (e.g. `'onebot'`, `'discord'`, `'telegram'`). */
  readonly platform: string
  /** Bot account identifier (`self_id` in Satori v1 wire format). */
  readonly self_id: string
  /** Current numeric login connection status. */
  readonly status: SatoriLoginStatus
  /** Optional bot user profile. */
  readonly user?: SatoriUser
  /** Advertised Satori protocol method capabilities. */
  readonly features?: readonly string[]
  /** Optional SSRF-validated media proxy URL prefixes for this login. */
  readonly proxy_urls?: readonly string[]
  /** Optional adapter implementation label. */
  readonly adapter?: string
}

/**
 * Satori v1 wire message entity carrying serialized Satori XML `content`.
 */
export interface SatoriMessage {
  /** Platform-unique message identifier. */
  readonly id: string
  /** Satori v1 XML element markup string. */
  readonly content: string
  /** Optional originating channel. */
  readonly channel?: SatoriChannel
  /** Optional originating guild. */
  readonly guild?: SatoriGuild
  /** Optional sender guild membership context. */
  readonly member?: SatoriGuildMember
  /** Optional sender user profile. */
  readonly user?: SatoriUser
  /** Optional UTC epoch milliseconds when created. */
  readonly created_at?: number
  /** Optional UTC epoch milliseconds when last edited. */
  readonly updated_at?: number
  /** Optional quoted message stub. */
  readonly quote?: SatoriMessage
}

/**
 * Satori v1 interactive button callback payload.
 */
export interface SatoriButtonPayload {
  /** Clicked button action identifier. */
  readonly id: string
}

/**
 * Satori v1 slash command / argv interaction payload.
 */
export interface SatoriArgvPayload {
  /** Invoked command name. */
  readonly name: string
  /** Optional positional arguments. */
  readonly arguments?: readonly unknown[]
  /** Optional named option values. */
  readonly options?: Readonly<Record<string, unknown>>
}

/**
 * Optional lossless Elysia-AI federation metadata carried alongside standard Satori v1 fields.
 */
export interface SatoriElysiaEventMeta {
  /** Original Elysia event UUID. */
  readonly eventId?: string
  /** Explicit thread identifier when distinct from `channel.parent_id`. */
  readonly threadId?: string
  /** Whether the inbound message was marked anonymous (`persistPolicy: 'skip'`). */
  readonly isAnonymous?: boolean
  /** Original Elysia message metadata bag. */
  readonly metadata?: Readonly<Record<string, unknown>>
  /** Explicit Elysia interaction correlation ID. */
  readonly interactionId?: string
  /** One-time interaction reply token. */
  readonly interactionToken?: string
  /** Explicit Elysia interaction kind (`'button' | 'command' | 'form'`). */
  readonly interactionKind?: 'button' | 'command' | 'form'
  /** Structured interaction values map. */
  readonly interactionValues?: Readonly<Record<string, unknown>>
  /** Previous login status on `protocol/bot-status` transitions. */
  readonly previousStatus?: string
  /** Diagnostic transition or member-change reason. */
  readonly reason?: string
}

/**
 * Satori v1 wire event frame payload dispatched over `OP 0 EVENT`.
 */
export interface SatoriEvent {
  /** Strictly monotonic server-assigned sequence number for replay resumption. */
  readonly sn: number
  /** Canonical Satori v1 event type string. */
  readonly type: string
  /** UTC epoch milliseconds when the event occurred. */
  readonly timestamp: number
  /** Receiving bot login snapshot. */
  readonly login: SatoriLogin
  /** Optional target channel entity. */
  readonly channel?: SatoriChannel
  /** Optional target guild entity. */
  readonly guild?: SatoriGuild
  /** Optional guild member entity. */
  readonly member?: SatoriGuildMember
  /** Optional message entity (also carries request ID/comment on request events). */
  readonly message?: SatoriMessage
  /** Optional operator user (e.g. moderator who deleted a message or kicked a member). */
  readonly operator?: SatoriUser
  /** Optional primary user entity. */
  readonly user?: SatoriUser
  /** Optional button click payload for `interaction/button`. */
  readonly button?: SatoriButtonPayload
  /** Optional command payload for `interaction/command`. */
  readonly argv?: SatoriArgvPayload
  /** Optional lossless Elysia-AI federation extension metadata. */
  readonly elysia?: SatoriElysiaEventMeta
}

/**
 * Client-to-server `OP 3 IDENTIFY` handshake body.
 */
export interface SatoriIdentifyBody {
  /** Bearer authentication token matching server configuration. */
  readonly token?: string
  /** Last processed sequence number for lossless reconnect replay. */
  readonly sn?: number
}

/**
 * Server-to-client `OP 4 READY` handshake acknowledgement body.
 */
export interface SatoriReadyBody {
  /** Active federated bot logins exposed by the server. */
  readonly logins: readonly SatoriLogin[]
  /** Satori v1 standard snake_case proxy URL prefix list. */
  readonly proxy_urls: readonly string[]
  /** Elysia camelCase proxy URL alias aligned with `412-adapter-and-encoder.md`. */
  readonly proxyUrls: readonly string[]
  /** Unique per-server-instance stream identifier used to detect sequence resets on restart. */
  readonly stream_id?: string
}

/**
 * Server-to-client `OP 5 META` dynamic proxy URL update body.
 */
export interface SatoriMetaBody {
  /** Updated Satori v1 snake_case proxy URL prefix list. */
  readonly proxy_urls: readonly string[]
  /** Updated Elysia camelCase proxy URL prefix alias. */
  readonly proxyUrls?: readonly string[]
}

/**
 * Discriminated union of all Satori v1 WebSocket signaling frames.
 */
export type SatoriSignalFrame =
  | { readonly op: typeof SatoriOpcode.EVENT; readonly body: SatoriEvent }
  | { readonly op: typeof SatoriOpcode.PING }
  | { readonly op: typeof SatoriOpcode.PONG }
  | { readonly op: typeof SatoriOpcode.IDENTIFY; readonly body: SatoriIdentifyBody }
  | { readonly op: typeof SatoriOpcode.READY; readonly body: SatoriReadyBody }
  | { readonly op: typeof SatoriOpcode.META; readonly body: SatoriMetaBody }

/**
 * Lightweight Satori v1 XML AST element node for lossless bidirectional conversion.
 */
export interface SatoriElement {
  /** Lowercase XML tag name (e.g. `'text'`, `'img'`, `'at'`, `'button'`). */
  readonly type: string
  /** Decoded attribute map (for `'text'` nodes, `{ content: string }`). */
  readonly attrs: Readonly<Record<string, unknown>>
  /** Child {@link SatoriElement} nodes. */
  readonly children: readonly SatoriElement[]
}

/**
 * Injectable `fetch`-compatible HTTP client signature for deterministic tests.
 */
export type SatoriFetchLike = (
  input: string | URL | Request,
  init?: RequestInit,
) => Promise<Response>

/**
 * Synchronous Zod v4 configuration schema for {@link SatoriServer}.
 *
 * Allows dynamic port `0` for ephemeral test/container bindings and marks `token`
 * with `.meta({ secret: true })`.
 */
export const SatoriServerConfigSchema = z.object({
  host: z.string().min(1).default(DEFAULT_SATORI_HOST),
  port: z.number().int().min(MIN_PORT).max(MAX_PORT).default(DEFAULT_SATORI_PORT),
  basePath: z.string().default(DEFAULT_SATORI_BASE_PATH),
  mountOnWebui: z.boolean().default(false),
  token: z.string().trim().min(MIN_SERVER_TOKEN_LENGTH).meta({ secret: true }),
  replayWindowMs: z
    .number()
    .int()
    .min(MIN_REPLAY_WINDOW_MS)
    .max(MAX_REPLAY_WINDOW_MS)
    .default(DEFAULT_SATORI_REPLAY_WINDOW_MS),
  maxBufferedEvents: z
    .number()
    .int()
    .min(MIN_BUFFERED_EVENTS)
    .max(MAX_BUFFERED_EVENTS)
    .default(DEFAULT_SATORI_MAX_BUFFERED_EVENTS),
  maxJsonBodyBytes: z
    .number()
    .int()
    .min(MIN_BODY_BYTES)
    .default(DEFAULT_SATORI_MAX_JSON_BODY_BYTES),
  maxMultipartBodyBytes: z
    .number()
    .int()
    .min(MIN_BODY_BYTES)
    .default(DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES),
  proxyUrlAllowlist: z.array(z.url()).default([]),
  maxProxyBytes: z.number().int().min(MIN_PROXY_BYTES).default(DEFAULT_SATORI_MAX_PROXY_BYTES),
  proxyTimeoutMs: z.number().int().min(MIN_TIMEOUT_MS).default(DEFAULT_SATORI_PROXY_TIMEOUT_MS),
})

/**
 * Synchronous Zod v4 configuration schema for {@link SatoriClientAdapter}.
 */
export const SatoriClientConfigSchema = z.object({
  endpoint: z.url(),
  token: z.string().trim().min(1).meta({ secret: true }),
  platformPrefix: z.string().min(1).max(MAX_PLATFORM_PREFIX_LENGTH).optional(),
  heartbeatIntervalMs: z
    .number()
    .int()
    .min(MIN_HEARTBEAT_INTERVAL_MS)
    .default(DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS),
  heartbeatTimeoutMs: z
    .number()
    .int()
    .min(MIN_TIMEOUT_MS)
    .default(DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS),
  requestTimeoutMs: z.number().int().min(MIN_TIMEOUT_MS).default(DEFAULT_SATORI_REQUEST_TIMEOUT_MS),
})

/** Resolved configuration type inferred from {@link SatoriServerConfigSchema}. */
export type SatoriServerConfig = z.infer<typeof SatoriServerConfigSchema>

/** Resolved configuration type inferred from {@link SatoriClientConfigSchema}. */
export type SatoriClientConfig = z.infer<typeof SatoriClientConfigSchema>
