/**
 * Protocol constants and strongly typed wire-level payloads for the QQ Open Platform
 * Bot API (v2 Group/C2C and v1 Guild/DMS) using `as const` objects per `erasableSyntaxOnly`.
 */

/**
 * QQ Gateway / Webhook opcode constants (`as const` replacing TS `enum`).
 */
export const QQOpcode = {
  DISPATCH: 0,
  HEARTBEAT: 1,
  IDENTIFY: 2,
  RESUME: 6,
  RECONNECT: 7,
  INVALID_SESSION: 9,
  HELLO: 10,
  HEARTBEAT_ACK: 11,
  HTTP_CALLBACK_ACK: 12,
  ADDRESS_VERIFICATION: 13,
} as const

/** Union of all valid {@link QQOpcode} numeric values. */
export type QQOpcode = (typeof QQOpcode)[keyof typeof QQOpcode]

/**
 * QQ Gateway intent bitflags (`as const` replacing TS `enum`).
 */
export const QQIntents = {
  GUILDS: 1 << 0,
  GUILD_MEMBERS: 1 << 1,
  GUILD_MESSAGES: 1 << 9,
  GUILD_MESSAGE_REACTIONS: 1 << 10,
  DIRECT_MESSAGES: 1 << 12,
  OPEN_FORUMS_EVENT: 1 << 18,
  AUDIO_OR_LIVE_CHANNEL_MEMBER: 1 << 19,
  GROUP_MEMBER_EVENT: 1 << 24,
  GROUP_AND_C2C_EVENT: 1 << 25,
  INTERACTIONS: 1 << 26,
  MESSAGE_AUDIT: 1 << 27,
  FORUM_EVENT: 1 << 28,
  AUDIO_ACTION: 1 << 29,
  PUBLIC_GUILD_MESSAGES: 1 << 30,
} as const

/** Union of all valid {@link QQIntents} bit values. */
export type QQIntents = (typeof QQIntents)[keyof typeof QQIntents]

/**
 * Default QQ Gateway intents subscribing to guilds, guild members, guild message reactions,
 * direct messages, open forums, audio/live channel members, group member events, group/C2C
 * events, interactions, message audit, audio actions, and public guild messages (`1863062531`).
 */
export const DEFAULT_QQ_INTENTS =
  QQIntents.GUILDS |
  QQIntents.GUILD_MEMBERS |
  QQIntents.GUILD_MESSAGE_REACTIONS |
  QQIntents.DIRECT_MESSAGES |
  QQIntents.OPEN_FORUMS_EVENT |
  QQIntents.AUDIO_OR_LIVE_CHANNEL_MEMBER |
  QQIntents.GROUP_MEMBER_EVENT |
  QQIntents.GROUP_AND_C2C_EVENT |
  QQIntents.INTERACTIONS |
  QQIntents.MESSAGE_AUDIT |
  QQIntents.AUDIO_ACTION |
  QQIntents.PUBLIC_GUILD_MESSAGES

/**
 * QQ v2 outbound message type identifiers (`as const` replacing TS `enum`).
 */
export const QQMessageType = {
  TEXT: 0,
  MARKDOWN: 2,
  ARK: 3,
  EMBED: 4,
  MEDIA: 7,
  CARD: 8,
} as const

/** Union of all valid {@link QQMessageType} numeric values. */
export type QQMessageType = (typeof QQMessageType)[keyof typeof QQMessageType]

/**
 * QQ v2 rich-media file type identifiers (`as const` replacing TS `enum`).
 */
export const QQMediaFileType = {
  IMAGE: 1,
  VIDEO: 2,
  AUDIO: 3,
  FILE: 4,
} as const

/** Union of all valid {@link QQMediaFileType} numeric values. */
export type QQMediaFileType = (typeof QQMediaFileType)[keyof typeof QQMediaFileType]

/**
 * QQ transport mode constants (`as const` replacing TS `enum`).
 */
export const QQMode = {
  WEBSOCKET: 'websocket',
  WEBHOOK: 'webhook',
} as const

/** Union of all valid {@link QQMode} string literals. */
export type QQMode = (typeof QQMode)[keyof typeof QQMode]

/**
 * QQ bot visibility type constants (`as const` replacing TS `enum`).
 */
export const QQBotType = {
  PRIVATE: 'private',
  PUBLIC: 'public',
} as const

/** Union of all valid {@link QQBotType} string literals. */
export type QQBotType = (typeof QQBotType)[keyof typeof QQBotType]

/** Injectable `fetch`-compatible HTTP function signature. */
export type QQFetchLike = (input: string | URL | Request, init?: RequestInit) => Promise<Response>

/** QQ Gateway wire payload envelope used by both WebSocket and Webhook transports. */
export interface QQGatewayPayload<T = unknown> {
  readonly op: number
  readonly d?: T
  readonly s?: number | null
  readonly t?: string
  readonly id?: string
}

/** Gateway Op 10 `HELLO` payload body. */
export interface QQHelloData {
  readonly heartbeat_interval: number
}

/** Gateway `READY` dispatch payload body. */
export interface QQReadyData {
  readonly version?: number
  readonly session_id: string
  readonly user?: QQUserPayload
  readonly shard?: readonly [number, number]
}

/** Webhook Op 13 address verification request payload (`d`). */
export interface QQAddressVerificationData {
  readonly plain_token: string
  readonly event_ts: string
}

/** Webhook Op 13 address verification signed response. */
export interface QQAddressVerificationResponse {
  readonly plain_token: string
  readonly signature: string
}

/** QQ REST `/app/getAppAccessToken` response payload. */
export interface QQAccessTokenResponse {
  readonly access_token?: string
  readonly expires_in?: number | string
  readonly code?: number
  readonly message?: string
}

/** QQ REST `/gateway` response payload. */
export interface QQGatewayResponse {
  readonly url: string
}

/** QQ user identity fields returned by `/users/@me` and inbound events. */
export interface QQUserPayload {
  readonly id?: string
  readonly user_openid?: string
  readonly member_openid?: string
  readonly union_openid?: string
  readonly username?: string
  readonly avatar?: string
  readonly bot?: boolean
}

/** QQ guild member context embedded in Guild inbound messages and events. */
export interface QQMemberPayload {
  readonly user?: QQUserPayload
  readonly nick?: string
  readonly roles?: readonly string[]
  readonly joined_at?: string
}

/** QQ attachment object attached to Group, C2C, Guild, and DMS messages. */
export interface QQAttachment {
  readonly content_type?: string
  readonly filename?: string
  readonly height?: number
  readonly width?: number
  readonly size?: number
  readonly url?: string
  readonly voice_wav_url?: string
  readonly asr_refer_text?: string
}

/** QQ `message_scene` extension metadata carrying `msg_idx=` / `ref_msg_idx=`. */
export interface QQMessageScene {
  readonly source?: string
  readonly ext?: readonly string[]
  readonly callback_data?: string
}

/** Structured element entry in QQ `msg_elements` quoted/forwarded message metadata. */
export interface QQMessageElement {
  readonly type?: string | number
  readonly content?: string
  readonly text?: string
  readonly author_id?: string
  readonly member_openid?: string
  readonly user_openid?: string
  readonly url?: string
  readonly filename?: string
  readonly ref_idx?: string
}

interface QQInboundMessageReference {
  readonly message_id?: string
  readonly ignore_get_message_error?: boolean
}

interface QQOutboundMessageReference {
  readonly message_id: string
  readonly ignore_get_message_error?: boolean
}

/** QQ Group/C2C inbound message payload (`GROUP_AT_MESSAGE_CREATE`, `GROUP_MESSAGE_CREATE`, `C2C_MESSAGE_CREATE`). */
export interface QQGroupOrC2CMessagePayload {
  readonly id: string
  readonly content?: string
  readonly timestamp?: string
  readonly author?: QQUserPayload
  readonly group_openid?: string
  readonly group_id?: string
  readonly attachments?: readonly QQAttachment[]
  readonly message_scene?: QQMessageScene
  readonly msg_elements?: readonly QQMessageElement[]
  readonly message_reference?: QQInboundMessageReference
}

/** QQ Guild/DMS inbound message payload (`AT_MESSAGE_CREATE`, `MESSAGE_CREATE`, `DIRECT_MESSAGE_CREATE`). */
export interface QQGuildMessagePayload {
  readonly id: string
  readonly channel_id: string
  readonly guild_id: string
  readonly content?: string
  readonly timestamp?: string
  readonly edited_timestamp?: string
  readonly author?: QQUserPayload
  readonly member?: QQMemberPayload
  readonly mentions?: readonly QQUserPayload[]
  readonly attachments?: readonly QQAttachment[]
  readonly message_reference?: QQInboundMessageReference
}

/** QQ message delete event payload. */
export interface QQMessageDeletePayload {
  readonly message?: {
    readonly id?: string
    readonly channel_id?: string
    readonly guild_id?: string
    readonly group_openid?: string
    readonly author?: QQUserPayload
  }
  readonly op_user?: QQUserPayload
  readonly id?: string
  readonly channel_id?: string
  readonly guild_id?: string
  readonly group_openid?: string
  readonly timestamp?: string
}

/** QQ `INTERACTION_CREATE` dispatch payload. */
export interface QQInteractionPayload {
  readonly id: string
  readonly application_id?: string
  readonly type?: number
  readonly scene?: string
  readonly chat_type?: number
  readonly timestamp?: string
  readonly guild_id?: string
  readonly channel_id?: string
  readonly group_openid?: string
  readonly group_member_openid?: string
  readonly user_openid?: string
  readonly version?: number
  readonly data?: {
    readonly type?: number
    readonly resolved?: {
      readonly button_data?: string
      readonly button_id?: string
      readonly user_id?: string
      readonly message_id?: string
      readonly feature_id?: string
      readonly [key: string]: unknown
    }
    readonly [key: string]: unknown
  }
}

/** QQ Group member change event payload (`GROUP_MEMBER_ADD/UPDATE/REMOVE`). */
export interface QQGroupMemberEventPayload {
  readonly group_openid?: string
  readonly op_member_openid?: string
  readonly member_openid?: string
  readonly timestamp?: string
  readonly member?: {
    readonly member_openid?: string
    readonly nick?: string
    readonly roles?: readonly string[]
  }
}

/** QQ Guild member change event payload (`GUILD_MEMBER_ADD/UPDATE/DELETE`). */
export interface QQGuildMemberEventPayload {
  readonly guild_id?: string
  readonly op_user_id?: string
  readonly user?: QQUserPayload
  readonly nick?: string
  readonly roles?: readonly string[]
  readonly joined_at?: string
}

/** QQ Group join request / friend add / robot add event payload. */
export interface QQRequestEventPayload {
  readonly id?: string
  readonly request_id?: string
  readonly group_openid?: string
  readonly user_openid?: string
  readonly member_openid?: string
  readonly op_member_openid?: string
  readonly timestamp?: string
  readonly reason?: string
  readonly comment?: string
}

/** QQ outbound Markdown body payload. */
export interface QQMarkdownBody {
  readonly content?: string
  readonly custom_template_id?: string
  readonly params?: readonly { readonly key: string; readonly values: readonly string[] }[]
}

/** QQ outbound Ark template payload. */
export interface QQArkBody {
  readonly template_id: number
  readonly kv?: readonly {
    readonly key: string
    readonly value?: string
    readonly obj?: readonly {
      readonly obj_kv: readonly { readonly key: string; readonly value: string }[]
    }[]
  }[]
}

/** QQ outbound Embed card payload (v1 Guild/DMS). */
export interface QQEmbedBody {
  readonly title?: string
  readonly prompt?: string
  readonly thumbnail?: { readonly url: string }
  readonly fields?: readonly { readonly name: string; readonly value?: string }[]
}

/** QQ outbound graphic card payload (`msg_type: 8` / `tuwen`). */
export interface QQCardBody {
  readonly title?: string
  readonly summary?: string
  readonly url?: string
  readonly cover?: string
  readonly footer?: string
  readonly [key: string]: unknown
}

/** QQ inline keyboard button action descriptor. */
export interface QQKeyboardButtonAction {
  readonly type: 0 | 1 | 2
  readonly permission: {
    readonly type: 0 | 1 | 2 | 3
    readonly specify_role_ids?: readonly string[]
    readonly specify_user_ids?: readonly string[]
  }
  readonly data: string
  readonly reply?: boolean
  readonly enter?: boolean
  readonly unsupport_tips?: string
}

/** QQ inline keyboard button descriptor. */
export interface QQKeyboardButton {
  readonly id?: string
  readonly render_data: {
    readonly label: string
    readonly visited_label: string
    readonly style: 0 | 1
  }
  readonly action: QQKeyboardButtonAction
}

/** QQ inline keyboard row descriptor (up to 5 buttons per row). */
export interface QQKeyboardRow {
  readonly buttons: readonly QQKeyboardButton[]
}

/** QQ inline keyboard container payload. */
export interface QQKeyboardBody {
  readonly content?: {
    readonly rows: readonly QQKeyboardRow[]
  }
  readonly id?: string
}

/** QQ outbound v2 Group/C2C message body. */
export interface QQOutboundV2Message {
  content?: string
  msg_type: QQMessageType
  markdown?: QQMarkdownBody
  keyboard?: QQKeyboardBody
  media?: { readonly file_info: string }
  ark?: QQArkBody
  embed?: QQEmbedBody
  card?: QQCardBody
  message_reference?: QQOutboundMessageReference
  event_id?: string
  msg_id?: string
  msg_seq?: number
  image?: string
}

/** QQ outbound v1 Guild/DMS JSON message body. */
export interface QQOutboundV1Message {
  content?: string
  embed?: QQEmbedBody
  ark?: QQArkBody
  markdown?: QQMarkdownBody
  keyboard?: QQKeyboardBody
  image?: string
  message_reference?: QQOutboundMessageReference
  msg_id?: string
  event_id?: string
}

/** QQ REST response returned when sending a Group/C2C/Guild/DMS message. */
export interface QQMessageSendResponse {
  readonly id?: string
  readonly timestamp?: string
  readonly ext_info?: {
    readonly ref_idx?: string
    readonly [key: string]: unknown
  }
}

/** QQ REST response returned by `/v2/.../files` media upload. */
export interface QQUploadFileResponse {
  readonly file_uuid?: string
  readonly file_info?: string
  readonly ttl?: number
}

/** Parameters for initiating a 3-phase COS chunked upload. */
export interface QQChunkedUploadPrepareRequest {
  readonly file_type: QQMediaFileType
  readonly file_name: string
  readonly file_size: number
  readonly md5: string
  readonly sha1: string
  readonly md5_10m: string
}

/** Presigned part returned by `/upload_prepare`. */
export interface QQChunkedUploadPart {
  readonly index: number
  readonly presigned_url: string
}

/** Response payload from `/upload_prepare`. */
export interface QQChunkedUploadPrepareResponse {
  readonly upload_id: string
  readonly block_size?: number
  readonly parts: readonly QQChunkedUploadPart[]
}

/** Response payload from `/v2/media-images/prepare`. */
export interface QQMediaImagePrepareResponse {
  readonly image_id: string
  readonly upload_url: string
  readonly content_type?: string
  readonly headers?: Readonly<Record<string, string>>
}

/** Response payload from `/v2/media-images/complete`. */
export interface QQMediaImageCompleteResponse {
  readonly image_id?: string
  readonly url?: string
  readonly uri?: string
  readonly media_url?: string
  readonly width?: number
  readonly height?: number
}

/** Uploaded inline Markdown image material metadata. */
export interface QQUploadedMediaImage {
  readonly imageId: string
  readonly mediaUrl: string
  readonly width: number
  readonly height: number
}

/** QQ REST Guild metadata response (`/guilds/{guild_id}`). */
export interface QQGuildInfo {
  readonly id: string
  readonly name?: string
  readonly icon?: string
  readonly member_count?: number
  readonly description?: string
}

/** QQ REST Guild Channel metadata response (`/channels/{channel_id}`). */
export interface QQGuildChannelInfo {
  readonly id: string
  readonly guild_id?: string
  readonly name?: string
  readonly type?: number
  readonly parent_id?: string
  readonly topic?: string
}

/** QQ REST Guild DMS session creation response (`/users/@me/dms`). */
export interface QQGuildDmsSession {
  readonly guild_id: string
  readonly channel_id: string
  readonly create_time?: string
}

/** Passive reply token allocation returned by `PassiveReplyTracker`. */
export interface QQPassiveReplyToken {
  readonly msgId?: string
  readonly eventId?: string
  readonly msgSeq?: number
}
