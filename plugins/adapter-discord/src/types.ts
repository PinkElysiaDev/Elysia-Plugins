/**
 * Strongly-typed Discord Gateway v10 and REST API v10 wire payload contracts,
 * injectable dependency signatures, and Slash Command definitions.
 */

import type {
  DiscordApplicationCommandOptionType,
  DiscordButtonStyle,
  DiscordComponentType,
} from './constants.ts'

/** Injectable `fetch` signature enabling deterministic local REST tests. */
export type FetchLike = (input: URL | string, init?: RequestInit) => Promise<Response>

/** Dynamic secret lookup callback backed by `ctx.config.getSecret()`. */
export type SecretLookupFn = (secretKey: string) => string | undefined

/** Abortable delay helper signature injectable for deterministic backoff tests. */
export type SleepFn = (delayMs: number, signal?: AbortSignal) => Promise<void>

/** Raw Discord Gateway v10 JSON envelope frame. */
export interface DiscordGatewayPayload {
  /** Gateway opcode (`DiscordGatewayOpcode`). */
  readonly op: number
  /** Opcode-specific event or control data payload. */
  readonly d?: unknown
  /** Monotonic sequence number present on `OP 0 DISPATCH` frames. */
  readonly s?: number | null
  /** Event dispatch name (e.g. `'READY'`, `'MESSAGE_CREATE'`, `'INTERACTION_CREATE'`). */
  readonly t?: string | null
}

/** Payload carried inside `OP 10 HELLO` frames. */
export interface DiscordHelloPayload {
  /** Heartbeat interval in milliseconds negotiated by Discord Gateway. */
  readonly heartbeat_interval: number
}

/** Discord user wire object returned by Gateway events and REST APIs. */
export interface DiscordUserWire {
  readonly id: string
  readonly username?: string
  readonly global_name?: string | null
  readonly discriminator?: string
  readonly avatar?: string | null
  readonly bot?: boolean
}

/** Discord guild member wire object embedded in messages, interactions, and member events. */
export interface DiscordGuildMemberWire {
  readonly user?: DiscordUserWire
  readonly nick?: string | null
  readonly avatar?: string | null
  readonly roles?: readonly string[]
  readonly joined_at?: string
}

/** Discord channel or thread wire object returned by Gateway events and REST APIs. */
export interface DiscordChannelWire {
  readonly id: string
  readonly type: number
  readonly guild_id?: string
  readonly name?: string | null
  readonly parent_id?: string | null
  readonly topic?: string | null
}

/** Discord message attachment wire object. */
export interface DiscordAttachmentWire {
  readonly id: string
  readonly filename: string
  readonly url: string
  readonly size?: number
  readonly content_type?: string
  readonly width?: number | null
  readonly height?: number | null
  readonly description?: string
}

/** Discord reply reference linking a message to its quoted parent message. */
export interface DiscordMessageReferenceWire {
  readonly message_id?: string
  readonly channel_id?: string
  readonly guild_id?: string
  readonly fail_if_not_exists?: boolean
}

/** Discord message wire object emitted by `MESSAGE_CREATE`, `MESSAGE_UPDATE`, and REST endpoints. */
export interface DiscordMessageWire {
  readonly id: string
  readonly channel_id: string
  readonly guild_id?: string
  readonly author?: DiscordUserWire
  readonly member?: DiscordGuildMemberWire
  readonly content?: string
  readonly timestamp?: string
  readonly edited_timestamp?: string | null
  readonly mention_everyone?: boolean
  readonly mentions?: readonly DiscordUserWire[]
  readonly attachments?: readonly DiscordAttachmentWire[]
  readonly embeds?: readonly unknown[]
  readonly sticker_items?: readonly unknown[]
  readonly message_reference?: DiscordMessageReferenceWire
  readonly referenced_message?: DiscordMessageWire | null
  readonly thread?: DiscordChannelWire
  readonly channel?: DiscordChannelWire
  readonly channel_type?: number
}

/** Discord `MESSAGE_DELETE` Gateway dispatch payload. */
export interface DiscordMessageDeleteWire {
  readonly id: string
  readonly channel_id: string
  readonly guild_id?: string
}

/** Discord `GUILD_CREATE` Gateway dispatch payload subset used for channel and thread caching. */
export interface DiscordGuildCreateWire {
  readonly id: string
  readonly name?: string
  readonly icon?: string | null
  readonly member_count?: number
  readonly channels?: readonly DiscordChannelWire[]
  readonly threads?: readonly DiscordChannelWire[]
}

/** Discord `THREAD_LIST_SYNC` Gateway dispatch payload. */
export interface DiscordThreadListSyncWire {
  readonly guild_id: string
  readonly threads?: readonly DiscordChannelWire[]
}

/** Discord `READY` Gateway dispatch payload. */
export interface DiscordReadyWire {
  readonly v: number
  readonly user: DiscordUserWire
  readonly session_id: string
  readonly resume_gateway_url?: string
  readonly application?: { readonly id: string }
}

/** Recursive Slash Command option value node inside `INTERACTION_CREATE`. */
export interface DiscordInteractionOptionWire {
  readonly name: string
  readonly type: number
  readonly value?: string | number | boolean
  readonly options?: readonly DiscordInteractionOptionWire[]
}

/** Interaction data payload carried by `APPLICATION_COMMAND` and `MESSAGE_COMPONENT` events. */
export interface DiscordInteractionDataWire {
  readonly id?: string
  readonly name?: string
  readonly custom_id?: string
  readonly component_type?: number
  readonly values?: readonly string[]
  readonly options?: readonly DiscordInteractionOptionWire[]
}

/** Discord `INTERACTION_CREATE` Gateway dispatch payload. */
export interface DiscordInteractionWire {
  readonly id: string
  readonly application_id: string
  readonly type: number
  readonly token: string
  readonly guild_id?: string
  readonly channel_id?: string
  readonly channel?: DiscordChannelWire
  readonly member?: DiscordGuildMemberWire
  readonly user?: DiscordUserWire
  readonly message?: DiscordMessageWire
  readonly data?: DiscordInteractionDataWire
}

/** Discord guild member add/update/remove Gateway payload. */
export interface DiscordGuildMemberEventWire {
  readonly guild_id: string
  readonly user?: DiscordUserWire
  readonly nick?: string | null
  readonly avatar?: string | null
  readonly roles?: readonly string[]
  readonly joined_at?: string
}

/** Discord interactive button component wire object (`type: 2`). */
export interface DiscordButtonComponent {
  readonly type: typeof DiscordComponentType.BUTTON
  readonly style: DiscordButtonStyle
  readonly label?: string
  readonly custom_id?: string
  readonly url?: string
  readonly disabled?: boolean
}

/** Discord ActionRow container wire object (`type: 1`) holding up to 5 buttons. */
export interface DiscordActionRowComponent {
  readonly type: typeof DiscordComponentType.ACTION_ROW
  readonly components: readonly DiscordButtonComponent[]
}

/** Discord rich Embed card wire object. */
export interface DiscordEmbed {
  readonly title?: string
  readonly description?: string
  readonly color?: number
  readonly footer?: { readonly text: string }
  readonly image?: { readonly url: string }
}

/** Binary attachment payload staged for Discord REST `multipart/form-data` upload. */
export interface DiscordUploadAttachment {
  readonly filename: string
  readonly mime: string
  readonly data: Uint8Array
}

/** Outbound Discord message creation body for `POST /channels/:id/messages`. */
export interface DiscordCreateMessageBody {
  readonly content?: string
  readonly embeds?: readonly DiscordEmbed[]
  readonly components?: readonly DiscordActionRowComponent[]
  readonly message_reference?: DiscordMessageReferenceWire
  readonly flags?: number
}

/** Outbound Discord message edit body for `PATCH /channels/:id/messages/:msgId`. */
export interface DiscordEditMessageBody {
  readonly content?: string
  readonly embeds?: readonly DiscordEmbed[]
  readonly components?: readonly DiscordActionRowComponent[]
}

/** Declarative Slash Command option definition registered via Discord REST API. */
export interface DiscordSlashCommandOptionDefinition {
  readonly name: string
  readonly description: string
  readonly type: DiscordApplicationCommandOptionType
  readonly required?: boolean
  readonly choices?: readonly { readonly name: string; readonly value: string | number }[]
  readonly options?: readonly DiscordSlashCommandOptionDefinition[]
}

/** Declarative Discord Slash Command definition synced via `PUT /applications/:id/commands`. */
export interface DiscordSlashCommandDefinition {
  readonly name: string
  readonly description: string
  readonly options?: readonly DiscordSlashCommandOptionDefinition[]
  readonly dm_permission?: boolean
}

/**
 * Command descriptor accepted by `DiscordBot.syncSlashCommands`, compatible with both
 * native {@link DiscordSlashCommandDefinition} entries and `@elysia-ai/runtime`
 * `CommandService.syncNativeCommands()` descriptors carrying a Zod `argsSchema`.
 */
export interface DiscordSlashCommandInput {
  readonly name: string
  readonly description: string
  readonly options?: readonly DiscordSlashCommandOptionDefinition[]
  readonly dm_permission?: boolean
  readonly argsSchema?: unknown
}

/** Registered Slash Command metadata returned by Discord REST API. */
export interface DiscordRegisteredSlashCommand extends DiscordSlashCommandDefinition {
  readonly id: string
  readonly application_id: string
  readonly guild_id?: string
}
