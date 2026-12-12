/**
 * Inbound Discord Gateway event normalization and bounded channel/thread metadata
 * cache supporting `PUBLIC_THREAD`/`PRIVATE_THREAD`/`ANNOUNCEMENT_THREAD` isolation,
 * Slash Command option flattening, and strict `author.isSelf` vs `user.isBot` separation.
 */

import { randomUUID } from 'node:crypto'
import {
  type Channel,
  type ChannelTarget,
  ChannelType,
  type GuildMemberChangeAction,
  type GuildMemberChangedEvent,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  type Message,
  type MessageAuthor,
  type MessageDeletedEvent,
  type MessageUpdatedEvent,
  type User,
} from '@elysia-ai/protocol'
import {
  type DiscordCustomIdResolver,
  extractDiscordQuoteRef,
  parseDiscordMessageToElements,
} from './codec.ts'
import {
  DISCORD_PLATFORM_KEY,
  DiscordApplicationCommandOptionType,
  DiscordChannelType,
  DiscordInteractionType,
  isDiscordThreadChannelType,
} from './constants.ts'
import type {
  DiscordChannelWire,
  DiscordGuildCreateWire,
  DiscordGuildMemberEventWire,
  DiscordGuildMemberWire,
  DiscordInteractionOptionWire,
  DiscordInteractionWire,
  DiscordMessageDeleteWire,
  DiscordMessageWire,
  DiscordUserWire,
} from './types.ts'

const MAX_CACHED_CHANNELS = 10_000
const DISCORD_CDN_AVATAR_BASE = 'https://cdn.discordapp.com/avatars'
const THREAD_CHANNEL_KIND_MARKER = 'thread' as const

/** Cached minimal Discord channel/thread metadata used for thread parent resolution. */
export interface CachedDiscordChannel {
  readonly id: string
  readonly type: number
  readonly guildId?: string
  readonly parentId?: string
  readonly name?: string
}

/** Flattened Discord Slash Command invocation path and leaf argument map. */
export interface NormalizedSlashCommand {
  /** Space-delimited command path (e.g. `'ping'` or `'admin ban'`). */
  readonly commandPath: string
  /** Flat key-value map of leaf Slash Command options. */
  readonly values: Readonly<Record<string, unknown>>
}

/**
 * Bounded in-memory cache tracking Discord channel and thread parent relationships
 * discovered from `GUILD_CREATE`, `THREAD_CREATE`/`UPDATE`, `THREAD_LIST_SYNC`,
 * `CHANNEL_CREATE`/`UPDATE`, and `INTERACTION_CREATE` events.
 */
export class DiscordChannelCache {
  private readonly entries = new Map<string, CachedDiscordChannel>()

  /** Record or refresh metadata for a single Discord channel or thread. */
  upsertChannel(channel: DiscordChannelWire, fallbackGuildId?: string): CachedDiscordChannel {
    const id = String(channel.id)
    const previous = this.entries.get(id)
    const entry: CachedDiscordChannel = Object.freeze({
      id,
      type: channel.type,
      guildId: channel.guild_id ?? fallbackGuildId ?? previous?.guildId,
      parentId: channel.parent_id ?? previous?.parentId,
      name: channel.name ?? previous?.name,
    })

    if (this.entries.has(id)) {
      this.entries.delete(id)
    } else if (this.entries.size >= MAX_CACHED_CHANNELS) {
      const oldestKey = this.entries.keys().next().value
      if (oldestKey !== undefined) this.entries.delete(oldestKey)
    }
    this.entries.set(id, entry)
    return entry
  }

  /** Bulk-ingest channels and active threads from a `GUILD_CREATE` dispatch payload. */
  upsertGuildSnapshot(guild: DiscordGuildCreateWire): void {
    const guildId = String(guild.id)
    for (const channel of guild.channels ?? []) {
      this.upsertChannel(channel, guildId)
    }
    for (const thread of guild.threads ?? []) {
      this.upsertChannel(thread, guildId)
    }
  }

  /** Remove a deleted channel or thread from the cache. */
  deleteChannel(channelId: string): void {
    this.entries.delete(String(channelId))
  }

  /** Look up cached metadata for `channelId`, if known. */
  getChannel(channelId: string): CachedDiscordChannel | undefined {
    return this.entries.get(String(channelId))
  }

  /** Clear all cached channel and thread entries on adapter teardown. */
  clear(): void {
    this.entries.clear()
  }
}

function buildDiscordAvatarUrl(user: DiscordUserWire): string | undefined {
  if (user.avatar === undefined || user.avatar === null || user.avatar.length === 0) {
    return undefined
  }
  return `${DISCORD_CDN_AVATAR_BASE}/${encodeURIComponent(String(user.id))}/${encodeURIComponent(user.avatar)}.png`
}

/**
 * Convert a Discord wire user object into a universal {@link User}.
 *
 * @param user - Discord wire user object.
 * @returns Normalized immutable {@link User}.
 */
export function normalizeDiscordUser(user: DiscordUserWire): User {
  return Object.freeze({
    id: String(user.id),
    name: user.username,
    nick: user.global_name ?? undefined,
    avatar: buildDiscordAvatarUrl(user),
    isBot: Boolean(user.bot),
  })
}

/**
 * Construct a {@link MessageAuthor} strictly separating `author.isSelf`
 * (`String(user.id) === String(botId)`) from `author.user.isBot`.
 *
 * @param botId - Receiving Discord bot's own snowflake ID.
 * @param rawUser - Discord sender user payload.
 * @param rawMember - Optional Discord guild member payload.
 * @returns Normalized {@link MessageAuthor}.
 */
export function buildDiscordMessageAuthor(
  botId: string,
  rawUser: DiscordUserWire,
  rawMember?: DiscordGuildMemberWire,
): MessageAuthor {
  const user = normalizeDiscordUser(rawUser)
  // Strict equality invariant: never derive isSelf from user.isBot.
  const isSelf = user.id === String(botId)
  const joinedAt = rawMember?.joined_at !== undefined ? Date.parse(rawMember.joined_at) : Number.NaN

  const member =
    rawMember !== undefined
      ? Object.freeze({
          user,
          nick: rawMember.nick ?? undefined,
          roles:
            rawMember.roles !== undefined ? Object.freeze(rawMember.roles.map(String)) : undefined,
          joinedAt: Number.isFinite(joinedAt) ? joinedAt : undefined,
        })
      : undefined

  return Object.freeze({ user, member, isSelf })
}

function mapDiscordChannelTypeToProtocol(
  discordType: number | undefined,
  isDirect: boolean,
): ChannelType {
  if (isDirect) return ChannelType.DIRECT
  if (
    discordType === DiscordChannelType.GUILD_VOICE ||
    discordType === DiscordChannelType.GUILD_STAGE_VOICE
  ) {
    return ChannelType.VOICE
  }
  if (discordType === DiscordChannelType.GUILD_CATEGORY) {
    return ChannelType.CATEGORY
  }
  return ChannelType.TEXT
}

interface ResolvedChannelContext {
  readonly target: ChannelTarget
  readonly channel: Channel
  readonly isThread: boolean
  readonly discordChannelType?: number
}

function buildGuildChannelContext(
  botId: string,
  channelId: string,
  guildId: string,
  effectiveType: number | undefined,
  parentId: string | undefined,
  name: string | undefined,
): ResolvedChannelContext {
  const isThread = isDiscordThreadChannelType(effectiveType)
  const target: ChannelTarget = Object.freeze({
    platform: DISCORD_PLATFORM_KEY,
    botId,
    channelId: isThread && parentId !== undefined ? parentId : channelId,
    guildId,
    ...(isThread ? { threadId: channelId } : {}),
    isDirect: false,
  })
  const channel: Channel = Object.freeze({
    id: channelId,
    type: mapDiscordChannelTypeToProtocol(effectiveType, false),
    name,
    ...(parentId !== undefined ? { parentId } : {}),
    guildId,
  })
  return { target, channel, isThread, discordChannelType: effectiveType }
}

function resolveChannelAndTarget(
  botId: string,
  rawChannelId: string,
  rawGuildId: string | undefined,
  inlineChannel: DiscordChannelWire | undefined,
  inlineChannelType: number | undefined,
  cache: DiscordChannelCache,
): ResolvedChannelContext {
  const channelId = String(rawChannelId)
  if (inlineChannel !== undefined) {
    cache.upsertChannel(inlineChannel, rawGuildId)
  }
  const cached = cache.getChannel(channelId)
  const effectiveType = inlineChannel?.type ?? inlineChannelType ?? cached?.type
  const effectiveGuildId = rawGuildId ?? inlineChannel?.guild_id ?? cached?.guildId
  const name = inlineChannel?.name ?? cached?.name
  const isDirect =
    effectiveGuildId === undefined ||
    effectiveType === DiscordChannelType.DM ||
    effectiveType === DiscordChannelType.GROUP_DM

  if (isDirect) {
    return {
      target: Object.freeze({ platform: DISCORD_PLATFORM_KEY, botId, channelId, isDirect: true }),
      channel: Object.freeze({ id: channelId, type: ChannelType.DIRECT, name }),
      isThread: false,
      discordChannelType: effectiveType,
    }
  }

  const parentId = inlineChannel?.parent_id ?? cached?.parentId
  return buildGuildChannelContext(
    botId,
    channelId,
    String(effectiveGuildId),
    effectiveType,
    parentId,
    name,
  )
}

/**
 * Convert a Discord wire channel object into a universal {@link Channel}.
 *
 * @param rawChannel - Discord wire channel payload.
 * @returns Normalized immutable {@link Channel}.
 */
export function normalizeDiscordChannel(rawChannel: DiscordChannelWire): Channel {
  const isDirect =
    rawChannel.guild_id === undefined ||
    rawChannel.type === DiscordChannelType.DM ||
    rawChannel.type === DiscordChannelType.GROUP_DM
  return Object.freeze({
    id: String(rawChannel.id),
    type: mapDiscordChannelTypeToProtocol(rawChannel.type, isDirect),
    name: rawChannel.name ?? undefined,
    parentId: rawChannel.parent_id ?? undefined,
    guildId: isDirect ? undefined : String(rawChannel.guild_id),
    topic: rawChannel.topic ?? undefined,
  })
}

function buildMessageMetadata(
  channelCtx: ResolvedChannelContext,
): Readonly<Record<string, unknown>> | undefined {
  if (!channelCtx.isThread) return undefined
  return Object.freeze({
    isThread: true,
    channelKind: THREAD_CHANNEL_KIND_MARKER,
    discordChannelType: channelCtx.discordChannelType,
    ...(channelCtx.channel.parentId !== undefined ? { parentId: channelCtx.channel.parentId } : {}),
  })
}

function parseTimestampMs(rawIso: string | null | undefined, fallbackMs: number): number {
  if (rawIso === undefined || rawIso === null) return fallbackMs
  const parsed = Date.parse(rawIso)
  return Number.isFinite(parsed) ? parsed : fallbackMs
}

function extractInlineMessageChannel(
  rawMessage: DiscordMessageWire,
  cache: DiscordChannelCache,
): DiscordChannelWire | undefined {
  if (rawMessage.thread !== undefined) {
    cache.upsertChannel(rawMessage.thread, rawMessage.guild_id)
  }
  if (rawMessage.channel !== undefined) return rawMessage.channel
  if (
    rawMessage.thread !== undefined &&
    String(rawMessage.thread.id) === String(rawMessage.channel_id)
  ) {
    return rawMessage.thread
  }
  return undefined
}

/**
 * Normalize a Discord `MESSAGE_CREATE` wire object into a universal {@link Message}
 * and its resolved {@link ChannelTarget}.
 *
 * @param botId - Receiving Discord bot ID.
 * @param rawMessage - Inbound Discord message wire payload.
 * @param cache - Active {@link DiscordChannelCache} for thread/parent lookup.
 * @returns Normalized `{ message, target, author }`, or `null` if `author` is absent.
 */
export function normalizeDiscordMessage(
  botId: string,
  rawMessage: DiscordMessageWire,
  cache: DiscordChannelCache,
): {
  readonly message: Message
  readonly target: ChannelTarget
  readonly author: MessageAuthor
} | null {
  if (rawMessage.author === undefined) return null

  const inlineChannel = extractInlineMessageChannel(rawMessage, cache)
  const channelCtx = resolveChannelAndTarget(
    botId,
    rawMessage.channel_id,
    rawMessage.guild_id,
    inlineChannel,
    rawMessage.channel_type,
    cache,
  )
  const author = buildDiscordMessageAuthor(botId, rawMessage.author, rawMessage.member)
  const elements = parseDiscordMessageToElements(rawMessage)
  const quote = extractDiscordQuoteRef(rawMessage)
  const createdAt = parseTimestampMs(rawMessage.timestamp, Date.now())
  const updatedAt =
    rawMessage.edited_timestamp !== undefined && rawMessage.edited_timestamp !== null
      ? parseTimestampMs(rawMessage.edited_timestamp, createdAt)
      : undefined
  const metadata = buildMessageMetadata(channelCtx)

  const message: Message = Object.freeze({
    id: String(rawMessage.id),
    elements,
    text: h.toPlainText(elements),
    channel: channelCtx.channel,
    guild: channelCtx.target.guildId !== undefined ? { id: channelCtx.target.guildId } : undefined,
    author,
    ...(quote !== undefined ? { quote } : {}),
    createdAt,
    ...(updatedAt !== undefined ? { updatedAt } : {}),
    ...(metadata !== undefined ? { metadata } : {}),
  })
  return { message, target: channelCtx.target, author }
}

/**
 * Normalize a Discord `MESSAGE_CREATE` payload into a `protocol/message` event.
 *
 * @param botId - Receiving Discord bot ID.
 * @param rawMessage - Inbound Discord `MESSAGE_CREATE` wire payload.
 * @param cache - Active {@link DiscordChannelCache}.
 * @returns {@link InboundMessageEvent}, or `null` if payload lacks an author.
 */
export function buildDiscordInboundMessageEvent(
  botId: string,
  rawMessage: DiscordMessageWire,
  cache: DiscordChannelCache,
): InboundMessageEvent | null {
  const normalized = normalizeDiscordMessage(botId, rawMessage, cache)
  if (normalized === null) return null

  return {
    eventId: randomUUID(),
    type: 'message',
    platform: DISCORD_PLATFORM_KEY,
    botId,
    timestamp: normalized.message.createdAt,
    target: normalized.target,
    message: normalized.message,
    author: normalized.author,
    raw: rawMessage,
  }
}

/**
 * Normalize a Discord `MESSAGE_UPDATE` payload into a `protocol/message-updated` event.
 *
 * Ignores partial embed-only updates emitted by Discord without an `author`.
 *
 * @param botId - Receiving Discord bot ID.
 * @param rawMessage - Inbound Discord `MESSAGE_UPDATE` wire payload.
 * @param cache - Active {@link DiscordChannelCache}.
 * @returns {@link MessageUpdatedEvent}, or `null` for partial embed-only updates.
 */
export function buildDiscordMessageUpdatedEvent(
  botId: string,
  rawMessage: DiscordMessageWire,
  cache: DiscordChannelCache,
): MessageUpdatedEvent | null {
  const normalized = normalizeDiscordMessage(botId, rawMessage, cache)
  if (normalized === null) return null

  return {
    eventId: randomUUID(),
    type: 'message-updated',
    platform: DISCORD_PLATFORM_KEY,
    botId,
    timestamp: normalized.message.updatedAt ?? Date.now(),
    target: normalized.target,
    message: normalized.message,
    raw: rawMessage,
  }
}

/**
 * Normalize a Discord `MESSAGE_DELETE` payload into a `protocol/message-deleted` event.
 *
 * @param botId - Receiving Discord bot ID.
 * @param payload - Inbound Discord `MESSAGE_DELETE` wire payload.
 * @param cache - Active {@link DiscordChannelCache}.
 * @returns {@link MessageDeletedEvent}.
 */
export function buildDiscordMessageDeletedEvent(
  botId: string,
  payload: DiscordMessageDeleteWire,
  cache: DiscordChannelCache,
): MessageDeletedEvent {
  const channelCtx = resolveChannelAndTarget(
    botId,
    payload.channel_id,
    payload.guild_id,
    undefined,
    undefined,
    cache,
  )
  return {
    eventId: randomUUID(),
    type: 'message-deleted',
    platform: DISCORD_PLATFORM_KEY,
    botId,
    timestamp: Date.now(),
    target: channelCtx.target,
    messageId: String(payload.id),
    raw: payload,
  }
}

/**
 * Flatten nested Discord Slash Command subcommand groups, subcommands, and leaf
 * arguments into a space-delimited `commandPath` and flat option map.
 *
 * @param commandName - Root Slash Command name.
 * @param options - Optional nested Discord interaction option tree.
 * @returns {@link NormalizedSlashCommand} matching `@elysia-ai/runtime` `CommandService`.
 */
export function flattenSlashCommandOptions(
  commandName: string,
  options?: readonly DiscordInteractionOptionWire[],
): NormalizedSlashCommand {
  const pathSegments: string[] = [commandName]
  const values: Record<string, unknown> = {}

  let currentOptions = options
  while (currentOptions !== undefined && currentOptions.length > 0) {
    const first = currentOptions[0]
    if (
      first !== undefined &&
      (first.type === DiscordApplicationCommandOptionType.SUB_COMMAND_GROUP ||
        first.type === DiscordApplicationCommandOptionType.SUB_COMMAND)
    ) {
      pathSegments.push(first.name)
      currentOptions = first.options
      continue
    }
    for (const option of currentOptions) {
      values[option.name] = option.value
    }
    break
  }

  return Object.freeze({
    commandPath: pathSegments.join(' '),
    values: Object.freeze(values),
  })
}

function buildSlashCommandInteractionEvent(
  botId: string,
  interaction: DiscordInteractionWire,
  target: ChannelTarget,
  author: MessageAuthor,
): InteractionEvent | null {
  const rootName = interaction.data?.name
  if (rootName === undefined || rootName.length === 0) return null
  const flattened = flattenSlashCommandOptions(rootName, interaction.data?.options)
  return {
    eventId: randomUUID(),
    type: 'interaction',
    kind: InteractionKind.COMMAND,
    platform: DISCORD_PLATFORM_KEY,
    botId,
    timestamp: Date.now(),
    interactionId: String(interaction.id),
    interactionToken: interaction.token,
    target,
    author,
    actionId: flattened.commandPath,
    values: flattened.values,
    raw: interaction,
  }
}

function buildComponentInteractionEvent(
  botId: string,
  interaction: DiscordInteractionWire,
  target: ChannelTarget,
  author: MessageAuthor,
  resolveCustomId?: DiscordCustomIdResolver,
): InteractionEvent | null {
  const rawCustomId = interaction.data?.custom_id
  if (rawCustomId === undefined || rawCustomId.length === 0) return null
  const actionId = resolveCustomId !== undefined ? resolveCustomId(rawCustomId) : rawCustomId
  const componentType = interaction.data?.component_type
  const selectedValues = interaction.data?.values
  return {
    eventId: randomUUID(),
    type: 'interaction',
    kind: InteractionKind.BUTTON,
    platform: DISCORD_PLATFORM_KEY,
    botId,
    timestamp: Date.now(),
    interactionId: String(interaction.id),
    interactionToken: interaction.token,
    target,
    author,
    actionId,
    messageId: interaction.message !== undefined ? String(interaction.message.id) : undefined,
    values: Object.freeze({
      ...(componentType !== undefined ? { componentType } : {}),
      ...(selectedValues !== undefined ? { values: Object.freeze([...selectedValues]) } : {}),
    }),
    raw: interaction,
  }
}

/**
 * Normalize a Discord `INTERACTION_CREATE` payload (`APPLICATION_COMMAND` or
 * `MESSAGE_COMPONENT`) into a universal `protocol/interaction` {@link InteractionEvent}.
 *
 * @param botId - Receiving Discord bot ID.
 * @param interaction - Inbound Discord interaction wire payload.
 * @param cache - Active {@link DiscordChannelCache}.
 * @param resolveCustomId - Optional resolver restoring hashed `ecid:` `custom_id` tokens.
 * @returns {@link InteractionEvent}, or `null` for unsupported/incomplete interactions.
 */
export function buildDiscordInteractionEvent(
  botId: string,
  interaction: DiscordInteractionWire,
  cache: DiscordChannelCache,
  resolveCustomId?: DiscordCustomIdResolver,
): InteractionEvent | null {
  const rawUser = interaction.member?.user ?? interaction.user
  const rawChannelId = interaction.channel_id ?? interaction.channel?.id
  if (rawUser === undefined || rawChannelId === undefined || interaction.data === undefined) {
    return null
  }

  const channelCtx = resolveChannelAndTarget(
    botId,
    rawChannelId,
    interaction.guild_id,
    interaction.channel,
    interaction.channel?.type,
    cache,
  )
  const author = buildDiscordMessageAuthor(botId, rawUser, interaction.member)

  if (interaction.type === DiscordInteractionType.APPLICATION_COMMAND) {
    return buildSlashCommandInteractionEvent(botId, interaction, channelCtx.target, author)
  }
  if (interaction.type === DiscordInteractionType.MESSAGE_COMPONENT) {
    return buildComponentInteractionEvent(
      botId,
      interaction,
      channelCtx.target,
      author,
      resolveCustomId,
    )
  }
  return null
}

/**
 * Normalize a Discord `GUILD_MEMBER_ADD`/`REMOVE`/`UPDATE` payload into a
 * `protocol/guild-member-changed` event.
 *
 * @param botId - Receiving Discord bot ID.
 * @param action - Membership change action (`added`, `removed`, or `updated`).
 * @param payload - Inbound Discord guild member event wire payload.
 * @returns {@link GuildMemberChangedEvent}, or `null` if `user` is absent.
 */
export function buildDiscordGuildMemberEvent(
  botId: string,
  action: GuildMemberChangeAction,
  payload: DiscordGuildMemberEventWire,
): GuildMemberChangedEvent | null {
  if (payload.user === undefined) return null
  const user = normalizeDiscordUser(payload.user)
  const joinedAt = payload.joined_at !== undefined ? Date.parse(payload.joined_at) : Number.NaN
  return {
    eventId: randomUUID(),
    type: 'guild-member-changed',
    platform: DISCORD_PLATFORM_KEY,
    botId,
    timestamp: Date.now(),
    action,
    guild: { id: String(payload.guild_id) },
    user,
    member: {
      user,
      nick: payload.nick ?? undefined,
      roles: payload.roles !== undefined ? Object.freeze(payload.roles.map(String)) : undefined,
      joinedAt: Number.isFinite(joinedAt) ? joinedAt : undefined,
    },
    raw: payload,
  }
}
