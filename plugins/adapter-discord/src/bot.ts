/**
 * Discord {@link Bot} implementation (`DiscordBot`) and outbound {@link MessageEncoder}
 * (`DiscordMessageEncoder`) supporting 2000-character safe chunking, native ActionRow
 * buttons, Embed cards, Threads, Slash Command synchronization, interaction responses
 * (`DEFERRED_UPDATE_MESSAGE` / `UPDATE_MESSAGE`), and throttled in-place streaming edits.
 */

import type { CancellableOptions, Context } from '@elysia-ai/kernel'
import {
  Bot,
  type BotCapabilities,
  type Channel,
  type ChannelTarget,
  createProtocolError,
  type Element,
  ElementType,
  type Fragment,
  type Guild,
  INTERNAL_MEDIA_URI_PREFIX,
  type Login,
  type Message,
  MessageEncoder,
  ProtocolErrorCode,
  type SendOptions,
  type User,
} from '@elysia-ai/protocol'
import {
  buildDiscordActionRows,
  buildDiscordEditPayload,
  buildDiscordEmbedFromCard,
  DiscordCustomIdStore,
  formatDiscordInlineElement,
  projectDiscordSlashCommand,
  splitDiscordText,
} from './codec.ts'
import { buildDiscordCapabilities, type DiscordConfig } from './config.ts'
import {
  DISCORD_PLATFORM_KEY,
  DiscordChannelType,
  DiscordInteractionCallbackType,
  DiscordMessageFlag,
} from './constants.ts'
import {
  type DiscordChannelCache,
  normalizeDiscordChannel,
  normalizeDiscordMessage,
  normalizeDiscordUser,
} from './normalizer.ts'
import type { DiscordRestClient } from './rest-client.ts'
import { buildDiscordMessageKey, DiscordStreamEditor } from './stream-editor.ts'
import type {
  DiscordActionRowComponent,
  DiscordChannelWire,
  DiscordCreateMessageBody,
  DiscordEmbed,
  DiscordGuildCreateWire,
  DiscordMessageWire,
  DiscordRegisteredSlashCommand,
  DiscordSlashCommandInput,
  DiscordUploadAttachment,
  DiscordUserWire,
  SleepFn,
} from './types.ts'

const MAX_DISCORD_EMBEDS = 10
const MAX_TRACKED_INTERACTIONS = 2_048
const DATA_URI_PREFIX = 'data:'
const HTTP_URL_PREFIX = 'http://'
const HTTPS_URL_PREFIX = 'https://'
const HTTP_STATUS_BAD_REQUEST = 400
const DEFAULT_THREAD_AUTO_ARCHIVE_MINUTES = 1_440

/** Constructor dependencies accepted by {@link DiscordBot}. */
export interface DiscordBotOptions {
  /** Validated Discord adapter configuration. */
  readonly config: DiscordConfig
  /** Shared Discord REST API v10 client. */
  readonly restClient: DiscordRestClient
  /** Shared channel/thread metadata cache owned by the adapter. */
  readonly channelCache: DiscordChannelCache
  /** Optional Discord application ID (defaults to `config.applicationId ?? botId`). */
  readonly applicationId?: string
  /** Optional wall-clock returning epoch milliseconds for streaming edit throttle tests. */
  readonly now?: () => number
  /** Optional abortable sleep helper for deterministic streaming edit throttle tests. */
  readonly sleep?: SleepFn
}

/** Optional parameters for replying to a Discord interaction via {@link DiscordBot.replyInteraction}. */
export interface DiscordInteractionReplyOptions extends CancellableOptions {
  /** One-time Discord interaction token copied from `InteractionEvent.interactionToken`. */
  readonly interactionToken?: string
  /** When `true`, sets Discord's `EPHEMERAL` message flag (`1 << 6`). */
  readonly isEphemeral?: boolean
}

/** Optional parameters for updating an interaction message via {@link DiscordBot.updateInteractionMessage}. */
export interface DiscordInteractionUpdateOptions extends CancellableOptions {
  /** One-time Discord interaction token copied from `InteractionEvent.interactionToken`. */
  readonly interactionToken?: string
}

/** Parameters accepted by {@link DiscordBot.createThread}. */
export interface DiscordCreateThreadOptions extends CancellableOptions {
  /** Human-readable name for the new Discord thread (`1..100` characters). */
  readonly name: string
  /** Optional Discord thread channel type (defaults to `PUBLIC_THREAD = 11`). */
  readonly type?:
    | typeof DiscordChannelType.PUBLIC_THREAD
    | typeof DiscordChannelType.PRIVATE_THREAD
    | typeof DiscordChannelType.ANNOUNCEMENT_THREAD
  /** Optional starting message ID to branch the thread from a specific message. */
  readonly messageId?: string
  /** Auto-archive duration in minutes (defaults to `1440` = 24 hours). */
  readonly autoArchiveDuration?: number
}

/** Parameters accepted by {@link DiscordBot.syncSlashCommands}. */
export interface DiscordSyncSlashCommandsOptions extends CancellableOptions {
  /** Optional guild ID for instant guild-scoped command sync; global sync when omitted. */
  readonly guildId?: string
}

interface TrackedInteractionState {
  readonly token: string
  readonly type: number
  isAcked: boolean
}

interface RawDiscordPayloadOverride {
  readonly content?: string
  readonly embeds?: readonly DiscordEmbed[]
  readonly flags?: number
}

function buildDiscordEditSignature(payload: {
  readonly content?: string
  readonly embeds?: readonly DiscordEmbed[]
  readonly components?: readonly DiscordActionRowComponent[]
}): string {
  return JSON.stringify({
    content: payload.content ?? '',
    embeds: payload.embeds ?? [],
    components: payload.components ?? [],
  })
}

/**
 * Resolve the effective Discord REST channel snowflake ID for an outbound {@link ChannelTarget}.
 *
 * Discord threads are first-class channels addressed by their own snowflake ID, stored in
 * `target.threadId` while `target.channelId` preserves the parent channel for `thread_isolated` routing.
 *
 * @param target - Validated outbound {@link ChannelTarget}.
 * @returns Discord REST channel snowflake ID (`target.threadId ?? target.channelId`).
 */
export function resolveDiscordTargetChannelId(target: ChannelTarget): string {
  return target.threadId ?? target.channelId
}

function isBinaryMediaUri(uri: string): boolean {
  return uri.startsWith(INTERNAL_MEDIA_URI_PREFIX) || uri.startsWith(DATA_URI_PREFIX)
}

function isHttpUrl(uri: string): boolean {
  return uri.startsWith(HTTP_URL_PREFIX) || uri.startsWith(HTTPS_URL_PREFIX)
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function evictOldestMapEntry<TKey, TValue>(map: Map<TKey, TValue>, limit: number): void {
  if (map.size < limit) return
  const oldestKey = map.keys().next().value
  if (oldestKey !== undefined) map.delete(oldestKey)
}

/**
 * Outbound {@link MessageEncoder} for Discord REST API v10 supporting:
 * - Safe 2000-character chunking (using `safeChunkLength = 1800`) preserving code fences
 * - Native `message_reference` reply quoting on the first chunk
 * - Native `ActionRow` interactive buttons and `Embed` cards on the final chunk
 * - `internal:media/` and `data:` binary upload via Discord multipart `files[n]`
 */
export class DiscordMessageEncoder extends MessageEncoder {
  private readonly discordBot: DiscordBot
  private readonly textParts: string[] = []
  private readonly embeds: DiscordEmbed[] = []
  private readonly buttons: Element<'button'>[] = []
  private readonly attachments: DiscordUploadAttachment[] = []
  private quoteMessageId: string | null = null
  private messageFlags: number | undefined

  /**
   * Construct a {@link DiscordMessageEncoder} bound to a Discord bot and target channel/thread.
   *
   * @param bot - Owning {@link DiscordBot}.
   * @param target - Validated outbound {@link ChannelTarget}.
   * @param options - Optional delivery, quote, cancellation, and filter options.
   */
  constructor(bot: DiscordBot, target: ChannelTarget, options: SendOptions = {}) {
    super(bot, target, options)
    this.discordBot = bot
  }

  protected override async visit(element: Element): Promise<void> {
    switch (element.type) {
      case ElementType.QUOTE:
        this.quoteMessageId = (element as Element<'quote'>).attrs.id
        return
      case ElementType.BUTTON:
        this.buttons.push(element as Element<'button'>)
        return
      case ElementType.CARD:
        this.visitCard(element as Element<'card'>)
        return
      case ElementType.IMAGE:
        await this.visitImage(element as Element<'image'>)
        return
      case ElementType.AUDIO:
      case ElementType.VIDEO:
      case ElementType.FILE:
        await this.visitAttachmentElement(
          element as Element<'audio'> | Element<'video'> | Element<'file'>,
        )
        return
      case ElementType.RAW:
        this.visitRaw(element as Element<'raw'>)
        return
      default: {
        const inline = formatDiscordInlineElement(element)
        if (inline !== null) this.textParts.push(inline)
      }
    }
  }

  protected override async flush(): Promise<void> {
    const staged = this.takeStagedPayload()
    const hasRichParts =
      staged.embeds.length > 0 || staged.buttons.length > 0 || staged.attachments.length > 0
    if (staged.text.length === 0 && !hasRichParts) return

    const textChunks =
      staged.text.length > 0
        ? splitDiscordText(staged.text, this.discordBot.capabilities.safeChunkLength)
        : ['']
    const discordChannelId = resolveDiscordTargetChannelId(this.target)
    const components = buildDiscordActionRows(staged.buttons, (actionId) =>
      this.discordBot.encodeCustomId(actionId),
    )

    for (const [index, chunkContent] of textChunks.entries()) {
      this.options.signal?.throwIfAborted()
      const isFirst = index === 0
      const isLast = index === textChunks.length - 1

      const body: DiscordCreateMessageBody = {
        ...(chunkContent.length > 0 ? { content: chunkContent } : {}),
        ...(isFirst && staged.quoteMessageId !== null
          ? { message_reference: { message_id: staged.quoteMessageId, fail_if_not_exists: false } }
          : {}),
        ...(isLast && staged.embeds.length > 0
          ? { embeds: staged.embeds.slice(0, MAX_DISCORD_EMBEDS) }
          : {}),
        ...(isLast && components.length > 0 ? { components } : {}),
        ...(isLast && staged.flags !== undefined ? { flags: staged.flags } : {}),
      }
      const created = await this.discordBot.postChannelMessage(
        discordChannelId,
        body,
        isLast ? staged.attachments : undefined,
        this.options,
      )
      const sentId = String(created.id)
      this.discordBot.recordSentMessageContent(
        discordChannelId,
        sentId,
        buildDiscordEditSignature(body),
      )
      this.results.push(sentId)
    }
  }

  private takeStagedPayload(): {
    readonly text: string
    readonly embeds: readonly DiscordEmbed[]
    readonly buttons: readonly Element<'button'>[]
    readonly attachments: readonly DiscordUploadAttachment[]
    readonly quoteMessageId: string | null
    readonly flags: number | undefined
  } {
    const staged = {
      text: this.textParts.join(''),
      embeds: [...this.embeds],
      buttons: [...this.buttons],
      attachments: [...this.attachments],
      quoteMessageId: this.quoteMessageId,
      flags: this.messageFlags,
    }
    this.textParts.length = 0
    this.embeds.length = 0
    this.buttons.length = 0
    this.attachments.length = 0
    this.quoteMessageId = null
    this.messageFlags = undefined
    return staged
  }

  private visitCard(card: Element<'card'>): void {
    const built = buildDiscordEmbedFromCard(card)
    if (this.embeds.length < MAX_DISCORD_EMBEDS) {
      this.embeds.push(built.embed)
    }
    this.buttons.push(...built.buttons)
  }

  private async visitImage(element: Element<'image'>): Promise<void> {
    const { src, alt } = element.attrs
    if (isBinaryMediaUri(src)) {
      const resolved = await this.discordBot.ctx.protocol.resolveMedia(src, this.options)
      this.attachments.push({
        filename: resolved.filename,
        mime: resolved.mime,
        data: resolved.data,
      })
      return
    }
    if (isHttpUrl(src) && this.embeds.length < MAX_DISCORD_EMBEDS) {
      this.embeds.push({ image: { url: src } })
      return
    }
    this.textParts.push(alt ? `[${alt}](${src})` : src)
  }

  private async visitAttachmentElement(
    element: Element<'audio'> | Element<'video'> | Element<'file'>,
  ): Promise<void> {
    const { src } = element.attrs
    if (isBinaryMediaUri(src)) {
      const resolved = await this.discordBot.ctx.protocol.resolveMedia(src, this.options)
      const filename =
        element.type === ElementType.FILE
          ? (element as Element<'file'>).attrs.filename
          : resolved.filename
      this.attachments.push({ filename, mime: resolved.mime, data: resolved.data })
      return
    }
    const label =
      element.type === ElementType.FILE
        ? (element as Element<'file'>).attrs.filename
        : element.type === ElementType.AUDIO
          ? ((element as Element<'audio'>).attrs.title ?? 'audio')
          : 'video'
    this.textParts.push(`[${label}](${src})`)
  }

  private visitRaw(element: Element<'raw'>): void {
    if (element.attrs.platform !== DISCORD_PLATFORM_KEY) {
      if (element.attrs.fallbackText !== undefined) {
        this.textParts.push(element.attrs.fallbackText)
      }
      return
    }
    const payload = element.attrs.payload
    if (typeof payload === 'string') {
      this.textParts.push(payload)
      return
    }
    if (!isPlainObject(payload)) return
    const typed = payload as RawDiscordPayloadOverride
    if (typeof typed.content === 'string') this.textParts.push(typed.content)
    if (Array.isArray(typed.embeds)) {
      for (const embed of typed.embeds) {
        if (this.embeds.length < MAX_DISCORD_EMBEDS) this.embeds.push(embed)
      }
    }
    if (typeof typed.flags === 'number') this.messageFlags = typed.flags
  }
}

/**
 * First-class Discord API v10 {@link Bot} supporting throttled streaming edits,
 * interactive ActionRow buttons, Threads, Slash Command sync, and reactions.
 */
export class DiscordBot extends Bot {
  readonly platform = DISCORD_PLATFORM_KEY
  readonly botId: string
  readonly capabilities: BotCapabilities

  private readonly restClient: DiscordRestClient
  private readonly channelCache: DiscordChannelCache
  private readonly streamEditor: DiscordStreamEditor
  private readonly customIdStore = new DiscordCustomIdStore()
  private readonly interactions = new Map<string, TrackedInteractionState>()
  private applicationId: string

  /**
   * Construct a {@link DiscordBot} bound to a Cordis {@link Context} and Discord snowflake ID.
   *
   * @param ctx - Owning adapter plugin context (`protocol` injected).
   * @param botId - Bot's Discord user snowflake ID (from `READY.user.id`).
   * @param options - REST client, channel cache, config, and optional test seams.
   */
  constructor(ctx: Context, botId: string, options: DiscordBotOptions) {
    super(ctx)
    this.botId = String(botId)
    this.restClient = options.restClient
    this.channelCache = options.channelCache
    const minEditIntervalMs = options.config.streaming.minEditIntervalMs
    this.streamEditor = new DiscordStreamEditor({
      minIntervalMs: minEditIntervalMs,
      now: options.now,
      sleep: options.sleep,
    })
    this.applicationId = options.applicationId ?? options.config.applicationId ?? this.botId
    this.capabilities = buildDiscordCapabilities(minEditIntervalMs)
  }

  /** Update the resolved Discord application ID (learned from `READY.application.id`). */
  setApplicationId(applicationId: string): void {
    if (applicationId.length > 0) {
      this.applicationId = String(applicationId)
    }
  }

  /** Current Discord application ID used for Slash Command sync and webhook followups. */
  get currentApplicationId(): string {
    return this.applicationId
  }

  /**
   * Seed the initial rendered payload signature for a newly sent message so immediate
   * redundant `editMessage` calls with identical payloads are skipped.
   *
   * @param channelId - Discord REST channel or thread snowflake ID.
   * @param messageId - Discord message snowflake ID.
   * @param signature - Canonical payload signature produced by {@link buildDiscordEditSignature}.
   */
  recordSentMessageContent(channelId: string, messageId: string, signature: string): void {
    this.streamEditor.recordInitialContent(buildDiscordMessageKey(channelId, messageId), signature)
  }

  /**
   * Encode a button `actionId` within Discord's 100-char `custom_id` limit, mapping
   * oversized IDs losslessly to `ecid:<sha256-base64url>` in a bounded LRU store.
   *
   * @param actionId - Full button action identifier.
   * @returns Wire-safe `custom_id` (`<= 100` chars).
   */
  encodeCustomId(actionId: string): string {
    return this.customIdStore.encode(actionId)
  }

  /**
   * Restore a received Discord component `custom_id` back into its full original `actionId`.
   *
   * @param rawCustomId - Raw `custom_id` carried on `INTERACTION_CREATE`.
   * @returns Original full `actionId` string.
   */
  resolveCustomId(rawCustomId: string): string {
    return this.customIdStore.resolve(rawCustomId)
  }

  /** Record an inbound Discord interaction so reply/update methods can resolve token & ACK state. */
  trackInboundInteraction(interactionId: string, token: string, type: number): void {
    const id = String(interactionId)
    evictOldestMapEntry(this.interactions, MAX_TRACKED_INTERACTIONS)
    this.interactions.set(id, { token, type, isAcked: false })
  }

  /** Send a raw Discord message creation request to `POST /channels/:id/messages`. */
  postChannelMessage(
    channelId: string,
    body: DiscordCreateMessageBody,
    attachments?: readonly DiscordUploadAttachment[],
    options?: CancellableOptions,
  ): Promise<DiscordMessageWire> {
    return this.restClient.request<DiscordMessageWire>(
      'POST',
      `/channels/${encodeURIComponent(channelId)}/messages`,
      { body, attachments, signal: options?.signal, timeoutMs: options?.timeoutMs },
    )
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new DiscordMessageEncoder(this, target, options)
  }

  /**
   * Edit an existing Discord message in place (`PATCH /channels/:id/messages/:msgId`)
   * with payload deduplication and trailing-edge coalescing honoring
   * `capabilities.minEditIntervalMs`.
   *
   * @param target - Destination channel or thread {@link ChannelTarget}.
   * @param messageId - Target Discord message snowflake ID.
   * @param content - Updated rich-message {@link Fragment}.
   * @param options - Optional cancellation signal and timeout.
   */
  override async editMessage(
    target: ChannelTarget,
    messageId: string,
    content: Fragment,
    options?: CancellableOptions,
  ): Promise<void> {
    options?.signal?.throwIfAborted()
    const channelId = resolveDiscordTargetChannelId(target)
    const messageKey = buildDiscordMessageKey(channelId, messageId)
    const payload = buildDiscordEditPayload(content, (actionId) => this.encodeCustomId(actionId))
    const signature = buildDiscordEditSignature(payload)

    await this.streamEditor.scheduleEdit(
      messageKey,
      signature,
      async (effectiveSignal) => {
        await this.restClient.request<DiscordMessageWire>(
          'PATCH',
          `/channels/${encodeURIComponent(channelId)}/messages/${encodeURIComponent(messageId)}`,
          { body: payload, signal: effectiveSignal, timeoutMs: options?.timeoutMs },
        )
      },
      options?.signal,
    )
  }

  /** Delete a Discord message via `DELETE /channels/:id/messages/:msgId` and evict pending edit timers. */
  override async deleteMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    const channelId = resolveDiscordTargetChannelId(target)
    this.streamEditor.evictMessage(buildDiscordMessageKey(channelId, messageId))
    await this.restClient.request<void>(
      'DELETE',
      `/channels/${encodeURIComponent(channelId)}/messages/${encodeURIComponent(messageId)}`,
      options,
    )
  }

  /** Fetch a single Discord message via `GET /channels/:id/messages/:msgId`. */
  async getMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<Message> {
    const channelId = resolveDiscordTargetChannelId(target)
    const raw = await this.restClient.request<DiscordMessageWire>(
      'GET',
      `/channels/${encodeURIComponent(channelId)}/messages/${encodeURIComponent(messageId)}`,
      options,
    )
    const normalized = normalizeDiscordMessage(this.botId, raw, this.channelCache)
    if (normalized !== null) return normalized.message
    throw createProtocolError({
      code: ProtocolErrorCode.UPSTREAM_FAILED,
      message: `Discord message ${messageId} response omitted author`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }

  /** Fetch and cache channel or thread metadata via `GET /channels/:id`. */
  async getChannel(channelId: string, options?: CancellableOptions): Promise<Channel> {
    const raw = await this.restClient.request<DiscordChannelWire>(
      'GET',
      `/channels/${encodeURIComponent(channelId)}`,
      options,
    )
    this.channelCache.upsertChannel(raw)
    return normalizeDiscordChannel(raw)
  }

  /**
   * Create a new Discord Thread under `parentChannelId` (optionally branched from `messageId`)
   * and cache its `parentId` immediately for `thread_isolated` routing.
   *
   * @param parentChannelId - Parent guild text/announcement/forum channel ID.
   * @param options - Thread title, thread type, optional starter message ID, and archive timeout.
   * @returns Normalized thread {@link Channel} carrying `parentId`.
   */
  async createThread(
    parentChannelId: string,
    options: DiscordCreateThreadOptions,
  ): Promise<Channel> {
    const encodedParent = encodeURIComponent(parentChannelId)
    const endpoint =
      options.messageId !== undefined
        ? `/channels/${encodedParent}/messages/${encodeURIComponent(options.messageId)}/threads`
        : `/channels/${encodedParent}/threads`
    const body =
      options.messageId !== undefined
        ? {
            name: options.name,
            auto_archive_duration:
              options.autoArchiveDuration ?? DEFAULT_THREAD_AUTO_ARCHIVE_MINUTES,
          }
        : {
            name: options.name,
            type: options.type ?? DiscordChannelType.PUBLIC_THREAD,
            auto_archive_duration:
              options.autoArchiveDuration ?? DEFAULT_THREAD_AUTO_ARCHIVE_MINUTES,
          }

    const raw = await this.restClient.request<DiscordChannelWire>('POST', endpoint, {
      body,
      signal: options.signal,
      timeoutMs: options.timeoutMs,
    })
    const enriched: DiscordChannelWire = { ...raw, parent_id: raw.parent_id ?? parentChannelId }
    this.channelCache.upsertChannel(enriched)
    return normalizeDiscordChannel(enriched)
  }

  /** Create a Discord thread under `parentChannelId` satisfying `ProtocolMethods['channel.create']`. */
  async createChannel(
    parentChannelId: string,
    params: { readonly name: string; readonly messageId?: string },
    options?: CancellableOptions,
  ): Promise<Channel> {
    return this.createThread(parentChannelId, { ...params, ...options })
  }

  /** Fetch guild details via `GET /guilds/:id`. */
  async getGuild(guildId: string, options?: CancellableOptions): Promise<Guild> {
    const raw = await this.restClient.request<DiscordGuildCreateWire>(
      'GET',
      `/guilds/${encodeURIComponent(guildId)}`,
      options,
    )
    return Object.freeze({
      id: String(raw.id),
      name: raw.name,
      memberCount: raw.member_count,
    })
  }

  /** Add an emoji reaction to a Discord message. */
  async createReaction(
    target: ChannelTarget,
    messageId: string,
    emoji: string,
    options?: CancellableOptions,
  ): Promise<void> {
    const channelId = resolveDiscordTargetChannelId(target)
    await this.restClient.request<void>(
      'PUT',
      `/channels/${encodeURIComponent(channelId)}/messages/${encodeURIComponent(messageId)}/reactions/${encodeURIComponent(emoji)}/@me`,
      options,
    )
  }

  /** Remove the bot's own emoji reaction from a Discord message. */
  async deleteReaction(
    target: ChannelTarget,
    messageId: string,
    emoji: string,
    options?: CancellableOptions,
  ): Promise<void> {
    const channelId = resolveDiscordTargetChannelId(target)
    await this.restClient.request<void>(
      'DELETE',
      `/channels/${encodeURIComponent(channelId)}/messages/${encodeURIComponent(messageId)}/reactions/${encodeURIComponent(emoji)}/@me`,
      options,
    )
  }

  /**
   * Immediately acknowledge a Discord `MESSAGE_COMPONENT` button interaction with
   * `DEFERRED_UPDATE_MESSAGE` (`type: 6`) so Discord suppresses loading spinners.
   *
   * @param interactionId - Discord interaction snowflake ID.
   * @param interactionToken - One-time Discord interaction token.
   * @param options - Optional cancellation signal and timeout.
   */
  async deferComponentUpdate(
    interactionId: string,
    interactionToken: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.restClient.request<void>(
      'POST',
      `/interactions/${encodeURIComponent(interactionId)}/${encodeURIComponent(interactionToken)}/callback`,
      {
        body: { type: DiscordInteractionCallbackType.DEFERRED_UPDATE_MESSAGE },
        isUnauthenticated: true,
        extraSecrets: [interactionToken],
        signal: options?.signal,
        timeoutMs: options?.timeoutMs,
      },
    )
    this.markInteractionAcked(interactionId, interactionToken)
  }

  /**
   * Reply to an inbound Discord Slash Command or button interaction.
   *
   * Uses `CHANNEL_MESSAGE_WITH_SOURCE` (`type: 4`) when unacknowledged, or falls back to
   * Discord's webhook followup endpoint (`POST /webhooks/:appId/:token`) when already deferred.
   *
   * @param interactionId - Discord interaction snowflake ID.
   * @param content - Reply {@link Fragment}.
   * @param options - Interaction token, ephemeral flag, and cancellation options.
   */
  async replyInteraction(
    interactionId: string,
    content: Fragment,
    options: DiscordInteractionReplyOptions = {},
  ): Promise<void> {
    const { token, isAcked } = this.resolveInteractionState(interactionId, options.interactionToken)
    const encoded = buildDiscordEditPayload(content, (actionId) => this.encodeCustomId(actionId))
    const callbackPayload = {
      ...encoded,
      ...(options.isEphemeral === true ? { flags: DiscordMessageFlag.EPHEMERAL } : {}),
    }

    if (!isAcked) {
      await this.restClient.request<void>(
        'POST',
        `/interactions/${encodeURIComponent(interactionId)}/${encodeURIComponent(token)}/callback`,
        {
          body: {
            type: DiscordInteractionCallbackType.CHANNEL_MESSAGE_WITH_SOURCE,
            data: callbackPayload,
          },
          isUnauthenticated: true,
          extraSecrets: [token],
          signal: options.signal,
          timeoutMs: options.timeoutMs,
        },
      )
      this.markInteractionAcked(interactionId, token)
      return
    }

    await this.restClient.request<DiscordMessageWire>(
      'POST',
      `/webhooks/${encodeURIComponent(this.applicationId)}/${encodeURIComponent(token)}`,
      {
        body: callbackPayload,
        isUnauthenticated: true,
        extraSecrets: [token],
        signal: options.signal,
        timeoutMs: options.timeoutMs,
      },
    )
  }

  /**
   * Update the originating message of a Discord component interaction in place.
   *
   * Uses `UPDATE_MESSAGE` (`type: 7`) when unacknowledged, or edits `@original` via
   * `PATCH /webhooks/:appId/:token/messages/@original` when previously deferred with
   * `DEFERRED_UPDATE_MESSAGE` (`type: 6`).
   *
   * @param interactionId - Discord interaction snowflake ID.
   * @param content - Replacement {@link Fragment} (omitted buttons clear existing ActionRows).
   * @param options - Interaction token and cancellation options.
   */
  async updateInteractionMessage(
    interactionId: string,
    content: Fragment,
    options: DiscordInteractionUpdateOptions = {},
  ): Promise<void> {
    const { token, isAcked } = this.resolveInteractionState(interactionId, options.interactionToken)
    const payload = buildDiscordEditPayload(content, (actionId) => this.encodeCustomId(actionId))

    if (!isAcked) {
      await this.restClient.request<void>(
        'POST',
        `/interactions/${encodeURIComponent(interactionId)}/${encodeURIComponent(token)}/callback`,
        {
          body: { type: DiscordInteractionCallbackType.UPDATE_MESSAGE, data: payload },
          isUnauthenticated: true,
          extraSecrets: [token],
          signal: options.signal,
          timeoutMs: options.timeoutMs,
        },
      )
      this.markInteractionAcked(interactionId, token)
      return
    }

    await this.restClient.request<DiscordMessageWire>(
      'PATCH',
      `/webhooks/${encodeURIComponent(this.applicationId)}/${encodeURIComponent(token)}/messages/@original`,
      {
        body: payload,
        isUnauthenticated: true,
        extraSecrets: [token],
        signal: options.signal,
        timeoutMs: options.timeoutMs,
      },
    )
  }

  /**
   * Bulk-synchronize Discord Application Slash Commands globally or for a specific guild.
   *
   * Accepts both native {@link DiscordSlashCommandDefinition} entries and `@elysia-ai/runtime`
   * `CommandService.syncNativeCommands()` descriptors (projecting Zod `argsSchema` and stripping
   * non-wire fields), and supports passing either an options object or a bare `AbortSignal`.
   *
   * @param commands - Slash command definitions or runtime native command descriptors.
   * @param optionsOrSignal - Optional guild/timeout/signal options or a bare `AbortSignal`.
   * @returns Registered Slash Command metadata returned by Discord REST API v10.
   */
  async syncSlashCommands(
    commands: readonly DiscordSlashCommandInput[],
    optionsOrSignal?: DiscordSyncSlashCommandsOptions | AbortSignal,
  ): Promise<readonly DiscordRegisteredSlashCommand[]> {
    const options: DiscordSyncSlashCommandsOptions =
      optionsOrSignal instanceof AbortSignal ? { signal: optionsOrSignal } : (optionsOrSignal ?? {})
    const projectedCommands = commands.map(projectDiscordSlashCommand)
    const appId = encodeURIComponent(this.applicationId)
    const endpoint =
      options.guildId !== undefined
        ? `/applications/${appId}/guilds/${encodeURIComponent(options.guildId)}/commands`
        : `/applications/${appId}/commands`
    return this.restClient.request<readonly DiscordRegisteredSlashCommand[]>('PUT', endpoint, {
      body: projectedCommands,
      signal: options.signal,
      timeoutMs: options.timeoutMs,
    })
  }

  /** Refresh the bot's own Discord profile via `GET /users/@me` and return a {@link Login} snapshot. */
  async getLogin(options?: CancellableOptions): Promise<Login> {
    const rawUser = await this.restClient.request<DiscordUserWire>('GET', '/users/@me', options)
    this.setUser(normalizeDiscordUser({ ...rawUser, bot: rawUser.bot ?? true }))
    return this.toLogin()
  }

  /** Fetch a Discord user profile via `GET /users/:id`. */
  async getUser(userId: string, options?: CancellableOptions): Promise<User> {
    const rawUser = await this.restClient.request<DiscordUserWire>(
      'GET',
      `/users/${encodeURIComponent(userId)}`,
      options,
    )
    return normalizeDiscordUser(rawUser)
  }

  /**
   * Release pending streaming edit timers and internal interaction/customId caches
   * during adapter teardown.
   */
  dispose(): void {
    this.streamEditor.dispose()
    this.customIdStore.clear()
    this.interactions.clear()
  }

  private resolveInteractionState(
    interactionId: string,
    explicitToken: string | undefined,
  ): { readonly token: string; readonly isAcked: boolean } {
    const tracked = this.interactions.get(String(interactionId))
    const token = explicitToken ?? tracked?.token
    if (token === undefined || token.length === 0) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Missing interactionToken for Discord interaction "${interactionId}"`,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    return { token, isAcked: tracked?.isAcked === true }
  }

  private markInteractionAcked(interactionId: string, token: string): void {
    const id = String(interactionId)
    const existing = this.interactions.get(id)
    if (existing !== undefined) {
      existing.isAcked = true
      return
    }
    evictOldestMapEntry(this.interactions, MAX_TRACKED_INTERACTIONS)
    this.interactions.set(id, { token, type: 0, isAcked: true })
  }
}
