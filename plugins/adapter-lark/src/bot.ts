/**
 * Lark/Feishu {@link Bot} implementation (`LarkBot`), coalescing streaming-edit throttler
 * (`StreamingEditThrottler`), and outbound {@link MessageEncoder} (`LarkMessageEncoder`).
 */

import type { CancellableOptions, Context } from '@elysia-ai/kernel'
import {
  Bot,
  type BotCapabilities,
  type ChannelTarget,
  ChannelType,
  createProtocolError,
  type Element,
  ElementType,
  type Fragment,
  type Guild,
  h,
  INTERNAL_MEDIA_URI_PREFIX,
  type Login,
  type Message,
  MessageEncoder,
  ProtocolErrorCode,
  type ResolvedMedia,
  type SendOptions,
  type User,
} from '@elysia-ai/protocol'
import type { LarkApiClient } from './api-client.ts'
import {
  buildLarkCardActionResponse,
  buildLarkInteractiveCard,
  hasLarkInteractiveElements,
  type LarkCardActionCallbackResponse,
} from './card-builder.ts'
import { LARK_CAPABILITIES, LARK_PLATFORM, type LarkConfig } from './config.ts'
import { parseLarkInboundMessageContent, renderElementsToLarkText } from './elements-codec.ts'

const LARK_IMAGE_URI_PREFIX = 'lark:image:'
const LARK_FILE_URI_PREFIX = 'lark:file:'
const LARK_CHAT_ID_PREFIX = 'oc_'
const LARK_MESSAGE_ID_PREFIX = 'om_'
const DATA_URI_PREFIX = 'data:'
const IMAGE_MIME_PREFIX = 'image/'
const MAX_TRACKED_EDIT_STATES = 1_024
const MAX_TRACKED_INTERACTIONS = 512
const MAX_TRACKED_CHAT_ROLES = 512
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const DEFAULT_INTERACTION_ACK_TEXT = '操作已受理'

/**
 * Cached enterprise group role and manager metadata for a single Lark `chat_id`.
 */
export interface EnterpriseChatRoleSnapshot {
  readonly ownerId?: string
  readonly managerIds: readonly string[]
  readonly chatMode?: string
  readonly tenantKey?: string
  readonly expiresAt: number
}

/**
 * Constructor dependencies for {@link LarkBot}.
 */
export interface LarkBotOptions {
  /** Validated Lark adapter configuration. */
  readonly config: LarkConfig
  /** Authenticated Lark Open Platform REST client. */
  readonly apiClient: LarkApiClient
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Options accepted by {@link LarkBot.replyInteraction}.
 */
export interface ReplyLarkInteractionOptions extends CancellableOptions {
  /** Optional interaction token carried on the {@link InteractionEvent}. */
  readonly interactionToken?: string
  /** Optional toast severity level when responding synchronously to a card callback. */
  readonly toastType?: 'info' | 'success' | 'warning' | 'error'
  /** Whether to also return an immediate replacement card in the callback response. */
  readonly shouldUpdateCard?: boolean
}

interface PendingStreamingEdit {
  cardJson: string
  readonly resolvers: Array<() => void>
  readonly rejecters: Array<(error: unknown) => void>
  timer: ReturnType<typeof setTimeout> | null
}

interface StreamingEditState {
  lastSentAt: number
  lastCardJson: string | null
  pending: PendingStreamingEdit | null
}

interface PendingCardCallbackContext {
  readonly target: ChannelTarget
  readonly messageId: string | undefined
  resolveCallback: ((response: LarkCardActionCallbackResponse) => void) | null
}

function splitTextIntoChunks(content: string, maxChunkLength: number): string[] {
  if (content.length <= maxChunkLength) return [content]
  const chunks: string[] = []
  let cursor = 0
  while (cursor < content.length) {
    let end = Math.min(content.length, cursor + maxChunkLength)
    if (end < content.length) {
      const lastNewline = content.lastIndexOf('\n', end - 1)
      if (lastNewline >= cursor) end = lastNewline + 1
    }
    chunks.push(content.slice(cursor, end))
    cursor = end
  }
  return chunks
}

function evictOldestIfFull<TKey, TValue>(map: Map<TKey, TValue>, limit: number): void {
  if (map.size < limit) return
  const oldestKey = map.keys().next().value
  if (oldestKey !== undefined) map.delete(oldestKey)
}

function createStoppingOfflineError(botId: string): Error {
  return createProtocolError({
    code: ProtocolErrorCode.BOT_OFFLINE,
    message: `Lark bot ${botId} is stopping`,
    httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
    retryable: true,
    details: { platform: LARK_PLATFORM, botId },
  })
}

/**
 * Coalescing per-message throttler for Lark `PATCH /open-apis/im/v1/messages/:message_id`
 * streaming card updates.
 *
 * Suppresses identical consecutive payloads and collapses rapid bursts within
 * `minEditIntervalMs` into a single trailing `PATCH` containing the latest state.
 */
export class StreamingEditThrottler {
  private readonly minEditIntervalMs: number
  private readonly now: () => number
  private readonly states = new Map<string, StreamingEditState>()

  /**
   * Construct a {@link StreamingEditThrottler}.
   *
   * @param minEditIntervalMs - Minimum interval between consecutive `PATCH` calls per message.
   * @param now - Optional injectable clock returning epoch milliseconds.
   */
  constructor(minEditIntervalMs: number, now: () => number = Date.now) {
    this.minEditIntervalMs = Math.max(0, minEditIntervalMs)
    this.now = now
  }

  /**
   * Schedule a throttled, deduplicated interactive card `PATCH` for `messageId`.
   *
   * @param messageId - Target Lark interactive card message ID.
   * @param cardJson - Serialized Lark Interactive Card JSON string.
   * @param dispatch - Async function performing the actual `PATCH` request.
   * @param signal - Optional cancellation signal for this caller.
   */
  async scheduleEdit(
    messageId: string,
    cardJson: string,
    dispatch: (payload: string, signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted()
    const state = this.getOrCreateState(messageId)
    if (state.pending === null && state.lastCardJson === cardJson) return

    const elapsedMs =
      state.lastSentAt === 0 ? this.minEditIntervalMs : this.now() - state.lastSentAt
    const waitMs = Math.max(0, this.minEditIntervalMs - elapsedMs)
    if (waitMs === 0 && state.pending === null) {
      await this.dispatchNow(state, cardJson, dispatch, signal)
      return
    }
    await this.enqueueTrailingEdit(state, cardJson, waitMs, dispatch, signal)
  }

  /** Cancel all pending edit timers and reject waiting callers on shutdown. */
  dispose(botId: string): void {
    const error = createStoppingOfflineError(botId)
    for (const state of this.states.values()) {
      const pending = state.pending
      if (pending === null) continue
      if (pending.timer !== null) clearTimeout(pending.timer)
      state.pending = null
      for (const reject of pending.rejecters) reject(error)
    }
    this.states.clear()
  }

  private getOrCreateState(messageId: string): StreamingEditState {
    const existing = this.states.get(messageId)
    if (existing !== undefined) {
      this.states.delete(messageId)
      this.states.set(messageId, existing)
      return existing
    }
    evictOldestIfFull(this.states, MAX_TRACKED_EDIT_STATES)
    const created: StreamingEditState = { lastSentAt: 0, lastCardJson: null, pending: null }
    this.states.set(messageId, created)
    return created
  }

  private async dispatchNow(
    state: StreamingEditState,
    cardJson: string,
    dispatch: (payload: string, signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    const previousJson = state.lastCardJson
    state.lastSentAt = this.now()
    state.lastCardJson = cardJson
    try {
      await dispatch(cardJson, signal)
    } catch (error: unknown) {
      state.lastCardJson = previousJson
      throw error
    }
  }

  private enqueueTrailingEdit(
    state: StreamingEditState,
    cardJson: string,
    waitMs: number,
    dispatch: (payload: string, signal?: AbortSignal) => Promise<void>,
    signal?: AbortSignal,
  ): Promise<void> {
    if (state.pending === null) {
      const created: PendingStreamingEdit = {
        cardJson,
        resolvers: [],
        rejecters: [],
        timer: null,
      }
      created.timer = setTimeout(() => {
        void this.flushPendingEdit(state, created, dispatch)
      }, waitMs)
      created.timer.unref?.()
      state.pending = created
    } else {
      state.pending.cardJson = cardJson
    }

    const activePending = state.pending
    return this.attachPendingWaiter(state, activePending, signal)
  }

  private attachPendingWaiter(
    state: StreamingEditState,
    pending: PendingStreamingEdit,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let isSettled = false
      const cleanup = (): void => {
        if (signal !== undefined) signal.removeEventListener('abort', onAbort)
      }
      const wrappedResolve = (): void => {
        if (isSettled) return
        isSettled = true
        cleanup()
        resolve()
      }
      const wrappedReject = (error: unknown): void => {
        if (isSettled) return
        isSettled = true
        cleanup()
        reject(error)
      }
      const onAbort = (): void => {
        this.removePendingWaiter(state, pending, wrappedResolve, wrappedReject)
        wrappedReject(signal?.reason)
      }

      pending.resolvers.push(wrappedResolve)
      pending.rejecters.push(wrappedReject)
      signal?.addEventListener('abort', onAbort, { once: true })
    })
  }

  private removePendingWaiter(
    state: StreamingEditState,
    pending: PendingStreamingEdit,
    resolveFn: () => void,
    rejectFn: (error: unknown) => void,
  ): void {
    const idx = pending.resolvers.indexOf(resolveFn)
    if (idx >= 0) pending.resolvers.splice(idx, 1)
    const rejIdx = pending.rejecters.indexOf(rejectFn)
    if (rejIdx >= 0) pending.rejecters.splice(rejIdx, 1)
    if (pending.resolvers.length === 0 && state.pending === pending) {
      if (pending.timer !== null) clearTimeout(pending.timer)
      state.pending = null
    }
  }

  private async flushPendingEdit(
    state: StreamingEditState,
    pending: PendingStreamingEdit,
    dispatch: (payload: string, signal?: AbortSignal) => Promise<void>,
  ): Promise<void> {
    if (state.pending !== pending) return
    state.pending = null
    pending.timer = null

    if (state.lastCardJson === pending.cardJson) {
      for (const resolve of pending.resolvers) resolve()
      return
    }
    try {
      await this.dispatchNow(state, pending.cardJson, dispatch, undefined)
      for (const resolve of pending.resolvers) resolve()
    } catch (error: unknown) {
      for (const reject of pending.rejecters) reject(error)
    }
  }
}

/**
 * Outbound {@link MessageEncoder} for Lark/Feishu supporting Interactive Card v2
 * compilation, thread/quote reply routing, `safeChunkLength` splitting, and
 * `internal:media/` upload resolution.
 */
export class LarkMessageEncoder extends MessageEncoder {
  private readonly larkBot: LarkBot
  private readonly bufferedElements: Element[] = []
  private quoteMessageId: string | null = null
  private bufferedTextChars = 0

  /**
   * Construct a {@link LarkMessageEncoder} bound to a {@link LarkBot} and destination target.
   *
   * @param bot - Owning {@link LarkBot}.
   * @param target - Validated destination {@link ChannelTarget}.
   * @param options - Optional delivery, quote, cancellation, and filter options.
   */
  constructor(bot: LarkBot, target: ChannelTarget, options: SendOptions = {}) {
    super(bot, target, options)
    this.larkBot = bot
  }

  protected override async visit(element: Element): Promise<void> {
    switch (element.type) {
      case ElementType.QUOTE:
        await this.visitQuote(element as Element<'quote'>)
        return
      case ElementType.TEXT:
        await this.visitChunkedContent((element as Element<'text'>).attrs.content, h.text)
        return
      case ElementType.MARKDOWN:
        await this.visitChunkedContent((element as Element<'markdown'>).attrs.content, h.markdown)
        return
      case ElementType.IMAGE:
        await this.visitImage(element as Element<'image'>)
        return
      case ElementType.AUDIO:
      case ElementType.VIDEO:
      case ElementType.FILE:
        await this.visitStandaloneFile(
          element as Element<'audio'> | Element<'video'> | Element<'file'>,
        )
        return
      default:
        this.bufferedElements.push(element)
    }
  }

  protected override async flush(): Promise<void> {
    if (this.bufferedElements.length === 0) {
      this.quoteMessageId = null
      return
    }
    const outgoing = this.bufferedElements.splice(0)
    const replyTargetId = this.quoteMessageId
    this.quoteMessageId = null
    this.bufferedTextChars = 0

    const shouldUseCard =
      this.larkBot.shouldUseInteractiveCardForStreaming || hasLarkInteractiveElements(outgoing)
    const msgType = shouldUseCard ? 'interactive' : 'text'
    const content = shouldUseCard
      ? JSON.stringify(buildLarkInteractiveCard(outgoing))
      : JSON.stringify({ text: renderElementsToLarkText(outgoing) })

    const messageId = await this.larkBot.dispatchPayload(
      this.target,
      msgType,
      content,
      replyTargetId,
      this.options,
    )
    this.results.push(messageId)
  }

  private async visitQuote(element: Element<'quote'>): Promise<void> {
    if (this.bufferedElements.length > 0) await this.safeFlush()
    this.quoteMessageId = element.attrs.id
  }

  private async visitChunkedContent(
    content: string,
    buildElement: (slice: string) => Element,
  ): Promise<void> {
    if (content.length === 0) return
    const safeLimit = this.larkBot.capabilities.safeChunkLength
    if (this.bufferedTextChars > 0 && this.bufferedTextChars + content.length > safeLimit) {
      await this.safeFlush()
    }
    const slices = splitTextIntoChunks(content, safeLimit)
    for (let index = 0; index < slices.length; index += 1) {
      const slice = slices[index] ?? ''
      if (index > 0) await this.safeFlush()
      this.bufferedElements.push(buildElement(slice))
      this.bufferedTextChars += slice.length
    }
  }

  private async visitImage(element: Element<'image'>): Promise<void> {
    const resolvedSrc = await this.larkBot.prepareOutboundImageSrc(element.attrs.src, this.options)
    const shouldEmbedInCard =
      this.larkBot.shouldUseInteractiveCardForStreaming || this.bufferedElements.length > 0
    if (shouldEmbedInCard) {
      const { src: _ignored, ...restAttrs } = element.attrs
      this.bufferedElements.push(h.image(resolvedSrc, restAttrs))
      return
    }
    if (resolvedSrc.startsWith(LARK_IMAGE_URI_PREFIX)) {
      const imageKey = resolvedSrc.slice(LARK_IMAGE_URI_PREFIX.length)
      const messageId = await this.larkBot.dispatchPayload(
        this.target,
        'image',
        JSON.stringify({ image_key: imageKey }),
        this.quoteMessageId,
        this.options,
      )
      this.quoteMessageId = null
      this.results.push(messageId)
      return
    }
    this.bufferedElements.push(element)
  }

  private async visitStandaloneFile(
    element: Element<'audio'> | Element<'video'> | Element<'file'>,
  ): Promise<void> {
    if (this.bufferedElements.length > 0) await this.safeFlush()
    const replyTargetId = this.quoteMessageId
    this.quoteMessageId = null

    const fileKey = await this.larkBot.prepareOutboundFileKey(element.attrs.src, this.options)
    if (fileKey === null) {
      const label =
        element.type === ElementType.FILE
          ? (element as Element<'file'>).attrs.filename
          : element.type
      await this.visitChunkedContent(`[${label}] ${element.attrs.src}`, h.text)
      return
    }

    const msgType =
      element.type === ElementType.AUDIO
        ? 'audio'
        : element.type === ElementType.VIDEO
          ? 'media'
          : 'file'
    const messageId = await this.larkBot.dispatchPayload(
      this.target,
      msgType,
      JSON.stringify({ file_key: fileKey }),
      replyTargetId,
      this.options,
    )
    this.results.push(messageId)
  }
}

/**
 * Official Lark/Feishu {@link Bot} implementation exposing full Interactive Card v2
 * streaming edits, native buttons, thread routing, reactions, media uploads, and
 * enterprise chat role synchronization.
 */
export class LarkBot extends Bot {
  readonly platform = LARK_PLATFORM
  readonly botId: string
  readonly appId: string
  readonly capabilities: BotCapabilities

  private readonly config: LarkConfig
  private readonly apiClient: LarkApiClient
  private readonly editThrottler: StreamingEditThrottler
  private readonly now: () => number
  private readonly chatRoleCache = new Map<string, EnterpriseChatRoleSnapshot>()
  private readonly inFlightRoleSyncs = new Map<string, Promise<EnterpriseChatRoleSnapshot | null>>()
  private readonly interactions = new Map<string, PendingCardCallbackContext>()

  /**
   * Construct a {@link LarkBot} bound to a plugin {@link Context} and resolved `botId`.
   *
   * @param ctx - Owning adapter plugin context.
   * @param botId - Resolved Lark bot `open_id` (or configured `botId` / `appId`).
   * @param options - Validated config, REST API client, and optional clock.
   */
  constructor(ctx: Context, botId: string, options: LarkBotOptions) {
    super(ctx)
    this.botId = botId
    this.appId = options.config.appId
    this.config = options.config
    this.apiClient = options.apiClient
    this.now = options.now ?? Date.now
    this.capabilities = Object.freeze({
      ...LARK_CAPABILITIES,
      minEditIntervalMs: options.config.streaming.minEditIntervalMs,
    })
    this.editThrottler = new StreamingEditThrottler(
      options.config.streaming.minEditIntervalMs,
      this.now,
    )
  }

  /** Whether outbound text chunks default to Lark Interactive Cards to support streaming `PATCH`. */
  get shouldUseInteractiveCardForStreaming(): boolean {
    return this.config.streaming.useInteractiveCardForStreaming
  }

  /** Whether inbound group messages should lazily query Lark Chat APIs for owner/admin roles. */
  get shouldSyncEnterpriseChatRoles(): boolean {
    return this.config.enterprise.syncChatRoles
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new LarkMessageEncoder(this, target, options)
  }

  /**
   * Edit an existing Lark interactive card message in place using coalesced throttled
   * `PATCH /open-apis/im/v1/messages/:message_id` updates.
   *
   * @param _target - Delivery target (retained for protocol signature parity).
   * @param messageId - Lark `om_...` interactive card message ID.
   * @param content - Replacement rich-message {@link Fragment}.
   * @param options - Optional cancellation signal and timeout.
   */
  override async editMessage(
    _target: ChannelTarget,
    messageId: string,
    content: Fragment,
    options?: CancellableOptions,
  ): Promise<void> {
    const normalized = h.normalize(content)
    const cardJson = JSON.stringify(buildLarkInteractiveCard(normalized))
    await this.editThrottler.scheduleEdit(
      messageId,
      cardJson,
      (payload, signal) =>
        this.apiClient.patchMessage(messageId, payload, {
          signal,
          ...(signal !== undefined && options?.timeoutMs !== undefined
            ? { timeoutMs: options.timeoutMs }
            : {}),
        }),
      options?.signal,
    )
  }

  /** Recall / delete a Lark message via `DELETE /open-apis/im/v1/messages/:message_id`. */
  override async deleteMessage(
    _target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.apiClient.deleteMessage(messageId, options)
  }

  /** Fetch a single Lark message by ID via `GET /open-apis/im/v1/messages/:message_id`. */
  async getMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<Message> {
    const record = await this.apiClient.getMessage(messageId, options)
    const elements = parseLarkInboundMessageContent(
      record.msg_type ?? 'text',
      record.body?.content ?? '',
    )
    const senderId = record.sender?.id ?? ''
    const isBot = record.sender?.sender_type === 'app' || record.sender?.sender_type === 'bot'
    const isSelf = senderId.length > 0 && (senderId === this.botId || senderId === this.appId)
    return {
      id: record.message_id,
      elements,
      text: h.toPlainText(elements),
      channel: {
        id: record.chat_id ?? target.channelId,
        type: target.isDirect ? ChannelType.DIRECT : ChannelType.TEXT,
        guildId: target.guildId,
      },
      author: {
        user: { id: senderId, isBot },
        isSelf,
      },
      ...(record.parent_id !== undefined ? { quote: { id: record.parent_id } } : {}),
      createdAt: record.create_time !== undefined ? Number(record.create_time) : this.now(),
    }
  }

  /** Refresh bot profile via `GET /open-apis/bot/v3/info` and return a {@link Login} snapshot. */
  async getLogin(options?: CancellableOptions): Promise<Login> {
    const botInfo = await this.apiClient.getBotInfo(options)
    this.setUser({
      id: botInfo.open_id,
      name: botInfo.app_name,
      avatar: botInfo.avatar_url,
      isBot: true,
    })
    return this.toLogin()
  }

  /** Fetch enterprise group details via `GET /open-apis/im/v1/chats/:chat_id`. */
  async getGuild(guildId: string, options?: CancellableOptions): Promise<Guild> {
    const chatInfo = await this.apiClient.getChatInfo(guildId, options)
    const memberCount = chatInfo.user_count !== undefined ? Number(chatInfo.user_count) : undefined
    return {
      id: chatInfo.chat_id ?? guildId,
      name: chatInfo.name,
      avatar: chatInfo.avatar,
      ...(memberCount !== undefined && Number.isFinite(memberCount) ? { memberCount } : {}),
    }
  }

  /** Add an emoji reaction to a Lark message (`reaction.create`). */
  async createReaction(
    _target: ChannelTarget,
    messageId: string,
    emoji: string,
    options?: CancellableOptions,
  ): Promise<string> {
    return this.apiClient.createReaction(messageId, emoji, options)
  }

  /** Remove an emoji reaction from a Lark message (`reaction.delete`). */
  async deleteReaction(
    _target: ChannelTarget,
    messageId: string,
    reactionId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.apiClient.deleteReaction(messageId, reactionId, options)
  }

  /** Upload binary media via Lark image or file upload API (`upload.create`). */
  override async uploadMedia(media: ResolvedMedia, options?: CancellableOptions): Promise<string> {
    if (media.mime.toLowerCase().startsWith(IMAGE_MIME_PREFIX)) {
      const imageKey = await this.apiClient.uploadImage(
        media.data,
        media.mime,
        media.filename,
        options,
      )
      return `${LARK_IMAGE_URI_PREFIX}${imageKey}`
    }
    const fileKey = await this.apiClient.uploadFile(media.data, media.mime, media.filename, options)
    return `${LARK_FILE_URI_PREFIX}${fileKey}`
  }

  /**
   * Reply to an interactive card callback (`interaction.reply`).
   *
   * When invoked during the live synchronous callback window, resolves the HTTP/WS
   * card callback immediately with a toast and optional updated interactive card;
   * otherwise falls back to updating or replying in the originating chat.
   *
   * @param interactionId - Interaction ID from {@link InteractionEvent.interactionId}.
   * @param content - Response text or rich card {@link Fragment}.
   * @param options - Optional toast type, card update flag, and cancellation options.
   */
  async replyInteraction(
    interactionId: string,
    content: Fragment,
    options: ReplyLarkInteractionOptions = {},
  ): Promise<void> {
    const normalized = h.normalize(content)
    const toastText = h.toPlainText(normalized).trim() || DEFAULT_INTERACTION_ACK_TEXT
    const shouldIncludeCard =
      options.shouldUpdateCard === true || hasLarkInteractiveElements(normalized)
    const callbackCtx = this.interactions.get(interactionId)

    if (callbackCtx?.resolveCallback !== null && callbackCtx?.resolveCallback !== undefined) {
      const resolveNow = callbackCtx.resolveCallback
      callbackCtx.resolveCallback = null
      resolveNow(
        buildLarkCardActionResponse({
          toastText,
          toastType: options.toastType ?? 'info',
          ...(shouldIncludeCard ? { updatedCard: buildLarkInteractiveCard(normalized) } : {}),
        }),
      )
      return
    }

    if (callbackCtx === undefined) return
    if (shouldIncludeCard && callbackCtx.messageId !== undefined) {
      await this.editMessage(callbackCtx.target, callbackCtx.messageId, normalized, options)
      return
    }
    await this.sendMessage(callbackCtx.target, normalized, {
      quoteMessageId: callbackCtx.messageId,
      signal: options.signal,
      timeoutMs: options.timeoutMs,
    })
  }

  /**
   * Update an interactive card message in place (`interaction.update`).
   *
   * @param target - Originating {@link ChannelTarget}.
   * @param messageId - Lark interactive card message ID.
   * @param content - Replacement rich card {@link Fragment}.
   * @param options - Optional cancellation signal and timeout.
   */
  async updateInteractionMessage(
    target: ChannelTarget,
    messageId: string,
    content: Fragment,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.editMessage(target, messageId, content, options)
  }

  /**
   * Dispatch a compiled Lark wire message using thread/quote reply or direct send endpoints.
   *
   * @internal
   */
  async dispatchPayload(
    target: ChannelTarget,
    msgType: string,
    content: string,
    quoteMessageId: string | null,
    options?: CancellableOptions,
  ): Promise<string> {
    if (quoteMessageId !== null) {
      const sent = await this.apiClient.replyMessage(
        quoteMessageId,
        { msgType, content, shouldReplyInThread: target.threadId !== undefined },
        options,
      )
      return sent.message_id
    }

    if (target.threadId?.startsWith(LARK_MESSAGE_ID_PREFIX)) {
      const sent = await this.apiClient.replyMessage(
        target.threadId,
        { msgType, content, shouldReplyInThread: true },
        options,
      )
      return sent.message_id
    }

    const receiveIdType =
      target.isDirect && !target.channelId.startsWith(LARK_CHAT_ID_PREFIX) ? 'open_id' : 'chat_id'
    const sent = await this.apiClient.sendMessage(
      { receiveIdType, receiveId: target.channelId, msgType, content },
      options,
    )
    return sent.message_id
  }

  /** Resolve `internal:media/` or `data:` images by uploading to Lark's image API. */
  async prepareOutboundImageSrc(src: string, options?: CancellableOptions): Promise<string> {
    if (!src.startsWith(INTERNAL_MEDIA_URI_PREFIX) && !src.startsWith(DATA_URI_PREFIX)) {
      return src
    }
    const resolved = await this.ctx.protocol.resolveMedia(src, options)
    return this.uploadMedia(resolved, options)
  }

  /** Resolve `lark:file:` or upload `internal:media/` / `data:` assets to Lark's file API. */
  async prepareOutboundFileKey(src: string, options?: CancellableOptions): Promise<string | null> {
    if (src.startsWith(LARK_FILE_URI_PREFIX)) {
      return src.slice(LARK_FILE_URI_PREFIX.length)
    }
    if (!src.startsWith(INTERNAL_MEDIA_URI_PREFIX) && !src.startsWith(DATA_URI_PREFIX)) {
      return null
    }
    const resolved = await this.ctx.protocol.resolveMedia(src, options)
    return this.apiClient.uploadFile(resolved.data, resolved.mime, resolved.filename, options)
  }

  /**
   * Register a short-lived synchronous responder for an incoming `card.action.trigger`
   * callback so listeners calling {@link replyInteraction} can return an immediate card update.
   */
  registerPendingCardCallback(
    interactionId: string,
    target: ChannelTarget,
    messageId: string | undefined,
    resolveCallback: (response: LarkCardActionCallbackResponse) => void,
  ): () => void {
    evictOldestIfFull(this.interactions, MAX_TRACKED_INTERACTIONS)
    const entry: PendingCardCallbackContext = { target, messageId, resolveCallback }
    this.interactions.set(interactionId, entry)
    return () => {
      entry.resolveCallback = null
    }
  }

  /**
   * Prime or override the cached enterprise group role snapshot for `chatId`.
   *
   * @param chatId - Enterprise Lark group `chat_id`.
   * @param snapshot - Owner, manager IDs, chat mode, and tenant metadata.
   */
  setEnterpriseChatRoles(
    chatId: string,
    snapshot: Omit<EnterpriseChatRoleSnapshot, 'expiresAt'>,
  ): void {
    evictOldestIfFull(this.chatRoleCache, MAX_TRACKED_CHAT_ROLES)
    this.chatRoleCache.set(chatId, {
      ...snapshot,
      managerIds: Object.freeze([...snapshot.managerIds]),
      expiresAt: this.now() + this.config.enterprise.chatRoleCacheTtlMs,
    })
  }

  /**
   * Fetch and cache enterprise group owner/admin metadata from Lark Chat APIs.
   *
   * @param chatId - Enterprise Lark group `chat_id`.
   * @param options - Optional cancellation signal and timeout.
   * @returns Fresh {@link EnterpriseChatRoleSnapshot}.
   */
  async refreshEnterpriseChatRoles(
    chatId: string,
    options?: CancellableOptions,
  ): Promise<EnterpriseChatRoleSnapshot> {
    const [chatInfo, managerIds] = await Promise.all([
      this.apiClient.getChatInfo(chatId, options),
      this.apiClient.getChatManagers(chatId, options).catch(() => Object.freeze([])),
    ])
    const snapshot: EnterpriseChatRoleSnapshot = {
      ownerId: chatInfo.owner_id,
      managerIds,
      chatMode: chatInfo.chat_mode,
      tenantKey: chatInfo.tenant_key,
      expiresAt: this.now() + this.config.enterprise.chatRoleCacheTtlMs,
    }
    evictOldestIfFull(this.chatRoleCache, MAX_TRACKED_CHAT_ROLES)
    this.chatRoleCache.set(chatId, snapshot)
    return snapshot
  }

  /**
   * Return cached enterprise group roles, optionally refreshing when `enterprise.syncChatRoles` is enabled.
   *
   * When `options.maxWaitMs` is set (e.g. webhook 1.5s budget), returns `null` immediately on timeout
   * while keeping the single-flight refresh running in the background to warm the cache for subsequent events.
   */
  async resolveEnterpriseChatRoles(
    chatId: string,
    options?: { readonly maxWaitMs?: number },
  ): Promise<EnterpriseChatRoleSnapshot | null> {
    const cached = this.chatRoleCache.get(chatId)
    if (cached !== undefined && this.now() < cached.expiresAt) return cached
    if (!this.shouldSyncEnterpriseChatRoles) return null

    const pending = this.getOrStartRoleSync(chatId)
    const maxWaitMs = options?.maxWaitMs
    if (maxWaitMs === undefined || !Number.isFinite(maxWaitMs) || maxWaitMs <= 0) {
      return pending
    }

    let timer: ReturnType<typeof setTimeout> | undefined
    const budgetExceeded = new Promise<null>((resolve) => {
      timer = setTimeout(() => resolve(null), maxWaitMs)
      timer.unref?.()
    })
    try {
      return await Promise.race([pending, budgetExceeded])
    } finally {
      if (timer !== undefined) clearTimeout(timer)
    }
  }

  private getOrStartRoleSync(chatId: string): Promise<EnterpriseChatRoleSnapshot | null> {
    const existing = this.inFlightRoleSyncs.get(chatId)
    if (existing !== undefined) return existing
    const task = this.refreshEnterpriseChatRoles(chatId)
      .catch(() => null)
      .finally(() => {
        if (this.inFlightRoleSyncs.get(chatId) === task) {
          this.inFlightRoleSyncs.delete(chatId)
        }
      })
    this.inFlightRoleSyncs.set(chatId, task)
    return task
  }

  /** Release throttler timers, pending card responders, and caches on shutdown. */
  disposeResources(): void {
    this.editThrottler.dispose(this.botId)
    this.interactions.clear()
    this.chatRoleCache.clear()
    this.inFlightRoleSyncs.clear()
  }
}

/**
 * Resolve the initial Lark bot identifier and optional {@link User} profile during
 * adapter startup, preferring explicit `config.botId` and otherwise probing `bot/v3/info`.
 *
 * @param config - Validated {@link LarkConfig}.
 * @param apiClient - Authenticated {@link LarkApiClient}.
 * @param signal - Optional cancellation signal.
 * @returns Resolved `botId` and optional bot {@link User} profile.
 */
export async function resolveInitialLarkBotProfile(
  config: LarkConfig,
  apiClient: LarkApiClient,
  signal?: AbortSignal,
): Promise<{ readonly botId: string; readonly user?: User }> {
  if (config.botId !== undefined) return { botId: config.botId }
  try {
    const botInfo = await apiClient.getBotInfo({ signal })
    return {
      botId: botInfo.open_id,
      user: {
        id: botInfo.open_id,
        ...(botInfo.app_name !== undefined ? { name: botInfo.app_name } : {}),
        ...(botInfo.avatar_url !== undefined ? { avatar: botInfo.avatar_url } : {}),
        isBot: true,
      },
    }
  } catch {
    return { botId: config.appId }
  }
}
