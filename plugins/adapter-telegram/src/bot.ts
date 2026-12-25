/**
 * Official Telegram Bot API {@link Bot} implementation (`TelegramBot`) and
 * {@link MessageEncoder} (`TelegramMessageEncoder`) supporting HTML injection-safe
 * formatting, 4096-character auto-splitting, Forum `message_thread_id` topics,
 * `reply_parameters` quotes, `inline_keyboard` interactive buttons, throttled
 * deduplicated `editMessageText` streaming, reactions, and `setMyCommands` sync.
 */

import { createHash } from 'node:crypto'
import { type CancellableOptions, type Context, ElysiaError } from '@elysia-ai/kernel'
import {
  type BinaryPart,
  Bot,
  type BotCapabilities,
  type ChannelTarget,
  createProtocolError,
  type Element,
  ElementType,
  type Fragment,
  h,
  INTERNAL_MEDIA_URI_PREFIX,
  type Login,
  MessageEncoder,
  ProtocolErrorCode,
  type SendOptions,
} from '@elysia-ai/protocol'
import { isTelegramMessageNotModifiedError, type TelegramApiClient } from './client.ts'
import {
  TELEGRAM_CAPABILITIES,
  TELEGRAM_MAX_CAPTION_LENGTH,
  TELEGRAM_MAX_TEXT_LENGTH,
  TELEGRAM_PLATFORM,
  type TelegramConfig,
} from './config.ts'
import {
  buildTelegramInlineKeyboard,
  escapeTelegramHtml,
  filterTelegramCommands,
  renderMarkdownToTelegramHtml,
  splitTelegramText,
  TELEGRAM_MAX_CALLBACK_DATA_BYTES,
} from './formatter.ts'
import {
  buildTelegramUser,
  TELEGRAM_FILE_URI_PREFIX,
  type TelegramNormalizerBotSeam,
} from './normalizer.ts'
import { buildTelegramMessageKey, TelegramEditThrottler } from './stream-editor.ts'
import type {
  TelegramCommandInput,
  TelegramInlineKeyboardMarkup,
  TelegramMessage,
  TelegramReplyInteractionOptions,
  TelegramSyncCommandsOptions,
  TelegramSyncCommandsResult,
  TelegramUser,
} from './types.ts'

const LOGGER_SCOPE = `adapter:${TELEGRAM_PLATFORM}`
const TELEGRAM_HTML_PARSE_MODE = 'HTML' as const
const NUMERIC_CHAT_ID_PATTERN = /^-?\d{1,15}$/
const POSITIVE_INT_ID_PATTERN = /^\d{1,15}$/
const DATA_URI_PREFIX = 'data:'
const CALLBACK_TOKEN_PREFIX = 'cb:'
const CALLBACK_HASH_ALGORITHM = 'sha256'
const CALLBACK_HASH_SLICE_LEN = 16
const EDIT_SIGNATURE_DELIMITER = '\0'
const MAX_CALLBACK_TOKENS = 1_024
const MAX_ANSWERED_CALLBACKS = 512
const MAX_CALLBACK_ANSWER_TEXT_LENGTH = 200
const DEFAULT_BUTTON_FALLBACK_TEXT = '请选择操作'
const DEFAULT_IMAGE_FILENAME = 'image.png'
const DEFAULT_IMAGE_MIME = 'image/png'
const DEFAULT_AUDIO_FILENAME = 'audio.ogg'
const DEFAULT_AUDIO_MIME = 'audio/ogg'
const DEFAULT_VIDEO_FILENAME = 'video.mp4'
const DEFAULT_VIDEO_MIME = 'video/mp4'
const DEFAULT_FILE_MIME = 'application/octet-stream'
const HTTP_STATUS_BAD_REQUEST = 400
const REACTION_TYPE_EMOJI = 'emoji' as const
const BOLD_TAG_WRAPPER_LENGTH = 7
const ITALIC_TAG_WRAPPER_LENGTH = 7

/**
 * Constructor options for {@link TelegramBot}.
 */
export interface TelegramBotOptions {
  /** Validated Telegram adapter configuration. */
  readonly config: TelegramConfig
  /** Telegram Bot API HTTP client backing all outbound calls. */
  readonly client: TelegramApiClient
  /** Optional custom monotonic clock forwarded to {@link TelegramEditThrottler}. */
  readonly now?: () => number
}

/**
 * Minimal command descriptor forwarded by `@elysia-ai/runtime`'s `ctx.commands.syncNativeCommands`.
 */
export interface TelegramSlashCommandDescriptor {
  readonly name: string
  readonly description: string
}

interface RenderedSingleMessage {
  readonly htmlText: string
  readonly replyMarkup: TelegramInlineKeyboardMarkup | undefined
}

interface TelegramRawApiPayload {
  readonly method: string
  readonly params?: Readonly<Record<string, unknown>>
}

interface PendingCallbackFallback {
  readonly timer: ReturnType<typeof setTimeout>
  readonly detachAbort: () => void
}

function toTelegramChatId(channelId: string): number | string {
  return NUMERIC_CHAT_ID_PATTERN.test(channelId) ? Number(channelId) : channelId
}

function toTelegramMessageId(rawMessageId: string): number {
  if (!POSITIVE_INT_ID_PATTERN.test(rawMessageId)) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_TARGET,
      message: `Telegram message_id must be a positive integer (received "${rawMessageId}")`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  return Number(rawMessageId)
}

function toTelegramThreadId(rawThreadId: string | undefined): number | undefined {
  if (rawThreadId === undefined) return undefined
  return POSITIVE_INT_ID_PATTERN.test(rawThreadId) ? Number(rawThreadId) : undefined
}

function buildEditSignature(
  htmlText: string,
  replyMarkup: TelegramInlineKeyboardMarkup | undefined,
): string {
  return `${htmlText}${EDIT_SIGNATURE_DELIMITER}${JSON.stringify(replyMarkup ?? null)}`
}

function formatMentionElementToHtml(element: Element<'at'>): string {
  if (element.attrs.type === 'all' || element.attrs.type === 'here') {
    return '@all'
  }
  const label = element.attrs.name ?? element.attrs.id ?? 'user'
  if (element.attrs.id !== undefined && POSITIVE_INT_ID_PATTERN.test(element.attrs.id)) {
    return `<a href="tg://user?id=${element.attrs.id}">${escapeTelegramHtml(label)}</a>`
  }
  return `@${escapeTelegramHtml(label)}`
}

function isTelegramRawApiPayload(value: unknown): value is TelegramRawApiPayload {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  const record = value as Record<string, unknown>
  return typeof record.method === 'string' && record.method.length > 0
}

function appendInlineEditElement(
  element: Element,
  htmlParts: string[],
  buttons: Element<'button'>[],
): void {
  switch (element.type) {
    case ElementType.TEXT:
      htmlParts.push(escapeTelegramHtml((element as Element<'text'>).attrs.content))
      return
    case ElementType.MARKDOWN:
      htmlParts.push(renderMarkdownToTelegramHtml((element as Element<'markdown'>).attrs.content))
      return
    case ElementType.AT:
      htmlParts.push(formatMentionElementToHtml(element as Element<'at'>))
      return
    case ElementType.SHARP: {
      const sharp = element as Element<'sharp'>
      htmlParts.push(`#${escapeTelegramHtml(sharp.attrs.name ?? sharp.attrs.id)}`)
      return
    }
    case ElementType.BUTTON:
      buttons.push(element as Element<'button'>)
      return
    case ElementType.CARD:
      appendCardForEdit(element as Element<'card'>, htmlParts, buttons)
      return
    case ElementType.RAW: {
      const raw = element as Element<'raw'>
      if (raw.attrs.fallbackText) htmlParts.push(escapeTelegramHtml(raw.attrs.fallbackText))
      return
    }
    default: {
      const fallback = h.toPlainText([element])
      if (fallback.length > 0) htmlParts.push(escapeTelegramHtml(fallback))
    }
  }
}

function appendCardForEdit(
  card: Element<'card'>,
  htmlParts: string[],
  buttons: Element<'button'>[],
): void {
  if (card.attrs.title) htmlParts.push(`<b>${escapeTelegramHtml(card.attrs.title)}</b>\n`)
  if (card.attrs.subtitle) htmlParts.push(`<i>${escapeTelegramHtml(card.attrs.subtitle)}</i>\n`)
  for (const child of card.children) {
    appendInlineEditElement(child, htmlParts, buttons)
  }
  if (card.attrs.footer) htmlParts.push(`\n<i>${escapeTelegramHtml(card.attrs.footer)}</i>`)
}

function renderFragmentForEdit(
  fragment: Fragment,
  encodeCallbackData: (actionId: string) => string,
): RenderedSingleMessage {
  const elements = h.normalize(fragment)
  const htmlParts: string[] = []
  const buttons: Element<'button'>[] = []

  for (const element of elements) {
    appendInlineEditElement(element, htmlParts, buttons)
  }

  const replyMarkup = buildTelegramInlineKeyboard(buttons, encodeCallbackData)
  const plainText = h.toPlainText(elements)
  let htmlText = htmlParts.join('')
  if (htmlText.length === 0 && replyMarkup !== undefined) {
    htmlText = DEFAULT_BUTTON_FALLBACK_TEXT
  }
  if (plainText.length > TELEGRAM_MAX_TEXT_LENGTH) {
    htmlText = escapeTelegramHtml(plainText.slice(0, TELEGRAM_MAX_TEXT_LENGTH))
  }
  return { htmlText, replyMarkup }
}

function isNotModifiedApiError(error: unknown): boolean {
  if (!ElysiaError.is(error)) return false
  const rawCode = error.details?.errorCode
  const rawDesc = error.details?.telegramDescription
  const errorCode = typeof rawCode === 'number' ? rawCode : undefined
  const description = typeof rawDesc === 'string' ? rawDesc : error.message
  return isTelegramMessageNotModifiedError(errorCode, description)
}

/**
 * Outbound {@link MessageEncoder} for Telegram Bot API supporting HTML injection escaping,
 * 4096-character auto-chunking, Forum `message_thread_id` targeting, `reply_parameters`,
 * `inline_keyboard` markup, and multipart binary media uploads.
 */
export class TelegramMessageEncoder extends MessageEncoder {
  private readonly telegramBot: TelegramBot
  private readonly htmlChunks: string[] = []
  private readonly pendingButtons: Element<'button'>[] = []
  private bufferedPlainLength = 0
  private replyMessageId: number | undefined

  /**
   * Construct a {@link TelegramMessageEncoder} for a destination Telegram {@link ChannelTarget}.
   *
   * @param bot - Owning {@link TelegramBot}.
   * @param target - Destination Telegram channel, group, DM, or Forum topic target.
   * @param options - Optional quote, trace, cancellation, and filter options.
   */
  constructor(bot: TelegramBot, target: ChannelTarget, options: SendOptions = {}) {
    super(bot, target, options)
    this.telegramBot = bot
  }

  protected override async visit(element: Element): Promise<void> {
    switch (element.type) {
      case ElementType.QUOTE:
        await this.visitQuote(element as Element<'quote'>)
        return
      case ElementType.TEXT:
        await this.appendSplitContent(
          (element as Element<'text'>).attrs.content,
          escapeTelegramHtml,
        )
        return
      case ElementType.MARKDOWN:
        await this.appendSplitContent(
          (element as Element<'markdown'>).attrs.content,
          renderMarkdownToTelegramHtml,
        )
        return
      case ElementType.AT:
        await this.appendInlineHtml(
          formatMentionElementToHtml(element as Element<'at'>),
          h.toPlainText([element]).length,
        )
        return
      case ElementType.SHARP: {
        const sharp = element as Element<'sharp'>
        await this.appendSplitContent(`#${sharp.attrs.name ?? sharp.attrs.id}`, escapeTelegramHtml)
        return
      }
      case ElementType.BUTTON:
        this.pendingButtons.push(element as Element<'button'>)
        return
      case ElementType.CARD:
        await this.visitCard(element as Element<'card'>)
        return
      case ElementType.RAW:
        await this.visitRaw(element as Element<'raw'>)
        return
      default:
        await this.visitMediaElement(element)
    }
  }

  private async visitMediaElement(element: Element): Promise<void> {
    switch (element.type) {
      case ElementType.IMAGE:
        await this.visitMedia('sendPhoto', 'photo', (element as Element<'image'>).attrs.src, {
          filename: DEFAULT_IMAGE_FILENAME,
          mime: (element as Element<'image'>).attrs.mime ?? DEFAULT_IMAGE_MIME,
        })
        return
      case ElementType.AUDIO:
        await this.visitMedia('sendAudio', 'audio', (element as Element<'audio'>).attrs.src, {
          filename: DEFAULT_AUDIO_FILENAME,
          mime: (element as Element<'audio'>).attrs.mime ?? DEFAULT_AUDIO_MIME,
        })
        return
      case ElementType.VIDEO:
        await this.visitMedia('sendVideo', 'video', (element as Element<'video'>).attrs.src, {
          filename: DEFAULT_VIDEO_FILENAME,
          mime: (element as Element<'video'>).attrs.mime ?? DEFAULT_VIDEO_MIME,
        })
        return
      case ElementType.FILE: {
        const fileElement = element as Element<'file'>
        await this.visitMedia('sendDocument', 'document', fileElement.attrs.src, {
          filename: fileElement.attrs.filename,
          mime: fileElement.attrs.mime ?? DEFAULT_FILE_MIME,
        })
      }
    }
  }

  protected override async flush(): Promise<void> {
    const htmlText = this.takeBufferedHtml()
    const replyMarkup = this.takeInlineKeyboard()
    const effectiveText =
      htmlText.length > 0 ? htmlText : replyMarkup !== undefined ? DEFAULT_BUTTON_FALLBACK_TEXT : ''

    if (effectiveText.length === 0) {
      this.replyMessageId = undefined
      return
    }

    const params = this.buildBaseSendParams()
    params.text = effectiveText
    params.parse_mode = TELEGRAM_HTML_PARSE_MODE
    if (replyMarkup !== undefined) {
      params.reply_markup = replyMarkup
    }

    const sent = await this.telegramBot.callTelegramApi<TelegramMessage>(
      'sendMessage',
      params,
      this.options,
    )
    const sentId = String(sent.message_id)
    this.telegramBot.recordSentMessageContent(
      this.target.channelId,
      sentId,
      buildEditSignature(effectiveText, replyMarkup),
    )
    this.results.push(sentId)
  }

  private buildBaseSendParams(): Record<string, unknown> {
    const params: Record<string, unknown> = {
      chat_id: toTelegramChatId(this.target.channelId),
    }
    const threadId = toTelegramThreadId(this.target.threadId)
    if (threadId !== undefined) {
      params.message_thread_id = threadId
    }
    if (this.replyMessageId !== undefined) {
      params.reply_parameters = { message_id: this.replyMessageId }
      this.replyMessageId = undefined
    }
    return params
  }

  private takeBufferedHtml(): string {
    const html = this.htmlChunks.join('')
    this.htmlChunks.length = 0
    this.bufferedPlainLength = 0
    return html
  }

  private takeInlineKeyboard(): TelegramInlineKeyboardMarkup | undefined {
    if (this.pendingButtons.length === 0) return undefined
    const markup = buildTelegramInlineKeyboard(this.pendingButtons, (actionId) =>
      this.telegramBot.encodeCallbackData(actionId),
    )
    this.pendingButtons.length = 0
    return markup
  }

  private async appendInlineHtml(html: string, plainCharCount: number): Promise<void> {
    if (
      this.bufferedPlainLength > 0 &&
      this.bufferedPlainLength + plainCharCount > TELEGRAM_MAX_TEXT_LENGTH
    ) {
      await this.safeFlush()
    }
    this.htmlChunks.push(html)
    this.bufferedPlainLength += plainCharCount
  }

  private async visitQuote(element: Element<'quote'>): Promise<void> {
    if (this.htmlChunks.length > 0 || this.pendingButtons.length > 0) {
      await this.safeFlush()
    }
    this.replyMessageId = toTelegramMessageId(element.attrs.id)
  }

  private async appendSplitContent(
    content: string,
    formatSlice: (slice: string) => string,
    wrapperOverhead = 0,
  ): Promise<void> {
    if (content.length === 0) return
    const maxSliceLength = Math.max(1, TELEGRAM_MAX_TEXT_LENGTH - wrapperOverhead)
    const firstBatchBudget = content.length + wrapperOverhead
    if (
      this.bufferedPlainLength > 0 &&
      this.bufferedPlainLength + firstBatchBudget > TELEGRAM_MAX_TEXT_LENGTH
    ) {
      await this.safeFlush()
    }
    const slices = splitTelegramText(content, maxSliceLength)
    for (const [index, slice] of slices.entries()) {
      if (index > 0) await this.safeFlush()
      this.htmlChunks.push(formatSlice(slice))
      this.bufferedPlainLength += slice.length + wrapperOverhead
    }
  }

  private async visitCard(element: Element<'card'>): Promise<void> {
    if (element.attrs.title) {
      await this.appendSplitContent(
        element.attrs.title,
        (slice) => `<b>${escapeTelegramHtml(slice)}</b>`,
        BOLD_TAG_WRAPPER_LENGTH,
      )
      await this.appendInlineHtml('\n', 1)
    }
    if (element.attrs.subtitle) {
      await this.appendSplitContent(
        element.attrs.subtitle,
        (slice) => `<i>${escapeTelegramHtml(slice)}</i>`,
        ITALIC_TAG_WRAPPER_LENGTH,
      )
      await this.appendInlineHtml('\n', 1)
    }
    for (const child of element.children) {
      await this.visit(child)
    }
    if (element.attrs.footer) {
      await this.appendInlineHtml('\n', 1)
      await this.appendSplitContent(
        element.attrs.footer,
        (slice) => `<i>${escapeTelegramHtml(slice)}</i>`,
        ITALIC_TAG_WRAPPER_LENGTH,
      )
    }
  }

  private async visitMedia(
    method: 'sendPhoto' | 'sendAudio' | 'sendVideo' | 'sendDocument',
    fieldName: 'photo' | 'audio' | 'video' | 'document',
    src: string,
    fallbackMeta: { readonly filename: string; readonly mime: string },
  ): Promise<void> {
    if (this.bufferedPlainLength > TELEGRAM_MAX_CAPTION_LENGTH) {
      await this.safeFlush()
    }
    const caption = this.takeBufferedHtml()
    const replyMarkup = this.takeInlineKeyboard()
    const mediaValue = await this.telegramBot.resolveOutboundMedia(
      src,
      fallbackMeta.filename,
      fallbackMeta.mime,
      this.options,
    )

    const params = this.buildBaseSendParams()
    params[fieldName] = mediaValue
    if (caption.length > 0) {
      params.caption = caption
      params.parse_mode = TELEGRAM_HTML_PARSE_MODE
    }
    if (replyMarkup !== undefined) {
      params.reply_markup = replyMarkup
    }

    const sent = await this.telegramBot.callTelegramApi<TelegramMessage>(
      method,
      params,
      this.options,
    )
    this.results.push(String(sent.message_id))
  }

  private async visitRaw(element: Element<'raw'>): Promise<void> {
    if (
      element.attrs.platform === TELEGRAM_PLATFORM &&
      isTelegramRawApiPayload(element.attrs.payload)
    ) {
      if (this.htmlChunks.length > 0 || this.pendingButtons.length > 0) {
        await this.safeFlush()
      }
      const response = await this.telegramBot.callTelegramApi<Partial<TelegramMessage>>(
        element.attrs.payload.method,
        element.attrs.payload.params ?? {},
        this.options,
      )
      if (response.message_id !== undefined) {
        this.results.push(String(response.message_id))
      }
      return
    }
    if (element.attrs.fallbackText) {
      await this.appendSplitContent(element.attrs.fallbackText, escapeTelegramHtml)
    }
  }
}

/**
 * First-class Telegram Bot API {@link Bot} supporting full 6-dimension capabilities:
 * throttled deduplicated streaming edits, interactive `inline_keyboard` callbacks,
 * Forum Topic threads, reactions, quote replies, delete, and native slash command sync.
 */
export class TelegramBot extends Bot implements TelegramNormalizerBotSeam {
  readonly platform = TELEGRAM_PLATFORM
  readonly botId: string
  readonly capabilities: BotCapabilities

  private readonly client: TelegramApiClient
  private readonly editThrottler: TelegramEditThrottler
  private readonly callbackAnswerFallbackDelayMs: number
  private readonly callbackActionByToken = new Map<string, string>()
  private readonly answeredCallbackIds = new Set<string>()
  private readonly pendingCallbackFallbacks = new Map<string, PendingCallbackFallback>()
  private isDisposed = false

  /**
   * Construct a {@link TelegramBot} bound to a plugin {@link Context} and bot account ID.
   *
   * @param ctx - Owning adapter plugin context with `protocol` injected.
   * @param selfId - Normalized string Telegram bot user ID.
   * @param options - Validated config, API client, and optional monotonic clock override.
   */
  constructor(ctx: Context, selfId: string, options: TelegramBotOptions) {
    super(ctx)
    this.botId = selfId
    this.client = options.client
    this.callbackAnswerFallbackDelayMs = options.config.callbackAnswerFallbackDelayMs
    this.capabilities = Object.freeze({
      ...TELEGRAM_CAPABILITIES,
      minEditIntervalMs: options.config.streamingEditMinIntervalMs,
    })
    this.editThrottler = new TelegramEditThrottler({
      minIntervalMs: options.config.streamingEditMinIntervalMs,
      now: options.now,
    })
  }

  /**
   * Execute an arbitrary Telegram Bot API method via the underlying redacted HTTP client.
   *
   * @param method - Telegram Bot API method name.
   * @param params - Method payload parameters.
   * @param options - Optional cancellation signal and timeout override.
   * @returns Parsed Telegram `result` value.
   */
  callTelegramApi<TResult>(
    method: string,
    params: Readonly<Record<string, unknown>> = {},
    options?: CancellableOptions,
  ): Promise<TResult> {
    return this.client.callMethod<TResult>(method, params, options)
  }

  /**
   * Record the initial rendered payload signature for a sent message to deduplicate
   * subsequent no-op `editMessage` calls.
   *
   * @param chatId - Destination Telegram `chat_id`.
   * @param messageId - Emitted Telegram `message_id`.
   * @param signature - Canonical rendered content signature.
   */
  recordSentMessageContent(chatId: string, messageId: string, signature: string): void {
    this.editThrottler.recordInitialContent(buildTelegramMessageKey(chatId, messageId), signature)
  }

  /**
   * Encode an arbitrary `actionId` within Telegram's 64-byte `callback_data` ceiling,
   * storing an opaque lossless short token when `actionId` exceeds 64 UTF-8 bytes.
   *
   * @param actionId - Original button action identifier.
   * @returns Telegram-safe `callback_data` string (<= 64 UTF-8 bytes).
   */
  encodeCallbackData(actionId: string): string {
    if (Buffer.byteLength(actionId, 'utf8') <= TELEGRAM_MAX_CALLBACK_DATA_BYTES) {
      return actionId
    }
    const digest = createHash(CALLBACK_HASH_ALGORITHM)
      .update(actionId, 'utf8')
      .digest('hex')
      .slice(0, CALLBACK_HASH_SLICE_LEN)
    const token = `${CALLBACK_TOKEN_PREFIX}${digest}`
    this.storeCallbackToken(token, actionId)
    return token
  }

  /**
   * Decode a received Telegram `callback_query.data` value back into its full `actionId`.
   *
   * @param rawData - Raw `callback_data` returned by Telegram.
   * @returns Original `actionId` string.
   */
  resolveCallbackData(rawData: string): string {
    return this.callbackActionByToken.get(rawData) ?? rawData
  }

  /**
   * Resolve outbound media URIs into either a raw Telegram `file_id`, a remote URL,
   * or a {@link BinaryPart} for automatic `multipart/form-data` upload.
   *
   * @param src - Element media source URI.
   * @param fallbackFilename - Default filename if resolved metadata omits one.
   * @param fallbackMime - Default MIME type if resolved metadata omits one.
   * @param options - Optional cancellation signal and timeout.
   * @returns Wire-ready field value for {@link TelegramApiClient.callMethod}.
   */
  async resolveOutboundMedia(
    src: string,
    fallbackFilename: string,
    fallbackMime: string,
    options?: CancellableOptions,
  ): Promise<string | BinaryPart> {
    if (src.startsWith(TELEGRAM_FILE_URI_PREFIX)) {
      return src.slice(TELEGRAM_FILE_URI_PREFIX.length)
    }
    if (src.startsWith(INTERNAL_MEDIA_URI_PREFIX) || src.startsWith(DATA_URI_PREFIX)) {
      const resolved = await this.ctx.protocol.resolveMedia(src, options)
      return {
        data: resolved.data,
        filename: resolved.filename || fallbackFilename,
        mime: resolved.mime || fallbackMime,
      }
    }
    return src
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new TelegramMessageEncoder(this, target, options)
  }

  /**
   * Edit an existing Telegram message in place via `editMessageText` with automatic
   * HTML escaping, content deduplication, trailing-edge throttling, and idempotent
   * handling of Telegram's `400 message is not modified` response.
   *
   * @param target - Destination channel containing the message.
   * @param messageId - Target Telegram `message_id`.
   * @param content - Updated rich-message {@link Fragment}.
   * @param options - Optional cancellation signal and timeout.
   */
  override async editMessage(
    target: ChannelTarget,
    messageId: string,
    content: Fragment,
    options?: CancellableOptions,
  ): Promise<void> {
    const rendered = renderFragmentForEdit(content, (actionId) => this.encodeCallbackData(actionId))
    if (rendered.htmlText.length === 0) return

    const messageKey = buildTelegramMessageKey(target.channelId, messageId)
    const signature = buildEditSignature(rendered.htmlText, rendered.replyMarkup)
    const numericMessageId = toTelegramMessageId(messageId)

    await this.editThrottler.scheduleEdit(
      messageKey,
      signature,
      (batchSignal) =>
        this.dispatchEditMessageText(target.channelId, numericMessageId, rendered, {
          ...options,
          signal: batchSignal,
        }),
      options?.signal,
    )
  }

  private async dispatchEditMessageText(
    channelId: string,
    messageId: number,
    rendered: RenderedSingleMessage,
    options?: CancellableOptions,
  ): Promise<void> {
    const params: Record<string, unknown> = {
      chat_id: toTelegramChatId(channelId),
      message_id: messageId,
      text: rendered.htmlText,
      parse_mode: TELEGRAM_HTML_PARSE_MODE,
    }
    if (rendered.replyMarkup !== undefined) {
      params.reply_markup = rendered.replyMarkup
    }
    try {
      await this.callTelegramApi('editMessageText', params, options)
    } catch (error: unknown) {
      if (isNotModifiedApiError(error)) return
      throw error
    }
  }

  /**
   * Delete a Telegram message via `deleteMessage` and evict its edit-throttle state.
   *
   * @param target - Channel containing the message.
   * @param messageId - Telegram `message_id` to delete.
   * @param options - Optional cancellation signal and timeout.
   */
  override async deleteMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    this.editThrottler.evictMessage(buildTelegramMessageKey(target.channelId, messageId))
    await this.callTelegramApi(
      'deleteMessage',
      {
        chat_id: toTelegramChatId(target.channelId),
        message_id: toTelegramMessageId(messageId),
      },
      options,
    )
  }

  /**
   * Add an emoji reaction to a Telegram message via `setMessageReaction` (`reaction.create`).
   *
   * @param target - Channel containing the message.
   * @param messageId - Target Telegram `message_id`.
   * @param emoji - Unicode emoji string (e.g. `'👍'`).
   * @param options - Optional cancellation signal and timeout.
   */
  async createReaction(
    target: ChannelTarget,
    messageId: string,
    emoji: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.callTelegramApi(
      'setMessageReaction',
      {
        chat_id: toTelegramChatId(target.channelId),
        message_id: toTelegramMessageId(messageId),
        reaction: [{ type: REACTION_TYPE_EMOJI, emoji }],
      },
      options,
    )
  }

  /**
   * Clear the bot's reaction on a Telegram message via `setMessageReaction` (`reaction.delete`).
   *
   * @param target - Channel containing the message.
   * @param messageId - Target Telegram `message_id`.
   * @param _emoji - Optional emoji specifier (Telegram clears bot reactions with an empty array).
   * @param options - Optional cancellation signal and timeout.
   */
  async deleteReaction(
    target: ChannelTarget,
    messageId: string,
    _emoji?: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.callTelegramApi(
      'setMessageReaction',
      {
        chat_id: toTelegramChatId(target.channelId),
        message_id: toTelegramMessageId(messageId),
        reaction: [],
      },
      options,
    )
  }

  /**
   * Acknowledge an inline button `callback_query` via `answerCallbackQuery` (`interaction.reply`).
   *
   * Idempotently skips duplicate acknowledgements for the same `interactionId`.
   *
   * @param interactionId - Telegram `callback_query.id`.
   * @param content - Optional toast or alert feedback text (capped at 200 chars by Telegram).
   * @param options - Optional `showAlert`, cancellation signal, and timeout.
   */
  async replyInteraction(
    interactionId: string,
    content: string,
    options?: TelegramReplyInteractionOptions,
  ): Promise<void> {
    this.cancelCallbackAnswerFallback(interactionId)
    if (this.answeredCallbackIds.has(interactionId)) return
    this.recordAnsweredCallback(interactionId)
    const trimmedContent = content.trim()
    const params: Record<string, unknown> = { callback_query_id: interactionId }
    if (trimmedContent.length > 0) {
      params.text = trimmedContent.slice(0, MAX_CALLBACK_ANSWER_TEXT_LENGTH)
    }
    if (options?.shouldShowAlert === true) {
      params.show_alert = true
    }
    try {
      await this.callTelegramApi('answerCallbackQuery', params, options)
    } catch (error: unknown) {
      this.answeredCallbackIds.delete(interactionId)
      throw error
    }
  }

  /**
   * Update an interactive card message in place (`interaction.update`), delegating to
   * {@link editMessage} with full deduplication and throttling.
   *
   * @param target - Channel containing the interactive message.
   * @param messageId - Target Telegram `message_id`.
   * @param content - Replacement rich-message {@link Fragment}.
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
   * Refresh bot identity via Telegram `getMe` and return an immutable {@link Login} snapshot.
   *
   * @param options - Optional cancellation signal and timeout.
   * @returns Current {@link Login} snapshot.
   */
  async getLogin(options?: CancellableOptions): Promise<Login> {
    const botUser = await this.callTelegramApi<TelegramUser>('getMe', {}, options)
    this.setUser(buildTelegramUser(botUser))
    return this.toLogin()
  }

  /**
   * Validate, filter, and synchronize bot slash commands via Telegram `setMyCommands`.
   *
   * Strictly validates command names against `^[a-z0-9_]{1,32}$` and description lengths
   * (`1-256` chars), deduplicating and capping at 100 entries before calling Telegram.
   *
   * @param commands - Candidate command descriptors.
   * @param options - Optional Telegram `scope`, `languageCode`, and cancellation options.
   * @returns Breakdown of `{ synced, skipped }` commands.
   */
  async syncCommands(
    commands: readonly TelegramCommandInput[],
    options?: TelegramSyncCommandsOptions,
  ): Promise<TelegramSyncCommandsResult> {
    const filtered = filterTelegramCommands(commands)
    const params: Record<string, unknown> = { commands: filtered.synced }
    if (options?.scope !== undefined) params.scope = options.scope
    if (options?.languageCode !== undefined) params.language_code = options.languageCode
    await this.callTelegramApi('setMyCommands', params, options)
    return filtered
  }

  /**
   * Native slash synchronization bridge discovered by `@elysia-ai/runtime`'s
   * `ctx.commands.syncNativeCommands()`.
   *
   * @param commands - Runtime slash command descriptors.
   * @param signal - Optional cancellation signal.
   */
  async syncSlashCommands(
    commands: readonly TelegramSlashCommandDescriptor[],
    signal?: AbortSignal,
  ): Promise<void> {
    await this.syncCommands(commands, { signal })
  }

  /**
   * Schedule an unref'd fallback `answerCallbackQuery` timer so async `protocol/interaction`
   * listeners (such as `ApprovalRouter`) can invoke {@link replyInteraction} with user-facing
   * toast text before an empty acknowledgement clears Telegram's client spinner.
   *
   * @param callbackQueryId - Telegram `callback_query.id`.
   * @param signal - Optional cancellation signal cancelling the pending fallback timer.
   */
  scheduleCallbackAnswerFallback(callbackQueryId: string, signal?: AbortSignal): void {
    if (
      this.isDisposed ||
      signal?.aborted ||
      this.answeredCallbackIds.has(callbackQueryId) ||
      this.pendingCallbackFallbacks.has(callbackQueryId)
    ) {
      return
    }
    const onAbort = (): void => {
      this.cancelCallbackAnswerFallback(callbackQueryId)
    }
    const timer = setTimeout(() => {
      this.detachCallbackFallbackEntry(callbackQueryId)
      void this.answerCallbackQueryIfPending(callbackQueryId, signal)
    }, this.callbackAnswerFallbackDelayMs)
    timer.unref?.()
    signal?.addEventListener('abort', onAbort, { once: true })
    this.pendingCallbackFallbacks.set(callbackQueryId, {
      timer,
      detachAbort: () => signal?.removeEventListener('abort', onAbort),
    })
  }

  /**
   * Ensure a `callback_query` is timely acknowledged even when no `protocol/interaction`
   * listener invokes {@link replyInteraction}, preventing Telegram's client spinner stall.
   * Releases the idempotency claim on HTTP failure so retries or fallback recovery succeed.
   *
   * @param callbackQueryId - Telegram `callback_query.id`.
   * @param signal - Optional cancellation signal.
   */
  async answerCallbackQueryIfPending(callbackQueryId: string, signal?: AbortSignal): Promise<void> {
    this.cancelCallbackAnswerFallback(callbackQueryId)
    if (this.isDisposed || signal?.aborted || this.answeredCallbackIds.has(callbackQueryId)) return
    this.recordAnsweredCallback(callbackQueryId)
    try {
      await this.callTelegramApi(
        'answerCallbackQuery',
        { callback_query_id: callbackQueryId },
        { signal },
      )
    } catch (error: unknown) {
      this.answeredCallbackIds.delete(callbackQueryId)
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn({ err: error, botId: this.botId }, 'auto answerCallbackQuery failed')
    }
  }

  /**
   * Release pending streaming edit timers, callback fallback timers, and internal caches
   * during adapter shutdown.
   */
  dispose(): void {
    this.isDisposed = true
    for (const fallback of this.pendingCallbackFallbacks.values()) {
      clearTimeout(fallback.timer)
      fallback.detachAbort()
    }
    this.pendingCallbackFallbacks.clear()
    this.editThrottler.dispose()
    this.callbackActionByToken.clear()
    this.answeredCallbackIds.clear()
  }

  private cancelCallbackAnswerFallback(callbackQueryId: string): void {
    const fallback = this.detachCallbackFallbackEntry(callbackQueryId)
    if (fallback !== undefined) {
      clearTimeout(fallback.timer)
    }
  }

  private detachCallbackFallbackEntry(
    callbackQueryId: string,
  ): PendingCallbackFallback | undefined {
    const fallback = this.pendingCallbackFallbacks.get(callbackQueryId)
    if (fallback === undefined) return undefined
    this.pendingCallbackFallbacks.delete(callbackQueryId)
    fallback.detachAbort()
    return fallback
  }

  private storeCallbackToken(token: string, actionId: string): void {
    if (this.callbackActionByToken.size >= MAX_CALLBACK_TOKENS) {
      const oldestKey = this.callbackActionByToken.keys().next().value
      if (oldestKey !== undefined) this.callbackActionByToken.delete(oldestKey)
    }
    this.callbackActionByToken.set(token, actionId)
  }

  private recordAnsweredCallback(callbackQueryId: string): void {
    if (this.answeredCallbackIds.size >= MAX_ANSWERED_CALLBACKS) {
      const oldestId = this.answeredCallbackIds.values().next().value
      if (oldestId !== undefined) this.answeredCallbackIds.delete(oldestId)
    }
    this.answeredCallbackIds.add(callbackQueryId)
  }
}
