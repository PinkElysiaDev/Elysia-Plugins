/**
 * Inbound Telegram `Update` normalization into standard `@elysia-ai/protocol`
 * events (`protocol/message`, `protocol/message-updated`, `protocol/interaction`),
 * preserving Forum `message_thread_id` isolation and strict `author.isSelf` vs
 * `user.isBot` separation.
 */

import { randomUUID } from 'node:crypto'
import type { Context } from '@elysia-ai/kernel'
import {
  type ChannelTarget,
  ChannelType,
  type Element,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  type Message,
  type MessageAuthor,
  type MessageQuoteRef,
  type MessageUpdatedEvent,
  type User,
} from '@elysia-ai/protocol'
import { TELEGRAM_PLATFORM } from './config.ts'
import type {
  TelegramCallbackQuery,
  TelegramChat,
  TelegramMessage,
  TelegramMessageEntity,
  TelegramUpdate,
  TelegramUser,
} from './types.ts'

const SECONDS_TO_MS = 1_000
const DEFAULT_DOCUMENT_FILENAME = 'document'
const MENTION_PREFIX = '@'
const PRIVATE_CHAT_TYPE = 'private'
const ENTITY_TYPE_MENTION = 'mention'
const ENTITY_TYPE_TEXT_MENTION = 'text_mention'

/** Protocol URI prefix representing a Telegram Bot API `file_id` without exposing tokens. */
export const TELEGRAM_FILE_URI_PREFIX = 'telegram:file/'

/**
 * Minimal bot surface required by {@link normalizeAndEmitTelegramUpdate} to decode
 * callback payloads and acknowledge `callback_query` interactions without circular imports.
 */
export interface TelegramNormalizerBotSeam {
  /** Normalized string Telegram bot user ID. */
  readonly botId: string
  /** Resolve a Telegram `callback_data` token back into the original `actionId`. */
  resolveCallbackData(rawData: string): string
  /**
   * Schedule a delayed fallback `answerCallbackQuery` so async `protocol/interaction`
   * listeners can reply with toast text before an empty acknowledgement clears the spinner.
   */
  scheduleCallbackAnswerFallback(callbackQueryId: string, signal?: AbortSignal): void
}

function formatTelegramDisplayName(user: TelegramUser): string {
  const last = user.last_name?.trim()
  if (last !== undefined && last.length > 0) {
    return `${user.first_name} ${last}`
  }
  return user.first_name
}

/**
 * Convert a Telegram {@link TelegramUser} into a universal protocol {@link User}.
 *
 * @param user - Raw Telegram sender object.
 * @returns Normalized protocol {@link User} carrying accurate `isBot`.
 */
export function buildTelegramUser(user: TelegramUser): User {
  const displayName = formatTelegramDisplayName(user)
  return {
    id: String(user.id),
    name: user.username ?? displayName,
    nick: displayName,
    isBot: Boolean(user.is_bot),
  }
}

/**
 * Build a {@link MessageAuthor} strictly separating `author.isSelf` (`String(from.id) === String(botId)`)
 * from `user.isBot` (`Boolean(from.is_bot)`).
 *
 * @param botId - Receiving bot account identifier (`selfId`).
 * @param from - Optional Telegram message or callback sender.
 * @param chat - Originating Telegram chat metadata.
 * @returns Normalized {@link MessageAuthor}.
 */
export function buildTelegramAuthor(
  botId: string,
  from: TelegramUser | undefined,
  chat: TelegramChat,
): MessageAuthor {
  if (from === undefined) {
    const fallbackId = String(chat.id)
    const user: User = {
      id: fallbackId,
      name: chat.title ?? chat.username,
      isBot: false,
    }
    return { user, isSelf: fallbackId === botId }
  }

  const user = buildTelegramUser(from)
  // Strict invariant: NEVER infer isSelf from user.isBot.
  const isSelf = String(from.id) === botId
  const member = chat.type === PRIVATE_CHAT_TYPE ? undefined : { user, nick: user.nick }
  return { user, member, isSelf }
}

/**
 * Construct a persistent {@link ChannelTarget} for a Telegram chat and optional Forum Topic.
 *
 * Direct private chats strictly omit `guildId` (`undefined`, `isDirect: true`).
 * Group/supergroup/channel chats populate `guildId` and preserve `message_thread_id` as `threadId`.
 *
 * @param botId - Owning Telegram bot identifier.
 * @param chat - Originating Telegram chat.
 * @param messageThreadId - Optional Telegram Forum `message_thread_id`.
 * @returns Validated {@link ChannelTarget}.
 */
export function buildTelegramChannelTarget(
  botId: string,
  chat: TelegramChat,
  messageThreadId?: number,
): ChannelTarget {
  const isDirect = chat.type === PRIVATE_CHAT_TYPE
  const channelId = String(chat.id)
  return {
    platform: TELEGRAM_PLATFORM,
    botId,
    channelId,
    ...(isDirect ? {} : { guildId: channelId }),
    ...(messageThreadId !== undefined ? { threadId: String(messageThreadId) } : {}),
    isDirect,
  }
}

function appendTextWithEntities(
  source: string,
  entities: readonly TelegramMessageEntity[] | undefined,
  elements: Element[],
): void {
  if (source.length === 0) return
  if (entities === undefined || entities.length === 0) {
    elements.push(h.text(source))
    return
  }

  const sorted = [...entities].sort((left, right) => left.offset - right.offset)
  let cursor = 0
  for (const entity of sorted) {
    const end = entity.offset + entity.length
    if (entity.offset < cursor || entity.length <= 0 || end > source.length) continue

    const mentionNode = parseMentionEntity(source.slice(entity.offset, end), entity)
    if (mentionNode === null) continue
    if (entity.offset > cursor) {
      elements.push(h.text(source.slice(cursor, entity.offset)))
    }
    elements.push(mentionNode)
    cursor = end
  }

  if (cursor < source.length) {
    elements.push(h.text(source.slice(cursor)))
  }
}

function parseMentionEntity(slice: string, entity: TelegramMessageEntity): Element<'at'> | null {
  if (entity.type === ENTITY_TYPE_MENTION) {
    const username = slice.startsWith(MENTION_PREFIX) ? slice.slice(1) : slice
    return username.length > 0 ? h.at(username, username) : null
  }
  if (entity.type === ENTITY_TYPE_TEXT_MENTION && entity.user !== undefined) {
    const displayName = entity.user.username ?? formatTelegramDisplayName(entity.user)
    return h.at(String(entity.user.id), displayName)
  }
  return null
}

function toDurationMs(seconds: number | undefined): number | undefined {
  return seconds !== undefined ? seconds * SECONDS_TO_MS : undefined
}

function appendAudioVideoElements(message: TelegramMessage, elements: Element[]): void {
  if (message.audio !== undefined) {
    elements.push(
      h.audio(`${TELEGRAM_FILE_URI_PREFIX}${message.audio.file_id}`, {
        durationMs: toDurationMs(message.audio.duration),
        title: message.audio.title,
        mime: message.audio.mime_type,
      }),
    )
  }
  if (message.voice !== undefined) {
    elements.push(
      h.audio(`${TELEGRAM_FILE_URI_PREFIX}${message.voice.file_id}`, {
        durationMs: toDurationMs(message.voice.duration),
        mime: message.voice.mime_type,
      }),
    )
  }
  if (message.video !== undefined) {
    elements.push(
      h.video(`${TELEGRAM_FILE_URI_PREFIX}${message.video.file_id}`, {
        width: message.video.width,
        height: message.video.height,
        durationMs: toDurationMs(message.video.duration),
        mime: message.video.mime_type,
      }),
    )
  }
}

function appendMediaElements(message: TelegramMessage, elements: Element[]): void {
  const largestPhoto = message.photo?.at(-1)
  if (largestPhoto !== undefined) {
    elements.push(
      h.image(`${TELEGRAM_FILE_URI_PREFIX}${largestPhoto.file_id}`, {
        width: largestPhoto.width,
        height: largestPhoto.height,
      }),
    )
  }
  appendAudioVideoElements(message, elements)
  if (message.document !== undefined) {
    elements.push(
      h.file(
        `${TELEGRAM_FILE_URI_PREFIX}${message.document.file_id}`,
        message.document.file_name ?? DEFAULT_DOCUMENT_FILENAME,
        { size: message.document.file_size, mime: message.document.mime_type },
      ),
    )
  }
}

/**
 * Translate a Telegram {@link TelegramMessage} into normalized immutable protocol {@link Element}s.
 *
 * @param message - Raw Telegram message object.
 * @returns Normalized element array including reply quote, mentions, text, and media nodes.
 */
export function telegramMessageToElements(message: TelegramMessage): readonly Element[] {
  const elements: Element[] = []
  if (message.reply_to_message !== undefined) {
    const reply = message.reply_to_message
    elements.push(
      h.quote(String(reply.message_id), {
        authorId: reply.from !== undefined ? String(reply.from.id) : undefined,
        channelId: String(reply.chat.id),
      }),
    )
  }

  if (message.text !== undefined) {
    appendTextWithEntities(message.text, message.entities, elements)
  } else if (message.caption !== undefined) {
    appendTextWithEntities(message.caption, message.caption_entities, elements)
  }

  appendMediaElements(message, elements)
  return h.normalize(elements)
}

function buildQuoteRef(reply: TelegramMessage | undefined): MessageQuoteRef | undefined {
  if (reply === undefined) return undefined
  return {
    id: String(reply.message_id),
    authorId: reply.from !== undefined ? String(reply.from.id) : undefined,
    text: reply.text ?? reply.caption,
  }
}

function buildProtocolMessage(
  botId: string,
  target: ChannelTarget,
  telegramMessage: TelegramMessage,
): Message {
  const elements = telegramMessageToElements(telegramMessage)
  const author = buildTelegramAuthor(botId, telegramMessage.from, telegramMessage.chat)
  const createdAt = telegramMessage.date * SECONDS_TO_MS
  const updatedAt =
    telegramMessage.edit_date !== undefined ? telegramMessage.edit_date * SECONDS_TO_MS : undefined

  return {
    id: String(telegramMessage.message_id),
    elements,
    text: h.toPlainText(elements),
    channel: {
      id: target.channelId,
      type: target.isDirect ? ChannelType.DIRECT : ChannelType.TEXT,
      name: telegramMessage.chat.title ?? telegramMessage.chat.username,
      guildId: target.guildId,
      parentId: target.threadId !== undefined ? target.channelId : undefined,
    },
    guild:
      target.guildId !== undefined
        ? { id: target.guildId, name: telegramMessage.chat.title }
        : undefined,
    author,
    quote: buildQuoteRef(telegramMessage.reply_to_message),
    createdAt,
    ...(updatedAt !== undefined ? { updatedAt } : {}),
    ...(telegramMessage.message_thread_id !== undefined
      ? { metadata: Object.freeze({ messageThreadId: telegramMessage.message_thread_id }) }
      : {}),
  }
}

function buildCallbackTarget(botId: string, callbackQuery: TelegramCallbackQuery): ChannelTarget {
  if (callbackQuery.message !== undefined) {
    return buildTelegramChannelTarget(
      botId,
      callbackQuery.message.chat,
      callbackQuery.message.message_thread_id,
    )
  }
  return {
    platform: TELEGRAM_PLATFORM,
    botId,
    channelId: String(callbackQuery.from.id),
    isDirect: true,
  }
}

function emitCallbackInteraction(
  ctx: Context,
  bot: TelegramNormalizerBotSeam,
  callbackQuery: TelegramCallbackQuery,
  signal?: AbortSignal,
): void {
  const target = buildCallbackTarget(bot.botId, callbackQuery)
  const chat: TelegramChat = callbackQuery.message?.chat ?? {
    id: callbackQuery.from.id,
    type: PRIVATE_CHAT_TYPE,
  }
  const author = buildTelegramAuthor(bot.botId, callbackQuery.from, chat)
  const rawData = callbackQuery.data ?? ''
  const actionId = bot.resolveCallbackData(rawData)

  const event: InteractionEvent = {
    eventId: randomUUID(),
    type: 'interaction',
    kind: InteractionKind.BUTTON,
    platform: TELEGRAM_PLATFORM,
    botId: bot.botId,
    timestamp: Date.now(),
    interactionId: callbackQuery.id,
    interactionToken: callbackQuery.id,
    target,
    author,
    actionId,
    messageId:
      callbackQuery.message !== undefined ? String(callbackQuery.message.message_id) : undefined,
    values:
      callbackQuery.data !== undefined ? Object.freeze({ data: callbackQuery.data }) : undefined,
    raw: callbackQuery,
  }

  ctx.emit('protocol/interaction', event)
  bot.scheduleCallbackAnswerFallback(callbackQuery.id, signal)
}

function emitInboundMessage(
  ctx: Context,
  botId: string,
  telegramMessage: TelegramMessage,
  rawUpdate: TelegramUpdate,
): void {
  const target = buildTelegramChannelTarget(
    botId,
    telegramMessage.chat,
    telegramMessage.message_thread_id,
  )
  const message = buildProtocolMessage(botId, target, telegramMessage)
  const event: InboundMessageEvent = {
    eventId: randomUUID(),
    type: 'message',
    platform: TELEGRAM_PLATFORM,
    botId,
    timestamp: message.createdAt,
    target,
    message,
    author: message.author,
    raw: rawUpdate,
  }
  ctx.emit('protocol/message', event)
}

function emitUpdatedMessage(
  ctx: Context,
  botId: string,
  telegramMessage: TelegramMessage,
  rawUpdate: TelegramUpdate,
): void {
  const target = buildTelegramChannelTarget(
    botId,
    telegramMessage.chat,
    telegramMessage.message_thread_id,
  )
  const message = buildProtocolMessage(botId, target, telegramMessage)
  const event: MessageUpdatedEvent = {
    eventId: randomUUID(),
    type: 'message-updated',
    platform: TELEGRAM_PLATFORM,
    botId,
    timestamp: message.updatedAt ?? message.createdAt,
    target,
    message,
    raw: rawUpdate,
  }
  ctx.emit('protocol/message-updated', event)
}

/**
 * Normalize a raw Telegram Bot API {@link TelegramUpdate} and emit the corresponding
 * authoritative `protocol/*` event (`protocol/message`, `protocol/message-updated`, or
 * `protocol/interaction` with a delayed fallback `answerCallbackQuery` timer).
 *
 * @param ctx - Owning adapter plugin {@link Context}.
 * @param bot - Receiving bot seam implementing callback decoding and fallback scheduling.
 * @param update - Raw Telegram update object.
 * @param signal - Optional cancellation signal forwarded to the fallback `answerCallbackQuery`.
 */
export async function normalizeAndEmitTelegramUpdate(
  ctx: Context,
  bot: TelegramNormalizerBotSeam,
  update: TelegramUpdate,
  signal?: AbortSignal,
): Promise<void> {
  if (update.message !== undefined) {
    emitInboundMessage(ctx, bot.botId, update.message, update)
    return
  }
  if (update.edited_message !== undefined) {
    emitUpdatedMessage(ctx, bot.botId, update.edited_message, update)
    return
  }
  if (update.callback_query !== undefined) {
    emitCallbackInteraction(ctx, bot, update.callback_query, signal)
  }
}
