/**
 * Complete QQ Open Platform dispatch decoder translating Group, C2C, Guild, DMS,
 * deletion, interaction, membership, and request events into `@elysia-ai/protocol` DTOs.
 */

import type { Context } from '@elysia-ai/kernel'
import {
  type ChannelTarget,
  ChannelType,
  type Element,
  GuildMemberChangeAction,
  h,
  InteractionKind,
  type Message,
  type MessageAuthor,
  type MessageQuoteRef,
  ProtocolRequestKind,
  serializeChannelTargetKey,
  type User,
} from '@elysia-ai/protocol'
import type { QQApiClient } from './api-client.ts'
import {
  encodeQQC2CTarget,
  encodeQQGroupTarget,
  encodeQQGuildChannelTarget,
  encodeQQGuildDmsTarget,
  QQ_GUILD_CHANNEL_PREFIX,
} from './channel-codec.ts'
import { QQ_PLATFORM, type QQConfig } from './config.ts'
import {
  extractQuotedReferenceFromExt,
  extractReferenceFromExt,
  type MessageReferenceCache,
  type PassiveReplyTracker,
} from './state-caches.ts'
import {
  type QQAttachment,
  QQBotType,
  type QQGroupMemberEventPayload,
  type QQGroupOrC2CMessagePayload,
  type QQGuildMemberEventPayload,
  type QQGuildMessagePayload,
  QQIntents,
  type QQInteractionPayload,
  type QQMessageDeletePayload,
  type QQMessageElement,
  type QQRequestEventPayload,
} from './types.ts'

const LOGGER_SCOPE = `adapter:${QQ_PLATFORM}:inbound`
const GO_MONOTONIC_SUFFIX_PATTERN = /\s+m=[+-]?\d+(?:\.\d+)?$/
const GO_TIMESTAMP_PATTERN =
  /^(\d{4}-\d{2}-\d{2})\s+(\d{2}:\d{2}:\d{2}(?:\.\d+)?)\s+([+-]\d{2})(\d{2})/
const GUILD_INLINE_TOKEN_PATTERN = /<@!?([^>]+)>|<#([^>]+)>|@everyone/g
const URL_SCHEME_PATTERN = /^[a-z][a-z0-9+.-]*:\/\//i
const PROTOCOL_RELATIVE_PREFIX = '//'
const HTTPS_SCHEME = 'https:'
const HTTPS_PREFIX = 'https://'
const MIME_IMAGE_PREFIX = 'image/'
const MIME_VIDEO_PREFIX = 'video/'
const MIME_AUDIO_PREFIX = 'audio/'
const DEFAULT_ATTACHMENT_FILENAME = 'file'
const INTERACTION_ACK_SUCCESS_CODE = 0
const QQ_CHAT_TYPE_GROUP = 1
const QQ_CHAT_TYPE_C2C = 2
const QQ_CHAT_TYPE_GUILD = 3

const QQEventType = {
  GROUP_AT_MESSAGE_CREATE: 'GROUP_AT_MESSAGE_CREATE',
  GROUP_MESSAGE_CREATE: 'GROUP_MESSAGE_CREATE',
  C2C_MESSAGE_CREATE: 'C2C_MESSAGE_CREATE',
  AT_MESSAGE_CREATE: 'AT_MESSAGE_CREATE',
  MESSAGE_CREATE: 'MESSAGE_CREATE',
  DIRECT_MESSAGE_CREATE: 'DIRECT_MESSAGE_CREATE',
  MESSAGE_DELETE: 'MESSAGE_DELETE',
  PUBLIC_MESSAGE_DELETE: 'PUBLIC_MESSAGE_DELETE',
  DIRECT_MESSAGE_DELETE: 'DIRECT_MESSAGE_DELETE',
  INTERACTION_CREATE: 'INTERACTION_CREATE',
  GROUP_MEMBER_ADD: 'GROUP_MEMBER_ADD',
  GROUP_MEMBER_UPDATE: 'GROUP_MEMBER_UPDATE',
  GROUP_MEMBER_REMOVE: 'GROUP_MEMBER_REMOVE',
  GUILD_MEMBER_ADD: 'GUILD_MEMBER_ADD',
  GUILD_MEMBER_UPDATE: 'GUILD_MEMBER_UPDATE',
  GUILD_MEMBER_DELETE: 'GUILD_MEMBER_DELETE',
  GROUP_JOIN_REQUEST: 'GROUP_JOIN_REQUEST',
  FRIEND_ADD: 'FRIEND_ADD',
  GROUP_ADD_ROBOT: 'GROUP_ADD_ROBOT',
} as const

const MEMBER_CHANGE_ACTIONS: Readonly<Record<string, GuildMemberChangeAction>> = {
  [QQEventType.GROUP_MEMBER_ADD]: GuildMemberChangeAction.ADDED,
  [QQEventType.GROUP_MEMBER_REMOVE]: GuildMemberChangeAction.REMOVED,
  [QQEventType.GUILD_MEMBER_ADD]: GuildMemberChangeAction.ADDED,
  [QQEventType.GUILD_MEMBER_DELETE]: GuildMemberChangeAction.REMOVED,
}

/** Minimal host contract consumed by {@link dispatchQQEvent}. */
export interface QQInboundHost {
  readonly botId: string
  readonly selfOpenid: string | null
  readonly config: QQConfig
  readonly apiClient: QQApiClient
  readonly passiveTracker: PassiveReplyTracker
  readonly refCache: MessageReferenceCache
}

/**
 * Parse QQ ISO-8601 or Go `time.Time.String()` timestamps (with monotonic `m=+...` suffix)
 * into UTC epoch milliseconds.
 */
export function parseQQTimestamp(raw: string | undefined, fallbackMs: number = Date.now()): number {
  if (raw === undefined || raw.trim().length === 0) return fallbackMs
  const cleaned = raw.trim().replace(GO_MONOTONIC_SUFFIX_PATTERN, '')
  // Match Go layout "2026-12-22 00:30:00 +0800 CST" before Date.parse so V8 never misreads CST as UTC-6.
  const goMatch = GO_TIMESTAMP_PATTERN.exec(cleaned)
  if (goMatch !== null) {
    const iso = `${goMatch[1]}T${goMatch[2]}${goMatch[3]}:${goMatch[4]}`
    const parsed = Date.parse(iso)
    if (Number.isFinite(parsed)) return parsed
  }
  const direct = Date.parse(cleaned)
  return Number.isFinite(direct) ? direct : fallbackMs
}

function normalizeAttachmentUrl(rawUrl: string): string {
  const trimmed = rawUrl.trim()
  if (trimmed.startsWith(PROTOCOL_RELATIVE_PREFIX)) return `${HTTPS_SCHEME}${trimmed}`
  if (!URL_SCHEME_PATTERN.test(trimmed)) return `${HTTPS_PREFIX}${trimmed}`
  return trimmed
}

function convertAttachmentToElement(attachment: QQAttachment): Element | null {
  const rawUrl = attachment.voice_wav_url ?? attachment.url
  if (rawUrl === undefined || rawUrl.trim().length === 0) return null
  const src = normalizeAttachmentUrl(rawUrl)
  const contentType = (attachment.content_type ?? '').toLowerCase()

  if (contentType.startsWith(MIME_IMAGE_PREFIX)) {
    return h.image(src, {
      alt: attachment.filename,
      width: attachment.width,
      height: attachment.height,
      mime: attachment.content_type,
    })
  }
  if (contentType.startsWith(MIME_VIDEO_PREFIX)) {
    return h.video(src, {
      width: attachment.width,
      height: attachment.height,
      mime: attachment.content_type,
    })
  }
  if (contentType.startsWith(MIME_AUDIO_PREFIX) || attachment.voice_wav_url !== undefined) {
    return h.audio(src, {
      title: attachment.filename,
      mime: attachment.content_type,
    })
  }
  return h.file(src, attachment.filename ?? DEFAULT_ATTACHMENT_FILENAME, {
    size: attachment.size,
    mime: attachment.content_type,
  })
}

function appendAttachmentElements(
  elements: Element[],
  attachments: readonly QQAttachment[] | undefined,
): void {
  if (attachments === undefined) return
  for (const attachment of attachments) {
    const attachmentElement = convertAttachmentToElement(attachment)
    if (attachmentElement !== null) elements.push(attachmentElement)
  }
}

function parseInlineMentionElements(
  content: string,
  botId: string,
  selfTokens?: ReadonlySet<string>,
): { readonly elements: Element[]; readonly hasBotMention: boolean } {
  const elements: Element[] = []
  let hasBotMention = false
  let lastIndex = 0
  GUILD_INLINE_TOKEN_PATTERN.lastIndex = 0
  let match = GUILD_INLINE_TOKEN_PATTERN.exec(content)

  while (match !== null) {
    if (match.index > lastIndex) {
      elements.push(h.text(content.slice(lastIndex, match.index)))
    }
    const mentionedUserId = match[1]
    const mentionedChannelId = match[2]
    if (mentionedUserId !== undefined) {
      const isBotMention = selfTokens?.has(mentionedUserId) ?? false
      if (isBotMention) hasBotMention = true
      elements.push(h.at(isBotMention ? botId : mentionedUserId))
    } else if (mentionedChannelId !== undefined) {
      elements.push(h.sharp(mentionedChannelId))
    } else {
      elements.push(h.atAll())
    }
    lastIndex = match.index + match[0].length
    match = GUILD_INLINE_TOKEN_PATTERN.exec(content)
  }

  if (lastIndex < content.length) {
    elements.push(h.text(content.slice(lastIndex)))
  }
  return { elements, hasBotMention }
}

function parseGroupTextElements(
  content: string,
  botId: string,
  selfOpenid: string | null,
  isGroupAtEvent: boolean,
): Element[] {
  const selfTokens = new Set<string>([botId])
  if (selfOpenid !== null && selfOpenid.length > 0) selfTokens.add(selfOpenid)

  const { elements, hasBotMention } = parseInlineMentionElements(content, botId, selfTokens)
  if (!isGroupAtEvent || hasBotMention) return elements

  if (elements[0]?.type === 'text') {
    const trimmedFirst = (elements[0] as Element<'text'>).attrs.content.trimStart()
    if (trimmedFirst.length === 0) {
      elements.shift()
    } else {
      elements[0] = h.text(trimmedFirst)
    }
  }
  elements.unshift(h.at(botId))
  return elements
}

function buildGroupOrC2CElements(
  content: string,
  host: QQInboundHost,
  isC2C: boolean,
  isGroupAt: boolean,
): Element[] {
  if (isC2C) {
    return content.length > 0 ? [h.text(content)] : []
  }
  return parseGroupTextElements(content, host.botId, host.selfOpenid, isGroupAt)
}

function extractQuotedFromMsgElements(
  msgElements: readonly QQMessageElement[] | undefined,
): { readonly text?: string; readonly authorId?: string; readonly refIdx?: string } | undefined {
  if (msgElements === undefined || msgElements.length === 0) return undefined
  const textParts: string[] = []
  let authorId: string | undefined
  let refIdx: string | undefined
  for (const element of msgElements) {
    const textPart = element.text ?? element.content
    if (typeof textPart === 'string' && textPart.length > 0) textParts.push(textPart)
    authorId ??= element.author_id ?? element.member_openid ?? element.user_openid
    refIdx ??= element.ref_idx
  }
  const text = textParts.join('').trim()
  if (text.length === 0 && refIdx === undefined) return undefined
  return {
    ...(text.length > 0 ? { text } : {}),
    ...(authorId !== undefined ? { authorId } : {}),
    ...(refIdx !== undefined ? { refIdx } : {}),
  }
}

function buildAuthor(
  host: QQInboundHost,
  senderId: string,
  rawUser:
    | {
        readonly username?: string
        readonly avatar?: string
        readonly bot?: boolean
      }
    | undefined,
  memberNick?: string,
  memberRoles?: readonly string[],
  joinedAtMs?: number,
): MessageAuthor {
  const isSelf =
    senderId === host.botId || (host.selfOpenid !== null && senderId === host.selfOpenid)
  const user: User = {
    id: senderId,
    name: rawUser?.username,
    nick: memberNick,
    avatar: rawUser?.avatar,
    isBot: rawUser?.bot === true,
  }
  const hasMemberMetadata =
    memberNick !== undefined || memberRoles !== undefined || joinedAtMs !== undefined
  return {
    user,
    ...(hasMemberMetadata
      ? {
          member: {
            user,
            nick: memberNick,
            roles: memberRoles,
            joinedAt: joinedAtMs,
          },
        }
      : {}),
    isSelf,
  }
}

function buildQuoteRef(
  host: QQInboundHost,
  payload: QQGroupOrC2CMessagePayload,
): MessageQuoteRef | undefined {
  const sceneExt = payload.message_scene?.ext
  const quotedRefIdx = extractQuotedReferenceFromExt(sceneExt)
  const quotedElementInfo = extractQuotedFromMsgElements(payload.msg_elements)
  const resolvedMsgId =
    payload.message_reference?.message_id ??
    (quotedRefIdx !== undefined ? host.refCache.getMessageId(quotedRefIdx) : undefined) ??
    (quotedElementInfo?.refIdx !== undefined
      ? host.refCache.getMessageId(quotedElementInfo.refIdx)
      : undefined)
  const quoteId = resolvedMsgId ?? quotedRefIdx ?? quotedElementInfo?.refIdx
  if (quoteId === undefined) return undefined
  return {
    id: quoteId,
    ...(quotedElementInfo?.authorId !== undefined ? { authorId: quotedElementInfo.authorId } : {}),
    ...(quotedElementInfo?.text !== undefined ? { text: quotedElementInfo.text } : {}),
  }
}

function emitProtocolMessage(
  ctx: Context,
  host: QQInboundHost,
  eventId: string,
  timestamp: number,
  target: ChannelTarget,
  message: Message,
  author: MessageAuthor,
  rawPayload: unknown,
): void {
  ctx.emit('protocol/message', {
    eventId,
    platform: QQ_PLATFORM,
    botId: host.botId,
    timestamp,
    type: 'message',
    target,
    message,
    author,
    raw: rawPayload,
  })
}

function handleGroupOrC2CMessage(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  payload: QQGroupOrC2CMessagePayload,
): void {
  const isC2C = eventType === QQEventType.C2C_MESSAGE_CREATE
  const isGroupAt = eventType === QQEventType.GROUP_AT_MESSAGE_CREATE
  const groupOpenid = payload.group_openid ?? payload.group_id ?? ''
  const senderId =
    (isC2C ? payload.author?.user_openid : payload.author?.member_openid) ??
    payload.author?.union_openid ??
    payload.author?.id ??
    ''

  const target = isC2C
    ? encodeQQC2CTarget(host.botId, senderId)
    : encodeQQGroupTarget(host.botId, groupOpenid)
  const timestamp = parseQQTimestamp(payload.timestamp)
  host.passiveTracker.recordMessage(serializeChannelTargetKey(target), payload.id, timestamp)

  const ownRefIdx = extractReferenceFromExt(payload.message_scene?.ext)
  if (ownRefIdx !== undefined) {
    host.refCache.record(target.channelId, payload.id, ownRefIdx, timestamp)
  }

  const rawElements = buildGroupOrC2CElements(payload.content ?? '', host, isC2C, isGroupAt)
  appendAttachmentElements(rawElements, payload.attachments)

  const quote = buildQuoteRef(host, payload)
  if (quote !== undefined) {
    rawElements.unshift(
      h.quote(quote.id, quote.authorId ? { authorId: quote.authorId } : undefined),
    )
  }

  const elements = h.normalize(rawElements)
  const author = buildAuthor(host, senderId, payload.author)
  const message: Message = {
    id: payload.id,
    elements,
    text: h.toPlainText(elements),
    channel: {
      id: target.channelId,
      type: isC2C ? ChannelType.DIRECT : ChannelType.TEXT,
      ...(isC2C ? {} : { guildId: groupOpenid }),
    },
    ...(isC2C ? {} : { guild: { id: groupOpenid } }),
    author,
    ...(quote !== undefined ? { quote } : {}),
    createdAt: timestamp,
    ...(ownRefIdx !== undefined ? { metadata: { refIdx: ownRefIdx } } : {}),
  }

  emitProtocolMessage(ctx, host, eventId, timestamp, target, message, author, payload)
}

function handleGuildOrDmsMessage(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  payload: QQGuildMessagePayload,
): void {
  // Avoid duplicate delivery when private bots subscribe to both AT_MESSAGE_CREATE and MESSAGE_CREATE.
  if (
    eventType === QQEventType.AT_MESSAGE_CREATE &&
    host.config.botType === QQBotType.PRIVATE &&
    (host.config.ws.intents & QQIntents.GUILD_MESSAGES) !== 0
  ) {
    return
  }

  const isDms = eventType === QQEventType.DIRECT_MESSAGE_CREATE
  const target = isDms
    ? encodeQQGuildDmsTarget(host.botId, payload.guild_id, payload.channel_id)
    : encodeQQGuildChannelTarget(host.botId, payload.guild_id, payload.channel_id)
  const timestamp = parseQQTimestamp(payload.timestamp)
  host.passiveTracker.recordMessage(serializeChannelTargetKey(target), payload.id, timestamp)

  const { elements: rawElements } = parseInlineMentionElements(payload.content ?? '', host.botId)
  appendAttachmentElements(rawElements, payload.attachments)

  const refMsgId = payload.message_reference?.message_id
  const quote: MessageQuoteRef | undefined = refMsgId !== undefined ? { id: refMsgId } : undefined
  if (quote !== undefined) {
    rawElements.unshift(h.quote(quote.id))
  }

  const elements = h.normalize(rawElements)
  const senderId = payload.author?.id ?? payload.author?.union_openid ?? ''
  const joinedAtMs =
    payload.member?.joined_at !== undefined ? parseQQTimestamp(payload.member.joined_at) : undefined
  const author = buildAuthor(
    host,
    senderId,
    payload.author,
    payload.member?.nick,
    payload.member?.roles,
    joinedAtMs,
  )
  const encodedGuildId = `${QQ_GUILD_CHANNEL_PREFIX}${payload.guild_id}`

  const message: Message = {
    id: payload.id,
    elements,
    text: h.toPlainText(elements),
    channel: {
      id: target.channelId,
      type: isDms ? ChannelType.DIRECT : ChannelType.TEXT,
      ...(isDms ? {} : { guildId: encodedGuildId }),
    },
    ...(isDms ? {} : { guild: { id: encodedGuildId } }),
    author,
    ...(quote !== undefined ? { quote } : {}),
    createdAt: timestamp,
    ...(payload.edited_timestamp !== undefined
      ? { updatedAt: parseQQTimestamp(payload.edited_timestamp) }
      : {}),
  }

  emitProtocolMessage(ctx, host, eventId, timestamp, target, message, author, payload)
}

function resolveMessageDeleteTarget(
  host: QQInboundHost,
  eventType: string,
  payload: QQMessageDeletePayload,
): ChannelTarget {
  const guildId = payload.message?.guild_id ?? payload.guild_id ?? ''
  const channelId = payload.message?.channel_id ?? payload.channel_id ?? ''
  if (eventType === QQEventType.DIRECT_MESSAGE_DELETE) {
    return encodeQQGuildDmsTarget(host.botId, guildId, channelId || undefined)
  }
  const groupOpenid = payload.message?.group_openid ?? payload.group_openid
  if (groupOpenid !== undefined && groupOpenid.length > 0) {
    return encodeQQGroupTarget(host.botId, groupOpenid)
  }
  return encodeQQGuildChannelTarget(host.botId, guildId, channelId)
}

function handleMessageDelete(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  payload: QQMessageDeletePayload,
): void {
  const messageId = payload.message?.id ?? payload.id ?? ''
  const target = resolveMessageDeleteTarget(host, eventType, payload)

  ctx.emit('protocol/message-deleted', {
    eventId,
    platform: QQ_PLATFORM,
    botId: host.botId,
    timestamp: parseQQTimestamp(payload.timestamp),
    type: 'message-deleted',
    target,
    messageId,
    operatorId:
      payload.op_user?.id ?? payload.op_user?.member_openid ?? payload.op_user?.user_openid,
    raw: payload,
  })
}

function resolveInteractionTarget(
  host: QQInboundHost,
  payload: QQInteractionPayload,
): ChannelTarget {
  if (payload.chat_type === QQ_CHAT_TYPE_GROUP || payload.group_openid !== undefined) {
    return encodeQQGroupTarget(host.botId, payload.group_openid ?? '')
  }
  if (payload.chat_type === QQ_CHAT_TYPE_C2C || payload.user_openid !== undefined) {
    return encodeQQC2CTarget(
      host.botId,
      payload.user_openid ?? payload.data?.resolved?.user_id ?? '',
    )
  }
  if (payload.chat_type === QQ_CHAT_TYPE_GUILD || payload.channel_id !== undefined) {
    return encodeQQGuildChannelTarget(host.botId, payload.guild_id ?? '', payload.channel_id ?? '')
  }
  return encodeQQGroupTarget(host.botId, payload.guild_id ?? '')
}

async function handleInteractionCreate(
  ctx: Context,
  host: QQInboundHost,
  eventId: string,
  payload: QQInteractionPayload,
): Promise<void> {
  const target = resolveInteractionTarget(host, payload)
  const timestamp = parseQQTimestamp(payload.timestamp)
  host.passiveTracker.recordEvent(serializeChannelTargetKey(target), payload.id, timestamp)

  const resolved = payload.data?.resolved
  const senderId = payload.group_member_openid ?? payload.user_openid ?? resolved?.user_id ?? ''
  const actionId =
    resolved?.button_data ?? resolved?.button_id ?? resolved?.feature_id ?? payload.id
  const author = buildAuthor(host, senderId, undefined)

  ctx.emit('protocol/interaction', {
    eventId,
    platform: QQ_PLATFORM,
    botId: host.botId,
    timestamp,
    type: 'interaction',
    kind: InteractionKind.BUTTON,
    interactionId: payload.id,
    target,
    author,
    actionId,
    ...(resolved?.message_id !== undefined ? { messageId: resolved.message_id } : {}),
    ...(resolved !== undefined ? { values: resolved } : {}),
    raw: payload,
  })

  if (!host.config.messaging.shouldAutoAcknowledgeInteractions) return
  try {
    await host.apiClient.acknowledgeInteraction(payload.id, INTERACTION_ACK_SUCCESS_CODE)
  } catch (error: unknown) {
    ctx
      .logger(LOGGER_SCOPE)
      .warn({ err: error, interactionId: payload.id }, 'failed to auto-ACK QQ interaction')
  }
}

function resolveMemberChangeAction(eventType: string): GuildMemberChangeAction {
  return MEMBER_CHANGE_ACTIONS[eventType] ?? GuildMemberChangeAction.UPDATED
}

function handleGroupMemberChanged(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  payload: QQGroupMemberEventPayload,
): void {
  const action = resolveMemberChangeAction(eventType)
  const groupOpenid = payload.group_openid ?? ''
  const memberOpenid = payload.member_openid ?? payload.member?.member_openid ?? ''
  const user: User = { id: memberOpenid, nick: payload.member?.nick, isBot: false }

  ctx.emit('protocol/guild-member-changed', {
    eventId,
    platform: QQ_PLATFORM,
    botId: host.botId,
    timestamp: parseQQTimestamp(payload.timestamp),
    type: 'guild-member-changed',
    action,
    guild: { id: groupOpenid },
    member: { user, nick: payload.member?.nick, roles: payload.member?.roles },
    user,
    ...(payload.op_member_openid !== undefined ? { operatorId: payload.op_member_openid } : {}),
    raw: payload,
  })
}

function handleGuildMemberChanged(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  payload: QQGuildMemberEventPayload,
): void {
  const action = resolveMemberChangeAction(eventType)
  const guildId = `${QQ_GUILD_CHANNEL_PREFIX}${payload.guild_id ?? ''}`
  const user: User = {
    id: payload.user?.id ?? '',
    name: payload.user?.username,
    nick: payload.nick,
    avatar: payload.user?.avatar,
    isBot: payload.user?.bot === true,
  }
  const joinedAt = payload.joined_at !== undefined ? parseQQTimestamp(payload.joined_at) : undefined

  ctx.emit('protocol/guild-member-changed', {
    eventId,
    platform: QQ_PLATFORM,
    botId: host.botId,
    timestamp: Date.now(),
    type: 'guild-member-changed',
    action,
    guild: { id: guildId },
    member: { user, nick: payload.nick, roles: payload.roles, joinedAt },
    user,
    ...(payload.op_user_id !== undefined ? { operatorId: payload.op_user_id } : {}),
    raw: payload,
  })
}

function handleRequestEvent(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  payload: QQRequestEventPayload,
): void {
  const timestamp = parseQQTimestamp(payload.timestamp)
  const requestId = payload.request_id ?? payload.id ?? eventId
  const baseEvent = {
    eventId,
    platform: QQ_PLATFORM,
    botId: host.botId,
    timestamp,
    type: 'request' as const,
    requestId,
    raw: payload,
  }

  if (eventType === QQEventType.FRIEND_ADD) {
    const userOpenid = payload.user_openid ?? ''
    const target = encodeQQC2CTarget(host.botId, userOpenid)
    host.passiveTracker.recordEvent(serializeChannelTargetKey(target), eventId, timestamp)
    ctx.emit('protocol/request', {
      ...baseEvent,
      kind: ProtocolRequestKind.FRIEND,
      user: { id: userOpenid, isBot: false },
    })
    return
  }

  const groupOpenid = payload.group_openid ?? ''
  if (eventType === QQEventType.GROUP_ADD_ROBOT) {
    const target = encodeQQGroupTarget(host.botId, groupOpenid)
    host.passiveTracker.recordEvent(serializeChannelTargetKey(target), eventId, timestamp)
    ctx.emit('protocol/request', {
      ...baseEvent,
      kind: ProtocolRequestKind.GUILD_INVITE,
      user: { id: payload.op_member_openid ?? '', isBot: false },
      guild: { id: groupOpenid },
    })
    return
  }

  const memberOpenid = payload.member_openid ?? payload.user_openid ?? ''
  const requestComment = payload.comment ?? payload.reason
  ctx.emit('protocol/request', {
    ...baseEvent,
    kind: ProtocolRequestKind.GUILD_MEMBER_JOIN,
    user: { id: memberOpenid, isBot: false },
    guild: { id: groupOpenid },
    ...(requestComment ? { comment: requestComment } : {}),
  })
}

/**
 * Decode and emit a single QQ Op `0` dispatch event onto `ctx`.
 *
 * @param ctx - Owning plugin context.
 * @param host - Bot runtime state, API client, and passive/reference caches.
 * @param eventType - QQ dispatch event name (`d.t`).
 * @param eventId - Unique event ID for idempotency.
 * @param rawPayload - Dispatch payload (`d`).
 */
export async function dispatchQQEvent(
  ctx: Context,
  host: QQInboundHost,
  eventType: string,
  eventId: string,
  rawPayload: unknown,
): Promise<void> {
  if (typeof rawPayload !== 'object' || rawPayload === null) return

  switch (eventType) {
    case QQEventType.GROUP_AT_MESSAGE_CREATE:
    case QQEventType.GROUP_MESSAGE_CREATE:
    case QQEventType.C2C_MESSAGE_CREATE:
      handleGroupOrC2CMessage(
        ctx,
        host,
        eventType,
        eventId,
        rawPayload as QQGroupOrC2CMessagePayload,
      )
      return
    case QQEventType.AT_MESSAGE_CREATE:
    case QQEventType.MESSAGE_CREATE:
    case QQEventType.DIRECT_MESSAGE_CREATE:
      handleGuildOrDmsMessage(ctx, host, eventType, eventId, rawPayload as QQGuildMessagePayload)
      return
    case QQEventType.MESSAGE_DELETE:
    case QQEventType.PUBLIC_MESSAGE_DELETE:
    case QQEventType.DIRECT_MESSAGE_DELETE:
      handleMessageDelete(ctx, host, eventType, eventId, rawPayload as QQMessageDeletePayload)
      return
    case QQEventType.INTERACTION_CREATE:
      await handleInteractionCreate(ctx, host, eventId, rawPayload as QQInteractionPayload)
      return
    case QQEventType.GROUP_MEMBER_ADD:
    case QQEventType.GROUP_MEMBER_UPDATE:
    case QQEventType.GROUP_MEMBER_REMOVE:
      handleGroupMemberChanged(
        ctx,
        host,
        eventType,
        eventId,
        rawPayload as QQGroupMemberEventPayload,
      )
      return
    case QQEventType.GUILD_MEMBER_ADD:
    case QQEventType.GUILD_MEMBER_UPDATE:
    case QQEventType.GUILD_MEMBER_DELETE:
      handleGuildMemberChanged(
        ctx,
        host,
        eventType,
        eventId,
        rawPayload as QQGuildMemberEventPayload,
      )
      return
    case QQEventType.GROUP_JOIN_REQUEST:
    case QQEventType.FRIEND_ADD:
    case QQEventType.GROUP_ADD_ROBOT:
      handleRequestEvent(ctx, host, eventType, eventId, rawPayload as QQRequestEventPayload)
      return
    default:
      return
  }
}
