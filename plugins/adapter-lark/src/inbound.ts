/**
 * Unified Lark/Feishu inbound event & card-action callback normalizer shared by both
 * Webhook and long-connection WebSocket modes.
 */

import { randomUUID } from 'node:crypto'
import type { Context } from '@elysia-ai/kernel'
import {
  type ChannelTarget,
  ChannelType,
  GuildMemberChangeAction,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  type MessageAuthor,
} from '@elysia-ai/protocol'
import type { EnterpriseChatRoleSnapshot, LarkBot } from './bot.ts'
import { buildLarkCardActionResponse, type LarkCardActionCallbackResponse } from './card-builder.ts'
import { LARK_PLATFORM } from './config.ts'
import { type LarkInboundMention, parseLarkInboundMessageContent } from './elements-codec.ts'

const EVENT_TYPE_MESSAGE_RECEIVE = 'im.message.receive_v1'
const EVENT_TYPE_MESSAGE_RECALLED = 'im.message.recalled_v1'
const EVENT_TYPE_MEMBER_ADDED = 'im.chat.member.user.added_v1'
const EVENT_TYPE_MEMBER_DELETED = 'im.chat.member.user.deleted_v1'
const EVENT_TYPE_CARD_ACTION = 'card.action.trigger'
const CHAT_TYPE_P2P = 'p2p'
const ROLE_OWNER = 'owner'
const ROLE_ADMIN = 'admin'
const ROLE_MANAGER = 'manager'
const ROLE_MEMBER = 'member'
const LARK_BUTTON_ACTION_ID_KEY = 'elysia_action_id'
const FALLBACK_ACTION_ID_KEY = 'action_id'
const DEFAULT_CARD_TOAST_TEXT = '已收到操作'

/** Normalized enterprise chat role and tenant metadata attached to `message.metadata.enterprise`. */
export interface LarkEnterpriseMetadata {
  readonly chatType: 'p2p' | 'group'
  readonly chatMode?: string
  readonly tenantKey?: string
  readonly isGroupOwner: boolean
  readonly isGroupAdmin: boolean
  readonly roles: readonly string[]
}

/** Structured Lark Open ID bag used across v2 event payloads. */
export interface LarkUserIdBag {
  readonly open_id?: string
  readonly user_id?: string
  readonly union_id?: string
}

/** Raw Lark Event Schema 2.0 envelope or legacy Card Callback v1 payload. */
export interface RawLarkInboundPayload {
  readonly schema?: string
  readonly type?: string
  readonly token?: string
  readonly challenge?: string
  readonly uuid?: string
  readonly header?: {
    readonly event_id?: string
    readonly event_type?: string
    readonly create_time?: string
    readonly token?: string
    readonly app_id?: string
    readonly tenant_key?: string
  }
  readonly event?: Readonly<Record<string, unknown>>
  /** Legacy v1 card callback fields. */
  readonly open_id?: string
  readonly user_id?: string
  readonly open_message_id?: string
  readonly open_chat_id?: string
  readonly tenant_key?: string
  readonly action?: Readonly<Record<string, unknown>>
}

interface RawLarkMessageBody {
  readonly message_id?: string
  readonly root_id?: string
  readonly parent_id?: string
  readonly thread_id?: string
  readonly create_time?: string
  readonly chat_id?: string
  readonly chat_type?: string
  readonly chat_mode?: string
  readonly message_type?: string
  readonly content?: string
  readonly mentions?: readonly LarkInboundMention[]
}

interface RawLarkMessageEvent {
  readonly sender?: {
    readonly sender_id?: LarkUserIdBag
    readonly sender_type?: string
    readonly tenant_key?: string
    readonly sender_name?: string
    readonly sender_role?: string
    readonly is_admin?: boolean
    readonly roles?: readonly string[]
  }
  readonly message?: RawLarkMessageBody
  readonly chat_owner_id?: string
  readonly chat_manager_ids?: readonly string[]
}

interface RawLarkCardActionEvent {
  readonly operator?: {
    readonly tenant_key?: string
    readonly open_id?: string
    readonly user_id?: string
    readonly union_id?: string
    readonly name?: string
    readonly roles?: readonly string[]
  }
  readonly token?: string
  readonly action?: {
    readonly tag?: string
    readonly name?: string
    readonly value?: Readonly<Record<string, unknown>>
    readonly form_value?: Readonly<Record<string, unknown>>
    readonly option?: string
  }
  readonly context?: {
    readonly open_message_id?: string
    readonly open_chat_id?: string
    readonly chat_type?: string
    readonly thread_id?: string
  }
}

interface RawLarkRecallEvent {
  readonly message_id?: string
  readonly chat_id?: string
  readonly chat_type?: string
  readonly recall_time?: string
  readonly operator_id?: LarkUserIdBag
}

interface RawLarkMemberChangeEvent {
  readonly chat_id?: string
  readonly operator_id?: LarkUserIdBag
  readonly users?: ReadonlyArray<{
    readonly name?: string
    readonly user_id?: LarkUserIdBag
  }>
}

interface EnterpriseRoleInputs {
  readonly isDirect: boolean
  readonly senderId: string
  readonly senderRole?: string
  readonly isExplicitAdmin?: boolean
  readonly inlineRoles?: readonly string[]
  readonly inlineOwnerId?: string
  readonly inlineManagerIds?: readonly string[]
  readonly cachedChat: EnterpriseChatRoleSnapshot | null
  readonly tenantKey?: string
  readonly chatMode?: string
}

/** Result returned by {@link dispatchLarkInboundPayload}. */
export interface LarkDispatchResult {
  readonly isHandled: boolean
  readonly cardResponse?: LarkCardActionCallbackResponse
}

function resolveUserIdFromBag(bag: LarkUserIdBag | undefined): string {
  return String(bag?.open_id ?? bag?.user_id ?? bag?.union_id ?? '')
}

function parseLarkTimestampMs(raw: string | undefined): number {
  if (raw === undefined || raw.length === 0) return Date.now()
  const parsed = Number(raw)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : Date.now()
}

function isBotSelfId(bot: LarkBot, senderId: string): boolean {
  return senderId.length > 0 && (senderId === bot.botId || senderId === bot.appId)
}

function isBotSenderType(senderType: string | undefined): boolean {
  return senderType === 'app' || senderType === 'bot'
}

function collectNormalizedRoleSet(
  isGroupOwner: boolean,
  isGroupAdmin: boolean,
  inlineRoles: readonly string[] | undefined,
): readonly string[] {
  const roleSet = new Set<string>()
  if (isGroupOwner) roleSet.add(ROLE_OWNER)
  if (isGroupAdmin) roleSet.add(ROLE_ADMIN)
  roleSet.add(ROLE_MEMBER)
  for (const extraRole of inlineRoles ?? []) {
    const trimmed = extraRole.trim()
    if (trimmed.length > 0) roleSet.add(trimmed)
  }
  return Object.freeze([...roleSet])
}

function resolveEnterpriseRoles(params: EnterpriseRoleInputs): LarkEnterpriseMetadata {
  if (params.isDirect) {
    return Object.freeze({
      chatType: 'p2p',
      ...(params.chatMode !== undefined ? { chatMode: params.chatMode } : {}),
      ...(params.tenantKey !== undefined ? { tenantKey: params.tenantKey } : {}),
      isGroupOwner: false,
      isGroupAdmin: false,
      roles: Object.freeze([]),
    })
  }

  const normalizedRole = params.senderRole?.trim().toLowerCase()
  const ownerId = params.inlineOwnerId ?? params.cachedChat?.ownerId
  const managerIds = new Set<string>([
    ...(params.cachedChat?.managerIds ?? []),
    ...(params.inlineManagerIds ?? []),
  ])
  const isGroupOwner =
    normalizedRole === ROLE_OWNER || (ownerId !== undefined && params.senderId === ownerId)
  const isGroupAdmin =
    isGroupOwner ||
    normalizedRole === ROLE_ADMIN ||
    normalizedRole === ROLE_MANAGER ||
    params.isExplicitAdmin === true ||
    managerIds.has(params.senderId)

  const effectiveTenantKey = params.tenantKey ?? params.cachedChat?.tenantKey
  const effectiveChatMode = params.chatMode ?? params.cachedChat?.chatMode
  return Object.freeze({
    chatType: 'group',
    ...(effectiveChatMode !== undefined ? { chatMode: effectiveChatMode } : {}),
    ...(effectiveTenantKey !== undefined ? { tenantKey: effectiveTenantKey } : {}),
    isGroupOwner,
    isGroupAdmin,
    roles: collectNormalizedRoleSet(isGroupOwner, isGroupAdmin, params.inlineRoles),
  })
}

function buildLarkChannelTarget(params: {
  readonly botId: string
  readonly chatId: string
  readonly isDirect: boolean
  readonly threadId?: string
}): ChannelTarget {
  return {
    platform: LARK_PLATFORM,
    botId: params.botId,
    channelId: params.chatId,
    ...(params.isDirect ? {} : { guildId: params.chatId }),
    ...(params.threadId !== undefined && params.threadId.length > 0
      ? { threadId: params.threadId }
      : {}),
    isDirect: params.isDirect,
  }
}

function buildMessageAuthor(
  bot: LarkBot,
  senderId: string,
  senderType: string | undefined,
  senderName: string | undefined,
  isDirect: boolean,
  roles: readonly string[],
): MessageAuthor {
  // Strict invariant: author.isSelf matches only THIS bot, distinct from third-party apps (user.isBot).
  const isSelf = isBotSelfId(bot, senderId)
  const user = {
    id: senderId,
    ...(senderName !== undefined ? { name: senderName } : {}),
    isBot: isSelf || isBotSenderType(senderType),
  }
  return {
    user,
    ...(isDirect ? {} : { member: { user, roles } }),
    isSelf,
  }
}

/** Optional dispatch tuning flags forwarded by webhook/WS transports. */
export interface DispatchLarkInboundOptions {
  /** Maximum foreground wait for cold enterprise chat role lookup before returning and backfilling asynchronously. */
  readonly roleSyncBudgetMs?: number
}

function buildInboundMessageMetadata(
  rawMessage: RawLarkMessageBody,
  threadId: string | undefined,
  enterprise: LarkEnterpriseMetadata,
): Readonly<Record<string, unknown>> {
  return Object.freeze({
    chatType: enterprise.chatType,
    messageType: rawMessage.message_type ?? 'text',
    ...(rawMessage.root_id !== undefined ? { rootId: rawMessage.root_id } : {}),
    ...(rawMessage.parent_id !== undefined ? { parentId: rawMessage.parent_id } : {}),
    ...(threadId !== undefined ? { threadId } : {}),
    ...(rawMessage.thread_id !== undefined ? { larkThreadId: rawMessage.thread_id } : {}),
    enterprise,
  })
}

function buildInboundMessageEventRecord(params: {
  readonly bot: LarkBot
  readonly payload: RawLarkInboundPayload
  readonly rawMessage: RawLarkMessageBody & { readonly message_id: string }
  readonly target: ChannelTarget
  readonly author: MessageAuthor
  readonly enterprise: LarkEnterpriseMetadata
}): InboundMessageEvent {
  const { rawMessage, target } = params
  const elements = parseLarkInboundMessageContent(
    rawMessage.message_type ?? 'text',
    rawMessage.content ?? '',
    rawMessage.mentions ?? [],
  )
  const timestamp = parseLarkTimestampMs(
    rawMessage.create_time ?? params.payload.header?.create_time,
  )
  return {
    eventId: params.payload.header?.event_id ?? randomUUID(),
    type: 'message',
    platform: LARK_PLATFORM,
    botId: params.bot.botId,
    timestamp,
    target,
    author: params.author,
    message: {
      id: rawMessage.message_id,
      elements,
      text: h.toPlainText(elements),
      channel: {
        id: target.channelId,
        type: target.isDirect ? ChannelType.DIRECT : ChannelType.TEXT,
        ...(target.guildId !== undefined ? { guildId: target.guildId } : {}),
        ...(rawMessage.root_id !== undefined ? { parentId: rawMessage.root_id } : {}),
      },
      ...(target.guildId !== undefined ? { guild: { id: target.guildId } } : {}),
      author: params.author,
      ...(rawMessage.parent_id !== undefined ? { quote: { id: rawMessage.parent_id } } : {}),
      createdAt: timestamp,
      metadata: buildInboundMessageMetadata(rawMessage, target.threadId, params.enterprise),
    },
    raw: params.payload,
  }
}

async function emitMessageReceiveEvent(
  ctx: Context,
  bot: LarkBot,
  payload: RawLarkInboundPayload,
  roleSyncBudgetMs?: number,
): Promise<void> {
  const event = (payload.event ?? {}) as RawLarkMessageEvent
  const rawMessage = event.message
  if (rawMessage?.chat_id === undefined || rawMessage.message_id === undefined) return

  const isDirect = rawMessage.chat_type === CHAT_TYPE_P2P
  const target = buildLarkChannelTarget({
    botId: bot.botId,
    chatId: rawMessage.chat_id,
    isDirect,
    // Prefer root_id (`om_*`) so outbound replyMessage(..., reply_in_thread: true) stays inside the topic thread.
    threadId: rawMessage.root_id ?? rawMessage.thread_id,
  })
  const senderId = resolveUserIdFromBag(event.sender?.sender_id)
  const cachedChat = isDirect
    ? null
    : await bot.resolveEnterpriseChatRoles(rawMessage.chat_id, { maxWaitMs: roleSyncBudgetMs })
  const enterprise = resolveEnterpriseRoles({
    isDirect,
    senderId,
    senderRole: event.sender?.sender_role,
    isExplicitAdmin: event.sender?.is_admin,
    inlineRoles: event.sender?.roles,
    inlineOwnerId: event.chat_owner_id,
    inlineManagerIds: event.chat_manager_ids,
    cachedChat,
    tenantKey: event.sender?.tenant_key ?? payload.header?.tenant_key,
    chatMode: rawMessage.chat_mode,
  })
  const author = buildMessageAuthor(
    bot,
    senderId,
    event.sender?.sender_type,
    event.sender?.sender_name,
    isDirect,
    enterprise.roles,
  )
  ctx.emit(
    'protocol/message',
    buildInboundMessageEventRecord({
      bot,
      payload,
      rawMessage: { ...rawMessage, message_id: rawMessage.message_id },
      target,
      author,
      enterprise,
    }),
  )
}

function emitMessageRecalledEvent(
  ctx: Context,
  bot: LarkBot,
  payload: RawLarkInboundPayload,
): void {
  const event = (payload.event ?? {}) as RawLarkRecallEvent
  if (event.chat_id === undefined || event.message_id === undefined) return
  const isDirect = event.chat_type === CHAT_TYPE_P2P
  const operatorId = resolveUserIdFromBag(event.operator_id)
  ctx.emit('protocol/message-deleted', {
    eventId: payload.header?.event_id ?? randomUUID(),
    type: 'message-deleted',
    platform: LARK_PLATFORM,
    botId: bot.botId,
    timestamp: parseLarkTimestampMs(event.recall_time ?? payload.header?.create_time),
    target: buildLarkChannelTarget({ botId: bot.botId, chatId: event.chat_id, isDirect }),
    messageId: event.message_id,
    ...(operatorId.length > 0 ? { operatorId } : {}),
    raw: payload,
  })
}

function emitMemberChangedEvents(
  ctx: Context,
  bot: LarkBot,
  payload: RawLarkInboundPayload,
  action: GuildMemberChangeAction,
): void {
  const event = (payload.event ?? {}) as RawLarkMemberChangeEvent
  if (event.chat_id === undefined || !Array.isArray(event.users)) return
  const timestamp = parseLarkTimestampMs(payload.header?.create_time)
  const operatorId = resolveUserIdFromBag(event.operator_id)

  for (const item of event.users) {
    const userId = resolveUserIdFromBag(item.user_id)
    if (userId.length === 0) continue
    const user = {
      id: userId,
      ...(item.name !== undefined ? { name: item.name } : {}),
      isBot: false,
    }
    ctx.emit('protocol/guild-member-changed', {
      eventId: `${payload.header?.event_id ?? randomUUID()}:${userId}`,
      type: 'guild-member-changed',
      platform: LARK_PLATFORM,
      botId: bot.botId,
      timestamp,
      action,
      guild: { id: event.chat_id },
      member: { user },
      user,
      ...(operatorId.length > 0 ? { operatorId } : {}),
      raw: payload,
    })
  }
}

function isCardActionPayload(payload: RawLarkInboundPayload): boolean {
  if (payload.header?.event_type === EVENT_TYPE_CARD_ACTION) return true
  return payload.action !== undefined && payload.open_message_id !== undefined
}

function extractCardActionEventData(payload: RawLarkInboundPayload) {
  const v2 = (payload.event ?? {}) as RawLarkCardActionEvent
  const action = (v2.action ?? payload.action ?? {}) as NonNullable<
    RawLarkCardActionEvent['action']
  >
  const actionValue = action.value ?? {}
  const formValue = action.form_value
  const rawActionId =
    actionValue[LARK_BUTTON_ACTION_ID_KEY] ??
    actionValue[FALLBACK_ACTION_ID_KEY] ??
    action.name ??
    action.tag ??
    'card_action'
  return {
    eventId: payload.header?.event_id ?? payload.uuid ?? randomUUID(),
    interactionToken: v2.token ?? payload.token,
    chatId: v2.context?.open_chat_id ?? payload.open_chat_id ?? 'unknown_chat',
    isDirect: v2.context?.chat_type === CHAT_TYPE_P2P,
    threadId: v2.context?.thread_id,
    messageId: v2.context?.open_message_id ?? payload.open_message_id,
    operatorId:
      v2.operator?.open_id ?? v2.operator?.user_id ?? payload.open_id ?? payload.user_id ?? '',
    operatorName: v2.operator?.name,
    operatorRoles: v2.operator?.roles ?? [],
    actionId: String(rawActionId),
    kind: formValue !== undefined ? InteractionKind.FORM : InteractionKind.BUTTON,
    values: Object.freeze({
      ...actionValue,
      ...(formValue !== undefined ? { formValue } : {}),
      ...(action.option !== undefined ? { option: action.option } : {}),
    }),
  }
}

function buildInteractionEventRecord(params: {
  readonly botId: string
  readonly payload: RawLarkInboundPayload
  readonly cardAction: ReturnType<typeof extractCardActionEventData>
  readonly target: ChannelTarget
  readonly author: MessageAuthor
}): InteractionEvent {
  const { cardAction } = params
  return {
    eventId: cardAction.eventId,
    type: 'interaction',
    platform: LARK_PLATFORM,
    botId: params.botId,
    timestamp: parseLarkTimestampMs(params.payload.header?.create_time),
    kind: cardAction.kind,
    interactionId: cardAction.eventId,
    ...(cardAction.interactionToken !== undefined
      ? { interactionToken: cardAction.interactionToken }
      : {}),
    target: params.target,
    author: params.author,
    actionId: cardAction.actionId,
    ...(cardAction.messageId !== undefined ? { messageId: cardAction.messageId } : {}),
    values: cardAction.values,
    raw: params.payload,
  }
}

async function emitCardInteractionAndAwaitResponse(
  ctx: Context,
  bot: LarkBot,
  payload: RawLarkInboundPayload,
  cardAckWaitMs: number,
  roleSyncBudgetMs?: number,
): Promise<LarkCardActionCallbackResponse> {
  const cardAction = extractCardActionEventData(payload)
  const target = buildLarkChannelTarget({
    botId: bot.botId,
    chatId: cardAction.chatId,
    isDirect: cardAction.isDirect,
    threadId: cardAction.threadId,
  })
  const cachedChat = cardAction.isDirect
    ? null
    : await bot.resolveEnterpriseChatRoles(cardAction.chatId, { maxWaitMs: roleSyncBudgetMs })
  const enterprise = resolveEnterpriseRoles({
    isDirect: cardAction.isDirect,
    senderId: cardAction.operatorId,
    inlineRoles: cardAction.operatorRoles,
    cachedChat,
    tenantKey: payload.header?.tenant_key ?? payload.tenant_key,
  })
  const author = buildMessageAuthor(
    bot,
    cardAction.operatorId,
    'user',
    cardAction.operatorName,
    cardAction.isDirect,
    enterprise.roles,
  )

  let resolveResponse!: (response: LarkCardActionCallbackResponse) => void
  const responsePromise = new Promise<LarkCardActionCallbackResponse>((resolve) => {
    resolveResponse = resolve
  })
  const closeSyncWindow = bot.registerPendingCardCallback(
    cardAction.eventId,
    target,
    cardAction.messageId,
    resolveResponse,
  )
  ctx.emit(
    'protocol/interaction',
    buildInteractionEventRecord({ botId: bot.botId, payload, cardAction, target, author }),
  )
  return waitForCardCallbackAck(responsePromise, closeSyncWindow, cardAckWaitMs)
}

function waitForCardCallbackAck(
  responsePromise: Promise<LarkCardActionCallbackResponse>,
  closeSyncWindow: () => void,
  waitMs: number,
): Promise<LarkCardActionCallbackResponse> {
  const fallback = buildLarkCardActionResponse({
    toastText: DEFAULT_CARD_TOAST_TEXT,
    toastType: 'info',
  })
  if (waitMs <= 0) {
    closeSyncWindow()
    return Promise.resolve(fallback)
  }
  let timer: ReturnType<typeof setTimeout> | undefined
  const timeoutPromise = new Promise<LarkCardActionCallbackResponse>((resolve) => {
    timer = setTimeout(() => {
      closeSyncWindow()
      resolve(fallback)
    }, waitMs)
    timer.unref?.()
  })
  return Promise.race([responsePromise, timeoutPromise]).finally(() => {
    if (timer !== undefined) clearTimeout(timer)
    closeSyncWindow()
  })
}

/**
 * Extract the deduplication event ID from a decrypted Lark inbound payload, if present.
 *
 * @param payload - Parsed Lark webhook or WebSocket event payload.
 * @returns Unique `event_id` string, or `undefined` when absent.
 */
export function extractLarkEventId(payload: RawLarkInboundPayload): string | undefined {
  const candidate = payload.header?.event_id ?? payload.uuid
  return typeof candidate === 'string' && candidate.length > 0 ? candidate : undefined
}

/**
 * Extract the `verification_token` from either Event Schema 2.0 (`header.token`)
 * or legacy challenge/v1 callback (`token`).
 *
 * @param payload - Parsed Lark payload object.
 * @returns Verification token string, or `undefined` when absent.
 */
export function extractLarkVerificationToken(payload: RawLarkInboundPayload): string | undefined {
  const candidate = payload.header?.token ?? payload.token
  return typeof candidate === 'string' && candidate.length > 0 ? candidate : undefined
}

/**
 * Normalize and dispatch a decrypted Lark inbound event or `card.action.trigger`
 * callback onto the authoritative `protocol/*` Cordis event bus.
 *
 * @param ctx - Owning adapter plugin context.
 * @param bot - Active {@link LarkBot} receiving the event.
 * @param payload - Decrypted Lark event or card action JSON payload.
 * @param cardAckWaitMs - Grace window awaiting synchronous `replyInteraction` card updates.
 * @returns Dispatch summary containing an immediate card response for card callbacks.
 */
export async function dispatchLarkInboundPayload(
  ctx: Context,
  bot: LarkBot,
  payload: RawLarkInboundPayload,
  cardAckWaitMs: number,
  options?: DispatchLarkInboundOptions,
): Promise<LarkDispatchResult> {
  if (isCardActionPayload(payload)) {
    const cardResponse = await emitCardInteractionAndAwaitResponse(
      ctx,
      bot,
      payload,
      cardAckWaitMs,
      options?.roleSyncBudgetMs,
    )
    return { isHandled: true, cardResponse }
  }

  const eventType = payload.header?.event_type
  if (eventType === EVENT_TYPE_MESSAGE_RECEIVE) {
    await emitMessageReceiveEvent(ctx, bot, payload, options?.roleSyncBudgetMs)
    return { isHandled: true }
  }
  if (eventType === EVENT_TYPE_MESSAGE_RECALLED) {
    emitMessageRecalledEvent(ctx, bot, payload)
    return { isHandled: true }
  }
  if (eventType === EVENT_TYPE_MEMBER_ADDED) {
    emitMemberChangedEvents(ctx, bot, payload, GuildMemberChangeAction.ADDED)
    return { isHandled: true }
  }
  if (eventType === EVENT_TYPE_MEMBER_DELETED) {
    emitMemberChangedEvents(ctx, bot, payload, GuildMemberChangeAction.REMOVED)
    return { isHandled: true }
  }
  return { isHandled: false }
}
