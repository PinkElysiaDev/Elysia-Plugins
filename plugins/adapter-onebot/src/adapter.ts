/**
 * Tri-mode OneBot 11 adapters (Forward WS via `WsClientAdapter`, Reverse WS with
 * connection takeover fencing and optional WebUI soft-mount, and HTTP action/webhook
 * mode) plus unified inbound event normalization.
 */

import { createHmac, randomUUID } from 'node:crypto'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import {
  type CancellableOptions,
  type Context,
  type Disposable,
  ElysiaError,
  isTimingSafeStringEqual,
} from '@elysia-ai/kernel'
import {
  Adapter,
  type ChannelTarget,
  ChannelType,
  createProtocolError,
  type Element,
  GuildMemberChangeAction,
  h,
  type InboundMessageEvent,
  LoginStatus,
  type PreparedSocket,
  ProtocolErrorCode,
  ProtocolRequestKind,
  redactUrlCredentials,
  WsClientAdapter,
  type WsReconnectPolicy,
} from '@elysia-ai/protocol'
import WebSocket, { WebSocketServer } from 'ws'
import { type FetchLike, type OneBotActionTransport, OneBotBot } from './bot.ts'
import {
  DEFAULT_LISTEN_HOST,
  DEFAULT_LISTEN_PORT,
  DEFAULT_WS_REVERSE_PATH,
  isLoopbackBindHost,
  ONEBOT_PLATFORM,
  type OneBotConfig,
  OneBotMode,
} from './config.ts'
import { type OneBotMessagePayload, oneBotMessageToElements } from './cq-code.ts'
import {
  createOneBotActionError,
  isOneBotActionSuccess,
  type OneBotActionResponse,
  OneBotEchoBroker,
} from './echo-broker.ts'
import { OneBotGuildRateLimiter } from './rate-limiter.ts'

const LOGGER_SCOPE = `adapter:${ONEBOT_PLATFORM}`
const ANONYMOUS_PERSIST_POLICY = 'skip' as const
const DEFAULT_WEBHOOK_MAX_BYTES = 1024 * 1024
const HTTP_STATUS_NO_CONTENT = 204
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_UPGRADE_REQUIRED = 426
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const WS_NORMAL_CLOSE_CODE = 1000
const WS_INTERNAL_ERROR_CLOSE_CODE = 1011
const WS_UNAUTHORIZED_CLOSE_CODE = 4001
const WS_MISSING_SELF_ID_CLOSE_CODE = 4003
const WS_BOT_CONFLICT_CLOSE_CODE = 4009
const WS_HEARTBEAT_TIMEOUT_CLOSE_CODE = 4000
const WS_ADAPTER_STOPPED_REASON = 'adapter stopped'
const WS_UNAUTHORIZED_REASON = 'unauthorized'
const WS_MISSING_SELF_ID_REASON = 'missing X-Self-ID header'
const WS_BOT_CONFLICT_CLOSE_REASON = 'bot registration conflict'
const WS_HEARTBEAT_TIMEOUT_CLOSE_REASON = 'reverse ws heartbeat timeout'
const WS_INTERNAL_ERROR_CLOSE_REASON = 'reverse ws connection error'
const WS_LOGIN_INFO_FAILED_REASON = 'get_login_info failed'
const DEFAULT_REVERSE_WS_HEARTBEAT_INTERVAL_MS = 15_000
const DEFAULT_REVERSE_WS_HEARTBEAT_TIMEOUT_MS = 10_000
const SECONDS_TO_MS = 1_000
const BEARER_HEADER_PREFIX = 'bearer '
const TOKEN_HEADER_PREFIX = 'token '
const HMAC_SHA1_PREFIX = 'sha1='
const WEBUI_SERVICE_KEY = 'webui'
const ONEBOT_WEBUI_PLUGIN_ID = 'adapter-onebot'
const ONEBOT_WEBUI_PUBLIC_BASE_PATH = '/public/adapter-onebot'
const JSON_CONTENT_TYPE = 'application/json; charset=utf-8'
const RAW_UPGRADE_NOT_FOUND_RESPONSE =
  'HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
const RAW_UPGRADE_BAD_REQUEST_RESPONSE =
  'HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
const RAW_UPGRADE_UNAVAILABLE_RESPONSE =
  'HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n'
const TRAILING_SLASHES_PATTERN = /\/+$/

/**
 * Structural HTTP upgrade request shape matching `PublicAppUpgradeRequestLike`
 * in `@elysia-ai/webui` (satisfied by Node `IncomingMessage` and WebUI sanitized requests).
 */
export interface OneBotWebuiUpgradeRequestLike {
  readonly url?: string
  readonly method?: string
  readonly headers: Readonly<Record<string, string | readonly string[] | undefined>>
}

/**
 * Structural duplex socket shape matching `PublicAppUpgradeSocketLike` in `@elysia-ai/webui`.
 */
export interface OneBotWebuiUpgradeSocketLike {
  write(chunk: string | Uint8Array): boolean
  end(chunk?: string | Uint8Array): unknown
  destroy(error?: Error): unknown
}

/**
 * Upgrade context forwarded to `WebuiService.registerPublicApp` `options.onUpgrade`.
 */
export interface OneBotWebuiUpgradeContext {
  readonly request: OneBotWebuiUpgradeRequestLike
  readonly socket: OneBotWebuiUpgradeSocketLike
  readonly head: Uint8Array
  readonly pathname: string
}

/**
 * Standard Fetch sub-application contract accepted by `WebuiService.registerPublicApp`.
 */
export interface OneBotWebuiFetchApp {
  fetch(request: Request): Promise<Response> | Response
}

/**
 * Options accepted by `WebuiService.registerPublicApp` (`packages/webui/src/service.ts`).
 */
export interface OneBotWebuiPublicAppOptions {
  readonly pluginId: string
  readonly onUpgrade?: (upgradeCtx: OneBotWebuiUpgradeContext) => void | Promise<void>
  readonly frameAncestors?: readonly string[]
}

/**
 * Optional soft-probed WebUI public app registrar contract (`ctx.get('webui', true)`).
 */
export interface WebuiWsHostSeam {
  /** Mount a public sub-app and WebSocket upgrade hook under `/public/<pluginId>`. */
  registerPublicApp?(
    basePath: string,
    subApp: OneBotWebuiFetchApp,
    options?: OneBotWebuiPublicAppOptions,
  ): Disposable
}

/**
 * Optional test/runtime dependencies accepted by OneBot adapter constructors and factories.
 */
export interface OneBotAdapterOptions {
  /** Optional reconnect policy overrides for Forward WS mode. */
  readonly reconnectPolicy?: Partial<WsReconnectPolicy>
  /** Optional injectable `fetch` implementation for HTTP mode and media caching. */
  readonly fetchFn?: FetchLike
  /** Optional custom clock forwarded to {@link OneBotGuildRateLimiter}. */
  readonly now?: () => number
  /** Reverse-WS server ping interval in milliseconds (`<= 0` disables watchdog; defaults to `15000`). */
  readonly reverseHeartbeatIntervalMs?: number
  /** Reverse-WS server pong timeout in milliseconds before closing half-open socket (defaults to `10000`). */
  readonly reverseHeartbeatTimeoutMs?: number
}

interface RawOneBotEvent {
  readonly post_type?: string
  readonly self_id?: number | string
  readonly time?: number
  readonly message_type?: string
  readonly sub_type?: string
  readonly message_id?: number | string
  readonly user_id?: number | string
  readonly group_id?: number | string
  readonly message?: OneBotMessagePayload
  readonly anonymous?: {
    readonly id?: number | string
    readonly name?: string
    readonly flag?: string
  } | null
  readonly sender?: {
    readonly user_id?: number | string
    readonly nickname?: string
    readonly card?: string
    readonly role?: string
  }
  readonly notice_type?: string
  readonly operator_id?: number | string
  readonly request_type?: string
  readonly flag?: string
  readonly comment?: string
}

interface ReverseBotSlot {
  readonly bot: OneBotBot
  readonly disposeBot: Disposable
  connectionId: number
  socket: WebSocket | null
  broker: OneBotEchoBroker
  heartbeatIntervalTimer: ReturnType<typeof setInterval> | null
  heartbeatTimeoutTimer: ReturnType<typeof setTimeout> | null
  isAwaitingPong: boolean
}

class KeyedChannelSerialQueue {
  private readonly tails = new Map<string, Promise<void>>()

  enqueue(key: string, task: () => Promise<void>): Promise<void> {
    const previous = this.tails.get(key) ?? Promise.resolve()
    const current = previous.catch(() => {}).then(task)
    const cleanup = current.finally(() => {
      if (this.tails.get(key) === cleanup) {
        this.tails.delete(key)
      }
    })
    this.tails.set(key, cleanup)
    return current
  }
}

const inboundChannelQueues = new WeakMap<OneBotBot, KeyedChannelSerialQueue>()

function getInboundChannelQueue(bot: OneBotBot): KeyedChannelSerialQueue {
  let queue = inboundChannelQueues.get(bot)
  if (queue === undefined) {
    queue = new KeyedChannelSerialQueue()
    inboundChannelQueues.set(bot, queue)
  }
  return queue
}

function readSingleHeader(
  request: OneBotWebuiUpgradeRequestLike,
  name: string,
): string | undefined {
  const lowerName = name.toLowerCase()
  const raw = request.headers[lowerName]
  if (typeof raw === 'string') return raw
  if (Array.isArray(raw)) return raw[0]
  for (const [headerKey, headerValue] of Object.entries(request.headers)) {
    if (headerKey.toLowerCase() !== lowerName) continue
    if (typeof headerValue === 'string') return headerValue
    if (Array.isArray(headerValue)) return headerValue[0]
  }
  return undefined
}

function extractAuthTokenFromHeader(authHeader: string | undefined): string | undefined {
  const trimmed = authHeader?.trim()
  if (trimmed === undefined || trimmed.length === 0) return undefined
  const lower = trimmed.toLowerCase()
  if (lower.startsWith(BEARER_HEADER_PREFIX)) {
    const token = trimmed.slice(BEARER_HEADER_PREFIX.length).trim()
    return token.length > 0 ? token : undefined
  }
  if (lower.startsWith(TOKEN_HEADER_PREFIX)) {
    const token = trimmed.slice(TOKEN_HEADER_PREFIX.length).trim()
    return token.length > 0 ? token : undefined
  }
  return undefined
}

function extractAuthTokenFromRequest(request: OneBotWebuiUpgradeRequestLike): string | undefined {
  const authHeader = readSingleHeader(request, 'authorization')
  if (authHeader !== undefined) {
    return extractAuthTokenFromHeader(authHeader)
  }
  if (request.url !== undefined) {
    try {
      const parsed = new URL(request.url, 'http://localhost')
      const queryToken = parsed.searchParams.get('access_token')?.trim()
      return queryToken !== undefined && queryToken.length > 0 ? queryToken : undefined
    } catch {
      return undefined
    }
  }
  return undefined
}

function isInsecureLocalOnlyAllowed(config: OneBotConfig): boolean {
  const bindHost = config.listen?.host ?? DEFAULT_LISTEN_HOST
  return config.allowInsecureLocalOnly === true && isLoopbackBindHost(bindHost)
}

/**
 * Verify a OneBot HTTP webhook `X-Signature: sha1=<hex>` header using constant-time comparison.
 *
 * @param rawBody - Raw UTF-8 request body buffer.
 * @param signatureHeader - Received `X-Signature` header value.
 * @param secret - Configured `webhookSecret`.
 * @returns `true` when the HMAC-SHA1 signature matches `secret`.
 */
export function verifyOneBotWebhookSignature(
  rawBody: Buffer,
  signatureHeader: string | undefined,
  secret: string,
): boolean {
  const normalized = signatureHeader?.trim().toLowerCase()
  if (normalized === undefined || !normalized.startsWith(HMAC_SHA1_PREFIX)) {
    return false
  }
  const expected = `${HMAC_SHA1_PREFIX}${createHmac('sha1', secret).update(rawBody).digest('hex')}`
  return isTimingSafeStringEqual(normalized, expected)
}

function isActionResponseFrame(
  frame: Record<string, unknown>,
): frame is Record<string, unknown> & OneBotActionResponse {
  return (
    typeof frame.echo === 'string' &&
    frame.echo.length > 0 &&
    typeof frame.retcode === 'number' &&
    typeof frame.status === 'string'
  )
}

function decodeWsRawData(data: unknown): string | null {
  if (typeof data === 'string') return data
  if (Buffer.isBuffer(data)) return data.toString('utf8')
  if (Array.isArray(data)) {
    return Buffer.concat(data.filter((part): part is Buffer => Buffer.isBuffer(part))).toString(
      'utf8',
    )
  }
  if (data instanceof ArrayBuffer) return Buffer.from(data).toString('utf8')
  if (ArrayBuffer.isView(data)) {
    return Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString('utf8')
  }
  return null
}

function createOfflineError(botId: string, reason: string): ReturnType<typeof createProtocolError> {
  return createProtocolError({
    code: ProtocolErrorCode.BOT_OFFLINE,
    message: `OneBot ${botId} disconnected: ${reason}`,
    httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
    retryable: true,
    details: { platform: ONEBOT_PLATFORM, botId, reason },
  })
}

function createWsTransport(
  socket: WebSocket,
  broker: OneBotEchoBroker,
  botId: string,
): OneBotActionTransport {
  return {
    callAction<TData = unknown>(
      action: string,
      params: Readonly<Record<string, unknown>>,
      options?: CancellableOptions,
    ): Promise<TData> {
      if (socket.readyState !== WebSocket.OPEN) {
        return Promise.reject(createOfflineError(botId, 'socket is not open'))
      }
      return broker.call<TData>((frame) => socket.send(frame), action, params, options)
    },
  }
}

function normalizeRoutePath(rawPath: string): string {
  const leading = rawPath.startsWith('/') ? rawPath : `/${rawPath}`
  return leading.length > 1 ? leading.replace(TRAILING_SLASHES_PATTERN, '') : leading
}

function resolveOneBotWebuiMountPath(routePath: string): string {
  if (
    routePath === ONEBOT_WEBUI_PUBLIC_BASE_PATH ||
    routePath.startsWith(`${ONEBOT_WEBUI_PUBLIC_BASE_PATH}/`)
  ) {
    return routePath
  }
  return ONEBOT_WEBUI_PUBLIC_BASE_PATH
}

function isMatchingOneBotWebuiUpgradePath(
  upgradePathname: string,
  mountBasePath: string,
  routePath: string,
): boolean {
  if (upgradePathname === mountBasePath) return true
  if (mountBasePath === ONEBOT_WEBUI_PUBLIC_BASE_PATH && routePath !== '/') {
    return upgradePathname === `${mountBasePath}${routePath}`
  }
  return false
}

function buildMessageEventTarget(frame: RawOneBotEvent, botId: string): ChannelTarget | null {
  const isGroup = frame.message_type === 'group' && frame.group_id !== undefined
  if (isGroup) {
    const groupId = String(frame.group_id)
    return {
      platform: ONEBOT_PLATFORM,
      botId,
      channelId: groupId,
      guildId: groupId,
      isDirect: false,
    }
  }
  if (frame.message_type === 'private' && frame.user_id !== undefined) {
    return {
      platform: ONEBOT_PLATFORM,
      botId,
      channelId: String(frame.user_id),
      isDirect: true,
    }
  }
  return null
}

function buildInboundAuthor(
  frame: RawOneBotEvent,
  senderId: string,
  selfId: string,
  isDirect: boolean,
): InboundMessageEvent['author'] {
  // Strict string equality invariant: NEVER derive isSelf from user.isBot.
  const isSelf = senderId === selfId
  const user = {
    id: senderId,
    name: frame.anonymous?.name ?? frame.sender?.nickname,
    nick: frame.sender?.card,
    isBot: isSelf,
  }
  return {
    user,
    member: isDirect ? undefined : { user, nick: frame.sender?.card },
    isSelf,
  }
}

function buildAnonymousMetadata(
  frame: RawOneBotEvent,
  isAnonymous: boolean,
): Readonly<Record<string, unknown>> | undefined {
  if (!isAnonymous) return undefined
  return Object.freeze({
    anonymous: true,
    ...(frame.anonymous?.flag !== undefined ? { anonymousFlag: frame.anonymous.flag } : {}),
    persistPolicy: ANONYMOUS_PERSIST_POLICY,
  })
}

function buildInboundMessageEvent(
  botId: string,
  target: ChannelTarget,
  frame: RawOneBotEvent,
  elements: readonly Element[],
): InboundMessageEvent {
  const senderId = String(frame.user_id ?? '')
  const selfId = String(frame.self_id ?? botId)
  const isAnonymous =
    frame.sub_type === 'anonymous' || (frame.anonymous !== null && frame.anonymous !== undefined)
  const timestamp = frame.time !== undefined ? frame.time * SECONDS_TO_MS : Date.now()
  const author = buildInboundAuthor(frame, senderId, selfId, target.isDirect)
  const metadata = buildAnonymousMetadata(frame, isAnonymous)

  return {
    eventId: randomUUID(),
    type: 'message',
    platform: ONEBOT_PLATFORM,
    botId,
    timestamp,
    target,
    author,
    ...(isAnonymous ? { isAnonymous: true } : {}),
    message: {
      id: String(frame.message_id ?? randomUUID()),
      elements,
      text: h.toPlainText(elements),
      channel: {
        id: target.channelId,
        type: target.isDirect ? ChannelType.DIRECT : ChannelType.TEXT,
        guildId: target.guildId,
      },
      guild: target.guildId !== undefined ? { id: target.guildId } : undefined,
      author,
      createdAt: timestamp,
      ...(metadata !== undefined ? { metadata } : {}),
    },
    raw: frame,
  }
}

async function emitInboundMessage(
  ctx: Context,
  bot: OneBotBot,
  config: OneBotConfig,
  frame: RawOneBotEvent,
): Promise<void> {
  const target = buildMessageEventTarget(frame, bot.botId)
  if (target === null) return

  // Serialize inbound dispatch per (bot, channel) so slow eager-small media downloads never reorder messages.
  const channelKey = `${target.isDirect ? 'dm' : 'grp'}:${target.channelId}`
  await getInboundChannelQueue(bot).enqueue(channelKey, async () => {
    const parsedElements = oneBotMessageToElements(frame.message ?? '', {
      cardSecurity: config.cardSecurity,
    })
    const elements = await bot.cacheInboundMediaIfEager(parsedElements)
    ctx.emit('protocol/message', buildInboundMessageEvent(bot.botId, target, frame, elements))
  })
}

function emitNoticeEvent(ctx: Context, bot: OneBotBot, frame: RawOneBotEvent): void {
  const timestamp = frame.time !== undefined ? frame.time * SECONDS_TO_MS : Date.now()
  if (frame.notice_type === 'group_recall' || frame.notice_type === 'friend_recall') {
    const isDirect = frame.notice_type === 'friend_recall'
    const channelId = isDirect ? String(frame.user_id ?? '') : String(frame.group_id ?? '')
    if (channelId.length === 0 || frame.message_id === undefined) return
    ctx.emit('protocol/message-deleted', {
      eventId: randomUUID(),
      type: 'message-deleted',
      platform: ONEBOT_PLATFORM,
      botId: bot.botId,
      timestamp,
      target: {
        platform: ONEBOT_PLATFORM,
        botId: bot.botId,
        channelId,
        ...(isDirect ? {} : { guildId: channelId }),
        isDirect,
      },
      messageId: String(frame.message_id),
      operatorId: frame.operator_id !== undefined ? String(frame.operator_id) : undefined,
      raw: frame,
    })
    return
  }

  if (frame.notice_type === 'group_increase' || frame.notice_type === 'group_decrease') {
    if (frame.group_id === undefined || frame.user_id === undefined) return
    const userId = String(frame.user_id)
    const user = { id: userId, isBot: userId === bot.botId }
    ctx.emit('protocol/guild-member-changed', {
      eventId: randomUUID(),
      type: 'guild-member-changed',
      platform: ONEBOT_PLATFORM,
      botId: bot.botId,
      timestamp,
      action:
        frame.notice_type === 'group_increase'
          ? GuildMemberChangeAction.ADDED
          : GuildMemberChangeAction.REMOVED,
      guild: { id: String(frame.group_id) },
      member: { user },
      user,
      operatorId: frame.operator_id !== undefined ? String(frame.operator_id) : undefined,
      raw: frame,
    })
  }
}

function emitRequestEvent(ctx: Context, bot: OneBotBot, frame: RawOneBotEvent): void {
  if (frame.flag === undefined || frame.user_id === undefined) return
  const timestamp = frame.time !== undefined ? frame.time * SECONDS_TO_MS : Date.now()
  const user = { id: String(frame.user_id), isBot: false }

  if (frame.request_type === 'friend') {
    ctx.emit('protocol/request', {
      eventId: randomUUID(),
      type: 'request',
      platform: ONEBOT_PLATFORM,
      botId: bot.botId,
      timestamp,
      kind: ProtocolRequestKind.FRIEND,
      requestId: frame.flag,
      user,
      comment: frame.comment,
      raw: frame,
    })
    return
  }

  if (frame.request_type === 'group' && frame.group_id !== undefined) {
    const kind =
      frame.sub_type === 'invite'
        ? ProtocolRequestKind.GUILD_INVITE
        : ProtocolRequestKind.GUILD_MEMBER_JOIN
    ctx.emit('protocol/request', {
      eventId: randomUUID(),
      type: 'request',
      platform: ONEBOT_PLATFORM,
      botId: bot.botId,
      timestamp,
      kind,
      requestId: frame.flag,
      user,
      guild: { id: String(frame.group_id) },
      comment: frame.comment,
      raw: frame,
    })
  }
}

/**
 * Normalize a raw OneBot 11 JSON event object and dispatch the corresponding
 * authoritative `protocol/*` event through `ctx.emit`.
 *
 * @param ctx - Owning adapter plugin context.
 * @param bot - Receiving {@link OneBotBot}.
 * @param config - Validated OneBot adapter configuration.
 * @param frame - Parsed OneBot 11 wire event object.
 */
export async function normalizeAndEmitOneBotEvent(
  ctx: Context,
  bot: OneBotBot,
  config: OneBotConfig,
  frame: RawOneBotEvent,
): Promise<void> {
  if (frame.post_type === 'message' || frame.post_type === 'message_sent') {
    await emitInboundMessage(ctx, bot, config, frame)
    return
  }
  if (frame.post_type === 'notice') {
    emitNoticeEvent(ctx, bot, frame)
    return
  }
  if (frame.post_type === 'request') {
    emitRequestEvent(ctx, bot, frame)
  }
}

/**
 * Mode A: Forward WebSocket OneBot 11 adapter inheriting {@link WsClientAdapter}
 * with `Authorization: Bearer` headers, `connectionId` epoch fencing, and echo correlation.
 */
export class OneBotForwardWsAdapter extends WsClientAdapter {
  readonly platform = ONEBOT_PLATFORM

  private readonly config: OneBotConfig
  private readonly rateLimiter: OneBotGuildRateLimiter
  private readonly broker: OneBotEchoBroker
  private readonly fetchFn: FetchLike | undefined
  private activeSocket: WebSocket | null = null
  private bot: OneBotBot | null = null
  private disposeBot: Disposable | null = null

  /**
   * Construct a forward WebSocket OneBot 11 adapter.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated OneBot configuration (`mode: 'ws'`).
   * @param options - Optional reconnect policy, `fetchFn`, and clock overrides.
   */
  constructor(ctx: Context, config: OneBotConfig, options: OneBotAdapterOptions = {}) {
    super(ctx, options.reconnectPolicy)
    this.config = config
    this.fetchFn = options.fetchFn
    this.broker = new OneBotEchoBroker(config.actionTimeoutMs)
    this.rateLimiter = new OneBotGuildRateLimiter({ ...config.rateLimit, now: options.now })
  }

  protected override async prepareSocket(): Promise<PreparedSocket> {
    const endpoint = this.config.endpoint
    if (endpoint === undefined) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: 'OneBot forward ws mode requires config.endpoint',
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    const headers =
      this.config.accessToken !== undefined
        ? { Authorization: `Bearer ${this.config.accessToken}` }
        : undefined
    return { url: endpoint, headers }
  }

  protected override async onOpen(socket: WebSocket, connectionId: number): Promise<void> {
    if (connectionId !== this.currentConnectionId) return
    this.activeSocket = socket
    const provisionalId = this.config.selfId ?? 'pending'
    const transport = createWsTransport(socket, this.broker, provisionalId)

    let resolvedSelfId: string
    try {
      resolvedSelfId = await this.resolveSelfId(transport)
    } catch (error: unknown) {
      if (connectionId !== this.currentConnectionId) return
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn(
          { err: error, connectionId },
          'OneBot forward WS get_login_info failed; closing socket to trigger reconnect',
        )
      // Actively close with a non-fatal code so WsClientAdapter schedules exponential backoff reconnect.
      closeWsSocket(socket, WS_LOGIN_INFO_FAILED_REASON, WS_INTERNAL_ERROR_CLOSE_CODE)
      return
    }
    if (connectionId !== this.currentConnectionId) return

    const activeBot = this.ensureBotRegistered(resolvedSelfId)
    activeBot.setTransport(createWsTransport(socket, this.broker, resolvedSelfId))
    activeBot.setStatus(LoginStatus.ONLINE, 'forward websocket connected')
  }

  protected override async onMessage(data: unknown, connectionId: number): Promise<void> {
    if (connectionId !== this.currentConnectionId) return
    const rawText = decodeWsRawData(data)
    if (rawText === null) return

    let parsed: unknown
    try {
      parsed = JSON.parse(rawText) as unknown
    } catch {
      this.ctx.logger(LOGGER_SCOPE).warn({ connectionId }, 'ignored malformed OneBot WS JSON frame')
      return
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return

    const frameRecord = parsed as Record<string, unknown>
    if (isActionResponseFrame(frameRecord)) {
      this.broker.handleResponse(frameRecord)
      return
    }

    const event = frameRecord as RawOneBotEvent
    if (this.bot === null && event.self_id !== undefined) {
      this.ensureBotRegistered(String(event.self_id))
    }
    if (this.bot !== null) {
      await normalizeAndEmitOneBotEvent(this.ctx, this.bot, this.config, event)
    }
  }

  protected override onClose(code: number, reason: string, connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    this.activeSocket = null
    this.broker.rejectAll(createOfflineError(this.bot?.botId ?? 'unknown', `closed (${code})`))
    if (this.bot !== null) {
      this.bot.setTransport(null)
      this.bot.setStatus(LoginStatus.RECONNECTING, reason || `ws closed (${code})`)
    }
  }

  override async stop(): Promise<void> {
    this.activeSocket = null
    await super.stop()
    this.broker.rejectAll(createOfflineError(this.bot?.botId ?? 'unknown', 'adapter stopping'))
    this.bot?.setTransport(null)
    this.disposeBot?.()
    this.disposeBot = null
    this.bot = null
    this.bots.clear()
    this.rateLimiter.dispose()
  }

  private async resolveSelfId(transport: OneBotActionTransport): Promise<string> {
    if (this.config.selfId !== undefined) return this.config.selfId
    const info = await transport.callAction<{ readonly user_id?: number | string } | null>(
      'get_login_info',
      {},
      { timeoutMs: this.config.actionTimeoutMs },
    )
    if (info?.user_id === undefined || info.user_id === null) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: 'OneBot get_login_info response omitted user_id',
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
      })
    }
    return String(info.user_id)
  }

  private ensureBotRegistered(selfId: string): OneBotBot {
    if (this.bot !== null) return this.bot
    const bot = new OneBotBot(this.ctx, selfId, {
      rateLimiter: this.rateLimiter,
      config: this.config,
      fetchFn: this.fetchFn,
    })
    this.bot = bot
    this.bots.add(bot)
    this.disposeBot = this.ctx.protocol.registerBot(bot)
    if (this.activeSocket !== null && this.activeSocket.readyState === WebSocket.OPEN) {
      bot.setTransport(createWsTransport(this.activeSocket, this.broker, selfId))
      bot.setStatus(LoginStatus.ONLINE, 'forward websocket connected')
    }
    return bot
  }
}

/**
 * Mode B: Reverse WebSocket OneBot 11 server supporting standalone `WebSocketServer`
 * or optional soft-probed mounting onto `ctx.get('webui', true)`, multi-bot `X-Self-ID`
 * multiplexing, constant-time auth, and takeover `connectionId` race protection.
 */
export class OneBotReverseWsAdapter extends Adapter {
  readonly platform = ONEBOT_PLATFORM

  private readonly config: OneBotConfig
  private readonly rateLimiter: OneBotGuildRateLimiter
  private readonly fetchFn: FetchLike | undefined
  private readonly heartbeatIntervalMs: number
  private readonly heartbeatTimeoutMs: number
  private readonly slots = new Map<string, ReverseBotSlot>()
  private wss: WebSocketServer | null = null
  private webuiWss: WebSocketServer | null = null
  private detachWebuiRoute: Disposable | null = null
  private detachAbort: (() => void) | null = null
  private stopPromise: Promise<void> | null = null
  private isStopped = false

  /**
   * Construct a reverse WebSocket OneBot 11 adapter.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated OneBot configuration (`mode: 'ws-reverse'`).
   * @param options - Optional `fetchFn`, heartbeat watchdog, and clock overrides.
   */
  constructor(ctx: Context, config: OneBotConfig, options: OneBotAdapterOptions = {}) {
    super(ctx)
    this.config = config
    this.fetchFn = options.fetchFn
    this.heartbeatIntervalMs =
      options.reverseHeartbeatIntervalMs ?? DEFAULT_REVERSE_WS_HEARTBEAT_INTERVAL_MS
    this.heartbeatTimeoutMs =
      options.reverseHeartbeatTimeoutMs ?? DEFAULT_REVERSE_WS_HEARTBEAT_TIMEOUT_MS
    this.rateLimiter = new OneBotGuildRateLimiter({ ...config.rateLimit, now: options.now })
  }

  /** Actual TCP port bound by the standalone reverse WS server, or `null` when not listening. */
  get listeningPort(): number | null {
    const address = this.wss?.address()
    if (address === null || address === undefined || typeof address === 'string') return null
    return (address as AddressInfo).port
  }

  override async start(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return
    this.isStopped = false
    this.stopPromise = null
    const onAbort = (): void => {
      void this.stop()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    this.detachAbort = () => signal.removeEventListener('abort', onAbort)

    const listen = this.config.listen ?? {
      host: DEFAULT_LISTEN_HOST,
      port: DEFAULT_LISTEN_PORT,
      path: DEFAULT_WS_REVERSE_PATH,
      mountOnWebui: false,
    }

    const routePath = normalizeRoutePath(listen.path)
    if (listen.mountOnWebui && this.tryMountOnWebui(routePath)) {
      return
    }
    try {
      await this.startStandaloneServer(listen.host, listen.port, routePath)
    } catch (error: unknown) {
      await this.stop()
      throw error
    }
    if (this.isStopped || signal.aborted) {
      await this.stop()
    }
  }

  override stop(): Promise<void> {
    if (this.stopPromise !== null) return this.stopPromise
    this.isStopped = true
    this.stopPromise = this.performStop()
    return this.stopPromise
  }

  private async performStop(): Promise<void> {
    this.detachAbort?.()
    this.detachAbort = null
    this.detachWebuiRoute?.()
    this.detachWebuiRoute = null

    for (const slot of this.slots.values()) {
      slot.connectionId += 1
      this.clearSlotHeartbeat(slot)
      slot.broker.rejectAll(createOfflineError(slot.bot.botId, 'reverse ws adapter stopping'))
      slot.bot.setTransport(null)
      closeWsSocket(slot.socket, 'adapter stopping')
      slot.disposeBot()
    }
    this.slots.clear()
    this.bots.clear()
    this.rateLimiter.dispose()

    const activeWebuiServer = this.webuiWss
    this.webuiWss = null
    activeWebuiServer?.close()

    const activeServer = this.wss
    this.wss = null
    if (activeServer !== null) {
      await new Promise<void>((resolve) => {
        activeServer.close(() => resolve())
      })
    }
  }

  private tryMountOnWebui(routePath: string): boolean {
    const webui = this.ctx.get(WEBUI_SERVICE_KEY as never, true) as WebuiWsHostSeam | undefined
    if (webui === undefined || typeof webui.registerPublicApp !== 'function') {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn(
          { path: routePath },
          'webui service unavailable for reverse WS mount; falling back to standalone server',
        )
      return false
    }
    const mountBasePath = resolveOneBotWebuiMountPath(routePath)
    const upgradeServer = new WebSocketServer({ noServer: true })
    this.webuiWss = upgradeServer
    try {
      this.detachWebuiRoute = webui.registerPublicApp(
        mountBasePath,
        {
          fetch: () =>
            new Response(JSON.stringify({ ok: false, error: 'WebSocket upgrade required' }), {
              status: HTTP_STATUS_UPGRADE_REQUIRED,
              headers: { 'Content-Type': JSON_CONTENT_TYPE },
            }),
        },
        {
          pluginId: ONEBOT_WEBUI_PLUGIN_ID,
          onUpgrade: (upgradeCtx) => {
            this.handleWebuiUpgrade(upgradeCtx, mountBasePath, routePath)
          },
        },
      )
      return true
    } catch (error: unknown) {
      this.webuiWss = null
      upgradeServer.close()
      throw error
    }
  }

  private handleWebuiUpgrade(
    upgradeCtx: OneBotWebuiUpgradeContext,
    mountBasePath: string,
    routePath: string,
  ): void {
    if (this.isStopped || this.webuiWss === null) {
      upgradeCtx.socket.write(RAW_UPGRADE_UNAVAILABLE_RESPONSE)
      upgradeCtx.socket.destroy()
      return
    }
    const normalizedPathname = normalizeRoutePath(upgradeCtx.pathname)
    if (!isMatchingOneBotWebuiUpgradePath(normalizedPathname, mountBasePath, routePath)) {
      upgradeCtx.socket.write(RAW_UPGRADE_NOT_FOUND_RESPONSE)
      upgradeCtx.socket.destroy()
      return
    }
    const headBuffer = Buffer.isBuffer(upgradeCtx.head)
      ? upgradeCtx.head
      : Buffer.from(upgradeCtx.head.buffer, upgradeCtx.head.byteOffset, upgradeCtx.head.byteLength)
    try {
      this.webuiWss.handleUpgrade(
        upgradeCtx.request as unknown as IncomingMessage,
        upgradeCtx.socket as never,
        headBuffer,
        (socket) => {
          this.handleIncomingSocket(socket, upgradeCtx.request)
        },
      )
    } catch (error: unknown) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn(
          { err: error, pathname: upgradeCtx.pathname },
          'failed OneBot reverse WS WebUI upgrade',
        )
      upgradeCtx.socket.write(RAW_UPGRADE_BAD_REQUEST_RESPONSE)
      upgradeCtx.socket.destroy()
    }
  }

  private async startStandaloneServer(
    host: string,
    port: number,
    routePath: string,
  ): Promise<void> {
    const server = new WebSocketServer({ host, port, path: routePath })
    this.wss = server

    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => {
        server.off('listening', onListening)
        reject(error)
      }
      const onListening = (): void => {
        server.off('error', onError)
        resolve()
      }
      server.once('error', onError)
      server.once('listening', onListening)
    })

    server.on('error', (error: Error) => {
      this.ctx.logger(LOGGER_SCOPE).error({ err: error }, 'reverse ws server error')
    })

    server.on('connection', (socket, request) => {
      this.handleIncomingSocket(socket, request)
    })
  }

  private handleIncomingSocket(socket: WebSocket, request: OneBotWebuiUpgradeRequestLike): void {
    let resolvedSelfId: string | undefined
    try {
      if (this.isStopped) {
        closeWsSocket(socket, WS_ADAPTER_STOPPED_REASON, WS_NORMAL_CLOSE_CODE)
        return
      }
      if (!this.isAuthorizedUpgrade(request)) {
        closeWsSocket(socket, WS_UNAUTHORIZED_REASON, WS_UNAUTHORIZED_CLOSE_CODE)
        return
      }
      const selfId = (readSingleHeader(request, 'x-self-id') ?? this.config.selfId)?.trim()
      if (selfId === undefined || selfId.length === 0) {
        closeWsSocket(socket, WS_MISSING_SELF_ID_REASON, WS_MISSING_SELF_ID_CLOSE_CODE)
        return
      }
      resolvedSelfId = selfId
      this.attachSocketToSlot(selfId, socket)
    } catch (error: unknown) {
      this.handleIncomingSocketError(socket, resolvedSelfId, error)
    }
  }

  private handleIncomingSocketError(
    socket: WebSocket,
    selfId: string | undefined,
    error: unknown,
  ): void {
    const isBotConflict = ElysiaError.is(error) && error.code === ProtocolErrorCode.BOT_CONFLICT
    const closeCode = isBotConflict ? WS_BOT_CONFLICT_CLOSE_CODE : WS_INTERNAL_ERROR_CLOSE_CODE
    const closeReason = isBotConflict
      ? WS_BOT_CONFLICT_CLOSE_REASON
      : WS_INTERNAL_ERROR_CLOSE_REASON
    this.ctx
      .logger(LOGGER_SCOPE)
      .error(
        { err: error, botId: selfId, closeCode, isBotConflict },
        isBotConflict
          ? 'rejected duplicate OneBot reverse WS connection due to bot registration conflict'
          : 'failed to attach incoming OneBot reverse WS connection',
      )
    closeWsSocket(socket, closeReason, closeCode)
  }

  private isAuthorizedUpgrade(request: OneBotWebuiUpgradeRequestLike): boolean {
    const expectedToken = this.config.accessToken?.trim()
    if (expectedToken === undefined || expectedToken.length === 0) {
      return isInsecureLocalOnlyAllowed(this.config)
    }
    const candidate = extractAuthTokenFromRequest(request)
    if (candidate === undefined) return false
    return isTimingSafeStringEqual(candidate, expectedToken)
  }

  private attachSocketToSlot(selfId: string, socket: WebSocket): void {
    const broker = new OneBotEchoBroker(this.config.actionTimeoutMs)
    const slot = this.getOrCreateBotSlot(selfId, broker)
    const previousSocket = slot.socket
    const previousBroker = slot.broker

    // Increment connectionId atomically before closing the prior socket so its delayed close is ignored.
    const connId = ++slot.connectionId
    this.clearSlotHeartbeat(slot)
    slot.socket = socket
    slot.broker = broker
    slot.bot.setTransport(createWsTransport(socket, broker, selfId))
    this.bindSlotSocketListeners(slot, socket, broker, connId)
    this.startSlotHeartbeat(slot, socket, connId)
    slot.bot.setStatus(LoginStatus.ONLINE, 'reverse websocket connected')

    if (previousSocket !== null && previousSocket !== socket) {
      previousBroker.rejectAll(createOfflineError(selfId, 'superseded by newer connection'))
      if (previousSocket.readyState <= WebSocket.OPEN) {
        previousSocket.close(WS_NORMAL_CLOSE_CODE, 'superseded connection')
      }
    }
  }

  private getOrCreateBotSlot(selfId: string, initialBroker: OneBotEchoBroker): ReverseBotSlot {
    const existing = this.slots.get(selfId)
    if (existing !== undefined) return existing

    const bot = new OneBotBot(this.ctx, selfId, {
      rateLimiter: this.rateLimiter,
      config: this.config,
      fetchFn: this.fetchFn,
    })
    const disposeBot = this.ctx.protocol.registerBot(bot)
    this.bots.add(bot)
    const created: ReverseBotSlot = {
      bot,
      disposeBot,
      connectionId: 0,
      socket: null,
      broker: initialBroker,
      heartbeatIntervalTimer: null,
      heartbeatTimeoutTimer: null,
      isAwaitingPong: false,
    }
    this.slots.set(selfId, created)
    return created
  }

  private bindSlotSocketListeners(
    slot: ReverseBotSlot,
    socket: WebSocket,
    broker: OneBotEchoBroker,
    connId: number,
  ): void {
    socket.addEventListener('message', (event) => {
      if (connId !== slot.connectionId || this.isStopped) return
      this.markSlotHeartbeatAlive(slot)
      void this.handleSlotMessage(slot, broker, event.data).catch((error: unknown) => {
        this.ctx
          .logger(LOGGER_SCOPE)
          .error({ err: error, botId: slot.bot.botId }, 'reverse ws message handler failed')
      })
    })

    socket.on('pong', () => {
      if (connId !== slot.connectionId || this.isStopped) return
      this.markSlotHeartbeatAlive(slot)
    })

    socket.addEventListener('close', (event) => {
      // Takeover fence: stale socket close MUST NOT drop the newly active connection offline.
      if (connId !== slot.connectionId) return
      this.clearSlotHeartbeat(slot)
      slot.socket = null
      slot.bot.setTransport(null)
      broker.rejectAll(createOfflineError(slot.bot.botId, `closed (${event.code})`))
      if (!this.isStopped) {
        slot.bot.setStatus(LoginStatus.OFFLINE, event.reason || `ws closed (${event.code})`)
      }
    })

    socket.addEventListener('error', () => {
      if (connId !== slot.connectionId || this.isStopped) return
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn({ botId: slot.bot.botId, connectionId: connId }, 'reverse ws transport error')
    })
  }

  private startSlotHeartbeat(slot: ReverseBotSlot, socket: WebSocket, connId: number): void {
    if (this.heartbeatIntervalMs <= 0 || this.heartbeatTimeoutMs <= 0) return
    slot.heartbeatIntervalTimer = setInterval(() => {
      if (connId !== slot.connectionId || this.isStopped || socket.readyState !== WebSocket.OPEN) {
        this.clearSlotHeartbeat(slot)
        return
      }
      if (slot.isAwaitingPong) return
      slot.isAwaitingPong = true
      try {
        socket.ping()
      } catch {
        this.handleSlotHeartbeatTimeout(slot, socket, connId)
        return
      }
      slot.heartbeatTimeoutTimer = setTimeout(() => {
        this.handleSlotHeartbeatTimeout(slot, socket, connId)
      }, this.heartbeatTimeoutMs)
      slot.heartbeatTimeoutTimer.unref?.()
    }, this.heartbeatIntervalMs)
    slot.heartbeatIntervalTimer.unref?.()
  }

  private markSlotHeartbeatAlive(slot: ReverseBotSlot): void {
    slot.isAwaitingPong = false
    if (slot.heartbeatTimeoutTimer !== null) {
      clearTimeout(slot.heartbeatTimeoutTimer)
      slot.heartbeatTimeoutTimer = null
    }
  }

  private handleSlotHeartbeatTimeout(
    slot: ReverseBotSlot,
    socket: WebSocket,
    connId: number,
  ): void {
    if (connId !== slot.connectionId || this.isStopped) return
    this.clearSlotHeartbeat(slot)
    this.ctx
      .logger(LOGGER_SCOPE)
      .warn(
        { botId: slot.bot.botId, connectionId: connId, timeoutMs: this.heartbeatTimeoutMs },
        'reverse ws client heartbeat pong timed out; closing half-open connection',
      )
    if (socket.readyState === WebSocket.OPEN) {
      socket.close(WS_HEARTBEAT_TIMEOUT_CLOSE_CODE, WS_HEARTBEAT_TIMEOUT_CLOSE_REASON)
    } else {
      socket.terminate()
    }
  }

  private clearSlotHeartbeat(slot: ReverseBotSlot): void {
    slot.isAwaitingPong = false
    if (slot.heartbeatIntervalTimer !== null) {
      clearInterval(slot.heartbeatIntervalTimer)
      slot.heartbeatIntervalTimer = null
    }
    if (slot.heartbeatTimeoutTimer !== null) {
      clearTimeout(slot.heartbeatTimeoutTimer)
      slot.heartbeatTimeoutTimer = null
    }
  }

  private async handleSlotMessage(
    slot: ReverseBotSlot,
    broker: OneBotEchoBroker,
    data: unknown,
  ): Promise<void> {
    const rawText = decodeWsRawData(data)
    if (rawText === null) return

    let parsed: unknown
    try {
      parsed = JSON.parse(rawText) as unknown
    } catch {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn({ botId: slot.bot.botId }, 'ignored malformed reverse WS JSON frame')
      return
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return

    const record = parsed as Record<string, unknown>
    if (isActionResponseFrame(record)) {
      broker.handleResponse(record)
      return
    }
    await normalizeAndEmitOneBotEvent(this.ctx, slot.bot, this.config, record as RawOneBotEvent)
  }
}

function closeWsSocket(
  socket: WebSocket | null,
  reason: string,
  code = WS_NORMAL_CLOSE_CODE,
): void {
  if (socket === null) return
  if (socket.readyState === WebSocket.OPEN) {
    socket.close(code, reason)
    return
  }
  if (socket.readyState === WebSocket.CONNECTING) {
    socket.terminate()
  }
}

function readHttpRequestBody(request: IncomingMessage, maxBytes: number): Promise<Buffer> {
  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = []
    let totalBytes = 0
    let isDone = false

    const fail = (error: Error): void => {
      if (isDone) return
      isDone = true
      reject(error)
    }

    request.on('data', (chunk: Buffer) => {
      if (isDone) return
      totalBytes += chunk.byteLength
      if (totalBytes > maxBytes) {
        request.destroy()
        fail(
          createProtocolError({
            code: ProtocolErrorCode.MEDIA_TOO_LARGE,
            message: `Webhook body exceeds ${maxBytes} bytes`,
            httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
          }),
        )
        return
      }
      chunks.push(chunk)
    })
    request.on('end', () => {
      if (isDone) return
      isDone = true
      resolve(Buffer.concat(chunks, totalBytes))
    })
    request.on('error', (error) => fail(error))
  })
}

/**
 * Mode C: HTTP fallback OneBot 11 adapter performing `POST /{action}` outbound API calls
 * and optional HMAC-SHA1 verified HTTP webhook ingestion.
 */
export class OneBotHttpAdapter extends Adapter {
  readonly platform = ONEBOT_PLATFORM

  private readonly config: OneBotConfig
  private readonly rateLimiter: OneBotGuildRateLimiter
  private readonly fetchFn: FetchLike
  private bot: OneBotBot | null = null
  private disposeBot: Disposable | null = null
  private server: Server | null = null
  private detachAbort: (() => void) | null = null
  private stopPromise: Promise<void> | null = null
  private isStopped = false

  /**
   * Construct an HTTP mode OneBot 11 adapter.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated OneBot configuration (`mode: 'http'`).
   * @param options - Optional `fetchFn` and clock overrides.
   */
  constructor(ctx: Context, config: OneBotConfig, options: OneBotAdapterOptions = {}) {
    super(ctx)
    this.config = config
    this.fetchFn = options.fetchFn ?? ((input, init) => fetch(input, init))
    this.rateLimiter = new OneBotGuildRateLimiter({ ...config.rateLimit, now: options.now })
  }

  /** Actual TCP port bound by the HTTP webhook server, or `null` when not listening. */
  get listeningPort(): number | null {
    const address = this.server?.address()
    if (address === null || address === undefined || typeof address === 'string') return null
    return (address as AddressInfo).port
  }

  override async start(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return
    this.isStopped = false
    this.stopPromise = null
    const onAbort = (): void => {
      void this.stop()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    this.detachAbort = () => signal.removeEventListener('abort', onAbort)

    const transport = this.createHttpTransport()
    const selfId = await this.resolveSelfId(transport, signal)
    if (this.isStopped || signal.aborted) {
      await this.stop()
      return
    }

    const bot = new OneBotBot(this.ctx, selfId, {
      rateLimiter: this.rateLimiter,
      config: this.config,
      transport,
      fetchFn: this.fetchFn,
    })
    this.bot = bot
    this.bots.add(bot)
    this.disposeBot = this.ctx.protocol.registerBot(bot)
    bot.setStatus(LoginStatus.ONLINE, 'http adapter started')

    if (this.config.listen !== undefined) {
      try {
        await this.startWebhookServer(
          this.config.listen.host,
          this.config.listen.port,
          normalizeRoutePath(this.config.listen.path),
        )
      } catch (error: unknown) {
        await this.stop()
        throw error
      }
      if (this.isStopped || signal.aborted) {
        await this.stop()
      }
    }
  }

  override stop(): Promise<void> {
    if (this.stopPromise !== null) return this.stopPromise
    this.isStopped = true
    this.stopPromise = this.performStop()
    return this.stopPromise
  }

  private async performStop(): Promise<void> {
    this.detachAbort?.()
    this.detachAbort = null

    this.bot?.setTransport(null)
    this.disposeBot?.()
    this.disposeBot = null
    this.bot = null
    this.bots.clear()
    this.rateLimiter.dispose()

    const activeServer = this.server
    this.server = null
    if (activeServer !== null) {
      await new Promise<void>((resolve) => {
        activeServer.close(() => resolve())
      })
    }
  }

  /**
   * Verify inbound credentials (`X-Signature` HMAC-SHA1 or `Authorization: Bearer`)
   * and process a raw OneBot 11 HTTP webhook payload directly.
   *
   * @param rawBody - Raw UTF-8 JSON body buffer.
   * @param signatureHeader - Optional `X-Signature` header (`sha1=<hex>`).
   * @param authorizationHeader - Optional `Authorization` header (`Bearer <accessToken>`).
   * @returns HTTP status code (`204` on success, `401` on unauthorized/unconfigured, `400` on invalid JSON).
   */
  async handleWebhookPayload(
    rawBody: Buffer,
    signatureHeader?: string,
    authorizationHeader?: string,
  ): Promise<number> {
    if (!this.isAuthorizedWebhookRequest(rawBody, signatureHeader, authorizationHeader)) {
      return HTTP_STATUS_UNAUTHORIZED
    }

    let parsed: unknown
    try {
      parsed = JSON.parse(rawBody.toString('utf8')) as unknown
    } catch {
      return HTTP_STATUS_BAD_REQUEST
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
      return HTTP_STATUS_BAD_REQUEST
    }

    if (this.bot !== null) {
      await normalizeAndEmitOneBotEvent(this.ctx, this.bot, this.config, parsed as RawOneBotEvent)
    }
    return HTTP_STATUS_NO_CONTENT
  }

  private isAuthorizedWebhookRequest(
    rawBody: Buffer,
    signatureHeader: string | undefined,
    authorizationHeader: string | undefined,
  ): boolean {
    const webhookSecret = this.config.webhookSecret?.trim()
    if (webhookSecret !== undefined && webhookSecret.length > 0) {
      return verifyOneBotWebhookSignature(rawBody, signatureHeader, webhookSecret)
    }
    const accessToken = this.config.accessToken?.trim()
    if (accessToken !== undefined && accessToken.length > 0) {
      const candidateToken = extractAuthTokenFromHeader(authorizationHeader)
      return candidateToken !== undefined && isTimingSafeStringEqual(candidateToken, accessToken)
    }
    return isInsecureLocalOnlyAllowed(this.config)
  }

  private createHttpTransport(): OneBotActionTransport {
    const baseEndpoint = (this.config.endpoint ?? '').replace(TRAILING_SLASHES_PATTERN, '')
    const safeEndpoint = redactUrlCredentials(baseEndpoint)
    return {
      callAction: async <TData = unknown>(
        action: string,
        params: Readonly<Record<string, unknown>>,
        options?: CancellableOptions,
      ): Promise<TData> => {
        const timeoutMs = options?.timeoutMs ?? this.config.actionTimeoutMs
        if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
          throw createProtocolError({
            code: ProtocolErrorCode.UPSTREAM_FAILED,
            message: `OneBot HTTP action timeoutMs must be a positive finite number (received ${String(timeoutMs)})`,
            httpStatus: HTTP_STATUS_BAD_REQUEST,
            retryable: false,
          })
        }
        const timeoutSignal = AbortSignal.timeout(Math.round(timeoutMs))
        const signal =
          options?.signal !== undefined
            ? AbortSignal.any([options.signal, timeoutSignal])
            : timeoutSignal
        const headers: Record<string, string> = { 'content-type': 'application/json' }
        if (this.config.accessToken !== undefined) {
          headers.authorization = `Bearer ${this.config.accessToken}`
        }

        const response = await this.sendHttpActionRequest(
          `${baseEndpoint}/${action}`,
          safeEndpoint,
          action,
          params,
          headers,
          signal,
        )
        return this.parseHttpActionResponse<TData>(action, response)
      },
    }
  }

  private async sendHttpActionRequest(
    url: string,
    safeEndpoint: string,
    action: string,
    params: Readonly<Record<string, unknown>>,
    headers: Record<string, string>,
    signal: AbortSignal,
  ): Promise<Response> {
    try {
      return await this.fetchFn(url, {
        method: 'POST',
        headers,
        body: JSON.stringify(params),
        signal,
      })
    } catch (error: unknown) {
      if (signal.aborted) throw error
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `OneBot HTTP action "${action}" failed against ${safeEndpoint}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
        cause: error,
      })
    }
  }

  private async parseHttpActionResponse<TData>(action: string, response: Response): Promise<TData> {
    if (response.status === HTTP_STATUS_TOO_MANY_REQUESTS) {
      const retryAfterSeconds = Number(response.headers.get('retry-after'))
      const retryAfterMs =
        Number.isFinite(retryAfterSeconds) && retryAfterSeconds > 0
          ? Math.round(retryAfterSeconds * SECONDS_TO_MS)
          : undefined
      throw createProtocolError({
        code: ProtocolErrorCode.RATE_LIMITED,
        message: `OneBot HTTP action "${action}" rate limited (HTTP 429)`,
        httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
        retryable: true,
        details: {
          action,
          status: response.status,
          ...(retryAfterMs !== undefined ? { retryAfterMs } : {}),
        },
      })
    }
    if (!response.ok) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `OneBot HTTP action "${action}" returned HTTP ${response.status}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
        details: { action, status: response.status },
      })
    }
    let payload: OneBotActionResponse<TData>
    try {
      payload = (await response.json()) as OneBotActionResponse<TData>
    } catch (error: unknown) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `OneBot HTTP action "${action}" returned invalid JSON`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: false,
        cause: error,
      })
    }
    if (!isOneBotActionSuccess(payload)) {
      throw createOneBotActionError(action, payload)
    }
    return payload.data
  }

  private async resolveSelfId(
    transport: OneBotActionTransport,
    signal: AbortSignal,
  ): Promise<string> {
    if (this.config.selfId !== undefined) return this.config.selfId
    const info = await transport.callAction<{ readonly user_id?: number | string } | null>(
      'get_login_info',
      {},
      { signal, timeoutMs: this.config.actionTimeoutMs },
    )
    if (info?.user_id === undefined || info.user_id === null) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: 'OneBot HTTP get_login_info response omitted user_id',
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
      })
    }
    return String(info.user_id)
  }

  private async startWebhookServer(host: string, port: number, routePath: string): Promise<void> {
    const httpServer = createServer((request, response) => {
      void this.handleHttpRequest(request, response, routePath)
    })
    this.server = httpServer

    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => {
        httpServer.off('listening', onListening)
        reject(error)
      }
      const onListening = (): void => {
        httpServer.off('error', onError)
        resolve()
      }
      httpServer.once('error', onError)
      httpServer.once('listening', onListening)
      httpServer.listen(port, host)
    })
  }

  private async handleHttpRequest(
    request: IncomingMessage,
    response: ServerResponse,
    routePath: string,
  ): Promise<void> {
    let requestPath: string
    try {
      requestPath = new URL(request.url ?? '/', 'http://localhost').pathname
    } catch {
      response.statusCode = HTTP_STATUS_BAD_REQUEST
      response.end()
      return
    }
    if (requestPath !== routePath) {
      response.statusCode = HTTP_STATUS_NOT_FOUND
      response.end()
      return
    }
    if (request.method !== 'POST') {
      response.statusCode = HTTP_STATUS_METHOD_NOT_ALLOWED
      response.end()
      return
    }
    try {
      const body = await readHttpRequestBody(request, DEFAULT_WEBHOOK_MAX_BYTES)
      response.statusCode = await this.handleWebhookPayload(
        body,
        readSingleHeader(request, 'x-signature'),
        readSingleHeader(request, 'authorization'),
      )
      response.end()
    } catch (error: unknown) {
      response.statusCode =
        typeof error === 'object' && error !== null && 'httpStatus' in error
          ? Number((error as { httpStatus: unknown }).httpStatus)
          : HTTP_STATUS_BAD_REQUEST
      response.end()
    }
  }
}

/** Union of all three concrete OneBot 11 transport adapters. */
export type OneBotAdapter = OneBotForwardWsAdapter | OneBotReverseWsAdapter | OneBotHttpAdapter

/**
 * Instantiate the appropriate OneBot 11 transport adapter (`ws`, `ws-reverse`, or `http`)
 * based on validated {@link OneBotConfig.mode}.
 *
 * @param ctx - Owning plugin context with `protocol` injected.
 * @param config - Validated {@link OneBotConfig}.
 * @param options - Optional reconnect policy, `fetchFn`, and clock overrides.
 * @returns Concrete {@link OneBotAdapter}.
 */
export function createOneBotAdapter(
  ctx: Context,
  config: OneBotConfig,
  options: OneBotAdapterOptions = {},
): OneBotAdapter {
  switch (config.mode) {
    case OneBotMode.WS:
      return new OneBotForwardWsAdapter(ctx, config, options)
    case OneBotMode.WS_REVERSE:
      return new OneBotReverseWsAdapter(ctx, config, options)
    case OneBotMode.HTTP:
      return new OneBotHttpAdapter(ctx, config, options)
  }
}
