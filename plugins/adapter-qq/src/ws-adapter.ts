/**
 * QQ Open Platform WebSocket Gateway adapter inheriting {@link WsClientAdapter}
 * with Op 10 Hello, Op 2 Identify, Op 6 Resume, Op 1/11 custom JSON heartbeat +
 * zombie unacked socket termination, Op 7 Reconnect, Op 9 Invalid Session, and
 * close-code resume vs re-identify classification.
 */

import type { Context, Disposable } from '@elysia-ai/kernel'
import {
  LoginStatus,
  type PreparedSocket,
  WsClientAdapter,
  type WsReconnectPolicy,
} from '@elysia-ai/protocol'
import WebSocket from 'ws'
import { QQApiClient, QQTokenManager } from './api-client.ts'
import { QQBot } from './bot.ts'
import {
  collectQQSecretsForScrubbing,
  createQQSecretLookup,
  QQ_PLATFORM,
  type QQConfig,
  type QQSecretLookupFn,
  sanitizeQQError,
} from './config.ts'
import { parseJsonObject } from './crypto.ts'
import { dispatchQQEvent } from './inbound.ts'
import { BoundedEventDeduplicator } from './state-caches.ts'
import {
  type QQFetchLike,
  type QQGatewayPayload,
  type QQHelloData,
  QQOpcode,
  type QQReadyData,
} from './types.ts'

const LOGGER_SCOPE = `adapter:${QQ_PLATFORM}:ws`
const WS_ZOMBIE_CLOSE_CODE = 4000
const WS_ZOMBIE_CLOSE_REASON = 'qq heartbeat ack timeout'
const WS_RECONNECT_CLOSE_CODE = 4000
const WS_RECONNECT_CLOSE_REASON = 'qq gateway requested reconnect'
const QQ_FATAL_CLOSE_CODES: readonly number[] = [4004, 4914, 4915]
const SESSION_PRESERVING_MAX_CODE = 4000
const SESSION_PRESERVING_EXTRA_CODES: ReadonlySet<number> = new Set([4008, 4009])
const DEFAULT_HEARTBEAT_INTERVAL_MS = 30_000
const DISABLED_PROTOCOL_HEARTBEAT_MS = 0
const INITIAL_SEQUENCE_NUMBER = 0
const QQ_AUTH_SCHEME = 'QQBot'
const QQ_IDENTIFY_CLIENT_NAME = 'elysia-ai-adapter-qq'
const GATEWAY_EVENT_READY = 'READY'
const GATEWAY_EVENT_RESUMED = 'RESUMED'

/** Optional runtime/test dependency overrides for {@link QQWsAdapter}. */
export interface QQWsAdapterOptions {
  /** Optional reconnect policy overrides forwarded to {@link WsClientAdapter}. */
  readonly reconnectPolicy?: Partial<WsReconnectPolicy>
  /** Optional injectable `fetch` implementation for deterministic tests. */
  readonly fetchImpl?: QQFetchLike
  /** Optional injectable WebSocket factory overriding `ws` client construction. */
  readonly createSocketImpl?: (prepared: PreparedSocket) => WebSocket
  /** Optional secret lookup overriding `ctx.config.getSecret()`. */
  readonly secretLookup?: QQSecretLookupFn
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

function decodeWsFrameData(rawFrame: unknown): string | null {
  if (typeof rawFrame === 'string') return rawFrame
  if (Buffer.isBuffer(rawFrame)) return rawFrame.toString('utf8')
  if (Array.isArray(rawFrame)) {
    return Buffer.concat(rawFrame.filter((part): part is Buffer => Buffer.isBuffer(part))).toString(
      'utf8',
    )
  }
  if (rawFrame instanceof ArrayBuffer) return Buffer.from(rawFrame).toString('utf8')
  if (ArrayBuffer.isView(rawFrame)) {
    return Buffer.from(rawFrame.buffer, rawFrame.byteOffset, rawFrame.byteLength).toString('utf8')
  }
  return null
}

function shouldPreserveSessionOnClose(code: number): boolean {
  return code <= SESSION_PRESERVING_MAX_CODE || SESSION_PRESERVING_EXTRA_CODES.has(code)
}

/**
 * QQ Open Platform WebSocket Gateway adapter managing the full session lifecycle.
 */
export class QQWsAdapter extends WsClientAdapter {
  readonly platform = QQ_PLATFORM

  private readonly config: QQConfig
  private readonly secretLookup: QQSecretLookupFn
  private readonly tokenManager: QQTokenManager
  private readonly apiClient: QQApiClient
  private readonly deduplicator: BoundedEventDeduplicator
  private readonly now: () => number
  private readonly createSocketImpl: ((prepared: PreparedSocket) => WebSocket) | undefined
  private activeBot: QQBot | null = null
  private disposeBot: Disposable | null = null
  private activeSocket: WebSocket | null = null
  private currentAccessToken: string | null = null
  private sessionId: string | null = null
  private lastSeq: number | null = null
  private heartbeatIntervalTimer: ReturnType<typeof setInterval> | null = null
  private heartbeatAckTimer: ReturnType<typeof setTimeout> | null = null
  private isAwaitingHeartbeatAck = false
  private isAdapterStopped = false

  constructor(ctx: Context, config: QQConfig, options: QQWsAdapterOptions = {}) {
    super(ctx, {
      baseDelayMs: config.ws.reconnectBaseDelayMs,
      maxDelayMs: config.ws.reconnectMaxDelayMs,
      fatalCloseCodes: QQ_FATAL_CLOSE_CODES,
      // QQ uses server-dictated Op 1/11 JSON heartbeats rather than RFC 6455 ping/pong.
      heartbeatIntervalMs: DISABLED_PROTOCOL_HEARTBEAT_MS,
      heartbeatTimeoutMs: DISABLED_PROTOCOL_HEARTBEAT_MS,
      ...options.reconnectPolicy,
    })
    this.config = config
    this.now = options.now ?? Date.now
    this.createSocketImpl = options.createSocketImpl
    this.secretLookup = options.secretLookup ?? createQQSecretLookup(ctx)
    this.tokenManager = new QQTokenManager({
      ctx,
      config,
      fetchImpl: options.fetchImpl,
      secretLookup: this.secretLookup,
      now: this.now,
    })
    this.apiClient = new QQApiClient({
      ctx,
      config,
      tokenManager: this.tokenManager,
      fetchImpl: options.fetchImpl,
      secretLookup: this.secretLookup,
    })
    this.deduplicator = new BoundedEventDeduplicator({
      maxEntries: config.webhook.eventDedupeCapacity,
      ttlMs: config.webhook.eventDedupeTtlMs,
      now: this.now,
    })
  }

  /** Registered {@link QQBot} managed by this adapter, if initialized. */
  get bot(): QQBot | null {
    return this.activeBot
  }

  /** Shared {@link QQTokenManager} backing authenticated REST calls. */
  get appTokenManager(): QQTokenManager {
    return this.tokenManager
  }

  /** Active Gateway session ID retained for Op `6` Resume. */
  get activeSessionId(): string | null {
    return this.sessionId
  }

  /** Latest received dispatch sequence number (`s`). */
  get lastSequence(): number | null {
    return this.lastSeq
  }

  override async start(signal: AbortSignal): Promise<void> {
    this.isAdapterStopped = false
    await super.start(signal)
  }

  protected override createSocket(prepared: PreparedSocket): WebSocket {
    if (this.createSocketImpl !== undefined) {
      return this.createSocketImpl(prepared)
    }
    return super.createSocket(prepared)
  }

  protected override async prepareSocket(signal: AbortSignal): Promise<PreparedSocket> {
    try {
      this.ensureBotInitialized()
      this.currentAccessToken = await this.tokenManager.getToken({ signal })
      if (this.config.ws.gatewayUrl !== undefined) {
        return { url: this.config.ws.gatewayUrl }
      }
      const gateway = await this.apiClient.getGateway(signal)
      return { url: gateway.url }
    } catch (error: unknown) {
      throw this.sanitizeError(error)
    }
  }

  protected override onOpen(socket: WebSocket, connectionId: number): void {
    if (!this.isActiveConnection(connectionId)) return
    this.activeSocket = socket
    this.activeBot?.setStatus(LoginStatus.CONNECTING, 'qq websocket connected, awaiting hello')
  }

  protected override async onMessage(rawFrame: unknown, connectionId: number): Promise<void> {
    if (!this.isActiveConnection(connectionId)) return
    const rawText = decodeWsFrameData(rawFrame)
    if (rawText === null) return
    const parsedFrame = parseJsonObject(rawText)
    if (parsedFrame === null || typeof parsedFrame.op !== 'number') {
      this.ctx.logger(LOGGER_SCOPE).warn({ connectionId }, 'ignored malformed QQ WS frame')
      return
    }

    const frame = parsedFrame as unknown as QQGatewayPayload
    if (typeof frame.s === 'number' && Number.isFinite(frame.s)) {
      this.lastSeq = frame.s
    }

    switch (frame.op) {
      case QQOpcode.HELLO:
        await this.handleHello(frame.d as QQHelloData | undefined, connectionId)
        return
      case QQOpcode.HEARTBEAT_ACK:
        this.isAwaitingHeartbeatAck = false
        this.clearHeartbeatAckTimer()
        return
      case QQOpcode.RECONNECT:
        this.handleServerReconnect()
        return
      case QQOpcode.INVALID_SESSION:
        await this.handleInvalidSession(connectionId)
        return
      case QQOpcode.DISPATCH:
        await this.handleDispatch(frame, connectionId)
        return
      default:
        return
    }
  }

  protected override onClose(code: number, reason: string, connectionId: number): void {
    if (!this.isActiveConnection(connectionId)) return
    this.clearHeartbeatTimers()
    this.activeSocket = null
    if (!shouldPreserveSessionOnClose(code)) {
      this.sessionId = null
      this.lastSeq = null
    }
    const nextStatus = QQ_FATAL_CLOSE_CODES.includes(code)
      ? LoginStatus.OFFLINE
      : LoginStatus.RECONNECTING
    this.activeBot?.setStatus(nextStatus, reason || `qq ws closed (${code})`)
  }

  override async stop(): Promise<void> {
    this.isAdapterStopped = true
    this.clearHeartbeatTimers()
    this.activeSocket = null
    this.sessionId = null
    this.lastSeq = null
    this.currentAccessToken = null
    await super.stop()
    this.activeBot?.disposeResources()
    this.disposeBot?.()
    this.disposeBot = null
    this.activeBot = null
    this.bots.clear()
    this.tokenManager.dispose()
    this.deduplicator.clear()
  }

  private isActiveConnection(connectionId: number): boolean {
    return connectionId === this.currentConnectionId
  }

  private closeOpenSocket(code: number, reason: string): void {
    if (this.activeSocket?.readyState === WebSocket.OPEN) {
      this.activeSocket.close(code, reason)
    }
  }

  private ensureBotInitialized(): QQBot {
    if (this.activeBot !== null) return this.activeBot
    const bot = new QQBot(this.ctx, {
      botId: this.config.appId,
      config: this.config,
      apiClient: this.apiClient,
      now: this.now,
    })
    this.activeBot = bot
    this.bots.add(bot)
    this.disposeBot = this.ctx.protocol.registerBot(bot)
    return bot
  }

  private sanitizeError(error: unknown): unknown {
    const secrets = collectQQSecretsForScrubbing(
      this.ctx,
      this.config,
      [this.tokenManager.cachedTokenForRedaction],
      this.secretLookup,
    )
    return sanitizeQQError(error, secrets)
  }

  private sendJson(payload: unknown): void {
    if (this.activeSocket?.readyState === WebSocket.OPEN) {
      this.activeSocket.send(JSON.stringify(payload))
    }
  }

  private async handleHello(hello: QQHelloData | undefined, connectionId: number): Promise<void> {
    const intervalMs =
      hello !== undefined &&
      Number.isFinite(hello.heartbeat_interval) &&
      hello.heartbeat_interval > 0
        ? hello.heartbeat_interval
        : DEFAULT_HEARTBEAT_INTERVAL_MS
    this.startHeartbeatLoop(intervalMs, connectionId)
    await this.sendIdentifyOrResume(connectionId)
  }

  private async sendIdentifyOrResume(connectionId: number): Promise<void> {
    const token = this.currentAccessToken ?? (await this.tokenManager.getToken())
    if (!this.isActiveConnection(connectionId)) return
    this.currentAccessToken = token
    const authHeader = `${QQ_AUTH_SCHEME} ${token}`

    if (this.sessionId !== null) {
      this.sendJson({
        op: QQOpcode.RESUME,
        d: {
          token: authHeader,
          session_id: this.sessionId,
          seq: this.lastSeq ?? INITIAL_SEQUENCE_NUMBER,
        },
      })
      return
    }

    this.sendJson({
      op: QQOpcode.IDENTIFY,
      d: {
        token: authHeader,
        intents: this.config.ws.intents,
        shard: [this.config.ws.shardId, this.config.ws.shardCount],
        properties: {
          $os: process.platform,
          $browser: QQ_IDENTIFY_CLIENT_NAME,
          $device: QQ_IDENTIFY_CLIENT_NAME,
        },
      },
    })
  }

  private startHeartbeatLoop(intervalMs: number, connectionId: number): void {
    this.clearHeartbeatTimers()
    this.heartbeatIntervalTimer = setInterval(() => {
      if (
        !this.isActiveConnection(connectionId) ||
        this.activeSocket?.readyState !== WebSocket.OPEN
      ) {
        return
      }
      if (this.isAwaitingHeartbeatAck) {
        this.closeOpenSocket(WS_ZOMBIE_CLOSE_CODE, WS_ZOMBIE_CLOSE_REASON)
        return
      }
      this.isAwaitingHeartbeatAck = true
      this.sendJson({ op: QQOpcode.HEARTBEAT, d: this.lastSeq })
      this.armHeartbeatAckTimer(connectionId)
    }, intervalMs)
    this.heartbeatIntervalTimer.unref?.()
  }

  private armHeartbeatAckTimer(connectionId: number): void {
    this.clearHeartbeatAckTimer()
    this.heartbeatAckTimer = setTimeout(() => {
      this.heartbeatAckTimer = null
      if (!this.isActiveConnection(connectionId) || !this.isAwaitingHeartbeatAck) return
      this.closeOpenSocket(WS_ZOMBIE_CLOSE_CODE, WS_ZOMBIE_CLOSE_REASON)
    }, this.config.ws.heartbeatTimeoutMs)
    this.heartbeatAckTimer.unref?.()
  }

  private clearHeartbeatAckTimer(): void {
    if (this.heartbeatAckTimer !== null) {
      clearTimeout(this.heartbeatAckTimer)
      this.heartbeatAckTimer = null
    }
  }

  private clearHeartbeatTimers(): void {
    this.isAwaitingHeartbeatAck = false
    this.clearHeartbeatAckTimer()
    if (this.heartbeatIntervalTimer !== null) {
      clearInterval(this.heartbeatIntervalTimer)
      this.heartbeatIntervalTimer = null
    }
  }

  private handleServerReconnect(): void {
    // Preserve sessionId and lastSeq so the reconnect triggers Op 6 Resume.
    this.closeOpenSocket(WS_RECONNECT_CLOSE_CODE, WS_RECONNECT_CLOSE_REASON)
  }

  private async handleInvalidSession(connectionId: number): Promise<void> {
    this.sessionId = null
    this.lastSeq = null
    await this.sendIdentifyOrResume(connectionId)
  }

  private async handleReadyDispatch(
    bot: QQBot,
    readyPayload: QQReadyData | undefined,
    connectionId: number,
  ): Promise<void> {
    if (readyPayload?.session_id) this.sessionId = readyPayload.session_id
    if (readyPayload?.user) {
      bot.setUser({
        id: bot.botId,
        name: readyPayload.user.username,
        avatar: readyPayload.user.avatar,
        isBot: true,
      })
      if (readyPayload.user.union_openid) bot.setSelfOpenid(readyPayload.user.union_openid)
    }
    await this.refreshSelfOpenid(bot, connectionId)
    if (this.isActiveConnection(connectionId) && !this.isAdapterStopped) {
      bot.setStatus(LoginStatus.ONLINE, 'qq gateway ready')
    }
  }

  private async handleDispatch(frame: QQGatewayPayload, connectionId: number): Promise<void> {
    const bot = this.activeBot
    if (bot === null) return
    const eventType = frame.t ?? ''

    if (eventType === GATEWAY_EVENT_READY) {
      await this.handleReadyDispatch(bot, frame.d as QQReadyData | undefined, connectionId)
      return
    }

    if (eventType === GATEWAY_EVENT_RESUMED) {
      bot.setStatus(LoginStatus.ONLINE, 'qq gateway resumed')
      return
    }

    const eventId = frame.id ?? `${eventType}:${this.lastSeq ?? INITIAL_SEQUENCE_NUMBER}`
    if (!this.deduplicator.tryReserve(eventId)) return
    try {
      await dispatchQQEvent(this.ctx, bot, eventType, eventId, frame.d)
      if (!this.isAdapterStopped) this.deduplicator.commit(eventId)
    } catch (error: unknown) {
      this.deduplicator.release(eventId)
      throw this.sanitizeError(error)
    }
  }

  private async refreshSelfOpenid(bot: QQBot, connectionId: number): Promise<void> {
    try {
      const currentUser = await this.apiClient.getCurrentUser()
      if (!this.isActiveConnection(connectionId) || this.isAdapterStopped) return
      if (currentUser.union_openid) bot.setSelfOpenid(currentUser.union_openid)
      bot.setUser({
        id: bot.botId,
        name: currentUser.username ?? bot.user?.name,
        avatar: currentUser.avatar ?? bot.user?.avatar,
        isBot: true,
      })
    } catch (error: unknown) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn({ err: this.sanitizeError(error) }, 'failed to fetch QQ /users/@me after READY')
    }
  }
}
