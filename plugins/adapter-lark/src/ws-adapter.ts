/**
 * Mode 2: Lark/Feishu long-connection WebSocket adapter inheriting {@link WsClientAdapter}
 * with dynamic endpoint negotiation, frame-level heartbeat + pong timeout watchdog,
 * exponential backoff reconnection, `connectionId` epoch fencing, AES decryption,
 * and bounded LRU `event_id` deduplication.
 */

import type { Context, Disposable } from '@elysia-ai/kernel'
import {
  LoginStatus,
  type PreparedSocket,
  WsClientAdapter,
  type WsReconnectPolicy,
} from '@elysia-ai/protocol'
import WebSocket from 'ws'
import { LarkApiClient } from './api-client.ts'
import { type FetchLike, LarkTokenManager } from './auth.ts'
import { LarkBot, resolveInitialLarkBotProfile } from './bot.ts'
import {
  collectLarkSecretsForScrubbing,
  createLarkSecretLookup,
  LARK_PLATFORM,
  type LarkConfig,
  type LarkSecretLookupFn,
  resolveLarkEncryptKey,
  sanitizeLarkError,
} from './config.ts'
import {
  dispatchLarkInboundPayload,
  extractLarkEventId,
  type RawLarkInboundPayload,
} from './inbound.ts'
import { BoundedEventDeduplicator, decryptLarkPayload, parseJsonObject } from './security.ts'

const LOGGER_SCOPE = `adapter:${LARK_PLATFORM}:ws`
const WS_HEARTBEAT_TIMEOUT_CLOSE_CODE = 4000
const WS_HEARTBEAT_TIMEOUT_REASON = 'lark heartbeat timeout'
const HTTP_ACK_OK_CODE = 200

/**
 * Optional runtime/test dependency overrides for {@link LarkWsAdapter}.
 */
export interface LarkWsAdapterOptions {
  /** Optional reconnect policy overrides forwarded to {@link WsClientAdapter}. */
  readonly reconnectPolicy?: Partial<WsReconnectPolicy>
  /** Optional injectable `fetch` implementation for offline deterministic tests. */
  readonly fetchFn?: FetchLike
  /** Optional secret lookup overriding `ctx.config.getSecret()`. */
  readonly getSecret?: LarkSecretLookupFn
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

interface RawLarkWsFrame {
  readonly type?: string
  readonly frameId?: string
  readonly seq?: number
  readonly payload?: unknown
  readonly schema?: string
  readonly header?: RawLarkInboundPayload['header']
  readonly event?: RawLarkInboundPayload['event']
  readonly encrypt?: string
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

/**
 * Lark/Feishu long-connection WebSocket adapter inheriting {@link WsClientAdapter}
 * with frame heartbeat monitoring, `connectionId` fencing, and zero-leak teardown.
 */
export class LarkWsAdapter extends WsClientAdapter {
  readonly platform = LARK_PLATFORM

  private readonly config: LarkConfig
  private readonly getSecret: LarkSecretLookupFn
  private readonly tokenManager: LarkTokenManager
  private readonly apiClient: LarkApiClient
  private readonly deduplicator: BoundedEventDeduplicator
  private readonly now: () => number
  private activeBot: LarkBot | null = null
  private disposeBot: Disposable | null = null
  private activeSocket: WebSocket | null = null
  private heartbeatIntervalTimer: ReturnType<typeof setInterval> | null = null
  private heartbeatTimeoutTimer: ReturnType<typeof setTimeout> | null = null
  private effectiveHeartbeatIntervalMs: number
  private heartbeatSeq = 0
  private isAdapterStopped = false

  /**
   * Construct a {@link LarkWsAdapter}.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated Lark adapter configuration (`mode: 'ws'`).
   * @param options - Optional reconnect policy, `fetchFn`, `getSecret`, and clock overrides.
   */
  constructor(ctx: Context, config: LarkConfig, options: LarkWsAdapterOptions = {}) {
    super(ctx, {
      heartbeatIntervalMs: config.ws.heartbeatIntervalMs,
      heartbeatTimeoutMs: config.ws.heartbeatTimeoutMs,
      ...options.reconnectPolicy,
    })
    this.config = config
    this.now = options.now ?? Date.now
    this.effectiveHeartbeatIntervalMs = config.ws.heartbeatIntervalMs
    this.getSecret = options.getSecret ?? createLarkSecretLookup(ctx)
    this.tokenManager = new LarkTokenManager({
      config,
      getSecret: this.getSecret,
      fetchFn: options.fetchFn,
      now: this.now,
    })
    this.apiClient = new LarkApiClient({
      config,
      getSecret: this.getSecret,
      tokenManager: this.tokenManager,
      fetchFn: options.fetchFn,
    })
    this.deduplicator = new BoundedEventDeduplicator({
      maxEntries: config.webhook.eventDedupeCapacity,
      ttlMs: config.webhook.eventDedupeTtlMs,
      now: this.now,
    })
  }

  /** Registered {@link LarkBot} instance managed by this adapter, if online/initialized. */
  get bot(): LarkBot | null {
    return this.activeBot
  }

  /** Shared {@link LarkTokenManager} backing authenticated API calls. */
  get tenantTokenManager(): LarkTokenManager {
    return this.tokenManager
  }

  override async start(signal: AbortSignal): Promise<void> {
    this.isAdapterStopped = false
    await super.start(signal)
  }

  protected override async prepareSocket(signal: AbortSignal): Promise<PreparedSocket> {
    try {
      // Pre-initialize and register LarkBot before dialing so early server frames never drop.
      await this.ensureBotInitialized(signal)
      if (this.config.wsEndpoint !== undefined) {
        return { url: this.config.wsEndpoint }
      }
      const endpoint = await this.apiClient.fetchWsEndpoint({ signal })
      if (endpoint.pingIntervalMs !== undefined) {
        this.effectiveHeartbeatIntervalMs = Math.min(
          this.config.ws.heartbeatIntervalMs,
          endpoint.pingIntervalMs,
        )
      }
      return { url: endpoint.url }
    } catch (error: unknown) {
      throw this.sanitizeErrorForLog(error)
    }
  }

  protected override async onOpen(socket: WebSocket, connectionId: number): Promise<void> {
    try {
      const bot = await this.ensureBotInitialized()
      if (connectionId !== this.currentConnectionId) return

      this.activeSocket = socket
      this.startHeartbeatLoop(socket, connectionId)
      bot.setStatus(LoginStatus.ONLINE, 'lark websocket connected')
    } catch (error: unknown) {
      throw this.sanitizeErrorForLog(error)
    }
  }

  protected override async onMessage(rawFrame: unknown, connectionId: number): Promise<void> {
    if (connectionId !== this.currentConnectionId) return
    this.clearHeartbeatTimeout()

    const rawText = decodeWsFrameData(rawFrame)
    if (rawText === null) return
    const frameRecord = parseJsonObject(rawText)
    if (frameRecord === null) {
      this.ctx.logger(LOGGER_SCOPE).warn({ connectionId }, 'ignored malformed Lark WS JSON frame')
      return
    }

    const frame = frameRecord as RawLarkWsFrame
    if (this.isControlFrame(frame)) {
      this.replyControlFrame(frame)
      return
    }
    try {
      await this.handleEventFrame(frame, connectionId)
    } catch (error: unknown) {
      throw this.sanitizeErrorForLog(error)
    }
  }

  protected override onClose(code: number, reason: string, connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    this.clearHeartbeatTimers()
    this.activeSocket = null
    this.activeBot?.setStatus(LoginStatus.RECONNECTING, reason || `lark ws closed (${code})`)
  }

  override async stop(): Promise<void> {
    this.isAdapterStopped = true
    this.clearHeartbeatTimers()
    this.activeSocket = null
    await super.stop()
    this.activeBot?.disposeResources()
    this.disposeBot?.()
    this.disposeBot = null
    this.activeBot = null
    this.bots.clear()
    this.tokenManager.dispose()
    this.deduplicator.clear()
  }

  private async ensureBotInitialized(signal?: AbortSignal): Promise<LarkBot> {
    if (this.activeBot !== null) return this.activeBot
    const profile = await resolveInitialLarkBotProfile(this.config, this.apiClient, signal)
    signal?.throwIfAborted()
    if (this.isAdapterStopped) {
      throw new Error('Lark WS adapter stopped before bot registration')
    }
    if (this.activeBot !== null) return this.activeBot
    const bot = new LarkBot(this.ctx, profile.botId, {
      config: this.config,
      apiClient: this.apiClient,
      now: this.now,
    })
    if (profile.user !== undefined) bot.setUser(profile.user)
    this.activeBot = bot
    this.bots.add(bot)
    this.disposeBot = this.ctx.protocol.registerBot(bot)
    return bot
  }

  private sanitizeErrorForLog(error: unknown): unknown {
    const secrets = collectLarkSecretsForScrubbing(this.config, this.getSecret, [
      this.tokenManager.cachedTokenForRedaction,
    ])
    return sanitizeLarkError(error, secrets)
  }

  private startHeartbeatLoop(socket: WebSocket, connectionId: number): void {
    this.clearHeartbeatTimers()
    this.heartbeatIntervalTimer = setInterval(() => {
      if (connectionId !== this.currentConnectionId || socket.readyState !== WebSocket.OPEN) {
        return
      }
      this.heartbeatSeq += 1
      socket.send(JSON.stringify({ type: 'ping', seq: this.heartbeatSeq, timestamp: this.now() }))
      this.armHeartbeatTimeout(socket, connectionId)
    }, this.effectiveHeartbeatIntervalMs)
    this.heartbeatIntervalTimer.unref?.()
  }

  private armHeartbeatTimeout(socket: WebSocket, connectionId: number): void {
    // Keep an existing unacknowledged ping deadline intact instead of resetting it on later pings.
    if (this.heartbeatTimeoutTimer !== null) return
    this.heartbeatTimeoutTimer = setTimeout(() => {
      this.heartbeatTimeoutTimer = null
      if (connectionId !== this.currentConnectionId) return
      if (socket.readyState === WebSocket.OPEN) {
        socket.close(WS_HEARTBEAT_TIMEOUT_CLOSE_CODE, WS_HEARTBEAT_TIMEOUT_REASON)
      }
    }, this.config.ws.heartbeatTimeoutMs)
    this.heartbeatTimeoutTimer.unref?.()
  }

  private clearHeartbeatTimeout(): void {
    if (this.heartbeatTimeoutTimer !== null) {
      clearTimeout(this.heartbeatTimeoutTimer)
      this.heartbeatTimeoutTimer = null
    }
  }

  private clearHeartbeatTimers(): void {
    this.clearHeartbeatTimeout()
    if (this.heartbeatIntervalTimer !== null) {
      clearInterval(this.heartbeatIntervalTimer)
      this.heartbeatIntervalTimer = null
    }
  }

  private isControlFrame(frame: RawLarkWsFrame): boolean {
    return frame.type === 'pong' || frame.type === 'ping'
  }

  private replyControlFrame(frame: RawLarkWsFrame): void {
    if (frame.type === 'ping' && this.activeSocket?.readyState === WebSocket.OPEN) {
      this.activeSocket.send(JSON.stringify({ type: 'pong', seq: frame.seq ?? 0 }))
    }
  }

  private extractDecryptedPayload(frame: RawLarkWsFrame): RawLarkInboundPayload | null {
    const candidate =
      frame.payload !== undefined
        ? typeof frame.payload === 'string'
          ? parseJsonObject(frame.payload)
          : typeof frame.payload === 'object' && frame.payload !== null
            ? (frame.payload as Record<string, unknown>)
            : null
        : (frame as Record<string, unknown>)

    if (candidate === null) return null
    if (typeof candidate.encrypt !== 'string') {
      return candidate as RawLarkInboundPayload
    }

    const encryptKey = resolveLarkEncryptKey(this.config, this.getSecret)
    if (encryptKey === undefined) return null
    const plaintext = decryptLarkPayload(candidate.encrypt, encryptKey)
    if (plaintext === null) return null
    return parseJsonObject(plaintext) as RawLarkInboundPayload | null
  }

  private async handleEventFrame(frame: RawLarkWsFrame, connectionId: number): Promise<void> {
    const bot = this.activeBot
    if (bot === null || connectionId !== this.currentConnectionId) return
    const payload = this.extractDecryptedPayload(frame)
    if (payload === null) return

    const eventId = extractLarkEventId(payload)
    if (eventId !== undefined && !this.deduplicator.tryReserve(eventId)) {
      this.sendFrameAck(frame.frameId, undefined, connectionId)
      return
    }

    try {
      const dispatched = await dispatchLarkInboundPayload(
        this.ctx,
        bot,
        payload,
        this.config.webhook.cardAckWaitMs,
      )
      if (eventId !== undefined && !this.isAdapterStopped) {
        this.deduplicator.commit(eventId)
      }
      this.sendFrameAck(frame.frameId, dispatched.cardResponse, connectionId)
    } catch (error: unknown) {
      if (eventId !== undefined) this.deduplicator.release(eventId)
      throw error
    }
  }

  private sendFrameAck(
    frameId: string | undefined,
    ackPayload: unknown,
    connectionId: number,
  ): void {
    if (
      frameId === undefined ||
      connectionId !== this.currentConnectionId ||
      this.activeSocket?.readyState !== WebSocket.OPEN
    ) {
      return
    }
    this.activeSocket.send(
      JSON.stringify({
        type: 'ack',
        frameId,
        code: HTTP_ACK_OK_CODE,
        ...(ackPayload !== undefined ? { data: ackPayload } : {}),
      }),
    )
  }
}
