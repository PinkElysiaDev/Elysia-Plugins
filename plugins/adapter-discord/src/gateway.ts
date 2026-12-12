/**
 * Discord Gateway v10 WebSocket adapter (`DiscordGatewayAdapter` extending `WsClientAdapter`):
 * - `OP 10 HELLO` jittered heartbeat loop (`OP 1 HEARTBEAT` + `OP 11 HEARTBEAT_ACK` zombie detection)
 * - `OP 2 IDENTIFY` with configurable intents/sharding and dynamic token resolution
 * - `OP 6 RESUME` preserving `session_id`, `resume_gateway_url`, and `lastSeq` across reconnects
 * - `OP 7 RECONNECT` and `OP 9 INVALID_SESSION` (`d: boolean` resumable vs full session reset)
 * - Strict `connectionId` epoch fencing preventing stale socket callbacks from harming new connections
 */

import type { Context, Disposable } from '@elysia-ai/kernel'
import {
  GuildMemberChangeAction,
  LoginStatus,
  type PreparedSocket,
  WsClientAdapter,
  type WsReconnectPolicy,
} from '@elysia-ai/protocol'
import WebSocket from 'ws'
import { DiscordBot } from './bot.ts'
import {
  createDiscordSecretLookup,
  DiscordComponentAckMode,
  type DiscordConfig,
  resolveDiscordBotToken,
  resolveDiscordGatewayIntents,
} from './config.ts'
import {
  DISCORD_API_VERSION,
  DISCORD_FATAL_GATEWAY_CLOSE_CODES,
  DISCORD_NON_RESUMABLE_CLOSE_CODES,
  DISCORD_PLATFORM_KEY,
  DiscordGatewayCloseCode,
  DiscordGatewayIntent,
  DiscordGatewayOpcode,
  DiscordInteractionType,
} from './constants.ts'
import {
  buildDiscordGuildMemberEvent,
  buildDiscordInboundMessageEvent,
  buildDiscordInteractionEvent,
  buildDiscordMessageDeletedEvent,
  buildDiscordMessageUpdatedEvent,
  DiscordChannelCache,
} from './normalizer.ts'
import { DiscordRestClient } from './rest-client.ts'
import type {
  DiscordChannelWire,
  DiscordGatewayPayload,
  DiscordGuildCreateWire,
  DiscordGuildMemberEventWire,
  DiscordHelloPayload,
  DiscordInteractionWire,
  DiscordMessageDeleteWire,
  DiscordMessageWire,
  DiscordReadyWire,
  DiscordThreadListSyncWire,
  FetchLike,
  SecretLookupFn,
  SleepFn,
} from './types.ts'

const LOGGER_SCOPE = `adapter:${DISCORD_PLATFORM_KEY}`
const DISCORD_IDENTIFY_CLIENT_NAME = 'elysia-ai'
const GATEWAY_ENCODING = 'json'
const ZOMBIE_TERMINATE_GRACE_MS = 1_000
const MIN_HEARTBEAT_DELAY_MS = 1

/** Optional test/runtime dependencies accepted by {@link DiscordGatewayAdapter}. */
export interface DiscordGatewayAdapterOptions {
  /** Optional reconnect backoff policy overrides merged over Discord fatal close codes. */
  readonly reconnectPolicy?: Partial<WsReconnectPolicy>
  /** Optional injectable `fetch` implementation for REST API calls. */
  readonly fetchFn?: FetchLike
  /** Optional dynamic secret lookup overriding `ctx.get('config', true)?.getSecret()`. */
  readonly getSecret?: SecretLookupFn
  /** Optional wall-clock returning epoch milliseconds. */
  readonly now?: () => number
  /** Optional abortable sleep function forwarded to REST client and streaming edits. */
  readonly sleep?: SleepFn
  /** Optional RNG returning `[0, 1)` for deterministic heartbeat jitter and `INVALID_SESSION` waits. */
  readonly random?: () => number
}

/** Read-only diagnostic snapshot of active Discord Gateway session resume state (zero secrets). */
export interface DiscordGatewaySessionSnapshot {
  readonly sessionId: string | null
  readonly resumeGatewayUrl: string | null
  readonly lastSeq: number | null
  readonly isReady: boolean
}

interface GatewaySessionState {
  sessionId: string | null
  resumeGatewayUrl: string | null
  lastSeq: number | null
  isReady: boolean
}

function appendGatewayVersionParams(rawUrl: string): string {
  const parsed = new URL(rawUrl)
  if (!parsed.searchParams.has('v')) {
    parsed.searchParams.set('v', String(DISCORD_API_VERSION))
  }
  if (!parsed.searchParams.has('encoding')) {
    parsed.searchParams.set('encoding', GATEWAY_ENCODING)
  }
  return parsed.toString()
}

const CACHE_DISPATCH_EVENT_SET: ReadonlySet<string> = new Set([
  'GUILD_CREATE',
  'CHANNEL_CREATE',
  'CHANNEL_UPDATE',
  'CHANNEL_DELETE',
  'THREAD_CREATE',
  'THREAD_UPDATE',
  'THREAD_DELETE',
  'THREAD_LIST_SYNC',
])

function isCacheDispatchEvent(eventName: string): boolean {
  return CACHE_DISPATCH_EVENT_SET.has(eventName)
}

function decodeWsPayloadText(rawFrame: unknown): string | null {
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

function isGatewayPayload(value: unknown): value is DiscordGatewayPayload {
  return (
    typeof value === 'object' &&
    value !== null &&
    !Array.isArray(value) &&
    typeof (value as { op?: unknown }).op === 'number'
  )
}

function isHelloPayload(value: unknown): value is DiscordHelloPayload {
  if (typeof value !== 'object' || value === null) return false
  const interval = (value as { heartbeat_interval?: unknown }).heartbeat_interval
  return typeof interval === 'number' && Number.isFinite(interval) && interval > 0
}

/**
 * Discord Gateway v10 WebSocket adapter inheriting {@link WsClientAdapter}.
 *
 * Manages full Gateway v10 lifecycle (`HELLO`, jittered `HEARTBEAT` + `ACK` zombie
 * detection, `IDENTIFY`, `RESUME`, `RECONNECT`, `INVALID_SESSION`), registers a single
 * {@link DiscordBot} upon `READY`, and normalizes inbound messages, threads, slash
 * commands, and component button interactions.
 */
export class DiscordGatewayAdapter extends WsClientAdapter {
  readonly platform = DISCORD_PLATFORM_KEY

  private readonly config: DiscordConfig
  private readonly getSecret: SecretLookupFn
  private readonly restClient: DiscordRestClient
  private readonly channelCache = new DiscordChannelCache()
  private readonly now: () => number
  private readonly sleep: SleepFn | undefined
  private readonly random: () => number

  private readonly session: GatewaySessionState = {
    sessionId: null,
    resumeGatewayUrl: null,
    lastSeq: null,
    isReady: false,
  }

  private activeSocket: WebSocket | null = null
  private bot: DiscordBot | null = null
  private disposeBot: Disposable | null = null
  private firstHeartbeatTimer: ReturnType<typeof setTimeout> | null = null
  private heartbeatIntervalTimer: ReturnType<typeof setInterval> | null = null
  private invalidSessionTimer: ReturnType<typeof setTimeout> | null = null
  private zombieTerminateTimer: ReturnType<typeof setTimeout> | null = null
  private isAwaitingHeartbeatAck = false
  private hasWarnedEmptyGuildContent = false

  /**
   * Construct a {@link DiscordGatewayAdapter}.
   *
   * @param ctx - Owning adapter plugin context (`protocol` injected).
   * @param config - Validated {@link DiscordConfig}.
   * @param options - Optional test seams for `fetch`, secret lookup, clock, sleep, RNG, and reconnect policy.
   */
  constructor(ctx: Context, config: DiscordConfig, options: DiscordGatewayAdapterOptions = {}) {
    const mergedPolicy: Partial<WsReconnectPolicy> = {
      fatalCloseCodes: DISCORD_FATAL_GATEWAY_CLOSE_CODES,
      // Discord Gateway uses application-level OP 1/OP 11 heartbeats rather than RFC 6455 ws.ping/pong.
      heartbeatIntervalMs: 0,
      ...options.reconnectPolicy,
    }
    super(ctx, mergedPolicy)
    this.config = config
    this.getSecret = options.getSecret ?? createDiscordSecretLookup(ctx)
    this.now = options.now ?? (() => Date.now())
    this.sleep = options.sleep
    this.random = options.random ?? (() => Math.random())
    this.restClient = new DiscordRestClient(ctx, {
      config,
      getSecret: this.getSecret,
      fetchFn: options.fetchFn,
      now: this.now,
      sleep: options.sleep,
    })
  }

  /** Currently registered {@link DiscordBot}, or `null` prior to the first `READY` frame. */
  get activeBot(): DiscordBot | null {
    return this.bot
  }

  /** Underlying {@link DiscordRestClient} used for REST v10 communication. */
  get rest(): DiscordRestClient {
    return this.restClient
  }

  /** Read-only snapshot of Gateway resume metadata (`sessionId`, `resumeGatewayUrl`, `lastSeq`). */
  getSessionSnapshot(): DiscordGatewaySessionSnapshot {
    return Object.freeze({ ...this.session })
  }

  protected override async prepareSocket(signal: AbortSignal): Promise<PreparedSocket> {
    if (this.canResumeSession() && this.session.resumeGatewayUrl !== null) {
      return { url: appendGatewayVersionParams(this.session.resumeGatewayUrl) }
    }
    if (this.config.gateway.url !== undefined) {
      return { url: appendGatewayVersionParams(this.config.gateway.url) }
    }
    const discovery = await this.restClient.request<{ readonly url: string }>(
      'GET',
      '/gateway/bot',
      { signal },
    )
    return { url: appendGatewayVersionParams(discovery.url) }
  }

  protected override onOpen(socket: WebSocket, connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    this.activeSocket = socket
    this.bot?.setStatus(LoginStatus.CONNECTING, 'discord gateway socket opened')
  }

  protected override async onMessage(rawFrame: unknown, connectionId: number): Promise<void> {
    if (connectionId !== this.currentConnectionId) return
    const text = decodeWsPayloadText(rawFrame)
    if (text === null) return

    let parsed: unknown
    try {
      parsed = JSON.parse(text) as unknown
    } catch {
      this.ctx.logger(LOGGER_SCOPE).warn({ connectionId }, 'ignored malformed Discord Gateway JSON')
      return
    }
    if (!isGatewayPayload(parsed)) return

    await this.routeGatewayPayload(parsed, connectionId)
  }

  protected override onClose(code: number, reason: string, connectionId: number): void {
    // Epoch fence: delayed close callbacks from superseded sockets never touch active state.
    if (connectionId !== this.currentConnectionId) return
    this.clearGatewayTimers()
    this.activeSocket = null
    this.session.isReady = false

    if (code === DiscordGatewayCloseCode.DISALLOWED_INTENTS) {
      this.logDisallowedIntentsGuidance(connectionId, reason)
    }

    const isFatal = this.policy.fatalCloseCodes.includes(code)
    if (isFatal || DISCORD_NON_RESUMABLE_CLOSE_CODES.includes(code)) {
      this.clearSessionState()
    }
    if (this.bot !== null) {
      const nextStatus = isFatal ? LoginStatus.OFFLINE : LoginStatus.RECONNECTING
      this.bot.setStatus(nextStatus, reason || `discord gateway closed (${code})`)
    }
  }

  override async stop(): Promise<void> {
    this.clearGatewayTimers()
    await super.stop()
    this.activeSocket = null
    this.bot?.dispose()
    this.disposeBot?.()
    this.disposeBot = null
    this.bot = null
    this.bots.clear()
    this.channelCache.clear()
    this.restClient.clearBuckets()
    this.clearSessionState()
    this.hasWarnedEmptyGuildContent = false
  }

  private async routeGatewayPayload(
    payload: DiscordGatewayPayload,
    connectionId: number,
  ): Promise<void> {
    if (typeof payload.s === 'number') {
      this.session.lastSeq = payload.s
    }

    switch (payload.op) {
      case DiscordGatewayOpcode.HELLO:
        this.handleHello(payload.d, connectionId)
        return
      case DiscordGatewayOpcode.HEARTBEAT:
        this.sendHeartbeatFrame(connectionId)
        return
      case DiscordGatewayOpcode.HEARTBEAT_ACK:
        this.isAwaitingHeartbeatAck = false
        return
      case DiscordGatewayOpcode.RECONNECT:
        this.handleServerReconnect(connectionId)
        return
      case DiscordGatewayOpcode.INVALID_SESSION:
        this.handleInvalidSession(payload.d === true, connectionId)
        return
      case DiscordGatewayOpcode.DISPATCH:
        await this.handleDispatchEvent(payload.t, payload.d)
        return
      default:
        return
    }
  }

  private handleHello(helloPayload: unknown, connectionId: number): void {
    if (!isHelloPayload(helloPayload)) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn({ connectionId }, 'Discord HELLO omitted heartbeat_interval')
      return
    }
    this.startHeartbeatLoop(helloPayload.heartbeat_interval, connectionId)
    this.sendIdentifyOrResume(connectionId)
  }

  private startHeartbeatLoop(intervalMs: number, connectionId: number): void {
    this.clearHeartbeatTimers()
    this.isAwaitingHeartbeatAck = false

    const jitter = this.config.gateway.heartbeatJitterRatio ?? this.random()
    const firstDelayMs = Math.max(MIN_HEARTBEAT_DELAY_MS, Math.round(intervalMs * jitter))

    this.firstHeartbeatTimer = setTimeout(() => {
      this.firstHeartbeatTimer = null
      if (connectionId !== this.currentConnectionId) return
      this.runHeartbeatTick(connectionId)

      this.heartbeatIntervalTimer = setInterval(() => {
        this.runHeartbeatTick(connectionId)
      }, intervalMs)
      this.heartbeatIntervalTimer.unref?.()
    }, firstDelayMs)
    this.firstHeartbeatTimer.unref?.()
  }

  private runHeartbeatTick(connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    if (this.isAwaitingHeartbeatAck) {
      this.closeZombieSocket(connectionId, 'discord gateway heartbeat ACK missing')
      return
    }
    this.isAwaitingHeartbeatAck = true
    this.sendHeartbeatFrame(connectionId)
  }

  private sendHeartbeatFrame(connectionId: number): void {
    this.sendGatewayFrame(connectionId, {
      op: DiscordGatewayOpcode.HEARTBEAT,
      d: this.session.lastSeq,
    })
  }

  private sendIdentifyOrResume(connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    let token: string
    try {
      token = resolveDiscordBotToken(this.config, this.getSecret)
    } catch (error: unknown) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .error({ err: error, connectionId }, 'failed to resolve Discord bot token for Gateway')
      return
    }

    if (this.canResumeSession()) {
      this.sendGatewayFrame(connectionId, {
        op: DiscordGatewayOpcode.RESUME,
        d: {
          token,
          session_id: this.session.sessionId,
          seq: this.session.lastSeq,
        },
      })
      return
    }

    this.sendGatewayFrame(connectionId, {
      op: DiscordGatewayOpcode.IDENTIFY,
      d: {
        token,
        intents: resolveDiscordGatewayIntents(this.config.gateway),
        properties: {
          os: process.platform,
          browser: DISCORD_IDENTIFY_CLIENT_NAME,
          device: DISCORD_IDENTIFY_CLIENT_NAME,
        },
        ...(this.config.gateway.shard !== undefined ? { shard: this.config.gateway.shard } : {}),
      },
    })
  }

  private logDisallowedIntentsGuidance(connectionId: number, reason: string): void {
    const effectiveIntents = resolveDiscordGatewayIntents(this.config.gateway)
    const enabledPrivileged: string[] = []
    if ((effectiveIntents & DiscordGatewayIntent.MESSAGE_CONTENT) !== 0) {
      enabledPrivileged.push('Message Content Intent (gateway.privilegedIntents.messageContent)')
    }
    if ((effectiveIntents & DiscordGatewayIntent.GUILD_MEMBERS) !== 0) {
      enabledPrivileged.push('Server Members Intent (gateway.privilegedIntents.guildMembers)')
    }
    if ((effectiveIntents & DiscordGatewayIntent.GUILD_PRESENCES) !== 0) {
      enabledPrivileged.push('Presence Intent')
    }
    const intentSummary =
      enabledPrivileged.length > 0 ? enabledPrivileged.join(', ') : 'privileged intents'
    this.ctx.logger(LOGGER_SCOPE).error(
      {
        connectionId,
        code: DiscordGatewayCloseCode.DISALLOWED_INTENTS,
        reason,
        intents: effectiveIntents,
        requestedPrivilegedIntents: enabledPrivileged,
      },
      `Discord Gateway closed with 4014 (DISALLOWED_INTENTS). Enable ${intentSummary} in Discord Developer Portal (Bot -> Privileged Gateway Intents), or disable them in gateway.privilegedIntents / gateway.intents.`,
    )
  }

  private handleServerReconnect(connectionId: number): void {
    this.ctx
      .logger(LOGGER_SCOPE)
      .info({ connectionId, lastSeq: this.session.lastSeq }, 'Discord Gateway requested RECONNECT')
    this.closeResumableSocket(connectionId, 'gateway requested reconnect')
  }

  private handleInvalidSession(isResumable: boolean, connectionId: number): void {
    if (!isResumable) {
      this.clearSessionState()
    }
    this.clearInvalidSessionTimer()

    const minDelay = this.config.gateway.invalidSessionDelayMinMs
    const maxDelay = this.config.gateway.invalidSessionDelayMaxMs
    const delayMs = minDelay + Math.round((maxDelay - minDelay) * this.random())

    this.ctx
      .logger(LOGGER_SCOPE)
      .warn({ connectionId, isResumable, delayMs }, 'Discord Gateway INVALID_SESSION received')

    this.invalidSessionTimer = setTimeout(() => {
      this.invalidSessionTimer = null
      if (connectionId !== this.currentConnectionId) return
      if (this.activeSocket?.readyState === WebSocket.OPEN) {
        this.sendIdentifyOrResume(connectionId)
      }
    }, delayMs)
    this.invalidSessionTimer.unref?.()
  }

  private closeZombieSocket(connectionId: number, reason: string): void {
    this.ctx.logger(LOGGER_SCOPE).warn({ connectionId, lastSeq: this.session.lastSeq }, reason)
    this.closeResumableSocket(connectionId, reason)
  }

  private closeResumableSocket(connectionId: number, reason: string): void {
    this.clearHeartbeatTimers()
    const socket = this.activeSocket
    if (socket === null || socket.readyState > WebSocket.OPEN) return

    // Non-1000 close code instructs Discord to keep the session resumable.
    socket.close(DiscordGatewayCloseCode.UNKNOWN_ERROR, reason)
    this.clearZombieTerminateTimer()
    this.zombieTerminateTimer = setTimeout(() => {
      this.zombieTerminateTimer = null
      if (connectionId === this.currentConnectionId && socket.readyState !== WebSocket.CLOSED) {
        socket.terminate()
      }
    }, ZOMBIE_TERMINATE_GRACE_MS)
    this.zombieTerminateTimer.unref?.()
  }

  private async handleDispatchEvent(
    eventName: string | null | undefined,
    eventPayload: unknown,
  ): Promise<void> {
    if (
      eventName === null ||
      eventName === undefined ||
      typeof eventPayload !== 'object' ||
      eventPayload === null
    ) {
      return
    }

    if (eventName === 'READY') {
      await this.handleReadyDispatch(eventPayload as DiscordReadyWire)
      return
    }
    if (eventName === 'RESUMED') {
      this.session.isReady = true
      this.bot?.setStatus(LoginStatus.ONLINE, 'discord gateway resumed')
      return
    }
    if (isCacheDispatchEvent(eventName)) {
      this.applyCacheDispatch(eventName, eventPayload)
      return
    }
    if (this.bot === null) return

    await this.handleProtocolDispatch(eventName, eventPayload, this.bot)
  }

  private async handleReadyDispatch(ready: DiscordReadyWire): Promise<void> {
    const botId = String(ready.user.id)
    const applicationId = ready.application?.id ?? this.config.applicationId ?? botId

    this.session.sessionId = ready.session_id
    this.session.resumeGatewayUrl = ready.resume_gateway_url ?? null
    this.session.isReady = true

    const activeBot = this.ensureBotRegistered(botId, applicationId)
    activeBot.setApplicationId(applicationId)
    activeBot.setUser({
      id: botId,
      name: ready.user.username,
      nick: ready.user.global_name ?? undefined,
      isBot: Boolean(ready.user.bot ?? true),
    })
    activeBot.setStatus(LoginStatus.ONLINE, 'discord gateway ready')

    if (this.config.slashCommands.length > 0) {
      await this.syncConfiguredSlashCommands(activeBot)
    }
  }

  private applyCacheDispatch(eventName: string, eventPayload: object): void {
    switch (eventName) {
      case 'GUILD_CREATE':
        this.channelCache.upsertGuildSnapshot(eventPayload as DiscordGuildCreateWire)
        return
      case 'CHANNEL_CREATE':
      case 'CHANNEL_UPDATE':
      case 'THREAD_CREATE':
      case 'THREAD_UPDATE':
        this.channelCache.upsertChannel(eventPayload as DiscordChannelWire)
        return
      case 'CHANNEL_DELETE':
      case 'THREAD_DELETE':
        this.channelCache.deleteChannel((eventPayload as DiscordChannelWire).id)
        return
      case 'THREAD_LIST_SYNC': {
        const sync = eventPayload as DiscordThreadListSyncWire
        for (const thread of sync.threads ?? []) {
          this.channelCache.upsertChannel(thread, sync.guild_id)
        }
        return
      }
      default:
        return
    }
  }

  private async handleProtocolDispatch(
    eventName: string,
    eventPayload: object,
    activeBot: DiscordBot,
  ): Promise<void> {
    switch (eventName) {
      case 'MESSAGE_CREATE': {
        const rawMessage = eventPayload as DiscordMessageWire
        const event = buildDiscordInboundMessageEvent(
          activeBot.botId,
          rawMessage,
          this.channelCache,
        )
        if (event !== null) {
          this.maybeWarnMissingMessageContentIntent(rawMessage, event)
          this.ctx.emit('protocol/message', event)
        }
        return
      }
      case 'MESSAGE_UPDATE': {
        const event = buildDiscordMessageUpdatedEvent(
          activeBot.botId,
          eventPayload as DiscordMessageWire,
          this.channelCache,
        )
        if (event !== null) this.ctx.emit('protocol/message-updated', event)
        return
      }
      case 'MESSAGE_DELETE': {
        const event = buildDiscordMessageDeletedEvent(
          activeBot.botId,
          eventPayload as DiscordMessageDeleteWire,
          this.channelCache,
        )
        this.ctx.emit('protocol/message-deleted', event)
        return
      }
      case 'INTERACTION_CREATE':
        await this.handleInteractionDispatch(eventPayload as DiscordInteractionWire, activeBot)
        return
      case 'GUILD_MEMBER_ADD':
      case 'GUILD_MEMBER_REMOVE':
      case 'GUILD_MEMBER_UPDATE':
        this.emitGuildMemberEvent(
          eventName,
          eventPayload as DiscordGuildMemberEventWire,
          activeBot.botId,
        )
        return
      default:
        return
    }
  }

  private maybeWarnMissingMessageContentIntent(
    rawMessage: DiscordMessageWire,
    event: {
      readonly target: {
        readonly isDirect: boolean
        readonly guildId?: string
        readonly channelId: string
      }
      readonly author: { readonly isSelf: boolean }
    },
  ): void {
    if (this.hasWarnedEmptyGuildContent || event.target.isDirect || event.author.isSelf) return
    const effectiveIntents = resolveDiscordGatewayIntents(this.config.gateway)
    if ((effectiveIntents & DiscordGatewayIntent.MESSAGE_CONTENT) !== 0) return

    const hasNoPayloadContent =
      (rawMessage.content ?? '').trim().length === 0 &&
      (rawMessage.attachments?.length ?? 0) === 0 &&
      (rawMessage.embeds?.length ?? 0) === 0 &&
      (rawMessage.sticker_items?.length ?? 0) === 0
    if (!hasNoPayloadContent) return

    this.hasWarnedEmptyGuildContent = true
    this.ctx
      .logger(LOGGER_SCOPE)
      .warn(
        { guildId: event.target.guildId, channelId: event.target.channelId },
        'Received an empty guild message while MESSAGE_CONTENT intent is not enabled. Enable gateway.privilegedIntents.messageContent (and Message Content Intent in Discord Developer Portal) if the bot must read non-mention guild messages.',
      )
  }

  private async handleInteractionDispatch(
    interaction: DiscordInteractionWire,
    activeBot: DiscordBot,
  ): Promise<void> {
    activeBot.trackInboundInteraction(interaction.id, interaction.token, interaction.type)
    const event = buildDiscordInteractionEvent(
      activeBot.botId,
      interaction,
      this.channelCache,
      (customId) => activeBot.resolveCustomId(customId),
    )
    if (event === null) return

    const shouldAutoDeferComponent =
      interaction.type === DiscordInteractionType.MESSAGE_COMPONENT &&
      this.config.gateway.autoAckComponentMode === DiscordComponentAckMode.DEFERRED_UPDATE

    if (shouldAutoDeferComponent) {
      try {
        await activeBot.deferComponentUpdate(interaction.id, interaction.token)
      } catch (error: unknown) {
        this.ctx
          .logger(LOGGER_SCOPE)
          .warn(
            { err: error, interactionId: interaction.id },
            'auto DEFERRED_UPDATE_MESSAGE failed before emitting protocol/interaction',
          )
      }
    }

    this.ctx.emit('protocol/interaction', event)
  }

  private emitGuildMemberEvent(
    eventName: 'GUILD_MEMBER_ADD' | 'GUILD_MEMBER_REMOVE' | 'GUILD_MEMBER_UPDATE',
    payload: DiscordGuildMemberEventWire,
    botId: string,
  ): void {
    const action =
      eventName === 'GUILD_MEMBER_ADD'
        ? GuildMemberChangeAction.ADDED
        : eventName === 'GUILD_MEMBER_REMOVE'
          ? GuildMemberChangeAction.REMOVED
          : GuildMemberChangeAction.UPDATED
    const event = buildDiscordGuildMemberEvent(botId, action, payload)
    if (event !== null) {
      this.ctx.emit('protocol/guild-member-changed', event)
    }
  }

  private async syncConfiguredSlashCommands(activeBot: DiscordBot): Promise<void> {
    const guildIds = this.config.slashCommandGuildIds
    try {
      if (guildIds.length === 0) {
        await activeBot.syncSlashCommands(this.config.slashCommands)
        return
      }
      for (const guildId of guildIds) {
        await activeBot.syncSlashCommands(this.config.slashCommands, { guildId })
      }
    } catch (error: unknown) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn({ err: error }, 'failed to synchronize configured Discord Slash Commands')
    }
  }

  private ensureBotRegistered(botId: string, applicationId: string): DiscordBot {
    if (this.bot !== null && this.bot.botId === botId) {
      return this.bot
    }
    this.bot?.dispose()
    this.disposeBot?.()
    const created = new DiscordBot(this.ctx, botId, {
      config: this.config,
      restClient: this.restClient,
      channelCache: this.channelCache,
      applicationId,
      now: this.now,
      sleep: this.sleep,
    })
    this.bot = created
    this.bots.add(created)
    this.disposeBot = this.ctx.protocol.registerBot(created)
    return created
  }

  private canResumeSession(): boolean {
    return this.session.sessionId !== null && this.session.lastSeq !== null
  }

  private clearSessionState(): void {
    this.session.sessionId = null
    this.session.resumeGatewayUrl = null
    this.session.lastSeq = null
    this.session.isReady = false
  }

  private sendGatewayFrame(connectionId: number, frame: DiscordGatewayPayload): void {
    if (connectionId !== this.currentConnectionId) return
    if (this.activeSocket === null || this.activeSocket.readyState !== WebSocket.OPEN) return
    this.activeSocket.send(JSON.stringify(frame))
  }

  private clearHeartbeatTimers(): void {
    if (this.firstHeartbeatTimer !== null) {
      clearTimeout(this.firstHeartbeatTimer)
      this.firstHeartbeatTimer = null
    }
    if (this.heartbeatIntervalTimer !== null) {
      clearInterval(this.heartbeatIntervalTimer)
      this.heartbeatIntervalTimer = null
    }
  }

  private clearInvalidSessionTimer(): void {
    if (this.invalidSessionTimer !== null) {
      clearTimeout(this.invalidSessionTimer)
      this.invalidSessionTimer = null
    }
  }

  private clearZombieTerminateTimer(): void {
    if (this.zombieTerminateTimer !== null) {
      clearTimeout(this.zombieTerminateTimer)
      this.zombieTerminateTimer = null
    }
  }

  private clearGatewayTimers(): void {
    this.clearHeartbeatTimers()
    this.clearInvalidSessionTimer()
    this.clearZombieTerminateTimer()
  }
}

/**
 * Factory creating a {@link DiscordGatewayAdapter} bound to a plugin {@link Context}.
 *
 * @param ctx - Owning adapter plugin context (`protocol` injected).
 * @param config - Validated {@link DiscordConfig}.
 * @param options - Optional test seams and reconnect overrides.
 * @returns Configured {@link DiscordGatewayAdapter}.
 */
export function createDiscordAdapter(
  ctx: Context,
  config: DiscordConfig,
  options?: DiscordGatewayAdapterOptions,
): DiscordGatewayAdapter {
  return new DiscordGatewayAdapter(ctx, config, options)
}
