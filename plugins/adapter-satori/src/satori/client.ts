/**
 * Satori v1 federation client (`SatoriClientAdapter` extending `WsClientAdapter`)
 * and dynamic remote bot proxy (`SatoriRemoteBot` + `SatoriMessageEncoder`).
 */

import {
  type CancellableOptions,
  type Context,
  type Disposable,
  ElysiaError,
} from '@elysia-ai/kernel'
import {
  Bot,
  type BotCapabilities,
  type ChannelTarget,
  createProtocolError,
  type Element,
  encodeJsonForm,
  type Fragment,
  isProtocolMethodName,
  type Login,
  LoginStatus,
  MessageEncoder,
  type PreparedSocket,
  ProtocolErrorCode,
  type ProtocolMethodName,
  ProtocolMethods,
  type ResolvedMedia,
  redactUrlCredentials,
  type SendOptions,
  WsClientAdapter,
  type WsReconnectPolicy,
} from '@elysia-ai/protocol'
import WebSocket from 'ws'
import {
  satoriEventToProtocolDispatch,
  satoriLoginToElysiaLogin,
  satoriStatusToLoginStatus,
  serializeElementsToSatoriXml,
} from './codec.ts'
import {
  decodeWsRawData,
  formatFederatedPlatform,
  sanitizeSatoriError,
  scrubSatoriSecrets,
} from './shared.ts'
import {
  filterSafeSatoriProxyUrls,
  type SatoriDnsLookupFn,
  validateSatoriProxyUrl,
} from './ssrf.ts'
import {
  DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS,
  DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS,
  DEFAULT_SATORI_REQUEST_TIMEOUT_MS,
  SatoriCloseCode,
  type SatoriEvent,
  SatoriEventType,
  type SatoriFetchLike,
  type SatoriLogin,
  type SatoriMessage,
  type SatoriMetaBody,
  SatoriOpcode,
  type SatoriReadyBody,
  type SatoriSignalFrame,
} from './types.ts'

const LOGGER_SCOPE = 'protocol:satori-client'
const SATORI_PLATFORM_NAME = 'satori'
const REMOTE_LOGIN_SYNCED_REASON = 'satori remote login synced'
const V1_API_PATH_PREFIX = '/v1/'
const V1_EVENTS_PATH_SUFFIX = '/v1/events'
const TRAILING_SLASHES_PATTERN = /\/+$/
const DEFAULT_MAX_TEXT_LENGTH = 4_000
const DEFAULT_SAFE_CHUNK_LENGTH = 3_500
const DEFAULT_RATE_PER_SEC = 3
const DEFAULT_STREAMING_EDIT_INTERVAL_MS = 500
const DEFAULT_WAIT_READY_TIMEOUT_MS = 10_000
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const HTTP_STATUS_NOT_IMPLEMENTED = 501
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const STATIC_BOT_METHODS: ReadonlySet<string> = new Set([
  'createMessage',
  'editMessage',
  'deleteMessage',
  'uploadMedia',
])
const PROTOCOL_METHOD_LIST = Object.entries(ProtocolMethods) as ReadonlyArray<
  readonly [ProtocolMethodName, (typeof ProtocolMethods)[ProtocolMethodName]]
>

interface RemoteBotSlot {
  readonly bot: SatoriRemoteBot
  readonly disposeBot: Disposable
}

interface ReadyWaiter {
  readonly resolve: () => void
  readonly reject: (error: Error) => void
  readonly timer: ReturnType<typeof setTimeout>
}

/**
 * Constructor options for {@link SatoriRemoteBot}.
 */
export interface SatoriRemoteBotOptions {
  /** Base HTTP(S) endpoint URL of the upstream Satori server. */
  readonly endpoint: string
  /** Dynamic Bearer token resolver for `POST /v1/:method` calls. */
  readonly resolveToken: () => string | undefined
  /** Initial Satori wire login snapshot. */
  readonly login: SatoriLogin
  /** Optional platform isolation prefix applied to local `bot.platform`. */
  readonly platformPrefix?: string
  /** Optional server-level fallback `proxyUrls` advertised in `READY` or `META`. */
  readonly fallbackProxyUrls?: readonly string[]
  /** Per-request HTTP timeout in milliseconds (defaults to `15_000`). */
  readonly requestTimeoutMs?: number
  /** Optional injectable `fetch` implementation for deterministic tests. */
  readonly fetchFn?: SatoriFetchLike
  /** Optional injectable DNS lookup for SSRF proxy validation tests. */
  readonly dnsLookup?: SatoriDnsLookupFn
}

/**
 * Constructor options for {@link SatoriClientAdapter}.
 */
export interface SatoriClientAdapterOptions {
  /** Base HTTP(S) or WS(S) endpoint URL of the upstream Satori v1 server. */
  readonly endpoint: string
  /** Static authentication token used in `IDENTIFY` and `POST /v1/:method`. */
  readonly token?: string
  /** Optional dynamic secret resolver (preferred over static `token`). */
  readonly resolveToken?: () => string | undefined
  /** Optional local platform prefix isolating federated bots from local direct bots. */
  readonly platformPrefix?: string
  /** Periodic WebSocket `OP.PING` interval in milliseconds (defaults to `15_000`). */
  readonly heartbeatIntervalMs?: number
  /** Maximum wait for `OP.PONG` before closing and reconnecting (defaults to `10_000`). */
  readonly heartbeatTimeoutMs?: number
  /** Per-request HTTP timeout for `POST /v1/:method` in milliseconds (defaults to `15_000`). */
  readonly requestTimeoutMs?: number
  /** Optional reconnect backoff policy overrides forwarded to {@link WsClientAdapter}. */
  readonly reconnectPolicy?: Partial<WsReconnectPolicy>
  /** Optional injectable `fetch` implementation for deterministic tests. */
  readonly fetchFn?: SatoriFetchLike
  /** Optional injectable DNS lookup forwarded to {@link SatoriRemoteBot} proxy validation. */
  readonly dnsLookup?: SatoriDnsLookupFn
}

function normalizeHttpEndpoint(rawEndpoint: string): string {
  const parsed = new URL(rawEndpoint)
  if (parsed.protocol === 'ws:') parsed.protocol = 'http:'
  else if (parsed.protocol === 'wss:') parsed.protocol = 'https:'
  else if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_TARGET,
      message: `Satori endpoint must use http(s) or ws(s) scheme (received "${parsed.protocol}")`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  return parsed.toString().replace(TRAILING_SLASHES_PATTERN, '')
}

function deriveEventsWsUrl(httpEndpoint: string): string {
  const parsed = new URL(`${httpEndpoint}${V1_EVENTS_PATH_SUFFIX}`)
  parsed.protocol = parsed.protocol === 'https:' ? 'wss:' : 'ws:'
  return parsed.toString()
}

function deriveCapabilitiesFromFeatures(features: readonly ProtocolMethodName[]): BotCapabilities {
  const canEdit = features.includes('message.update')
  return Object.freeze({
    streamingEdit: canEdit,
    minEditIntervalMs: canEdit ? DEFAULT_STREAMING_EDIT_INTERVAL_MS : null,
    nativeQuote: true,
    nativeThread: features.includes('channel.create'),
    nativeButtons: features.includes('interaction.reply'),
    nativeMarkdown: false,
    maxTextLength: DEFAULT_MAX_TEXT_LENGTH,
    safeChunkLength: DEFAULT_SAFE_CHUNK_LENGTH,
    recommendedRatePerSec: DEFAULT_RATE_PER_SEC,
  })
}

function combineMethodSignal(defaultTimeoutMs: number, options?: CancellableOptions): AbortSignal {
  const timeoutMs = options?.timeoutMs ?? defaultTimeoutMs
  const timeoutSignal = AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)))
  if (options?.signal !== undefined) {
    return AbortSignal.any([options.signal, timeoutSignal])
  }
  return timeoutSignal
}

function mapHttpErrorStatus(
  status: number,
  method: ProtocolMethodName,
  safeEndpoint: string,
  detailMessage: string,
): ElysiaError {
  if (status === HTTP_STATUS_TOO_MANY_REQUESTS) {
    return createProtocolError({
      code: ProtocolErrorCode.RATE_LIMITED,
      message: `Satori method "${method}" rate-limited by ${safeEndpoint}: ${detailMessage}`,
      httpStatus: status,
      retryable: true,
      details: { method, status },
    })
  }
  if (status === HTTP_STATUS_NOT_IMPLEMENTED) {
    return createProtocolError({
      code: ProtocolErrorCode.UNSUPPORTED_CAPABILITY,
      message: `Remote Satori bot does not support "${method}"`,
      httpStatus: status,
      retryable: false,
      details: { method, status },
    })
  }
  if (status === HTTP_STATUS_SERVICE_UNAVAILABLE) {
    return createProtocolError({
      code: ProtocolErrorCode.BOT_OFFLINE,
      message: `Remote Satori bot unavailable for "${method}": ${detailMessage}`,
      httpStatus: status,
      retryable: true,
      details: { method, status },
    })
  }
  return createProtocolError({
    code: ProtocolErrorCode.UPSTREAM_FAILED,
    message: `Satori method "${method}" failed with HTTP ${status}: ${detailMessage}`,
    httpStatus: status >= HTTP_STATUS_BAD_REQUEST ? status : HTTP_STATUS_BAD_GATEWAY,
    retryable: status >= HTTP_STATUS_SERVER_ERROR_MIN,
    details: { method, status },
  })
}

function extractSafeErrorMessage(
  rawText: string,
  status: number,
  knownSecrets: readonly string[],
): string {
  const trimmed = rawText.trim()
  if (trimmed.length === 0) return `HTTP ${status}`
  try {
    const parsed = JSON.parse(trimmed) as { readonly message?: unknown }
    if (typeof parsed.message === 'string' && parsed.message.length > 0) {
      return scrubSatoriSecrets(parsed.message, knownSecrets)
    }
  } catch {
    // Fall back to sanitized status summary when upstream returns non-JSON body.
  }
  return `HTTP ${status}`
}

function formatRemoteBotKey(remotePlatform: string, remoteSelfId: string): string {
  return `${encodeURIComponent(remotePlatform)}:${encodeURIComponent(remoteSelfId)}`
}

function buildSatoriChannelPayload(target: ChannelTarget): Record<string, unknown> {
  return {
    channel_id: target.channelId,
    is_direct: target.isDirect,
    ...(target.guildId !== undefined ? { guild_id: target.guildId } : {}),
    ...(target.threadId !== undefined ? { thread_id: target.threadId } : {}),
  }
}

/**
 * Outbound {@link MessageEncoder} translating Elysia AST fragments into Satori v1 XML
 * and dispatching them through {@link SatoriRemoteBot.callMethod}.
 */
export class SatoriMessageEncoder extends MessageEncoder {
  private readonly remoteBot: SatoriRemoteBot
  private readonly bufferedElements: Element[] = []

  /**
   * Construct a {@link SatoriMessageEncoder} targeting a remote Satori bot.
   *
   * @param bot - Target {@link SatoriRemoteBot}.
   * @param target - Validated destination {@link ChannelTarget}.
   * @param options - Optional outbound send options.
   */
  constructor(bot: SatoriRemoteBot, target: ChannelTarget, options: SendOptions = {}) {
    super(bot, target, options)
    this.remoteBot = bot
  }

  protected override async visit(element: Element): Promise<void> {
    this.bufferedElements.push(element)
  }

  protected override async flush(): Promise<void> {
    if (this.bufferedElements.length === 0) return
    const content = serializeElementsToSatoriXml(this.bufferedElements)
    this.bufferedElements.length = 0

    const payload: Record<string, unknown> = {
      ...buildSatoriChannelPayload(this.target),
      content,
      ...(this.options.quoteMessageId !== undefined
        ? { quote_id: this.options.quoteMessageId }
        : {}),
    }
    const response = await this.remoteBot.callMethod<readonly SatoriMessage[]>(
      'message.create',
      payload,
      { signal: this.options.signal, timeoutMs: this.options.timeoutMs },
    )
    if (Array.isArray(response)) {
      for (const message of response) {
        if (typeof message?.id === 'string' && message.id.length > 0) {
          this.results.push(message.id)
        }
      }
    }
  }
}

/**
 * Mirror {@link Bot} automatically spawned by {@link SatoriClientAdapter} for each
 * remote login reported by a Satori v1 server.
 *
 * Translates Elysia `MessageEncoder` outbound sends and `ProtocolMethods` invocations
 * into `POST /v1/:method` HTTP requests with `AbortSignal` and SSRF-validated `proxyUrls`.
 */
export class SatoriRemoteBot extends Bot {
  readonly platform: string
  readonly botId: string
  /** Original unprefixed platform reported by the remote Satori server. */
  readonly remotePlatform: string
  /** Original `self_id` reported by the remote Satori server. */
  readonly remoteSelfId: string

  private currentCapabilities: BotCapabilities
  private remoteFeatures: readonly ProtocolMethodName[]
  private safeProxyUrls: readonly string[]
  private readonly endpoint: string
  private readonly safeEndpoint: string
  private readonly resolveToken: () => string | undefined
  private readonly requestTimeoutMs: number
  private readonly fetchFn: SatoriFetchLike
  private readonly dnsLookup: SatoriDnsLookupFn | undefined
  private readonly boundDynamicMethods = new Set<string>()

  /**
   * Construct a {@link SatoriRemoteBot} mirroring one remote Satori login.
   *
   * @param ctx - Owning Cordis {@link Context}.
   * @param options - Endpoint, auth resolver, initial login snapshot, and optional overrides.
   */
  constructor(ctx: Context, options: SatoriRemoteBotOptions) {
    super(ctx)
    this.remotePlatform = options.login.platform
    this.remoteSelfId = options.login.self_id
    this.platform = formatFederatedPlatform(options.login.platform, options.platformPrefix)
    this.botId = options.login.self_id
    this.endpoint = normalizeHttpEndpoint(options.endpoint)
    this.safeEndpoint = redactUrlCredentials(this.endpoint)
    this.resolveToken = options.resolveToken
    this.requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_SATORI_REQUEST_TIMEOUT_MS
    this.fetchFn = options.fetchFn ?? ((input, init) => fetch(input, init))
    this.dnsLookup = options.dnsLookup
    this.remoteFeatures = Object.freeze([])
    this.safeProxyUrls = Object.freeze([])
    this.currentCapabilities = deriveCapabilitiesFromFeatures(this.remoteFeatures)
    this.applyRemoteMetadata(options.login, options.fallbackProxyUrls)
  }

  /** Static capability profile dynamically derived from remote advertised `features`. */
  override get capabilities(): BotCapabilities {
    return this.currentCapabilities
  }

  /** Frozen list of `ProtocolMethods` keys supported by the remote Satori bot. */
  override get features(): readonly ProtocolMethodName[] {
    return this.remoteFeatures
  }

  /** SSRF-validated `proxyUrls` prefixes advertised by the remote server or login. */
  get proxyUrls(): readonly string[] {
    return this.safeProxyUrls
  }

  override toLogin(): Login {
    const base = super.toLogin()
    if (this.safeProxyUrls.length === 0) return base
    return Object.freeze({ ...base, proxyUrls: this.safeProxyUrls })
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new SatoriMessageEncoder(this, target, options)
  }

  override async editMessage(
    target: ChannelTarget,
    messageId: string,
    content: Fragment,
    options?: CancellableOptions,
  ): Promise<void> {
    this.assertFeatureSupported('message.update')
    await this.callMethod(
      'message.update',
      {
        ...buildSatoriChannelPayload(target),
        message_id: messageId,
        content: serializeElementsToSatoriXml(content),
      },
      options,
    )
  }

  override async deleteMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    this.assertFeatureSupported('message.delete')
    await this.callMethod(
      'message.delete',
      {
        ...buildSatoriChannelPayload(target),
        message_id: messageId,
      },
      options,
    )
  }

  override async uploadMedia(media: ResolvedMedia, options?: CancellableOptions): Promise<string> {
    this.assertFeatureSupported('upload.create')
    const urls = await this.callMethod<readonly string[]>(
      'upload.create',
      { file: { data: media.data, filename: media.filename, mime: media.mime } },
      options,
    )
    const firstUrl = Array.isArray(urls) ? urls[0] : undefined
    if (typeof firstUrl !== 'string' || firstUrl.length === 0) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: 'Remote Satori upload.create returned no media URLs',
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
      })
    }
    return firstUrl
  }

  /**
   * Execute any standard Satori v1 protocol method (`POST /v1/:method`) against the
   * upstream server using automatic JSON / `multipart/form-data` encoding and `AbortSignal`.
   *
   * @param method - Canonical method key from {@link ProtocolMethods}.
   * @param params - Method payload object (supports binary parts for multipart upgrade).
   * @param options - Optional cancellation `signal` and `timeoutMs`.
   * @returns Parsed JSON response returned by the remote Satori server.
   */
  async callMethod<TResult = unknown>(
    method: ProtocolMethodName,
    params: Readonly<Record<string, unknown>> = {},
    options?: CancellableOptions,
  ): Promise<TResult> {
    if (!isProtocolMethodName(method)) {
      throw createProtocolError({
        code: ProtocolErrorCode.UNSUPPORTED_CAPABILITY,
        message: `Unknown Satori protocol method "${String(method)}"`,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    options?.signal?.throwIfAborted()
    const signal = combineMethodSignal(this.requestTimeoutMs, options)
    const encoded = encodeJsonForm(params)
    const headers: Record<string, string> = {
      ...encoded.headers,
      'x-platform': this.remotePlatform,
      'satori-platform': this.remotePlatform,
      'x-self-id': this.remoteSelfId,
      'satori-user-id': this.remoteSelfId,
    }
    const token = this.resolveToken()?.trim()
    const hasToken = token !== undefined && token.length > 0
    const knownSecrets = hasToken ? [token] : []
    if (hasToken) {
      headers.authorization = `Bearer ${token}`
    }

    const response = await this.sendMethodRequest(
      method,
      encoded.body,
      headers,
      signal,
      knownSecrets,
      options,
    )
    if (!response.ok) {
      const errorText = await response.text().catch(() => '')
      throw mapHttpErrorStatus(
        response.status,
        method,
        this.safeEndpoint,
        extractSafeErrorMessage(errorText, response.status, knownSecrets),
      )
    }
    const rawBody = await response.text()
    if (rawBody.trim().length === 0) return undefined as TResult
    return JSON.parse(rawBody) as TResult
  }

  /**
   * Validate a candidate media URL against this bot's SSRF-hardened `proxyUrls` allowlist
   * and full four-layer IP/DNS SSRF checks before fetching.
   *
   * @param rawUrl - Candidate media URL to validate.
   * @returns Validated {@link URL}.
   */
  validateProxyUrl(rawUrl: string): Promise<URL> {
    return validateSatoriProxyUrl(rawUrl, {
      allowlist: this.safeProxyUrls,
      dnsLookup: this.dnsLookup,
    })
  }

  /**
   * Refresh bot status, user profile, advertised `features`, dynamic proxy methods,
   * and SSRF-filtered `proxyUrls` from a `READY` or `login-*` payload.
   *
   * @param satoriLogin - Updated wire {@link SatoriLogin}.
   * @param fallbackProxyUrls - Optional server-level fallback proxy prefixes.
   */
  updateFromSatoriLogin(satoriLogin: SatoriLogin, fallbackProxyUrls: readonly string[] = []): void {
    this.applyRemoteLoginSnapshot(satoriLogin, fallbackProxyUrls)
  }

  /**
   * Replace the SSRF-filtered `proxyUrls` advertised for this remote bot (`OP 5 META`).
   *
   * @param rawProxyUrls - Candidate proxy URL prefixes.
   */
  updateProxyUrls(rawProxyUrls: readonly string[]): void {
    this.safeProxyUrls = filterSafeSatoriProxyUrls(rawProxyUrls)
  }

  private assertFeatureSupported(method: ProtocolMethodName): void {
    if (!this.remoteFeatures.includes(method)) {
      throw this.unsupported(method)
    }
  }

  private async sendMethodRequest(
    method: ProtocolMethodName,
    body: string | FormData,
    headers: Readonly<Record<string, string>>,
    signal: AbortSignal,
    knownSecrets: readonly string[],
    options?: CancellableOptions,
  ): Promise<Response> {
    try {
      return await this.fetchFn(`${this.endpoint}${V1_API_PATH_PREFIX}${method}`, {
        method: 'POST',
        headers,
        body,
        signal,
      })
    } catch (error: unknown) {
      const sanitizedError = sanitizeSatoriError(error, knownSecrets)
      if (options?.signal?.aborted) throw sanitizedError
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Failed to reach Satori endpoint ${this.safeEndpoint} for "${method}"`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
        details: { method },
        cause: sanitizedError,
      })
    }
  }

  private applyRemoteMetadata(
    satoriLogin: SatoriLogin,
    fallbackProxyUrls: readonly string[] = [],
  ): Login {
    const normalizedLogin = satoriLoginToElysiaLogin(satoriLogin, fallbackProxyUrls)
    this.remoteFeatures = normalizedLogin.features
    this.safeProxyUrls = normalizedLogin.proxyUrls ?? Object.freeze([])
    this.currentCapabilities = deriveCapabilitiesFromFeatures(this.remoteFeatures)
    this.syncDynamicProtocolMethods()
    if (normalizedLogin.user !== undefined) {
      this.setUser(normalizedLogin.user)
    }
    return normalizedLogin
  }

  private applyRemoteLoginSnapshot(
    satoriLogin: SatoriLogin,
    fallbackProxyUrls: readonly string[] = [],
  ): void {
    const normalizedLogin = this.applyRemoteMetadata(satoriLogin, fallbackProxyUrls)
    this.setStatus(normalizedLogin.status, REMOTE_LOGIN_SYNCED_REASON)
  }

  private syncDynamicProtocolMethods(): void {
    const selfRecord = this as unknown as Record<string, unknown>
    for (const [methodName, spec] of PROTOCOL_METHOD_LIST) {
      if (STATIC_BOT_METHODS.has(spec.botMethod)) continue
      if (this.remoteFeatures.includes(methodName)) {
        selfRecord[spec.botMethod] = (
          params?: Readonly<Record<string, unknown>>,
          options?: CancellableOptions,
        ): Promise<unknown> => this.callMethod(methodName, params ?? {}, options)
        this.boundDynamicMethods.add(spec.botMethod)
        continue
      }
      if (this.boundDynamicMethods.has(spec.botMethod)) {
        delete selfRecord[spec.botMethod]
        this.boundDynamicMethods.delete(spec.botMethod)
      }
    }
  }
}

/**
 * Satori v1 WebSocket federation client adapter inheriting {@link WsClientAdapter}.
 *
 * Preserves `connectionId` epoch fencing and exponential backoff reconnect, resumes
 * missed events automatically via `IDENTIFY(token, sn)`, and dynamically mirrors
 * remote logins as first-class {@link SatoriRemoteBot} instances in `ctx.protocol`.
 */
export class SatoriClientAdapter extends WsClientAdapter {
  readonly platform: string

  private readonly httpEndpoint: string
  private readonly wsEventsUrl: string
  private readonly resolveToken: () => string | undefined
  private readonly platformPrefix: string | undefined
  private readonly requestTimeoutMs: number
  private readonly fetchFn: SatoriFetchLike | undefined
  private readonly dnsLookup: SatoriDnsLookupFn | undefined
  private readonly remoteBots = new Map<string, RemoteBotSlot>()
  private readonly readyWaiters = new Set<ReadyWaiter>()
  private serverProxyUrls: readonly string[] = Object.freeze([])
  private streamId: string | null = null
  private lastSn: number | undefined
  private isAwaitingPostIdentifyFirstEvent = false
  private isReadyState = false

  /**
   * Construct a {@link SatoriClientAdapter} connected to an upstream Satori v1 server.
   *
   * @param ctx - Owning Cordis {@link Context} with `ctx.protocol` injected.
   * @param options - Endpoint, authentication, heartbeat, and reconnect configuration.
   */
  constructor(ctx: Context, options: SatoriClientAdapterOptions) {
    super(ctx, {
      ...options.reconnectPolicy,
      heartbeatIntervalMs:
        options.heartbeatIntervalMs ??
        options.reconnectPolicy?.heartbeatIntervalMs ??
        DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS,
      heartbeatTimeoutMs:
        options.heartbeatTimeoutMs ??
        options.reconnectPolicy?.heartbeatTimeoutMs ??
        DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS,
    })
    const staticToken = options.token?.trim()
    if (options.resolveToken === undefined && (!staticToken || staticToken.length === 0)) {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_TARGET,
        message: 'SatoriClientAdapter requires a non-empty token or resolveToken callback',
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    this.httpEndpoint = normalizeHttpEndpoint(options.endpoint)
    this.wsEventsUrl = deriveEventsWsUrl(this.httpEndpoint)
    this.resolveToken = options.resolveToken ?? (() => staticToken)
    this.platformPrefix = options.platformPrefix
    this.platform = formatFederatedPlatform(SATORI_PLATFORM_NAME, options.platformPrefix)
    this.requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_SATORI_REQUEST_TIMEOUT_MS
    this.fetchFn = options.fetchFn
    this.dnsLookup = options.dnsLookup
  }

  /** Highest Satori event sequence number processed by this client, if any. */
  get lastSequenceNumber(): number | undefined {
    return this.lastSn
  }

  /** Whether the active connection has completed `IDENTIFY -> READY` handshake. */
  get isReady(): boolean {
    return this.isReadyState
  }

  /** SSRF-validated server-level `proxyUrls` advertised via `READY` / `META`. */
  get proxyUrls(): readonly string[] {
    return this.serverProxyUrls
  }

  /**
   * Check whether `bot` is a remote mirror instance owned by this client adapter.
   *
   * @param bot - Candidate {@link Bot} instance.
   * @returns `true` if `bot` was spawned and registered by this adapter.
   */
  isOwnedBot(bot: Bot): boolean {
    return this.bots.has(bot)
  }

  /**
   * Wait until the client finishes its `IDENTIFY -> READY` handshake or fails fatally.
   *
   * @param timeoutMs - Optional maximum wait duration (defaults to `10_000` ms).
   */
  waitUntilReady(timeoutMs = DEFAULT_WAIT_READY_TIMEOUT_MS): Promise<void> {
    if (this.isReadyState) return Promise.resolve()
    return new Promise<void>((resolve, reject) => {
      const waiter: ReadyWaiter = {
        resolve: () => {
          clearTimeout(waiter.timer)
          this.readyWaiters.delete(waiter)
          resolve()
        },
        reject: (error: Error) => {
          clearTimeout(waiter.timer)
          this.readyWaiters.delete(waiter)
          reject(error)
        },
        timer: setTimeout(() => {
          this.readyWaiters.delete(waiter)
          reject(
            createProtocolError({
              code: ProtocolErrorCode.UPSTREAM_FAILED,
              message: `Satori client did not receive READY within ${timeoutMs}ms`,
              httpStatus: HTTP_STATUS_BAD_GATEWAY,
              retryable: true,
            }),
          )
        }, timeoutMs),
      }
      waiter.timer.unref?.()
      this.readyWaiters.add(waiter)
    })
  }

  protected override async prepareSocket(): Promise<PreparedSocket> {
    return { url: this.wsEventsUrl }
  }

  protected override onOpen(socket: WebSocket, connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    const identifyFrame: SatoriSignalFrame = {
      op: SatoriOpcode.IDENTIFY,
      body: {
        token: this.resolveToken()?.trim(),
        ...(this.lastSn !== undefined ? { sn: this.lastSn } : {}),
      },
    }
    socket.send(JSON.stringify(identifyFrame))
  }

  protected override sendHeartbeat(socket: WebSocket, connectionId: number): void {
    if (connectionId !== this.currentConnectionId || socket.readyState !== WebSocket.OPEN) return
    socket.send(JSON.stringify({ op: SatoriOpcode.PING }))
  }

  protected override onMessage(rawFrame: unknown, connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    const rawText = decodeWsRawData(rawFrame)
    if (rawText === null) return

    let parsed: unknown
    try {
      parsed = JSON.parse(rawText) as unknown
    } catch {
      this.ctx.logger(LOGGER_SCOPE).warn({ connectionId }, 'ignored malformed Satori WS JSON frame')
      return
    }
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return
    this.dispatchSignalFrame(parsed as Partial<SatoriSignalFrame>, connectionId)
  }

  protected override onClose(code: number, reason: string, connectionId: number): void {
    if (connectionId !== this.currentConnectionId) return
    this.isReadyState = false
    const isFatal = this.policy.fatalCloseCodes.includes(code)
    const nextStatus = isFatal ? LoginStatus.OFFLINE : LoginStatus.RECONNECTING

    for (const slot of this.remoteBots.values()) {
      slot.bot.setStatus(nextStatus, reason || `satori websocket closed (${code})`)
    }
    if (isFatal) {
      this.rejectReadyWaiters(
        createProtocolError({
          code: ProtocolErrorCode.UPSTREAM_FAILED,
          message: `Satori connection rejected with fatal close code ${code}`,
          httpStatus:
            code === SatoriCloseCode.UNAUTHORIZED
              ? HTTP_STATUS_UNAUTHORIZED
              : HTTP_STATUS_FORBIDDEN,
          retryable: false,
          details: { code, reason },
        }),
      )
    }
  }

  override async stop(): Promise<void> {
    this.isReadyState = false
    await super.stop()
    this.rejectReadyWaiters(
      createProtocolError({
        code: ProtocolErrorCode.BOT_OFFLINE,
        message: 'Satori client adapter stopped before READY',
        httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
      }),
    )
    this.disposeAllRemoteBots()
  }

  private dispatchSignalFrame(frame: Partial<SatoriSignalFrame>, connectionId: number): void {
    if (frame.op === SatoriOpcode.PONG) {
      this.markHeartbeatAlive(connectionId)
      return
    }
    if (frame.op === SatoriOpcode.READY && frame.body !== undefined) {
      this.handleReadyFrame(frame.body as SatoriReadyBody)
      return
    }
    if (frame.op === SatoriOpcode.META && frame.body !== undefined) {
      this.handleMetaFrame(frame.body as SatoriMetaBody)
      return
    }
    if (frame.op === SatoriOpcode.EVENT && frame.body !== undefined) {
      this.handleEventFrame(frame.body as SatoriEvent)
    }
  }

  private syncReadyStreamState(rawStreamId: string | undefined): void {
    const incomingStreamId =
      typeof rawStreamId === 'string' && rawStreamId.length > 0 ? rawStreamId : null
    if (incomingStreamId !== null) {
      // A changed stream_id means the upstream server restarted into a fresh sn counter.
      if (this.streamId !== null && incomingStreamId !== this.streamId) {
        this.lastSn = undefined
      }
      this.streamId = incomingStreamId
      this.isAwaitingPostIdentifyFirstEvent = false
      return
    }
    // Fallback for third-party Satori servers omitting stream_id: inspect the first post-READY event.
    this.streamId = null
    this.isAwaitingPostIdentifyFirstEvent = true
  }

  private handleReadyFrame(body: SatoriReadyBody): void {
    this.syncReadyStreamState(body.stream_id)
    const rawProxyUrls = body.proxy_urls ?? body.proxyUrls ?? []
    this.serverProxyUrls = filterSafeSatoriProxyUrls(rawProxyUrls)
    const activeKeys = new Set<string>()
    for (const login of body.logins ?? []) {
      const key = formatRemoteBotKey(login.platform, login.self_id)
      activeKeys.add(key)
      this.upsertRemoteBot(login)
    }
    for (const key of [...this.remoteBots.keys()]) {
      if (!activeKeys.has(key)) {
        this.removeRemoteBotByKey(key)
      }
    }
    this.isReadyState = true
    for (const waiter of [...this.readyWaiters]) {
      waiter.resolve()
    }
  }

  private handleMetaFrame(body: SatoriMetaBody): void {
    this.serverProxyUrls = filterSafeSatoriProxyUrls(body.proxy_urls ?? body.proxyUrls ?? [])
    for (const slot of this.remoteBots.values()) {
      slot.bot.updateProxyUrls([...slot.bot.proxyUrls, ...this.serverProxyUrls])
    }
  }

  private shouldAcceptEventSequence(sn: unknown): boolean {
    if (typeof sn !== 'number' || !Number.isInteger(sn)) return true
    if (this.isAwaitingPostIdentifyFirstEvent) {
      this.isAwaitingPostIdentifyFirstEvent = false
      if (this.lastSn !== undefined && sn < this.lastSn) {
        this.lastSn = undefined
      }
    }
    if (this.lastSn !== undefined && sn <= this.lastSn) return false
    this.lastSn = sn
    return true
  }

  private handleEventFrame(event: SatoriEvent): void {
    if (event.login === undefined || !this.shouldAcceptEventSequence(event.sn)) return
    if (
      event.type === SatoriEventType.LOGIN_ADDED ||
      event.type === SatoriEventType.LOGIN_UPDATED
    ) {
      this.upsertRemoteBot(event.login)
      return
    }
    if (event.type === SatoriEventType.LOGIN_REMOVED) {
      this.removeRemoteBotByKey(formatRemoteBotKey(event.login.platform, event.login.self_id))
      return
    }
    const dispatch = satoriEventToProtocolDispatch(event, {
      platformPrefix: this.platformPrefix,
      fallbackProxyUrls: this.serverProxyUrls,
    })
    if (dispatch === null) return
    this.ctx.emit(dispatch.eventName as never, dispatch.payload as never)
  }

  private upsertRemoteBot(login: SatoriLogin): void {
    const key = formatRemoteBotKey(login.platform, login.self_id)
    const existing = this.remoteBots.get(key)
    if (existing !== undefined) {
      existing.bot.updateFromSatoriLogin(login, this.serverProxyUrls)
      return
    }
    const bot = new SatoriRemoteBot(this.ctx, {
      endpoint: this.httpEndpoint,
      resolveToken: this.resolveToken,
      login,
      platformPrefix: this.platformPrefix,
      fallbackProxyUrls: this.serverProxyUrls,
      requestTimeoutMs: this.requestTimeoutMs,
      fetchFn: this.fetchFn,
      dnsLookup: this.dnsLookup,
    })
    let disposeBot: Disposable
    try {
      disposeBot = this.ctx.protocol.registerBot(bot)
    } catch (error: unknown) {
      this.logRemoteBotRegistrationError(bot, error)
      return
    }
    this.bots.add(bot)
    this.remoteBots.set(key, { bot, disposeBot })
    bot.setStatus(satoriStatusToLoginStatus(login.status), REMOTE_LOGIN_SYNCED_REASON)
  }

  private logRemoteBotRegistrationError(bot: SatoriRemoteBot, error: unknown): void {
    const logger = this.ctx.logger(LOGGER_SCOPE)
    const isConflict = ElysiaError.is(error) && error.code === ProtocolErrorCode.BOT_CONFLICT
    if (isConflict) {
      logger.error(
        {
          err: error,
          code: error.code,
          platform: bot.platform,
          botId: bot.botId,
          platformPrefix: this.platformPrefix,
        },
        'skipped conflicting Satori remote bot registration; configure platformPrefix to isolate remote bots from local accounts',
      )
      return
    }
    logger.error(
      { err: error, platform: bot.platform, botId: bot.botId },
      'failed to register Satori remote bot',
    )
  }

  private removeRemoteBotByKey(key: string): void {
    const slot = this.remoteBots.get(key)
    if (slot === undefined) return
    this.remoteBots.delete(key)
    this.bots.delete(slot.bot)
    slot.disposeBot()
  }

  private disposeAllRemoteBots(): void {
    for (const key of [...this.remoteBots.keys()]) {
      this.removeRemoteBotByKey(key)
    }
  }

  private rejectReadyWaiters(error: Error): void {
    for (const waiter of [...this.readyWaiters]) {
      waiter.reject(error)
    }
  }
}
