/**
 * OneBot 11 {@link Bot} implementation (`OneBotBot`) and outbound {@link MessageEncoder}
 * (`OneBotMessageEncoder`) enforcing reply-first ordering, solo audio/video flushing,
 * `internal:media/` resolution, per-guild rate limiting, and whitelisted media caching.
 */

import { randomUUID } from 'node:crypto'
import path from 'node:path'
import {
  type CancellableOptions,
  type Context,
  ElysiaError,
  fetchWithPinnedSsrfGuard,
  SsrfErrorCode,
} from '@elysia-ai/kernel'
import {
  Bot,
  type ChannelTarget,
  ChannelType,
  createProtocolError,
  type Element,
  ElementType,
  h,
  INTERNAL_MEDIA_URI_PREFIX,
  type Login,
  type Message,
  MessageEncoder,
  ProtocolErrorCode,
  type SendOptions,
} from '@elysia-ai/protocol'
import {
  MediaCachePolicy,
  ONEBOT_CAPABILITIES,
  ONEBOT_PLATFORM,
  type OneBotConfig,
} from './config.ts'
import {
  elementToOneBotSegments,
  type OneBotMessagePayload,
  type OneBotSegment,
  oneBotMessageToElements,
} from './cq-code.ts'
import { type OneBotGuildRateLimiter, resolveRateLimitBucketKey } from './rate-limiter.ts'

const NUMERIC_ID_PATTERN = /^\d{1,15}$/
const BASE64_URI_PREFIX = 'base64://'
const DEFAULT_MEDIA_MIME = 'application/octet-stream'
const DEFAULT_MEDIA_FILENAME = 'onebot-media'
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const SECONDS_TO_MS = 1_000

/** Injectable `fetch` signature enabling deterministic media download tests. */
export type FetchLike = (input: URL | string, init?: RequestInit) => Promise<Response>

/**
 * Transport contract implemented by Forward WS, Reverse WS, and HTTP OneBot adapters
 * to execute OneBot 11 API actions.
 */
export interface OneBotActionTransport {
  /** Execute a named OneBot 11 action with parameters and cancellation/timeout options. */
  callAction<TData = unknown>(
    action: string,
    params: Readonly<Record<string, unknown>>,
    options?: CancellableOptions,
  ): Promise<TData>
}

/**
 * Optional constructor dependencies for {@link OneBotBot}.
 */
export interface OneBotBotOptions {
  /** Shared per-guild rate limiter instance owned by the adapter. */
  readonly rateLimiter: OneBotGuildRateLimiter
  /** Validated OneBot adapter configuration. */
  readonly config: OneBotConfig
  /** Optional initial transport implementation. */
  readonly transport?: OneBotActionTransport | null
  /** Optional custom `fetch` implementation for media cache tests. */
  readonly fetchFn?: FetchLike
}

interface OneBotSendMsgResult {
  readonly message_id: number | string
}

interface OneBotLoginInfoResult {
  readonly user_id: number | string
  readonly nickname?: string
}

interface OneBotGetMsgResult {
  readonly message_id: number | string
  readonly message_type?: string
  readonly group_id?: number | string
  readonly time?: number
  readonly sender?: {
    readonly user_id?: number | string
    readonly nickname?: string
    readonly card?: string
  }
  readonly message?: OneBotMessagePayload
}

function toOneBotNumericOrRawId(rawId: string): number | string {
  return NUMERIC_ID_PATTERN.test(rawId) ? Number(rawId) : rawId
}

function isHostInAllowlist(hostname: string, allowedHosts: readonly string[]): boolean {
  const lowerHost = hostname.toLowerCase()
  return allowedHosts.some((allowed) => {
    const lowerAllowed = allowed.toLowerCase()
    return lowerHost === lowerAllowed || lowerHost.endsWith(`.${lowerAllowed}`)
  })
}

function combineDownloadSignals(signal: AbortSignal | undefined, timeoutMs: number): AbortSignal {
  const timeoutSignal = AbortSignal.timeout(timeoutMs)
  return signal !== undefined ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal
}

async function readBoundedResponseBytes(
  response: Response,
  maxBytes: number,
  signal: AbortSignal,
): Promise<Uint8Array> {
  const contentLength = Number(response.headers.get('content-length') ?? '0')
  if (Number.isFinite(contentLength) && contentLength > maxBytes) {
    throw createProtocolError({
      code: ProtocolErrorCode.MEDIA_TOO_LARGE,
      message: `OneBot media (${contentLength} bytes) exceeds limit (${maxBytes} bytes)`,
      httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
    })
  }

  if (response.body === null) {
    const bytes = new Uint8Array(await response.arrayBuffer())
    if (bytes.byteLength > maxBytes) {
      throw createProtocolError({
        code: ProtocolErrorCode.MEDIA_TOO_LARGE,
        message: `OneBot media (${bytes.byteLength} bytes) exceeds limit (${maxBytes} bytes)`,
        httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
      })
    }
    return bytes
  }

  return streamBoundedBytes(response.body, maxBytes, signal)
}

type StreamReadResult = Awaited<ReturnType<ReadableStreamDefaultReader<Uint8Array>['read']>>

function readChunkWithAbort(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  signal: AbortSignal,
): Promise<StreamReadResult> {
  if (signal.aborted) return Promise.reject(signal.reason)
  return new Promise<StreamReadResult>((resolve, reject) => {
    const onAbort = (): void => reject(signal.reason)
    signal.addEventListener('abort', onAbort, { once: true })
    reader.read().then(
      (result) => {
        signal.removeEventListener('abort', onAbort)
        resolve(result)
      },
      (error: unknown) => {
        signal.removeEventListener('abort', onAbort)
        reject(error)
      },
    )
  })
}

function cancelAndReleaseReader(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  reason: unknown,
): void {
  void reader
    .cancel(reason)
    .catch(() => undefined)
    .finally(() => {
      try {
        reader.releaseLock()
      } catch {
        // Reader lock already released on stream teardown.
      }
    })
}

async function streamBoundedBytes(
  stream: ReadableStream<Uint8Array>,
  maxBytes: number,
  signal: AbortSignal,
): Promise<Uint8Array> {
  const reader = stream.getReader()
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  let isCompleted = false
  try {
    while (true) {
      const { done, value } = await readChunkWithAbort(reader, signal)
      if (done) break
      totalBytes += value.byteLength
      if (totalBytes > maxBytes) {
        throw createProtocolError({
          code: ProtocolErrorCode.MEDIA_TOO_LARGE,
          message: `OneBot media (${totalBytes} bytes) exceeds limit (${maxBytes} bytes)`,
          httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
        })
      }
      chunks.push(value)
    }
    isCompleted = true
  } finally {
    if (isCompleted) {
      reader.releaseLock()
    } else {
      cancelAndReleaseReader(reader, signal.aborted ? signal.reason : 'aborted')
    }
  }

  const merged = new Uint8Array(totalBytes)
  let offset = 0
  for (const chunk of chunks) {
    merged.set(chunk, offset)
    offset += chunk.byteLength
  }
  return merged
}

function splitTextByChunkLength(content: string, maxChunkLength: number): string[] {
  if (content.length <= maxChunkLength) return [content]
  const slices: string[] = []
  let cursor = 0
  while (cursor < content.length) {
    let end = Math.min(content.length, cursor + maxChunkLength)
    if (end < content.length) {
      const lastNewline = content.lastIndexOf('\n', end - 1)
      if (lastNewline >= cursor) end = lastNewline + 1
    }
    slices.push(content.slice(cursor, end))
    cursor = end
  }
  return slices
}

function assertPositiveFiniteMediaOption(name: string, value: number): number {
  if (!Number.isFinite(value) || value <= 0) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_MEDIA_URI,
      message: `OneBot media ${name} must be a positive finite number (received ${String(value)})`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  return value
}

/**
 * Outbound {@link MessageEncoder} for OneBot 11 enforcing QQ wire-protocol constraints:
 * - Always places `reply` segments at index `0`.
 * - Sends `audio` (`record`) and `video` in isolated messages (flushing prior text first).
 * - Resolves `internal:media/<token>` assets to `base64://...` automatically.
 * - Splits oversized text across `safeChunkLength` boundaries and enforces per-guild rate limits.
 */
export class OneBotMessageEncoder extends MessageEncoder {
  private readonly oneBot: OneBotBot
  private readonly segments: OneBotSegment[] = []
  private quoteSegment: OneBotSegment | null = null
  private bufferedTextChars = 0

  /**
   * Construct an {@link OneBotMessageEncoder} targeting a specific OneBot channel.
   *
   * @param bot - Owning {@link OneBotBot}.
   * @param target - Validated destination {@link ChannelTarget}.
   * @param options - Optional delivery, quote, cancellation, and filter options.
   */
  constructor(bot: OneBotBot, target: ChannelTarget, options: SendOptions = {}) {
    super(bot, target, options)
    this.oneBot = bot
  }

  protected override async visit(element: Element): Promise<void> {
    switch (element.type) {
      case ElementType.QUOTE:
        await this.visitQuote(element as Element<'quote'>)
        return
      case ElementType.TEXT:
        await this.visitText((element as Element<'text'>).attrs.content)
        return
      case ElementType.IMAGE:
        await this.visitImage(element as Element<'image'>)
        return
      case ElementType.AUDIO:
      case ElementType.VIDEO:
        await this.visitSoloMedia(element as Element<'audio'> | Element<'video'>)
        return
      case ElementType.FILE:
        await this.visitFile(element as Element<'file'>)
        return
      case ElementType.CARD:
        await this.visitCard(element as Element<'card'>)
        return
      default:
        for (const segment of elementToOneBotSegments(element)) {
          this.segments.push(segment)
        }
    }
  }

  protected override async flush(): Promise<void> {
    const outgoing = this.takeOutgoingSegments()
    if (outgoing.length === 0) return

    await this.oneBot.acquireSendPermit(this.target, this.options.signal)
    const action = this.target.isDirect ? 'send_private_msg' : 'send_group_msg'
    const params: Record<string, unknown> = this.target.isDirect
      ? { user_id: toOneBotNumericOrRawId(this.target.channelId), message: outgoing }
      : {
          group_id: toOneBotNumericOrRawId(this.target.guildId ?? this.target.channelId),
          message: outgoing,
        }

    try {
      const response = await this.oneBot.callAction<OneBotSendMsgResult | null>(
        action,
        params,
        this.options,
      )
      this.oneBot.recordSendSuccess(this.target)
      const messageId =
        response?.message_id !== undefined && response.message_id !== null
          ? String(response.message_id)
          : `async_${randomUUID()}`
      this.results.push(messageId)
    } catch (error: unknown) {
      this.rethrowWithRiskBackoffIfNeeded(error)
    }
  }

  private takeOutgoingSegments(): OneBotSegment[] {
    // QQ rejects bare reply segments without body content; drop orphaned quoteSegment.
    if (this.segments.length === 0) {
      this.quoteSegment = null
      return []
    }
    const payload: OneBotSegment[] = []
    if (this.quoteSegment !== null) {
      payload.push(this.quoteSegment)
      this.quoteSegment = null
    }
    payload.push(...this.segments)
    this.segments.length = 0
    this.bufferedTextChars = 0
    return payload
  }

  private async visitQuote(element: Element<'quote'>): Promise<void> {
    if (this.segments.length > 0) {
      await this.safeFlush()
    }
    this.quoteSegment = { type: 'reply', data: { id: element.attrs.id } }
  }

  private async visitText(content: string): Promise<void> {
    if (content.length === 0) return
    const safeLimit = this.oneBot.capabilities.safeChunkLength
    if (this.bufferedTextChars > 0 && this.bufferedTextChars + content.length > safeLimit) {
      await this.safeFlush()
    }

    const slices = splitTextByChunkLength(content, safeLimit)
    for (let index = 0; index < slices.length; index += 1) {
      const slice = slices[index] ?? ''
      if (index > 0) await this.safeFlush()
      this.segments.push({ type: 'text', data: { text: slice } })
      this.bufferedTextChars += slice.length
    }
  }

  private async visitImage(element: Element<'image'>): Promise<void> {
    const file = await this.oneBot.resolveOutboundMediaSource(element.attrs.src, this.options)
    this.segments.push({ type: 'image', data: { file } })
  }

  private async visitSoloMedia(element: Element<'audio'> | Element<'video'>): Promise<void> {
    // QQ forbids mixing voice/video segments with text or bare reply segments.
    if (this.segments.length > 0) {
      await this.safeFlush()
    }
    this.quoteSegment = null
    const file = await this.oneBot.resolveOutboundMediaSource(element.attrs.src, this.options)
    const segmentType = element.type === ElementType.AUDIO ? 'record' : 'video'
    this.segments.push({ type: segmentType, data: { file } })
    await this.safeFlush()
  }

  private async visitFile(element: Element<'file'>): Promise<void> {
    if (this.segments.length > 0) {
      await this.safeFlush()
    }
    this.quoteSegment = null
    const fileSrc = await this.oneBot.resolveOutboundMediaSource(element.attrs.src, this.options)
    const action = this.target.isDirect ? 'upload_private_file' : 'upload_group_file'
    const params: Record<string, unknown> = this.target.isDirect
      ? {
          user_id: toOneBotNumericOrRawId(this.target.channelId),
          file: fileSrc,
          name: element.attrs.filename,
        }
      : {
          group_id: toOneBotNumericOrRawId(this.target.guildId ?? this.target.channelId),
          file: fileSrc,
          name: element.attrs.filename,
        }

    await this.oneBot.acquireSendPermit(this.target, this.options.signal)
    try {
      const uploaded = await this.oneBot.callAction<{ readonly file_id?: number | string } | null>(
        action,
        params,
        this.options,
      )
      this.oneBot.recordSendSuccess(this.target)
      this.results.push(String(uploaded?.file_id ?? `file_${Date.now()}`))
    } catch (error: unknown) {
      if (this.options.signal?.aborted) throw error
      if (
        ElysiaError.is(error) &&
        (error.code === ProtocolErrorCode.BOT_OFFLINE ||
          error.code === ProtocolErrorCode.RATE_LIMITED)
      ) {
        this.rethrowWithRiskBackoffIfNeeded(error)
      }
      await this.visitText(`[文件: ${element.attrs.filename}] ${element.attrs.src}`)
    }
  }

  private async visitCard(element: Element<'card'>): Promise<void> {
    const headerLines: string[] = []
    if (element.attrs.title) headerLines.push(element.attrs.title)
    if (element.attrs.subtitle) headerLines.push(element.attrs.subtitle)
    if (headerLines.length > 0) {
      await this.visitText(`${headerLines.join('\n')}\n`)
    }
    for (const child of element.children) {
      await this.visit(child)
    }
    if (element.attrs.footer) {
      await this.visitText(`\n${element.attrs.footer}`)
    }
  }

  private rethrowWithRiskBackoffIfNeeded(error: unknown): never {
    if (ElysiaError.is(error) && error.code === ProtocolErrorCode.RATE_LIMITED) {
      const retryAfterMs = this.oneBot.recordRiskControl(this.target)
      throw createProtocolError({
        code: ProtocolErrorCode.RATE_LIMITED,
        message: error.message,
        httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
        retryable: true,
        details: { ...(error.details ?? {}), retryAfterMs },
        cause: error,
      })
    }
    throw error
  }
}

/**
 * First-class OneBot 11 {@link Bot} representing a single QQ account connected over
 * Forward WS, Reverse WS, or HTTP.
 */
export class OneBotBot extends Bot {
  readonly platform = ONEBOT_PLATFORM
  readonly botId: string
  readonly capabilities = ONEBOT_CAPABILITIES

  private readonly rateLimiter: OneBotGuildRateLimiter
  private readonly config: OneBotConfig
  private readonly customFetchFn: FetchLike | undefined
  private transport: OneBotActionTransport | null

  /**
   * Construct a {@link OneBotBot} bound to a plugin {@link Context} and `selfId`.
   *
   * @param ctx - Owning adapter plugin context (with `protocol` injected).
   * @param selfId - Normalized string QQ account ID (`String(self_id)`).
   * @param options - Rate limiter, validated config, initial transport, and optional `fetchFn`.
   */
  constructor(ctx: Context, selfId: string, options: OneBotBotOptions) {
    super(ctx)
    this.botId = selfId
    this.rateLimiter = options.rateLimiter
    this.config = options.config
    this.transport = options.transport ?? null
    this.customFetchFn = options.fetchFn
  }

  /**
   * Hot-swap the underlying action transport (used during reverse WS connection takeovers).
   *
   * @param nextTransport - Active transport or `null` when disconnected.
   */
  setTransport(nextTransport: OneBotActionTransport | null): void {
    this.transport = nextTransport
  }

  /**
   * Execute an arbitrary OneBot 11 API action over the currently attached transport.
   *
   * @param action - OneBot 11 action name (e.g. `'send_group_msg'`, `'get_login_info'`).
   * @param params - Action parameters.
   * @param options - Optional cancellation signal and timeout.
   * @returns Action response `data` payload.
   */
  async callAction<TData = unknown>(
    action: string,
    params: Readonly<Record<string, unknown>> = {},
    options?: CancellableOptions,
  ): Promise<TData> {
    if (this.transport === null) {
      throw createProtocolError({
        code: ProtocolErrorCode.BOT_OFFLINE,
        message: `OneBot ${this.botId} has no active transport`,
        httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
        retryable: true,
        details: { platform: this.platform, botId: this.botId, action },
      })
    }
    return this.transport.callAction<TData>(action, params, {
      signal: options?.signal,
      timeoutMs: options?.timeoutMs ?? this.config.actionTimeoutMs,
    })
  }

  /** Acquire a per-guild rate-limit permit for outbound delivery to `target`. */
  acquireSendPermit(target: ChannelTarget, signal?: AbortSignal): Promise<void> {
    return this.rateLimiter.acquire(resolveRateLimitBucketKey(target), signal)
  }

  /** Trigger exponential risk-control cooldown for `target`'s bucket and return `retryAfterMs`. */
  recordRiskControl(target: ChannelTarget): number {
    return this.rateLimiter.recordRiskControl(resolveRateLimitBucketKey(target))
  }

  /** Reset consecutive risk-control strikes for `target`'s bucket after a healthy send. */
  recordSendSuccess(target: ChannelTarget): void {
    this.rateLimiter.recordSuccess(resolveRateLimitBucketKey(target))
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new OneBotMessageEncoder(this, target, options)
  }

  /** Recall a previously sent message via OneBot 11 `delete_msg`. */
  override async deleteMessage(
    _target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.callAction('delete_msg', { message_id: toOneBotNumericOrRawId(messageId) }, options)
  }

  /** Fetch a single message by ID via OneBot 11 `get_msg`. */
  async getMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<Message> {
    const raw = await this.callAction<OneBotGetMsgResult>(
      'get_msg',
      { message_id: toOneBotNumericOrRawId(messageId) },
      options,
    )
    const elements = oneBotMessageToElements(raw.message ?? '', {
      cardSecurity: this.config.cardSecurity,
    })
    const senderId = String(raw.sender?.user_id ?? '')
    return {
      id: String(raw.message_id ?? messageId),
      elements,
      text: h.toPlainText(elements),
      channel: {
        id: target.channelId,
        type: target.isDirect ? ChannelType.DIRECT : ChannelType.TEXT,
        guildId: target.guildId,
      },
      author: {
        user: {
          id: senderId,
          name: raw.sender?.nickname,
          nick: raw.sender?.card,
          isBot: senderId === this.botId,
        },
        isSelf: senderId === this.botId,
      },
      createdAt: raw.time !== undefined ? raw.time * SECONDS_TO_MS : Date.now(),
    }
  }

  /** Refresh user profile via OneBot 11 `get_login_info` and return a {@link Login} snapshot. */
  async getLogin(options?: CancellableOptions): Promise<Login> {
    const info = await this.callAction<OneBotLoginInfoResult>('get_login_info', {}, options)
    this.setUser({
      id: String(info.user_id ?? this.botId),
      name: info.nickname,
      isBot: true,
    })
    return this.toLogin()
  }

  /**
   * Convert an outbound element `src` into a OneBot-compatible `file` parameter,
   * resolving `internal:media/<token>` assets to `base64://...` automatically.
   *
   * @param src - Element media source URI.
   * @param options - Optional cancellation signal and timeout.
   * @returns Wire-ready OneBot `file` value.
   */
  async resolveOutboundMediaSource(src: string, options?: CancellableOptions): Promise<string> {
    if (!src.startsWith(INTERNAL_MEDIA_URI_PREFIX)) return src
    const resolved = await this.ctx.protocol.resolveMedia(src, options)
    return `${BASE64_URI_PREFIX}${Buffer.from(resolved.data).toString('base64')}`
  }

  /**
   * Download a whitelisted OneBot CDN media URL with strict byte/timeout bounds and
   * store it inside `ctx.protocol` temporary media storage to survive QQ URL expiration.
   *
   * @param rawUrl - Candidate `http://` or `https://` QQ CDN media URL.
   * @param options - Optional filename, MIME override, byte limit, and cancellation options.
   * @returns Opaque `internal:media/<token>` URI.
   */
  async resolveOneBotMedia(
    rawUrl: string,
    options: CancellableOptions & {
      readonly filename?: string
      readonly mime?: string
      readonly maxBytes?: number
    } = {},
  ): Promise<string> {
    const parsedUrl = this.parseAndValidateMediaUrl(rawUrl)
    const requestedMaxBytes =
      options.maxBytes !== undefined
        ? assertPositiveFiniteMediaOption('maxBytes', options.maxBytes)
        : this.config.mediaCache.maxBytes
    const maxBytes = Math.min(requestedMaxBytes, this.config.mediaCache.maxBytes)
    const timeoutMs =
      options.timeoutMs !== undefined
        ? assertPositiveFiniteMediaOption('timeoutMs', options.timeoutMs)
        : this.config.mediaCache.fetchTimeoutMs
    const signal = combineDownloadSignals(options.signal, timeoutMs)

    let bytes: Uint8Array
    let detectedContentType: string | undefined
    if (this.customFetchFn !== undefined) {
      const response = await this.fetchWhitelistedMedia(this.customFetchFn, parsedUrl, signal)
      bytes = await readBoundedResponseBytes(response, maxBytes, signal)
      detectedContentType = response.headers.get('content-type')?.split(';')[0]?.trim()
    } else {
      const pinned = await this.fetchPinnedWhitelistedMedia(parsedUrl, maxBytes, timeoutMs, signal)
      bytes = pinned.body
      detectedContentType = pinned.headers['content-type']?.split(';')[0]?.trim()
    }
    const mime = options.mime ?? detectedContentType ?? DEFAULT_MEDIA_MIME
    const filename = options.filename ?? this.extractFilename(parsedUrl)

    const handle = await this.ctx.protocol.registerMedia(bytes, {
      filename,
      mime,
      ttlMs: this.config.mediaCache.ttlMs,
      maxBytes,
    })
    return handle.uri
  }

  /**
   * When `mediaCache.policy === 'eager-small'`, opportunistically cache whitelisted
   * inbound `image` and `audio` URLs under `eagerThresholdBytes` into `internal:media/`.
   *
   * Failures degrade silently to original URLs so inbound message delivery never drops.
   *
   * @param elements - Normalized inbound elements.
   * @param signal - Optional cancellation signal.
   * @returns Elements with cached media URIs substituted where eligible.
   */
  async cacheInboundMediaIfEager(
    elements: readonly Element[],
    signal?: AbortSignal,
  ): Promise<readonly Element[]> {
    if (this.config.mediaCache.policy !== MediaCachePolicy.EAGER_SMALL) {
      return elements
    }
    const maxEagerBytes = Math.min(
      this.config.mediaCache.eagerThresholdBytes,
      this.config.mediaCache.maxBytes,
    )
    const updated = await Promise.all(
      elements.map((element) => this.tryCacheMediaElement(element, maxEagerBytes, signal)),
    )
    return Object.freeze(updated)
  }

  /**
   * Resolve whitelisted inbound `image` and `audio` URLs into durable `internal:media/<token>`
   * URIs on demand when a downstream consumer (such as `BotAgentFusionService`) actually ingests
   * the message, preventing QQ CDN link expiration without downloading ignored ambient chatter.
   *
   * @param elements - Inbound message elements (typically filtered to media nodes).
   * @param signal - Optional cancellation signal.
   * @returns Elements with resolved `internal:media/` URIs substituted where permitted.
   */
  async resolveInboundMedia(
    elements: readonly Element[],
    signal?: AbortSignal,
  ): Promise<readonly Element[]> {
    if (this.config.mediaCache.policy === MediaCachePolicy.OFF || elements.length === 0) {
      return elements
    }
    const maxBytes = this.config.mediaCache.maxBytes
    const updated = await Promise.all(
      elements.map((element) => this.tryCacheMediaElement(element, maxBytes, signal)),
    )
    return Object.freeze(updated)
  }

  private parseAndValidateMediaUrl(rawUrl: string): URL {
    let parsedUrl: URL
    try {
      parsedUrl = new URL(rawUrl)
    } catch {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_MEDIA_URI,
        message: 'OneBot media URL is malformed',
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_MEDIA_URI,
        message: `OneBot media URL protocol "${parsedUrl.protocol}" is not permitted`,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    if (!isHostInAllowlist(parsedUrl.hostname, this.config.mediaCache.allowedHosts)) {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_MEDIA_URI,
        message: `OneBot media host "${parsedUrl.hostname}" is not in allowedHosts`,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    return parsedUrl
  }

  private async fetchPinnedWhitelistedMedia(
    parsedUrl: URL,
    maxBytes: number,
    timeoutMs: number,
    signal: AbortSignal,
  ) {
    try {
      const response = await fetchWithPinnedSsrfGuard(parsedUrl.href, {
        method: 'GET',
        allowedProtocols: ['http:', 'https:'],
        allowLoopback: false,
        maxRedirects: 0,
        maxResponseBytes: maxBytes,
        timeoutMs,
        signal,
      })
      if (response.status < 200 || response.status >= 300) {
        throw createProtocolError({
          code: ProtocolErrorCode.UPSTREAM_FAILED,
          message: `OneBot media download returned HTTP ${response.status}`,
          httpStatus: HTTP_STATUS_BAD_GATEWAY,
          retryable: response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
          details: { status: response.status },
        })
      }
      return response
    } catch (error: unknown) {
      if (signal.aborted) throw error
      if (error instanceof ElysiaError && error.code === ProtocolErrorCode.UPSTREAM_FAILED) {
        throw error
      }
      if (error instanceof ElysiaError && error.code === SsrfErrorCode.RESPONSE_TOO_LARGE) {
        throw createProtocolError({
          code: ProtocolErrorCode.MEDIA_TOO_LARGE,
          message: `OneBot media payload exceeded limit (${String(maxBytes)} bytes)`,
          httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
        })
      }
      if (
        error instanceof ElysiaError &&
        (error.code === SsrfErrorCode.BLOCKED_IP ||
          error.code === SsrfErrorCode.BLOCKED_HOST ||
          error.code === SsrfErrorCode.INVALID_URL ||
          error.code === SsrfErrorCode.DISALLOWED_PROTOCOL)
      ) {
        throw createProtocolError({
          code: ProtocolErrorCode.INVALID_MEDIA_URI,
          message: `Blocked OneBot media target "${parsedUrl.hostname}": ${error.message}`,
          httpStatus: HTTP_STATUS_BAD_REQUEST,
          cause: error,
        })
      }
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Failed to download OneBot media from ${parsedUrl.hostname}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
        cause: error,
      })
    }
  }

  private async fetchWhitelistedMedia(
    fetchFn: FetchLike,
    parsedUrl: URL,
    signal: AbortSignal,
  ): Promise<Response> {
    let response: Response
    try {
      response = await fetchFn(parsedUrl, { signal, redirect: 'error' })
    } catch (error: unknown) {
      if (signal.aborted) throw error
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Failed to download OneBot media from ${parsedUrl.hostname}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
        cause: error,
      })
    }
    if (!response.ok) {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `OneBot media download returned HTTP ${response.status}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
        details: { status: response.status },
      })
    }
    if (response.url.length > 0) {
      this.parseAndValidateMediaUrl(response.url)
    }
    return response
  }

  private extractFilename(parsedUrl: URL): string {
    const base = path.posix.basename(parsedUrl.pathname)
    return base.length > 0 && base !== '/' ? base : DEFAULT_MEDIA_FILENAME
  }

  private async tryCacheMediaElement(
    element: Element,
    maxEagerBytes: number,
    signal?: AbortSignal,
  ): Promise<Element> {
    if (element.type !== ElementType.IMAGE && element.type !== ElementType.AUDIO) {
      return element
    }
    const rawSrc = (element as Element<'image'> | Element<'audio'>).attrs.src
    if (!rawSrc.startsWith('http://') && !rawSrc.startsWith('https://')) {
      return element
    }
    try {
      const cachedUri = await this.resolveOneBotMedia(rawSrc, { maxBytes: maxEagerBytes, signal })
      if (element.type === ElementType.IMAGE) {
        const { src: _ignored, ...restAttrs } = (element as Element<'image'>).attrs
        return h.image(cachedUri, restAttrs)
      }
      const { src: _ignored, ...restAttrs } = (element as Element<'audio'>).attrs
      return h.audio(cachedUri, restAttrs)
    } catch (error: unknown) {
      this.ctx
        .logger(`adapter:${this.platform}`)
        .debug({ err: error, botId: this.botId }, 'skipped eager media cache for inbound asset')
      return element
    }
  }
}
