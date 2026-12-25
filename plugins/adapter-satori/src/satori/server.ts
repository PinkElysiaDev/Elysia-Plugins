/**
 * Satori v1 federation server (`SatoriServer`) automatically dispatching `POST /v1/:method`
 * from `ProtocolMethods`, pushing monotonic `sn` events over `WS /v1/events` with a bounded
 * 5-minute replay ring buffer, and serving DNS-pinned SSRF-hardened `GET /v1/proxy/:url`.
 */

import { randomUUID } from 'node:crypto'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import type { Duplex } from 'node:stream'
import { type Context, type Disposable, ElysiaError } from '@elysia-ai/kernel'
import {
  type Bot,
  type BotStatusEvent,
  type Channel,
  type ChannelTarget,
  createProtocolError,
  ElementType,
  type Guild,
  type GuildMember,
  h,
  isProtocolMethodName,
  LoginStatus,
  type Message,
  PROTOCOL_EVENT_NAMES,
  ProtocolErrorCode,
  type ProtocolEventName,
  type ProtocolMethodName,
  type ProtocolMethodSpec,
  ProtocolMethods,
  type ResolvedMedia,
  type User,
  validateChannelTarget,
} from '@elysia-ai/protocol'
import WebSocket, { WebSocketServer } from 'ws'
import {
  elysiaChannelToSatoriChannel,
  elysiaGuildToSatoriGuild,
  elysiaMemberToSatoriMember,
  elysiaMessageToSatoriMessage,
  elysiaUserToSatoriUser,
  loginToSatoriLogin,
  parseSatoriXmlToElements,
  protocolEventToSatoriEvent,
  satoriChannelTypeToElysia,
} from './codec.ts'
import {
  decodeWsRawData,
  extractBearerToken,
  isConstantTimeTokenEqual,
  normalizeSatoriBasePath,
} from './shared.ts'
import {
  fetchSatoriProxyWithPinnedGuard,
  filterSafeSatoriProxyUrls,
  type SatoriDnsLookupFn,
  validateSatoriProxyUrl,
} from './ssrf.ts'
import {
  DEFAULT_SATORI_BASE_PATH,
  DEFAULT_SATORI_HOST,
  DEFAULT_SATORI_IDENTIFY_TIMEOUT_MS,
  DEFAULT_SATORI_MAX_BUFFERED_EVENTS,
  DEFAULT_SATORI_MAX_JSON_BODY_BYTES,
  DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES,
  DEFAULT_SATORI_MAX_PROXY_BYTES,
  DEFAULT_SATORI_MAX_WS_BUFFERED_BYTES,
  DEFAULT_SATORI_PORT,
  DEFAULT_SATORI_PROXY_TIMEOUT_MS,
  DEFAULT_SATORI_REPLAY_WINDOW_MS,
  SatoriCloseCode,
  type SatoriEvent,
  SatoriEventType,
  type SatoriFetchLike,
  type SatoriLogin,
  SatoriOpcode,
  type SatoriReadyBody,
  type SatoriSignalFrame,
} from './types.ts'

const LOGGER_SCOPE = 'protocol:satori-server'
const SERVER_EFFECT_LABEL = 'protocol.satori.server'
const V1_API_PREFIX = '/v1/'
const V1_EVENTS_SUFFIX = '/v1/events'
const V1_PROXY_PREFIX = '/v1/proxy/'
const JSON_CONTENT_TYPE = 'application/json; charset=utf-8'
const JSON_MIME_PREFIX = 'application/json'
const MULTIPART_MIME_PREFIX = 'multipart/form-data'
const DEFAULT_BINARY_MIME = 'application/octet-stream'
const DEFAULT_UPLOAD_FILENAME = 'upload.bin'
const LOCAL_HTTP_ORIGIN = 'http://satori.local'
const BOT_KEY_DELIMITER = ':'
const MIN_SERVER_TOKEN_LENGTH = 16
const INTERACTION_TWO_ARG_ARITY = 2
const HEADER_AUTHORIZATION = 'authorization'
const HEADER_X_SATORI_TOKEN = 'x-satori-token'
const HEADER_SATORI_PLATFORM = 'satori-platform'
const HEADER_X_PLATFORM = 'x-platform'
const HEADER_SATORI_USER_ID = 'satori-user-id'
const HEADER_X_SELF_ID = 'x-self-id'
const HTTP_STATUS_OK = 200
const HTTP_STATUS_REDIRECT_MIN = 300
const HTTP_STATUS_REDIRECT_MAX = 400
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_UNSUPPORTED_MEDIA_TYPE = 415
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_NOT_IMPLEMENTED = 501
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const HTTP_UPGRADE_BAD_REQUEST = 'HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'
const HTTP_UPGRADE_NOT_FOUND = 'HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n'
const WS_CLOSE_INTERNAL_ERROR = 1011
const HEADER_NOSNIFF = 'nosniff'
const ENCODED_QUERY_DELIMITER_PATTERN = /%3f/i

const SatoriHttpErrorCode = {
  INVALID_URL: 'SATORI_INVALID_URL',
  NOT_FOUND: 'SATORI_NOT_FOUND',
  METHOD_NOT_ALLOWED: 'SATORI_METHOD_NOT_ALLOWED',
  UNAUTHORIZED: 'SATORI_UNAUTHORIZED',
  METHOD_NOT_FOUND: 'SATORI_METHOD_NOT_FOUND',
  INVALID_HEADERS: 'SATORI_INVALID_HEADERS',
  UNSUPPORTED_MEDIA_TYPE: 'SATORI_UNSUPPORTED_MEDIA_TYPE',
  INVALID_PROXY_URL: 'SATORI_INVALID_PROXY_URL',
} as const

type DirectHandledMethodName =
  | 'login.get'
  | 'upload.create'
  | 'message.create'
  | 'message.update'
  | 'message.delete'

type DynamicProtocolMethodName = Exclude<ProtocolMethodName, DirectHandledMethodName>
type CallableBotMethod = (...args: unknown[]) => unknown

interface DynamicMethodAdapter {
  readonly buildArgs: (
    bot: Bot,
    params: Readonly<Record<string, unknown>>,
    signal: AbortSignal,
    methodFn: CallableBotMethod,
  ) => readonly unknown[]
  readonly normalizeResult: (output: unknown) => unknown
}

interface BufferedSatoriEvent {
  readonly sn: number
  readonly recordedAt: number
  readonly event: SatoriEvent
}

interface SatoriWsClientSession {
  readonly socket: WebSocket
  isAuthenticated: boolean
  lastSentSn: number
  identifyTimer: ReturnType<typeof setTimeout> | null
}

interface ResolvedBotHeaders {
  readonly platform: string
  readonly selfId: string
}

interface SatoriInboundHttpRequest {
  readonly method: string
  readonly url: string | undefined
  readonly getHeader: (name: string) => string | undefined
  readonly readBody: (maxBytes: number) => Promise<Buffer>
  readonly signal: AbortSignal
}

interface SatoriHttpReply {
  readonly statusCode: number
  readonly headers: Readonly<Record<string, string>>
  readonly body: Buffer
}

/**
 * Structural WebSocket upgrade payload accepted by {@link SatoriServer.handleExternalUpgrade}
 * when mounted on an external host such as `WebuiService.registerPublicApp()`.
 */
export interface SatoriExternalUpgradeContext {
  /** Sanitized upgrade HTTP request metadata. */
  readonly request: {
    readonly url?: string
    readonly method?: string
    readonly headers: Readonly<Record<string, string | readonly string[] | undefined>>
  }
  /** Underlying duplex stream for the upgrade handshake. */
  readonly socket: {
    write(chunk: string | Uint8Array): boolean
    end(chunk?: string | Uint8Array): unknown
    destroy(error?: Error): unknown
  }
  /** First packet bytes received after HTTP upgrade headers. */
  readonly head: Uint8Array
  /** Optional pre-parsed request pathname provided by the host router. */
  readonly pathname?: string
}

/**
 * Outcome returned by {@link SatoriEventRingBuffer.replayAfter}.
 */
export interface SatoriReplayResult {
  /** Ordered missed events (`sn > lastSn`), empty when caught up or out of window. */
  readonly events: readonly SatoriEvent[]
  /** `true` when `lastSn` has fallen behind the oldest retained event in the replay window. */
  readonly isGapDetected: boolean
}

/**
 * Constructor options configuring {@link SatoriServer}.
 */
export interface SatoriServerOptions {
  /** Bind address (defaults to `'127.0.0.1'`). */
  readonly host?: string
  /** Bind TCP port (`0` requests an ephemeral OS port; defaults to `5500`). */
  readonly port?: number
  /** Optional route prefix before `/v1/*` (defaults to `''`). */
  readonly basePath?: string
  /** Static Bearer authentication token (>= 16 chars) required on HTTP and WS `IDENTIFY`. */
  readonly token?: string
  /** Optional dynamic secret resolver invoked per request/identify (preferred over static `token`). */
  readonly resolveToken?: () => string | undefined
  /** Maximum retention duration for event replay in milliseconds (defaults to `300_000`). */
  readonly replayWindowMs?: number
  /** Maximum number of events held in the replay ring (defaults to `5_000`). */
  readonly maxBufferedEvents?: number
  /** Maximum JSON body size for `POST /v1/:method` in bytes (defaults to `1 MiB`). */
  readonly maxJsonBodyBytes?: number
  /** Maximum multipart upload body size for `POST /v1/upload.create` in bytes (defaults to `16 MiB`). */
  readonly maxMultipartBodyBytes?: number
  /** Explicit URL prefixes permitted by `GET /v1/proxy/:url` in addition to online bot `proxyUrls`. */
  readonly proxyUrlAllowlist?: readonly string[]
  /** Maximum response bytes forwarded by `GET /v1/proxy/:url` (defaults to `32 MiB`). */
  readonly maxProxyBytes?: number
  /** Upstream fetch timeout for `GET /v1/proxy/:url` in milliseconds (defaults to `15_000`). */
  readonly proxyTimeoutMs?: number
  /** Slow-consumer `ws.bufferedAmount` threshold in bytes (defaults to `4 MiB`). */
  readonly maxWsBufferedBytes?: number
  /** Timeout awaiting initial `IDENTIFY` after WS upgrade in milliseconds (defaults to `10_000`). */
  readonly identifyTimeoutMs?: number
  /** Optional predicate selecting which bots/events are exposed through this server. */
  readonly botFilter?: (platform: string, botId: string) => boolean
  /** Optional injectable DNS resolver for deterministic SSRF testing. */
  readonly dnsLookup?: SatoriDnsLookupFn
  /** Optional injectable `fetch` implementation for deterministic proxy testing. */
  readonly fetchFn?: SatoriFetchLike
  /** Optional injectable clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Bounded time- and capacity-windowed Satori event ring buffer powering `IDENTIFY(sn)` replay.
 */
export class SatoriEventRingBuffer {
  private readonly replayWindowMs: number
  private readonly maxBufferedEvents: number
  private readonly now: () => number
  private readonly streamIdValue: string
  private readonly entries: BufferedSatoriEvent[] = []
  private sequence = 0

  /**
   * Construct a {@link SatoriEventRingBuffer}.
   *
   * @param options - Retention window, max capacity, optional stream identifier, and clock.
   */
  constructor(
    options: {
      readonly replayWindowMs?: number
      readonly maxBufferedEvents?: number
      readonly now?: () => number
      readonly streamId?: string
    } = {},
  ) {
    this.replayWindowMs = options.replayWindowMs ?? DEFAULT_SATORI_REPLAY_WINDOW_MS
    this.maxBufferedEvents = options.maxBufferedEvents ?? DEFAULT_SATORI_MAX_BUFFERED_EVENTS
    this.now = options.now ?? (() => Date.now())
    this.streamIdValue = options.streamId ?? randomUUID()
  }

  /** Unique identifier representing this monotonic sequence stream instance. */
  get streamId(): string {
    return this.streamIdValue
  }

  /** Latest monotonic sequence number assigned (`0` before any event is recorded). */
  get latestSn(): number {
    return this.sequence
  }

  /** Number of non-expired events currently retained in memory. */
  get size(): number {
    this.pruneExpired()
    return this.entries.length
  }

  /**
   * Atomically allocate the next monotonic `sn`, build the event, and append it to the ring.
   *
   * @param buildEvent - Factory receiving the newly allocated `sn`.
   * @returns Newly recorded {@link SatoriEvent}.
   */
  append(buildEvent: (sn: number) => SatoriEvent): SatoriEvent {
    this.sequence += 1
    const event = buildEvent(this.sequence)
    this.entries.push({ sn: event.sn, recordedAt: this.now(), event })
    this.pruneExpired()
    return event
  }

  /**
   * Collect all retained events strictly newer than `lastSn` in ascending `sn` order.
   *
   * Reports `isGapDetected: true` with an empty event list when `lastSn` has fallen
   * outside the retention window or capacity bound. When `lastSn` is ahead of this
   * server's monotonic counter (client reconnected after a server restart), reports
   * `isGapDetected: true` alongside all currently buffered events so the new stream
   * can be delivered without silent drops.
   *
   * @param lastSn - Last sequence number processed by the reconnecting client.
   * @returns Ordered {@link SatoriReplayResult}.
   */
  replayAfter(lastSn: number): SatoriReplayResult {
    this.pruneExpired()
    if (lastSn > this.sequence) {
      return Object.freeze({
        events: Object.freeze(this.entries.map((entry) => entry.event)),
        isGapDetected: true,
      })
    }
    if (lastSn === this.sequence) {
      return Object.freeze({ events: Object.freeze([]), isGapDetected: false })
    }
    const oldest = this.entries[0]
    if (oldest === undefined || lastSn < oldest.sn - 1) {
      return Object.freeze({ events: Object.freeze([]), isGapDetected: true })
    }
    const missed = this.entries.filter((entry) => entry.sn > lastSn).map((entry) => entry.event)
    return Object.freeze({ events: Object.freeze(missed), isGapDetected: false })
  }

  /** Remove all buffered entries while preserving the monotonic `sequence` counter. */
  clear(): void {
    this.entries.length = 0
  }

  private pruneExpired(): void {
    const cutoff = this.now() - this.replayWindowMs
    let removeCount = 0
    while (removeCount < this.entries.length) {
      const entry = this.entries[removeCount]
      const isExpired = entry !== undefined && entry.recordedAt < cutoff
      const isOverCapacity = this.entries.length - removeCount > this.maxBufferedEvents
      if (!isExpired && !isOverCapacity) break
      removeCount += 1
    }
    if (removeCount > 0) {
      this.entries.splice(0, removeCount)
    }
  }
}

function isPlainRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function readSingleNodeHeader(request: IncomingMessage, name: string): string | undefined {
  const value = request.headers[name]
  if (typeof value === 'string') return value
  if (Array.isArray(value)) return value[0]
  return undefined
}

function buildBinaryReply(contentType: string, bytes: Uint8Array): SatoriHttpReply {
  const payload = Buffer.from(bytes)
  return {
    statusCode: HTTP_STATUS_OK,
    headers: {
      'content-type': contentType,
      'content-length': String(payload.byteLength),
      'x-content-type-options': HEADER_NOSNIFF,
    },
    body: payload,
  }
}

function buildJsonReply(statusCode: number, body: unknown): SatoriHttpReply {
  const payload = Buffer.from(JSON.stringify(body), 'utf8')
  return {
    statusCode,
    headers: {
      'content-type': JSON_CONTENT_TYPE,
      'content-length': String(payload.byteLength),
      'x-content-type-options': HEADER_NOSNIFF,
    },
    body: payload,
  }
}

function buildErrorReply(statusCode: number, code: string, message: string): SatoriHttpReply {
  return buildJsonReply(statusCode, { code, message })
}

function buildUpstreamStatusErrorReply(status: number): SatoriHttpReply {
  return buildErrorReply(
    HTTP_STATUS_BAD_GATEWAY,
    ProtocolErrorCode.UPSTREAM_FAILED,
    `Upstream media server returned HTTP ${status}`,
  )
}

function clearIdentifyTimer(session: SatoriWsClientSession): void {
  if (session.identifyTimer !== null) {
    clearTimeout(session.identifyTimer)
    session.identifyTimer = null
  }
}

function writeReplyToNodeResponse(response: ServerResponse, reply: SatoriHttpReply): void {
  if (response.writableEnded) return
  response.writeHead(reply.statusCode, reply.headers)
  response.end(reply.body)
}

function extractRequestAuthToken(
  getHeader: (name: string) => string | undefined,
): string | undefined {
  const bearer = extractBearerToken(getHeader(HEADER_AUTHORIZATION))
  if (bearer !== undefined) return bearer
  const directHeader = getHeader(HEADER_X_SATORI_TOKEN)?.trim()
  return directHeader && directHeader.length > 0 ? directHeader : undefined
}

function resolveBotRoutingHeaders(
  getHeader: (name: string) => string | undefined,
): ResolvedBotHeaders | string {
  const satoriPlatform = getHeader(HEADER_SATORI_PLATFORM)?.trim()
  const legacyPlatform = getHeader(HEADER_X_PLATFORM)?.trim()
  if (
    satoriPlatform !== undefined &&
    legacyPlatform !== undefined &&
    satoriPlatform !== legacyPlatform
  ) {
    return 'Conflicting Satori-Platform and X-Platform headers'
  }
  const satoriUserId = getHeader(HEADER_SATORI_USER_ID)?.trim()
  const legacySelfId = getHeader(HEADER_X_SELF_ID)?.trim()
  if (satoriUserId !== undefined && legacySelfId !== undefined && satoriUserId !== legacySelfId) {
    return 'Conflicting Satori-User-ID and X-Self-ID headers'
  }
  const platform = satoriPlatform || legacyPlatform
  const selfId = satoriUserId || legacySelfId
  if (!platform || !selfId) {
    return 'Missing required X-Platform/Satori-Platform or X-Self-ID/Satori-User-ID headers'
  }
  return { platform, selfId }
}

function createBodyTooLargeError(maxBytes: number): ElysiaError {
  return createProtocolError({
    code: ProtocolErrorCode.MEDIA_TOO_LARGE,
    message: `Request body exceeds ${maxBytes} bytes`,
    httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
  })
}

function readNodeRequestBodyWithLimit(request: IncomingMessage, maxBytes: number): Promise<Buffer> {
  const declaredLength = Number(readSingleNodeHeader(request, 'content-length') ?? '0')
  if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
    return Promise.reject(createBodyTooLargeError(maxBytes))
  }
  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = []
    let totalBytes = 0
    let isSettled = false
    const rejectOnce = (error: Error): void => {
      if (isSettled) return
      isSettled = true
      reject(error)
    }
    request.on('data', (chunk: Buffer) => {
      if (isSettled) return
      totalBytes += chunk.byteLength
      if (totalBytes > maxBytes) {
        request.resume()
        rejectOnce(createBodyTooLargeError(maxBytes))
        return
      }
      chunks.push(chunk)
    })
    request.on('end', () => {
      if (isSettled) return
      isSettled = true
      resolve(Buffer.concat(chunks, totalBytes))
    })
    request.on('error', (error) => rejectOnce(error))
  })
}

async function readReadableStreamWithLimit(
  stream: ReadableStream<Uint8Array>,
  maxBytes: number,
  cancelReason: string,
  createLimitError: () => Error,
  signal?: AbortSignal,
): Promise<{ readonly chunks: readonly Uint8Array[]; readonly totalBytes: number }> {
  const reader = stream.getReader()
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  try {
    while (true) {
      signal?.throwIfAborted()
      const { done, value } = await reader.read()
      if (done) break
      totalBytes += value.byteLength
      if (totalBytes > maxBytes) {
        await reader.cancel(cancelReason)
        throw createLimitError()
      }
      chunks.push(value)
    }
  } finally {
    reader.releaseLock()
  }
  return { chunks, totalBytes }
}

async function readWebRequestBodyWithLimit(request: Request, maxBytes: number): Promise<Buffer> {
  const declaredLength = Number(request.headers.get('content-length') ?? '0')
  if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
    throw createBodyTooLargeError(maxBytes)
  }
  if (request.body === null) return Buffer.alloc(0)
  const { chunks, totalBytes } = await readReadableStreamWithLimit(
    request.body,
    maxBytes,
    'request body size limit exceeded',
    () => createBodyTooLargeError(maxBytes),
  )
  return Buffer.concat(chunks, totalBytes)
}

function parseJsonObjectBody(rawBody: Buffer): Record<string, unknown> {
  const text = rawBody.toString('utf8').trim()
  if (text.length === 0) return {}
  let parsed: unknown
  try {
    parsed = JSON.parse(text) as unknown
  } catch {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_ELEMENT,
      message: 'Malformed JSON request body',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  if (!isPlainRecord(parsed)) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_ELEMENT,
      message: 'Request body must be a JSON object',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  return parsed as Record<string, unknown>
}

function readRequiredStringParam(params: Readonly<Record<string, unknown>>, key: string): string {
  const value = params[key]
  if (typeof value !== 'string' || value.length === 0) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_TARGET,
      message: `Missing required string parameter "${key}"`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  return value
}

function readOptionalStringParam(
  params: Readonly<Record<string, unknown>>,
  key: string,
): string | undefined {
  const value = params[key]
  return typeof value === 'string' && value.length > 0 ? value : undefined
}

function readOptionalNumberParam(
  params: Readonly<Record<string, unknown>>,
  key: string,
): number | undefined {
  const value = params[key]
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined
}

function readOptionalOneOfStringParam(
  params: Readonly<Record<string, unknown>>,
  keys: readonly string[],
): string | undefined {
  for (const key of keys) {
    const value = readOptionalStringParam(params, key)
    if (value !== undefined) return value
  }
  return undefined
}

function readRequiredOneOfStringParam(
  params: Readonly<Record<string, unknown>>,
  keys: readonly string[],
): string {
  const value = readOptionalOneOfStringParam(params, keys)
  if (value !== undefined) return value
  throw createProtocolError({
    code: ProtocolErrorCode.INVALID_TARGET,
    message: `Missing required string parameter (${keys.join(' or ')})`,
    httpStatus: HTTP_STATUS_BAD_REQUEST,
  })
}

function buildTargetFromParams(
  platform: string,
  selfId: string,
  params: Readonly<Record<string, unknown>>,
): ChannelTarget {
  const channelId = readRequiredStringParam(params, 'channel_id')
  const isDirect = params.is_direct === true
  const rawGuildId = readOptionalStringParam(params, 'guild_id')
  const threadId = readOptionalStringParam(params, 'thread_id')
  return validateChannelTarget({
    platform,
    botId: selfId,
    channelId,
    ...(isDirect || rawGuildId === undefined ? {} : { guildId: rawGuildId }),
    ...(threadId !== undefined ? { threadId } : {}),
    isDirect,
  })
}

function buildCursorOptions(
  params: Readonly<Record<string, unknown>>,
  signal: AbortSignal,
): Readonly<Record<string, unknown>> {
  const next = readOptionalStringParam(params, 'next')
  const limit = readOptionalNumberParam(params, 'limit')
  return {
    signal,
    ...(next !== undefined ? { next } : {}),
    ...(limit !== undefined ? { limit } : {}),
  }
}

function buildMessageListOptions(
  params: Readonly<Record<string, unknown>>,
  signal: AbortSignal,
): Readonly<Record<string, unknown>> {
  const direction = readOptionalStringParam(params, 'direction')
  const order = readOptionalStringParam(params, 'order')
  return {
    ...buildCursorOptions(params, signal),
    ...(direction !== undefined ? { direction } : {}),
    ...(order !== undefined ? { order } : {}),
  }
}

function buildChannelCreateArgs(
  params: Readonly<Record<string, unknown>>,
  signal: AbortSignal,
): readonly unknown[] {
  const channelData = isPlainRecord(params.data) ? params.data : {}
  const parentId =
    readOptionalOneOfStringParam(params, ['channel_id', 'parent_id']) ??
    readOptionalStringParam(channelData, 'parent_id') ??
    readOptionalStringParam(params, 'guild_id')
  if (parentId === undefined) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_TARGET,
      message: 'channel.create requires channel_id, parent_id, or guild_id',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  const name =
    readOptionalStringParam(channelData, 'name') ?? readOptionalStringParam(params, 'name')
  if (name === undefined) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_TARGET,
      message: 'channel.create requires a non-empty channel name',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  const messageId =
    readOptionalStringParam(params, 'message_id') ??
    readOptionalStringParam(channelData, 'message_id')
  const rawType = channelData.type ?? params.type
  const type =
    typeof rawType === 'number' || typeof rawType === 'string'
      ? satoriChannelTypeToElysia(rawType)
      : undefined
  return [
    parentId,
    {
      name,
      ...(messageId !== undefined ? { messageId } : {}),
      ...(type !== undefined ? { type } : {}),
    },
    { signal },
  ]
}

function buildChannelUpdateData(
  params: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  const updatePayload = isPlainRecord(params.data) ? params.data : params
  const name = readOptionalStringParam(updatePayload, 'name')
  const topic = readOptionalStringParam(updatePayload, 'topic')
  const parentId = readOptionalStringParam(updatePayload, 'parent_id')
  return {
    ...(name !== undefined ? { name } : {}),
    ...(topic !== undefined ? { topic } : {}),
    ...(parentId !== undefined ? { parentId } : {}),
  }
}

function parseInteractionReplyContent(rawContent: unknown): string | readonly unknown[] {
  const xml = typeof rawContent === 'string' ? rawContent : ''
  const elements = parseSatoriXmlToElements(xml)
  if (elements.every((element) => element.type === ElementType.TEXT)) {
    return h.toPlainText(elements)
  }
  return elements
}

function buildInteractionReplyOptions(
  params: Readonly<Record<string, unknown>>,
  signal: AbortSignal,
): Readonly<Record<string, unknown>> {
  const interactionToken = readOptionalOneOfStringParam(params, ['interaction_token', 'token'])
  const toastType = readOptionalStringParam(params, 'toast_type')
  const isEphemeral = params.ephemeral === true || params.is_ephemeral === true
  const shouldShowAlert = params.show_alert === true || params.should_show_alert === true
  return {
    signal,
    ...(interactionToken !== undefined ? { interactionToken } : {}),
    ...(toastType !== undefined ? { toastType } : {}),
    ...(isEphemeral ? { isEphemeral: true } : {}),
    ...(shouldShowAlert ? { shouldShowAlert: true } : {}),
  }
}

function buildInteractionUpdateArgs(
  bot: Bot,
  params: Readonly<Record<string, unknown>>,
  signal: AbortSignal,
  methodFn: CallableBotMethod,
): readonly unknown[] {
  const content = typeof params.content === 'string' ? params.content : ''
  const elements = parseSatoriXmlToElements(content)
  const interactionId = readOptionalOneOfStringParam(params, ['interaction_id', 'id'])
  const hasChannelTarget =
    readOptionalStringParam(params, 'channel_id') !== undefined &&
    readOptionalStringParam(params, 'message_id') !== undefined
  const shouldUseInteractionId =
    interactionId !== undefined &&
    (!hasChannelTarget || methodFn.length <= INTERACTION_TWO_ARG_ARITY)

  if (shouldUseInteractionId) {
    const interactionToken = readOptionalOneOfStringParam(params, ['interaction_token', 'token'])
    return [
      interactionId,
      elements,
      { signal, ...(interactionToken !== undefined ? { interactionToken } : {}) },
    ]
  }
  const target = buildTargetFromParams(bot.platform, bot.botId, params)
  const messageId = readRequiredStringParam(params, 'message_id')
  return [target, messageId, elements, { signal }]
}

function normalizeSatoriMessageOutput(output: unknown): unknown {
  if (isPlainRecord(output) && Array.isArray(output.elements)) {
    return elysiaMessageToSatoriMessage(output as unknown as Message)
  }
  return output ?? {}
}

function normalizeSatoriChannelOutput(output: unknown): unknown {
  if (isPlainRecord(output) && typeof output.type === 'string') {
    return elysiaChannelToSatoriChannel(output as unknown as Channel)
  }
  return output ?? {}
}

function normalizeSatoriGuildOutput(output: unknown): unknown {
  if (isPlainRecord(output) && typeof output.id === 'string') {
    return elysiaGuildToSatoriGuild(output as unknown as Guild)
  }
  return output ?? {}
}

function normalizeSatoriUserOutput(output: unknown): unknown {
  if (isPlainRecord(output) && typeof output.isBot === 'boolean') {
    return elysiaUserToSatoriUser(output as unknown as User)
  }
  return output ?? {}
}

function normalizeSatoriMemberOutput(output: unknown): unknown {
  if (!isPlainRecord(output)) return output ?? {}
  const hasCamelFields =
    'joinedAt' in output || (isPlainRecord(output.user) && typeof output.user.isBot === 'boolean')
  if (hasCamelFields) {
    return elysiaMemberToSatoriMember(output as unknown as GuildMember)
  }
  return output
}

function normalizeSatoriPageOutput(
  output: unknown,
  mapEntry: (entry: unknown) => unknown,
): unknown {
  if (Array.isArray(output)) {
    return { data: output.map(mapEntry) }
  }
  if (!isPlainRecord(output)) return output ?? { data: [] }
  if (Array.isArray(output.data)) {
    const next = typeof output.next === 'string' ? output.next : undefined
    return { data: output.data.map(mapEntry), ...(next !== undefined ? { next } : {}) }
  }
  if (Array.isArray(output.items)) {
    const next = typeof output.nextCursor === 'string' ? output.nextCursor : undefined
    return { data: output.items.map(mapEntry), ...(next !== undefined ? { next } : {}) }
  }
  return output
}

function normalizeVoidOrValue(output: unknown): unknown {
  return output ?? {}
}

const DYNAMIC_METHOD_ADAPTERS: Readonly<Record<DynamicProtocolMethodName, DynamicMethodAdapter>> = {
  'message.get': {
    buildArgs: (bot, params, signal) => [
      buildTargetFromParams(bot.platform, bot.botId, params),
      readRequiredStringParam(params, 'message_id'),
      { signal },
    ],
    normalizeResult: normalizeSatoriMessageOutput,
  },
  'message.list': {
    buildArgs: (bot, params, signal) => [
      buildTargetFromParams(bot.platform, bot.botId, params),
      buildMessageListOptions(params, signal),
    ],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, normalizeSatoriMessageOutput),
  },
  'channel.get': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'channel_id'),
      { signal },
    ],
    normalizeResult: normalizeSatoriChannelOutput,
  },
  'channel.list': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      buildCursorOptions(params, signal),
    ],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, normalizeSatoriChannelOutput),
  },
  'channel.create': {
    buildArgs: (_bot, params, signal) => buildChannelCreateArgs(params, signal),
    normalizeResult: normalizeSatoriChannelOutput,
  },
  'channel.update': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'channel_id'),
      buildChannelUpdateData(params),
      { signal },
    ],
    normalizeResult: normalizeSatoriChannelOutput,
  },
  'channel.delete': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'channel_id'),
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'channel.mute': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'channel_id'),
      readOptionalNumberParam(params, 'duration') ?? 0,
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'guild.get': {
    buildArgs: (_bot, params, signal) => [readRequiredStringParam(params, 'guild_id'), { signal }],
    normalizeResult: normalizeSatoriGuildOutput,
  },
  'guild.list': {
    buildArgs: (_bot, params, signal) => [buildCursorOptions(params, signal)],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, normalizeSatoriGuildOutput),
  },
  'guild.member.get': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      readRequiredStringParam(params, 'user_id'),
      { signal },
    ],
    normalizeResult: normalizeSatoriMemberOutput,
  },
  'guild.member.list': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      buildCursorOptions(params, signal),
    ],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, normalizeSatoriMemberOutput),
  },
  'guild.member.kick': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      readRequiredStringParam(params, 'user_id'),
      params.permanent === true,
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'guild.member.mute': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      readRequiredStringParam(params, 'user_id'),
      readOptionalNumberParam(params, 'duration') ?? 0,
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'guild.member.nick': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      readRequiredStringParam(params, 'user_id'),
      typeof params.nick === 'string' ? params.nick : '',
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'guild.role.list': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      buildCursorOptions(params, signal),
    ],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, (role) => role),
  },
  'guild.role.set': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      readRequiredStringParam(params, 'user_id'),
      readRequiredStringParam(params, 'role_id'),
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'guild.role.unset': {
    buildArgs: (_bot, params, signal) => [
      readRequiredStringParam(params, 'guild_id'),
      readRequiredStringParam(params, 'user_id'),
      readRequiredStringParam(params, 'role_id'),
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'reaction.create': {
    buildArgs: (bot, params, signal) => [
      buildTargetFromParams(bot.platform, bot.botId, params),
      readRequiredStringParam(params, 'message_id'),
      readRequiredStringParam(params, 'emoji'),
      { signal },
    ],
    normalizeResult: (output) => (typeof output === 'string' ? { id: output } : (output ?? {})),
  },
  'reaction.delete': {
    buildArgs: (bot, params, signal) => {
      const userId = readOptionalStringParam(params, 'user_id')
      return [
        buildTargetFromParams(bot.platform, bot.botId, params),
        readRequiredStringParam(params, 'message_id'),
        readOptionalOneOfStringParam(params, ['emoji', 'reaction_id']),
        { signal, ...(userId !== undefined ? { userId } : {}) },
      ]
    },
    normalizeResult: normalizeVoidOrValue,
  },
  'reaction.list': {
    buildArgs: (bot, params, signal) => [
      buildTargetFromParams(bot.platform, bot.botId, params),
      readRequiredStringParam(params, 'message_id'),
      readRequiredStringParam(params, 'emoji'),
      buildCursorOptions(params, signal),
    ],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, normalizeSatoriUserOutput),
  },
  'interaction.reply': {
    buildArgs: (_bot, params, signal) => [
      readRequiredOneOfStringParam(params, ['interaction_id', 'id']),
      parseInteractionReplyContent(params.content),
      buildInteractionReplyOptions(params, signal),
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'interaction.update': {
    buildArgs: buildInteractionUpdateArgs,
    normalizeResult: normalizeVoidOrValue,
  },
  'user.get': {
    buildArgs: (_bot, params, signal) => [readRequiredStringParam(params, 'user_id'), { signal }],
    normalizeResult: normalizeSatoriUserOutput,
  },
  'friend.list': {
    buildArgs: (_bot, params, signal) => [buildCursorOptions(params, signal)],
    normalizeResult: (output) => normalizeSatoriPageOutput(output, normalizeSatoriUserOutput),
  },
  'friend.approve': {
    buildArgs: (_bot, params, signal) => [
      readRequiredOneOfStringParam(params, ['message_id', 'request_id']),
      params.approve === true,
      readOptionalStringParam(params, 'comment'),
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
  'guild.member.approve': {
    buildArgs: (_bot, params, signal) => [
      readRequiredOneOfStringParam(params, ['message_id', 'request_id']),
      params.approve === true,
      readOptionalStringParam(params, 'comment'),
      { signal },
    ],
    normalizeResult: normalizeVoidOrValue,
  },
}

function isSatoriPassthroughBot(bot: Bot): bot is Bot & {
  callMethod(
    method: ProtocolMethodName,
    params: Readonly<Record<string, unknown>>,
    options?: { readonly signal?: AbortSignal },
  ): Promise<unknown>
} {
  const candidate = bot as unknown as Record<string, unknown>
  return (
    typeof candidate.callMethod === 'function' &&
    typeof candidate.remotePlatform === 'string' &&
    typeof candidate.remoteSelfId === 'string'
  )
}

function createProxyTooLargeError(maxBytes: number): ElysiaError {
  return createProtocolError({
    code: ProtocolErrorCode.MEDIA_TOO_LARGE,
    message: `Proxied response exceeds ${maxBytes} bytes`,
    httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
  })
}

function mergeByteChunks(chunks: readonly Uint8Array[], totalBytes: number): Uint8Array {
  const merged = new Uint8Array(totalBytes)
  let offset = 0
  for (const chunk of chunks) {
    merged.set(chunk, offset)
    offset += chunk.byteLength
  }
  return merged
}

async function readProxyResponseBytes(
  upstream: Response,
  maxBytes: number,
  signal: AbortSignal,
): Promise<Uint8Array> {
  const declaredLength = Number(upstream.headers.get('content-length') ?? '0')
  if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
    await upstream.body?.cancel()
    throw createProxyTooLargeError(maxBytes)
  }
  if (upstream.body === null) {
    const bytes = new Uint8Array(await upstream.arrayBuffer())
    if (bytes.byteLength > maxBytes) throw createProxyTooLargeError(maxBytes)
    return bytes
  }
  const { chunks, totalBytes } = await readReadableStreamWithLimit(
    upstream.body,
    maxBytes,
    'proxy response size limit exceeded',
    () => createProxyTooLargeError(maxBytes),
    signal,
  )
  return mergeByteChunks(chunks, totalBytes)
}

function parseRequestUrlSafely(rawUrl: string | undefined): URL | null {
  try {
    return new URL(rawUrl ?? '/', LOCAL_HTTP_ORIGIN)
  } catch {
    return null
  }
}

async function parseMultipartUploadParts(
  contentType: string,
  rawBody: Buffer,
): Promise<readonly ResolvedMedia[]> {
  const syntheticRequest = new Request(LOCAL_HTTP_ORIGIN, {
    method: 'POST',
    headers: { 'content-type': contentType },
    body: new Uint8Array(rawBody),
  })
  const formData = await syntheticRequest.formData()
  const uploads: ResolvedMedia[] = []
  for (const [, value] of formData.entries()) {
    if (typeof value === 'string') continue
    const fileBytes = new Uint8Array(await value.arrayBuffer())
    const filename =
      'name' in value && typeof value.name === 'string' && value.name.length > 0
        ? value.name
        : DEFAULT_UPLOAD_FILENAME
    uploads.push({
      data: fileBytes,
      mime: value.type || DEFAULT_BINARY_MIME,
      filename,
    })
  }
  return uploads
}

function formatBotKey(platform: string, botId: string): string {
  return `${encodeURIComponent(platform)}${BOT_KEY_DELIMITER}${encodeURIComponent(botId)}`
}

function stripMountBasePath(pathname: string, mountBasePath: string): string {
  const normalizedMount = normalizeSatoriBasePath(mountBasePath)
  if (normalizedMount.length === 0) return pathname
  if (pathname === normalizedMount) return '/'
  if (pathname.startsWith(`${normalizedMount}/`)) {
    return pathname.slice(normalizedMount.length)
  }
  return pathname
}

/**
 * Built-in Satori v1 bidirectional federation server backed by `ctx.protocol`.
 */
export class SatoriServer {
  private readonly ctx: Context
  private readonly host: string
  private readonly port: number
  private readonly basePath: string
  private readonly resolveToken: () => string | undefined
  private readonly maxJsonBodyBytes: number
  private readonly maxMultipartBodyBytes: number
  private readonly proxyUrlAllowlist: readonly string[]
  private readonly maxProxyBytes: number
  private readonly proxyTimeoutMs: number
  private readonly maxWsBufferedBytes: number
  private readonly identifyTimeoutMs: number
  private readonly botFilter: ((platform: string, botId: string) => boolean) | undefined
  private readonly dnsLookup: SatoriDnsLookupFn | undefined
  private readonly fetchFn: SatoriFetchLike | undefined
  private readonly ringBuffer: SatoriEventRingBuffer
  private readonly clients = new Set<SatoriWsClientSession>()
  private readonly knownBotKeys = new Set<string>()
  private readonly eventDisposers: Disposable[] = []
  private httpServer: Server | null = null
  private wss: WebSocketServer | null = null
  private detachAbort: (() => void) | null = null
  private isEffectBound = false
  private stopPromise: Promise<void> | null = null
  private isStopped = false

  /**
   * Construct a {@link SatoriServer} attached to a Cordis {@link Context} with `ctx.protocol`.
   *
   * @param ctx - Owning service or plugin context.
   * @param options - Listener, authentication, replay buffer, and SSRF proxy configuration.
   */
  constructor(ctx: Context, options: SatoriServerOptions) {
    const staticToken = options.token?.trim()
    if (
      options.resolveToken === undefined &&
      (!staticToken || staticToken.length < MIN_SERVER_TOKEN_LENGTH)
    ) {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_TARGET,
        message: `SatoriServer requires an authentication token of at least ${MIN_SERVER_TOKEN_LENGTH} characters or resolveToken callback`,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    this.ctx = ctx
    this.host = options.host ?? DEFAULT_SATORI_HOST
    this.port = options.port ?? DEFAULT_SATORI_PORT
    this.basePath = normalizeSatoriBasePath(options.basePath ?? DEFAULT_SATORI_BASE_PATH)
    this.resolveToken = options.resolveToken ?? (() => staticToken)
    this.maxJsonBodyBytes = options.maxJsonBodyBytes ?? DEFAULT_SATORI_MAX_JSON_BODY_BYTES
    this.maxMultipartBodyBytes =
      options.maxMultipartBodyBytes ?? DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES
    this.proxyUrlAllowlist = filterSafeSatoriProxyUrls(options.proxyUrlAllowlist ?? [])
    this.maxProxyBytes = options.maxProxyBytes ?? DEFAULT_SATORI_MAX_PROXY_BYTES
    this.proxyTimeoutMs = options.proxyTimeoutMs ?? DEFAULT_SATORI_PROXY_TIMEOUT_MS
    this.maxWsBufferedBytes = options.maxWsBufferedBytes ?? DEFAULT_SATORI_MAX_WS_BUFFERED_BYTES
    this.identifyTimeoutMs = options.identifyTimeoutMs ?? DEFAULT_SATORI_IDENTIFY_TIMEOUT_MS
    this.botFilter = options.botFilter
    this.dnsLookup = options.dnsLookup
    this.fetchFn = options.fetchFn
    this.ringBuffer = new SatoriEventRingBuffer({
      replayWindowMs: options.replayWindowMs,
      maxBufferedEvents: options.maxBufferedEvents,
      now: options.now,
    })
  }

  /** Actual TCP port bound by the standalone HTTP/WS listener, or `null` when stopped/attached. */
  get listeningPort(): number | null {
    const address = this.httpServer?.address()
    if (address === null || address === undefined || typeof address === 'string') return null
    return (address as AddressInfo).port
  }

  /** Full HTTP base URL (`http://<host>:<port><basePath>`) when listening, or `null`. */
  get endpointUrl(): string | null {
    const port = this.listeningPort
    if (port === null) return null
    const hostSegment = this.host.includes(':') ? `[${this.host}]` : this.host
    return `http://${hostSegment}:${port}${this.basePath}`
  }

  /** Latest monotonic sequence number assigned to any emitted Satori event. */
  get latestSn(): number {
    return this.ringBuffer.latestSn
  }

  /** Number of currently connected WebSocket clients (authenticated and pending identify). */
  get activeClientCount(): number {
    return this.clients.size
  }

  /**
   * Bind the standalone HTTP/WS listener (supporting dynamic port `0`), subscribe explicitly
   * to all 7 `PROTOCOL_EVENT_NAMES`, and register automatic `ctx.effect` teardown.
   *
   * @param signal - Optional external lifecycle abort signal.
   */
  async start(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted || this.httpServer !== null || this.wss !== null) return
    this.initializeRuntimeState(signal)

    const wss = new WebSocketServer({ noServer: true })
    const server = createServer((request, response) => {
      void this.handleNodeHttpRequest(request, response).catch((error: unknown) => {
        writeReplyToNodeResponse(response, this.buildDispatchErrorReply(error))
      })
    })
    server.on('upgrade', (request, socket, head) => {
      this.handleWsUpgrade(wss, request, socket, head)
    })
    this.wss = wss
    this.httpServer = server

    try {
      await this.listenServer(server)
    } catch (error: unknown) {
      await this.stop()
      throw error
    }
    this.activateSubscriptions(signal)
  }

  /**
   * Start {@link SatoriServer} in attached host mode (no standalone TCP listener) so it can
   * serve HTTP and WS traffic delegated from an external router such as `WebuiService.registerPublicApp()`.
   *
   * @param signal - Optional external lifecycle abort signal.
   */
  async startAttached(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted || this.wss !== null) return
    this.initializeRuntimeState(signal)
    this.wss = new WebSocketServer({ noServer: true })
    this.activateSubscriptions(signal)
  }

  /**
   * Handle one Web Standard HTTP `Request` and return a `Response`, reusing the full
   * Satori authentication, `ProtocolMethods` dispatch, and DNS-pinned proxy pipeline.
   *
   * @param request - Incoming Web Standard {@link Request} (path already stripped of mount prefix).
   * @returns Web Standard {@link Response}.
   */
  async handleWebRequest(request: Request): Promise<Response> {
    const reply = await this.processHttpRequest({
      method: request.method,
      url: request.url,
      getHeader: (name) => request.headers.get(name) ?? undefined,
      readBody: (maxBytes) => readWebRequestBodyWithLimit(request, maxBytes),
      signal: request.signal,
    })
    return new Response(new Uint8Array(reply.body), {
      status: reply.statusCode,
      headers: reply.headers,
    })
  }

  /**
   * Handle a WebSocket upgrade delegated from an external HTTP host (e.g. `WebuiService`).
   *
   * @param upgradeCtx - Sanitized upgrade request, socket, head bytes, and pathname.
   * @param mountBasePath - Optional mount prefix to strip before matching `${basePath}/v1/events`.
   */
  handleExternalUpgrade(upgradeCtx: SatoriExternalUpgradeContext, mountBasePath = ''): void {
    const wss = this.wss
    if (wss === null || this.isStopped) {
      upgradeCtx.socket.write(HTTP_UPGRADE_NOT_FOUND)
      upgradeCtx.socket.destroy()
      return
    }
    const rawPathname =
      upgradeCtx.pathname ?? parseRequestUrlSafely(upgradeCtx.request.url)?.pathname
    if (rawPathname === undefined) {
      upgradeCtx.socket.write(HTTP_UPGRADE_BAD_REQUEST)
      upgradeCtx.socket.destroy()
      return
    }
    const effectivePath = stripMountBasePath(rawPathname, mountBasePath)
    if (effectivePath !== `${this.basePath}${V1_EVENTS_SUFFIX}`) {
      upgradeCtx.socket.write(HTTP_UPGRADE_NOT_FOUND)
      upgradeCtx.socket.destroy()
      return
    }
    const headBuffer = Buffer.isBuffer(upgradeCtx.head)
      ? upgradeCtx.head
      : Buffer.from(upgradeCtx.head)
    wss.handleUpgrade(
      upgradeCtx.request as unknown as IncomingMessage,
      upgradeCtx.socket as unknown as Duplex,
      headBuffer,
      (ws) => {
        this.attachWsClient(ws)
      },
    )
  }

  /**
   * Gracefully disconnect all WebSocket clients, detach protocol listeners, and close
   * the HTTP/WS server. Safe to invoke multiple times.
   */
  stop(): Promise<void> {
    if (this.stopPromise !== null) return this.stopPromise
    this.isStopped = true
    this.stopPromise = this.performStop()
    return this.stopPromise
  }

  private initializeRuntimeState(signal: AbortSignal | undefined): void {
    this.isStopped = false
    this.stopPromise = null
    if (signal !== undefined) {
      const onAbort = (): void => {
        void this.stop()
      }
      signal.addEventListener('abort', onAbort, { once: true })
      this.detachAbort = () => signal.removeEventListener('abort', onAbort)
    }
  }

  private activateSubscriptions(signal: AbortSignal | undefined): void {
    this.seedKnownBots()
    this.subscribeProtocolEvents()
    this.bindEffectTeardown()
    if (this.isStopped || signal?.aborted) {
      void this.stop()
    }
  }

  private async listenServer(server: Server): Promise<void> {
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
      server.listen(this.port, this.host)
    })
  }

  private bindEffectTeardown(): void {
    if (this.isEffectBound) return
    this.isEffectBound = true
    this.ctx.effect(() => {
      return async () => {
        await this.stop()
      }
    }, SERVER_EFFECT_LABEL)
  }

  private async performStop(): Promise<void> {
    this.detachAbort?.()
    this.detachAbort = null
    for (const dispose of this.eventDisposers) {
      dispose()
    }
    this.eventDisposers.length = 0

    for (const session of [...this.clients]) {
      this.closeClientSession(session, SatoriCloseCode.NORMAL, 'server stopping')
    }
    this.clients.clear()

    const activeWss = this.wss
    this.wss = null
    if (activeWss !== null) {
      await new Promise<void>((resolve) => activeWss.close(() => resolve()))
    }
    const activeHttp = this.httpServer
    this.httpServer = null
    if (activeHttp !== null) {
      activeHttp.closeAllConnections?.()
      await new Promise<void>((resolve) => activeHttp.close(() => resolve()))
    }
  }

  private isBotIncluded(platform: string, botId: string): boolean {
    return this.botFilter === undefined || this.botFilter(platform, botId)
  }

  private seedKnownBots(): void {
    this.knownBotKeys.clear()
    for (const bot of this.ctx.protocol.listBots()) {
      if (this.isBotIncluded(bot.platform, bot.botId)) {
        this.knownBotKeys.add(formatBotKey(bot.platform, bot.botId))
      }
    }
  }

  private subscribeProtocolEvents(): void {
    // Explicit enumeration of all 7 protocol events (Cordis v4 forbids wildcard ctx.on('*')).
    for (const eventName of PROTOCOL_EVENT_NAMES) {
      const dispose = this.ctx.on(eventName, (payload: unknown) => {
        this.handleProtocolEvent(eventName, payload as BotStatusEvent)
      })
      this.eventDisposers.push(dispose)
    }
  }

  private handleProtocolEvent(eventName: ProtocolEventName, payload: BotStatusEvent): void {
    if (this.isStopped || !this.isBotIncluded(payload.platform, payload.botId)) return
    const safeProxyUrls = this.collectSafeAdvertisedProxyUrls()
    const { login, loginEventType } = this.resolveEventLogin(eventName, payload, safeProxyUrls)
    const satoriEvent = this.ringBuffer.append((sn) =>
      protocolEventToSatoriEvent({
        sn,
        eventName,
        payload,
        login,
        loginEventType,
      }),
    )
    this.broadcastEvent(satoriEvent)
  }

  private resolveEventLogin(
    eventName: ProtocolEventName,
    payload: BotStatusEvent,
    safeProxyUrls: readonly string[],
  ): {
    readonly login: SatoriLogin
    readonly loginEventType?:
      | typeof SatoriEventType.LOGIN_ADDED
      | typeof SatoriEventType.LOGIN_UPDATED
      | typeof SatoriEventType.LOGIN_REMOVED
  } {
    const botKey = formatBotKey(payload.platform, payload.botId)
    const activeBot = this.ctx.protocol.getBot(payload.platform, payload.botId)
    const baseLogin =
      eventName === 'protocol/bot-status'
        ? payload.login
        : (activeBot?.toLogin() ?? {
            platform: payload.platform,
            botId: payload.botId,
            selfId: payload.botId,
            status: LoginStatus.ONLINE,
            features: [],
            updatedAt: payload.timestamp,
          })
    const wireLogin = loginToSatoriLogin(baseLogin, safeProxyUrls)
    if (eventName !== 'protocol/bot-status') {
      return { login: wireLogin }
    }
    if (activeBot === undefined && payload.status === LoginStatus.OFFLINE) {
      this.knownBotKeys.delete(botKey)
      return { login: wireLogin, loginEventType: SatoriEventType.LOGIN_REMOVED }
    }
    if (!this.knownBotKeys.has(botKey)) {
      this.knownBotKeys.add(botKey)
      return { login: wireLogin, loginEventType: SatoriEventType.LOGIN_ADDED }
    }
    return { login: wireLogin, loginEventType: SatoriEventType.LOGIN_UPDATED }
  }

  private collectSafeAdvertisedProxyUrls(): readonly string[] {
    const candidates: string[] = [...this.proxyUrlAllowlist]
    for (const bot of this.ctx.protocol.listBots()) {
      if (!this.isBotIncluded(bot.platform, bot.botId)) continue
      const proxyUrls = bot.toLogin().proxyUrls
      if (proxyUrls !== undefined) candidates.push(...proxyUrls)
    }
    return filterSafeSatoriProxyUrls(candidates)
  }

  private isTokenAuthorized(candidate: string | undefined): boolean {
    const expected = this.resolveToken()?.trim()
    if (!expected || candidate === undefined || candidate.length === 0) return false
    return isConstantTimeTokenEqual(candidate, expected)
  }

  private handleWsUpgrade(
    wss: WebSocketServer,
    request: IncomingMessage,
    socket: Duplex,
    head: Buffer,
  ): void {
    const parsedUrl = parseRequestUrlSafely(request.url)
    if (parsedUrl === null) {
      socket.write(HTTP_UPGRADE_BAD_REQUEST)
      socket.destroy()
      return
    }
    if (parsedUrl.pathname !== `${this.basePath}${V1_EVENTS_SUFFIX}`) {
      socket.write(HTTP_UPGRADE_NOT_FOUND)
      socket.destroy()
      return
    }
    wss.handleUpgrade(request, socket, head, (ws) => {
      this.attachWsClient(ws)
    })
  }

  private attachWsClient(socket: WebSocket): void {
    const session: SatoriWsClientSession = {
      socket,
      isAuthenticated: false,
      lastSentSn: 0,
      identifyTimer: null,
    }
    session.identifyTimer = setTimeout(() => {
      if (!session.isAuthenticated) {
        this.closeClientSession(session, SatoriCloseCode.UNAUTHORIZED, 'identify timeout')
      }
    }, this.identifyTimeoutMs)
    session.identifyTimer.unref?.()
    this.clients.add(session)

    socket.on('message', (rawData) => {
      try {
        this.handleWsClientMessage(session, rawData)
      } catch (error: unknown) {
        this.ctx
          .logger(LOGGER_SCOPE)
          .error({ err: error }, 'unexpected error in satori server websocket message handler')
        this.closeClientSession(session, WS_CLOSE_INTERNAL_ERROR, 'internal error')
      }
    })
    socket.on('close', () => {
      clearIdentifyTimer(session)
      this.clients.delete(session)
    })
    socket.on('error', () => {
      this.ctx.logger(LOGGER_SCOPE).warn('satori server websocket client error')
    })
  }

  private handleWsClientMessage(session: SatoriWsClientSession, rawData: unknown): void {
    const text = decodeWsRawData(rawData)
    if (text === null) return
    let parsed: unknown
    try {
      parsed = JSON.parse(text) as unknown
    } catch {
      this.closeClientSession(session, SatoriCloseCode.UNAUTHORIZED, 'invalid signal frame')
      return
    }
    if (!isPlainRecord(parsed)) return
    const frame = parsed as Partial<SatoriSignalFrame>

    if (frame.op === SatoriOpcode.IDENTIFY) {
      if (!session.isAuthenticated) {
        this.handleIdentifyFrame(session, frame.body)
      }
      return
    }
    if (!session.isAuthenticated) {
      this.closeClientSession(session, SatoriCloseCode.UNAUTHORIZED, 'identify required')
      return
    }
    if (frame.op === SatoriOpcode.PING) {
      this.sendWsFrame(session, { op: SatoriOpcode.PONG })
    }
  }

  private handleIdentifyFrame(session: SatoriWsClientSession, body: unknown): void {
    const identify = isPlainRecord(body) ? body : {}
    const candidateToken = typeof identify.token === 'string' ? identify.token : undefined
    if (!this.isTokenAuthorized(candidateToken)) {
      this.closeClientSession(session, SatoriCloseCode.UNAUTHORIZED, 'unauthorized')
      return
    }
    clearIdentifyTimer(session)

    const safeProxyUrls = this.collectSafeAdvertisedProxyUrls()
    const logins = this.ctx.protocol
      .listBots()
      .filter((bot) => this.isBotIncluded(bot.platform, bot.botId))
      .map((bot) => loginToSatoriLogin(bot.toLogin(), safeProxyUrls))
    const readyBody: SatoriReadyBody = {
      logins,
      proxy_urls: safeProxyUrls,
      proxyUrls: safeProxyUrls,
      stream_id: this.ringBuffer.streamId,
    }
    session.isAuthenticated = true
    this.sendWsFrame(session, { op: SatoriOpcode.READY, body: readyBody })
    this.replayMissedEvents(session, identify.sn)
  }

  private replayMissedEvents(session: SatoriWsClientSession, requestedSn: unknown): void {
    if (typeof requestedSn !== 'number' || !Number.isInteger(requestedSn) || requestedSn < 0) {
      session.lastSentSn = this.ringBuffer.latestSn
      return
    }
    const replay = this.ringBuffer.replayAfter(requestedSn)
    if (replay.isGapDetected) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn(
          { requestedSn, latestSn: this.ringBuffer.latestSn },
          replay.events.length > 0
            ? 'requested Satori sn exceeds current server sequence; replaying new stream events'
            : 'requested Satori sn fell outside replay window; delivering READY snapshot only',
        )
      if (replay.events.length === 0) {
        session.lastSentSn = this.ringBuffer.latestSn
        return
      }
    }
    for (const missedEvent of replay.events) {
      if (session.socket.readyState !== WebSocket.OPEN) return
      session.lastSentSn = missedEvent.sn
      this.sendWsFrame(session, { op: SatoriOpcode.EVENT, body: missedEvent })
    }
    session.lastSentSn = Math.max(session.lastSentSn, this.ringBuffer.latestSn)
  }

  private broadcastEvent(event: SatoriEvent): void {
    for (const session of [...this.clients]) {
      if (
        !session.isAuthenticated ||
        session.socket.readyState !== WebSocket.OPEN ||
        event.sn <= session.lastSentSn
      ) {
        continue
      }
      if (session.socket.bufferedAmount > this.maxWsBufferedBytes) {
        this.closeClientSession(session, SatoriCloseCode.SLOW_CONSUMER, 'slow consumer')
        continue
      }
      session.lastSentSn = event.sn
      this.sendWsFrame(session, { op: SatoriOpcode.EVENT, body: event })
    }
  }

  private sendWsFrame(session: SatoriWsClientSession, frame: SatoriSignalFrame): void {
    if (session.socket.readyState !== WebSocket.OPEN) return
    session.socket.send(JSON.stringify(frame))
  }

  private closeClientSession(session: SatoriWsClientSession, code: number, reason: string): void {
    clearIdentifyTimer(session)
    this.clients.delete(session)
    if (session.socket.readyState === WebSocket.OPEN) {
      try {
        session.socket.close(code, reason)
      } catch {
        session.socket.terminate()
      }
    } else if (session.socket.readyState === WebSocket.CONNECTING) {
      session.socket.terminate()
    }
  }

  private async handleNodeHttpRequest(
    request: IncomingMessage,
    response: ServerResponse,
  ): Promise<void> {
    const controller = new AbortController()
    response.once('close', () => {
      if (!response.writableEnded) controller.abort()
    })
    const reply = await this.processHttpRequest({
      method: request.method ?? 'GET',
      url: request.url,
      getHeader: (name) => readSingleNodeHeader(request, name),
      readBody: (maxBytes) => readNodeRequestBodyWithLimit(request, maxBytes),
      signal: controller.signal,
    })
    writeReplyToNodeResponse(response, reply)
  }

  private async processHttpRequest(request: SatoriInboundHttpRequest): Promise<SatoriHttpReply> {
    const parsedUrl = parseRequestUrlSafely(request.url)
    if (parsedUrl === null) {
      return buildErrorReply(
        HTTP_STATUS_BAD_REQUEST,
        SatoriHttpErrorCode.INVALID_URL,
        'Malformed request URL',
      )
    }
    const pathname = parsedUrl.pathname
    const proxyPrefix = `${this.basePath}${V1_PROXY_PREFIX}`
    if (pathname.startsWith(proxyPrefix)) {
      const rawEncoded = pathname.slice(proxyPrefix.length)
      const hasRawQuery =
        parsedUrl.search.length > 0 && !ENCODED_QUERY_DELIMITER_PATTERN.test(rawEncoded)
      const targetSegment = hasRawQuery ? `${rawEncoded}${parsedUrl.search}` : rawEncoded
      return this.handleProxyRequest(request, targetSegment)
    }
    const apiPrefix = `${this.basePath}${V1_API_PREFIX}`
    if (pathname.startsWith(apiPrefix)) {
      return this.handleMethodRequest(request, pathname.slice(apiPrefix.length))
    }
    return buildErrorReply(HTTP_STATUS_NOT_FOUND, SatoriHttpErrorCode.NOT_FOUND, 'Route not found')
  }

  private async handleMethodRequest(
    request: SatoriInboundHttpRequest,
    methodName: string,
  ): Promise<SatoriHttpReply> {
    if (request.method !== 'POST') {
      return buildErrorReply(
        HTTP_STATUS_METHOD_NOT_ALLOWED,
        SatoriHttpErrorCode.METHOD_NOT_ALLOWED,
        'Satori API endpoints require HTTP POST',
      )
    }
    const token = extractRequestAuthToken(request.getHeader)
    if (!this.isTokenAuthorized(token)) {
      return buildErrorReply(
        HTTP_STATUS_UNAUTHORIZED,
        SatoriHttpErrorCode.UNAUTHORIZED,
        'Unauthorized',
      )
    }
    if (!isProtocolMethodName(methodName)) {
      return buildErrorReply(
        HTTP_STATUS_NOT_FOUND,
        SatoriHttpErrorCode.METHOD_NOT_FOUND,
        `Unknown Satori protocol method "${methodName}"`,
      )
    }
    const botHeaders = resolveBotRoutingHeaders(request.getHeader)
    if (typeof botHeaders === 'string') {
      return buildErrorReply(
        HTTP_STATUS_BAD_REQUEST,
        SatoriHttpErrorCode.INVALID_HEADERS,
        botHeaders,
      )
    }
    return this.executeAuthorizedMethod(request, methodName, botHeaders)
  }

  private async executeAuthorizedMethod(
    request: SatoriInboundHttpRequest,
    methodName: ProtocolMethodName,
    headers: ResolvedBotHeaders,
  ): Promise<SatoriHttpReply> {
    const spec: ProtocolMethodSpec = ProtocolMethods[methodName]
    const rawContentType = request.getHeader('content-type') ?? ''
    const loweredType = rawContentType.toLowerCase()
    const isMultipart = loweredType.startsWith(MULTIPART_MIME_PREFIX)
    const isJson = loweredType.startsWith(JSON_MIME_PREFIX)
    const isAllowedType = spec.multipart === true ? isMultipart || isJson : isJson
    if (!isAllowedType) {
      return buildErrorReply(
        HTTP_STATUS_UNSUPPORTED_MEDIA_TYPE,
        SatoriHttpErrorCode.UNSUPPORTED_MEDIA_TYPE,
        spec.multipart === true
          ? 'Expected multipart/form-data or application/json Content-Type'
          : 'Expected application/json Content-Type',
      )
    }

    const botOrError = this.resolveTargetBotForMethod(methodName, headers)
    if ('statusCode' in botOrError) return botOrError

    try {
      const limit = isMultipart ? this.maxMultipartBodyBytes : this.maxJsonBodyBytes
      const rawBody = await request.readBody(limit)
      const result = await this.dispatchBotMethod(
        botOrError,
        methodName,
        rawContentType,
        isMultipart,
        rawBody,
        request.signal,
      )
      return buildJsonReply(HTTP_STATUS_OK, result)
    } catch (error: unknown) {
      return this.buildDispatchErrorReply(error)
    }
  }

  private resolveTargetBotForMethod(
    methodName: ProtocolMethodName,
    headers: ResolvedBotHeaders,
  ): Bot | SatoriHttpReply {
    if (!this.isBotIncluded(headers.platform, headers.selfId)) {
      return buildErrorReply(
        HTTP_STATUS_SERVICE_UNAVAILABLE,
        ProtocolErrorCode.BOT_OFFLINE,
        `Bot ${headers.platform}:${headers.selfId} is unavailable`,
      )
    }
    const bot = this.ctx.protocol.getBot(headers.platform, headers.selfId)
    if (bot === undefined || (methodName !== 'login.get' && bot.status !== LoginStatus.ONLINE)) {
      return buildErrorReply(
        HTTP_STATUS_SERVICE_UNAVAILABLE,
        ProtocolErrorCode.BOT_OFFLINE,
        `Bot ${headers.platform}:${headers.selfId} is offline or unregistered`,
      )
    }
    if (methodName !== 'login.get' && !bot.features.includes(methodName)) {
      return buildErrorReply(
        HTTP_STATUS_NOT_IMPLEMENTED,
        ProtocolErrorCode.UNSUPPORTED_CAPABILITY,
        `Bot ${headers.platform}:${headers.selfId} does not support "${methodName}"`,
      )
    }
    return bot
  }

  private async dispatchBotMethod(
    bot: Bot,
    methodName: ProtocolMethodName,
    rawContentType: string,
    isMultipart: boolean,
    rawBody: Buffer,
    signal: AbortSignal,
  ): Promise<unknown> {
    if (methodName === 'login.get') {
      return loginToSatoriLogin(bot.toLogin(), this.collectSafeAdvertisedProxyUrls())
    }
    if (methodName === 'upload.create') {
      return this.dispatchUploadCreate(bot, rawContentType, isMultipart, rawBody, signal)
    }
    const params = parseJsonObjectBody(rawBody)
    if (methodName === 'message.create') {
      return this.dispatchMessageCreate(bot, params, signal)
    }
    if (methodName === 'message.update') {
      const target = buildTargetFromParams(bot.platform, bot.botId, params)
      const messageId = readRequiredStringParam(params, 'message_id')
      const content = typeof params.content === 'string' ? params.content : ''
      await bot.editMessage(target, messageId, parseSatoriXmlToElements(content), { signal })
      return {}
    }
    if (methodName === 'message.delete') {
      const target = buildTargetFromParams(bot.platform, bot.botId, params)
      const messageId = readRequiredStringParam(params, 'message_id')
      await bot.deleteMessage(target, messageId, { signal })
      return {}
    }
    return this.dispatchDynamicProtocolMethod(bot, methodName, params, signal)
  }

  private async dispatchMessageCreate(
    bot: Bot,
    params: Readonly<Record<string, unknown>>,
    signal: AbortSignal,
  ): Promise<unknown> {
    const target = buildTargetFromParams(bot.platform, bot.botId, params)
    if (typeof params.content !== 'string') {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_ELEMENT,
        message: 'message.create requires a string "content" field',
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    const elements = parseSatoriXmlToElements(params.content)
    const quoteMessageId = readOptionalStringParam(params, 'quote_id')
    const sentMessages = await bot.createMessage(target, elements, { signal, quoteMessageId })
    return sentMessages.map((sentMessage) => {
      const wire = elysiaMessageToSatoriMessage(sentMessage)
      return {
        ...wire,
        content: sentMessage.elements.length > 0 ? wire.content : params.content,
      }
    })
  }

  private async dispatchUploadCreate(
    bot: Bot,
    rawContentType: string,
    isMultipart: boolean,
    rawBody: Buffer,
    signal: AbortSignal,
  ): Promise<readonly string[]> {
    const parts = isMultipart
      ? await parseMultipartUploadParts(rawContentType, rawBody)
      : this.parseJsonUploadPart(rawBody)
    if (parts.length === 0) {
      throw createProtocolError({
        code: ProtocolErrorCode.INVALID_ELEMENT,
        message: 'upload.create requires at least one binary file part',
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
    const urls: string[] = []
    for (const part of parts) {
      urls.push(await bot.uploadMedia(part, { signal }))
    }
    return urls
  }

  private parseJsonUploadPart(rawBody: Buffer): readonly ResolvedMedia[] {
    const params = parseJsonObjectBody(rawBody)
    const rawBase64 = readRequiredStringParam(params, 'data')
    const filename = readOptionalStringParam(params, 'filename') ?? DEFAULT_UPLOAD_FILENAME
    const mime = readOptionalStringParam(params, 'mime') ?? DEFAULT_BINARY_MIME
    return [{ data: new Uint8Array(Buffer.from(rawBase64, 'base64')), filename, mime }]
  }

  private async dispatchDynamicProtocolMethod(
    bot: Bot,
    methodName: DynamicProtocolMethodName,
    params: Readonly<Record<string, unknown>>,
    signal: AbortSignal,
  ): Promise<unknown> {
    if (isSatoriPassthroughBot(bot)) {
      return (await bot.callMethod(methodName, params, { signal })) ?? {}
    }

    const spec = ProtocolMethods[methodName]
    const botRecord = bot as unknown as Record<string, unknown>
    const methodFn = botRecord[spec.botMethod]
    if (typeof methodFn !== 'function') {
      throw createProtocolError({
        code: ProtocolErrorCode.UNSUPPORTED_CAPABILITY,
        message: `Bot ${bot.platform}:${bot.botId} does not implement "${spec.botMethod}"`,
        httpStatus: HTTP_STATUS_NOT_IMPLEMENTED,
      })
    }

    const adapter = DYNAMIC_METHOD_ADAPTERS[methodName]
    const callable = methodFn as CallableBotMethod
    const positionalArgs = adapter.buildArgs(bot, params, signal, callable)
    const output = await Promise.resolve(callable.apply(bot, [...positionalArgs]))
    return adapter.normalizeResult(output)
  }

  private async handleProxyRequest(
    request: SatoriInboundHttpRequest,
    encodedTarget: string,
  ): Promise<SatoriHttpReply> {
    if (request.method !== 'GET') {
      return buildErrorReply(
        HTTP_STATUS_METHOD_NOT_ALLOWED,
        SatoriHttpErrorCode.METHOD_NOT_ALLOWED,
        'Proxy endpoint requires HTTP GET',
      )
    }
    const token = extractRequestAuthToken(request.getHeader)
    if (!this.isTokenAuthorized(token)) {
      return buildErrorReply(
        HTTP_STATUS_UNAUTHORIZED,
        SatoriHttpErrorCode.UNAUTHORIZED,
        'Unauthorized',
      )
    }
    let decodedUrl: string
    try {
      decodedUrl = decodeURIComponent(encodedTarget)
    } catch {
      return buildErrorReply(
        HTTP_STATUS_BAD_REQUEST,
        SatoriHttpErrorCode.INVALID_PROXY_URL,
        'Malformed percent-encoding in proxy URL',
      )
    }
    return this.executeProxyFetch(decodedUrl)
  }

  private async buildInjectedProxyReply(
    decodedUrl: string,
    allowlist: readonly string[],
    fetchFn: SatoriFetchLike,
    signal: AbortSignal,
  ): Promise<SatoriHttpReply> {
    const validatedUrl = await validateSatoriProxyUrl(decodedUrl, {
      allowlist,
      dnsLookup: this.dnsLookup,
      signal,
    })
    // Never follow 3xx redirects so upstream cannot pivot to private/metadata IPs.
    const upstream = await fetchFn(validatedUrl, {
      method: 'GET',
      redirect: 'manual',
      signal,
    })
    const isRedirect =
      upstream.type === 'opaqueredirect' ||
      (upstream.status >= HTTP_STATUS_REDIRECT_MIN && upstream.status < HTTP_STATUS_REDIRECT_MAX)
    if (isRedirect) {
      await upstream.body?.cancel()
      return buildErrorReply(
        HTTP_STATUS_FORBIDDEN,
        ProtocolErrorCode.INVALID_MEDIA_URI,
        'Blocked Satori proxy URL: upstream HTTP redirects are forbidden',
      )
    }
    if (!upstream.ok) {
      await upstream.body?.cancel()
      return buildUpstreamStatusErrorReply(upstream.status)
    }
    const bytes = await readProxyResponseBytes(upstream, this.maxProxyBytes, signal)
    const contentType = upstream.headers.get('content-type') || DEFAULT_BINARY_MIME
    return buildBinaryReply(contentType, bytes)
  }

  private async executeProxyFetch(decodedUrl: string): Promise<SatoriHttpReply> {
    const allowlist = this.collectSafeAdvertisedProxyUrls()
    const signal = AbortSignal.timeout(this.proxyTimeoutMs)
    try {
      if (this.fetchFn !== undefined) {
        return await this.buildInjectedProxyReply(decodedUrl, allowlist, this.fetchFn, signal)
      }
      const pinned = await fetchSatoriProxyWithPinnedGuard(decodedUrl, {
        allowlist,
        dnsLookup: this.dnsLookup,
        maxProxyBytes: this.maxProxyBytes,
        timeoutMs: this.proxyTimeoutMs,
        signal,
      })
      if (pinned.status < HTTP_STATUS_OK || pinned.status >= HTTP_STATUS_REDIRECT_MIN) {
        return buildUpstreamStatusErrorReply(pinned.status)
      }
      const contentType = pinned.headers['content-type'] || DEFAULT_BINARY_MIME
      return buildBinaryReply(contentType, pinned.body)
    } catch (error: unknown) {
      return this.buildDispatchErrorReply(error)
    }
  }

  private buildDispatchErrorReply(error: unknown): SatoriHttpReply {
    if (error instanceof ElysiaError) {
      return buildErrorReply(error.httpStatus, error.code, error.message)
    }
    this.ctx.logger(LOGGER_SCOPE).error({ err: error }, 'satori server request failed')
    return buildErrorReply(
      HTTP_STATUS_INTERNAL_ERROR,
      ProtocolErrorCode.UPSTREAM_FAILED,
      'Internal Satori server error',
    )
  }
}
