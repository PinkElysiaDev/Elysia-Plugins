import http, {
  type ClientRequest,
  type RequestOptions as HttpRequestOptions,
  type IncomingMessage,
} from 'node:http'
import https, { type RequestOptions as HttpsRequestOptions } from 'node:https'
import { isIP } from 'node:net'
import { Readable } from 'node:stream'
import {
  buildMcpCallToolParams,
  buildMcpInitializeParams,
  createMcpError,
  createMcpJsonRpcError,
  DEFAULT_MCP_CALL_TIMEOUT_MS,
  DEFAULT_MCP_SHUTDOWN_GRACE_MS,
  JSONRPC_VERSION,
  type JsonRpcId,
  type JsonRpcNotification,
  type JsonRpcRequest,
  MCP_PROTOCOL_VERSION,
  McpErrorCode,
  type McpLogger,
  McpMethod,
  type McpNotification,
  type McpServerConfig,
  type McpToolCallMeta,
  type McpToolCallResult,
  type McpToolDescriptor,
  type McpTransport,
  parseMcpToolCallResult,
  parseMcpToolsListPage,
  raceWithAbortSignal,
} from '@elysia-ai/agent'
import {
  createPinnedLookup,
  type Disposable,
  ElysiaError,
  isBlockedHostname,
  isPrivateOrReservedIp as isKernelPrivateOrReservedIp,
  isPlainRecord,
  type OutboundDnsLookupFn,
  SsrfErrorCode,
  type ValidatedOutboundUrl,
  validateOutboundUrl,
} from '@elysia-ai/kernel'

const HTTP_STATUS_SWITCHING_PROTOCOLS = 101
const HTTP_STATUS_OK_MIN = 200
const HTTP_STATUS_OK_MAX = 299
const HTTP_STATUS_ACCEPTED = 202
const HTTP_STATUS_NO_CONTENT = 204
const HTTP_STATUS_RESET_CONTENT = 205
const HTTP_STATUS_NOT_MODIFIED = 304
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const HTTP_STATUS_NOT_IMPLEMENTED = 501
const HTTP_STATUS_GATEWAY_TIMEOUT = 504

const MAX_HTTP_RESPONSE_BYTES = 4_194_304
const MAX_HTTP_REDIRECTS = 3
const MAX_LIST_TOOLS_PAGES = 32
const SESSION_DELETE_TIMEOUT_MS = 2_000
const DEFAULT_NOTIFICATION_RECONNECT_BASE_MS = 1_000
const DEFAULT_NOTIFICATION_RECONNECT_MAX_MS = 30_000
const MIN_SERVER_SSE_RETRY_MS = 100
const MAX_BACKOFF_EXPONENT = 6
const SSE_EVENT_DELIMITER = '\n\n'

const HTTP_PROTOCOL = 'http:'
const HTTPS_PROTOCOL = 'https:'
const DEFAULT_HTTP_PORT = 80
const DEFAULT_HTTPS_PORT = 443
const DECIMAL_RADIX = 10
const MAX_ASCII_CONTROL_CODE = 0x1f
const ASCII_DEL_CODE = 0x7f
const ABORT_EVENT_NAME = 'abort' as const
const HTTP_METHOD_GET = 'GET'
const HTTP_METHOD_POST = 'POST'
const HTTP_METHOD_DELETE = 'DELETE'
const REDIRECT_MODE_MANUAL = 'manual' as const
const HOST_HEADER = 'host'
const MCP_SESSION_HEADER = 'mcp-session-id'
const MCP_PROTOCOL_HEADER = 'mcp-protocol-version'
const CONTENT_TYPE_HEADER = 'content-type'
const LOCATION_HEADER = 'location'
const ACCEPT_HEADER = 'accept'
const USER_AGENT_HEADER = 'user-agent'
const LAST_EVENT_ID_HEADER = 'last-event-id'
const ACCEPT_HEADER_VALUE = 'application/json, text/event-stream'
const JSON_CONTENT_TYPE = 'application/json'
const SSE_CONTENT_TYPE = 'text/event-stream'
const UTF8_ENCODING = 'utf-8'
const SSE_DATA_PREFIX = 'data:'
const SSE_ID_PREFIX = 'id:'
const SSE_RETRY_PREFIX = 'retry:'
const SSE_COMMENT_PREFIX = ':'
const CARRIAGE_RETURN_CHAR = '\r'
const CRLF_NORMALIZE_PATTERN = /\r\n?/g
const ENCODED_NULL_PATTERN = /%00/i
const DECIMAL_DIGITS_PATTERN = /^\d+$/

const ALLOWED_PROTOCOLS: readonly string[] = Object.freeze([HTTP_PROTOCOL, HTTPS_PROTOCOL])
const ALLOWED_PROTOCOL_SET: ReadonlySet<string> = new Set(ALLOWED_PROTOCOLS)
const REDIRECT_STATUS_CODES: ReadonlySet<number> = new Set([301, 302, 303, 307, 308])
const NULL_BODY_STATUS_CODES: ReadonlySet<number> = new Set([
  HTTP_STATUS_SWITCHING_PROTOCOLS,
  HTTP_STATUS_NO_CONTENT,
  HTTP_STATUS_RESET_CONTENT,
  HTTP_STATUS_NOT_MODIFIED,
])

const SAFE_CROSS_ORIGIN_REDIRECT_HEADERS: ReadonlySet<string> = new Set([
  ACCEPT_HEADER,
  CONTENT_TYPE_HEADER,
  MCP_PROTOCOL_HEADER,
  USER_AGENT_HEADER,
  LAST_EVENT_ID_HEADER,
])

const KERNEL_SSRF_BLOCKED_CODES: ReadonlySet<string> = new Set([
  SsrfErrorCode.DISALLOWED_PROTOCOL,
  SsrfErrorCode.EMBEDDED_CREDENTIALS,
  SsrfErrorCode.BLOCKED_HOST,
  SsrfErrorCode.BLOCKED_IP,
  SsrfErrorCode.HOST_NOT_ALLOWLISTED,
])

interface ValidatedMcpTarget {
  readonly url: URL
  readonly pinned: ValidatedOutboundUrl | undefined
}

interface PinnedStreamRequestInit {
  readonly method: string
  readonly headers: Readonly<Record<string, string>>
  readonly body?: string
}

/**
 * Single resolved IP address record returned by {@link McpDnsLookupFn}.
 */
export interface McpResolvedAddress {
  readonly address: string
  readonly family: 4 | 6
}

/** Injectable DNS resolver inspecting A/AAAA records for SSRF checks. */
export type McpDnsLookupFn = (
  hostname: string,
  signal: AbortSignal,
) => Promise<readonly McpResolvedAddress[]>

/** Injectable Fetch API function used by {@link HttpMcpTransport}. */
export type McpFetchFn = (url: string, init: RequestInit) => Promise<Response>

/** Dynamic header supplier enabling secret lookup via `ctx.config.getSecret()` per request. */
export type McpHeaderResolver = () =>
  | Promise<Readonly<Record<string, string>>>
  | Readonly<Record<string, string>>

/**
 * Construction options for {@link HttpMcpTransport}.
 */
export interface HttpMcpTransportOptions {
  /** Declarative server configuration (`transport` must be `'streamable_http'`). */
  readonly config: McpServerConfig
  /** Default request timeout in milliseconds. */
  readonly defaultTimeoutMs?: number
  /** Optional dynamic header resolver merged on top of static `config.headers`. */
  readonly resolveHeaders?: McpHeaderResolver
  /** Optional structured logger for HTTP/SSE diagnostics. */
  readonly logger?: McpLogger
  /** Injectable HTTP fetch implementation overriding the default DNS-pinned transport. */
  readonly fetchFn?: McpFetchFn
  /** Injectable DNS resolver for SSRF checks (defaults to `@elysia-ai/kernel` lookup). */
  readonly dnsLookup?: McpDnsLookupFn
  /**
   * Whether to open a standalone `GET` SSE server-notification stream after `initialize`
   * per MCP Streamable HTTP 2025-03-26 (defaults to `true`; gracefully disables on HTTP 405).
   */
  readonly enableNotificationStream?: boolean
  /** Initial reconnect delay for the standalone `GET` SSE stream in milliseconds (defaults to `1000`). */
  readonly notificationReconnectBaseMs?: number
  /** Maximum reconnect delay for the standalone `GET` SSE stream in milliseconds (defaults to `30000`). */
  readonly notificationReconnectMaxMs?: number
}

function stripIpv6Brackets(hostname: string): string {
  return hostname.startsWith('[') && hostname.endsWith(']') ? hostname.slice(1, -1) : hostname
}

function hasControlCharOrEncodedNull(rawUrl: string): boolean {
  if (ENCODED_NULL_PATTERN.test(rawUrl)) return true
  for (let index = 0; index < rawUrl.length; index += 1) {
    const code = rawUrl.charCodeAt(index)
    if (code <= MAX_ASCII_CONTROL_CODE || code === ASCII_DEL_CODE) return true
  }
  return false
}

/**
 * Determine whether a hostname targets localhost, link-local, or cloud metadata internal domains.
 *
 * Delegates directly to the shared L0 SSRF guard in `@elysia-ai/kernel`.
 *
 * @param hostname - Raw or normalized hostname string.
 * @returns `true` if the hostname must be blocked under default SSRF policy.
 */
export function isBlockedMcpHostname(hostname: string): boolean {
  return isBlockedHostname(hostname)
}

/**
 * Determine whether an IPv4 or IPv6 literal belongs to a private, loopback, link-local,
 * cloud metadata, unspecified, multicast, deformed IPv4, IPv4-mapped, or otherwise non-public
 * address range.
 *
 * Delegates directly to the shared L0 SSRF guard in `@elysia-ai/kernel`.
 *
 * @param ipAddress - Candidate IPv4 or IPv6 literal (with or without IPv6 brackets).
 * @returns `true` when the address is private, reserved, or malformed (fail-closed).
 */
export function isPrivateOrReservedIp(ipAddress: string): boolean {
  return isKernelPrivateOrReservedIp(ipAddress)
}

function parsePrivateNetworkUrl(rawUrl: string): URL {
  if (hasControlCharOrEncodedNull(rawUrl)) {
    throw createMcpError(
      McpErrorCode.INVALID_CONFIG,
      `Invalid Streamable HTTP MCP URL "${rawUrl}"`,
      { httpStatus: HTTP_STATUS_BAD_REQUEST, details: { url: rawUrl } },
    )
  }
  let url: URL
  try {
    url = new URL(rawUrl)
  } catch {
    throw createMcpError(
      McpErrorCode.INVALID_CONFIG,
      `Invalid Streamable HTTP MCP URL "${rawUrl}"`,
      { httpStatus: HTTP_STATUS_BAD_REQUEST, details: { url: rawUrl } },
    )
  }
  if (!ALLOWED_PROTOCOL_SET.has(url.protocol)) {
    throw createMcpError(
      McpErrorCode.SSRF_BLOCKED,
      `Blocked disallowed MCP URL scheme "${url.protocol}"; only http: and https: are allowed`,
      { httpStatus: HTTP_STATUS_FORBIDDEN, details: { protocol: url.protocol } },
    )
  }
  if (url.username.length > 0 || url.password.length > 0) {
    throw createMcpError(
      McpErrorCode.SSRF_BLOCKED,
      'Blocked MCP URL containing embedded userinfo credentials',
      { httpStatus: HTTP_STATUS_FORBIDDEN },
    )
  }
  return url
}

function mapKernelSsrfError(error: unknown, signal: AbortSignal): never {
  signal.throwIfAborted()
  if (!ElysiaError.is(error)) {
    throw error
  }
  if (error.code === SsrfErrorCode.INVALID_URL) {
    throw createMcpError(McpErrorCode.INVALID_CONFIG, error.message, {
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      details: error.details,
      cause: error,
    })
  }
  if (KERNEL_SSRF_BLOCKED_CODES.has(error.code)) {
    throw createMcpError(McpErrorCode.SSRF_BLOCKED, error.message, {
      httpStatus: HTTP_STATUS_FORBIDDEN,
      details: error.details,
      cause: error,
    })
  }
  if (error.code === SsrfErrorCode.DNS_FAILED) {
    throw createMcpError(McpErrorCode.TRANSPORT_ERROR, error.message, {
      retryable: true,
      details: error.details,
      cause: error,
    })
  }
  throw error
}

async function validateMcpHttpTarget(
  rawUrl: string,
  options: {
    readonly allowPrivateNetwork: boolean
    readonly dnsLookup?: McpDnsLookupFn
    readonly signal: AbortSignal
  },
): Promise<ValidatedMcpTarget> {
  options.signal.throwIfAborted()
  if (options.allowPrivateNetwork) {
    return { url: parsePrivateNetworkUrl(rawUrl), pinned: undefined }
  }

  const customDnsLookup = options.dnsLookup
  const lookupFn: OutboundDnsLookupFn | undefined = customDnsLookup
    ? (hostname, lookupSignal) => customDnsLookup(hostname, lookupSignal ?? options.signal)
    : undefined

  try {
    const pinned = await validateOutboundUrl(rawUrl, {
      allowedProtocols: ALLOWED_PROTOCOLS,
      lookupFn,
      signal: options.signal,
    })
    return { url: pinned.url, pinned }
  } catch (error: unknown) {
    mapKernelSsrfError(error, options.signal)
  }
}

/**
 * Validate a Streamable HTTP MCP endpoint URL against scheme, embedded credentials,
 * private/loopback hostname, literal IP, and resolved DNS SSRF rules using the shared
 * `@elysia-ai/kernel` L0 SSRF guard.
 *
 * @param rawUrl - Candidate endpoint or redirect target URL.
 * @param options - Private network opt-in, optional DNS resolver, and cancellation signal.
 * @returns Validated {@link URL} instance.
 * @throws {ElysiaError} With `MCP_SSRF_BLOCKED` (403) when blocked by SSRF rules.
 */
export async function validateMcpHttpUrl(
  rawUrl: string,
  options: {
    readonly allowPrivateNetwork: boolean
    readonly dnsLookup?: McpDnsLookupFn
    readonly signal: AbortSignal
  },
): Promise<URL> {
  const target = await validateMcpHttpTarget(rawUrl, options)
  return target.url
}

function buildPinnedRequestOptions(
  target: ValidatedOutboundUrl,
  init: PinnedStreamRequestInit,
): HttpRequestOptions | HttpsRequestOptions {
  const { url, resolvedAddresses } = target
  const isHttps = url.protocol === HTTPS_PROTOCOL
  const defaultPort = isHttps ? DEFAULT_HTTPS_PORT : DEFAULT_HTTP_PORT
  const port = url.port.length > 0 ? Number.parseInt(url.port, DECIMAL_RADIX) : defaultPort
  const bareHost = stripIpv6Brackets(url.hostname)

  const outboundHeaders: Record<string, string> = {}
  for (const [key, value] of Object.entries(init.headers)) {
    if (key.toLowerCase() !== HOST_HEADER) {
      outboundHeaders[key] = value
    }
  }
  outboundHeaders[HOST_HEADER] = url.host

  const baseOptions: HttpRequestOptions & { readonly autoSelectFamily?: boolean } = {
    protocol: url.protocol,
    hostname: bareHost,
    port,
    method: init.method,
    path: `${url.pathname}${url.search}`,
    headers: outboundHeaders,
    agent: false,
    autoSelectFamily: true,
    lookup: createPinnedLookup(resolvedAddresses),
  }
  if (!isHttps) return baseOptions
  return {
    ...baseOptions,
    ...(isIP(bareHost) === 0 ? { servername: bareHost } : {}),
  } satisfies HttpsRequestOptions & { readonly autoSelectFamily?: boolean }
}

function toWebHeaders(rawHeaders: IncomingMessage['headers']): Headers {
  const headers = new Headers()
  for (const [key, value] of Object.entries(rawHeaders)) {
    if (value === undefined) continue
    if (Array.isArray(value)) {
      for (const item of value) {
        headers.append(key, item)
      }
      continue
    }
    headers.set(key, value)
  }
  return headers
}

function toWebResponse(response: IncomingMessage): Response {
  const status = response.statusCode ?? HTTP_STATUS_SERVER_ERROR_MIN
  const headers = toWebHeaders(response.headers)
  if (REDIRECT_STATUS_CODES.has(status) || NULL_BODY_STATUS_CODES.has(status)) {
    response.destroy()
    return new Response(null, { status, headers })
  }
  const webBody = Readable.toWeb(response) as ReadableStream<Uint8Array>
  return new Response(webBody, { status, headers })
}

function openPinnedClientRequest(
  target: ValidatedOutboundUrl,
  init: PinnedStreamRequestInit,
): ClientRequest {
  const requestOptions = buildPinnedRequestOptions(target, init)
  return target.url.protocol === HTTPS_PROTOCOL
    ? https.request(requestOptions as HttpsRequestOptions)
    : http.request(requestOptions)
}

function createPinnedTransportError(serverId: string, error: Error): ElysiaError {
  return createMcpError(
    McpErrorCode.TRANSPORT_ERROR,
    `MCP HTTP transport "${serverId}" failed: ${error.message}`,
    { retryable: true, cause: error, details: { serverId } },
  )
}

function sendPinnedStreamingRequest(
  target: ValidatedOutboundUrl,
  init: PinnedStreamRequestInit,
  signal: AbortSignal,
  serverId: string,
): Promise<Response> {
  signal.throwIfAborted()
  return new Promise<Response>((resolve, reject) => {
    const clientRequest = openPinnedClientRequest(target, init)
    let isSettled = false
    const onAbort = (): void => {
      if (isSettled) return
      isSettled = true
      clientRequest.destroy()
      reject(signal.reason)
    }

    signal.addEventListener(ABORT_EVENT_NAME, onAbort, { once: true })
    clientRequest.once('error', (error: Error) => {
      signal.removeEventListener(ABORT_EVENT_NAME, onAbort)
      if (isSettled) return
      isSettled = true
      reject(signal.aborted ? signal.reason : createPinnedTransportError(serverId, error))
    })
    clientRequest.once('response', (response: IncomingMessage) => {
      signal.removeEventListener(ABORT_EVENT_NAME, onAbort)
      if (isSettled) {
        response.destroy()
        return
      }
      isSettled = true
      resolve(toWebResponse(response))
    })
    clientRequest.end(init.body)
  })
}

function normalizeMediaType(headerValue: string | null): string {
  if (!headerValue) return ''
  const [mediaType = ''] = headerValue.split(';')
  return mediaType.trim().toLowerCase()
}

function isRetryableHttpStatus(status: number): boolean {
  return status === HTTP_STATUS_TOO_MANY_REQUESTS || status >= HTTP_STATUS_SERVER_ERROR_MIN
}

function stripCrossOriginSensitiveHeaders(
  headers: Readonly<Record<string, string>>,
  fromOrigin: string,
  toOrigin: string,
): Record<string, string> {
  if (fromOrigin === toOrigin) {
    return { ...headers }
  }
  const filtered: Record<string, string> = {}
  for (const [key, value] of Object.entries(headers)) {
    if (SAFE_CROSS_ORIGIN_REDIRECT_HEADERS.has(key.toLowerCase())) {
      filtered[key] = value
    }
  }
  return filtered
}

function cancelReaderQuietly(reader: ReadableStreamDefaultReader<Uint8Array>): void {
  void reader
    .cancel()
    .catch(() => {})
    .finally(() => {
      try {
        reader.releaseLock()
      } catch {
        // Lock already released.
      }
    })
}

async function readBoundedResponseText(
  response: Response,
  signal: AbortSignal,
  serverId: string,
): Promise<string> {
  if (!response.body) {
    return raceWithAbortSignal(response.text(), signal)
  }

  const reader = response.body.getReader()
  const decoder = new TextDecoder(UTF8_ENCODING, { fatal: false })
  const parts: string[] = []
  let totalBytes = 0

  try {
    while (true) {
      signal.throwIfAborted()
      const { done, value } = await raceWithAbortSignal(reader.read(), signal)
      if (done) break
      totalBytes += value.byteLength
      if (totalBytes > MAX_HTTP_RESPONSE_BYTES) {
        throw createMcpError(
          McpErrorCode.PROTOCOL_ERROR,
          `MCP HTTP response from "${serverId}" exceeded ${String(MAX_HTTP_RESPONSE_BYTES)} byte limit`,
          { details: { serverId, maxBytes: MAX_HTTP_RESPONSE_BYTES } },
        )
      }
      parts.push(decoder.decode(value, { stream: true }))
    }
    parts.push(decoder.decode())
    return parts.join('')
  } finally {
    cancelReaderQuietly(reader)
  }
}

type MatchedJsonRpcResult =
  | { readonly isFound: true; readonly value: unknown }
  | { readonly isFound: false }

interface ParsedJsonRpcEnvelope {
  readonly matchedResult: MatchedJsonRpcResult
  readonly notifications: readonly McpNotification[]
}

function extractResponseOrThrow(
  frame: Readonly<Record<string, unknown>>,
  serverId: string,
  method: string,
): unknown {
  if (isPlainRecord(frame.error)) {
    throw createMcpJsonRpcError(serverId, method, frame.error)
  }
  return frame.result
}

function processJsonRpcPayload(
  rawJson: string,
  expectedId: JsonRpcId,
  serverId: string,
  method: string,
): ParsedJsonRpcEnvelope {
  let parsed: unknown
  try {
    parsed = JSON.parse(rawJson)
  } catch (error: unknown) {
    throw createMcpError(
      McpErrorCode.PROTOCOL_ERROR,
      `MCP HTTP server "${serverId}" returned invalid JSON payload`,
      { cause: error, details: { serverId, method } },
    )
  }

  const frames = Array.isArray(parsed) ? parsed : [parsed]
  const notifications: McpNotification[] = []
  let matchedResult: MatchedJsonRpcResult = { isFound: false }

  for (const frame of frames) {
    if (!isPlainRecord(frame)) continue
    if (frame.id === expectedId) {
      matchedResult = { isFound: true, value: extractResponseOrThrow(frame, serverId, method) }
      continue
    }
    if (frame.id === undefined && typeof frame.method === 'string') {
      notifications.push({
        method: frame.method,
        params: isPlainRecord(frame.params) ? frame.params : undefined,
      })
    }
  }

  return { matchedResult, notifications }
}

interface ParsedSseEventFrame {
  readonly data: string | null
  readonly id: string | null
  readonly retryMs: number | null
}

function stripLeadingSseSpace(value: string): string {
  return value.startsWith(' ') ? value.slice(1) : value
}

function extractSseEventFrame(rawBlock: string): ParsedSseEventFrame {
  const dataLines: string[] = []
  let id: string | null = null
  let retryMs: number | null = null

  for (const rawLine of rawBlock.split('\n')) {
    if (rawLine.length === 0 || rawLine.startsWith(SSE_COMMENT_PREFIX)) continue
    if (rawLine.startsWith(SSE_DATA_PREFIX)) {
      dataLines.push(stripLeadingSseSpace(rawLine.slice(SSE_DATA_PREFIX.length)))
    } else if (rawLine.startsWith(SSE_ID_PREFIX)) {
      const candidateId = stripLeadingSseSpace(rawLine.slice(SSE_ID_PREFIX.length))
      if (!candidateId.includes('\0')) id = candidateId
    } else if (rawLine.startsWith(SSE_RETRY_PREFIX)) {
      const rawRetry = stripLeadingSseSpace(rawLine.slice(SSE_RETRY_PREFIX.length)).trim()
      if (DECIMAL_DIGITS_PATTERN.test(rawRetry)) {
        const parsed = Number.parseInt(rawRetry, DECIMAL_RADIX)
        if (Number.isSafeInteger(parsed) && parsed >= 0) retryMs = parsed
      }
    }
  }
  return {
    data: dataLines.length > 0 ? dataLines.join('\n') : null,
    id,
    retryMs,
  }
}

function parseJsonRpcNotificationsOnly(rawJson: string): readonly McpNotification[] | null {
  let parsed: unknown
  try {
    parsed = JSON.parse(rawJson)
  } catch {
    return null
  }
  const frames = Array.isArray(parsed) ? parsed : [parsed]
  const notifications: McpNotification[] = []
  for (const frame of frames) {
    if (isPlainRecord(frame) && frame.id === undefined && typeof frame.method === 'string') {
      notifications.push({
        method: frame.method,
        params: isPlainRecord(frame.params) ? frame.params : undefined,
      })
    }
  }
  return notifications
}

function sleepAbortable(delayMs: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.reject(signal.reason)
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer)
      reject(signal.reason)
    }
    const timer = setTimeout(() => {
      signal.removeEventListener(ABORT_EVENT_NAME, onAbort)
      resolve()
    }, delayMs)
    timer.unref?.()
    signal.addEventListener(ABORT_EVENT_NAME, onAbort, { once: true })
  })
}

/**
 * Streamable HTTP MCP client supporting `application/json` and `text/event-stream` (SSE)
 * responses, `Mcp-Session-Id` tracking, custom/dynamic headers, SSRF protection, timeouts,
 * `AbortSignal` cancellation, and injectable `fetchFn`.
 */
export class HttpMcpTransport implements McpTransport {
  /** Configured identifier of the owning MCP server. */
  readonly serverId: string
  readonly #config: McpServerConfig
  readonly #endpointUrl: string
  readonly #defaultTimeoutMs: number
  readonly #allowPrivateNetwork: boolean
  readonly #resolveHeaders: McpHeaderResolver | undefined
  readonly #logger: McpLogger | undefined
  readonly #customFetchFn: McpFetchFn | undefined
  readonly #dnsLookup: McpDnsLookupFn | undefined
  readonly #isNotificationStreamEnabled: boolean
  readonly #notificationReconnectBaseMs: number
  readonly #notificationReconnectMaxMs: number

  #isConnected = false
  #sessionId: string | null = null
  #lastNotificationEventId: string | null = null
  #notificationStreamTask: Promise<void> | null = null
  #nextRequestId = 1
  #closeController = new AbortController()
  readonly #notificationHandlers = new Set<(notification: McpNotification) => void>()
  readonly #closeHandlers = new Set<(reason?: Error) => void>()

  /**
   * Construct an {@link HttpMcpTransport} for a configured `streamable_http` MCP server.
   *
   * @param options - Server config, optional header resolver, logger, fetch, and DNS hooks.
   */
  constructor(options: HttpMcpTransportOptions) {
    if (!options.config.url || options.config.url.trim().length === 0) {
      throw createMcpError(
        McpErrorCode.INVALID_CONFIG,
        `Streamable HTTP MCP server "${options.config.id}" requires a non-empty "url"`,
        { httpStatus: HTTP_STATUS_BAD_REQUEST, details: { serverId: options.config.id } },
      )
    }
    this.serverId = options.config.id
    this.#config = options.config
    this.#endpointUrl = options.config.url.trim()
    this.#defaultTimeoutMs =
      options.config.timeoutMs ?? options.defaultTimeoutMs ?? DEFAULT_MCP_CALL_TIMEOUT_MS
    this.#allowPrivateNetwork = options.config.allowPrivateNetwork === true
    this.#resolveHeaders = options.resolveHeaders
    this.#logger = options.logger
    this.#customFetchFn = options.fetchFn
    this.#dnsLookup = options.dnsLookup
    this.#isNotificationStreamEnabled = options.enableNotificationStream !== false
    this.#notificationReconnectBaseMs = Math.max(
      1,
      options.notificationReconnectBaseMs ?? DEFAULT_NOTIFICATION_RECONNECT_BASE_MS,
    )
    this.#notificationReconnectMaxMs = Math.max(
      this.#notificationReconnectBaseMs,
      options.notificationReconnectMaxMs ?? DEFAULT_NOTIFICATION_RECONNECT_MAX_MS,
    )
  }

  /** Whether the HTTP MCP session has completed initialization. */
  get isConnected(): boolean {
    return this.#isConnected
  }

  /** Current `Mcp-Session-Id` negotiated with the remote MCP server, if any. */
  get sessionId(): string | null {
    return this.#sessionId
  }

  /**
   * Validate target endpoint SSRF policy and complete MCP `initialize` +
   * `notifications/initialized` over Streamable HTTP.
   *
   * @param signal - Optional cancellation signal aborting connection setup.
   */
  async connect(signal?: AbortSignal): Promise<void> {
    if (this.#isConnected) return
    signal?.throwIfAborted()
    if (this.#closeController.signal.aborted) {
      this.#closeController = new AbortController()
    }
    this.#sessionId = null
    this.#lastNotificationEventId = null

    await this.#sendRpcRequest(McpMethod.INITIALIZE, buildMcpInitializeParams(), {
      signal,
      timeoutMs: this.#defaultTimeoutMs,
    })
    await this.#sendRpcNotification(McpMethod.INITIALIZED_NOTIFICATION, undefined, {
      signal,
      timeoutMs: this.#defaultTimeoutMs,
    })
    this.#isConnected = true
    if (this.#isNotificationStreamEnabled) {
      this.#startNotificationStream(this.#closeController.signal)
    }
  }

  /**
   * Fetch all tool descriptors exposed by the HTTP MCP server across paginated `tools/list` pages.
   *
   * @param signal - Optional cancellation signal.
   * @returns Frozen list of {@link McpToolDescriptor} entries.
   */
  async listTools(signal?: AbortSignal): Promise<readonly McpToolDescriptor[]> {
    this.#assertConnected()
    const collected: McpToolDescriptor[] = []
    let cursor: string | undefined

    for (let page = 0; page < MAX_LIST_TOOLS_PAGES; page += 1) {
      signal?.throwIfAborted()
      const params = cursor !== undefined ? { cursor } : undefined
      const raw = await this.#sendRpcRequest(McpMethod.TOOLS_LIST, params, {
        signal,
        timeoutMs: this.#defaultTimeoutMs,
      })
      const parsedPage = parseMcpToolsListPage(raw, this.serverId)
      collected.push(...parsedPage.tools)
      if (!parsedPage.nextCursor) {
        return Object.freeze(collected)
      }
      cursor = parsedPage.nextCursor
    }

    throw createMcpError(
      McpErrorCode.PROTOCOL_ERROR,
      `MCP HTTP server "${this.serverId}" exceeded maximum tools/list pagination depth`,
      { details: { serverId: this.serverId } },
    )
  }

  /**
   * Invoke a remote MCP tool over Streamable HTTP `tools/call`.
   *
   * @param toolName - Raw server-local tool name.
   * @param args - Validated input object.
   * @param meta - Optional session correlation metadata, timeout override, and abort signal.
   * @returns Normalized {@link McpToolCallResult}.
   */
  async callTool(
    toolName: string,
    args: Readonly<Record<string, unknown>>,
    meta?: McpToolCallMeta,
  ): Promise<McpToolCallResult> {
    this.#assertConnected()
    const rawResult = await this.#sendRpcRequest(
      McpMethod.TOOLS_CALL,
      buildMcpCallToolParams(toolName, args, meta),
      {
        signal: meta?.signal,
        timeoutMs: meta?.timeoutMs ?? this.#defaultTimeoutMs,
      },
    )
    return parseMcpToolCallResult(rawResult, this.serverId, toolName)
  }

  /**
   * Subscribe to JSON-RPC notifications received inside SSE response streams.
   *
   * @param handler - Callback invoked for each received {@link McpNotification}.
   * @returns Synchronous {@link Disposable} detaching the handler.
   */
  onNotification(handler: (notification: McpNotification) => void): Disposable {
    this.#notificationHandlers.add(handler)
    return () => {
      this.#notificationHandlers.delete(handler)
    }
  }

  /**
   * Subscribe to unexpected session expirations or transport disconnects.
   *
   * @param handler - Callback invoked when the remote HTTP session is invalidated.
   * @returns Synchronous {@link Disposable} detaching the handler.
   */
  onClose(handler: (reason?: Error) => void): Disposable {
    this.#closeHandlers.add(handler)
    return () => {
      this.#closeHandlers.delete(handler)
    }
  }

  /**
   * Abort active HTTP/SSE calls and issue a best-effort `DELETE` to terminate the remote
   * `Mcp-Session-Id` cleanly.
   *
   * @param options - Optional graceful teardown window in milliseconds.
   */
  async close(options?: { readonly graceMs?: number }): Promise<void> {
    const activeSessionId = this.#sessionId
    const activeStreamTask = this.#notificationStreamTask
    this.#isConnected = false
    this.#sessionId = null
    this.#lastNotificationEventId = null
    this.#notificationStreamTask = null
    this.#closeController.abort(
      createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP HTTP transport "${this.serverId}" closed`,
        { details: { serverId: this.serverId } },
      ),
    )
    if (activeStreamTask !== null) {
      await activeStreamTask.catch(() => {})
    }

    if (!activeSessionId) return
    const deleteBudgetMs = Math.min(
      options?.graceMs ?? DEFAULT_MCP_SHUTDOWN_GRACE_MS,
      SESSION_DELETE_TIMEOUT_MS,
    )
    await this.#deleteRemoteSessionBestEffort(activeSessionId, deleteBudgetMs)
  }

  #assertConnected(): void {
    if (!this.#isConnected) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP HTTP transport "${this.serverId}" is not connected`,
        { retryable: true, details: { serverId: this.serverId } },
      )
    }
  }

  #dispatchValidatedRequest(
    target: ValidatedMcpTarget,
    init: PinnedStreamRequestInit,
    signal: AbortSignal,
  ): Promise<Response> {
    if (this.#customFetchFn !== undefined) {
      return raceWithAbortSignal(
        this.#customFetchFn(target.url.href, {
          method: init.method,
          headers: init.headers,
          body: init.body,
          redirect: REDIRECT_MODE_MANUAL,
          signal,
        }),
        signal,
      )
    }
    if (target.pinned !== undefined) {
      return sendPinnedStreamingRequest(target.pinned, init, signal, this.serverId)
    }
    return raceWithAbortSignal(
      globalThis.fetch(target.url.href, {
        method: init.method,
        headers: init.headers,
        body: init.body,
        redirect: REDIRECT_MODE_MANUAL,
        signal,
      }),
      signal,
    )
  }

  async #deleteRemoteSessionBestEffort(sessionId: string, timeoutMs: number): Promise<void> {
    const signal = AbortSignal.timeout(timeoutMs)
    try {
      const headers = await this.#buildRequestHeaders(sessionId)
      const target = await validateMcpHttpTarget(this.#endpointUrl, {
        allowPrivateNetwork: this.#allowPrivateNetwork,
        dnsLookup: this.#dnsLookup,
        signal,
      })
      const response = await this.#dispatchValidatedRequest(
        target,
        { method: HTTP_METHOD_DELETE, headers },
        signal,
      )
      void response.body?.cancel().catch(() => {})
    } catch {
      // Best-effort session teardown; ignore network failures during close.
    }
  }

  async #buildRequestHeaders(sessionIdOverride?: string | null): Promise<Record<string, string>> {
    const dynamicHeaders = this.#resolveHeaders ? await this.#resolveHeaders() : undefined
    const headers: Record<string, string> = {
      ...this.#config.headers,
      ...dynamicHeaders,
      accept: ACCEPT_HEADER_VALUE,
      [CONTENT_TYPE_HEADER]: JSON_CONTENT_TYPE,
      [MCP_PROTOCOL_HEADER]: MCP_PROTOCOL_VERSION,
    }
    const effectiveSessionId = sessionIdOverride !== undefined ? sessionIdOverride : this.#sessionId
    if (effectiveSessionId) {
      headers[MCP_SESSION_HEADER] = effectiveSessionId
    }
    return headers
  }

  #resolveRedirectHop(
    response: Response,
    validatedUrl: URL,
    currentHeaders: Readonly<Record<string, string>>,
  ): { readonly nextUrl: string; readonly nextHeaders: Record<string, string> } {
    const location = response.headers.get(LOCATION_HEADER)
    void response.body?.cancel().catch(() => {})
    if (!location) {
      throw createMcpError(
        McpErrorCode.TRANSPORT_ERROR,
        `MCP HTTP server "${this.serverId}" redirect response missing Location header`,
        { details: { serverId: this.serverId, status: response.status } },
      )
    }
    let nextUrl: URL
    try {
      nextUrl = new URL(location, validatedUrl)
    } catch {
      throw createMcpError(
        McpErrorCode.TRANSPORT_ERROR,
        `MCP HTTP server "${this.serverId}" returned invalid redirect Location "${location}"`,
        { details: { serverId: this.serverId, status: response.status, location } },
      )
    }
    return {
      nextUrl: nextUrl.href,
      nextHeaders: stripCrossOriginSensitiveHeaders(
        currentHeaders,
        validatedUrl.origin,
        nextUrl.origin,
      ),
    }
  }

  async #buildNotificationStreamHeaders(): Promise<Record<string, string>> {
    const dynamicHeaders = this.#resolveHeaders ? await this.#resolveHeaders() : undefined
    const headers: Record<string, string> = {
      ...this.#config.headers,
      ...dynamicHeaders,
      [ACCEPT_HEADER]: SSE_CONTENT_TYPE,
      [MCP_PROTOCOL_HEADER]: MCP_PROTOCOL_VERSION,
    }
    if (this.#sessionId) {
      headers[MCP_SESSION_HEADER] = this.#sessionId
    }
    if (this.#lastNotificationEventId !== null) {
      headers[LAST_EVENT_ID_HEADER] = this.#lastNotificationEventId
    }
    return headers
  }

  #startNotificationStream(signal: AbortSignal): void {
    const task = this.#runNotificationStreamLoop(signal).catch((error: unknown) => {
      if (signal.aborted || !this.#isConnected) return
      this.#logger?.warn(
        { serverId: this.serverId, err: error },
        'mcp standalone GET notification stream terminated unexpectedly',
      )
    })
    this.#notificationStreamTask = task
  }

  async #runNotificationStreamLoop(signal: AbortSignal): Promise<void> {
    let hasEstablishedOnce = false
    let reconnectAttempt = 0
    let serverRetryMs: number | null = null

    while (this.#isConnected && !signal.aborted) {
      try {
        const headers = await this.#buildNotificationStreamHeaders()
        const response = await this.#fetchWithSsrfRedirects(HTTP_METHOD_GET, headers, signal)
        this.#captureSessionIdHeader(response)

        if (
          response.status === HTTP_STATUS_METHOD_NOT_ALLOWED ||
          response.status === HTTP_STATUS_NOT_IMPLEMENTED
        ) {
          void response.body?.cancel().catch(() => {})
          this.#logger?.debug(
            { serverId: this.serverId, status: response.status },
            'mcp server does not advertise standalone GET SSE stream; disabling listener',
          )
          return
        }

        if (response.status === HTTP_STATUS_NOT_FOUND) {
          void response.body?.cancel().catch(() => {})
          if (hasEstablishedOnce && this.#sessionId !== null) {
            this.#handleSessionExpired(
              createMcpError(
                McpErrorCode.TRANSPORT_CLOSED,
                `MCP HTTP session "${this.#sessionId}" expired on "${this.serverId}" (GET 404)`,
                {
                  httpStatus: HTTP_STATUS_NOT_FOUND,
                  retryable: true,
                  details: { serverId: this.serverId },
                },
              ),
            )
          }
          return
        }

        if (response.status < HTTP_STATUS_OK_MIN || response.status > HTTP_STATUS_OK_MAX) {
          void response.body?.cancel().catch(() => {})
          if (!isRetryableHttpStatus(response.status)) {
            this.#logger?.debug(
              { serverId: this.serverId, status: response.status },
              'mcp standalone GET SSE stream returned non-retryable status; disabling listener',
            )
            return
          }
        } else {
          const mediaType = normalizeMediaType(response.headers.get(CONTENT_TYPE_HEADER))
          if (mediaType !== SSE_CONTENT_TYPE || !response.body) {
            void response.body?.cancel().catch(() => {})
            return
          }
          hasEstablishedOnce = true
          reconnectAttempt = 0
          const updatedRetry = await this.#consumeNotificationSseStream(response.body, signal)
          if (updatedRetry !== null) serverRetryMs = updatedRetry
        }
      } catch (error: unknown) {
        if (signal.aborted || !this.#isConnected) return
        if (ElysiaError.is(error) && error.code === McpErrorCode.SSRF_BLOCKED) {
          this.#logger?.warn(
            { serverId: this.serverId, err: error },
            'mcp standalone GET SSE stream blocked by SSRF guard; disabling listener',
          )
          return
        }
        this.#logger?.debug(
          { serverId: this.serverId, err: error },
          'mcp standalone GET SSE stream disconnected; scheduling reconnect',
        )
      }

      if (signal.aborted || !this.#isConnected) return
      const delayMs = this.#computeNotificationReconnectDelay(reconnectAttempt, serverRetryMs)
      reconnectAttempt += 1
      try {
        await sleepAbortable(delayMs, signal)
      } catch {
        return
      }
    }
  }

  #computeNotificationReconnectDelay(attempt: number, serverRetryMs: number | null): number {
    if (serverRetryMs !== null) {
      return Math.min(
        this.#notificationReconnectMaxMs,
        Math.max(MIN_SERVER_SSE_RETRY_MS, serverRetryMs),
      )
    }
    const factor = 2 ** Math.min(attempt, MAX_BACKOFF_EXPONENT)
    return Math.min(this.#notificationReconnectMaxMs, this.#notificationReconnectBaseMs * factor)
  }

  async #consumeNotificationSseStream(
    body: ReadableStream<Uint8Array>,
    signal: AbortSignal,
  ): Promise<number | null> {
    const reader = body.getReader()
    const decoder = new TextDecoder(UTF8_ENCODING, { fatal: false })
    let buffer = ''
    let hasTrailingCr = false
    let pendingEventBytes = 0
    let latestRetryMs: number | null = null

    try {
      while (true) {
        signal.throwIfAborted()
        const { done, value } = await raceWithAbortSignal(reader.read(), signal)
        if (done) break
        pendingEventBytes += value.byteLength
        if (pendingEventBytes > MAX_HTTP_RESPONSE_BYTES) {
          throw createMcpError(
            McpErrorCode.PROTOCOL_ERROR,
            `MCP notification SSE event from "${this.serverId}" exceeded byte limit`,
            { details: { serverId: this.serverId, maxBytes: MAX_HTTP_RESPONSE_BYTES } },
          )
        }
        const rawChunk: string =
          (hasTrailingCr ? CARRIAGE_RETURN_CHAR : '') + decoder.decode(value, { stream: true })
        hasTrailingCr = rawChunk.endsWith(CARRIAGE_RETURN_CHAR)
        const readyText = hasTrailingCr ? rawChunk.slice(0, -1) : rawChunk
        buffer += readyText.replace(CRLF_NORMALIZE_PATTERN, '\n')
        const drained = this.#drainNotificationSseBuffer(buffer)
        buffer = drained.remaining
        if (drained.retryMs !== null) latestRetryMs = drained.retryMs
        // Reset per-event byte budget once completed events are drained so long streams never hit a lifetime cap.
        pendingEventBytes = Buffer.byteLength(buffer, 'utf8')
      }

      const finalText = (hasTrailingCr ? CARRIAGE_RETURN_CHAR : '') + decoder.decode()
      const tail = (buffer + finalText.replace(CRLF_NORMALIZE_PATTERN, '\n')).trim()
      if (tail.length > 0) {
        const tailRetry = this.#processNotificationSseBlock(tail)
        if (tailRetry !== null) latestRetryMs = tailRetry
      }
      return latestRetryMs
    } finally {
      cancelReaderQuietly(reader)
    }
  }

  #drainNotificationSseBuffer(buffer: string): {
    readonly remaining: string
    readonly retryMs: number | null
  } {
    let remaining = buffer
    let retryMs: number | null = null
    let separatorIndex = remaining.indexOf(SSE_EVENT_DELIMITER)
    while (separatorIndex >= 0) {
      const rawBlock = remaining.slice(0, separatorIndex)
      remaining = remaining.slice(separatorIndex + SSE_EVENT_DELIMITER.length)
      const blockRetry = this.#processNotificationSseBlock(rawBlock)
      if (blockRetry !== null) retryMs = blockRetry
      separatorIndex = remaining.indexOf(SSE_EVENT_DELIMITER)
    }
    return { remaining, retryMs }
  }

  #processNotificationSseBlock(rawBlock: string): number | null {
    const frame = extractSseEventFrame(rawBlock)
    if (frame.id !== null) {
      this.#lastNotificationEventId = frame.id
    }
    if (frame.data !== null && frame.data.trim().length > 0) {
      const notifications = parseJsonRpcNotificationsOnly(frame.data)
      if (notifications === null) {
        this.#logger?.warn(
          { serverId: this.serverId },
          'ignoring malformed JSON payload on standalone MCP GET SSE stream',
        )
      } else {
        this.#emitNotifications(notifications)
      }
    }
    return frame.retryMs
  }

  async #fetchWithSsrfRedirects(
    method: string,
    headers: Readonly<Record<string, string>>,
    signal: AbortSignal,
    bodyJson?: string,
  ): Promise<Response> {
    let currentUrl = this.#endpointUrl
    let currentHeaders: Record<string, string> = { ...headers }

    for (let hop = 0; hop <= MAX_HTTP_REDIRECTS; hop += 1) {
      const target = await validateMcpHttpTarget(currentUrl, {
        allowPrivateNetwork: this.#allowPrivateNetwork,
        dnsLookup: this.#dnsLookup,
        signal,
      })
      const response = await this.#dispatchValidatedRequest(
        target,
        bodyJson !== undefined
          ? { method, headers: currentHeaders, body: bodyJson }
          : { method, headers: currentHeaders },
        signal,
      )
      if (!REDIRECT_STATUS_CODES.has(response.status)) {
        return response
      }
      if (hop === MAX_HTTP_REDIRECTS) {
        void response.body?.cancel().catch(() => {})
        break
      }
      const next = this.#resolveRedirectHop(response, target.url, currentHeaders)
      currentUrl = next.nextUrl
      currentHeaders = next.nextHeaders
    }

    throw createMcpError(
      McpErrorCode.TRANSPORT_ERROR,
      `MCP HTTP server "${this.serverId}" exceeded redirect limit (${String(MAX_HTTP_REDIRECTS)})`,
      { details: { serverId: this.serverId } },
    )
  }

  #captureSessionIdHeader(response: Response): void {
    const incomingSessionId = response.headers.get(MCP_SESSION_HEADER)
    if (incomingSessionId && incomingSessionId.trim().length > 0) {
      this.#sessionId = incomingSessionId.trim()
    }
  }

  #assertHttpOk(response: Response, method: string): void {
    if (response.status >= HTTP_STATUS_OK_MIN && response.status <= HTTP_STATUS_OK_MAX) {
      return
    }
    void response.body?.cancel().catch(() => {})
    if (response.status === HTTP_STATUS_NOT_FOUND && this.#sessionId !== null) {
      const expiredError = createMcpError(
        McpErrorCode.TRANSPORT_CLOSED,
        `MCP HTTP session "${this.#sessionId}" expired on "${this.serverId}" (HTTP 404)`,
        {
          httpStatus: HTTP_STATUS_NOT_FOUND,
          retryable: true,
          details: { serverId: this.serverId },
        },
      )
      this.#handleSessionExpired(expiredError)
      throw expiredError
    }
    throw createMcpError(
      McpErrorCode.TRANSPORT_ERROR,
      `MCP HTTP server "${this.serverId}" returned HTTP ${String(response.status)} for "${method}"`,
      {
        httpStatus: response.status,
        retryable: isRetryableHttpStatus(response.status),
        details: { serverId: this.serverId, method, status: response.status },
      },
    )
  }

  async #executeWithCombinedSignal<T>(
    method: string,
    options: { readonly signal?: AbortSignal; readonly timeoutMs: number },
    operation: (combinedSignal: AbortSignal) => Promise<T>,
  ): Promise<T> {
    options.signal?.throwIfAborted()
    const timeoutController = new AbortController()
    const timeoutHandle = setTimeout(() => {
      timeoutController.abort(
        createMcpError(
          McpErrorCode.REQUEST_TIMEOUT,
          `MCP HTTP request "${method}" to "${this.serverId}" timed out after ${String(options.timeoutMs)}ms`,
          {
            httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
            retryable: true,
            details: { serverId: this.serverId, method, timeoutMs: options.timeoutMs },
          },
        ),
      )
    }, options.timeoutMs)
    timeoutHandle.unref?.()

    const signals: AbortSignal[] = [this.#closeController.signal, timeoutController.signal]
    if (options.signal) signals.push(options.signal)
    const combinedSignal = AbortSignal.any(signals)

    try {
      return await operation(combinedSignal)
    } finally {
      clearTimeout(timeoutHandle)
    }
  }

  async #sendRpcNotification(
    method: string,
    params: Readonly<Record<string, unknown>> | undefined,
    options: { readonly signal?: AbortSignal; readonly timeoutMs: number },
  ): Promise<void> {
    const notification: JsonRpcNotification =
      params !== undefined
        ? { jsonrpc: JSONRPC_VERSION, method, params }
        : { jsonrpc: JSONRPC_VERSION, method }

    await this.#executeWithCombinedSignal(method, options, async (combinedSignal) => {
      const headers = await this.#buildRequestHeaders()
      const response = await this.#fetchWithSsrfRedirects(
        HTTP_METHOD_POST,
        headers,
        combinedSignal,
        JSON.stringify(notification),
      )
      this.#captureSessionIdHeader(response)
      if (response.status === HTTP_STATUS_ACCEPTED || response.status === HTTP_STATUS_NO_CONTENT) {
        void response.body?.cancel().catch(() => {})
        return
      }
      this.#assertHttpOk(response, method)
      void response.body?.cancel().catch(() => {})
    })
  }

  async #sendRpcRequest(
    method: string,
    params: Readonly<Record<string, unknown>> | undefined,
    options: { readonly signal?: AbortSignal; readonly timeoutMs: number },
  ): Promise<unknown> {
    const id = this.#nextRequestId
    this.#nextRequestId += 1
    const request: JsonRpcRequest =
      params !== undefined
        ? { jsonrpc: JSONRPC_VERSION, id, method, params }
        : { jsonrpc: JSONRPC_VERSION, id, method }

    return this.#executeWithCombinedSignal(method, options, async (combinedSignal) => {
      const headers = await this.#buildRequestHeaders()
      const response = await this.#fetchWithSsrfRedirects(
        HTTP_METHOD_POST,
        headers,
        combinedSignal,
        JSON.stringify(request),
      )
      this.#captureSessionIdHeader(response)
      this.#assertHttpOk(response, method)

      const mediaType = normalizeMediaType(response.headers.get(CONTENT_TYPE_HEADER))
      if (mediaType === SSE_CONTENT_TYPE) {
        return this.#readSseResponse(response, id, method, combinedSignal)
      }
      return this.#readJsonResponse(response, id, method, combinedSignal)
    })
  }

  async #readJsonResponse(
    response: Response,
    expectedId: JsonRpcId,
    method: string,
    signal: AbortSignal,
  ): Promise<unknown> {
    const rawText = await readBoundedResponseText(response, signal, this.serverId)
    const envelope = processJsonRpcPayload(rawText, expectedId, this.serverId, method)
    this.#emitNotifications(envelope.notifications)
    if (!envelope.matchedResult.isFound) {
      throw createMcpError(
        McpErrorCode.PROTOCOL_ERROR,
        `MCP HTTP server "${this.serverId}" JSON response did not contain id ${String(expectedId)}`,
        { details: { serverId: this.serverId, method, expectedId } },
      )
    }
    return envelope.matchedResult.value
  }

  async #readSseResponse(
    response: Response,
    expectedId: JsonRpcId,
    method: string,
    signal: AbortSignal,
  ): Promise<unknown> {
    if (!response.body) {
      throw createMcpError(
        McpErrorCode.PROTOCOL_ERROR,
        `MCP HTTP server "${this.serverId}" returned empty SSE body for "${method}"`,
        { details: { serverId: this.serverId, method } },
      )
    }

    const reader = response.body.getReader()
    try {
      const matched = await this.#consumeSseStream(reader, expectedId, method, signal)
      if (!matched.isFound) {
        throw createMcpError(
          McpErrorCode.PROTOCOL_ERROR,
          `MCP SSE stream from "${this.serverId}" ended before delivering response id ${String(expectedId)}`,
          { details: { serverId: this.serverId, method, expectedId } },
        )
      }
      return matched.value
    } finally {
      cancelReaderQuietly(reader)
    }
  }

  async #consumeSseStream(
    reader: ReadableStreamDefaultReader<Uint8Array>,
    expectedId: JsonRpcId,
    method: string,
    signal: AbortSignal,
  ): Promise<MatchedJsonRpcResult> {
    const decoder = new TextDecoder(UTF8_ENCODING, { fatal: false })
    let buffer = ''
    let hasTrailingCr = false
    let pendingEventBytes = 0

    while (true) {
      signal.throwIfAborted()
      const { done, value } = await raceWithAbortSignal(reader.read(), signal)
      if (done) break
      pendingEventBytes += value.byteLength
      if (pendingEventBytes > MAX_HTTP_RESPONSE_BYTES) {
        throw createMcpError(
          McpErrorCode.PROTOCOL_ERROR,
          `MCP SSE stream from "${this.serverId}" exceeded byte limit`,
          { details: { serverId: this.serverId, maxBytes: MAX_HTTP_RESPONSE_BYTES } },
        )
      }
      const rawChunk: string =
        (hasTrailingCr ? CARRIAGE_RETURN_CHAR : '') + decoder.decode(value, { stream: true })
      hasTrailingCr = rawChunk.endsWith(CARRIAGE_RETURN_CHAR)
      const readyText = hasTrailingCr ? rawChunk.slice(0, -1) : rawChunk
      buffer += readyText.replace(CRLF_NORMALIZE_PATTERN, '\n')
      const step = this.#drainSseBuffer(buffer, expectedId, method)
      buffer = step.remaining
      if (step.matchedResult.isFound) return step.matchedResult
      pendingEventBytes = Buffer.byteLength(buffer, 'utf8')
    }

    const finalText = (hasTrailingCr ? CARRIAGE_RETURN_CHAR : '') + decoder.decode()
    const tail = (buffer + finalText.replace(CRLF_NORMALIZE_PATTERN, '\n')).trim()
    if (tail.length === 0) return { isFound: false }
    return this.#processSingleSseBlock(tail, expectedId, method)
  }

  #drainSseBuffer(
    buffer: string,
    expectedId: JsonRpcId,
    method: string,
  ): { readonly remaining: string; readonly matchedResult: MatchedJsonRpcResult } {
    let remaining = buffer
    let matchedResult: MatchedJsonRpcResult = { isFound: false }

    let separatorIndex = remaining.indexOf(SSE_EVENT_DELIMITER)
    while (separatorIndex >= 0) {
      const rawBlock = remaining.slice(0, separatorIndex)
      remaining = remaining.slice(separatorIndex + SSE_EVENT_DELIMITER.length)
      const outcome = this.#processSingleSseBlock(rawBlock, expectedId, method)
      if (outcome.isFound) {
        matchedResult = outcome
      }
      separatorIndex = remaining.indexOf(SSE_EVENT_DELIMITER)
    }
    return { remaining, matchedResult }
  }

  #processSingleSseBlock(
    rawBlock: string,
    expectedId: JsonRpcId,
    method: string,
  ): MatchedJsonRpcResult {
    const frame = extractSseEventFrame(rawBlock)
    if (frame.id !== null) {
      this.#lastNotificationEventId = frame.id
    }
    if (frame.data === null || frame.data.trim().length === 0) {
      return { isFound: false }
    }
    const envelope = processJsonRpcPayload(frame.data, expectedId, this.serverId, method)
    this.#emitNotifications(envelope.notifications)
    return envelope.matchedResult
  }

  #emitNotifications(notifications: readonly McpNotification[]): void {
    for (const notification of notifications) {
      for (const handler of this.#notificationHandlers) {
        try {
          handler(notification)
        } catch (error: unknown) {
          this.#logger?.warn(
            { serverId: this.serverId, method: notification.method, err: error },
            'mcp HTTP notification handler threw',
          )
        }
      }
    }
  }

  #handleSessionExpired(reason: Error): void {
    const isConnectedBeforeExpiry = this.#isConnected
    this.#isConnected = false
    this.#sessionId = null
    if (!isConnectedBeforeExpiry) return
    for (const handler of this.#closeHandlers) {
      try {
        handler(reason)
      } catch (error: unknown) {
        this.#logger?.warn({ serverId: this.serverId, err: error }, 'mcp HTTP close handler threw')
      }
    }
  }
}
