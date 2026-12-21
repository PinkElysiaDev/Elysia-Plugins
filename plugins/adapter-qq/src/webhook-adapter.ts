/**
 * QQ Open Platform HTTP Webhook adapter supporting standalone `node:http` (dynamic port `0`,
 * exact route path, streaming `maxBodyBytes`) AND `mountOnWebui: true` via soft-probed
 * `ctx.get('webui', true)?.registerPublicApp('/public/adapter-qq', ...)`, Ed25519 Op 13
 * challenge signing, Op 0 signature & AppID verification, bounded LRU deduplication, and
 * HTTP 200 `{ d: {}, op: 12 }` dispatch acknowledgement.
 */

import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { Context, Disposable } from '@elysia-ai/kernel'
import { Adapter, LoginStatus } from '@elysia-ai/protocol'
import { QQApiClient, QQTokenManager } from './api-client.ts'
import { QQBot } from './bot.ts'
import {
  collectQQSecretsForScrubbing,
  createQQSecretLookup,
  isLoopbackBindHost,
  QQ_PLATFORM,
  type QQConfig,
  type QQSecretLookupFn,
  resolveQQSecret,
  sanitizeQQError,
} from './config.ts'
import { parseJsonObject, signQQWebhookChallenge, verifyQQWebhookSignature } from './crypto.ts'
import { dispatchQQEvent } from './inbound.ts'
import { BoundedEventDeduplicator } from './state-caches.ts'
import {
  type QQAddressVerificationData,
  type QQFetchLike,
  type QQGatewayPayload,
  QQOpcode,
} from './types.ts'

const LOGGER_SCOPE = `adapter:${QQ_PLATFORM}:webhook`
const HTTP_METHOD_POST = 'POST'
const ROOT_PATH = '/'
const HTTP_STATUS_OK = 200
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_INTERNAL_ERROR = 500
const HEADER_APPID = 'x-bot-appid'
const HEADER_SIGNATURE = 'x-signature-ed25519'
const HEADER_TIMESTAMP = 'x-signature-timestamp'
const HEADER_CONTENT_LENGTH = 'content-length'
const HEADER_CONTENT_TYPE = 'Content-Type'
const HEADER_CONTENT_LENGTH_OUT = 'Content-Length'
const HEADER_CONNECTION = 'Connection'
const CONNECTION_CLOSE_VALUE = 'close'
const WEBUI_SERVICE_KEY = 'webui'
const QQ_WEBUI_PLUGIN_ID = 'adapter-qq'
const QQ_WEBUI_PUBLIC_BASE_PATH = '/public/adapter-qq'
const TRAILING_SLASHES_PATTERN = /\/+$/
const JSON_CONTENT_TYPE = 'application/json; charset=utf-8'
const ERROR_NOT_FOUND = 'not_found'
const ERROR_METHOD_NOT_ALLOWED = 'method_not_allowed'
const ERROR_PAYLOAD_REJECTED = 'payload_rejected'
const ERROR_INTERNAL = 'internal_error'
const ERROR_INVALID_JSON = 'invalid_json'
const ERROR_INVALID_CHALLENGE = 'invalid_challenge'
const ERROR_APPID_MISMATCH = 'appid_mismatch'
const ERROR_INVALID_SIGNATURE = 'invalid_signature'

/** Fetch-compatible sub-application accepted by `WebuiService.registerPublicApp`. */
export interface QQWebuiFetchApp {
  fetch(request: Request): Promise<Response> | Response
}

/** Options accepted by `WebuiService.registerPublicApp`. */
export interface QQWebuiPublicAppOptions {
  readonly pluginId: string
  readonly frameAncestors?: readonly string[]
}

/** Soft-probed WebUI host registrar seam (`ctx.get('webui', true)`). */
export interface QQWebuiHttpHostSeam {
  registerPublicApp?(
    basePath: string,
    subApp: QQWebuiFetchApp,
    options?: QQWebuiPublicAppOptions,
  ): Disposable
}

/** Optional runtime/test overrides for {@link QQWebhookAdapter}. */
export interface QQWebhookAdapterOptions {
  /** Optional injectable `fetch` implementation for deterministic tests. */
  readonly fetchImpl?: QQFetchLike
  /** Optional secret lookup overriding `ctx.config.getSecret()`. */
  readonly secretLookup?: QQSecretLookupFn
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

interface HttpJsonReply {
  readonly statusCode: number
  readonly body: Readonly<Record<string, unknown>>
}

interface QQWebhookHeaders {
  readonly appId: string | undefined
  readonly signature: string | undefined
  readonly timestamp: string | undefined
}

type BoundedBodyReadResult =
  | { readonly isOk: true; readonly body: Buffer }
  | { readonly isOk: false; readonly statusCode: number }

const NOT_FOUND_REPLY: HttpJsonReply = {
  statusCode: HTTP_STATUS_NOT_FOUND,
  body: { error: ERROR_NOT_FOUND },
}
const METHOD_NOT_ALLOWED_REPLY: HttpJsonReply = {
  statusCode: HTTP_STATUS_METHOD_NOT_ALLOWED,
  body: { error: ERROR_METHOD_NOT_ALLOWED },
}
const WEBHOOK_ACK_REPLY: HttpJsonReply = {
  statusCode: HTTP_STATUS_OK,
  body: { d: {}, op: QQOpcode.HTTP_CALLBACK_ACK },
}

function buildErrorReply(statusCode: number, errorCode: string): HttpJsonReply {
  return { statusCode, body: { error: errorCode } }
}

function normalizeRoutePath(rawPath: string): string {
  const leading = rawPath.startsWith(ROOT_PATH) ? rawPath : `${ROOT_PATH}${rawPath}`
  return leading.length > 1 ? leading.replace(TRAILING_SLASHES_PATTERN, '') : leading
}

function resolveQQWebuiMountPath(routePath: string): string {
  if (
    routePath === QQ_WEBUI_PUBLIC_BASE_PATH ||
    routePath.startsWith(`${QQ_WEBUI_PUBLIC_BASE_PATH}/`)
  ) {
    return routePath
  }
  return QQ_WEBUI_PUBLIC_BASE_PATH
}

function readSingleHeader(request: IncomingMessage, lowerHeaderName: string): string | undefined {
  const headerValue = request.headers[lowerHeaderName]
  if (typeof headerValue === 'string') return headerValue
  if (Array.isArray(headerValue)) return headerValue[0]
  return undefined
}

function extractNodeHeaders(request: IncomingMessage): QQWebhookHeaders {
  return {
    appId: readSingleHeader(request, HEADER_APPID),
    signature: readSingleHeader(request, HEADER_SIGNATURE),
    timestamp: readSingleHeader(request, HEADER_TIMESTAMP),
  }
}

function extractFetchHeaders(headers: Headers): QQWebhookHeaders {
  return {
    appId: headers.get(HEADER_APPID) ?? undefined,
    signature: headers.get(HEADER_SIGNATURE) ?? undefined,
    timestamp: headers.get(HEADER_TIMESTAMP) ?? undefined,
  }
}

function extractRequestPathname(rawUrl: string | undefined): string {
  if (rawUrl === undefined) return ROOT_PATH
  const queryIndex = rawUrl.indexOf('?')
  return normalizeRoutePath(queryIndex >= 0 ? rawUrl.slice(0, queryIndex) : rawUrl)
}

function extractFetchPathname(rawUrl: string): string {
  try {
    return normalizeRoutePath(new URL(rawUrl).pathname)
  } catch {
    return extractRequestPathname(rawUrl)
  }
}

function readBoundedNodeBody(
  request: IncomingMessage,
  maxBodyBytes: number,
): Promise<BoundedBodyReadResult> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = []
    let totalBytes = 0
    let isSettled = false
    const finish = (result: BoundedBodyReadResult): void => {
      if (isSettled) return
      isSettled = true
      resolve(result)
    }

    request.on('data', (chunk: Buffer | string) => {
      const chunkBuffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8')
      totalBytes += chunkBuffer.byteLength
      if (totalBytes > maxBodyBytes) {
        chunks.length = 0
        request.pause()
        finish({ isOk: false, statusCode: HTTP_STATUS_PAYLOAD_TOO_LARGE })
        return
      }
      chunks.push(chunkBuffer)
    })
    request.on('end', () => finish({ isOk: true, body: Buffer.concat(chunks, totalBytes) }))
    request.on('error', () => finish({ isOk: false, statusCode: HTTP_STATUS_BAD_REQUEST }))
  })
}

async function readBoundedFetchBody(
  request: Request,
  maxBodyBytes: number,
): Promise<BoundedBodyReadResult> {
  const declaredLength = Number(request.headers.get(HEADER_CONTENT_LENGTH))
  if (Number.isFinite(declaredLength) && declaredLength > maxBodyBytes) {
    return { isOk: false, statusCode: HTTP_STATUS_PAYLOAD_TOO_LARGE }
  }
  if (request.body === null) {
    return { isOk: true, body: Buffer.alloc(0) }
  }
  const reader = request.body.getReader()
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  try {
    while (true) {
      const { done: isDone, value: chunk } = await reader.read()
      if (isDone) break
      totalBytes += chunk.byteLength
      if (totalBytes > maxBodyBytes) {
        await reader.cancel('payload too large').catch(() => undefined)
        return { isOk: false, statusCode: HTTP_STATUS_PAYLOAD_TOO_LARGE }
      }
      chunks.push(chunk)
    }
  } catch {
    return { isOk: false, statusCode: HTTP_STATUS_BAD_REQUEST }
  } finally {
    reader.releaseLock()
  }
  return { isOk: true, body: Buffer.concat(chunks, totalBytes) }
}

function writeJsonResponse(
  response: ServerResponse,
  reply: HttpJsonReply,
  shouldCloseConnection = false,
): void {
  if (response.writableEnded) return
  const payload = JSON.stringify(reply.body)
  response.writeHead(reply.statusCode, {
    [HEADER_CONTENT_TYPE]: JSON_CONTENT_TYPE,
    [HEADER_CONTENT_LENGTH_OUT]: Buffer.byteLength(payload, 'utf8'),
    ...(shouldCloseConnection ? { [HEADER_CONNECTION]: CONNECTION_CLOSE_VALUE } : {}),
  })
  response.end(payload)
}

function buildFetchJsonResponse(reply: HttpJsonReply): Response {
  return new Response(JSON.stringify(reply.body), {
    status: reply.statusCode,
    headers: { [HEADER_CONTENT_TYPE]: JSON_CONTENT_TYPE },
  })
}

function handleAddressVerification(secret: string, payload: unknown): HttpJsonReply {
  const challenge = payload as Partial<QQAddressVerificationData> | undefined
  if (
    typeof challenge?.event_ts !== 'string' ||
    typeof challenge?.plain_token !== 'string' ||
    challenge.plain_token.length === 0
  ) {
    return buildErrorReply(HTTP_STATUS_BAD_REQUEST, ERROR_INVALID_CHALLENGE)
  }
  const signed = signQQWebhookChallenge(secret, challenge.event_ts, challenge.plain_token)
  return {
    statusCode: HTTP_STATUS_OK,
    body: { plain_token: signed.plain_token, signature: signed.signature },
  }
}

/**
 * QQ Open Platform HTTP Webhook adapter handling Op `13` Ed25519 challenge validation
 * and Op `0` signed event dispatch over standalone `node:http` or mounted WebUI routes.
 */
export class QQWebhookAdapter extends Adapter {
  readonly platform = QQ_PLATFORM

  private readonly config: QQConfig
  private readonly secretLookup: QQSecretLookupFn
  private readonly tokenManager: QQTokenManager
  private readonly apiClient: QQApiClient
  private readonly deduplicator: BoundedEventDeduplicator
  private readonly now: () => number
  private activeBot: QQBot | null = null
  private disposeBot: Disposable | null = null
  private server: Server | null = null
  private detachWebuiRoute: Disposable | null = null
  private isMountedOnWebui = false
  private detachAbort: (() => void) | null = null
  private stopPromise: Promise<void> | null = null
  private isStopped = false

  constructor(ctx: Context, config: QQConfig, options: QQWebhookAdapterOptions = {}) {
    super(ctx)
    this.config = config
    this.now = options.now ?? Date.now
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

  /** Actual TCP port bound by the standalone HTTP server, or `null` when not listening. */
  get listeningPort(): number | null {
    const address = this.server?.address()
    if (address === null || address === undefined || typeof address === 'string') return null
    return address.port
  }

  /** Registered {@link QQBot} managed by this adapter, if started. */
  get bot(): QQBot | null {
    return this.activeBot
  }

  /** Shared {@link QQTokenManager} backing authenticated REST calls. */
  get appTokenManager(): QQTokenManager {
    return this.tokenManager
  }

  override async start(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return
    this.isStopped = false
    this.stopPromise = null
    this.bindAbortSignal(signal)

    try {
      const bot = this.initializeBot()
      const routePath = normalizeRoutePath(this.config.webhook.path)
      if (!this.config.webhook.mountOnWebui || !this.tryMountOnWebui(routePath)) {
        await this.startHttpServer(this.config.webhook.host, this.config.webhook.port, routePath)
      }
      if (this.isStopped || signal.aborted) {
        await this.stop()
        return
      }
      bot.setStatus(LoginStatus.ONLINE, 'qq webhook listening')
    } catch (error: unknown) {
      await this.stop()
      throw error
    }
  }

  override stop(): Promise<void> {
    if (this.stopPromise !== null) return this.stopPromise
    this.isStopped = true
    this.stopPromise = this.performStop()
    return this.stopPromise
  }

  private bindAbortSignal(signal: AbortSignal): void {
    const onAbort = (): void => {
      void this.stop()
    }
    signal.addEventListener('abort', onAbort, { once: true })
    this.detachAbort = () => signal.removeEventListener('abort', onAbort)
  }

  private initializeBot(): QQBot {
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

  private tryMountOnWebui(routePath: string): boolean {
    const webui = this.ctx.get(WEBUI_SERVICE_KEY as never, true) as QQWebuiHttpHostSeam | undefined
    if (webui === undefined || typeof webui.registerPublicApp !== 'function') {
      return false
    }
    const mountPath = resolveQQWebuiMountPath(routePath)
    this.detachWebuiRoute = webui.registerPublicApp(
      mountPath,
      { fetch: (request: Request) => this.handleWebuiFetch(request, routePath) },
      { pluginId: QQ_WEBUI_PLUGIN_ID },
    )
    this.isMountedOnWebui = true
    return true
  }

  private async handleWebuiFetch(request: Request, expectedPath: string): Promise<Response> {
    const pathname = extractFetchPathname(request.url)
    if (pathname !== ROOT_PATH && pathname !== expectedPath) {
      return buildFetchJsonResponse(NOT_FOUND_REPLY)
    }
    if (request.method.toUpperCase() !== HTTP_METHOD_POST) {
      return buildFetchJsonResponse(METHOD_NOT_ALLOWED_REPLY)
    }
    const bodyRead = await readBoundedFetchBody(request, this.config.webhook.maxBodyBytes)
    if (!bodyRead.isOk) {
      return buildFetchJsonResponse(buildErrorReply(bodyRead.statusCode, ERROR_PAYLOAD_REJECTED))
    }
    const reply = await this.executeProcessing(extractFetchHeaders(request.headers), bodyRead.body)
    return buildFetchJsonResponse(reply)
  }

  private async startHttpServer(host: string, port: number, routePath: string): Promise<void> {
    const server = createServer((request, response) => {
      void this.handleNodeRequest(request, response, routePath)
    })
    this.server = server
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
      server.listen(port, host)
    })
  }

  private async handleNodeRequest(
    request: IncomingMessage,
    response: ServerResponse,
    expectedPath: string,
  ): Promise<void> {
    if (extractRequestPathname(request.url) !== expectedPath) {
      writeJsonResponse(response, NOT_FOUND_REPLY)
      return
    }
    if (request.method !== HTTP_METHOD_POST) {
      writeJsonResponse(response, METHOD_NOT_ALLOWED_REPLY)
      return
    }
    const bodyRead = await readBoundedNodeBody(request, this.config.webhook.maxBodyBytes)
    if (!bodyRead.isOk) {
      writeJsonResponse(
        response,
        buildErrorReply(bodyRead.statusCode, ERROR_PAYLOAD_REJECTED),
        bodyRead.statusCode === HTTP_STATUS_PAYLOAD_TOO_LARGE,
      )
      return
    }
    const reply = await this.executeProcessing(extractNodeHeaders(request), bodyRead.body)
    writeJsonResponse(response, reply)
  }

  private async executeProcessing(
    headers: QQWebhookHeaders,
    rawBody: Buffer,
  ): Promise<HttpJsonReply> {
    try {
      return await this.processWebhookPayload(headers, rawBody)
    } catch (error: unknown) {
      const secrets = collectQQSecretsForScrubbing(
        this.ctx,
        this.config,
        [this.tokenManager.cachedTokenForRedaction],
        this.secretLookup,
      )
      this.ctx
        .logger(LOGGER_SCOPE)
        .error({ err: sanitizeQQError(error, secrets) }, 'unexpected QQ webhook error')
      return buildErrorReply(HTTP_STATUS_INTERNAL_ERROR, ERROR_INTERNAL)
    }
  }

  private isInsecureBypassAllowed(): boolean {
    return (
      !this.isMountedOnWebui &&
      this.config.webhook.allowInsecureLocalOnly &&
      isLoopbackBindHost(this.config.webhook.host)
    )
  }

  private verifyWebhookHeaders(
    headers: QQWebhookHeaders,
    rawBody: Buffer,
    secret: string,
  ): HttpJsonReply | null {
    if (this.isInsecureBypassAllowed()) return null
    if (headers.appId !== undefined && headers.appId !== this.config.appId) {
      return buildErrorReply(HTTP_STATUS_FORBIDDEN, ERROR_APPID_MISMATCH)
    }
    if (
      headers.signature === undefined ||
      headers.timestamp === undefined ||
      !verifyQQWebhookSignature(secret, headers.timestamp, rawBody, headers.signature)
    ) {
      return buildErrorReply(HTTP_STATUS_FORBIDDEN, ERROR_INVALID_SIGNATURE)
    }
    return null
  }

  private async processWebhookPayload(
    headers: QQWebhookHeaders,
    rawBody: Buffer,
  ): Promise<HttpJsonReply> {
    const parsedPayload = parseJsonObject(rawBody.toString('utf8'))
    if (parsedPayload === null || typeof parsedPayload.op !== 'number') {
      return buildErrorReply(HTTP_STATUS_BAD_REQUEST, ERROR_INVALID_JSON)
    }

    const frame = parsedPayload as unknown as QQGatewayPayload
    const secret = resolveQQSecret(this.ctx, this.config.secret, this.secretLookup)

    if (frame.op === QQOpcode.ADDRESS_VERIFICATION) {
      return handleAddressVerification(secret, frame.d)
    }

    const authRejection = this.verifyWebhookHeaders(headers, rawBody, secret)
    if (authRejection !== null) return authRejection

    const bot = this.activeBot
    if (frame.op !== QQOpcode.DISPATCH || bot === null) {
      return WEBHOOK_ACK_REPLY
    }

    const eventType = frame.t ?? ''
    const eventId = frame.id
    if (eventId !== undefined && !this.deduplicator.tryReserve(eventId)) {
      return WEBHOOK_ACK_REPLY
    }

    try {
      await dispatchQQEvent(
        this.ctx,
        bot,
        eventType,
        eventId ?? `${eventType}:${this.now()}`,
        frame.d,
      )
      if (eventId !== undefined && !this.isStopped) {
        this.deduplicator.commit(eventId)
      }
      return WEBHOOK_ACK_REPLY
    } catch (error: unknown) {
      if (eventId !== undefined) this.deduplicator.release(eventId)
      throw error
    }
  }

  private async performStop(): Promise<void> {
    this.detachAbort?.()
    this.detachAbort = null
    this.detachWebuiRoute?.()
    this.detachWebuiRoute = null
    this.isMountedOnWebui = false

    this.activeBot?.disposeResources()
    this.disposeBot?.()
    this.disposeBot = null
    this.activeBot = null
    this.bots.clear()
    this.tokenManager.dispose()
    this.deduplicator.clear()

    const activeServer = this.server
    this.server = null
    if (activeServer !== null) {
      await new Promise<void>((resolve) => {
        activeServer.close(() => resolve())
      })
    }
  }
}
