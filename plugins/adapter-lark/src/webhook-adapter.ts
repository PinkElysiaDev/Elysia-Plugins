/**
 * Mode 1: Lark/Feishu Webhook HTTP adapter supporting dynamic port `0`, constant-time
 * `X-Lark-Signature` and `verification_token` checks, optional AES-256-CBC `encrypt`
 * decryption, `url_verification` challenge replies, body-size limits, bounded LRU
 * `event_id` replay deduplication, and synchronous interactive card callback replies.
 */

import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import type { Context, Disposable } from '@elysia-ai/kernel'
import { Adapter, LoginStatus } from '@elysia-ai/protocol'
import { LarkApiClient } from './api-client.ts'
import { type FetchLike, LarkTokenManager } from './auth.ts'
import { LarkBot, resolveInitialLarkBotProfile } from './bot.ts'
import {
  collectLarkSecretsForScrubbing,
  createLarkSecretLookup,
  isLoopbackBindHost,
  LARK_PLATFORM,
  type LarkConfig,
  type LarkSecretLookupFn,
  resolveLarkEncryptKey,
  resolveLarkVerificationToken,
  sanitizeLarkError,
} from './config.ts'
import {
  dispatchLarkInboundPayload,
  extractLarkEventId,
  extractLarkVerificationToken,
  type RawLarkInboundPayload,
} from './inbound.ts'
import {
  BoundedEventDeduplicator,
  decryptLarkPayload,
  parseJsonObject,
  verifyLarkSignature,
  verifyLarkVerificationToken,
} from './security.ts'

const LOGGER_SCOPE = `adapter:${LARK_PLATFORM}:webhook`
const HTTP_STATUS_OK = 200
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_INTERNAL_ERROR = 500
const HEADER_TIMESTAMP = 'x-lark-request-timestamp'
const HEADER_NONCE = 'x-lark-request-nonce'
const HEADER_SIGNATURE = 'x-lark-signature'
const URL_VERIFICATION_TYPE = 'url_verification'
const WEBHOOK_CREDENTIALS_UNCONFIGURED_ERROR = 'webhook_credentials_unconfigured'
const WEBUI_SERVICE_KEY = 'webui'
const CONFIG_SERVICE_KEY = 'config'
const LARK_WEBUI_PLUGIN_ID = 'adapter-lark'
const LARK_WEBUI_PUBLIC_BASE_PATH = '/public/adapter-lark'
const DEFAULT_WEBHOOK_ROLE_SYNC_BUDGET_MS = 1_500
const TRAILING_SLASHES_PATTERN = /\/+$/
const JSON_CONTENT_TYPE = 'application/json; charset=utf-8'

/**
 * Standard Fetch sub-application contract accepted by `WebuiService.registerPublicApp`
 * without introducing any hard dependency on `hono` or `@elysia-ai/webui`.
 */
export interface LarkWebuiFetchApp {
  /** Process a rewritten Fetch `Request` and return a standard Fetch `Response`. */
  fetch(request: Request): Promise<Response> | Response
}

/**
 * Options accepted by `WebuiService.registerPublicApp` (`packages/webui/src/service.ts`).
 */
export interface LarkWebuiPublicAppOptions {
  /** Owning plugin ID enforcing `/public/<pluginId>` namespace isolation. */
  readonly pluginId: string
  /** Optional CSP `frame-ancestors` directive sources. */
  readonly frameAncestors?: readonly string[]
}

/**
 * Optional soft-probed WebUI public app registrar contract (`ctx.get('webui', true)`).
 */
export interface LarkWebuiHttpHostSeam {
  /** Mount a standard Fetch public sub-app under `/public/<pluginId>` onto the persistent WebUI host. */
  registerPublicApp?(
    basePath: string,
    subApp: LarkWebuiFetchApp,
    options?: LarkWebuiPublicAppOptions,
  ): Disposable
}

/**
 * Optional test/runtime dependency overrides for {@link LarkWebhookAdapter}.
 */
export interface LarkWebhookAdapterOptions {
  /** Optional injectable `fetch` implementation for offline deterministic tests. */
  readonly fetchFn?: FetchLike
  /** Optional secret lookup overriding `ctx.config.getSecret()`. */
  readonly getSecret?: LarkSecretLookupFn
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
  /** Optional override for the WebUI host bind address when testing `mountOnWebui` security checks. */
  readonly webuiHost?: string
  /** Maximum foreground wait in milliseconds for cold `enterprise.syncChatRoles` lookup on webhook events (defaults to `1500`). */
  readonly roleSyncBudgetMs?: number
}

interface HttpJsonReply {
  readonly statusCode: number
  readonly body: Readonly<Record<string, unknown>>
}

interface LarkWebhookHeaders {
  readonly timestamp: string | undefined
  readonly nonce: string | undefined
  readonly signature: string | undefined
}

type BoundedBodyReadResult =
  | { readonly ok: true; readonly body: string }
  | { readonly ok: false; readonly statusCode: number }

function normalizeRoutePath(rawPath: string): string {
  const leading = rawPath.startsWith('/') ? rawPath : `/${rawPath}`
  return leading.length > 1 ? leading.replace(TRAILING_SLASHES_PATTERN, '') : leading
}

function resolveLarkWebuiMountPath(routePath: string): string {
  if (
    routePath === LARK_WEBUI_PUBLIC_BASE_PATH ||
    routePath.startsWith(`${LARK_WEBUI_PUBLIC_BASE_PATH}/`)
  ) {
    return routePath
  }
  return LARK_WEBUI_PUBLIC_BASE_PATH
}

function readSingleHeader(request: IncomingMessage, name: string): string | undefined {
  const direct = request.headers[name]
  if (typeof direct === 'string') return direct
  if (Array.isArray(direct)) return direct[0]

  const lowerName = name.toLowerCase()
  for (const [headerKey, headerValue] of Object.entries(request.headers)) {
    if (headerKey.toLowerCase() !== lowerName) continue
    if (typeof headerValue === 'string') return headerValue
    if (Array.isArray(headerValue)) return headerValue[0]
  }
  return undefined
}

function extractNodeWebhookHeaders(request: IncomingMessage): LarkWebhookHeaders {
  return {
    timestamp: readSingleHeader(request, HEADER_TIMESTAMP),
    nonce: readSingleHeader(request, HEADER_NONCE),
    signature: readSingleHeader(request, HEADER_SIGNATURE),
  }
}

function extractFetchWebhookHeaders(headers: Headers): LarkWebhookHeaders {
  return {
    timestamp: headers.get(HEADER_TIMESTAMP) ?? undefined,
    nonce: headers.get(HEADER_NONCE) ?? undefined,
    signature: headers.get(HEADER_SIGNATURE) ?? undefined,
  }
}

function extractRequestPathname(rawUrl: string | undefined): string {
  if (rawUrl === undefined) return '/'
  const queryIndex = rawUrl.indexOf('?')
  return normalizeRoutePath(queryIndex >= 0 ? rawUrl.slice(0, queryIndex) : rawUrl)
}

function extractFetchRequestPathname(rawUrl: string): string {
  try {
    return normalizeRoutePath(new URL(rawUrl).pathname)
  } catch {
    return extractRequestPathname(rawUrl)
  }
}

function readBoundedRequestBody(
  request: IncomingMessage,
  maxBodyBytes: number,
): Promise<BoundedBodyReadResult> {
  return new Promise((resolve) => {
    const chunks: Buffer[] = []
    let totalBytes = 0
    let isResolved = false

    const finish = (result: BoundedBodyReadResult): void => {
      if (isResolved) return
      isResolved = true
      resolve(result)
    }

    request.on('data', (chunk: Buffer | string) => {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8')
      totalBytes += buffer.byteLength
      if (totalBytes > maxBodyBytes) {
        chunks.length = 0
        request.pause()
        finish({ ok: false, statusCode: HTTP_STATUS_PAYLOAD_TOO_LARGE })
        return
      }
      chunks.push(buffer)
    })
    request.on('end', () => {
      finish({ ok: true, body: Buffer.concat(chunks).toString('utf8') })
    })
    request.on('error', () => {
      finish({ ok: false, statusCode: HTTP_STATUS_BAD_REQUEST })
    })
  })
}

async function readBoundedFetchBody(
  request: Request,
  maxBodyBytes: number,
): Promise<BoundedBodyReadResult> {
  const declaredLength = Number(request.headers.get('content-length'))
  if (Number.isFinite(declaredLength) && declaredLength > maxBodyBytes) {
    return { ok: false, statusCode: HTTP_STATUS_PAYLOAD_TOO_LARGE }
  }
  if (request.body === null) {
    return { ok: true, body: '' }
  }
  const reader = request.body.getReader()
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      totalBytes += value.byteLength
      if (totalBytes > maxBodyBytes) {
        await reader.cancel('payload too large').catch(() => undefined)
        return { ok: false, statusCode: HTTP_STATUS_PAYLOAD_TOO_LARGE }
      }
      chunks.push(value)
    }
  } catch {
    return { ok: false, statusCode: HTTP_STATUS_BAD_REQUEST }
  } finally {
    reader.releaseLock()
  }
  return { ok: true, body: Buffer.concat(chunks, totalBytes).toString('utf8') }
}

function buildFetchJsonResponse(reply: HttpJsonReply): Response {
  return new Response(JSON.stringify(reply.body), {
    status: reply.statusCode,
    headers: { 'Content-Type': JSON_CONTENT_TYPE },
  })
}

function writeJsonResponse(
  response: ServerResponse,
  reply: HttpJsonReply,
  shouldCloseConnection = false,
): void {
  if (response.writableEnded) return
  const payload = JSON.stringify(reply.body)
  response.writeHead(reply.statusCode, {
    'Content-Type': JSON_CONTENT_TYPE,
    'Content-Length': Buffer.byteLength(payload, 'utf8'),
    ...(shouldCloseConnection ? { Connection: 'close' } : {}),
  })
  response.end(payload)
}

/**
 * Lark/Feishu HTTP Webhook adapter with signature/token verification, AES-256-CBC
 * decryption, `url_verification`, bounded LRU `event_id` deduplication, and dynamic port `0`.
 */
export class LarkWebhookAdapter extends Adapter {
  readonly platform = LARK_PLATFORM

  private readonly config: LarkConfig
  private readonly getSecret: LarkSecretLookupFn
  private readonly tokenManager: LarkTokenManager
  private readonly apiClient: LarkApiClient
  private readonly deduplicator: BoundedEventDeduplicator
  private readonly now: () => number
  private readonly webuiHostOverride: string | undefined
  private readonly roleSyncBudgetMs: number
  private activeBot: LarkBot | null = null
  private disposeBot: Disposable | null = null
  private server: Server | null = null
  private detachWebuiRoute: Disposable | null = null
  private isMountedOnWebui = false
  private detachAbort: (() => void) | null = null
  private stopPromise: Promise<void> | null = null
  private isStopped = false

  /**
   * Construct a {@link LarkWebhookAdapter}.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated Lark adapter configuration (`mode: 'webhook'`).
   * @param options - Optional `fetchFn`, `getSecret`, and clock overrides.
   */
  constructor(ctx: Context, config: LarkConfig, options: LarkWebhookAdapterOptions = {}) {
    super(ctx)
    this.config = config
    this.now = options.now ?? Date.now
    this.webuiHostOverride = options.webuiHost
    this.roleSyncBudgetMs = options.roleSyncBudgetMs ?? DEFAULT_WEBHOOK_ROLE_SYNC_BUDGET_MS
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

  /** Actual TCP port bound by the standalone HTTP server, or `null` when not listening. */
  get listeningPort(): number | null {
    const address = this.server?.address()
    if (address === null || address === undefined || typeof address === 'string') return null
    return (address as AddressInfo).port
  }

  /** Registered {@link LarkBot} instance managed by this adapter, if started. */
  get bot(): LarkBot | null {
    return this.activeBot
  }

  /** Shared {@link LarkTokenManager} backing authenticated API calls. */
  get tenantTokenManager(): LarkTokenManager {
    return this.tokenManager
  }

  override async start(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return
    this.isStopped = false
    this.stopPromise = null
    this.bindAbortSignal(signal)

    try {
      const bot = await this.initializeBot(signal)
      if (this.isStopped || signal.aborted) {
        await this.stop()
        return
      }
      const routePath = normalizeRoutePath(this.config.webhook.path)
      if (!this.config.webhook.mountOnWebui || !this.hasMountedOnWebui(routePath)) {
        await this.startHttpServer(this.config.webhook.host, this.config.webhook.port, routePath)
      }
      if (this.isStopped || signal.aborted) {
        await this.stop()
        return
      }
      bot.setStatus(LoginStatus.ONLINE, 'lark webhook listening')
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

  private async initializeBot(signal: AbortSignal): Promise<LarkBot> {
    const profile = await resolveInitialLarkBotProfile(this.config, this.apiClient, signal)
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

  private hasMountedOnWebui(routePath: string): boolean {
    const webui = this.ctx.get(WEBUI_SERVICE_KEY as never, true) as
      | LarkWebuiHttpHostSeam
      | undefined
    if (webui === undefined || typeof webui.registerPublicApp !== 'function') {
      return false
    }
    const mountBasePath = resolveLarkWebuiMountPath(routePath)
    this.detachWebuiRoute = webui.registerPublicApp(
      mountBasePath,
      {
        fetch: (request: Request) => this.handleWebuiFetchRequest(request, routePath),
      },
      { pluginId: LARK_WEBUI_PLUGIN_ID },
    )
    this.isMountedOnWebui = true
    if (this.config.allowInsecureLocalOnly && !this.isEffectiveHostLoopback()) {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn(
          { webuiHost: this.resolveWebuiBindHost() ?? 'unknown' },
          'allowInsecureLocalOnly is disabled while mountOnWebui is active because WebUI host is not verified as loopback',
        )
    }
    return true
  }

  private async handleWebuiFetchRequest(request: Request, expectedPath: string): Promise<Response> {
    const pathname = extractFetchRequestPathname(request.url)
    if (pathname !== '/' && pathname !== expectedPath) {
      return buildFetchJsonResponse({
        statusCode: HTTP_STATUS_NOT_FOUND,
        body: { error: 'not_found' },
      })
    }
    if (request.method.toUpperCase() !== 'POST') {
      return buildFetchJsonResponse({
        statusCode: HTTP_STATUS_METHOD_NOT_ALLOWED,
        body: { error: 'method_not_allowed' },
      })
    }
    const bodyRead = await readBoundedFetchBody(request, this.config.webhook.maxBodyBytes)
    if (!bodyRead.ok) {
      return buildFetchJsonResponse({
        statusCode: bodyRead.statusCode,
        body: { error: 'payload_rejected' },
      })
    }
    const reply = await this.executeWebhookProcessing(
      extractFetchWebhookHeaders(request.headers),
      bodyRead.body,
    )
    return buildFetchJsonResponse(reply)
  }

  private async startHttpServer(host: string, port: number, routePath: string): Promise<void> {
    const server = createServer((request, response) => {
      void this.handleHttpRequest(request, response, routePath)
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

  private async handleHttpRequest(
    request: IncomingMessage,
    response: ServerResponse,
    expectedPath: string,
  ): Promise<void> {
    if (extractRequestPathname(request.url) !== expectedPath) {
      writeJsonResponse(response, {
        statusCode: HTTP_STATUS_NOT_FOUND,
        body: { error: 'not_found' },
      })
      return
    }
    if (request.method !== 'POST') {
      writeJsonResponse(response, {
        statusCode: HTTP_STATUS_METHOD_NOT_ALLOWED,
        body: { error: 'method_not_allowed' },
      })
      return
    }

    const bodyRead = await readBoundedRequestBody(request, this.config.webhook.maxBodyBytes)
    if (!bodyRead.ok) {
      writeJsonResponse(
        response,
        { statusCode: bodyRead.statusCode, body: { error: 'payload_rejected' } },
        bodyRead.statusCode === HTTP_STATUS_PAYLOAD_TOO_LARGE,
      )
      return
    }

    const reply = await this.executeWebhookProcessing(
      extractNodeWebhookHeaders(request),
      bodyRead.body,
    )
    writeJsonResponse(response, reply)
  }

  private async executeWebhookProcessing(
    headers: LarkWebhookHeaders,
    rawBody: string,
  ): Promise<HttpJsonReply> {
    try {
      return await this.processWebhookBody(headers, rawBody)
    } catch (error: unknown) {
      const secrets = collectLarkSecretsForScrubbing(this.config, this.getSecret, [
        this.tokenManager.cachedTokenForRedaction,
      ])
      this.ctx
        .logger(LOGGER_SCOPE)
        .error(
          { err: sanitizeLarkError(error, secrets) },
          'unexpected Lark webhook processing error',
        )
      return {
        statusCode: HTTP_STATUS_INTERNAL_ERROR,
        body: { error: 'internal_error' },
      }
    }
  }

  private async processWebhookBody(
    headers: LarkWebhookHeaders,
    rawBody: string,
  ): Promise<HttpJsonReply> {
    const verified = this.verifyAndDecodeWebhookBody(headers, rawBody)
    if (!verified.ok) return verified.reply

    if (verified.payload.type === URL_VERIFICATION_TYPE) {
      return this.handleUrlVerification(verified.payload)
    }

    if (this.activeBot === null) {
      return { statusCode: HTTP_STATUS_OK, body: { code: 0, msg: 'bot_unavailable' } }
    }

    const eventId = extractLarkEventId(verified.payload)
    if (eventId !== undefined && !this.deduplicator.tryReserve(eventId)) {
      return { statusCode: HTTP_STATUS_OK, body: { code: 0, msg: 'duplicate_ignored' } }
    }

    try {
      const dispatched = await dispatchLarkInboundPayload(
        this.ctx,
        this.activeBot,
        verified.payload,
        this.config.webhook.cardAckWaitMs,
        { roleSyncBudgetMs: this.roleSyncBudgetMs },
      )
      if (eventId !== undefined && !this.isStopped) {
        this.deduplicator.commit(eventId)
      }
      return {
        statusCode: HTTP_STATUS_OK,
        body: dispatched.cardResponse
          ? (dispatched.cardResponse as unknown as Readonly<Record<string, unknown>>)
          : { code: 0, msg: 'ok' },
      }
    } catch (error: unknown) {
      if (eventId !== undefined) this.deduplicator.release(eventId)
      throw error
    }
  }

  private verifyAndDecodeWebhookBody(
    headers: LarkWebhookHeaders,
    rawBody: string,
  ):
    | { readonly ok: true; readonly payload: RawLarkInboundPayload }
    | { readonly ok: false; readonly reply: HttpJsonReply } {
    const encryptKey = resolveLarkEncryptKey(this.config, this.getSecret)
    const verificationToken = resolveLarkVerificationToken(this.config, this.getSecret)
    if (
      encryptKey === undefined &&
      verificationToken === undefined &&
      !this.isInsecureLocalBypassAllowed()
    ) {
      return {
        ok: false,
        reply: {
          statusCode: HTTP_STATUS_UNAUTHORIZED,
          body: { error: WEBHOOK_CREDENTIALS_UNCONFIGURED_ERROR },
        },
      }
    }
    const sigError = this.checkRequestSignature(headers, rawBody, encryptKey)
    if (sigError !== null) return { ok: false, reply: sigError }

    const decoded = this.decodeWebhookPayload(rawBody, encryptKey)
    if (!decoded.ok) return decoded

    if (
      verificationToken !== undefined &&
      !verifyLarkVerificationToken(extractLarkVerificationToken(decoded.payload), verificationToken)
    ) {
      return {
        ok: false,
        reply: {
          statusCode: HTTP_STATUS_UNAUTHORIZED,
          body: { error: 'invalid_verification_token' },
        },
      }
    }
    return decoded
  }

  private isInsecureLocalBypassAllowed(): boolean {
    return this.config.allowInsecureLocalOnly === true && this.isEffectiveHostLoopback()
  }

  private isEffectiveHostLoopback(): boolean {
    if (!this.isMountedOnWebui) {
      return isLoopbackBindHost(this.config.webhook.host)
    }
    const webuiHost = this.resolveWebuiBindHost()
    return webuiHost !== undefined && isLoopbackBindHost(webuiHost)
  }

  private resolveWebuiBindHost(): string | undefined {
    if (this.webuiHostOverride !== undefined) return this.webuiHostOverride
    const configService = this.ctx.get(CONFIG_SERVICE_KEY as never, true) as
      | {
          readonly getSnapshot?: () => {
            readonly data?: { readonly webui?: { readonly host?: string } }
          }
        }
      | undefined
    const configuredHost = configService?.getSnapshot?.()?.data?.webui?.host
    return typeof configuredHost === 'string' && configuredHost.trim().length > 0
      ? configuredHost
      : undefined
  }

  private checkRequestSignature(
    headers: LarkWebhookHeaders,
    rawBody: string,
    encryptKey: string | undefined,
  ): HttpJsonReply | null {
    const signature = headers.signature
    if (encryptKey === undefined) {
      if (signature !== undefined) {
        return { statusCode: HTTP_STATUS_UNAUTHORIZED, body: { error: 'unexpected_signature' } }
      }
      return null
    }
    const isValid = verifyLarkSignature({
      timestamp: headers.timestamp,
      nonce: headers.nonce,
      signature,
      rawBody,
      encryptKey,
    })
    return isValid
      ? null
      : { statusCode: HTTP_STATUS_UNAUTHORIZED, body: { error: 'invalid_signature' } }
  }

  private decodeWebhookPayload(
    rawBody: string,
    encryptKey: string | undefined,
  ):
    | { readonly ok: true; readonly payload: RawLarkInboundPayload }
    | { readonly ok: false; readonly reply: HttpJsonReply } {
    const parsed = parseJsonObject(rawBody)
    if (parsed === null) {
      return {
        ok: false,
        reply: { statusCode: HTTP_STATUS_BAD_REQUEST, body: { error: 'invalid_json' } },
      }
    }
    if (typeof parsed.encrypt !== 'string') {
      return { ok: true, payload: parsed as RawLarkInboundPayload }
    }
    if (encryptKey === undefined) {
      return {
        ok: false,
        reply: { statusCode: HTTP_STATUS_UNAUTHORIZED, body: { error: 'missing_encrypt_key' } },
      }
    }
    const plaintext = decryptLarkPayload(parsed.encrypt, encryptKey)
    if (plaintext === null) {
      return {
        ok: false,
        reply: { statusCode: HTTP_STATUS_UNAUTHORIZED, body: { error: 'decryption_failed' } },
      }
    }
    const decryptedObj = parseJsonObject(plaintext)
    if (decryptedObj === null) {
      return {
        ok: false,
        reply: { statusCode: HTTP_STATUS_BAD_REQUEST, body: { error: 'invalid_decrypted_json' } },
      }
    }
    return { ok: true, payload: decryptedObj as RawLarkInboundPayload }
  }

  private handleUrlVerification(payload: RawLarkInboundPayload): HttpJsonReply {
    if (typeof payload.challenge !== 'string' || payload.challenge.length === 0) {
      return { statusCode: HTTP_STATUS_BAD_REQUEST, body: { error: 'missing_challenge' } }
    }
    return { statusCode: HTTP_STATUS_OK, body: { challenge: payload.challenge } }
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
