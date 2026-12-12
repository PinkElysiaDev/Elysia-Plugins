/**
 * Dual-mode Telegram Bot API adapters:
 * - {@link TelegramPollingAdapter}: `getUpdates` long polling with monotonic `offset`
 *   advancement, `AbortSignal` graceful teardown, and exponential backoff.
 * - {@link TelegramWebhookAdapter}: standalone HTTP listener or optional soft-probed
 *   WebUI route mounting with constant-time `X-Telegram-Bot-Api-Secret-Token` auth
 *   and bounded request body size enforcement.
 */

import { createHash, timingSafeEqual } from 'node:crypto'
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http'
import type { AddressInfo } from 'node:net'
import { type ConfigService, type Context, type Disposable, ElysiaError } from '@elysia-ai/kernel'
import { Adapter, createProtocolError, LoginStatus, ProtocolErrorCode } from '@elysia-ai/protocol'
import { TelegramBot } from './bot.ts'
import { sleepWithAbort, TelegramApiClient } from './client.ts'
import {
  createConfigSecretLookup,
  resolveTelegramBotToken,
  resolveTelegramWebhookSecret,
  TELEGRAM_PLATFORM,
  type TelegramConfig,
  TelegramMode,
} from './config.ts'
import { buildTelegramUser, normalizeAndEmitTelegramUpdate } from './normalizer.ts'
import type { FetchLike, SecretLookupFn, SleepFn, TelegramUpdate, TelegramUser } from './types.ts'

const LOGGER_SCOPE = `adapter:${TELEGRAM_PLATFORM}`
const CONFIG_SERVICE_KEY = 'config'
const WEBUI_SERVICE_KEY = 'webui'
const TELEGRAM_SECRET_TOKEN_HEADER = 'x-telegram-bot-api-secret-token'
const HTTP_METHOD_POST = 'POST'
const HTTP_STATUS_OK = 200
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const BACKOFF_EXPONENT_BASE = 2
const MAX_EXPONENT = 16
const MAX_SEEN_WEBHOOK_UPDATES = 1_024
const POLLING_TIMEOUT_BUFFER_MS = 5_000
const SECONDS_TO_MS = 1_000
const WEBHOOK_OK_BODY = '{"ok":true}'
const WEBHOOK_JSON_CONTENT_TYPE = 'application/json; charset=utf-8'
const WEBUI_ROOT_PATH = '/'

/** Owning plugin ID passed to `WebuiService.registerPublicApp` for namespace verification. */
export const TELEGRAM_PLUGIN_ID = 'adapter-telegram' as const

/** Canonical public mount base path registered on `ctx.webui.registerPublicApp`. */
export const TELEGRAM_WEBUI_PUBLIC_BASE_PATH = `/public/${TELEGRAM_PLUGIN_ID}` as const

/**
 * Minimal Web-standard Fetch sub-app surface consumed by `WebuiService.registerPublicApp`.
 */
export interface TelegramWebuiPublicApp {
  /** Handle a rewritten Web-standard HTTP `Request` under `/public/adapter-telegram`. */
  fetch(request: Request): Promise<Response> | Response
}

/**
 * Structural options matching `WebuiService.registerPublicApp(basePath, subApp, options)`.
 */
export interface TelegramWebuiPublicAppOptions {
  /** Owning plugin identifier enforcing `/public/<pluginId>` namespace ownership. */
  readonly pluginId: string
}

/**
 * Optional soft-probed WebUI public app registrar seam (`ctx.get('webui', true)`),
 * structurally matching `@elysia-ai/webui`'s `WebuiService.registerPublicApp`.
 */
export interface TelegramWebuiHostSeam {
  /** Mount a credential-stripped public sub-app under `/public/adapter-telegram`. */
  registerPublicApp?(
    basePath: string,
    subApp: TelegramWebuiPublicApp,
    options?: TelegramWebuiPublicAppOptions,
  ): Disposable
}

/**
 * Optional runtime/test dependencies accepted by Telegram adapter constructors and factories.
 */
export interface TelegramAdapterOptions {
  /** Injectable `fetch` implementation for network-free deterministic tests. */
  readonly fetchFn?: FetchLike
  /** Injectable abort-aware sleep function for deterministic retry/backoff tests. */
  readonly sleepFn?: SleepFn
  /** Optional custom monotonic clock forwarded to {@link TelegramBot}. */
  readonly now?: () => number
  /** Optional secret lookup overriding `ctx.get('config', true)?.getSecret`. */
  readonly getSecret?: SecretLookupFn
}

function resolveSecretLookup(
  ctx: Context,
  explicitLookup?: SecretLookupFn,
): SecretLookupFn | undefined {
  if (explicitLookup !== undefined) return explicitLookup
  const configService = ctx.get(CONFIG_SERVICE_KEY as never, true) as
    | Pick<ConfigService, 'getSecret'>
    | undefined
  return configService !== undefined ? createConfigSecretLookup(configService) : undefined
}

function createTelegramApiClient(
  ctx: Context,
  config: TelegramConfig,
  options: TelegramAdapterOptions,
): TelegramApiClient {
  const getSecret = resolveSecretLookup(ctx, options.getSecret)
  return new TelegramApiClient({
    apiBaseUrl: config.apiBaseUrl,
    resolveBotToken: () => resolveTelegramBotToken(config, getSecret),
    requestTimeoutMs: config.requestTimeoutMs,
    maxRetries: config.maxRetries,
    maxRetryAfterMs: config.maxRetryAfterMs,
    fetchFn: options.fetchFn,
    sleepFn: options.sleepFn,
  })
}

async function resolveInitialTelegramBot(
  ctx: Context,
  config: TelegramConfig,
  client: TelegramApiClient,
  options: TelegramAdapterOptions,
  signal: AbortSignal,
): Promise<TelegramBot> {
  if (config.selfId !== undefined) {
    return new TelegramBot(ctx, config.selfId, { config, client, now: options.now })
  }
  const me = await client.callMethod<TelegramUser>('getMe', {}, { signal })
  const bot = new TelegramBot(ctx, String(me.id), { config, client, now: options.now })
  bot.setUser(buildTelegramUser(me))
  return bot
}

function normalizeRoutePath(rawPath: string): string {
  return rawPath.startsWith('/') ? rawPath : `/${rawPath}`
}

function resolveWebuiSubPath(routePath: string): string {
  if (routePath === TELEGRAM_WEBUI_PUBLIC_BASE_PATH) return WEBUI_ROOT_PATH
  const prefixWithSlash = `${TELEGRAM_WEBUI_PUBLIC_BASE_PATH}/`
  if (routePath.startsWith(prefixWithSlash)) {
    return routePath.slice(TELEGRAM_WEBUI_PUBLIC_BASE_PATH.length)
  }
  return routePath
}

function createPayloadTooLargeError(maxBytes: number, declaredLength?: number): Error {
  const message =
    declaredLength !== undefined
      ? `Telegram webhook payload (${declaredLength} bytes) exceeds limit (${maxBytes} bytes)`
      : `Telegram webhook payload exceeds limit (${maxBytes} bytes)`
  return createProtocolError({
    code: ProtocolErrorCode.MEDIA_TOO_LARGE,
    message,
    httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
  })
}

function readHeaderValue(
  headers: Readonly<Record<string, string | string[] | undefined>>,
  name: string,
): string | undefined {
  const lowerName = name.toLowerCase()
  const direct = headers[lowerName]
  const raw =
    direct !== undefined
      ? direct
      : Object.entries(headers).find(([key]) => key.toLowerCase() === lowerName)?.[1]
  if (typeof raw === 'string') return raw
  if (Array.isArray(raw)) return raw[0]
  return undefined
}

function isTelegramUpdateRecord(value: unknown): value is TelegramUpdate {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  const candidate = value as { update_id?: unknown }
  return typeof candidate.update_id === 'number' && Number.isInteger(candidate.update_id)
}

/**
 * Verify Telegram's `X-Telegram-Bot-Api-Secret-Token` header against `expectedSecret`
 * using SHA-256 fixed-length digests and `crypto.timingSafeEqual`.
 *
 * @param receivedHeader - Received header string from the incoming HTTP request.
 * @param expectedSecret - Expected secret token configured for the webhook.
 * @returns `true` if and only if both values are non-empty and match in constant time.
 */
export function verifyTelegramWebhookSecret(
  receivedHeader: string | undefined,
  expectedSecret: string,
): boolean {
  if (receivedHeader === undefined || receivedHeader.length === 0 || expectedSecret.length === 0) {
    return false
  }
  const leftDigest = createHash('sha256').update(receivedHeader, 'utf8').digest()
  const rightDigest = createHash('sha256').update(expectedSecret, 'utf8').digest()
  return timingSafeEqual(leftDigest, rightDigest)
}

function readBoundedHttpBody(request: IncomingMessage, maxBytes: number): Promise<Buffer> {
  const declaredLength = Number(readHeaderValue(request.headers, 'content-length'))
  if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
    request.pause()
    return Promise.reject(createPayloadTooLargeError(maxBytes, declaredLength))
  }

  return new Promise<Buffer>((resolve, reject) => {
    const chunks: Buffer[] = []
    let totalBytes = 0
    let isSettled = false

    const fail = (error: Error): void => {
      if (isSettled) return
      isSettled = true
      reject(error)
    }

    request.on('data', (chunk: Buffer) => {
      if (isSettled) return
      totalBytes += chunk.byteLength
      if (totalBytes > maxBytes) {
        // Pause intake without destroying the socket so HTTP 413 flushes cleanly before close.
        chunks.length = 0
        request.pause()
        fail(createPayloadTooLargeError(maxBytes))
        return
      }
      chunks.push(chunk)
    })
    request.on('end', () => {
      if (isSettled) return
      isSettled = true
      resolve(Buffer.concat(chunks, totalBytes))
    })
    request.on('error', (error) => fail(error))
  })
}

async function readBoundedWebRequestBody(request: Request, maxBytes: number): Promise<Buffer> {
  const declaredLength = Number(request.headers.get('content-length'))
  if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
    throw createPayloadTooLargeError(maxBytes, declaredLength)
  }
  if (request.body === null) return Buffer.alloc(0)

  const reader = request.body.getReader()
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      totalBytes += value.byteLength
      if (totalBytes > maxBytes) {
        await reader.cancel().catch(() => undefined)
        throw createPayloadTooLargeError(maxBytes)
      }
      chunks.push(value)
    }
  } finally {
    reader.releaseLock()
  }
  return Buffer.concat(chunks, totalBytes)
}

function computePollingErrorDelayMs(
  error: unknown,
  config: TelegramConfig,
  attempt: number,
): number {
  if (ElysiaError.is(error) && error.code === ProtocolErrorCode.RATE_LIMITED) {
    const retryAfterMs = error.details?.retryAfterMs
    if (typeof retryAfterMs === 'number' && Number.isFinite(retryAfterMs) && retryAfterMs > 0) {
      return Math.ceil(retryAfterMs)
    }
  }
  const exponent = Math.min(attempt, MAX_EXPONENT)
  return Math.min(
    config.polling.backoffMaxMs,
    config.polling.backoffBaseMs * BACKOFF_EXPONENT_BASE ** exponent,
  )
}

/**
 * Mode A: Telegram Bot API long-polling adapter (`getUpdates`) with monotonic `offset`
 * advancement, exponential backoff, and deterministic `AbortSignal` teardown.
 */
export class TelegramPollingAdapter extends Adapter {
  readonly platform = TELEGRAM_PLATFORM

  private readonly config: TelegramConfig
  private readonly options: TelegramAdapterOptions
  private readonly client: TelegramApiClient
  private readonly sleepFn: SleepFn
  private bot: TelegramBot | null = null
  private disposeBot: Disposable | null = null
  private loopController: AbortController | null = null
  private detachParentAbort: (() => void) | null = null
  private pollingLoopPromise: Promise<void> | null = null
  private stopPromise: Promise<void> | null = null
  private nextOffset: number | undefined
  private isStopped = false

  /**
   * Construct a {@link TelegramPollingAdapter}.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated Telegram adapter configuration (`mode: 'polling'`).
   * @param options - Optional injectable `fetchFn`, `sleepFn`, `now`, and `getSecret`.
   */
  constructor(ctx: Context, config: TelegramConfig, options: TelegramAdapterOptions = {}) {
    super(ctx)
    this.config = config
    this.options = options
    this.client = createTelegramApiClient(ctx, config, options)
    this.sleepFn = options.sleepFn ?? sleepWithAbort
  }

  /** Monotonically advancing `offset` parameter sent to the next `getUpdates` poll. */
  get currentOffset(): number | undefined {
    return this.nextOffset
  }

  /** Active {@link TelegramBot} registered with `ctx.protocol`, or `null` when stopped. */
  get activeBot(): TelegramBot | null {
    return this.bot
  }

  override async start(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return
    this.isStopped = false
    this.stopPromise = null

    const loopController = new AbortController()
    this.loopController = loopController
    const onParentAbort = (): void => {
      void this.stop()
    }
    signal.addEventListener('abort', onParentAbort, { once: true })
    this.detachParentAbort = () => signal.removeEventListener('abort', onParentAbort)

    let bot: TelegramBot
    try {
      // Unconditionally clear any stale webhook before polling to prevent infinite 409 Conflict loops.
      await this.client.callMethod(
        'deleteWebhook',
        { drop_pending_updates: this.config.polling.shouldDropPendingUpdates },
        { signal: loopController.signal },
      )
      bot = await resolveInitialTelegramBot(
        this.ctx,
        this.config,
        this.client,
        this.options,
        loopController.signal,
      )
    } catch (error: unknown) {
      await this.stop()
      throw error
    }
    if (this.isStopped || signal.aborted) {
      bot.dispose()
      await this.stop()
      return
    }

    this.bot = bot
    this.bots.add(bot)
    this.disposeBot = this.ctx.protocol.registerBot(bot)
    bot.setStatus(LoginStatus.ONLINE, 'telegram polling started')
    this.pollingLoopPromise = this.runPollingLoop(bot, loopController.signal)
  }

  override stop(): Promise<void> {
    if (this.stopPromise !== null) return this.stopPromise
    this.isStopped = true
    this.stopPromise = this.performStop()
    return this.stopPromise
  }

  private async performStop(): Promise<void> {
    this.detachParentAbort?.()
    this.detachParentAbort = null
    this.loopController?.abort()
    this.loopController = null

    const activeLoop = this.pollingLoopPromise
    this.pollingLoopPromise = null
    if (activeLoop !== null) {
      await activeLoop.catch(() => undefined)
    }

    this.bot?.dispose()
    this.disposeBot?.()
    this.disposeBot = null
    this.bot = null
    this.bots.clear()
  }

  private async runPollingLoop(bot: TelegramBot, signal: AbortSignal): Promise<void> {
    let consecutiveFailures = 0
    const pollTimeoutMs = Math.max(
      this.config.requestTimeoutMs,
      this.config.polling.timeoutSec * SECONDS_TO_MS + POLLING_TIMEOUT_BUFFER_MS,
    )

    while (!this.isStopped && !signal.aborted) {
      try {
        const updates = await this.fetchUpdateBatch(pollTimeoutMs, signal)
        consecutiveFailures = 0
        this.markRecoveredIfNeeded(bot)
        await this.processUpdateBatch(bot, updates, signal)
      } catch (error: unknown) {
        if (this.isStopped || signal.aborted) break
        consecutiveFailures += 1
        await this.handlePollingError(bot, error, consecutiveFailures - 1, signal)
      }
    }
  }

  private markRecoveredIfNeeded(bot: TelegramBot): void {
    if (bot.status !== LoginStatus.ONLINE && !this.isStopped) {
      bot.setStatus(LoginStatus.ONLINE, 'telegram polling recovered')
    }
  }

  private async handlePollingError(
    bot: TelegramBot,
    error: unknown,
    failureIndex: number,
    signal: AbortSignal,
  ): Promise<void> {
    const delayMs = computePollingErrorDelayMs(error, this.config, failureIndex)
    bot.setStatus(LoginStatus.RECONNECTING, 'telegram polling backoff')
    this.ctx
      .logger(LOGGER_SCOPE)
      .warn(
        { err: error, botId: bot.botId, attempt: failureIndex + 1, delayMs },
        'telegram getUpdates failed; backing off',
      )
    await this.waitBackoff(delayMs, signal)
  }

  private fetchUpdateBatch(timeoutMs: number, signal: AbortSignal): Promise<TelegramUpdate[]> {
    const params: Record<string, unknown> = {
      timeout: this.config.polling.timeoutSec,
      limit: this.config.polling.limit,
      allowed_updates: this.config.polling.allowedUpdates,
    }
    if (this.nextOffset !== undefined) {
      params.offset = this.nextOffset
    }
    return this.client.callMethod<TelegramUpdate[]>('getUpdates', params, {
      signal,
      timeoutMs,
      shouldRetryRateLimit: false,
    })
  }

  private async processUpdateBatch(
    bot: TelegramBot,
    updates: readonly TelegramUpdate[],
    signal: AbortSignal,
  ): Promise<void> {
    for (const update of updates) {
      if (this.isStopped || signal.aborted) return
      if (!isTelegramUpdateRecord(update)) continue
      if (this.nextOffset !== undefined && update.update_id < this.nextOffset) {
        continue
      }
      this.nextOffset = update.update_id + 1
      try {
        await normalizeAndEmitTelegramUpdate(this.ctx, bot, update, signal)
      } catch (error: unknown) {
        this.ctx
          .logger(LOGGER_SCOPE)
          .error(
            { err: error, botId: bot.botId, updateId: update.update_id },
            'failed to process telegram polling update',
          )
      }
    }
  }

  private async waitBackoff(delayMs: number, signal: AbortSignal): Promise<void> {
    try {
      await this.sleepFn(delayMs, signal)
    } catch {
      // Expected AbortError when stop() cancels an active backoff wait.
    }
  }
}

/**
 * Mode B: Telegram Bot API Webhook adapter supporting standalone local HTTP servers
 * or optional WebUI route mounting with constant-time `X-Telegram-Bot-Api-Secret-Token`
 * authentication, request body byte limits, and `update_id` deduplication.
 */
export class TelegramWebhookAdapter extends Adapter {
  readonly platform = TELEGRAM_PLATFORM

  private readonly config: TelegramConfig
  private readonly options: TelegramAdapterOptions
  private readonly client: TelegramApiClient
  private readonly getSecret: SecretLookupFn | undefined
  private readonly seenUpdateIds = new Set<number>()
  private bot: TelegramBot | null = null
  private disposeBot: Disposable | null = null
  private server: Server | null = null
  private detachWebuiRoute: Disposable | null = null
  private detachParentAbort: (() => void) | null = null
  private stopPromise: Promise<void> | null = null
  private isStopped = false

  /**
   * Construct a {@link TelegramWebhookAdapter}.
   *
   * @param ctx - Owning plugin context with `protocol` injected.
   * @param config - Validated Telegram adapter configuration (`mode: 'webhook'`).
   * @param options - Optional injectable `fetchFn`, `sleepFn`, `now`, and `getSecret`.
   */
  constructor(ctx: Context, config: TelegramConfig, options: TelegramAdapterOptions = {}) {
    super(ctx)
    this.config = config
    this.options = options
    this.getSecret = resolveSecretLookup(ctx, options.getSecret)
    this.client = createTelegramApiClient(ctx, config, options)
  }

  /** Actual TCP port bound by the standalone HTTP webhook server, or `null` when not listening. */
  get listeningPort(): number | null {
    const address = this.server?.address()
    if (address === null || address === undefined || typeof address === 'string') return null
    return (address as AddressInfo).port
  }

  /** Active {@link TelegramBot} registered with `ctx.protocol`, or `null` when stopped. */
  get activeBot(): TelegramBot | null {
    return this.bot
  }

  override async start(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return
    this.isStopped = false
    this.stopPromise = null

    const onParentAbort = (): void => {
      void this.stop()
    }
    signal.addEventListener('abort', onParentAbort, { once: true })
    this.detachParentAbort = () => signal.removeEventListener('abort', onParentAbort)

    let bot: TelegramBot
    try {
      bot = await resolveInitialTelegramBot(
        this.ctx,
        this.config,
        this.client,
        this.options,
        signal,
      )
    } catch (error: unknown) {
      await this.stop()
      throw error
    }
    if (this.isStopped || signal.aborted) {
      bot.dispose()
      await this.stop()
      return
    }

    this.bot = bot
    this.bots.add(bot)
    this.disposeBot = this.ctx.protocol.registerBot(bot)

    try {
      await this.startIngressHost()
      await this.registerWebhookIfConfigured(signal)
    } catch (error: unknown) {
      await this.stop()
      throw error
    }

    if (this.isStopped || signal.aborted) {
      await this.stop()
      return
    }
    bot.setStatus(LoginStatus.ONLINE, 'telegram webhook listening')
  }

  override stop(): Promise<void> {
    if (this.stopPromise !== null) return this.stopPromise
    this.isStopped = true
    this.stopPromise = this.performStop()
    return this.stopPromise
  }

  /**
   * Authenticate `X-Telegram-Bot-Api-Secret-Token`, enforce body size limits, parse
   * the JSON update, deduplicate `update_id`, and emit the protocol event.
   *
   * @param rawBody - Raw UTF-8 JSON webhook payload buffer.
   * @param secretTokenHeader - Received `X-Telegram-Bot-Api-Secret-Token` header value.
   * @returns HTTP status code (`200`, `400`, `401`, or `413`).
   */
  async handleWebhookPayload(rawBody: Buffer, secretTokenHeader?: string): Promise<number> {
    if (!this.isAuthorizedSecretToken(secretTokenHeader)) {
      return HTTP_STATUS_UNAUTHORIZED
    }
    return this.processAuthorizedWebhookBody(rawBody)
  }

  private async processAuthorizedWebhookBody(rawBody: Buffer): Promise<number> {
    if (rawBody.byteLength > this.config.webhook.maxBodyBytes) {
      return HTTP_STATUS_PAYLOAD_TOO_LARGE
    }

    let parsed: unknown
    try {
      parsed = JSON.parse(rawBody.toString('utf8')) as unknown
    } catch {
      return HTTP_STATUS_BAD_REQUEST
    }
    if (!isTelegramUpdateRecord(parsed)) {
      return HTTP_STATUS_BAD_REQUEST
    }
    if (!this.recordUpdateId(parsed.update_id)) {
      return HTTP_STATUS_OK
    }

    if (this.bot !== null) {
      await normalizeAndEmitTelegramUpdate(this.ctx, this.bot, parsed)
    }
    return HTTP_STATUS_OK
  }

  private async performStop(): Promise<void> {
    this.detachParentAbort?.()
    this.detachParentAbort = null
    this.detachWebuiRoute?.()
    this.detachWebuiRoute = null

    this.bot?.dispose()
    this.disposeBot?.()
    this.disposeBot = null
    this.bot = null
    this.bots.clear()
    this.seenUpdateIds.clear()

    const activeServer = this.server
    this.server = null
    if (activeServer !== null) {
      await new Promise<void>((resolve) => {
        activeServer.close(() => resolve())
      })
    }
  }

  private async startIngressHost(): Promise<void> {
    const routePath = normalizeRoutePath(this.config.webhook.path)
    if (this.config.webhook.mountOnWebui && this.tryMountOnWebui(routePath)) {
      return
    }
    await this.startStandaloneServer(this.config.webhook.host, this.config.webhook.port, routePath)
  }

  private tryMountOnWebui(routePath: string): boolean {
    const webui = this.ctx.get(WEBUI_SERVICE_KEY as never, true) as
      | TelegramWebuiHostSeam
      | undefined
    if (webui === undefined || typeof webui.registerPublicApp !== 'function') {
      this.ctx
        .logger(LOGGER_SCOPE)
        .warn(
          { path: routePath, publicBasePath: TELEGRAM_WEBUI_PUBLIC_BASE_PATH },
          'webui service unavailable for telegram webhook mount; falling back to standalone server',
        )
      return false
    }
    const expectedSubPath = resolveWebuiSubPath(routePath)
    const subApp: TelegramWebuiPublicApp = {
      fetch: (request) => this.handleWebuiRequest(request, expectedSubPath),
    }
    this.detachWebuiRoute = webui.registerPublicApp(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, subApp, {
      pluginId: TELEGRAM_PLUGIN_ID,
    })
    return true
  }

  private async handleWebuiRequest(request: Request, expectedSubPath: string): Promise<Response> {
    const requestPath = new URL(request.url).pathname
    if (requestPath !== WEBUI_ROOT_PATH && requestPath !== expectedSubPath) {
      return new Response(null, { status: HTTP_STATUS_NOT_FOUND })
    }
    if (request.method.toUpperCase() !== HTTP_METHOD_POST) {
      return new Response(null, { status: HTTP_STATUS_METHOD_NOT_ALLOWED })
    }

    const secretHeader = request.headers.get(TELEGRAM_SECRET_TOKEN_HEADER) ?? undefined
    if (!this.isAuthorizedSecretToken(secretHeader)) {
      return new Response(null, { status: HTTP_STATUS_UNAUTHORIZED })
    }

    try {
      const rawBody = await readBoundedWebRequestBody(request, this.config.webhook.maxBodyBytes)
      const status = await this.processAuthorizedWebhookBody(rawBody)
      if (status === HTTP_STATUS_OK) {
        return new Response(WEBHOOK_OK_BODY, {
          status: HTTP_STATUS_OK,
          headers: { 'content-type': WEBHOOK_JSON_CONTENT_TYPE },
        })
      }
      return new Response(null, { status })
    } catch (error: unknown) {
      const status = ElysiaError.is(error) ? error.httpStatus : HTTP_STATUS_BAD_REQUEST
      return new Response(null, { status })
    }
  }

  private async startStandaloneServer(
    host: string,
    port: number,
    routePath: string,
  ): Promise<void> {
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
    if (request.method !== HTTP_METHOD_POST) {
      response.statusCode = HTTP_STATUS_METHOD_NOT_ALLOWED
      response.end()
      return
    }

    const secretHeader = readHeaderValue(request.headers, TELEGRAM_SECRET_TOKEN_HEADER)
    if (!this.isAuthorizedSecretToken(secretHeader)) {
      request.resume()
      response.statusCode = HTTP_STATUS_UNAUTHORIZED
      response.end()
      return
    }

    await this.readAndDispatchHttpBody(request, response)
  }

  private async readAndDispatchHttpBody(
    request: IncomingMessage,
    response: ServerResponse,
  ): Promise<void> {
    try {
      const rawBody = await readBoundedHttpBody(request, this.config.webhook.maxBodyBytes)
      const status = await this.processAuthorizedWebhookBody(rawBody)
      response.statusCode = status
      if (status === HTTP_STATUS_OK) {
        response.setHeader('content-type', WEBHOOK_JSON_CONTENT_TYPE)
        response.end(WEBHOOK_OK_BODY)
        return
      }
      response.end()
    } catch (error: unknown) {
      const status = ElysiaError.is(error) ? error.httpStatus : HTTP_STATUS_BAD_REQUEST
      response.statusCode = status
      if (status === HTTP_STATUS_PAYLOAD_TOO_LARGE) {
        response.setHeader('connection', 'close')
        response.end(() => {
          request.socket?.end()
        })
        return
      }
      response.end()
    }
  }

  private isAuthorizedSecretToken(receivedHeader: string | undefined): boolean {
    try {
      const expectedSecret = resolveTelegramWebhookSecret(this.config, this.getSecret)
      return verifyTelegramWebhookSecret(receivedHeader, expectedSecret)
    } catch {
      return false
    }
  }

  private async registerWebhookIfConfigured(signal: AbortSignal): Promise<void> {
    if (!this.config.webhook.shouldRegisterWebhook || this.config.webhook.publicUrl === undefined) {
      return
    }
    const secretToken = resolveTelegramWebhookSecret(this.config, this.getSecret)
    await this.client.callMethod(
      'setWebhook',
      {
        url: this.config.webhook.publicUrl,
        secret_token: secretToken,
        allowed_updates: this.config.polling.allowedUpdates,
      },
      { signal, extraSecrets: [secretToken] },
    )
  }

  private recordUpdateId(updateId: number): boolean {
    if (this.seenUpdateIds.has(updateId)) return false
    if (this.seenUpdateIds.size >= MAX_SEEN_WEBHOOK_UPDATES) {
      const oldest = this.seenUpdateIds.values().next().value
      if (oldest !== undefined) this.seenUpdateIds.delete(oldest)
    }
    this.seenUpdateIds.add(updateId)
    return true
  }
}

/** Union of both concrete Telegram Bot API transport adapters. */
export type TelegramAdapter = TelegramPollingAdapter | TelegramWebhookAdapter

/**
 * Instantiate the appropriate Telegram Bot API adapter (`polling` or `webhook`)
 * based on validated {@link TelegramConfig.mode}.
 *
 * @param ctx - Owning plugin context with `protocol` injected.
 * @param config - Validated {@link TelegramConfig}.
 * @param options - Optional injectable `fetchFn`, `sleepFn`, `now`, and `getSecret`.
 * @returns Concrete {@link TelegramAdapter}.
 */
export function createTelegramAdapter(
  ctx: Context,
  config: TelegramConfig,
  options: TelegramAdapterOptions = {},
): TelegramAdapter {
  switch (config.mode) {
    case TelegramMode.POLLING:
      return new TelegramPollingAdapter(ctx, config, options)
    case TelegramMode.WEBHOOK:
      return new TelegramWebhookAdapter(ctx, config, options)
  }
}
