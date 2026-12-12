/**
 * Discord REST API v10 client with dynamic `Authorization: Bot <token>` resolution,
 * per-route rate-limit bucket tracking (`X-RateLimit-Remaining` / `X-RateLimit-Reset-After`),
 * automatic `429 retry_after` backoff, `AbortSignal` support, and zero secret leakage.
 */

import type { CancellableOptions, Context } from '@elysia-ai/kernel'
import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import {
  type DiscordConfig,
  resolveDiscordBotToken,
  sanitizeDiscordError,
  scrubDiscordSecret,
} from './config.ts'
import { DISCORD_PLATFORM_KEY, DISCORD_USER_AGENT } from './constants.ts'
import type { DiscordUploadAttachment, FetchLike, SecretLookupFn, SleepFn } from './types.ts'

const LOGGER_SCOPE = `adapter:${DISCORD_PLATFORM_KEY}:rest`
const TRAILING_SLASHES_PATTERN = /\/+$/
const SNOWFLAKE_PATTERN = /^\d{15,22}$/
const MAJOR_PARAM_SEGMENTS: ReadonlySet<string> = new Set(['channels', 'guilds'])
const TOKEN_BEARING_SEGMENTS: ReadonlySet<string> = new Set(['webhooks', 'interactions'])
const JSON_CONTENT_TYPE = 'application/json; charset=utf-8'
const SECONDS_TO_MS = 1_000
const HTTP_STATUS_NO_CONTENT = 204
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const HTTP_STATUS_BAD_GATEWAY = 502
const MAX_TRACKED_BUCKETS = 2_048
const ABORT_ERROR_NAME = 'AbortError'
const DEFAULT_ABORT_MESSAGE = 'Discord REST request aborted'
const BUCKET_KEY_DELIMITER = ':'
const REDACTED_TOKEN_SEGMENT = ':token'
const NORMALIZED_ID_SEGMENT = ':id'
const TOKEN_SEGMENT_OFFSET = 2

/** Injectable runtime dependencies accepted by {@link DiscordRestClient}. */
export interface DiscordRestClientOptions {
  /** Validated Discord adapter configuration. */
  readonly config: DiscordConfig
  /** Dynamic secret lookup backed by `ctx.config.getSecret()`. */
  readonly getSecret?: SecretLookupFn
  /** Optional injectable `fetch` implementation for deterministic local tests. */
  readonly fetchFn?: FetchLike
  /** Optional wall-clock returning epoch milliseconds (defaults to `Date.now`). */
  readonly now?: () => number
  /** Optional abortable sleep function for deterministic rate-limit backoff tests. */
  readonly sleep?: SleepFn
}

/** Per-request options forwarded to {@link DiscordRestClient.request}. */
export interface DiscordRestRequestOptions extends CancellableOptions {
  /** JSON request body serialized as `application/json` or `payload_json` when files exist. */
  readonly body?: unknown
  /** Optional binary attachments uploaded as Discord `files[n]` multipart fields. */
  readonly attachments?: readonly DiscordUploadAttachment[]
  /** When `true`, skips the `Authorization: Bot` header (for interaction/webhook token routes). */
  readonly isUnauthenticated?: boolean
  /** Additional sensitive strings (e.g. one-time interaction tokens) scrubbed from all errors. */
  readonly extraSecrets?: readonly string[]
}

interface RouteBucketState {
  remaining: number
  resetAtMs: number
  serialTail: Promise<void>
}

interface ParsedRateLimit429 {
  readonly retryAfterMs: number
  readonly isGlobal: boolean
}

function createAbortReason(signal: AbortSignal): unknown {
  return signal.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME)
}

/**
 * Wait `delayMs` milliseconds while rejecting immediately if `signal` aborts.
 *
 * @param delayMs - Delay duration in milliseconds.
 * @param signal - Optional cancellation signal.
 */
export function sleepWithAbort(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(createAbortReason(signal))
  }
  if (delayMs <= 0) return Promise.resolve()

  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer)
      reject(
        signal !== undefined
          ? createAbortReason(signal)
          : new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME),
      )
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, delayMs)
    timer.unref?.()
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

const DEFAULT_MAJOR_PARAM_SCOPE = 'none'

function splitPathSegments(rawPath: string): readonly string[] {
  const queryIndex = rawPath.indexOf('?')
  const pathOnly = queryIndex >= 0 ? rawPath.slice(0, queryIndex) : rawPath
  return pathOnly.split('/').filter((segment) => segment.length > 0)
}

function extractMajorParamScope(rawPath: string): string {
  const segments = splitPathSegments(rawPath)
  for (let index = 0; index < segments.length - 1; index += 1) {
    const segment = segments[index]
    const nextSegment = segments[index + 1]
    if (segment === undefined || nextSegment === undefined) continue
    if (MAJOR_PARAM_SEGMENTS.has(segment) || segment === 'webhooks') {
      return `${segment}/${nextSegment}`
    }
  }
  return DEFAULT_MAJOR_PARAM_SCOPE
}

/**
 * Normalize a Discord REST method and endpoint path into a stable, secret-free route
 * bucket key preserving major channel/guild IDs and masking minor IDs and tokens.
 *
 * @param method - HTTP method (`GET`, `POST`, `PATCH`, `PUT`, `DELETE`).
 * @param rawPath - Relative Discord API path (e.g. `'/channels/123/messages/456'`).
 * @returns Sanitized canonical route bucket key.
 */
export function normalizeDiscordRouteKey(method: string, rawPath: string): string {
  const segments = splitPathSegments(rawPath)
  const normalized: string[] = []

  for (let index = 0; index < segments.length; index += 1) {
    const segment = segments[index]
    if (segment === undefined) continue
    const prev = index > 0 ? segments[index - 1] : undefined
    const prevTwo =
      index >= TOKEN_SEGMENT_OFFSET ? segments[index - TOKEN_SEGMENT_OFFSET] : undefined

    if (prevTwo !== undefined && TOKEN_BEARING_SEGMENTS.has(prevTwo)) {
      normalized.push(REDACTED_TOKEN_SEGMENT)
      continue
    }
    if (
      prev !== undefined &&
      (MAJOR_PARAM_SEGMENTS.has(prev) || TOKEN_BEARING_SEGMENTS.has(prev))
    ) {
      normalized.push(segment)
      continue
    }
    if (SNOWFLAKE_PATTERN.test(segment)) {
      normalized.push(NORMALIZED_ID_SEGMENT)
      continue
    }
    normalized.push(segment)
  }

  return `${method.toUpperCase()}${BUCKET_KEY_DELIMITER}/${normalized.join('/')}`
}

function buildCombinedSignal(
  callerSignal: AbortSignal | undefined,
  timeoutMs: number,
): AbortSignal {
  const timeoutSignal = AbortSignal.timeout(timeoutMs)
  return callerSignal !== undefined ? AbortSignal.any([callerSignal, timeoutSignal]) : timeoutSignal
}

function encodeDiscordRequestBody(
  body: unknown,
  attachments: readonly DiscordUploadAttachment[] | undefined,
): { readonly payload: string | FormData | undefined; readonly contentType?: string } {
  if (attachments !== undefined && attachments.length > 0) {
    const form = new FormData()
    if (body !== undefined) {
      form.append('payload_json', JSON.stringify(body))
    }
    for (let index = 0; index < attachments.length; index += 1) {
      const attachment = attachments[index]
      if (attachment === undefined) continue
      const blob = new Blob([new Uint8Array(attachment.data)], { type: attachment.mime })
      form.append(`files[${index}]`, blob, attachment.filename)
    }
    return { payload: form }
  }
  if (body === undefined) return { payload: undefined }
  return { payload: JSON.stringify(body), contentType: JSON_CONTENT_TYPE }
}

function parsePositiveSecondsHeader(rawValue: string | null): number | null {
  if (rawValue === null) return null
  const parsed = Number(rawValue)
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : null
}

async function parseRateLimit429Response(
  response: Response,
  defaultRetryAfterMs: number,
): Promise<ParsedRateLimit429> {
  let bodyRetryAfterSec: number | null = null
  let isGlobal = response.headers.get('x-ratelimit-global') === 'true'

  try {
    const json = (await response.json()) as {
      readonly retry_after?: unknown
      readonly global?: unknown
    }
    if (typeof json.retry_after === 'number' && Number.isFinite(json.retry_after)) {
      bodyRetryAfterSec = json.retry_after
    }
    if (json.global === true) isGlobal = true
  } catch {
    // Non-JSON 429 body; fall back to HTTP rate-limit headers.
  }

  const headerSec =
    parsePositiveSecondsHeader(response.headers.get('x-ratelimit-reset-after')) ??
    parsePositiveSecondsHeader(response.headers.get('retry-after'))
  const effectiveSec = bodyRetryAfterSec ?? headerSec
  const retryAfterMs =
    effectiveSec !== null
      ? Math.max(1, Math.ceil(effectiveSec * SECONDS_TO_MS))
      : defaultRetryAfterMs

  return { retryAfterMs, isGlobal }
}

async function extractSafeErrorSummary(
  response: Response,
  knownSecrets: readonly string[],
): Promise<{ readonly message: string; readonly discordCode?: number }> {
  let rawMessage = `HTTP ${response.status}`
  let discordCode: number | undefined

  try {
    const text = await response.text()
    if (text.length > 0) {
      const parsed = JSON.parse(text) as { readonly message?: unknown; readonly code?: unknown }
      if (typeof parsed.message === 'string' && parsed.message.length > 0) {
        rawMessage = parsed.message
      }
      if (typeof parsed.code === 'number') {
        discordCode = parsed.code
      }
    }
  } catch {
    // Preserve status-only message on non-JSON upstream error responses.
  }

  return {
    message: scrubDiscordSecret(rawMessage, knownSecrets),
    ...(discordCode !== undefined ? { discordCode } : {}),
  }
}

function collectRequestSecrets(
  activeToken: string | undefined,
  extraSecrets: readonly string[] | undefined,
): readonly string[] {
  const secrets: string[] = []
  if (activeToken !== undefined && activeToken.length > 0) secrets.push(activeToken)
  if (extraSecrets !== undefined) {
    for (const secret of extraSecrets) {
      if (secret.length > 0) secrets.push(secret)
    }
  }
  return secrets
}

/**
 * Discord REST API v10 transport handling dynamic token injection, per-route
 * rate-limit buckets, global/route `429 retry_after` retries, and secret scrubbing.
 */
export class DiscordRestClient {
  private readonly ctx: Context
  private readonly config: DiscordConfig
  private readonly getSecret: SecretLookupFn | undefined
  private readonly fetchFn: FetchLike
  private readonly now: () => number
  private readonly sleep: SleepFn
  private readonly apiBaseUrl: string
  private readonly routeToBucket = new Map<string, string>()
  private readonly buckets = new Map<string, RouteBucketState>()
  private globalResetAtMs = 0

  /**
   * Construct a {@link DiscordRestClient}.
   *
   * @param ctx - Owning adapter plugin context for structured logging.
   * @param options - Validated config, dynamic secret lookup, and optional test seams.
   */
  constructor(ctx: Context, options: DiscordRestClientOptions) {
    this.ctx = ctx
    this.config = options.config
    this.getSecret = options.getSecret
    this.fetchFn = options.fetchFn ?? ((input, init) => fetch(input, init))
    this.now = options.now ?? (() => Date.now())
    this.sleep = options.sleep ?? sleepWithAbort
    this.apiBaseUrl = options.config.apiBaseUrl.replace(TRAILING_SLASHES_PATTERN, '')
  }

  /**
   * Execute a Discord REST API v10 request with per-route bucket serialization and
   * automatic `429 retry_after` backoff.
   *
   * @param method - HTTP method (`GET`, `POST`, `PATCH`, `PUT`, `DELETE`).
   * @param endpointPath - API path relative to `apiBaseUrl` (e.g. `'/channels/1/messages'`).
   * @param options - Optional body, attachments, timeout, and `AbortSignal`.
   * @returns Parsed JSON response body, or `undefined` on `204 No Content`.
   */
  async request<TResponse = unknown>(
    method: string,
    endpointPath: string,
    options: DiscordRestRequestOptions = {},
  ): Promise<TResponse> {
    options.signal?.throwIfAborted()
    const normalizedPath = endpointPath.startsWith('/') ? endpointPath : `/${endpointPath}`
    const routeKey = normalizeDiscordRouteKey(method, normalizedPath)

    return this.runSerializedInBucket(routeKey, () =>
      this.executeWithRateLimitRetry<TResponse>(method, normalizedPath, routeKey, options),
    )
  }

  /** Clear tracked route-to-bucket mappings on adapter teardown. */
  clearBuckets(): void {
    this.routeToBucket.clear()
    this.buckets.clear()
    this.globalResetAtMs = 0
  }

  private async runSerializedInBucket<TResult>(
    routeKey: string,
    task: () => Promise<TResult>,
  ): Promise<TResult> {
    const bucket = this.getOrCreateBucket(routeKey)
    const previousTail = bucket.serialTail
    let releaseTail!: () => void
    bucket.serialTail = new Promise<void>((resolveTail) => {
      releaseTail = resolveTail
    })

    await previousTail
    try {
      return await task()
    } finally {
      releaseTail()
    }
  }

  private async executeWithRateLimitRetry<TResponse>(
    method: string,
    normalizedPath: string,
    routeKey: string,
    options: DiscordRestRequestOptions,
  ): Promise<TResponse> {
    const maxRetries = this.config.rateLimit.maxRetries
    let attempt = 0

    while (true) {
      await this.waitForBucketWindow(routeKey, options.signal)
      const activeToken = options.isUnauthenticated
        ? undefined
        : resolveDiscordBotToken(this.config, this.getSecret)
      const knownSecrets = collectRequestSecrets(activeToken, options.extraSecrets)

      const response = await this.performHttpFetch(
        method,
        normalizedPath,
        routeKey,
        activeToken,
        knownSecrets,
        options,
      )
      this.updateBucketFromHeaders(routeKey, normalizedPath, response.headers)

      if (response.status === HTTP_STATUS_TOO_MANY_REQUESTS) {
        await this.handleRateLimitedResponse(
          routeKey,
          response,
          attempt,
          maxRetries,
          options.signal,
        )
        attempt += 1
        continue
      }

      return this.parseSuccessOrThrow<TResponse>(routeKey, response, knownSecrets)
    }
  }

  private async performHttpFetch(
    method: string,
    normalizedPath: string,
    routeKey: string,
    activeToken: string | undefined,
    knownSecrets: readonly string[],
    options: DiscordRestRequestOptions,
  ): Promise<Response> {
    const encoded = encodeDiscordRequestBody(options.body, options.attachments)
    const headers: Record<string, string> = { 'User-Agent': DISCORD_USER_AGENT }
    if (activeToken !== undefined) {
      headers.Authorization = `Bot ${activeToken}`
    }
    if (encoded.contentType !== undefined) {
      headers['Content-Type'] = encoded.contentType
    }

    const timeoutMs = options.timeoutMs ?? this.config.requestTimeoutMs
    const signal = buildCombinedSignal(options.signal, timeoutMs)

    try {
      return await this.fetchFn(`${this.apiBaseUrl}${normalizedPath}`, {
        method,
        headers,
        body: encoded.payload,
        signal,
      })
    } catch (error: unknown) {
      if (options.signal?.aborted) {
        throw sanitizeDiscordError(error, knownSecrets)
      }
      const safeReason = scrubDiscordSecret(
        error instanceof Error ? error.message : String(error),
        knownSecrets,
      )
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Discord REST ${routeKey} network failure: ${safeReason}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
        details: { routeKey },
      })
    }
  }

  private async handleRateLimitedResponse(
    routeKey: string,
    response: Response,
    attempt: number,
    maxRetries: number,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    const parsed = await parseRateLimit429Response(
      response,
      this.config.rateLimit.defaultRetryAfterMs,
    )
    const resetAtMs = this.now() + parsed.retryAfterMs

    if (parsed.isGlobal) {
      this.globalResetAtMs = Math.max(this.globalResetAtMs, resetAtMs)
    } else {
      const bucket = this.getOrCreateBucket(routeKey)
      bucket.remaining = 0
      bucket.resetAtMs = Math.max(bucket.resetAtMs, resetAtMs)
    }

    const canRetry =
      attempt < maxRetries && parsed.retryAfterMs <= this.config.rateLimit.maxRetryAfterMs
    if (!canRetry) {
      throw createProtocolError({
        code: ProtocolErrorCode.RATE_LIMITED,
        message: `Discord REST rate limited on ${routeKey} (retry after ${parsed.retryAfterMs}ms)`,
        httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
        retryable: true,
        details: {
          routeKey,
          retryAfterMs: parsed.retryAfterMs,
          isGlobal: parsed.isGlobal,
        },
      })
    }

    this.ctx.logger(LOGGER_SCOPE).warn(
      {
        routeKey,
        retryAfterMs: parsed.retryAfterMs,
        isGlobal: parsed.isGlobal,
        attempt: attempt + 1,
      },
      'Discord REST 429 received; backing off before retry',
    )
    await this.sleep(parsed.retryAfterMs, signal)
  }

  private async parseSuccessOrThrow<TResponse>(
    routeKey: string,
    response: Response,
    knownSecrets: readonly string[],
  ): Promise<TResponse> {
    if (!response.ok) {
      const summary = await extractSafeErrorSummary(response, knownSecrets)
      const isServerError = response.status >= HTTP_STATUS_SERVER_ERROR_MIN
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Discord REST ${routeKey} failed (${response.status}): ${summary.message}`,
        httpStatus: isServerError ? HTTP_STATUS_BAD_GATEWAY : response.status,
        retryable: isServerError,
        details: {
          routeKey,
          status: response.status,
          ...(summary.discordCode !== undefined ? { discordCode: summary.discordCode } : {}),
        },
      })
    }

    if (response.status === HTTP_STATUS_NO_CONTENT) {
      return undefined as TResponse
    }
    const text = await response.text()
    if (text.length === 0) return undefined as TResponse
    return JSON.parse(text) as TResponse
  }

  private async waitForBucketWindow(routeKey: string, signal?: AbortSignal): Promise<void> {
    const nowMs = this.now()
    const bucket = this.getOrCreateBucket(routeKey)
    const bucketWaitMs = bucket.remaining <= 0 ? bucket.resetAtMs - nowMs : 0
    const globalWaitMs = this.globalResetAtMs - nowMs
    const waitMs = Math.max(bucketWaitMs, globalWaitMs)
    if (waitMs <= 0) return

    await this.sleep(waitMs, signal)
    if (bucketWaitMs > 0) {
      bucket.remaining = Math.max(bucket.remaining, 1)
    }
    if (globalWaitMs > 0 && this.globalResetAtMs <= nowMs + waitMs) {
      this.globalResetAtMs = 0
    }
  }

  private updateBucketFromHeaders(
    routeKey: string,
    normalizedPath: string,
    headers: Headers,
  ): void {
    const bucketHash = headers.get('x-ratelimit-bucket')
    if (bucketHash !== null && bucketHash.length > 0) {
      const scopedBucketId = `${bucketHash}${BUCKET_KEY_DELIMITER}${extractMajorParamScope(normalizedPath)}`
      this.bindRouteToBucketHash(routeKey, scopedBucketId)
    }

    const remainingRaw = headers.get('x-ratelimit-remaining')
    const resetAfterSec = parsePositiveSecondsHeader(headers.get('x-ratelimit-reset-after'))
    if (remainingRaw === null && resetAfterSec === null) return

    const bucket = this.getOrCreateBucket(routeKey)
    if (remainingRaw !== null) {
      const remaining = Number(remainingRaw)
      if (Number.isFinite(remaining) && remaining >= 0) {
        bucket.remaining = Math.trunc(remaining)
      }
    }
    if (resetAfterSec !== null) {
      bucket.resetAtMs = this.now() + Math.ceil(resetAfterSec * SECONDS_TO_MS)
    }
  }

  private bindRouteToBucketHash(routeKey: string, bucketHash: string): void {
    const previousKey = this.routeToBucket.get(routeKey)
    if (previousKey === bucketHash) return
    this.routeToBucket.set(routeKey, bucketHash)
    if (!this.buckets.has(bucketHash)) {
      const routeState = this.buckets.get(routeKey)
      if (routeState !== undefined) {
        this.buckets.set(bucketHash, routeState)
      }
    }
  }

  private getOrCreateBucket(routeKey: string): RouteBucketState {
    const effectiveKey = this.routeToBucket.get(routeKey) ?? routeKey
    const existing = this.buckets.get(effectiveKey)
    if (existing !== undefined) return existing

    if (this.buckets.size >= MAX_TRACKED_BUCKETS) {
      const oldestKey = this.buckets.keys().next().value
      if (oldestKey !== undefined) this.buckets.delete(oldestKey)
    }
    const created: RouteBucketState = {
      remaining: 1,
      resetAtMs: 0,
      serialTail: Promise.resolve(),
    }
    this.buckets.set(effectiveKey, created)
    return created
  }
}
