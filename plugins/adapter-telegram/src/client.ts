/**
 * Telegram Bot API HTTP client with per-request dynamic Bot Token lookup,
 * automatic JSON / `multipart/form-data` encoding via `encodeJsonForm`,
 * `429 retry_after` abort-aware backoff, and guaranteed zero-token-leak errors.
 */

import type { CancellableOptions } from '@elysia-ai/kernel'
import { createProtocolError, encodeJsonForm, ProtocolErrorCode } from '@elysia-ai/protocol'
import {
  DEFAULT_MAX_RETRIES,
  DEFAULT_MAX_RETRY_AFTER_MS,
  DEFAULT_REQUEST_TIMEOUT_MS,
  redactTelegramText,
  redactTelegramUrl,
  sanitizeTelegramError,
} from './config.ts'
import type { FetchLike, SleepFn, TelegramApiResponse } from './types.ts'

const TRAILING_SLASHES_PATTERN = /\/+$/
const SECONDS_TO_MS = 1_000
const DEFAULT_RETRY_AFTER_SEC = 1
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const HTTP_STATUS_BAD_GATEWAY = 502
const MESSAGE_NOT_MODIFIED_PHRASE = 'message is not modified'
const ABORT_ERROR_NAME = 'AbortError'
const DEFAULT_ABORT_MESSAGE = 'Telegram API operation aborted'

/**
 * Constructor options for {@link TelegramApiClient}.
 */
export interface TelegramApiClientOptions {
  /** Telegram Bot API base URL (e.g. `https://api.telegram.org`). */
  readonly apiBaseUrl: string
  /** Dynamic per-request Bot Token resolver backed by `ctx.config.getSecret()`. */
  readonly resolveBotToken: () => string
  /** Default HTTP request timeout in milliseconds. */
  readonly requestTimeoutMs?: number
  /** Maximum automatic retries for HTTP 429 `retry_after` responses. */
  readonly maxRetries?: number
  /** Maximum `retry_after` duration (ms) eligible for transparent auto-retry. */
  readonly maxRetryAfterMs?: number
  /** Injectable `fetch` implementation for deterministic tests. */
  readonly fetchFn?: FetchLike
  /** Injectable abort-aware sleep function for deterministic backoff tests. */
  readonly sleepFn?: SleepFn
}

/**
 * Per-call options accepted by {@link TelegramApiClient.callMethod}.
 */
export interface TelegramApiCallOptions extends CancellableOptions {
  /** Whether transparent `429 retry_after` retries are permitted (defaults to `true`). */
  readonly shouldRetryRateLimit?: boolean
  /** Additional sensitive values (e.g. webhook `secret_token`) to scrub from error diagnostics. */
  readonly extraSecrets?: readonly string[]
}

/**
 * Sleep for `delayMs` milliseconds while resolving cancellation immediately when `signal` aborts.
 *
 * @param delayMs - Delay duration in milliseconds.
 * @param signal - Optional cancellation signal.
 */
export function sleepWithAbort(delayMs: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(
      signal.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME),
    )
  }
  if (delayMs <= 0) return Promise.resolve()

  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer)
      reject(signal?.reason ?? new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME))
    }
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort)
      resolve()
    }, delayMs)
    timer.unref?.()
    signal?.addEventListener('abort', onAbort, { once: true })
  })
}

/**
 * Detect Telegram's idempotent `400 Bad Request: message is not modified` edit error.
 *
 * @param errorCode - Telegram `error_code` or HTTP status code.
 * @param description - Telegram error description text.
 * @returns `true` when the response indicates unchanged message content.
 */
export function isTelegramMessageNotModifiedError(
  errorCode: number | undefined,
  description: string | undefined,
): boolean {
  return (
    errorCode === HTTP_STATUS_BAD_REQUEST &&
    description !== undefined &&
    description.toLowerCase().includes(MESSAGE_NOT_MODIFIED_PHRASE)
  )
}

function buildRequestSignal(callerSignal: AbortSignal | undefined, timeoutMs: number): AbortSignal {
  const timeoutSignal = AbortSignal.timeout(Math.max(1, Math.round(timeoutMs)))
  return callerSignal !== undefined ? AbortSignal.any([callerSignal, timeoutSignal]) : timeoutSignal
}

function extractRetryAfterSeconds(response: Response, payload: TelegramApiResponse | null): number {
  const paramRetry = payload?.parameters?.retry_after
  if (typeof paramRetry === 'number' && Number.isFinite(paramRetry) && paramRetry > 0) {
    return paramRetry
  }
  const headerRetry = Number(response.headers.get('retry-after'))
  if (Number.isFinite(headerRetry) && headerRetry > 0) {
    return headerRetry
  }
  return DEFAULT_RETRY_AFTER_SEC
}

async function tryParseTelegramEnvelope<TResult>(
  response: Response,
): Promise<TelegramApiResponse<TResult> | null> {
  try {
    const parsed = (await response.json()) as unknown
    if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) return null
    return parsed as TelegramApiResponse<TResult>
  } catch {
    return null
  }
}

function createRateLimitedError(
  method: string,
  retryAfterSec: number,
  description: string | undefined,
  knownSecrets: readonly string[],
): Error {
  const retryAfterMs = Math.ceil(retryAfterSec * SECONDS_TO_MS)
  const safeDetail =
    description !== undefined
      ? `: ${redactTelegramText(description, knownSecrets)}`
      : ` (retry after ${retryAfterSec}s)`
  return createProtocolError({
    code: ProtocolErrorCode.RATE_LIMITED,
    message: `Telegram API "${method}" rate limited${safeDetail}`,
    httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
    retryable: true,
    details: { method, errorCode: HTTP_STATUS_TOO_MANY_REQUESTS, retryAfterMs, retryAfterSec },
  })
}

function createUpstreamApiError(
  method: string,
  errorCode: number,
  description: string,
  knownSecrets: readonly string[],
): Error {
  const safeDescription = redactTelegramText(description, knownSecrets)
  return createProtocolError({
    code: ProtocolErrorCode.UPSTREAM_FAILED,
    message: `Telegram API "${method}" failed (${errorCode}): ${safeDescription}`,
    httpStatus: HTTP_STATUS_BAD_GATEWAY,
    retryable: errorCode >= HTTP_STATUS_SERVER_ERROR_MIN,
    details: { method, errorCode, telegramDescription: safeDescription },
  })
}

/**
 * Stateless Telegram Bot API HTTP client enforcing per-request secret resolution,
 * `429 retry_after` backoff, and zero Bot Token leakage across URLs, logs, and errors.
 */
export class TelegramApiClient {
  private readonly normalizedBaseUrl: string
  private readonly safeBaseUrl: string
  private readonly resolveBotToken: () => string
  private readonly requestTimeoutMs: number
  private readonly maxRetries: number
  private readonly maxRetryAfterMs: number
  private readonly fetchFn: FetchLike
  private readonly sleepFn: SleepFn

  /**
   * Construct a {@link TelegramApiClient}.
   *
   * @param options - Endpoint, dynamic secret resolver, timeout, retry, and test seams.
   */
  constructor(options: TelegramApiClientOptions) {
    this.normalizedBaseUrl = options.apiBaseUrl.replace(TRAILING_SLASHES_PATTERN, '')
    this.safeBaseUrl = redactTelegramUrl(this.normalizedBaseUrl)
    this.resolveBotToken = options.resolveBotToken
    this.requestTimeoutMs = options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS
    this.maxRetries = options.maxRetries ?? DEFAULT_MAX_RETRIES
    this.maxRetryAfterMs = options.maxRetryAfterMs ?? DEFAULT_MAX_RETRY_AFTER_MS
    this.fetchFn = options.fetchFn ?? ((input, init) => fetch(input, init))
    this.sleepFn = options.sleepFn ?? sleepWithAbort
  }

  /** Sanitized Telegram API base URL safe for structured diagnostics. */
  get redactedBaseUrl(): string {
    return this.safeBaseUrl
  }

  /**
   * Invoke a Telegram Bot API method (`POST /bot<token>/<method>`) with transparent
   * `429 retry_after` backoff and complete Bot Token redaction on all failure paths.
   *
   * @param method - Telegram Bot API method name (e.g. `'sendMessage'`, `'getUpdates'`).
   * @param params - Method payload (auto-upgraded to `FormData` when binary parts are present).
   * @param options - Optional cancellation signal, timeout override, and retry toggle.
   * @returns Parsed Telegram `result` payload.
   */
  async callMethod<TResult>(
    method: string,
    params: Readonly<Record<string, unknown>> = {},
    options: TelegramApiCallOptions = {},
  ): Promise<TResult> {
    const isRetryEnabled = options.shouldRetryRateLimit !== false
    let attempt = 0

    while (true) {
      options.signal?.throwIfAborted()
      const outcome = await this.executeSingleAttempt<TResult>(method, params, options)
      if (outcome.kind === 'ok') {
        return outcome.result
      }
      if (
        !isRetryEnabled ||
        attempt >= this.maxRetries ||
        outcome.retryAfterMs > this.maxRetryAfterMs
      ) {
        throw outcome.error
      }
      attempt += 1
      await this.sleepFn(outcome.retryAfterMs, options.signal)
    }
  }

  private async executeSingleAttempt<TResult>(
    method: string,
    params: Readonly<Record<string, unknown>>,
    options: TelegramApiCallOptions,
  ): Promise<
    | { readonly kind: 'ok'; readonly result: TResult }
    | { readonly kind: 'rate-limited'; readonly retryAfterMs: number; readonly error: Error }
  > {
    const botToken = this.resolveBotToken()
    const knownSecrets =
      options.extraSecrets !== undefined ? [botToken, ...options.extraSecrets] : [botToken]
    const requestUrl = `${this.normalizedBaseUrl}/bot${botToken}/${method}`
    const encoded = encodeJsonForm(params)
    const signal = buildRequestSignal(options.signal, options.timeoutMs ?? this.requestTimeoutMs)

    const response = await this.performFetch(
      requestUrl,
      method,
      encoded,
      signal,
      options.signal,
      knownSecrets,
    )
    return this.interpretResponse<TResult>(method, response, knownSecrets)
  }

  private async performFetch(
    requestUrl: string,
    method: string,
    encoded: ReturnType<typeof encodeJsonForm>,
    requestSignal: AbortSignal,
    callerSignal: AbortSignal | undefined,
    knownSecrets: readonly string[],
  ): Promise<Response> {
    try {
      return await this.fetchFn(requestUrl, {
        method: 'POST',
        headers: encoded.headers,
        body: encoded.body,
        signal: requestSignal,
      })
    } catch (error: unknown) {
      const sanitizedCause = sanitizeTelegramError(error, knownSecrets)
      if (callerSignal?.aborted) {
        throw sanitizedCause
      }
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Telegram API "${method}" request failed against ${this.safeBaseUrl}: ${sanitizedCause.message}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
        details: { method, endpoint: this.safeBaseUrl },
        cause: sanitizedCause,
      })
    }
  }

  private async interpretResponse<TResult>(
    method: string,
    response: Response,
    knownSecrets: readonly string[],
  ): Promise<
    | { readonly kind: 'ok'; readonly result: TResult }
    | { readonly kind: 'rate-limited'; readonly retryAfterMs: number; readonly error: Error }
  > {
    const envelope = await tryParseTelegramEnvelope<TResult>(response)
    const errorCode = envelope?.error_code ?? response.status

    if (
      response.status === HTTP_STATUS_TOO_MANY_REQUESTS ||
      errorCode === HTTP_STATUS_TOO_MANY_REQUESTS
    ) {
      const retryAfterSec = extractRetryAfterSeconds(response, envelope)
      return {
        kind: 'rate-limited',
        retryAfterMs: Math.ceil(retryAfterSec * SECONDS_TO_MS),
        error: createRateLimitedError(method, retryAfterSec, envelope?.description, knownSecrets),
      }
    }

    if (envelope === null) {
      throw createUpstreamApiError(
        method,
        response.status,
        `unexpected non-JSON response (HTTP ${response.status})`,
        knownSecrets,
      )
    }

    if (!response.ok || !envelope.ok) {
      throw createUpstreamApiError(
        method,
        errorCode,
        envelope.description ?? `HTTP ${response.status}`,
        knownSecrets,
      )
    }

    return { kind: 'ok', result: envelope.result as TResult }
  }
}
