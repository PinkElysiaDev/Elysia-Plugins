/**
 * Lark/Feishu `tenant_access_token` memory cache with proactive refresh before expiry,
 * concurrent single-flight deduplication (anti-thundering-herd), dynamic `ctx.config.getSecret()`
 * lookup, and strict zero-secret leakage.
 */

import type { CancellableOptions } from '@elysia-ai/kernel'
import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import {
  collectLarkSecretsForScrubbing,
  type LarkConfig,
  type LarkSecretLookupFn,
  resolveLarkAppSecret,
  scrubLarkSecrets,
} from './config.ts'

const TENANT_TOKEN_ENDPOINT_PATH = '/open-apis/auth/v3/tenant_access_token/internal'
const TRAILING_SLASHES_PATTERN = /\/+$/
const SECONDS_TO_MS = 1_000
const MIN_TOKEN_TTL_SECONDS = 1
const HALF_DIVISOR = 2
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const LARK_RATE_LIMIT_CODE = 99991400
const DEFAULT_RATE_LIMIT_RETRY_MS = 1_000

/** Injectable `fetch` function signature enabling deterministic offline unit tests. */
export type FetchLike = (input: URL | string, init?: RequestInit) => Promise<Response>

/**
 * Constructor options for {@link LarkTokenManager}.
 */
export interface LarkTokenManagerOptions {
  /** Validated Lark adapter configuration. */
  readonly config: LarkConfig
  /** Dynamic secret lookup backed by `ctx.config.getSecret()`. */
  readonly getSecret: LarkSecretLookupFn
  /** Optional injectable `fetch` implementation. */
  readonly fetchFn?: FetchLike
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Options controlling a single {@link LarkTokenManager.getToken} call.
 */
export interface GetLarkTokenOptions extends CancellableOptions {
  /** Bypass cache and force an immediate single-flight refresh. */
  readonly shouldForceRefresh?: boolean
}

interface ParsedTenantTokenPayload {
  readonly token: string
  readonly expireSeconds: number
}

interface CachedTenantToken {
  readonly token: string
  readonly refreshAt: number
  readonly expiresAt: number
}

interface LarkTenantTokenResponse {
  readonly code?: number
  readonly msg?: string
  readonly tenant_access_token?: string
  readonly expire?: number
}

function buildTenantTokenUrl(apiBaseUrl: string): string {
  return `${apiBaseUrl.replace(TRAILING_SLASHES_PATTERN, '')}${TENANT_TOKEN_ENDPOINT_PATH}`
}

function awaitWithAbort<TValue>(
  promise: Promise<TValue>,
  signal: AbortSignal | undefined,
): Promise<TValue> {
  if (signal === undefined) return promise
  if (signal.aborted) return Promise.reject(signal.reason)
  return new Promise<TValue>((resolve, reject) => {
    const onAbort = (): void => reject(signal.reason)
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      (value) => {
        signal.removeEventListener('abort', onAbort)
        resolve(value)
      },
      (error: unknown) => {
        signal.removeEventListener('abort', onAbort)
        reject(error)
      },
    )
  })
}

/**
 * In-memory `tenant_access_token` cache with proactive pre-expiry refresh and
 * single-flight concurrency coalescing.
 *
 * Guarantees:
 * - Concurrent callers hitting an expired or cold cache share a single HTTP token request.
 * - One caller's `AbortSignal` rejects only that caller without cancelling the shared refresh.
 * - `appSecret` is fetched dynamically per refresh via `getSecret` and never cached or logged.
 */
export class LarkTokenManager {
  private readonly config: LarkConfig
  private readonly getSecret: LarkSecretLookupFn
  private readonly fetchFn: FetchLike
  private readonly now: () => number
  private cached: CachedTenantToken | null = null
  private inFlightRefresh: Promise<string> | null = null

  /**
   * Construct a {@link LarkTokenManager}.
   *
   * @param options - Configuration, dynamic secret lookup, optional `fetchFn`, and clock.
   */
  constructor(options: LarkTokenManagerOptions) {
    this.config = options.config
    this.getSecret = options.getSecret
    this.fetchFn = options.fetchFn ?? ((input, init) => fetch(input, init))
    this.now = options.now ?? Date.now
  }

  /** Return the currently cached token string strictly for redaction purposes, or `undefined`. */
  get cachedTokenForRedaction(): string | undefined {
    return this.cached?.token
  }

  /**
   * Retrieve a valid `tenant_access_token`, refreshing proactively when within `refreshSkewMs`
   * of expiration and coalescing concurrent refreshes into one single-flight HTTP call.
   *
   * @param options - Optional cancellation signal and `forceRefresh` override.
   * @returns Valid `tenant_access_token` string.
   */
  async getToken(options: GetLarkTokenOptions = {}): Promise<string> {
    options.signal?.throwIfAborted()
    const currentMs = this.now()
    if (
      !options.shouldForceRefresh &&
      this.cached !== null &&
      currentMs < this.cached.refreshAt &&
      currentMs < this.cached.expiresAt
    ) {
      return this.cached.token
    }

    if (this.inFlightRefresh === null) {
      const refreshTask = this.requestFreshToken().finally(() => {
        if (this.inFlightRefresh === refreshTask) {
          this.inFlightRefresh = null
        }
      })
      this.inFlightRefresh = refreshTask
    }

    return awaitWithAbort(this.inFlightRefresh, options.signal)
  }

  /**
   * Invalidate the cached token (e.g. after an upstream auth-expired code) so the next
   * call triggers a fresh single-flight acquisition.
   *
   * @param expectedToken - Optional token guard avoiding invalidation of an already-rotated token.
   */
  invalidateToken(expectedToken?: string): void {
    if (this.cached === null) return
    if (expectedToken !== undefined && this.cached.token !== expectedToken) return
    this.cached = null
  }

  /** Clear cached token state on adapter shutdown. */
  dispose(): void {
    this.cached = null
  }

  private async requestFreshToken(): Promise<string> {
    const appSecret = resolveLarkAppSecret(this.config, this.getSecret)
    const secretsToScrub = collectLarkSecretsForScrubbing(this.config, this.getSecret, [
      appSecret,
      this.cached?.token,
    ])
    const response = await this.performTokenHttpRequest(appSecret, secretsToScrub)
    const payload = await this.parseTokenResponse(response, secretsToScrub)
    return this.storeFreshToken(payload)
  }

  private async performTokenHttpRequest(
    appSecret: string,
    secretsToScrub: readonly string[],
  ): Promise<Response> {
    const url = buildTenantTokenUrl(this.config.apiBaseUrl)
    try {
      return await this.fetchFn(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json; charset=utf-8' },
        body: JSON.stringify({ app_id: this.config.appId, app_secret: appSecret }),
        signal: AbortSignal.timeout(this.config.token.requestTimeoutMs),
      })
    } catch (error: unknown) {
      const rawMessage = error instanceof Error ? error.message : String(error)
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Lark tenant_access_token request failed: ${scrubLarkSecrets(rawMessage, secretsToScrub)}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      })
    }
  }

  private createRateLimitError(message: string, larkCode?: number): Error {
    return createProtocolError({
      code: ProtocolErrorCode.RATE_LIMITED,
      message,
      httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
      retryable: true,
      details: {
        retryAfterMs: DEFAULT_RATE_LIMIT_RETRY_MS,
        ...(larkCode !== undefined ? { larkCode } : {}),
      },
    })
  }

  private async parseTokenResponse(
    response: Response,
    secretsToScrub: readonly string[],
  ): Promise<ParsedTenantTokenPayload> {
    if (response.status === HTTP_STATUS_TOO_MANY_REQUESTS) {
      throw this.createRateLimitError('Lark tenant_access_token endpoint rate limited')
    }

    let payload: LarkTenantTokenResponse
    try {
      payload = (await response.json()) as LarkTenantTokenResponse
    } catch {
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Lark tenant_access_token returned invalid JSON (HTTP ${response.status})`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
      })
    }

    if (payload.code === LARK_RATE_LIMIT_CODE) {
      throw this.createRateLimitError(
        'Lark tenant_access_token request hit platform rate limit (99991400)',
        payload.code,
      )
    }

    if (!response.ok || payload.code !== 0 || typeof payload.tenant_access_token !== 'string') {
      const safeMsg = scrubLarkSecrets(payload.msg ?? `HTTP ${response.status}`, secretsToScrub)
      throw createProtocolError({
        code: ProtocolErrorCode.UPSTREAM_FAILED,
        message: `Lark tenant_access_token failed (code=${String(payload.code ?? response.status)}): ${safeMsg}`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
        details: { larkCode: payload.code, httpStatus: response.status },
      })
    }
    return {
      token: payload.tenant_access_token,
      expireSeconds: Math.max(MIN_TOKEN_TTL_SECONDS, payload.expire ?? MIN_TOKEN_TTL_SECONDS),
    }
  }

  private storeFreshToken(payload: ParsedTenantTokenPayload): string {
    const expireMs = payload.expireSeconds * SECONDS_TO_MS
    const effectiveSkewMs = Math.min(
      this.config.token.refreshSkewMs,
      Math.floor(expireMs / HALF_DIVISOR),
    )
    const fetchedAt = this.now()
    this.cached = {
      token: payload.token,
      refreshAt: fetchedAt + Math.max(0, expireMs - effectiveSkewMs),
      expiresAt: fetchedAt + expireMs,
    }
    return payload.token
  }
}
