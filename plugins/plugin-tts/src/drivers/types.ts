/**
 * Shared driver interfaces and common HTTP/header synthesis helpers for `@elysia-ai/plugin-tts`.
 */

import type { SecretRedactor } from '@elysia-ai/kernel'
import {
  createTtsError,
  type TtsAudioFormat,
  type TtsChannelKind,
  type TtsChannelRecord,
  TtsErrorCode,
} from '../config.ts'
import {
  assertOutboundHeadersSafe,
  isTtsSensitiveFieldName,
  resolveSecretsInString,
  type SafeFetchResult,
  type SecretResolverFn,
  type TtsDnsLookupFn,
  type TtsFetchFn,
  type TtsSsrfPolicy,
} from '../security.ts'

const HTTP_STATUS_OK_MIN = 200
const HTTP_STATUS_OK_MAX = 299
const HTTP_STATUS_REQUEST_TIMEOUT = 408
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const MAX_ERROR_BODY_SNIPPET_CHARS = 300
const AUTHORIZATION_HEADER = 'Authorization'

/**
 * Minimal event-driven WebSocket interface used by `edge-tts` so both live `ws`
 * connections and deterministic test doubles share one contract.
 */
export interface TtsWebSocketLike {
  /** Send a UTF-8 text or binary frame over the open WebSocket. */
  send(data: string | Uint8Array): void
  /** Close the WebSocket connection cleanly. */
  close(code?: number, reason?: string): void
  /** Register an event listener for `open`, `message`, `error`, or `close`. */
  on(event: 'open', listener: () => void): void
  on(event: 'message', listener: (data: Uint8Array | string, isBinary: boolean) => void): void
  on(event: 'error', listener: (error: Error) => void): void
  on(event: 'close', listener: (code: number, reason: string) => void): void
  /** Remove all listeners attached to this socket instance. */
  removeAllListeners(): void
}

/**
 * Injectable factory creating WebSocket connections for `edge-tts`.
 */
export type TtsWebSocketFactory = (
  url: string,
  options: { readonly headers?: Readonly<Record<string, string>> },
) => TtsWebSocketLike

/**
 * Normalized synthesis request dispatched to a concrete {@link TtsDriver}.
 */
export interface TtsSynthesisRequest {
  readonly channel: TtsChannelRecord
  readonly parsedConfig: Readonly<Record<string, unknown>>
  readonly text: string
  readonly voice: string
  readonly emotion?: string
  readonly speed: number
  readonly format: TtsAudioFormat
  readonly signal: AbortSignal
  readonly timeoutMs: number
}

/**
 * Synthesized binary audio payload returned by a concrete {@link TtsDriver}.
 */
export interface TtsSynthesisResult {
  readonly audioBytes: Uint8Array
  readonly format: TtsAudioFormat
  readonly voice: string
}

/**
 * Shared runtime dependencies injected into every TTS driver call.
 */
export interface TtsDriverRuntimeContext {
  /** Optional Fetch transport override (omitted in production to use L0 DNS-pinned fetch). */
  readonly fetchFn?: TtsFetchFn
  readonly dnsLookup?: TtsDnsLookupFn
  readonly createWebSocket?: TtsWebSocketFactory
  readonly resolveSecret: SecretResolverFn
  readonly redactor: SecretRedactor
  readonly ssrfPolicy: TtsSsrfPolicy
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Common interface implemented by all 4 standardized TTS drivers.
 */
export interface TtsDriver {
  readonly kind: TtsChannelKind
  /** Resolve the effective voice identifier used for cache keying and synthesis. */
  resolveVoice(parsedConfig: Readonly<Record<string, unknown>>): string
  /** Synthesize a single sanitized sentence into raw audio bytes. */
  synthesize(
    request: TtsSynthesisRequest,
    runtime: TtsDriverRuntimeContext,
  ): Promise<TtsSynthesisResult>
}

/**
 * Resolve `${secret:...}` placeholders across HTTP headers and inject optional Bearer `apiKey`.
 *
 * @param rawHeaders - Configured static/template headers.
 * @param rawApiKey - Optional `${secret:...}` API key field from driver config.
 * @param resolveSecret - In-memory secret resolver callback.
 * @param redactor - Active secret redactor.
 * @returns Validated outbound headers ready for transmission.
 */
export function buildAuthenticatedHeaders(
  rawHeaders: Readonly<Record<string, string>>,
  rawApiKey: string | undefined,
  resolveSecret: SecretResolverFn,
  redactor: SecretRedactor,
): Record<string, string> {
  const headers: Record<string, string> = {}
  let hasAuthorizationHeader = false

  for (const [key, value] of Object.entries(rawHeaders)) {
    if (key.toLowerCase() === AUTHORIZATION_HEADER.toLowerCase()) {
      hasAuthorizationHeader = true
    }
    headers[key] = resolveSecretsInString(
      value,
      resolveSecret,
      redactor,
      isTtsSensitiveFieldName(key),
    )
  }

  if (!hasAuthorizationHeader && rawApiKey !== undefined && rawApiKey.trim().length > 0) {
    const resolvedKey = resolveSecretsInString(rawApiKey.trim(), resolveSecret, redactor, true)
    headers[AUTHORIZATION_HEADER] = resolvedKey.toLowerCase().startsWith('bearer ')
      ? resolvedKey
      : `Bearer ${resolvedKey}`
  }

  assertOutboundHeadersSafe(headers)
  return headers
}

/**
 * Verify an HTTP synthesis response returned 2xx status and non-empty body bytes.
 *
 * Redacts upstream error snippets through `redactor` before raising `TTS_DRIVER_HTTP_ERROR`.
 *
 * @param result - Result returned by `safeFetchWithRedirects`.
 * @param driverLabel - Driver name for structured diagnostics.
 * @param redactor - Active secret redactor.
 */
export function assertHttpSynthesisResponseOk(
  result: SafeFetchResult,
  driverLabel: string,
  redactor: SecretRedactor,
): void {
  if (result.status < HTTP_STATUS_OK_MIN || result.status > HTTP_STATUS_OK_MAX) {
    const snippet = new TextDecoder().decode(result.bytes).slice(0, MAX_ERROR_BODY_SNIPPET_CHARS)
    const redactedSnippet = redactor.redactString(snippet).trim()
    const isTransientStatus =
      result.status === HTTP_STATUS_REQUEST_TIMEOUT ||
      result.status === HTTP_STATUS_TOO_MANY_REQUESTS ||
      result.status >= HTTP_STATUS_SERVER_ERROR_MIN
    throw createTtsError({
      code: TtsErrorCode.DRIVER_HTTP_ERROR,
      message:
        redactedSnippet.length > 0
          ? `${driverLabel} upstream returned HTTP ${String(result.status)}: ${redactedSnippet}`
          : `${driverLabel} upstream returned HTTP ${String(result.status)}`,
      isRetryable: isTransientStatus,
      details: { driver: driverLabel, status: result.status },
    })
  }
  if (result.bytes.byteLength === 0) {
    throw createTtsError({
      code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
      message: `${driverLabel} upstream returned an empty audio payload`,
      details: { driver: driverLabel, status: result.status },
    })
  }
}
