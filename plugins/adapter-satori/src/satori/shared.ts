/**
 * Shared low-level helpers for Satori v1 authentication, credential scrubbing,
 * base-path normalization, and WebSocket raw payload decoding.
 */

import { createHash, timingSafeEqual } from 'node:crypto'
import { redactUrlCredentials } from '@elysia-ai/protocol'

const BEARER_PREFIX = 'bearer '
const TRAILING_SLASHES_PATTERN = /\/+$/
const LEADING_SLASHES_PATTERN = /^\/+/
const HASH_ALGORITHM = 'sha256'
const REDACTED_MARKER = '***'
const BEARER_SECRET_PATTERN = /\b(Bearer)\s+[^\s"',;)]+/gi
const EMBEDDED_URL_PATTERN = /\b(?:https?|wss?):\/\/[^\s"'<>]+/gi
const MAX_ERROR_CAUSE_DEPTH = 4

/**
 * Compare two secrets in constant time using SHA-256 digests so token length
 * differences never leak timing information or trigger `timingSafeEqual` throws.
 *
 * @param candidate - Untrusted token received from a client.
 * @param expected - Configured authoritative server secret.
 * @returns `true` if and only if both UTF-8 strings match identically.
 */
export function isConstantTimeTokenEqual(candidate: string, expected: string): boolean {
  const candidateDigest = createHash(HASH_ALGORITHM).update(candidate, 'utf8').digest()
  const expectedDigest = createHash(HASH_ALGORITHM).update(expected, 'utf8').digest()
  return timingSafeEqual(candidateDigest, expectedDigest)
}

/**
 * Extract a Bearer token from an HTTP `Authorization` header value.
 *
 * @param rawHeader - Raw `Authorization` header string.
 * @returns Trimmed Bearer token when present and non-empty, otherwise `undefined`.
 */
export function extractBearerToken(rawHeader: string | undefined): string | undefined {
  if (rawHeader === undefined) return undefined
  const trimmed = rawHeader.trim()
  if (!trimmed.toLowerCase().startsWith(BEARER_PREFIX)) return undefined
  const token = trimmed.slice(BEARER_PREFIX.length).trim()
  return token.length > 0 ? token : undefined
}

/**
 * Scrub known secret strings, `Bearer <token>` headers, and URL userinfo/query credentials
 * from arbitrary diagnostic text before surfacing errors or writing logs.
 *
 * @param rawText - Untrusted diagnostic or upstream error text.
 * @param knownSecrets - Optional array of active plaintext secrets to erase.
 * @returns Credential-free string safe for error messages and logs.
 */
export function scrubSatoriSecrets(rawText: string, knownSecrets: readonly string[] = []): string {
  let scrubbed = rawText
  for (const secret of knownSecrets) {
    if (secret.length > 0) {
      scrubbed = scrubbed.replaceAll(secret, REDACTED_MARKER)
    }
  }
  scrubbed = scrubbed.replace(BEARER_SECRET_PATTERN, `$1 ${REDACTED_MARKER}`)
  return scrubbed.replace(EMBEDDED_URL_PATTERN, (matchedUrl) => redactUrlCredentials(matchedUrl))
}

/**
 * Clone and sanitize an arbitrary thrown error so neither `message`, `stack`, nor nested
 * `cause` values can ever leak Bearer tokens or URL credentials.
 *
 * @param error - Original thrown value.
 * @param knownSecrets - Active plaintext secrets to scrub.
 * @param depth - Internal recursion bound preventing cyclic cause chains.
 * @returns Sanitized {@link Error} preserving `name` when possible.
 */
export function sanitizeSatoriError(
  error: unknown,
  knownSecrets: readonly string[] = [],
  depth = 0,
): Error {
  if (!(error instanceof Error)) {
    return new Error(scrubSatoriSecrets(String(error), knownSecrets))
  }
  const cleanMessage = scrubSatoriSecrets(error.message, knownSecrets)
  const cleanCause =
    depth < MAX_ERROR_CAUSE_DEPTH && error.cause !== undefined
      ? sanitizeSatoriError(error.cause, knownSecrets, depth + 1)
      : undefined
  const sanitized = new Error(
    cleanMessage,
    cleanCause !== undefined ? { cause: cleanCause } : undefined,
  )
  sanitized.name = error.name
  if (error.stack !== undefined) {
    sanitized.stack = scrubSatoriSecrets(error.stack, knownSecrets)
  }
  return sanitized
}

/**
 * Normalize a Satori base path (`''`, `'/'`, `'/satori/'` -> `''` or `'/satori'`).
 *
 * @param rawBasePath - Configured base path string.
 * @returns Normalized base path without trailing slashes (empty string for root).
 */
export function normalizeSatoriBasePath(rawBasePath: string): string {
  const stripped = rawBasePath
    .trim()
    .replace(LEADING_SLASHES_PATTERN, '')
    .replace(TRAILING_SLASHES_PATTERN, '')
  return stripped.length > 0 ? `/${stripped}` : ''
}

/**
 * Decode an inbound `ws` message frame payload into a UTF-8 string.
 *
 * @param rawPayload - Raw WebSocket message payload (`string`, `Buffer`, `Buffer[]`, or view).
 * @returns Decoded UTF-8 text or `null` for unsupported payload shapes.
 */
export function decodeWsRawData(rawPayload: unknown): string | null {
  if (typeof rawPayload === 'string') return rawPayload
  if (Buffer.isBuffer(rawPayload)) return rawPayload.toString('utf8')
  if (Array.isArray(rawPayload)) {
    const buffers = rawPayload.filter((chunk): chunk is Buffer => Buffer.isBuffer(chunk))
    return Buffer.concat(buffers).toString('utf8')
  }
  if (rawPayload instanceof ArrayBuffer) return Buffer.from(rawPayload).toString('utf8')
  if (ArrayBuffer.isView(rawPayload)) {
    return Buffer.from(rawPayload.buffer, rawPayload.byteOffset, rawPayload.byteLength).toString(
      'utf8',
    )
  }
  return null
}

/**
 * Format a platform identifier with an optional Satori client isolation prefix.
 *
 * @param remotePlatform - Upstream Satori platform name.
 * @param platformPrefix - Optional isolation prefix configured on the client.
 * @returns Effective local platform identifier registered in `ctx.protocol`.
 */
export function formatFederatedPlatform(remotePlatform: string, platformPrefix?: string): string {
  if (platformPrefix === undefined || platformPrefix.length === 0) return remotePlatform
  return `${platformPrefix}:${remotePlatform}`
}
