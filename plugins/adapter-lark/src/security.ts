/**
 * Lark/Feishu webhook cryptographic verification (`X-Lark-Signature`, `verification_token`
 * via `timingSafeEqual`), AES-256-CBC `encrypt` payload encryption/decryption, and bounded
 * LRU + TTL `event_id` replay deduplication.
 */

import {
  createCipheriv,
  createDecipheriv,
  createHash,
  randomBytes,
  timingSafeEqual,
} from 'node:crypto'

const AES_ALGORITHM = 'aes-256-cbc'
const AES_IV_BYTES = 16
const AES_BLOCK_BYTES = 16
const MIN_ENCRYPTED_BYTES = AES_IV_BYTES + AES_BLOCK_BYTES
const HASH_ALGORITHM = 'sha256'
const HEX_ENCODING = 'hex'
const BASE64_ENCODING = 'base64'
const UTF8_ENCODING = 'utf8'

/**
 * Compare two strings in constant time using fixed-length SHA-256 digests so
 * differing lengths never leak timing information.
 *
 * @param left - First candidate string.
 * @param right - Second candidate string.
 * @returns `true` when both strings are byte-for-byte identical.
 */
export function isConstantTimeStringEqual(left: string, right: string): boolean {
  const leftDigest = createHash(HASH_ALGORITHM).update(left, UTF8_ENCODING).digest()
  const rightDigest = createHash(HASH_ALGORITHM).update(right, UTF8_ENCODING).digest()
  return timingSafeEqual(leftDigest, rightDigest)
}

/**
 * Compute the canonical Feishu/Lark `X-Lark-Signature` SHA-256 hex digest:
 * `SHA256(timestamp + nonce + encryptKey + rawBody)`.
 *
 * @param timestamp - `X-Lark-Request-Timestamp` header value.
 * @param nonce - `X-Lark-Request-Nonce` header value.
 * @param encryptKey - Configured Lark Encrypt Key.
 * @param rawBody - Exact raw UTF-8 HTTP request body string.
 * @returns Lowercase hex SHA-256 signature.
 */
export function computeLarkSignature(
  timestamp: string,
  nonce: string,
  encryptKey: string,
  rawBody: string,
): string {
  return createHash(HASH_ALGORITHM)
    .update(`${timestamp}${nonce}${encryptKey}${rawBody}`, UTF8_ENCODING)
    .digest(HEX_ENCODING)
}

/**
 * Verify a Lark webhook request's `X-Lark-Signature` header using constant-time comparison.
 *
 * @param params - Received headers, raw UTF-8 body, and configured `encryptKey`.
 * @returns `true` if all required headers are present and the signature matches.
 */
export function verifyLarkSignature(params: {
  readonly timestamp: string | undefined
  readonly nonce: string | undefined
  readonly signature: string | undefined
  readonly rawBody: string
  readonly encryptKey: string
}): boolean {
  if (
    params.timestamp === undefined ||
    params.timestamp.length === 0 ||
    params.nonce === undefined ||
    params.nonce.length === 0 ||
    params.signature === undefined ||
    params.signature.length === 0
  ) {
    return false
  }
  const expected = computeLarkSignature(
    params.timestamp,
    params.nonce,
    params.encryptKey,
    params.rawBody,
  )
  return isConstantTimeStringEqual(params.signature.trim().toLowerCase(), expected)
}

/**
 * Verify a Lark event or challenge `verification_token` using constant-time comparison.
 *
 * @param receivedToken - Token extracted from `payload.header.token` or `payload.token`.
 * @param expectedToken - Configured `verificationToken`.
 * @returns `true` when `receivedToken` matches `expectedToken`.
 */
export function verifyLarkVerificationToken(
  receivedToken: string | undefined,
  expectedToken: string,
): boolean {
  if (receivedToken === undefined || receivedToken.length === 0) return false
  return isConstantTimeStringEqual(receivedToken, expectedToken)
}

function deriveLarkAesKey(encryptKey: string): Buffer {
  return createHash(HASH_ALGORITHM).update(encryptKey, UTF8_ENCODING).digest()
}

/**
 * Encrypt a UTF-8 JSON string using Lark's AES-256-CBC wire format (`base64(iv || ciphertext)`).
 *
 * @param plaintext - UTF-8 JSON string to encrypt.
 * @param encryptKey - Lark Encrypt Key used to derive the 256-bit SHA-256 key.
 * @param iv - Optional explicit 16-byte initialization vector (defaults to CSPRNG bytes).
 * @returns Base64-encoded encrypted payload string.
 */
export function encryptLarkPayload(
  plaintext: string,
  encryptKey: string,
  iv: Buffer = randomBytes(AES_IV_BYTES),
): string {
  const key = deriveLarkAesKey(encryptKey)
  const cipher = createCipheriv(AES_ALGORITHM, key, iv)
  const encrypted = Buffer.concat([cipher.update(plaintext, UTF8_ENCODING), cipher.final()])
  return Buffer.concat([iv, encrypted]).toString(BASE64_ENCODING)
}

/**
 * Decrypt a Lark AES-256-CBC `encrypt` payload (`base64(iv[0..15] || ciphertext)`).
 *
 * Returns `null` on malformed Base64, invalid block alignment, or padding/key mismatch
 * without leaking `encryptKey` or low-level OpenSSL internals.
 *
 * @param encryptedBase64 - Base64 ciphertext string from `body.encrypt`.
 * @param encryptKey - Configured Lark Encrypt Key.
 * @returns Decrypted UTF-8 plaintext string, or `null` when decryption fails.
 */
export function decryptLarkPayload(encryptedBase64: string, encryptKey: string): string | null {
  if (encryptedBase64.length === 0) return null
  const raw = Buffer.from(encryptedBase64, BASE64_ENCODING)
  if (raw.byteLength < MIN_ENCRYPTED_BYTES) return null
  if ((raw.byteLength - AES_IV_BYTES) % AES_BLOCK_BYTES !== 0) return null

  const iv = raw.subarray(0, AES_IV_BYTES)
  const ciphertext = raw.subarray(AES_IV_BYTES)
  try {
    const decipher = createDecipheriv(AES_ALGORITHM, deriveLarkAesKey(encryptKey), iv)
    const decrypted = Buffer.concat([decipher.update(ciphertext), decipher.final()])
    return decrypted.toString(UTF8_ENCODING)
  } catch {
    return null
  }
}

/**
 * Parse a JSON string and ensure the root value is a non-null plain object.
 *
 * @param rawText - Candidate JSON text.
 * @returns Parsed key-value record, or `null` on syntax error or non-object JSON.
 */
export function parseJsonObject(rawText: string): Record<string, unknown> | null {
  try {
    const parsed = JSON.parse(rawText) as unknown
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>
    }
    return null
  } catch {
    return null
  }
}

/**
 * Configuration options for {@link BoundedEventDeduplicator}.
 */
export interface EventDeduplicatorOptions {
  /** Maximum number of active `event_id` entries retained in memory. */
  readonly maxEntries: number
  /** Expiration window in milliseconds for each recorded `event_id`. */
  readonly ttlMs: number
  /** Optional injectable wall-clock returning UTC epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Bounded LRU + TTL deduplicator preventing replayed or retried Lark webhook/WS events
 * from being dispatched more than once while guaranteeing bounded memory footprint.
 */
export class BoundedEventDeduplicator {
  private readonly maxEntries: number
  private readonly ttlMs: number
  private readonly now: () => number
  private readonly entries = new Map<string, number>()
  private readonly inFlight = new Set<string>()

  /**
   * Construct a {@link BoundedEventDeduplicator}.
   *
   * @param options - Capacity ceiling, entry TTL, and optional clock function.
   */
  constructor(options: EventDeduplicatorOptions) {
    this.maxEntries = options.maxEntries
    this.ttlMs = options.ttlMs
    this.now = options.now ?? Date.now
  }

  /** Number of currently tracked committed and in-flight `event_id` entries. */
  get size(): number {
    return this.entries.size + this.inFlight.size
  }

  /**
   * Attempt to reserve an `eventId` for exclusive in-flight processing before dispatch.
   *
   * Blocks both previously committed events within TTL and concurrent redeliveries while
   * allowing callers to call {@link release} on failure so transient errors can be retried.
   *
   * @param eventId - Unique Lark `event_id`.
   * @returns `true` if reservation succeeded; `false` if already in-flight or committed.
   */
  tryReserve(eventId: string): boolean {
    const currentMs = this.now()
    this.pruneExpiredEntries(currentMs)
    if (this.inFlight.has(eventId)) return false

    const existingExpiry = this.entries.get(eventId)
    if (existingExpiry !== undefined && currentMs < existingExpiry) {
      // Refresh recency in LRU order while preserving original expiration deadline.
      this.entries.delete(eventId)
      this.entries.set(eventId, existingExpiry)
      return false
    }

    this.inFlight.add(eventId)
    return true
  }

  /**
   * Permanently record a reserved `eventId` after successful dispatch with bounded LRU + TTL.
   *
   * @param eventId - Unique Lark `event_id` previously reserved via {@link tryReserve}.
   */
  commit(eventId: string): void {
    this.inFlight.delete(eventId)
    const currentMs = this.now()
    this.pruneExpiredEntries(currentMs)
    if (this.entries.has(eventId)) {
      this.entries.delete(eventId)
    } else if (this.entries.size >= this.maxEntries) {
      const oldestKey = this.entries.keys().next().value
      if (oldestKey !== undefined) this.entries.delete(oldestKey)
    }
    this.entries.set(eventId, currentMs + this.ttlMs)
  }

  /**
   * Release an in-flight reservation after a failed dispatch so Lark retries are accepted.
   *
   * @param eventId - Unique Lark `event_id` previously reserved via {@link tryReserve}.
   */
  release(eventId: string): void {
    this.inFlight.delete(eventId)
  }

  /**
   * Check whether `eventId` was already seen within its TTL window; otherwise record it immediately.
   *
   * @param eventId - Unique Lark `event_id`.
   * @returns `true` if `eventId` is an unexpired duplicate; `false` for first sighting.
   */
  isDuplicateAndRecord(eventId: string): boolean {
    if (!this.tryReserve(eventId)) return true
    this.commit(eventId)
    return false
  }

  /** Release all tracked committed and in-flight `event_id` entries. */
  clear(): void {
    this.entries.clear()
    this.inFlight.clear()
  }

  private pruneExpiredEntries(currentMs: number): void {
    for (const [key, expiresAt] of this.entries) {
      if (currentMs < expiresAt) continue
      this.entries.delete(key)
    }
  }
}
