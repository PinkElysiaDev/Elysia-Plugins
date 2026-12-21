/**
 * Pure `node:crypto` Ed25519 signing/verification primitives for QQ Open Platform Webhooks
 * (RFC 8410 PKCS#8 DER seed wrapping, zero external crypto dependencies).
 */

import { createPrivateKey, createPublicKey, type KeyObject, sign, verify } from 'node:crypto'
import type { QQAddressVerificationResponse } from './types.ts'

const ED25519_SEED_BYTES = 32
const ED25519_SIGNATURE_BYTES = 64
const ED25519_SIGNATURE_HEX_LENGTH = ED25519_SIGNATURE_BYTES * 2
const ED25519_PKCS8_DER_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex')
const HEX_SIGNATURE_PATTERN = /^[0-9a-f]+$/i
const UTF8_ENCODING = 'utf8'
const HEX_ENCODING = 'hex'
const KEY_FORMAT_DER = 'der' as const
const KEY_TYPE_PKCS8 = 'pkcs8' as const
const EMPTY_SEED_SECRET_ERROR = 'QQ Ed25519 seed secret must not be empty'

/**
 * Derive a deterministic 32-byte Ed25519 seed from a QQ bot `AppSecret`.
 *
 * Matches QQ Open Platform specification: repeat the UTF-8 secret bytes until
 * length reaches at least 32 bytes, then slice the first 32 bytes.
 *
 * @param secret - Non-empty QQ bot `AppSecret`.
 * @returns 32-byte Ed25519 private key seed.
 */
export function deriveEd25519Seed(secret: string): Buffer {
  const seedBytes = Buffer.from(secret, UTF8_ENCODING)
  if (seedBytes.byteLength === 0) {
    throw new Error(EMPTY_SEED_SECRET_ERROR)
  }
  if (seedBytes.byteLength >= ED25519_SEED_BYTES) {
    return Buffer.from(seedBytes.subarray(0, ED25519_SEED_BYTES))
  }
  const repeatedSeed = Buffer.alloc(ED25519_SEED_BYTES)
  for (let offset = 0; offset < ED25519_SEED_BYTES; offset += seedBytes.byteLength) {
    seedBytes.copy(
      repeatedSeed,
      offset,
      0,
      Math.min(seedBytes.byteLength, ED25519_SEED_BYTES - offset),
    )
  }
  return repeatedSeed
}

function createEd25519PrivateKey(secret: string): KeyObject {
  const seed = deriveEd25519Seed(secret)
  const pkcs8Der = Buffer.concat([ED25519_PKCS8_DER_PREFIX, seed])
  return createPrivateKey({
    key: pkcs8Der,
    format: KEY_FORMAT_DER,
    type: KEY_TYPE_PKCS8,
  })
}

/**
 * Sign a QQ Webhook Op `13` address verification challenge using Ed25519.
 *
 * @param secret - QQ bot `AppSecret`.
 * @param eventTs - `d.event_ts` timestamp string from the challenge frame.
 * @param plainToken - `d.plain_token` challenge string from the challenge frame.
 * @returns Response object `{ plain_token, signature }` with lowercase hex signature.
 */
export function signQQWebhookChallenge(
  secret: string,
  eventTs: string,
  plainToken: string,
): QQAddressVerificationResponse {
  const privateKey = createEd25519PrivateKey(secret)
  const message = Buffer.from(`${eventTs}${plainToken}`, UTF8_ENCODING)
  const signature = sign(null, message, privateKey).toString(HEX_ENCODING)
  return {
    plain_token: plainToken,
    signature,
  }
}

/**
 * Verify a QQ Webhook Op `0` Ed25519 request signature against `timestamp + rawBody`.
 *
 * @param secret - QQ bot `AppSecret`.
 * @param timestamp - `X-Signature-Timestamp` header value.
 * @param rawBody - Exact raw HTTP request body bytes or UTF-8 string.
 * @param signatureHex - `X-Signature-Ed25519` 128-character hex signature header.
 * @returns `true` if the signature is structurally valid and matches the derived public key.
 */
export function verifyQQWebhookSignature(
  secret: string,
  timestamp: string,
  rawBody: Buffer | string,
  signatureHex: string,
): boolean {
  const trimmedHex = signatureHex.trim()
  if (
    timestamp.length === 0 ||
    secret.length === 0 ||
    trimmedHex.length !== ED25519_SIGNATURE_HEX_LENGTH ||
    !HEX_SIGNATURE_PATTERN.test(trimmedHex)
  ) {
    return false
  }
  try {
    const privateKey = createEd25519PrivateKey(secret)
    const publicKey = createPublicKey(privateKey)
    const bodyBytes = Buffer.isBuffer(rawBody) ? rawBody : Buffer.from(rawBody, UTF8_ENCODING)
    const signedPayload = Buffer.concat([Buffer.from(timestamp, UTF8_ENCODING), bodyBytes])
    const signatureBytes = Buffer.from(trimmedHex, HEX_ENCODING)
    return verify(null, signedPayload, publicKey, signatureBytes)
  } catch {
    return false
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
