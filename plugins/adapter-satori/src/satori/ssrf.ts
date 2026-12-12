/**
 * Four-layer SSRF protection and DNS-pinning proxy fetch for Satori v1 `proxyUrls`
 * validation and `/v1/proxy/:url` media proxying, delegating IP/hostname/DNS/pinning
 * defenses to `@elysia-ai/kernel`'s unified L0 SSRF guard.
 */

import {
  ElysiaError,
  fetchWithPinnedSsrfGuard,
  isBlockedHostname,
  isPrivateOrReservedIp,
  type PinnedSsrfFetchResponse,
  SsrfErrorCode,
  validateOutboundUrl,
} from '@elysia-ai/kernel'
import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'

const ALLOWED_PROXY_PROTOCOLS: ReadonlySet<string> = new Set(['http:', 'https:'])
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_REDIRECT_MIN = 300
const HTTP_STATUS_REDIRECT_MAX = 400
const MAX_ASCII_CONTROL_CODE = 0x1f
const ASCII_DEL_CODE = 0x7f
const ENCODED_NULL_PATTERN = /%00/i
const IPV4_FAMILY = 4 as const
const IPV6_FAMILY = 6 as const

const SSRF_FORBIDDEN_CODES: ReadonlySet<string> = new Set([
  SsrfErrorCode.INVALID_URL,
  SsrfErrorCode.DISALLOWED_PROTOCOL,
  SsrfErrorCode.EMBEDDED_CREDENTIALS,
  SsrfErrorCode.BLOCKED_HOST,
  SsrfErrorCode.BLOCKED_IP,
  SsrfErrorCode.HOST_NOT_ALLOWLISTED,
  SsrfErrorCode.DNS_FAILED,
  SsrfErrorCode.TOO_MANY_REDIRECTS,
  SsrfErrorCode.INVALID_REDIRECT,
])

/**
 * Single DNS resolution record returned by {@link SatoriDnsLookupFn}.
 */
export interface SatoriResolvedIpRecord {
  /** Resolved IPv4 or IPv6 literal address. */
  readonly address: string
  /** Address family (`4` or `6`). */
  readonly family: typeof IPV4_FAMILY | typeof IPV6_FAMILY
}

/**
 * Injectable DNS lookup signature returning all resolved A/AAAA records for a hostname.
 */
export type SatoriDnsLookupFn = (hostname: string) => Promise<readonly SatoriResolvedIpRecord[]>

/**
 * Options controlling {@link validateSatoriProxyUrl}.
 */
export interface ValidateSatoriProxyUrlOptions {
  /** Optional prefix allowlist; when provided, target URL must match at least one prefix. */
  readonly allowlist?: readonly string[]
  /** Optional custom DNS resolver overriding `node:dns/promises.lookup`. */
  readonly dnsLookup?: SatoriDnsLookupFn
  /** Optional cancellation signal forwarded to L0 DNS validation. */
  readonly signal?: AbortSignal
}

/**
 * Options controlling DNS-pinned Satori proxy fetching in {@link fetchSatoriProxyWithPinnedGuard}.
 */
export interface FetchSatoriProxyOptions extends ValidateSatoriProxyUrlOptions {
  /** Maximum response bytes buffered before aborting with HTTP 413. */
  readonly maxProxyBytes: number
  /** Upstream request timeout in milliseconds. */
  readonly timeoutMs: number
}

function createSsrfBlockedError(
  reason: string,
  details?: Readonly<Record<string, unknown>>,
  cause?: unknown,
): ElysiaError {
  return createProtocolError({
    code: ProtocolErrorCode.INVALID_MEDIA_URI,
    message: `Blocked Satori proxy URL: ${reason}`,
    httpStatus: HTTP_STATUS_FORBIDDEN,
    retryable: false,
    details: { reason, ...details },
    cause,
  })
}

function hasControlCharacter(value: string): boolean {
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index)
    if (code <= MAX_ASCII_CONTROL_CODE || code === ASCII_DEL_CODE) return true
  }
  return false
}

function parseCandidateProxyUrl(rawUrl: string): URL {
  if (hasControlCharacter(rawUrl) || ENCODED_NULL_PATTERN.test(rawUrl)) {
    throw createSsrfBlockedError('URL contains forbidden control or null characters')
  }
  let parsed: URL
  try {
    parsed = new URL(rawUrl)
  } catch {
    throw createSsrfBlockedError('malformed proxy URL syntax')
  }
  if (!ALLOWED_PROXY_PROTOCOLS.has(parsed.protocol)) {
    throw createSsrfBlockedError(`disallowed protocol "${parsed.protocol}"`, {
      protocol: parsed.protocol,
    })
  }
  if (parsed.username.length > 0 || parsed.password.length > 0) {
    throw createSsrfBlockedError('embedded URL credentials are forbidden')
  }
  if (isBlockedHostname(parsed.hostname)) {
    throw createSsrfBlockedError(
      `target host "${parsed.hostname}" is private, loopback, or metadata`,
      { hostname: parsed.hostname },
    )
  }
  return parsed
}

function assertProxyAllowlistMatch(parsed: URL, allowlist: readonly string[] | undefined): void {
  if (allowlist !== undefined && !isUrlAllowedByPrefixes(parsed, allowlist)) {
    throw createSsrfBlockedError('URL is not permitted by proxyUrls allowlist', {
      origin: parsed.origin,
    })
  }
}

function mapKernelSsrfErrorToProxyError(error: unknown): ElysiaError {
  if (!ElysiaError.is(error)) {
    return createProtocolError({
      code: ProtocolErrorCode.UPSTREAM_FAILED,
      message: 'Failed to fetch upstream Satori proxy media',
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: true,
      cause: error,
    })
  }
  if (error.code === SsrfErrorCode.RESPONSE_TOO_LARGE) {
    return createProtocolError({
      code: ProtocolErrorCode.MEDIA_TOO_LARGE,
      message: error.message,
      httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
      retryable: false,
      details: { ssrfCode: error.code, ...error.details },
      cause: error,
    })
  }
  if (error.code === SsrfErrorCode.TOO_MANY_REDIRECTS) {
    return createSsrfBlockedError(
      'upstream HTTP redirects are forbidden',
      { ssrfCode: error.code },
      error,
    )
  }
  if (SSRF_FORBIDDEN_CODES.has(error.code)) {
    return createSsrfBlockedError(error.message, { ssrfCode: error.code, ...error.details }, error)
  }
  return createProtocolError({
    code: ProtocolErrorCode.UPSTREAM_FAILED,
    message: error.message,
    httpStatus: error.httpStatus,
    retryable: error.retryable,
    details: { ssrfCode: error.code, ...error.details },
    cause: error,
  })
}

function isMatchedByAllowlistPrefix(target: URL, rawPrefix: string): boolean {
  let allowed: URL
  try {
    allowed = new URL(rawPrefix)
  } catch {
    return false
  }
  if (target.protocol !== allowed.protocol || target.host !== allowed.host) {
    return false
  }
  if (allowed.pathname === '/' || target.pathname === allowed.pathname) {
    return true
  }
  const boundaryPrefix = allowed.pathname.endsWith('/') ? allowed.pathname : `${allowed.pathname}/`
  return target.pathname.startsWith(boundaryPrefix)
}

/**
 * Determine whether a literal IPv4 or IPv6 address falls within a private, loopback,
 * link-local, cloud-metadata, multicast, or otherwise SSRF-blocked range.
 *
 * Delegates directly to `@elysia-ai/kernel`'s L0 {@link isPrivateOrReservedIp}.
 *
 * @param rawAddress - Candidate IP literal string (optionally bracketed IPv6).
 * @returns `true` if the IP is blocked or malformed.
 */
export function isBlockedIpAddress(rawAddress: string): boolean {
  return isPrivateOrReservedIp(rawAddress)
}

/**
 * Check whether `targetUrl` matches at least one allowed origin+path prefix without
 * allowing host-suffix (`evil.com`) or sibling-path confusion.
 *
 * @param targetUrl - Parsed target URL to inspect.
 * @param allowlist - Permitted prefix URLs (from server config or online bot `proxyUrls`).
 * @returns `true` if `targetUrl` is covered by an allowlist entry.
 */
export function isUrlAllowedByPrefixes(targetUrl: URL, allowlist: readonly string[]): boolean {
  return allowlist.some((prefix) => isMatchedByAllowlistPrefix(targetUrl, prefix))
}

/**
 * Synchronously check whether a candidate `proxyUrl` uses an allowed `http(s):` scheme
 * and does not point at localhost, internal domains, or private/loopback/metadata IP literals.
 *
 * @param rawUrl - Candidate proxy URL string.
 * @returns `true` when the URL passes synchronous SSRF checks.
 */
export function isSafeSatoriProxyUrl(rawUrl: string): boolean {
  try {
    parseCandidateProxyUrl(rawUrl)
    return true
  } catch {
    return false
  }
}

/**
 * Filter an array of advertised Satori `proxyUrls`, dropping duplicates and any entries
 * violating synchronous SSRF scheme/host/IP checks.
 *
 * @param rawUrls - Raw `proxy_urls` / `proxyUrls` entries.
 * @returns Frozen deduplicated array of syntactically safe `http(s):` URLs.
 */
export function filterSafeSatoriProxyUrls(rawUrls: readonly string[]): readonly string[] {
  const safeUrls: string[] = []
  const seen = new Set<string>()
  for (const rawUrl of rawUrls) {
    if (seen.has(rawUrl) || !isSafeSatoriProxyUrl(rawUrl)) continue
    seen.add(rawUrl)
    safeUrls.push(rawUrl)
  }
  return Object.freeze(safeUrls)
}

/**
 * Perform full four-layer SSRF validation on a Satori proxy target URL using
 * `@elysia-ai/kernel`'s L0 {@link validateOutboundUrl}:
 * 1. Strict `http:` / `https:` scheme and no credentials/control bytes;
 * 2. Optional origin+path prefix allowlist enforcement;
 * 3. Hostname and literal/obfuscated IPv4/IPv6 private/loopback/metadata rejection;
 * 4. DNS A/AAAA resolution verifying EVERY returned IP is globally routable.
 *
 * @param rawUrl - Candidate target URL to validate.
 * @param options - Optional prefix allowlist, injectable DNS lookup, and abort signal.
 * @returns Validated {@link URL} safe for non-redirecting fetch.
 * @throws {ElysiaError} HTTP 403 (`PROTO_INVALID_MEDIA_URI`) if any SSRF rule rejects the URL.
 */
export async function validateSatoriProxyUrl(
  rawUrl: string,
  options: ValidateSatoriProxyUrlOptions = {},
): Promise<URL> {
  const parsed = parseCandidateProxyUrl(rawUrl)
  assertProxyAllowlistMatch(parsed, options.allowlist)
  try {
    const validated = await validateOutboundUrl(parsed.href, {
      allowedProtocols: ['http:', 'https:'],
      allowLoopback: false,
      lookupFn: options.dnsLookup,
      signal: options.signal,
    })
    return validated.url
  } catch (error: unknown) {
    throw mapKernelSsrfErrorToProxyError(error)
  }
}

/**
 * Fetch a Satori proxy target URL through `@elysia-ai/kernel`'s DNS-pinned L0 SSRF guard,
 * eliminating DNS Rebinding TOCTOU between validation and TCP/TLS connection establishment
 * while forbidding all HTTP 3xx redirects and enforcing `maxProxyBytes`.
 *
 * @param rawUrl - Candidate decoded target URL.
 * @param options - Allowlist, DNS lookup seam, byte limit, timeout, and abort signal.
 * @returns Completed {@link PinnedSsrfFetchResponse} from the verified pinned IP.
 * @throws {ElysiaError} HTTP 403 on SSRF/redirect block, HTTP 413 on size limit, or 502/504 on I/O error.
 */
export async function fetchSatoriProxyWithPinnedGuard(
  rawUrl: string,
  options: FetchSatoriProxyOptions,
): Promise<PinnedSsrfFetchResponse> {
  const parsed = parseCandidateProxyUrl(rawUrl)
  assertProxyAllowlistMatch(parsed, options.allowlist)
  let response: PinnedSsrfFetchResponse
  try {
    response = await fetchWithPinnedSsrfGuard(parsed.href, {
      method: 'GET',
      allowedProtocols: ['http:', 'https:'],
      allowLoopback: false,
      lookupFn: options.dnsLookup,
      maxRedirects: 0,
      maxResponseBytes: options.maxProxyBytes,
      timeoutMs: options.timeoutMs,
      signal: options.signal,
    })
  } catch (error: unknown) {
    throw mapKernelSsrfErrorToProxyError(error)
  }
  if (response.status >= HTTP_STATUS_REDIRECT_MIN && response.status < HTTP_STATUS_REDIRECT_MAX) {
    throw createSsrfBlockedError('upstream HTTP redirects are forbidden', {
      status: response.status,
    })
  }
  return response
}

/** HTTP status code returned when SSRF validation blocks a proxy target (`403`). */
export const SATORI_SSRF_BLOCKED_STATUS = HTTP_STATUS_FORBIDDEN
