/**
 * Security guardrails for `@elysia-ai/plugin-tts`:
 * 1. Owner-only authorization enforcement for channel writes and live testing;
 * 2. Plaintext secret rejection, masked-placeholder exfiltration blocking, and
 *    origin-change secret confirmation checks;
 * 3. SSRF protection across IPv4, IPv6, IPv4-mapped/embedded IPv6, cloud metadata,
 *    DNS resolution, and per-hop manual redirect validation.
 */

import { lookup as dnsLookupPromises } from 'node:dns/promises'
import { isIP } from 'node:net'
import {
  ElysiaError,
  fetchWithPinnedSsrfGuard,
  isBlockedHostname,
  isPlainRecord,
  isPrivateOrReservedIp,
  isSensitiveFieldName,
  type SecretRedactor,
  SsrfErrorCode,
  type ValidatedOutboundUrl,
  validateOutboundUrl,
} from '@elysia-ai/kernel'
import {
  createTtsError,
  formatTtsErrorMessage,
  TtsAccessRole,
  type TtsActorContext,
  TtsErrorCode,
} from './config.ts'

/** Maximum HTTP redirect hops validated by {@link safeFetchWithRedirects}. */
export const MAX_TTS_REDIRECT_HOPS = 3

/** Hard ceiling on upstream TTS HTTP response payload bytes (`20 MiB`). */
export const MAX_TTS_RESPONSE_BYTES = 20 * 1_024 * 1_024

const MAX_OBJECT_WALK_DEPTH = 16
const NULL_BYTE_CHAR = '\0'
const HEADER_NEWLINE_PATTERN = /[\r\n]/
const HTTP_PROTOCOL = 'http:'
const HTTPS_PROTOCOL = 'https:'
const WS_PROTOCOL = 'ws:'
const WSS_PROTOCOL = 'wss:'

const DEFAULT_HTTP_PROTOCOLS: ReadonlySet<string> = new Set([HTTP_PROTOCOL, HTTPS_PROTOCOL])
const HTTP_STATUS_MOVED_PERMANENTLY = 301
const HTTP_STATUS_FOUND = 302
const HTTP_STATUS_SEE_OTHER = 303
const HTTP_STATUS_TEMPORARY_REDIRECT = 307
const HTTP_STATUS_PERMANENT_REDIRECT = 308
const REDIRECT_STATUS_CODES: ReadonlySet<number> = new Set([
  HTTP_STATUS_MOVED_PERMANENTLY,
  HTTP_STATUS_FOUND,
  HTTP_STATUS_SEE_OTHER,
  HTTP_STATUS_TEMPORARY_REDIRECT,
  HTTP_STATUS_PERMANENT_REDIRECT,
])
const POST_TO_GET_REDIRECT_STATUSES: ReadonlySet<number> = new Set([
  HTTP_STATUS_MOVED_PERMANENTLY,
  HTTP_STATUS_FOUND,
  HTTP_STATUS_SEE_OTHER,
])
const LOCATION_HEADER = 'location'
const CONTENT_TYPE_HEADER_LOWER = 'content-type'
const CONTENT_LENGTH_HEADER_LOWER = 'content-length'
const IPV6_ADDRESS_FAMILY = 6 as const
const IPV4_ADDRESS_FAMILY = 4 as const

const SECRET_REF_INLINE_PATTERN = /\$\{secret:([A-Za-z0-9._-]+)\}/g
const SECRET_REF_ANY_PATTERN = /\$\{(?:secret|env):([A-Za-z0-9._-]+)\}/
const VALID_SECRET_FIELD_PATTERN =
  /^(?:(?:Bearer|Basic|Token|ApiKey)\s+)?\$\{secret:([A-Za-z0-9._-]+)\}$/i
const RAW_AUTH_SCHEME_PATTERN = /^(?:Bearer|Basic|Token|ApiKey)\s+(\S.*)$/i
const RAW_API_KEY_PREFIX_PATTERN =
  /\b(?:sk-[A-Za-z0-9_-]{8,}|sk-proj-[A-Za-z0-9_-]{8,}|AKIA[0-9A-Z]{16}|ghp_[A-Za-z0-9]{20,})\b/
const MASKED_TOKEN_PATTERN =
  /^(?:\*{3,}|•{3,}|\[REDACTED\]|<redacted>|REDACTED|\*{2,}[^\s]*\*{2,})$/i
const EXTRA_SENSITIVE_KEY_PATTERN =
  /(?:subscription[-_]?key|access[-_]?key|x-api-key|auth[-_]?header)/i
const URL_EMBEDDED_CRED_PATTERN = /^[a-z][a-z0-9+.-]*:\/\/[^/\s@]+@/i

const ALWAYS_BLOCKED_HOSTNAMES: ReadonlySet<string> = new Set([
  'metadata.google.internal',
  'metadata.goog',
  'metadata.azure.internal',
  'metadata.aws.internal',
  'instance-data',
  'instance-data.ec2.internal',
])
const LOOPBACK_EXACT_HOSTNAMES: ReadonlySet<string> = new Set([
  'localhost',
  'localhost.localdomain',
  'ip6-localhost',
  'ip6-loopback',
])
const LOOPBACK_HOSTNAME_SUFFIX = '.localhost'
const PRIVATE_HOSTNAME_SUFFIXES: readonly string[] = Object.freeze([
  '.local',
  '.localdomain',
  '.internal',
])

const IPV4_OCTET_COUNT = 4
const IPV4_OCTET_BITS = 8
const IPV4_BIT_LENGTH = 32
const IPV4_MAX_OCTET = 255
const IPV4_ALL_BITS_MASK = 0xffff_ffff
const DECIMAL_RADIX = 10
const HEX_RADIX = 16
const IPV4_DECIMAL_OCTET_PATTERN = /^(?:0|[1-9]\d{0,2})$/

const IPV6_GROUP_COUNT = 8
const IPV6_DOUBLE_COLON = '::'
const IPV6_SINGLE_COLON = ':'
const IPV6_ZONE_DELIMITER = '%'
const IPV6_HEX_GROUP_PATTERN = /^[0-9a-f]{1,4}$/
const IPV6_MAX_SPLIT_PARTS = 2
const IPV6_AWS_IMDS_FIRST = 0xfd00
const IPV6_AWS_IMDS_SECOND = 0x0ec2
const IPV6_AWS_IMDS_EIGHTH = 0x0254
const IPV6_ULA_MASK = 0xfe00
const IPV6_ULA_PREFIX = 0xfc00
const IPV6_SITE_LOCAL_MASK = 0xffc0
const IPV6_SITE_LOCAL_PREFIX = 0xfec0

const STATIC_PUBLIC_PLACEHOLDER_IP = '93.184.216.34'
const STATIC_LOOPBACK_PLACEHOLDER_IP = '127.0.0.1'

const KERNEL_SSRF_BLOCK_CODES: ReadonlySet<string> = new Set([
  SsrfErrorCode.DISALLOWED_PROTOCOL,
  SsrfErrorCode.EMBEDDED_CREDENTIALS,
  SsrfErrorCode.BLOCKED_HOST,
  SsrfErrorCode.BLOCKED_IP,
  SsrfErrorCode.HOST_NOT_ALLOWLISTED,
  SsrfErrorCode.TOO_MANY_REDIRECTS,
  SsrfErrorCode.INVALID_REDIRECT,
])

interface Ipv4CidrRange {
  readonly network: number
  readonly prefixLength: number
}

const IPV4_CLOUD_METADATA_RANGE: Ipv4CidrRange = { network: 0x6464_64c8, prefixLength: 32 }
const IPV4_LOOPBACK_RANGE: Ipv4CidrRange = { network: 0x7f00_0000, prefixLength: 8 }

const IPV4_PRIVATE_LAN_RANGES: readonly Ipv4CidrRange[] = Object.freeze([
  { network: 0x0a00_0000, prefixLength: 8 }, // 10.0.0.0/8
  { network: 0x6440_0000, prefixLength: 10 }, // 100.64.0.0/10 CGNAT
  { network: 0xac10_0000, prefixLength: 12 }, // 172.16.0.0/12
  { network: 0xc0a8_0000, prefixLength: 16 }, // 192.168.0.0/16
])

/**
 * Network reachability class assigned to a target hostname or resolved IP address (`as const`).
 */
export const HostAddressClass = {
  PUBLIC: 'public',
  LOOPBACK: 'loopback',
  PRIVATE_LAN: 'private-lan',
  ALWAYS_BLOCKED: 'always-blocked',
} as const

/** Union of {@link HostAddressClass} values. */
export type HostAddressClass = (typeof HostAddressClass)[keyof typeof HostAddressClass]

/**
 * Resolved IP address record returned by {@link TtsDnsLookupFn}.
 */
export interface ResolvedIpAddress {
  readonly address: string
  readonly family: typeof IPV4_ADDRESS_FAMILY | typeof IPV6_ADDRESS_FAMILY
}

/**
 * Injectable DNS lookup hook used by SSRF endpoint validation.
 */
export type TtsDnsLookupFn = (
  hostname: string,
  signal?: AbortSignal,
) => Promise<readonly ResolvedIpAddress[]>

/**
 * Injectable Fetch API transport hook.
 */
export type TtsFetchFn = (url: string, init: RequestInit) => Promise<Response>

/**
 * Secret lookup callback resolving `<key>` from `${secret:<key>}` strictly in memory.
 */
export type SecretResolverFn = (key: string) => string | undefined

/**
 * Outbound SSRF policy governing permitted protocols and host address classes.
 */
export interface TtsSsrfPolicy {
  readonly allowedProtocols?: ReadonlySet<string>
  readonly isLoopbackAllowed: boolean
  readonly isPrivateNetworkAllowed: boolean
  readonly isInsecureHttpAllowed: boolean
}

/**
 * Options passed to {@link validateTtsEndpointUrl}.
 */
export interface ValidateEndpointOptions {
  readonly shouldResolveDns?: boolean
  readonly dnsLookup?: TtsDnsLookupFn
  readonly signal?: AbortSignal
}

/**
 * Parameters passed to {@link assertOriginChangeSafe}.
 */
export interface OriginChangeCheckParams {
  readonly existingEndpoint: string
  readonly nextEndpoint: string
  readonly existingConfig: unknown
  readonly nextConfig: unknown
  readonly isOriginChangeConfirmed?: boolean
}

/**
 * Validated outbound TTS endpoint target with optional DNS-pinned IP records.
 */
export interface ValidatedTtsEndpointTarget {
  readonly url: URL
  readonly pinnedAddress?: string
  readonly family?: typeof IPV4_ADDRESS_FAMILY | typeof IPV6_ADDRESS_FAMILY
  readonly resolvedAddresses?: readonly ResolvedIpAddress[]
}

/**
 * Options passed to {@link safeFetchWithRedirects}.
 */
export interface SafeFetchOptions {
  readonly url: string
  readonly method: string
  readonly headers: Readonly<Record<string, string>>
  readonly body?: string | Uint8Array
  readonly timeoutMs: number
  readonly signal?: AbortSignal
  readonly ssrfPolicy: TtsSsrfPolicy
  /** Optional injectable Fetch transport for tests; omitted in production to use L0 DNS-pinned fetch. */
  readonly fetchFn?: TtsFetchFn
  readonly dnsLookup?: TtsDnsLookupFn
  readonly redactor: SecretRedactor
  readonly maxBytes?: number
}

/**
 * Outcome returned by {@link safeFetchWithRedirects}.
 */
export interface SafeFetchResult {
  readonly finalUrl: string
  readonly status: number
  readonly contentType: string
  readonly bytes: Uint8Array
}

type Ipv6Groups = readonly [number, number, number, number, number, number, number, number]

// ═══════════════════════════════════════════════════════════════════════════
// Authorization & Secret Safety
// ═══════════════════════════════════════════════════════════════════════════

/**
 * Enforce strict fail-closed `owner` authorization before mutating channels or running live tests.
 *
 * Rejects both omitted (`undefined`) and non-owner actors with HTTP 403 (`TTS_SECURITY_FORBIDDEN`).
 *
 * @param actor - Caller actor context supplied by control-plane/RPC/service callers.
 * @param operation - Human-readable operation name included in error diagnostics.
 * @throws {ElysiaError} With `TTS_SECURITY_FORBIDDEN` (403) when `actor?.role !== 'owner'`.
 */
export function assertOwnerAccess(actor: TtsActorContext | undefined, operation: string): void {
  if (actor?.role === TtsAccessRole.OWNER) return
  const receivedRole = actor?.role ?? 'anonymous'
  throw createTtsError({
    code: TtsErrorCode.SECURITY_FORBIDDEN,
    message: `Operation "${operation}" requires owner role (received "${receivedRole}")`,
    details: { operation, role: receivedRole },
  })
}

/**
 * Verify that a WebUI RPC request principal holds `owner` privileges.
 *
 * @param principal - Authenticated principal from `RpcRequestContext`.
 * @param operation - RPC method identifier for audit diagnostics.
 * @throws {ElysiaError} With `TTS_SECURITY_FORBIDDEN` (403) if missing or non-owner.
 */
export function assertRpcOwnerPrincipal(
  principal: { readonly role: string } | undefined,
  operation: string,
): void {
  if (principal?.role === TtsAccessRole.OWNER) return
  throw createTtsError({
    code: TtsErrorCode.SECURITY_FORBIDDEN,
    message: `RPC "${operation}" requires owner principal`,
    details: { operation, role: principal?.role ?? 'anonymous' },
  })
}

/**
 * Determine whether a field or HTTP header name carries sensitive credential material.
 *
 * @param fieldName - Object property key or HTTP header name.
 * @returns `true` if the field must hold only `${secret:...}` references and never plaintext/masks.
 */
export function isTtsSensitiveFieldName(fieldName: string): boolean {
  return isSensitiveFieldName(fieldName) || EXTRA_SENSITIVE_KEY_PATTERN.test(fieldName)
}

/**
 * Determine whether a string is a redacted/masked placeholder (e.g. `***`, `[REDACTED]`, `Bearer ***`).
 *
 * @param rawValue - Candidate header or credential field value.
 * @returns `true` if the value is a masked placeholder that must never be stored or transmitted.
 */
export function isMaskedCredentialValue(rawValue: string): boolean {
  const trimmed = rawValue.trim()
  if (trimmed.length === 0) return false
  if (MASKED_TOKEN_PATTERN.test(trimmed)) return true
  const authMatch = RAW_AUTH_SCHEME_PATTERN.exec(trimmed)
  const authToken = authMatch?.[1]?.trim()
  return authToken !== undefined && MASKED_TOKEN_PATTERN.test(authToken)
}

/**
 * Determine whether a credential string uses the authorized `${secret:<key>}` reference syntax.
 *
 * @param rawValue - Candidate credential string (optionally prefixed with `Bearer `/`Basic `/`Token `).
 * @returns `true` when the value references a managed secret without embedding plaintext.
 */
export function isValidSecretReferenceValue(rawValue: string): boolean {
  return VALID_SECRET_FIELD_PATTERN.test(rawValue.trim())
}

function collectSecretKeysFromNode(value: unknown, keys: Set<string>, depth: number): void {
  if (depth > MAX_OBJECT_WALK_DEPTH) return
  if (typeof value === 'string') {
    for (const match of value.matchAll(SECRET_REF_INLINE_PATTERN)) {
      const key = match[1]
      if (key !== undefined) keys.add(key)
    }
    return
  }
  if (Array.isArray(value)) {
    for (const item of value) {
      collectSecretKeysFromNode(item, keys, depth + 1)
    }
    return
  }
  if (!isPlainRecord(value)) return
  for (const fieldValue of Object.values(value)) {
    collectSecretKeysFromNode(fieldValue, keys, depth + 1)
  }
}

/**
 * Extract all `${secret:<key>}` key names referenced anywhere inside a channel configuration tree.
 *
 * @param value - Parsed channel `config` object or arbitrary JSON value.
 * @returns Frozen set of referenced secret keys.
 */
export function extractSecretReferenceKeys(value: unknown): ReadonlySet<string> {
  const keys = new Set<string>()
  collectSecretKeysFromNode(value, keys, 0)
  return keys
}

function validateStringForStorage(fieldPath: string, fieldKey: string, rawValue: string): void {
  const trimmed = rawValue.trim()
  if (trimmed.length === 0) return

  if (isTtsSensitiveFieldName(fieldKey)) {
    if (isMaskedCredentialValue(trimmed)) {
      throw createTtsError({
        code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
        message: `Refusing to store masked placeholder in sensitive field "${fieldPath}"`,
        details: { fieldPath },
      })
    }
    if (!isValidSecretReferenceValue(trimmed)) {
      throw createTtsError({
        code: TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN,
        message: `Sensitive field "${fieldPath}" must store a \${secret:...} reference, never plaintext credentials`,
        details: { fieldPath },
      })
    }
    return
  }

  if (RAW_API_KEY_PREFIX_PATTERN.test(trimmed)) {
    throw createTtsError({
      code: TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN,
      message: `Plaintext API key detected in "${fieldPath}"; store credentials via \${secret:...}`,
      details: { fieldPath },
    })
  }
  const authMatch = RAW_AUTH_SCHEME_PATTERN.exec(trimmed)
  if (authMatch === null) return
  if (isMaskedCredentialValue(trimmed)) {
    throw createTtsError({
      code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
      message: `Refusing to store masked credential placeholder in "${fieldPath}"`,
      details: { fieldPath },
    })
  }
  if (!isValidSecretReferenceValue(trimmed)) {
    throw createTtsError({
      code: TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN,
      message: `Authorization value in "${fieldPath}" must use \${secret:...} reference syntax`,
      details: { fieldPath },
    })
  }
}

function validateConfigNodeForStorage(value: unknown, fieldPath: string, depth: number): void {
  if (depth > MAX_OBJECT_WALK_DEPTH) return
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index += 1) {
      validateConfigNodeForStorage(value[index], `${fieldPath}[${String(index)}]`, depth + 1)
    }
    return
  }
  if (!isPlainRecord(value)) return
  for (const [key, entryValue] of Object.entries(value)) {
    const nextPath = fieldPath.length > 0 ? `${fieldPath}.${key}` : key
    if (typeof entryValue === 'string') {
      validateStringForStorage(nextPath, key, entryValue)
    } else {
      validateConfigNodeForStorage(entryValue, nextPath, depth + 1)
    }
  }
}

/**
 * Audit a channel endpoint and configuration tree before persistence in `tts__channels`.
 *
 * Rejects plaintext credentials, URL-embedded credentials, and redacted placeholders (`***`/`[REDACTED]`).
 *
 * @param configObj - Candidate parsed channel configuration object.
 * @param endpoint - Candidate channel endpoint URL string.
 * @throws {ElysiaError} With `TTS_PLAINTEXT_SECRET_FORBIDDEN` or `TTS_CREDENTIAL_LEAK_BLOCKED`.
 */
export function validateChannelSecretsForStorage(configObj: unknown, endpoint: string): void {
  const trimmedEndpoint = endpoint.trim()
  if (
    URL_EMBEDDED_CRED_PATTERN.test(trimmedEndpoint) ||
    RAW_API_KEY_PREFIX_PATTERN.test(trimmedEndpoint)
  ) {
    throw createTtsError({
      code: TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN,
      message: 'Channel endpoint must not contain embedded credentials or plaintext API keys',
    })
  }
  if (isMaskedCredentialValue(trimmedEndpoint)) {
    throw createTtsError({
      code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
      message: 'Channel endpoint must not contain masked credential placeholders',
    })
  }
  validateConfigNodeForStorage(configObj, '', 0)
}

function tryExtractOrigin(rawUrl: string): string | null {
  const trimmed = rawUrl.trim()
  if (trimmed.length === 0) return null
  try {
    return new URL(trimmed).origin
  } catch {
    return null
  }
}

/**
 * Enforce anti-exfiltration protection when a channel edit alters `endpoint` origin.
 *
 * Blocks reusing existing `${secret:...}` references across a different `origin`
 * (`scheme + host + port`) unless the caller rotates to new secret keys or sets
 * `isOriginChangeConfirmed: true`.
 *
 * @param params - Existing and updated endpoints, configs, and confirmation flag.
 * @throws {ElysiaError} With `TTS_CREDENTIAL_LEAK_BLOCKED` (403) when origin changes unconfirmed.
 */
export function assertOriginChangeSafe(params: OriginChangeCheckParams): void {
  const existingOrigin = tryExtractOrigin(params.existingEndpoint)
  const nextOrigin = tryExtractOrigin(params.nextEndpoint)
  if (existingOrigin === null || nextOrigin === null || existingOrigin === nextOrigin) {
    return
  }

  const existingKeys = extractSecretReferenceKeys(params.existingConfig)
  const nextKeys = extractSecretReferenceKeys(params.nextConfig)
  const reusedKeys = [...nextKeys].filter((key) => existingKeys.has(key))
  if (reusedKeys.length === 0 || params.isOriginChangeConfirmed === true) {
    return
  }

  throw createTtsError({
    code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
    message: `Changing channel endpoint origin while reusing existing \${secret:...} references requires new secret keys or explicit confirmation`,
    details: { existingOrigin, nextOrigin, reusedSecretKeys: reusedKeys },
  })
}

/**
 * Resolve `${secret:<key>}` references strictly in memory and register plaintext into `redactor`.
 *
 * Blocks masked placeholders and unresolved references from ever being sent upstream.
 *
 * @param rawValue - String potentially containing `${secret:<key>}` placeholders.
 * @param resolveSecret - In-memory secret lookup callback.
 * @param redactor - Active {@link SecretRedactor} scrubbing plaintext from logs and errors.
 * @param isSensitiveField - Whether the field is a sensitive credential field.
 * @returns Resolved string value ready for ephemeral outbound use.
 */
export function resolveSecretsInString(
  rawValue: string,
  resolveSecret: SecretResolverFn,
  redactor: SecretRedactor,
  isSensitiveField: boolean,
): string {
  if (isSensitiveField && isMaskedCredentialValue(rawValue)) {
    throw createTtsError({
      code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
      message: 'Refusing to send masked credential placeholder to upstream TTS endpoint',
    })
  }

  const resolved = rawValue.replace(SECRET_REF_INLINE_PATTERN, (_full, key: string) => {
    const secretValue = resolveSecret(key)
    if (secretValue === undefined || secretValue.length === 0) {
      throw createTtsError({
        code: TtsErrorCode.SECRET_MISSING,
        message: `Referenced TTS secret "${key}" is not configured`,
        details: { secretKey: key },
      })
    }
    if (isMaskedCredentialValue(secretValue)) {
      throw createTtsError({
        code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
        message: `Resolved TTS secret "${key}" contains a masked placeholder and cannot be transmitted`,
        details: { secretKey: key },
      })
    }
    redactor.register(secretValue)
    return secretValue
  })

  if (isSensitiveField && SECRET_REF_ANY_PATTERN.test(resolved)) {
    throw createTtsError({
      code: TtsErrorCode.SECRET_MISSING,
      message: 'Unresolved secret reference detected in outbound TTS credential',
    })
  }
  return resolved
}

/**
 * Verify that outbound HTTP/WebSocket headers contain no CRLF injection, masked credentials,
 * or unresolved `${secret:...}` placeholders.
 *
 * @param headers - Outbound header dictionary.
 * @throws {ElysiaError} With `TTS_CREDENTIAL_LEAK_BLOCKED`, `TTS_SECRET_MISSING`, or `TTS_INVALID_ARGUMENT`.
 */
export function assertOutboundHeadersSafe(headers: Readonly<Record<string, string>>): void {
  for (const [name, value] of Object.entries(headers)) {
    if (HEADER_NEWLINE_PATTERN.test(name) || HEADER_NEWLINE_PATTERN.test(value)) {
      throw createTtsError({
        code: TtsErrorCode.INVALID_ARGUMENT,
        message: `Header "${name}" contains forbidden CR/LF control characters`,
      })
    }
    if (!isTtsSensitiveFieldName(name)) continue
    if (isMaskedCredentialValue(value)) {
      throw createTtsError({
        code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
        message: `Refusing to transmit masked credential placeholder in header "${name}"`,
        details: { headerName: name },
      })
    }
    if (SECRET_REF_ANY_PATTERN.test(value)) {
      throw createTtsError({
        code: TtsErrorCode.SECRET_MISSING,
        message: `Refusing to transmit unresolved secret placeholder in header "${name}"`,
        details: { headerName: name },
      })
    }
  }
}

// ═══════════════════════════════════════════════════════════════════════════
// SSRF Classification & Guarded HTTP Fetch
// ═══════════════════════════════════════════════════════════════════════════

function stripIpv6Brackets(hostname: string): string {
  return hostname.startsWith('[') && hostname.endsWith(']') ? hostname.slice(1, -1) : hostname
}

function normalizeHostname(rawHostname: string): string {
  let normalized = stripIpv6Brackets(rawHostname.trim().toLowerCase())
  while (normalized.endsWith('.')) {
    normalized = normalized.slice(0, -1)
  }
  return normalized
}

function parseIpv4ToUint32(address: string): number | null {
  const parts = address.split('.')
  if (parts.length !== IPV4_OCTET_COUNT) return null

  let value = 0
  for (const part of parts) {
    if (!IPV4_DECIMAL_OCTET_PATTERN.test(part)) return null
    const octet = Number.parseInt(part, DECIMAL_RADIX)
    if (octet > IPV4_MAX_OCTET) return null
    value = ((value << IPV4_OCTET_BITS) | octet) >>> 0
  }
  return value
}

function isIpv4InRange(addressInt: number, range: Ipv4CidrRange): boolean {
  const mask = (IPV4_ALL_BITS_MASK << (IPV4_BIT_LENGTH - range.prefixLength)) >>> 0
  return (addressInt & mask) >>> 0 === range.network
}

function classifyBlockedIpv4(addressInt: number): HostAddressClass {
  if (isIpv4InRange(addressInt, IPV4_CLOUD_METADATA_RANGE)) {
    return HostAddressClass.ALWAYS_BLOCKED
  }
  if (isIpv4InRange(addressInt, IPV4_LOOPBACK_RANGE)) {
    return HostAddressClass.LOOPBACK
  }
  if (IPV4_PRIVATE_LAN_RANGES.some((range) => isIpv4InRange(addressInt, range))) {
    return HostAddressClass.PRIVATE_LAN
  }
  return HostAddressClass.ALWAYS_BLOCKED
}

function parseHexGroups(segment: string): readonly number[] | null {
  if (segment.length === 0) return []
  const groups: number[] = []
  for (const token of segment.split(IPV6_SINGLE_COLON)) {
    if (!IPV6_HEX_GROUP_PATTERN.test(token)) return null
    groups.push(Number.parseInt(token, HEX_RADIX))
  }
  return groups
}

function parsePureIpv6Groups(rawIp: string): Ipv6Groups | null {
  if (rawIp.includes(IPV6_ZONE_DELIMITER) || rawIp.includes('.')) return null
  const parts = rawIp.split(IPV6_DOUBLE_COLON)
  if (parts.length > IPV6_MAX_SPLIT_PARTS) return null
  const left = parseHexGroups(parts[0] ?? '')
  if (left === null) return null
  if (parts.length === 1) {
    return left.length === IPV6_GROUP_COUNT ? (left as unknown as Ipv6Groups) : null
  }
  const right = parseHexGroups(parts[1] ?? '')
  if (right === null) return null
  const missingZeros = IPV6_GROUP_COUNT - left.length - right.length
  if (missingZeros < 1) return null
  return [...left, ...new Array<number>(missingZeros).fill(0), ...right] as unknown as Ipv6Groups
}

function classifyBlockedIpv6(rawIp: string): HostAddressClass {
  const groups = parsePureIpv6Groups(rawIp)
  if (groups === null) return HostAddressClass.ALWAYS_BLOCKED
  const [g0, g1, g2, g3, g4, g5, g6, g7] = groups

  const isLoopback =
    g0 === 0 && g1 === 0 && g2 === 0 && g3 === 0 && g4 === 0 && g5 === 0 && g6 === 0 && g7 === 1
  if (isLoopback) return HostAddressClass.LOOPBACK

  const isAwsImds =
    g0 === IPV6_AWS_IMDS_FIRST &&
    g1 === IPV6_AWS_IMDS_SECOND &&
    g2 === 0 &&
    g3 === 0 &&
    g4 === 0 &&
    g5 === 0 &&
    g6 === 0 &&
    g7 === IPV6_AWS_IMDS_EIGHTH
  if (isAwsImds) return HostAddressClass.ALWAYS_BLOCKED

  if (
    (g0 & IPV6_ULA_MASK) === IPV6_ULA_PREFIX ||
    (g0 & IPV6_SITE_LOCAL_MASK) === IPV6_SITE_LOCAL_PREFIX
  ) {
    return HostAddressClass.PRIVATE_LAN
  }
  return HostAddressClass.ALWAYS_BLOCKED
}

/**
 * Classify a hostname, IPv4 literal, or IPv6 literal into its SSRF security class,
 * backed by `@elysia-ai/kernel`'s L0 {@link isBlockedHostname} and {@link isPrivateOrReservedIp}.
 *
 * @param rawHost - Hostname or IP address string (with or without IPv6 brackets).
 * @returns Canonical {@link HostAddressClass}.
 */
export function classifyHostAddress(rawHost: string): HostAddressClass {
  const host = normalizeHostname(rawHost)
  if (host.length === 0 || ALWAYS_BLOCKED_HOSTNAMES.has(host)) {
    return HostAddressClass.ALWAYS_BLOCKED
  }
  if (LOOPBACK_EXACT_HOSTNAMES.has(host) || host.endsWith(LOOPBACK_HOSTNAME_SUFFIX)) {
    return HostAddressClass.LOOPBACK
  }
  if (PRIVATE_HOSTNAME_SUFFIXES.some((suffix) => host.endsWith(suffix))) {
    return HostAddressClass.PRIVATE_LAN
  }

  const ipv4Int = parseIpv4ToUint32(host)
  if (ipv4Int !== null) {
    return isPrivateOrReservedIp(host) ? classifyBlockedIpv4(ipv4Int) : HostAddressClass.PUBLIC
  }
  if (host.includes(IPV6_SINGLE_COLON)) {
    return isPrivateOrReservedIp(host) ? classifyBlockedIpv6(host) : HostAddressClass.PUBLIC
  }
  return isBlockedHostname(host) ? HostAddressClass.ALWAYS_BLOCKED : HostAddressClass.PUBLIC
}

function assertHostClassAllowed(
  hostClass: HostAddressClass,
  protocol: string,
  policy: TtsSsrfPolicy,
  targetLabel: string,
): void {
  if (hostClass === HostAddressClass.ALWAYS_BLOCKED) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message: `TTS endpoint target "${targetLabel}" resolves to a forbidden metadata, link-local, or reserved address`,
    })
  }
  if (hostClass === HostAddressClass.LOOPBACK && !policy.isLoopbackAllowed) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message: `Loopback TTS endpoint "${targetLabel}" is disabled by outbound security policy`,
    })
  }
  if (hostClass === HostAddressClass.PRIVATE_LAN && !policy.isPrivateNetworkAllowed) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message: `Private-network TTS endpoint "${targetLabel}" is blocked by outbound SSRF policy`,
    })
  }
  const isCleartextProtocol = protocol === HTTP_PROTOCOL || protocol === WS_PROTOCOL
  if (
    hostClass === HostAddressClass.PUBLIC &&
    isCleartextProtocol &&
    !policy.isInsecureHttpAllowed
  ) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message: `Public TTS endpoint "${targetLabel}" must use HTTPS/WSS`,
    })
  }
}

async function defaultDnsLookup(hostname: string): Promise<readonly ResolvedIpAddress[]> {
  const records = await dnsLookupPromises(hostname, { all: true, verbatim: true })
  return records.map((record) => ({
    address: record.address,
    family: record.family === IPV6_ADDRESS_FAMILY ? IPV6_ADDRESS_FAMILY : IPV4_ADDRESS_FAMILY,
  }))
}

function createStaticValidationLookup(isLoopback: boolean): TtsDnsLookupFn {
  const placeholderAddress = isLoopback
    ? STATIC_LOOPBACK_PLACEHOLDER_IP
    : STATIC_PUBLIC_PLACEHOLDER_IP
  return async () => [{ address: placeholderAddress, family: IPV4_ADDRESS_FAMILY }]
}

interface KernelSsrfErrorContext {
  readonly targetLabel: string
  readonly timeoutMs?: number
  readonly callerSignal?: AbortSignal
  readonly redactor?: SecretRedactor
}

function buildKernelSsrfBlockedError(
  error: ElysiaError,
  targetLabel: string,
  redact: (message: string) => string,
): ElysiaError {
  const blockedTarget =
    typeof error.details?.address === 'string'
      ? error.details.address
      : typeof error.details?.hostname === 'string'
        ? error.details.hostname
        : targetLabel
  const isForbiddenMetadata = classifyHostAddress(blockedTarget) === HostAddressClass.ALWAYS_BLOCKED
  return createTtsError({
    code: TtsErrorCode.SSRF_BLOCKED,
    message: isForbiddenMetadata
      ? `TTS endpoint target "${blockedTarget}" resolves to a forbidden metadata, link-local, or reserved address`
      : redact(error.message),
    details: error.details,
    cause: error,
  })
}

function mapKernelElysiaSsrfError(
  error: ElysiaError,
  context: KernelSsrfErrorContext,
  redact: (message: string) => string,
): ElysiaError {
  if (error.code === SsrfErrorCode.INVALID_URL) {
    return createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: redact(error.message),
      cause: error,
    })
  }
  if (error.code === SsrfErrorCode.REQUEST_TIMEOUT) {
    const message =
      context.timeoutMs !== undefined
        ? `TTS HTTP request timed out after ${String(context.timeoutMs)}ms`
        : redact(error.message)
    return createTtsError({ code: TtsErrorCode.DRIVER_TIMEOUT, message, cause: error })
  }
  if (error.code === SsrfErrorCode.RESPONSE_TOO_LARGE) {
    return createTtsError({
      code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
      message: redact(error.message),
      cause: error,
    })
  }
  if (error.code === SsrfErrorCode.DNS_FAILED || error.code === SsrfErrorCode.TRANSPORT_ERROR) {
    return createTtsError({
      code: TtsErrorCode.DRIVER_NETWORK_ERROR,
      message: redact(error.message),
      cause: error,
    })
  }
  if (KERNEL_SSRF_BLOCK_CODES.has(error.code)) {
    return buildKernelSsrfBlockedError(error, context.targetLabel, redact)
  }
  return error
}

function mapKernelSsrfErrorToTtsError(
  error: unknown,
  context: KernelSsrfErrorContext,
): ElysiaError {
  const redact = (message: string): string =>
    context.redactor !== undefined ? context.redactor.redactString(message) : message
  if (ElysiaError.is(error)) {
    return mapKernelElysiaSsrfError(error, context, redact)
  }
  if (context.callerSignal?.aborted) {
    return createTtsError({
      code: TtsErrorCode.SYNTHESIS_ABORTED,
      message: 'TTS HTTP request was aborted',
      cause: error,
    })
  }
  return createTtsError({
    code: TtsErrorCode.DRIVER_NETWORK_ERROR,
    message: redact(`TTS HTTP request failed: ${formatTtsErrorMessage(error)}`),
    cause: error,
  })
}

async function resolvePrivateAllowedDnsTarget(
  hostname: string,
  protocol: string,
  policy: TtsSsrfPolicy,
  options: ValidateEndpointOptions,
): Promise<readonly ResolvedIpAddress[]> {
  const dnsLookup = options.dnsLookup ?? defaultDnsLookup
  const resolved = await dnsLookup(hostname, options.signal)
  if (resolved.length === 0) {
    throw createTtsError({
      code: TtsErrorCode.DRIVER_NETWORK_ERROR,
      message: `DNS resolution returned no addresses for "${hostname}"`,
    })
  }
  for (const entry of resolved) {
    assertHostClassAllowed(classifyHostAddress(entry.address), protocol, policy, entry.address)
  }
  return resolved
}

function parseRawEndpointUrl(rawUrl: string): URL {
  const trimmed = rawUrl.trim()
  if (trimmed.length === 0 || trimmed.includes(NULL_BYTE_CHAR)) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: 'TTS endpoint URL must be a non-empty valid URL without null bytes',
    })
  }
  try {
    return new URL(trimmed)
  } catch (error: unknown) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: `Malformed TTS endpoint URL "${trimmed}"`,
      cause: error,
    })
  }
}

async function validateEndpointWithKernelGuard(
  parsedUrl: URL,
  hostname: string,
  allowedProtocols: ReadonlySet<string>,
  isEffectiveLoopbackAllowed: boolean,
  options: ValidateEndpointOptions | undefined,
): Promise<ValidatedTtsEndpointTarget> {
  const shouldPinAddress = options?.shouldResolveDns === true || isIP(hostname) !== 0
  const lookupFn =
    options?.shouldResolveDns === true
      ? options.dnsLookup
      : createStaticValidationLookup(isEffectiveLoopbackAllowed)
  try {
    const validated: ValidatedOutboundUrl = await validateOutboundUrl(parsedUrl.href, {
      allowedProtocols: [...allowedProtocols],
      allowLoopback: isEffectiveLoopbackAllowed,
      lookupFn,
      signal: options?.signal,
    })
    return shouldPinAddress
      ? {
          url: validated.url,
          pinnedAddress: validated.pinnedAddress,
          family: validated.family,
          resolvedAddresses: validated.resolvedAddresses,
        }
      : { url: validated.url }
  } catch (error: unknown) {
    throw mapKernelSsrfErrorToTtsError(error, {
      targetLabel: hostname,
      callerSignal: options?.signal,
    })
  }
}

/**
 * Validate a candidate TTS endpoint URL using `@elysia-ai/kernel`'s L0 {@link validateOutboundUrl},
 * returning the parsed {@link URL} alongside its DNS-pinned IP record when DNS resolution ran or
 * an IP literal was supplied.
 *
 * @param rawUrl - Candidate endpoint URL string.
 * @param policy - Active outbound SSRF policy.
 * @param options - Optional DNS resolution controls and cancellation signal.
 * @returns Validated {@link ValidatedTtsEndpointTarget}.
 * @throws {ElysiaError} With `TTS_SSRF_BLOCKED` (403) or `TTS_INVALID_CHANNEL` (400).
 */
export async function validateTtsEndpointTarget(
  rawUrl: string,
  policy: TtsSsrfPolicy,
  options?: ValidateEndpointOptions,
): Promise<ValidatedTtsEndpointTarget> {
  const parsedUrl = parseRawEndpointUrl(rawUrl)
  const allowedProtocols = policy.allowedProtocols ?? DEFAULT_HTTP_PROTOCOLS
  if (!allowedProtocols.has(parsedUrl.protocol)) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message: `Disallowed TTS endpoint protocol "${parsedUrl.protocol}"`,
      details: { protocol: parsedUrl.protocol },
    })
  }
  if (parsedUrl.username.length > 0 || parsedUrl.password.length > 0) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message: 'TTS endpoint URL must not include embedded credentials',
    })
  }

  const hostname = normalizeHostname(parsedUrl.hostname)
  const staticClass = classifyHostAddress(hostname)
  assertHostClassAllowed(staticClass, parsedUrl.protocol, policy, hostname)

  const isEffectiveLoopbackAllowed =
    policy.isLoopbackAllowed && staticClass === HostAddressClass.LOOPBACK
  if (!policy.isPrivateNetworkAllowed) {
    return validateEndpointWithKernelGuard(
      parsedUrl,
      hostname,
      allowedProtocols,
      isEffectiveLoopbackAllowed,
      options,
    )
  }

  if (options?.shouldResolveDns === true && isIP(hostname) === 0) {
    // Public/non-loopback hostnames must never resolve into loopback (prevents DNS rebinding to 127.0.0.1/::1).
    const dnsPolicy: TtsSsrfPolicy = isEffectiveLoopbackAllowed
      ? policy
      : { ...policy, isLoopbackAllowed: false }
    const resolved = await resolvePrivateAllowedDnsTarget(
      hostname,
      parsedUrl.protocol,
      dnsPolicy,
      options,
    )
    const primary = resolved[0] as ResolvedIpAddress
    return {
      url: parsedUrl,
      pinnedAddress: primary.address,
      family: primary.family,
      resolvedAddresses: resolved,
    }
  }
  return { url: parsedUrl }
}

/**
 * Validate a candidate TTS endpoint URL against scheme, credential, IP/hostname, and optional DNS SSRF guards.
 *
 * @param rawUrl - Candidate endpoint URL string.
 * @param policy - Active outbound SSRF policy.
 * @param options - Optional DNS resolution controls and cancellation signal.
 * @returns Parsed and validated {@link URL}.
 * @throws {ElysiaError} With `TTS_SSRF_BLOCKED` (403) or `TTS_INVALID_CHANNEL` (400).
 */
export async function validateTtsEndpointUrl(
  rawUrl: string,
  policy: TtsSsrfPolicy,
  options?: ValidateEndpointOptions,
): Promise<URL> {
  const target = await validateTtsEndpointTarget(rawUrl, policy, options)
  return target.url
}

/**
 * Create a combined `AbortSignal` that aborts when either `callerSignal` triggers or `timeoutMs` elapses.
 *
 * @param callerSignal - Optional external abort signal.
 * @param timeoutMs - Timeout duration in milliseconds.
 * @returns Combined signal, timeout flag getter, and cleanup callback clearing the timer.
 */
export function createLinkedTimeoutSignal(
  callerSignal: AbortSignal | undefined,
  timeoutMs: number,
): {
  readonly signal: AbortSignal
  readonly isTimedOut: () => boolean
  readonly dispose: () => void
} {
  const timeoutController = new AbortController()
  let hasTimedOut = false
  const timer = setTimeout(() => {
    hasTimedOut = true
    timeoutController.abort(new Error(`TTS request timed out after ${String(timeoutMs)}ms`))
  }, timeoutMs)
  timer.unref?.()

  const combinedSignal =
    callerSignal !== undefined
      ? AbortSignal.any([callerSignal, timeoutController.signal])
      : timeoutController.signal

  return {
    signal: combinedSignal,
    isTimedOut: () => hasTimedOut,
    dispose: () => clearTimeout(timer),
  }
}

function concatenateByteChunks(chunks: readonly Uint8Array[], totalBytes: number): Uint8Array {
  const merged = new Uint8Array(totalBytes)
  let offset = 0
  for (const chunk of chunks) {
    merged.set(chunk, offset)
    offset += chunk.byteLength
  }
  return merged
}

async function readStreamChunksBounded(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  maxBytes: number,
): Promise<Uint8Array> {
  const chunks: Uint8Array[] = []
  let totalBytes = 0
  while (true) {
    const { done, value } = await reader.read()
    if (done) return concatenateByteChunks(chunks, totalBytes)
    totalBytes += value.byteLength
    if (totalBytes > maxBytes) {
      await reader.cancel().catch(() => {})
      throw createTtsError({
        code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
        message: `TTS response exceeded maximum size limit (${String(maxBytes)} bytes)`,
      })
    }
    chunks.push(value)
  }
}

async function readBoundedResponseBytes(response: Response, maxBytes: number): Promise<Uint8Array> {
  if (response.body === null) {
    const buffer = new Uint8Array(await response.arrayBuffer())
    if (buffer.byteLength > maxBytes) {
      throw createTtsError({
        code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
        message: `TTS response exceeded maximum size limit (${String(maxBytes)} bytes)`,
      })
    }
    return buffer
  }
  const reader = response.body.getReader()
  try {
    return await readStreamChunksBounded(reader, maxBytes)
  } finally {
    reader.releaseLock()
  }
}

function stripSensitiveHeadersForCrossOriginRedirect(
  headers: Readonly<Record<string, string>>,
): Record<string, string> {
  const filtered: Record<string, string> = {}
  for (const [key, value] of Object.entries(headers)) {
    if (!isTtsSensitiveFieldName(key)) {
      filtered[key] = value
    }
  }
  return filtered
}

interface HopState {
  url: string
  method: string
  headers: Readonly<Record<string, string>>
  body: string | Uint8Array | undefined
}

async function executeSingleFetchHop(
  validatedUrl: URL,
  state: HopState,
  options: SafeFetchOptions,
  signal: AbortSignal,
  isTimedOut: () => boolean,
): Promise<Response> {
  const requestInit: RequestInit = {
    method: state.method,
    headers: state.headers,
    redirect: 'manual',
    signal,
  }
  if (state.body !== undefined && state.method !== 'GET') {
    requestInit.body =
      typeof state.body === 'string' ? state.body : new Uint8Array(state.body).buffer
  }

  const fetchTransport: TtsFetchFn = options.fetchFn ?? ((url, init) => globalThis.fetch(url, init))
  try {
    return await fetchTransport(validatedUrl.href, requestInit)
  } catch (error: unknown) {
    if (isTimedOut()) {
      throw createTtsError({
        code: TtsErrorCode.DRIVER_TIMEOUT,
        message: `TTS HTTP request timed out after ${String(options.timeoutMs)}ms`,
        cause: error,
      })
    }
    if (options.signal?.aborted) {
      throw createTtsError({
        code: TtsErrorCode.SYNTHESIS_ABORTED,
        message: 'TTS HTTP request was aborted',
        cause: error,
      })
    }
    throw createTtsError({
      code: TtsErrorCode.DRIVER_NETWORK_ERROR,
      message: options.redactor.redactString(
        `TTS HTTP request failed: ${formatTtsErrorMessage(error)}`,
      ),
      cause: error,
    })
  }
}

function stripBodyHeaders(headers: Readonly<Record<string, string>>): Record<string, string> {
  const filtered: Record<string, string> = {}
  for (const [key, value] of Object.entries(headers)) {
    const lower = key.toLowerCase()
    if (lower !== CONTENT_TYPE_HEADER_LOWER && lower !== CONTENT_LENGTH_HEADER_LOWER) {
      filtered[key] = value
    }
  }
  return filtered
}

function advanceRedirectHopState(
  validatedUrl: URL,
  response: Response,
  state: HopState,
  hop: number,
): HopState {
  const location = response.headers.get(LOCATION_HEADER)
  if (location === null || hop === MAX_TTS_REDIRECT_HOPS) {
    throw createTtsError({
      code: TtsErrorCode.SSRF_BLOCKED,
      message:
        location === null
          ? 'TTS redirect response omitted Location header'
          : `TTS request exceeded maximum redirect limit (${String(MAX_TTS_REDIRECT_HOPS)})`,
    })
  }
  const nextUrl = new URL(location, validatedUrl)
  const isCrossOrigin = nextUrl.origin !== validatedUrl.origin
  const shouldConvertToGet =
    response.status === HTTP_STATUS_SEE_OTHER
      ? state.method !== 'GET' && state.method !== 'HEAD'
      : POST_TO_GET_REDIRECT_STATUSES.has(response.status) && state.method === 'POST'

  const nextMethod = shouldConvertToGet ? 'GET' : state.method
  const nextBody = shouldConvertToGet ? undefined : state.body
  if (isCrossOrigin && nextBody !== undefined) {
    throw createTtsError({
      code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED,
      message:
        'Cross-origin redirect with request body is forbidden to prevent credential exfiltration',
      details: {
        fromOrigin: validatedUrl.origin,
        toOrigin: nextUrl.origin,
        status: response.status,
      },
    })
  }

  let nextHeaders = isCrossOrigin
    ? stripSensitiveHeadersForCrossOriginRedirect(state.headers)
    : state.headers
  if (shouldConvertToGet) {
    nextHeaders = stripBodyHeaders(nextHeaders)
  }
  return { url: nextUrl.href, method: nextMethod, headers: nextHeaders, body: nextBody }
}

function resolveHopSsrfPolicy(
  basePolicy: TtsSsrfPolicy,
  hop: number,
  isInitialLoopback: boolean,
): TtsSsrfPolicy {
  // Non-loopback origins must never redirect into loopback (127.0.0.1 / ::1 / localhost).
  return hop > 0 && !isInitialLoopback ? { ...basePolicy, isLoopbackAllowed: false } : basePolicy
}

async function executeRedirectLoop(
  options: SafeFetchOptions,
  signal: AbortSignal,
  isTimedOut: () => boolean,
): Promise<SafeFetchResult> {
  const maxBytes = options.maxBytes ?? MAX_TTS_RESPONSE_BYTES
  let isInitialLoopback = false
  let state: HopState = {
    url: options.url,
    method: options.method,
    headers: options.headers,
    body: options.body,
  }

  for (let hop = 0; hop <= MAX_TTS_REDIRECT_HOPS; hop += 1) {
    const hopPolicy = resolveHopSsrfPolicy(options.ssrfPolicy, hop, isInitialLoopback)
    const validatedUrl = await validateTtsEndpointUrl(state.url, hopPolicy, {
      shouldResolveDns: true,
      dnsLookup: options.dnsLookup,
      signal,
    })
    if (hop === 0) {
      isInitialLoopback = classifyHostAddress(validatedUrl.hostname) === HostAddressClass.LOOPBACK
    }
    const response = await executeSingleFetchHop(validatedUrl, state, options, signal, isTimedOut)
    if (REDIRECT_STATUS_CODES.has(response.status)) {
      await response.body?.cancel().catch(() => {})
      state = advanceRedirectHopState(validatedUrl, response, state, hop)
      continue
    }
    const bytes = await readBoundedResponseBytes(response, maxBytes)
    return {
      finalUrl: validatedUrl.href,
      status: response.status,
      contentType: response.headers.get(CONTENT_TYPE_HEADER_LOWER) ?? '',
      bytes,
    }
  }

  throw createTtsError({
    code: TtsErrorCode.SSRF_BLOCKED,
    message: `TTS request exceeded maximum redirect limit (${String(MAX_TTS_REDIRECT_HOPS)})`,
  })
}

async function executeKernelPinnedFetch(options: SafeFetchOptions): Promise<SafeFetchResult> {
  const parsedInitial = parseRawEndpointUrl(options.url)
  const initialHost = normalizeHostname(parsedInitial.hostname)
  const initialClass = classifyHostAddress(initialHost)
  assertHostClassAllowed(initialClass, parsedInitial.protocol, options.ssrfPolicy, initialHost)

  const isInitialLoopback =
    initialClass === HostAddressClass.LOOPBACK && options.ssrfPolicy.isLoopbackAllowed
  const configuredProtocols = options.ssrfPolicy.allowedProtocols ?? DEFAULT_HTTP_PROTOCOLS
  const effectiveProtocols =
    isInitialLoopback || options.ssrfPolicy.isInsecureHttpAllowed
      ? [...configuredProtocols]
      : [...configuredProtocols].filter((protocol) => protocol !== HTTP_PROTOCOL)

  try {
    const response = await fetchWithPinnedSsrfGuard(parsedInitial.href, {
      method: options.method,
      headers: options.headers,
      body: options.body,
      allowedProtocols: effectiveProtocols,
      allowLoopback: isInitialLoopback,
      lookupFn: options.dnsLookup,
      maxRedirects: MAX_TTS_REDIRECT_HOPS,
      maxResponseBytes: options.maxBytes ?? MAX_TTS_RESPONSE_BYTES,
      timeoutMs: options.timeoutMs,
      signal: options.signal,
    })
    return {
      finalUrl: response.finalUrl.href,
      status: response.status,
      contentType: response.headers[CONTENT_TYPE_HEADER_LOWER] ?? '',
      bytes: response.body,
    }
  } catch (error: unknown) {
    throw mapKernelSsrfErrorToTtsError(error, {
      targetLabel: initialHost,
      timeoutMs: options.timeoutMs,
      callerSignal: options.signal,
      redactor: options.redactor,
    })
  }
}

/**
 * Execute an SSRF-guarded HTTP request with DNS-pinning anti-TOCTOU protection (via `@elysia-ai/kernel`'s
 * L0 {@link fetchWithPinnedSsrfGuard} in production), per-hop redirect validation, cross-origin
 * credential & body protection, timeout/abort handling, and bounded response reading.
 *
 * @param options - Request parameters, SSRF policy, optional test transport hook, and secret redactor.
 * @returns Final URL, HTTP status, content type, and bounded response payload bytes.
 */
export async function safeFetchWithRedirects(options: SafeFetchOptions): Promise<SafeFetchResult> {
  assertOutboundHeadersSafe(options.headers)
  if (options.fetchFn === undefined && !options.ssrfPolicy.isPrivateNetworkAllowed) {
    return executeKernelPinnedFetch(options)
  }

  const linked = createLinkedTimeoutSignal(options.signal, options.timeoutMs)
  try {
    return await executeRedirectLoop(options, linked.signal, linked.isTimedOut)
  } finally {
    linked.dispose()
  }
}

/** Allowed protocol set for WebSocket-based `edge-tts` endpoints. */
export const WEBSOCKET_ALLOWED_PROTOCOLS: ReadonlySet<string> = new Set([WS_PROTOCOL, WSS_PROTOCOL])
