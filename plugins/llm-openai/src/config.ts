import {
  ConfigErrorCode,
  type ConfigService,
  ElysiaError,
  ErrorDomain,
  parseExactSecretReference,
} from '@elysia-ai/kernel'
import { z } from 'zod'

/** Default OpenAI API v1 base URL. */
export const DEFAULT_OPENAI_BASE_URL = 'https://api.openai.com/v1'

/** Default provider identifier registered on `ctx.llm`. */
export const DEFAULT_OPENAI_PROVIDER_ID = 'openai'

/** Default human-readable provider display name. */
export const DEFAULT_OPENAI_DISPLAY_NAME = 'OpenAI'

/** Default model identifiers advertised when `models` is omitted. */
export const DEFAULT_OPENAI_MODELS: readonly string[] = Object.freeze(['gpt-5', 'gpt-4.1'])

/** Default per-request HTTP timeout in milliseconds when configured explicitly. */
export const DEFAULT_OPENAI_REQUEST_TIMEOUT_MS = 120_000

const MIN_NON_EMPTY_LENGTH = 1
const MIN_REQUEST_TIMEOUT_MS = 50
const MAX_REQUEST_TIMEOUT_MS = 600_000
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_INTERNAL_ERROR = 500
const PROVIDER_ID_PATTERN = /^[a-z0-9][a-z0-9._-]{0,63}$/
const ALLOWED_URL_PROTOCOLS: ReadonlySet<string> = new Set(['http:', 'https:'])
const RESPONSES_ENDPOINT_SUFFIX = '/responses'
const CHAT_COMPLETIONS_ENDPOINT_SUFFIX = '/chat/completions'
const TRAILING_SLASHES_PATTERN = /\/+$/
const MODEL_ID_SEPARATOR = '/'
const REDACTED_USERINFO = '***'

/**
 * Supported OpenAI wire protocols exposed by `@elysia-ai/llm-openai`.
 */
export const OpenAIWireApi = {
  /** Modern OpenAI Responses API (`POST /responses`). */
  RESPONSES: 'responses',
  /** Classic OpenAI Chat Completions API (`POST /chat/completions`) and compatible gateways. */
  CHAT_COMPLETIONS: 'chat_completions',
} as const

/** Union of valid {@link OpenAIWireApi} string values. */
export type OpenAIWireApi = (typeof OpenAIWireApi)[keyof typeof OpenAIWireApi]

function isAllowedHttpUrl(rawUrl: string): boolean {
  try {
    const parsed = new URL(rawUrl)
    return ALLOWED_URL_PROTOCOLS.has(parsed.protocol)
  } catch {
    return false
  }
}

/**
 * Strip a redundant leading `<providerId>/` prefix from a configured model entry and validate
 * that the resulting model name is non-empty.
 *
 * @param providerId - Owning provider identifier.
 * @param rawModelName - Raw model name or canonical `<providerId>/<modelName>` entry.
 * @returns Trimmed non-empty model name relative to `providerId`, or empty string if invalid.
 */
export function normalizeOpenAIModelName(providerId: string, rawModelName: string): string {
  const trimmed = rawModelName.trim()
  const prefix = `${providerId}${MODEL_ID_SEPARATOR}`
  const stripped = trimmed.startsWith(prefix) ? trimmed.slice(prefix.length).trim() : trimmed
  return stripped
}

/**
 * Zod v4 schema for explicit per-model metadata overrides in `OpenAIProviderConfig.models`.
 */
export const OpenAIModelEntrySchema = z
  .object({
    id: z.string().trim().min(MIN_NON_EMPTY_LENGTH),
    displayName: z.string().trim().min(MIN_NON_EMPTY_LENGTH).optional(),
    contextWindow: z.number().int().min(MIN_NON_EMPTY_LENGTH).optional(),
    maxOutputTokens: z.number().int().min(MIN_NON_EMPTY_LENGTH).optional(),
    supportsVision: z.boolean().optional(),
    supportsTools: z.boolean().optional(),
    supportsThinking: z.boolean().optional(),
    supportsPromptCache: z.boolean().optional(),
  })
  .strict()

/** Explicit structured model declaration entry inside `OpenAIProviderConfig.models`. */
export type OpenAIModelEntry = z.infer<typeof OpenAIModelEntrySchema>

/**
 * Synchronous Zod v4 configuration schema for `@elysia-ai/llm-openai`.
 *
 * Supports official OpenAI endpoints, OpenAI-compatible inference gateways, and local Ollama
 * servers (where `apiKey` may be omitted).
 */
export const OpenAIProviderConfigSchema = z
  .object({
    providerId: z.string().regex(PROVIDER_ID_PATTERN).default(DEFAULT_OPENAI_PROVIDER_ID),
    displayName: z.string().trim().min(MIN_NON_EMPTY_LENGTH).default(DEFAULT_OPENAI_DISPLAY_NAME),
    baseUrl: z
      .string()
      .url()
      .refine(isAllowedHttpUrl, { message: 'baseUrl must use http:// or https:// protocol' })
      .default(DEFAULT_OPENAI_BASE_URL),
    apiKey: z.string().trim().min(MIN_NON_EMPTY_LENGTH).optional().meta({ secret: true }),
    wireApi: z
      .enum([OpenAIWireApi.RESPONSES, OpenAIWireApi.CHAT_COMPLETIONS])
      .default(OpenAIWireApi.RESPONSES),
    models: z
      .array(z.union([z.string().trim().min(MIN_NON_EMPTY_LENGTH), OpenAIModelEntrySchema]))
      .min(MIN_NON_EMPTY_LENGTH)
      .default(() => [...DEFAULT_OPENAI_MODELS]),
    organization: z.string().trim().min(MIN_NON_EMPTY_LENGTH).optional(),
    project: z.string().trim().min(MIN_NON_EMPTY_LENGTH).optional(),
    defaultHeaders: z.record(z.string(), z.string()).default(() => ({})),
    includeStreamUsageOption: z.boolean().default(true),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_REQUEST_TIMEOUT_MS)
      .max(MAX_REQUEST_TIMEOUT_MS)
      .default(DEFAULT_OPENAI_REQUEST_TIMEOUT_MS),
  })
  .strict()
  .superRefine((value, issueCtx) => {
    for (let idx = 0; idx < value.models.length; idx += 1) {
      const entry = value.models[idx]
      if (entry === undefined) continue
      const rawId = typeof entry === 'string' ? entry : entry.id
      const normalized = normalizeOpenAIModelName(value.providerId, rawId)
      if (normalized.length === 0) {
        issueCtx.addIssue({
          code: 'custom',
          path: typeof entry === 'string' ? ['models', idx] : ['models', idx, 'id'],
          message: `Model name must remain non-empty after removing "${value.providerId}/" prefix`,
        })
      }
    }
  })

/** Parsed configuration inferred from {@link OpenAIProviderConfigSchema}. */
export type OpenAIProviderConfig = z.infer<typeof OpenAIProviderConfigSchema>

/** Input configuration accepted by {@link OpenAIProviderConfigSchema} before defaults are applied. */
export type OpenAIProviderConfigInput = z.input<typeof OpenAIProviderConfigSchema>

/**
 * Minimal dynamic secret lookup callback backed by `ctx.config.getSecret()`.
 */
export type SecretLookupFn = (secretKey: string) => string | undefined

/**
 * Resolve the target OpenAI streaming endpoint URL from `baseUrl` and `wireApi`.
 *
 * @param baseUrl - Validated HTTP(S) API base URL (e.g. `https://api.openai.com/v1`).
 * @param wireApi - Selected wire protocol (`responses` or `chat_completions`).
 * @returns Fully qualified endpoint URL string.
 * @throws {ElysiaError} With `CONFIG_VALIDATION_FAILED` (400) if `baseUrl` uses a disallowed protocol.
 */
export function buildOpenAIEndpointUrl(baseUrl: string, wireApi: OpenAIWireApi): string {
  if (!isAllowedHttpUrl(baseUrl)) {
    throw new ElysiaError({
      code: ConfigErrorCode.VALIDATION_FAILED,
      domain: ErrorDomain.CONFIG,
      message: 'OpenAI baseUrl must be a valid http:// or https:// URL',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
    })
  }
  const normalizedBase = baseUrl.replace(TRAILING_SLASHES_PATTERN, '')
  const suffix =
    wireApi === OpenAIWireApi.RESPONSES
      ? RESPONSES_ENDPOINT_SUFFIX
      : CHAT_COMPLETIONS_ENDPOINT_SUFFIX
  return `${normalizedBase}${suffix}`
}

/**
 * Strip embedded credentials and query strings from a URL before emitting diagnostics.
 *
 * @param rawUrl - Target endpoint URL.
 * @returns Sanitized URL string free of embedded passwords or query tokens.
 */
export function sanitizeEndpointUrlForLog(rawUrl: string): string {
  try {
    const parsed = new URL(rawUrl)
    if (parsed.username.length > 0 || parsed.password.length > 0) {
      parsed.username = REDACTED_USERINFO
      parsed.password = REDACTED_USERINFO
    }
    parsed.search = ''
    parsed.hash = ''
    return parsed.toString()
  } catch {
    return REDACTED_USERINFO
  }
}

/**
 * Dynamically resolve the active API key for a single outbound request without caching secrets.
 *
 * Resolution priority:
 * 1. `${secret:key}` or `${env:VAR}` placeholder in `config.apiKey`;
 * 2. Direct literal value in `config.apiKey` (already resolved by `ctx.config`);
 * 3. `undefined` when omitted (for unauthenticated local gateways such as Ollama).
 *
 * @param config - Parsed {@link OpenAIProviderConfig}.
 * @param getSecret - Dynamic secret lookup backed by `ctx.config.getSecret`.
 * @returns Resolved non-empty API key string, or `undefined` when unauthenticated mode is configured.
 * @throws {ElysiaError} With `CONFIG_SECRET_NOT_FOUND` (500) if a referenced secret/env var is missing.
 */
export function resolveOpenAIApiKey(
  config: OpenAIProviderConfig,
  getSecret?: SecretLookupFn,
): string | undefined {
  const rawApiKey = config.apiKey
  if (rawApiKey === undefined) {
    return undefined
  }

  const ref = parseExactSecretReference(rawApiKey)
  if (!ref) {
    return rawApiKey.trim().length > 0 ? rawApiKey.trim() : undefined
  }
  const resolved = ref.source === 'secret' ? getSecret?.(ref.key) : process.env[ref.key]
  if (resolved !== undefined && resolved.trim().length > 0) {
    return resolved.trim()
  }
  throw createMissingSecretError(
    `Referenced ${ref.source} "${ref.key}" for OpenAI apiKey is not configured`,
  )
}

/**
 * Create a {@link SecretLookupFn} reading live secrets from a Cordis `ConfigService`.
 *
 * @param configService - Active `ctx.config` service instance.
 * @returns Dynamic lookup callback.
 */
export function createConfigSecretLookup(configService: ConfigService): SecretLookupFn {
  return (secretKey: string) => configService.getSecret(secretKey)
}

function createMissingSecretError(message: string): ElysiaError {
  return new ElysiaError({
    code: ConfigErrorCode.SECRET_NOT_FOUND,
    domain: ErrorDomain.CONFIG,
    message,
    httpStatus: HTTP_STATUS_INTERNAL_ERROR,
    retryable: false,
  })
}
