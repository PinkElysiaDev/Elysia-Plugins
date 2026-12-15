import { LlmErrorCode, type LlmModelCapabilities, type LlmModelInfo } from '@elysia-ai/agent'
import { ElysiaError, ErrorDomain } from '@elysia-ai/kernel'
import { z } from 'zod'

/** Default provider identifier registered on `ctx.llm`. */
export const DEFAULT_ANTHROPIC_PROVIDER_ID = 'anthropic'

/** Default human-readable provider display name. */
export const DEFAULT_ANTHROPIC_DISPLAY_NAME = 'Anthropic Messages'

/** Default Anthropic Messages API base URL. */
export const DEFAULT_ANTHROPIC_BASE_URL = 'https://api.anthropic.com'

/** Default `anthropic-version` HTTP protocol header value. */
export const DEFAULT_ANTHROPIC_API_VERSION = '2023-06-01'

/** Default relative endpoint path for Anthropic Messages requests. */
export const DEFAULT_ANTHROPIC_MESSAGES_PATH = '/v1/messages'

/** Default output token limit sent when requests omit `maxOutputTokens`. */
export const DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS = 8_192

/** Default per-request timeout in milliseconds for outbound Anthropic HTTP requests. */
export const DEFAULT_ANTHROPIC_TIMEOUT_MS = 120_000

/** Default model identifiers exposed when config omits `models`. */
export const DEFAULT_ANTHROPIC_MODELS: readonly string[] = Object.freeze([
  'claude-sonnet-4-5',
  'claude-opus-4-1',
])

const MIN_NON_EMPTY_LENGTH = 1
const MIN_POSITIVE_INTEGER = 1
const MAX_CONFIGURED_OUTPUT_TOKENS = 200_000
const MIN_TIMEOUT_MS = 50
const MAX_TIMEOUT_MS = 600_000
const MIN_THINKING_BUDGET_TOKENS = 1_024
const DEFAULT_THINKING_BUDGET_LOW = 2_048
const DEFAULT_THINKING_BUDGET_MEDIUM = 8_192
const DEFAULT_THINKING_BUDGET_HIGH = 16_384
const DEFAULT_CONTEXT_WINDOW = 200_000
const DEFAULT_MODEL_MAX_OUTPUT = 16_384
const HAIKU_MODEL_MAX_OUTPUT = 8_192
const SONNET_4_MAX_OUTPUT = 64_000
const OPUS_4_MAX_OUTPUT = 32_000
const V1_PATH_SEGMENT = '/v1'
const HTTP_PROTOCOL = 'http:'
const HTTPS_PROTOCOL = 'https:'
const HTTP_STATUS_BAD_REQUEST = 400
const PROVIDER_ID_PATTERN = /^[a-z0-9][a-z0-9._-]{0,63}$/

const KNOWN_MODEL_CAPABILITIES: Readonly<Record<string, LlmModelCapabilities>> = {
  'claude-sonnet-4-5': {
    contextWindow: DEFAULT_CONTEXT_WINDOW,
    maxOutputTokens: SONNET_4_MAX_OUTPUT,
    supportsVision: true,
    supportsTools: true,
    supportsThinking: true,
    supportsPromptCache: true,
  },
  'claude-opus-4-1': {
    contextWindow: DEFAULT_CONTEXT_WINDOW,
    maxOutputTokens: OPUS_4_MAX_OUTPUT,
    supportsVision: true,
    supportsTools: true,
    supportsThinking: true,
    supportsPromptCache: true,
  },
  'claude-3-7-sonnet': {
    contextWindow: DEFAULT_CONTEXT_WINDOW,
    maxOutputTokens: SONNET_4_MAX_OUTPUT,
    supportsVision: true,
    supportsTools: true,
    supportsThinking: true,
    supportsPromptCache: true,
  },
  'claude-3-5-haiku': {
    contextWindow: DEFAULT_CONTEXT_WINDOW,
    maxOutputTokens: HAIKU_MODEL_MAX_OUTPUT,
    supportsVision: false,
    supportsTools: true,
    supportsThinking: false,
    supportsPromptCache: true,
  },
}

const FALLBACK_MODEL_CAPABILITIES: LlmModelCapabilities = Object.freeze({
  contextWindow: DEFAULT_CONTEXT_WINDOW,
  maxOutputTokens: DEFAULT_MODEL_MAX_OUTPUT,
  supportsVision: true,
  supportsTools: true,
  supportsThinking: true,
  supportsPromptCache: true,
})

function isHttpOrHttpsUrl(rawUrl: string): boolean {
  try {
    const parsed = new URL(rawUrl)
    return parsed.protocol === HTTP_PROTOCOL || parsed.protocol === HTTPS_PROTOCOL
  } catch {
    return false
  }
}

/**
 * Zod v4 schema for per-effort extended thinking token budgets (`thinkingBudgetTokens`).
 */
export const AnthropicThinkingBudgetSchema = z
  .object({
    low: z.number().int().min(MIN_THINKING_BUDGET_TOKENS).default(DEFAULT_THINKING_BUDGET_LOW),
    medium: z
      .number()
      .int()
      .min(MIN_THINKING_BUDGET_TOKENS)
      .default(DEFAULT_THINKING_BUDGET_MEDIUM),
    high: z.number().int().min(MIN_THINKING_BUDGET_TOKENS).default(DEFAULT_THINKING_BUDGET_HIGH),
  })
  .strict()

function extractNormalizedModelName(
  providerId: string,
  entry: string | AnthropicModelEntry,
): string {
  const rawName = (typeof entry === 'string' ? entry : entry.id).trim()
  const prefix = `${providerId}/`
  const stripped = rawName.startsWith(prefix) ? rawName.slice(prefix.length) : rawName
  return stripped.trim()
}

/**
 * Zod v4 schema for explicit per-model metadata overrides in `AnthropicProviderConfig.models`.
 */
export const AnthropicModelEntrySchema = z
  .object({
    id: z.string().trim().min(MIN_NON_EMPTY_LENGTH),
    displayName: z.string().min(MIN_NON_EMPTY_LENGTH).optional(),
    contextWindow: z.number().int().min(MIN_POSITIVE_INTEGER).optional(),
    maxOutputTokens: z.number().int().min(MIN_POSITIVE_INTEGER).optional(),
    supportsVision: z.boolean().optional(),
    supportsTools: z.boolean().optional(),
    supportsThinking: z.boolean().optional(),
    supportsPromptCache: z.boolean().optional(),
  })
  .strict()

/**
 * Zod v4 configuration schema for `@elysia-ai/llm-anthropic`.
 *
 * Compatible with native Anthropic endpoints as well as Anthropic-compatible gateways
 * (e.g. DeepSeek or GLM endpoints) via `baseUrl`, `anthropicVersion`, and `defaultHeaders`.
 */
export const AnthropicProviderConfigSchema = z
  .object({
    providerId: z
      .string()
      .regex(PROVIDER_ID_PATTERN, {
        message: 'providerId must be non-empty and cannot contain "/" or whitespace',
      })
      .default(DEFAULT_ANTHROPIC_PROVIDER_ID),
    displayName: z.string().min(MIN_NON_EMPTY_LENGTH).default(DEFAULT_ANTHROPIC_DISPLAY_NAME),
    baseUrl: z
      .string()
      .url()
      .refine(isHttpOrHttpsUrl, { message: 'baseUrl must use http:// or https://' })
      .default(DEFAULT_ANTHROPIC_BASE_URL),
    apiKey: z.string().min(MIN_NON_EMPTY_LENGTH).optional().meta({ secret: true }),
    anthropicVersion: z.string().min(MIN_NON_EMPTY_LENGTH).default(DEFAULT_ANTHROPIC_API_VERSION),
    messagesPath: z.string().min(MIN_NON_EMPTY_LENGTH).default(DEFAULT_ANTHROPIC_MESSAGES_PATH),
    defaultHeaders: z.record(z.string(), z.string()).default({}),
    models: z
      .array(z.union([z.string().trim().min(MIN_NON_EMPTY_LENGTH), AnthropicModelEntrySchema]))
      .min(MIN_POSITIVE_INTEGER)
      .default(() => [...DEFAULT_ANTHROPIC_MODELS]),
    defaultMaxOutputTokens: z
      .number()
      .int()
      .min(MIN_POSITIVE_INTEGER)
      .max(MAX_CONFIGURED_OUTPUT_TOKENS)
      .default(DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .max(MAX_TIMEOUT_MS)
      .default(DEFAULT_ANTHROPIC_TIMEOUT_MS),
    enablePromptCache: z.boolean().default(true),
    thinkingBudgetTokens: AnthropicThinkingBudgetSchema.prefault({}),
  })
  .strict()
  .superRefine((cfg, refinementCtx) => {
    if (cfg.apiKey === undefined || cfg.apiKey.trim().length === 0) {
      refinementCtx.addIssue({
        code: 'custom',
        path: ['apiKey'],
        message: `Anthropic provider requires a non-empty apiKey (supports \${secret:...} or \${env:...})`,
      })
    }
    for (let index = 0; index < cfg.models.length; index += 1) {
      const entry = cfg.models[index]
      if (!entry) continue
      if (extractNormalizedModelName(cfg.providerId, entry).length > 0) continue
      refinementCtx.addIssue({
        code: 'custom',
        path: typeof entry === 'string' ? ['models', index] : ['models', index, 'id'],
        message: 'model identifier must include a non-empty model name after "<providerId>/"',
      })
    }
  })

/** Validated configuration type accepted by {@link AnthropicLlmProvider}. */
export type AnthropicProviderConfig = z.infer<typeof AnthropicProviderConfigSchema>

/** Input configuration type accepted before Zod default materialization. */
export type AnthropicProviderConfigInput = z.input<typeof AnthropicProviderConfigSchema>

/** Normalized thinking token budgets keyed by reasoning effort tier. */
export type AnthropicThinkingBudgetConfig = z.infer<typeof AnthropicThinkingBudgetSchema>

/** Explicit model declaration entry inside `AnthropicProviderConfig.models`. */
export type AnthropicModelEntry = z.infer<typeof AnthropicModelEntrySchema>

function inferModelCapabilities(modelName: string): LlmModelCapabilities {
  const exact = KNOWN_MODEL_CAPABILITIES[modelName]
  if (exact) return exact
  for (const [prefix, capabilities] of Object.entries(KNOWN_MODEL_CAPABILITIES)) {
    if (modelName.startsWith(prefix)) {
      return capabilities
    }
  }
  return FALLBACK_MODEL_CAPABILITIES
}

function normalizeModelEntry(
  providerId: string,
  entry: string | AnthropicModelEntry,
): LlmModelInfo {
  const modelName = extractNormalizedModelName(providerId, entry)
  if (!PROVIDER_ID_PATTERN.test(providerId) || modelName.length === 0) {
    throw new ElysiaError({
      code: LlmErrorCode.INVALID_MODEL_ID,
      domain: ErrorDomain.AGENT,
      message: `Invalid provider/model combination for provider "${providerId}"`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
      details: { providerId },
    })
  }
  const baseCaps = inferModelCapabilities(modelName)

  const capabilities: LlmModelCapabilities =
    typeof entry === 'string'
      ? baseCaps
      : Object.freeze({
          contextWindow: entry.contextWindow ?? baseCaps.contextWindow,
          maxOutputTokens: entry.maxOutputTokens ?? baseCaps.maxOutputTokens,
          supportsVision: entry.supportsVision ?? baseCaps.supportsVision,
          supportsTools: entry.supportsTools ?? baseCaps.supportsTools,
          supportsThinking: entry.supportsThinking ?? baseCaps.supportsThinking,
          supportsPromptCache: entry.supportsPromptCache ?? baseCaps.supportsPromptCache,
        })

  return Object.freeze({
    id: `${providerId}/${modelName}`,
    providerId,
    displayName: typeof entry === 'string' ? modelName : (entry.displayName ?? modelName),
    capabilities,
  })
}

/**
 * Resolve the configured Anthropic model catalog into canonical `<providerId>/<modelName>` entries.
 *
 * @param config - Validated {@link AnthropicProviderConfig}.
 * @returns Frozen deduplicated list of {@link LlmModelInfo} records.
 */
export function resolveAnthropicModelCatalog(
  config: AnthropicProviderConfig,
): readonly LlmModelInfo[] {
  const seen = new Set<string>()
  const models: LlmModelInfo[] = []
  for (const rawEntry of config.models) {
    const info = normalizeModelEntry(config.providerId, rawEntry)
    if (seen.has(info.id)) continue
    seen.add(info.id)
    models.push(info)
  }
  return Object.freeze(models)
}

/**
 * Resolve the concrete Anthropic Messages endpoint URL from `baseUrl` and `messagesPath`.
 *
 * Avoids duplicating `/v1` when `baseUrl` already terminates with `/v1` or the full path.
 *
 * @param baseUrl - Configured HTTP/HTTPS base URL (e.g. `https://api.anthropic.com`).
 * @param messagesPath - Relative endpoint path (defaults to `/v1/messages`).
 * @returns Normalized absolute endpoint URL string.
 */
export function resolveAnthropicMessagesUrl(
  baseUrl: string,
  messagesPath: string = DEFAULT_ANTHROPIC_MESSAGES_PATH,
): string {
  const trimmedBase = baseUrl.replace(/\/+$/, '')
  const normalizedPath = messagesPath.startsWith('/') ? messagesPath : `/${messagesPath}`
  if (trimmedBase.endsWith(normalizedPath)) {
    return trimmedBase
  }
  if (trimmedBase.endsWith(V1_PATH_SEGMENT) && normalizedPath.startsWith(`${V1_PATH_SEGMENT}/`)) {
    return `${trimmedBase}${normalizedPath.slice(V1_PATH_SEGMENT.length)}`
  }
  return `${trimmedBase}${normalizedPath}`
}
