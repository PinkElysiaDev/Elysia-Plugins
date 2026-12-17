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
    low: z
      .number()
      .int()
      .min(MIN_THINKING_BUDGET_TOKENS)
      .default(DEFAULT_THINKING_BUDGET_LOW)
      .meta({
        title: '低思考预算 (low)',
        description: '轻量思考模式下的最大思考 Token 数',
        unit: 'tokens',
      }),
    medium: z
      .number()
      .int()
      .min(MIN_THINKING_BUDGET_TOKENS)
      .default(DEFAULT_THINKING_BUDGET_MEDIUM)
      .meta({
        title: '中思考预算 (medium)',
        description: '标准思考模式下的最大思考 Token 数',
        unit: 'tokens',
      }),
    high: z
      .number()
      .int()
      .min(MIN_THINKING_BUDGET_TOKENS)
      .default(DEFAULT_THINKING_BUDGET_HIGH)
      .meta({
        title: '高思考预算 (high)',
        description: '深度推理模式下的最大思考 Token 数',
        unit: 'tokens',
      }),
  })
  .strict()
  .meta({
    title: '扩展思考 Token 预算',
    description: '按推理强度档位分别设置 Anthropic extended thinking 预算',
  })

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
 * Zod v4 configuration schema for `@elysia-ai/plugin-llm-anthropic`.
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
      .default(DEFAULT_ANTHROPIC_PROVIDER_ID)
      .meta({
        title: '提供方 ID',
        description: '模型路由前缀（默认 anthropic），与模型名组成 providerId/model',
        placeholder: 'anthropic',
        group: 'connection',
      }),
    displayName: z.string().min(MIN_NON_EMPTY_LENGTH).default(DEFAULT_ANTHROPIC_DISPLAY_NAME).meta({
      title: '显示名称',
      description: '在 WebUI 模型选择器中展示的名称',
      placeholder: 'Anthropic Messages',
      group: 'connection',
    }),
    baseUrl: z
      .string()
      .url()
      .refine(isHttpOrHttpsUrl, { message: 'baseUrl must use http:// or https://' })
      .default(DEFAULT_ANTHROPIC_BASE_URL)
      .meta({
        title: 'API 基础地址 (Base URL)',
        description: '官方 Anthropic 或兼容 Messages 协议的中转/推理端点地址',
        placeholder: 'https://api.anthropic.com',
        group: 'connection',
      }),
    apiKey: z.string().min(MIN_NON_EMPTY_LENGTH).optional().meta({
      title: 'API 密钥',
      description: '支持通过密钥库安全托管后自动引用',
      secret: true,
      secretKeyHint: 'llm_anthropic_api_key',
      group: 'connection',
    }),
    anthropicVersion: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .default(DEFAULT_ANTHROPIC_API_VERSION)
      .meta({
        title: 'Anthropic 协议版本头',
        description: '请求头 anthropic-version 的版本号',
        group: 'advanced',
        advanced: true,
      }),
    messagesPath: z
      .string()
      .min(MIN_NON_EMPTY_LENGTH)
      .default(DEFAULT_ANTHROPIC_MESSAGES_PATH)
      .meta({
        title: 'Messages 路径',
        description: '相对 API 端点路径（默认 /v1/messages）',
        group: 'advanced',
        advanced: true,
      }),
    defaultHeaders: z.record(z.string(), z.string()).default({}).meta({
      title: '自定义默认请求头',
      description: '每次请求附加的额外 HTTP Header',
      group: 'advanced',
      advanced: true,
    }),
    models: z
      .array(z.union([z.string().trim().min(MIN_NON_EMPTY_LENGTH), AnthropicModelEntrySchema]))
      .min(MIN_POSITIVE_INTEGER)
      .default(() => [...DEFAULT_ANTHROPIC_MODELS])
      .meta({
        title: '启用模型列表',
        description: '向 Agent 暴露的 Claude / 兼容模型名称列表',
        group: 'models',
      }),
    defaultMaxOutputTokens: z
      .number()
      .int()
      .min(MIN_POSITIVE_INTEGER)
      .max(MAX_CONFIGURED_OUTPUT_TOKENS)
      .default(DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS)
      .meta({
        title: '默认最大输出 Token',
        description: '单次回复未指定上限时使用的默认 max_tokens',
        unit: 'tokens',
        group: 'models',
      }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .max(MAX_TIMEOUT_MS)
      .default(DEFAULT_ANTHROPIC_TIMEOUT_MS)
      .meta({
        title: '单次请求超时',
        description: '等待远端 Anthropic 端点响应的最大时长',
        unit: 'ms',
        group: 'advanced',
        advanced: true,
      }),
    enablePromptCache: z.boolean().default(true).meta({
      title: '启用 Prompt 缓存',
      description: '自动标记系统提示词与长对话前缀以节省 Token 成本',
      group: 'models',
    }),
    thinkingBudgetTokens: AnthropicThinkingBudgetSchema.prefault({}).meta({
      group: 'advanced',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: 'Anthropic Messages 模型提供方配置',
    description: '支持 Anthropic 官方 API 及兼容 Messages 协议的第三方推理网关',
    uiGroups: [
      { id: 'connection', title: '连接与鉴权', description: '端点地址、提供方 ID 与 API 密钥' },
      { id: 'models', title: '模型与缓存', description: '可用模型目录、输出上限与 Prompt 缓存' },
      {
        id: 'advanced',
        title: '协议与思考预算',
        description: '协议头、扩展思考预算与超时参数',
        collapsed: true,
      },
    ],
    uiPresets: [
      {
        id: 'anthropic-official',
        label: 'Anthropic 官方',
        description: 'Claude Sonnet 4.5 / Opus 4.1',
        values: {
          providerId: 'anthropic',
          displayName: 'Anthropic Messages',
          baseUrl: 'https://api.anthropic.com',
          models: ['claude-sonnet-4-5', 'claude-opus-4-1'],
        },
      },
      {
        id: 'deepseek-anthropic',
        label: 'DeepSeek (Anthropic 兼容)',
        description: '使用 DeepSeek 的 Anthropic Messages 兼容端点',
        values: {
          providerId: 'deepseek-anthropic',
          displayName: 'DeepSeek (Anthropic)',
          baseUrl: 'https://api.deepseek.com/anthropic',
          models: ['deepseek-chat', 'deepseek-reasoner'],
        },
      },
    ],
    uiActions: [
      {
        id: 'discover-anthropic-models',
        label: '探测远端可用模型',
        rpc: 'llm/discoverModels',
        inputFromFields: ['baseUrl', 'apiKey'],
        staticInput: { protocol: 'anthropic' },
      },
    ],
  })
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
