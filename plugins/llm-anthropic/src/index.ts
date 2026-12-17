/**
 * Public entrypoint for `@elysia-ai/plugin-llm-anthropic`: official L6 Anthropic Messages
 * streaming LLM provider plugin compatible with native Claude and Anthropic-protocol gateways.
 */

import '@elysia-ai/agent'
import { definePlugin, type PluginDefinition } from '@elysia-ai/kernel'
import { type AnthropicProviderConfig, AnthropicProviderConfigSchema } from './config.ts'
import { AnthropicLlmProvider } from './provider.ts'

/** Canonical package identifier for `@elysia-ai/plugin-llm-anthropic`. */
export const LLM_ANTHROPIC_PACKAGE_NAME = '@elysia-ai/plugin-llm-anthropic' as const

const ANTHROPIC_PLUGIN_LOGGER_SCOPE = 'llm-anthropic'
const REQUIRED_SERVICES = ['llm', 'config'] as const

export {
  type AnthropicModelEntry,
  AnthropicModelEntrySchema,
  type AnthropicProviderConfig,
  type AnthropicProviderConfigInput,
  AnthropicProviderConfigSchema,
  type AnthropicThinkingBudgetConfig,
  AnthropicThinkingBudgetSchema,
  DEFAULT_ANTHROPIC_API_VERSION,
  DEFAULT_ANTHROPIC_BASE_URL,
  DEFAULT_ANTHROPIC_DISPLAY_NAME,
  DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS,
  DEFAULT_ANTHROPIC_MESSAGES_PATH,
  DEFAULT_ANTHROPIC_MODELS,
  DEFAULT_ANTHROPIC_PROVIDER_ID,
  DEFAULT_ANTHROPIC_TIMEOUT_MS,
  resolveAnthropicMessagesUrl,
  resolveAnthropicModelCatalog,
} from './config.ts'
export {
  type AnthropicCacheControl,
  type AnthropicContentBlock,
  type AnthropicMessagePayload,
  type AnthropicMessagesRequestBody,
  type AnthropicStreamMapperState,
  type AnthropicSystemTextBlock,
  type AnthropicToolPayload,
  type AnthropicUsagePayload,
  type BuildAnthropicRequestOptions,
  buildAnthropicMessagesRequest,
  createAnthropicStreamMapperState,
  isAnthropicContextOverflowMessage,
  mapAnthropicSseEventToChunks,
  mapAnthropicStopReason,
  mapAnthropicUsageToBuckets,
} from './mapper.ts'
export {
  AnthropicLlmProvider,
  type AnthropicProviderLogger,
  type AnthropicProviderOptions,
  type FetchLike,
} from './provider.ts'
export {
  DEFAULT_MAX_SSE_BUFFER_BYTES,
  type ParseSseStreamOptions,
  parseSseStream,
  type SseEventFrame,
} from './sse.ts'

/**
 * Official Elysia-AI L6 plugin registering {@link AnthropicLlmProvider} onto `ctx.llm`
 * with automatic lifecycle cleanup via `ctx.effect`.
 */
export const anthropicLlmPlugin: PluginDefinition<AnthropicProviderConfig> = definePlugin({
  name: LLM_ANTHROPIC_PACKAGE_NAME,
  inject: REQUIRED_SERVICES,
  Config: AnthropicProviderConfigSchema,
  reusable: true,
  apply(ctx, config) {
    const provider = new AnthropicLlmProvider({
      config,
      configService: ctx.config,
      logger: ctx.logger(ANTHROPIC_PLUGIN_LOGGER_SCOPE),
    })
    ctx.effect(() => ctx.llm.registerProvider(provider), `llm-anthropic:provider(${provider.id})`)
  },
})

export default anthropicLlmPlugin
