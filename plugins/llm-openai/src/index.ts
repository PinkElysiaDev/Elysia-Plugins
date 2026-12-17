/**
 * Public entrypoint for `@elysia-ai/plugin-llm-openai`: L6 OpenAI Responses & Chat Completions
 * streaming provider plugin supporting official OpenAI, Ollama, and compatible gateways.
 */

import '@elysia-ai/agent'
import { type Context, type Disposable, definePlugin } from '@elysia-ai/kernel'
import {
  createConfigSecretLookup,
  type OpenAIProviderConfigInput,
  OpenAIProviderConfigSchema,
} from './config.ts'
import { createOpenAIProvider, type OpenAIFetchFn } from './provider.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-llm-openai`. */
export const LLM_OPENAI_PACKAGE_NAME = '@elysia-ai/plugin-llm-openai' as const

export {
  buildOpenAIEndpointUrl,
  createConfigSecretLookup,
  DEFAULT_OPENAI_BASE_URL,
  DEFAULT_OPENAI_DISPLAY_NAME,
  DEFAULT_OPENAI_MODELS,
  DEFAULT_OPENAI_PROVIDER_ID,
  DEFAULT_OPENAI_REQUEST_TIMEOUT_MS,
  normalizeOpenAIModelName,
  type OpenAIModelEntry,
  OpenAIModelEntrySchema,
  type OpenAIProviderConfig,
  type OpenAIProviderConfigInput,
  OpenAIProviderConfigSchema,
  OpenAIWireApi,
  resolveOpenAIApiKey,
  type SecretLookupFn,
  sanitizeEndpointUrlForLog,
} from './config.ts'
export {
  buildOpenAIModelList,
  createChatCompletionsStreamMapper,
  createResponsesStreamMapper,
  isOpenAIReasoningModel,
  mapChatFinishReason,
  mapRequestToChatCompletionsPayload,
  mapRequestToResponsesPayload,
  mapResponsesIncompleteReason,
  normalizeOpenAIUsage,
  type OpenAIStreamMapper,
} from './mapper.ts'
export {
  createOpenAIProvider,
  MAX_ERROR_BODY_BYTES,
  type OpenAIFetchFn,
  OpenAIProvider,
  type OpenAIProviderOptions,
} from './provider.ts'
export {
  DEFAULT_MAX_SSE_EVENT_BYTES,
  type ParseSseStreamOptions,
  parseSseStream,
  type SseFrame,
} from './sse.ts'

/**
 * Optional runtime overrides accepted by {@link createLlmOpenAIPlugin} for deterministic testing.
 */
export interface CreateLlmOpenAIPluginOptions {
  /** Optional custom `fetch` implementation replacing `globalThis.fetch`. */
  readonly fetchFn?: OpenAIFetchFn
  /** Optional injectable wall-clock function returning UTC milliseconds. */
  readonly now?: () => number
}

/**
 * Construct an Elysia-AI L6 plugin registering an {@link OpenAIProvider} on `ctx.llm`
 * with dynamic `ctx.config.getSecret()` authentication and automatic `ctx.effect` teardown.
 *
 * @param pluginOptions - Optional `fetchFn` and clock overrides for tests.
 * @returns Functional Cordis {@link PluginDefinition} compatible with `ctx.plugin(...)`.
 */
export function createLlmOpenAIPlugin(pluginOptions?: CreateLlmOpenAIPluginOptions) {
  return definePlugin<OpenAIProviderConfigInput>({
    name: LLM_OPENAI_PACKAGE_NAME,
    inject: ['llm', 'config'] as const,
    Config: OpenAIProviderConfigSchema,
    reusable: true,
    apply(ctx: Context, config: OpenAIProviderConfigInput): Disposable {
      const provider = createOpenAIProvider({
        config,
        getSecret: createConfigSecretLookup(ctx.config),
        fetchFn: pluginOptions?.fetchFn,
        now: pluginOptions?.now,
      })
      return ctx.llm.registerProvider(provider)
    },
  })
}

/**
 * Default `@elysia-ai/plugin-llm-openai` L6 plugin definition loaded declaratively by `ctx.loader`.
 */
export const llmOpenAIPlugin = createLlmOpenAIPlugin()

export default llmOpenAIPlugin
