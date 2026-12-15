import {
  type ContentBlock,
  ContentBlockSchema,
  ContentBlockType,
  FinishReason,
  LlmErrorCode,
  LlmMessageRole,
  type LlmStreamChunk,
  type LlmStreamRequest,
} from '@elysia-ai/agent'
import { ElysiaError } from '@elysia-ai/kernel'
import { describe, expect, it } from 'vitest'
import {
  AnthropicProviderConfigSchema,
  DEFAULT_ANTHROPIC_API_VERSION,
  DEFAULT_ANTHROPIC_BASE_URL,
  resolveAnthropicMessagesUrl,
  resolveAnthropicModelCatalog,
} from '../src/config.ts'
import {
  buildAnthropicMessagesRequest,
  createAnthropicStreamMapperState,
  isAnthropicContextOverflowMessage,
  mapAnthropicSseEventToChunks,
  mapAnthropicStopReason,
  mapAnthropicUsageToBuckets,
} from '../src/mapper.ts'

const CUSTOM_MAX_TOKENS = 4_096
const SMALL_MAX_TOKENS = 1_500
const THINKING_BUDGET_LOW = 2_048
const THINKING_BUDGET_MEDIUM = 8_192
const THINKING_BUDGET_HIGH = 16_384
const DEFAULT_TEMPERATURE = 0.4
const INPUT_TOKENS = 1_200
const CACHE_READ_TOKENS = 6_400
const CACHE_CREATION_TOKENS = 800
const INITIAL_OUTPUT_TOKENS = 4
const FINAL_OUTPUT_TOKENS = 275
const CUSTOM_CONTEXT_WINDOW = 128_000
const CUSTOM_MODEL_MAX_OUTPUT = 8_192
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_OVERLOADED = 529
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_BAD_REQUEST = 400

function createBaseRequest(overrides?: Partial<LlmStreamRequest>): LlmStreamRequest {
  return {
    modelId: 'anthropic/claude-sonnet-4-5',
    system: ['You are Elysia.', 'Follow tool safety boundaries.'],
    messages: [
      {
        role: LlmMessageRole.USER,
        content: [{ type: ContentBlockType.TEXT, text: 'Inspect status' }],
      },
    ],
    signal: new AbortController().signal,
    ...overrides,
  }
}

describe('Anthropic config schema and endpoint resolution', () => {
  it('materializes Zod v4 defaults via prefault, requires apiKey, and rejects non-HTTP URLs', () => {
    expect(() => AnthropicProviderConfigSchema.parse({})).toThrow()
    const parsed = AnthropicProviderConfigSchema.parse({ apiKey: 'sk-ant-test' })
    expect(parsed.baseUrl).toBe(DEFAULT_ANTHROPIC_BASE_URL)
    expect(parsed.anthropicVersion).toBe(DEFAULT_ANTHROPIC_API_VERSION)
    expect(parsed.thinkingBudgetTokens).toEqual({
      low: THINKING_BUDGET_LOW,
      medium: THINKING_BUDGET_MEDIUM,
      high: THINKING_BUDGET_HIGH,
    })

    expect(() =>
      AnthropicProviderConfigSchema.parse({
        apiKey: 'sk-ant-test',
        baseUrl: 'javascript:alert(1)',
      }),
    ).toThrow()
    expect(() =>
      AnthropicProviderConfigSchema.parse({ apiKey: 'sk-ant-test', baseUrl: 'file:///etc/passwd' }),
    ).toThrow()
    expect(() =>
      AnthropicProviderConfigSchema.parse({
        apiKey: 'sk-ant-test',
        providerId: 'bad/id',
        models: ['m1'],
      }),
    ).toThrow()
    expect(() =>
      AnthropicProviderConfigSchema.parse({
        apiKey: 'sk-ant-test',
        providerId: 'bad id',
        models: ['m1'],
      }),
    ).toThrow()
    expect(() =>
      AnthropicProviderConfigSchema.parse({
        apiKey: 'sk-ant-test',
        providerId: 'anthropic',
        models: ['anthropic/'],
      }),
    ).toThrow()
    expect(() =>
      AnthropicProviderConfigSchema.parse({
        apiKey: 'sk-ant-test',
        providerId: 'anthropic',
        models: [{ id: 'anthropic/   ' }],
      }),
    ).toThrow()
  })

  it('normalizes Anthropic and compatible gateway URLs without duplicating /v1', () => {
    expect(resolveAnthropicMessagesUrl('https://api.anthropic.com')).toBe(
      'https://api.anthropic.com/v1/messages',
    )
    expect(resolveAnthropicMessagesUrl('https://api.anthropic.com/v1/')).toBe(
      'https://api.anthropic.com/v1/messages',
    )
    expect(resolveAnthropicMessagesUrl('https://api.deepseek.com/anthropic')).toBe(
      'https://api.deepseek.com/anthropic/v1/messages',
    )
    expect(resolveAnthropicMessagesUrl('https://proxy.example.test/v1/messages')).toBe(
      'https://proxy.example.test/v1/messages',
    )
  })

  it('resolves canonical model catalog with capability overrides', () => {
    const config = AnthropicProviderConfigSchema.parse({
      apiKey: 'sk-ant-deepseek',
      providerId: 'deepseek-anthropic',
      models: [
        'deepseek-chat',
        {
          id: 'deepseek-anthropic/deepseek-reasoner',
          displayName: 'DeepSeek Reasoner',
          contextWindow: CUSTOM_CONTEXT_WINDOW,
          maxOutputTokens: CUSTOM_MODEL_MAX_OUTPUT,
          supportsVision: false,
          supportsThinking: true,
        },
      ],
    })

    const catalog = resolveAnthropicModelCatalog(config)
    expect(catalog).toHaveLength(2)
    expect(catalog[0]?.id).toBe('deepseek-anthropic/deepseek-chat')
    expect(catalog[1]).toMatchObject({
      id: 'deepseek-anthropic/deepseek-reasoner',
      providerId: 'deepseek-anthropic',
      displayName: 'DeepSeek Reasoner',
      capabilities: {
        contextWindow: CUSTOM_CONTEXT_WINDOW,
        maxOutputTokens: CUSTOM_MODEL_MAX_OUTPUT,
        supportsVision: false,
        supportsThinking: true,
      },
    })
  })
})

describe('buildAnthropicMessagesRequest wire mapping', () => {
  it('maps system cache_control, multimodal blocks, tools, signed/unsigned thinking, and role coalescing', () => {
    const request = createBaseRequest({
      temperature: DEFAULT_TEMPERATURE,
      maxOutputTokens: CUSTOM_MAX_TOKENS,
      messages: [
        {
          role: LlmMessageRole.SYSTEM,
          content: [{ type: ContentBlockType.TEXT, text: '[Compacted Summary] Prior context' }],
        },
        {
          role: LlmMessageRole.USER,
          content: [
            { type: ContentBlockType.TEXT, text: 'Check image and file' },
            { type: ContentBlockType.IMAGE, mimeType: 'image/png', dataBase64: 'aGVsbG8=' },
            { type: ContentBlockType.IMAGE, mimeType: 'image/jpeg', url: 'https://img.test/a.jpg' },
            {
              type: ContentBlockType.FILE,
              mimeType: 'text/plain',
              name: 'log.txt',
              ref: 'spill:123',
            },
          ],
        },
        {
          role: LlmMessageRole.ASSISTANT,
          content: [
            { type: ContentBlockType.THINKING, thinking: 'unsigned draft omitted' },
            {
              type: ContentBlockType.THINKING,
              thinking: 'signed reasoning',
              signature: 'sig_abc123',
            },
            {
              type: ContentBlockType.THINKING,
              thinking: '',
              redactedData: 'EqoBCgIYAhIM_opaque_redacted',
            },
            {
              type: ContentBlockType.TOOL_USE,
              id: 'toolu_1',
              name: 'core.get_time',
              input: { tz: 'UTC' },
            },
          ],
        },
        {
          role: LlmMessageRole.USER,
          content: [
            {
              type: ContentBlockType.TOOL_RESULT,
              toolUseId: 'toolu_1',
              isError: true,
              content: [{ type: ContentBlockType.TEXT, text: 'timeout' }],
            },
          ],
        },
        {
          role: LlmMessageRole.SYSTEM,
          content: [{ type: ContentBlockType.TEXT, text: 'Mid-turn system reminder' }],
        },
      ],
      tools: [
        {
          name: 'core.get_time',
          description: 'Read current clock',
          inputSchema: { type: 'object', properties: { tz: { type: 'string' } } },
        },
      ],
    })

    const body = buildAnthropicMessagesRequest(request, { isPromptCacheEnabled: true })
    expect(body.model).toBe('claude-sonnet-4-5')
    expect(body.stream).toBe(true)
    expect(body.max_tokens).toBe(CUSTOM_MAX_TOKENS)
    expect(body.temperature).toBe(DEFAULT_TEMPERATURE)

    // Leading system message is hoisted into system[], with cache_control on the final system block.
    expect(body.system).toEqual([
      { type: 'text', text: 'You are Elysia.' },
      { type: 'text', text: 'Follow tool safety boundaries.' },
      {
        type: 'text',
        text: '[Compacted Summary] Prior context',
        cache_control: { type: 'ephemeral' },
      },
    ])

    // Mid-conversation system message coalesced into the preceding user message cleanly.
    expect(body.messages).toHaveLength(3)
    expect(body.messages[0]?.role).toBe('user')
    expect(body.messages[0]?.content).toEqual([
      { type: 'text', text: 'Check image and file' },
      { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'aGVsbG8=' } },
      { type: 'image', source: { type: 'url', url: 'https://img.test/a.jpg' } },
      { type: 'text', text: '[File attachment: name=log.txt, mimeType=text/plain, ref=spill:123]' },
    ])
    expect(body.messages[1]?.content).toEqual([
      { type: 'thinking', thinking: 'signed reasoning', signature: 'sig_abc123' },
      { type: 'redacted_thinking', data: 'EqoBCgIYAhIM_opaque_redacted' },
      { type: 'tool_use', id: 'toolu_1', name: 'core.get_time', input: { tz: 'UTC' } },
    ])
    expect(body.messages[2]).toEqual({
      role: 'user',
      content: [
        {
          type: 'tool_result',
          tool_use_id: 'toolu_1',
          content: [{ type: 'text', text: 'timeout' }],
          is_error: true,
        },
        { type: 'text', text: 'Mid-turn system reminder' },
      ],
    })
    expect(body.tools).toEqual([
      {
        name: 'core.get_time',
        description: 'Read current clock',
        input_schema: { type: 'object', properties: { tz: { type: 'string' } } },
      },
    ])
  })

  it('enforces max_tokens > thinking.budget_tokens and omits temperature when thinking is enabled', () => {
    const thinkingBudgets = {
      low: THINKING_BUDGET_LOW,
      medium: THINKING_BUDGET_MEDIUM,
      high: THINKING_BUDGET_HIGH,
    }
    const autoExpanded = buildAnthropicMessagesRequest(
      createBaseRequest({
        reasoningEffort: 'high',
        temperature: DEFAULT_TEMPERATURE,
      }),
      { defaultMaxOutputTokens: CUSTOM_MAX_TOKENS, thinkingBudgetTokens: thinkingBudgets },
    )
    expect(autoExpanded.thinking).toEqual({ type: 'enabled', budget_tokens: THINKING_BUDGET_HIGH })
    expect(autoExpanded.max_tokens).toBeGreaterThan(THINKING_BUDGET_HIGH)
    expect(autoExpanded.temperature).toBeUndefined()

    const explicitlyBounded = buildAnthropicMessagesRequest(
      createBaseRequest({
        reasoningEffort: 'low',
        maxOutputTokens: SMALL_MAX_TOKENS,
      }),
      { thinkingBudgetTokens: thinkingBudgets },
    )
    expect(explicitlyBounded.max_tokens).toBe(SMALL_MAX_TOKENS)
    expect(explicitlyBounded.thinking).toEqual({
      type: 'enabled',
      budget_tokens: SMALL_MAX_TOKENS - 1,
    })

    // Image block missing both dataBase64 and url throws structured 400 error.
    expect(() =>
      buildAnthropicMessagesRequest(
        createBaseRequest({
          messages: [
            {
              role: LlmMessageRole.USER,
              content: [{ type: ContentBlockType.IMAGE, mimeType: 'image/png' }],
            },
          ],
        }),
      ),
    ).toThrow(ElysiaError)
  })
})

describe('mapAnthropicSseEventToChunks streaming translation and 4-bucket usage', () => {
  it('maps thinking, text, incremental tool JSON, and 4-bucket mutually exclusive usage without double counting', () => {
    const state = createAnthropicStreamMapperState('anthropic/claude-sonnet-4-5')
    const events: ReadonlyArray<{ readonly event: string; readonly payload: unknown }> = [
      {
        event: 'message_start',
        payload: {
          type: 'message_start',
          message: {
            id: 'msg_01',
            model: 'claude-sonnet-4-5-20250929',
            usage: {
              input_tokens: INPUT_TOKENS,
              cache_read_input_tokens: CACHE_READ_TOKENS,
              cache_creation_input_tokens: CACHE_CREATION_TOKENS,
              output_tokens: INITIAL_OUTPUT_TOKENS,
            },
          },
        },
      },
      { event: 'ping', payload: { type: 'ping' } },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 0,
          content_block: { type: 'thinking', thinking: '' },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'thinking_delta', thinking: 'Checking clock' },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'signature_delta', signature: 'sig_verified_01' },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 0 } },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 1,
          content_block: { type: 'text', text: 'Let me ' },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 1,
          delta: { type: 'text_delta', text: 'check.' },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 1 } },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 2,
          content_block: { type: 'tool_use', id: 'toolu_9', name: 'core.get_time', input: {} },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 2,
          delta: { type: 'input_json_delta', partial_json: '{"tz":' },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 2,
          delta: { type: 'input_json_delta', partial_json: '"Asia/Shanghai"}' },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 2 } },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 3,
          content_block: {
            type: 'tool_use',
            id: 'toolu_10',
            name: 'core.status',
            input: { full: true },
          },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 3 } },
      {
        event: 'message_delta',
        payload: {
          type: 'message_delta',
          delta: { stop_reason: 'tool_use' },
          usage: { output_tokens: FINAL_OUTPUT_TOKENS },
        },
      },
      { event: 'message_stop', payload: { type: 'message_stop' } },
    ]

    const chunks: LlmStreamChunk[] = []
    for (const item of events) {
      chunks.push(...mapAnthropicSseEventToChunks(item.event, JSON.stringify(item.payload), state))
    }

    expect(chunks).toEqual([
      { type: 'message_start', model: 'claude-sonnet-4-5-20250929', requestId: 'msg_01' },
      { type: 'block_start', index: 0, blockType: 'thinking' },
      { type: 'thinking_delta', index: 0, thinking: 'Checking clock' },
      { type: 'thinking_signature_delta', index: 0, signature: 'sig_verified_01' },
      { type: 'block_stop', index: 0 },
      { type: 'block_start', index: 1, blockType: 'text' },
      { type: 'text_delta', index: 1, text: 'Let me ' },
      { type: 'text_delta', index: 1, text: 'check.' },
      { type: 'block_stop', index: 1 },
      {
        type: 'block_start',
        index: 2,
        blockType: 'tool_use',
        toolUseId: 'toolu_9',
        toolName: 'core.get_time',
      },
      { type: 'tool_input_delta', index: 2, partialJson: '{"tz":' },
      { type: 'tool_input_delta', index: 2, partialJson: '"Asia/Shanghai"}' },
      { type: 'block_stop', index: 2 },
      {
        type: 'block_start',
        index: 3,
        blockType: 'tool_use',
        toolUseId: 'toolu_10',
        toolName: 'core.status',
      },
      { type: 'tool_input_delta', index: 3, partialJson: '{"full":true}' },
      { type: 'block_stop', index: 3 },
      {
        type: 'usage',
        usage: {
          uncachedInput: INPUT_TOKENS,
          cacheRead: CACHE_READ_TOKENS,
          cacheWrite: CACHE_CREATION_TOKENS,
          output: FINAL_OUTPUT_TOKENS,
          reasoning: 0,
        },
      },
      { type: 'message_stop', finishReason: FinishReason.TOOL_USE },
    ])

    expect(
      mapAnthropicUsageToBuckets({
        input_tokens: INPUT_TOKENS,
        cache_read_input_tokens: CACHE_READ_TOKENS,
        cache_creation_input_tokens: CACHE_CREATION_TOKENS,
        output_tokens: FINAL_OUTPUT_TOKENS,
      }),
    ).toEqual({
      uncachedInput: INPUT_TOKENS,
      cacheRead: CACHE_READ_TOKENS,
      cacheWrite: CACHE_CREATION_TOKENS,
      output: FINAL_OUTPUT_TOKENS,
      reasoning: 0,
    })
  })

  it('maps stop reasons and SSE error envelopes accurately', () => {
    expect(mapAnthropicStopReason('end_turn')).toBe(FinishReason.STOP)
    expect(mapAnthropicStopReason('tool_use')).toBe(FinishReason.TOOL_USE)
    expect(mapAnthropicStopReason('max_tokens')).toBe(FinishReason.LENGTH)
    expect(mapAnthropicStopReason('refusal')).toBe(FinishReason.CONTENT_FILTER)
    expect(
      isAnthropicContextOverflowMessage('prompt is too long: 210000 tokens > 200000 maximum'),
    ).toBe(true)

    const state = createAnthropicStreamMapperState('anthropic/claude-sonnet-4-5')
    expect(() =>
      mapAnthropicSseEventToChunks(
        'error',
        JSON.stringify({
          type: 'error',
          error: { type: 'rate_limit_error', message: 'Too many requests' },
        }),
        state,
      ),
    ).toThrow(
      expect.objectContaining({
        code: LlmErrorCode.RATE_LIMITED,
        httpStatus: HTTP_STATUS_RATE_LIMITED,
        retryable: true,
      }),
    )

    expect(() =>
      mapAnthropicSseEventToChunks(
        'error',
        JSON.stringify({
          type: 'error',
          error: { type: 'overloaded_error', message: 'Overloaded' },
        }),
        state,
      ),
    ).toThrow(
      expect.objectContaining({
        code: LlmErrorCode.UPSTREAM_ERROR,
        httpStatus: HTTP_STATUS_OVERLOADED,
        retryable: true,
      }),
    )

    expect(() =>
      mapAnthropicSseEventToChunks(
        'error',
        JSON.stringify({
          type: 'error',
          error: { type: 'invalid_request_error', message: 'prompt is too long: 250000 > 200000' },
        }),
        state,
      ),
    ).toThrow(
      expect.objectContaining({
        code: LlmErrorCode.CONTEXT_OVERFLOW,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
        retryable: false,
      }),
    )

    expect(() =>
      mapAnthropicSseEventToChunks(
        'error',
        JSON.stringify({
          type: 'error',
          error: { type: 'authentication_error', message: 'Invalid x-api-key' },
        }),
        state,
      ),
    ).toThrow(
      expect.objectContaining({
        code: LlmErrorCode.UPSTREAM_ERROR,
        httpStatus: HTTP_STATUS_UNAUTHORIZED,
        retryable: false,
      }),
    )
  })

  it('preserves monotonic usage counts when compatible gateways emit zero or non-finite message_delta fields', () => {
    const state = createAnthropicStreamMapperState('deepseek-anthropic/deepseek-chat')
    mapAnthropicSseEventToChunks(
      'message_start',
      JSON.stringify({
        type: 'message_start',
        message: {
          id: 'msg_gw_1',
          model: 'deepseek-chat',
          usage: {
            input_tokens: INPUT_TOKENS,
            cache_read_input_tokens: CACHE_READ_TOKENS,
            cache_creation_input_tokens: CACHE_CREATION_TOKENS,
            output_tokens: INITIAL_OUTPUT_TOKENS,
          },
        },
      }),
      state,
    )
    mapAnthropicSseEventToChunks(
      'message_delta',
      JSON.stringify({
        type: 'message_delta',
        delta: { stop_reason: 'end_turn' },
        usage: {
          input_tokens: 0,
          cache_read_input_tokens: 0,
          cache_creation_input_tokens: -5,
          output_tokens: FINAL_OUTPUT_TOKENS,
        },
      }),
      state,
    )
    const stopChunks = mapAnthropicSseEventToChunks(
      'message_stop',
      JSON.stringify({ type: 'message_stop' }),
      state,
    )
    const usageChunk = stopChunks.find((chunk) => chunk.type === 'usage')
    expect(usageChunk).toEqual({
      type: 'usage',
      usage: {
        uncachedInput: INPUT_TOKENS,
        cacheRead: CACHE_READ_TOKENS,
        cacheWrite: CACHE_CREATION_TOKENS,
        output: FINAL_OUTPUT_TOKENS,
        reasoning: 0,
      },
    })
  })

  it('preserves initial signature, multi-delta signature_delta, and redacted_thinking across SSE -> accumulator -> replay round-trip', () => {
    const state = createAnthropicStreamMapperState('anthropic/claude-sonnet-4-5')
    const sseEvents: ReadonlyArray<{ readonly event: string; readonly payload: unknown }> = [
      {
        event: 'message_start',
        payload: {
          type: 'message_start',
          message: { id: 'msg_rt_1', model: 'claude-sonnet-4-5' },
        },
      },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 0,
          content_block: {
            type: 'thinking',
            thinking: 'Initial ',
            signature: 'sig_init_',
          },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'thinking_delta', thinking: 'reasoning.' },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'signature_delta', signature: 'partA_' },
        },
      },
      {
        event: 'content_block_delta',
        payload: {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'signature_delta', signature: 'partB' },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 0 } },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 1,
          content_block: {
            type: 'redacted_thinking',
            data: 'EqoBCgIYAhIM_redacted_ciphertext_123',
          },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 1 } },
      {
        event: 'content_block_start',
        payload: {
          type: 'content_block_start',
          index: 2,
          content_block: {
            type: 'tool_use',
            id: 'toolu_rt_1',
            name: 'core.get_time',
            input: { tz: 'UTC' },
          },
        },
      },
      { event: 'content_block_stop', payload: { type: 'content_block_stop', index: 2 } },
      {
        event: 'message_delta',
        payload: { type: 'message_delta', delta: { stop_reason: 'tool_use' } },
      },
      { event: 'message_stop', payload: { type: 'message_stop' } },
    ]

    const chunks: LlmStreamChunk[] = []
    for (const item of sseEvents) {
      chunks.push(...mapAnthropicSseEventToChunks(item.event, JSON.stringify(item.payload), state))
    }

    expect(chunks).toEqual([
      { type: 'message_start', model: 'claude-sonnet-4-5', requestId: 'msg_rt_1' },
      { type: 'block_start', index: 0, blockType: 'thinking' },
      { type: 'thinking_delta', index: 0, thinking: 'Initial ' },
      { type: 'thinking_signature_delta', index: 0, signature: 'sig_init_' },
      { type: 'thinking_delta', index: 0, thinking: 'reasoning.' },
      { type: 'thinking_signature_delta', index: 0, signature: 'partA_' },
      { type: 'thinking_signature_delta', index: 0, signature: 'partB' },
      { type: 'block_stop', index: 0 },
      {
        type: 'block_start',
        index: 1,
        blockType: 'thinking',
        redactedData: 'EqoBCgIYAhIM_redacted_ciphertext_123',
      },
      { type: 'block_stop', index: 1 },
      {
        type: 'block_start',
        index: 2,
        blockType: 'tool_use',
        toolUseId: 'toolu_rt_1',
        toolName: 'core.get_time',
      },
      { type: 'tool_input_delta', index: 2, partialJson: '{"tz":"UTC"}' },
      { type: 'block_stop', index: 2 },
      { type: 'message_stop', finishReason: FinishReason.TOOL_USE },
    ])

    // Accumulate emitted stream chunks into provider-neutral ContentBlocks and validate via Zod schema.
    const drafts = new Map<
      number,
      {
        readonly blockType: 'text' | 'thinking' | 'tool_use'
        readonly toolUseId?: string
        readonly toolName?: string
        readonly redactedData?: string
        readonly parts: string[]
        readonly signatureParts: string[]
      }
    >()
    for (const chunk of chunks) {
      if (chunk.type === 'block_start') {
        drafts.set(chunk.index, {
          blockType: chunk.blockType,
          toolUseId: chunk.toolUseId,
          toolName: chunk.toolName,
          redactedData: chunk.redactedData,
          parts: [],
          signatureParts: [],
        })
      } else if (chunk.type === 'thinking_delta') {
        drafts.get(chunk.index)?.parts.push(chunk.thinking)
      } else if (chunk.type === 'thinking_signature_delta') {
        drafts.get(chunk.index)?.signatureParts.push(chunk.signature)
      } else if (chunk.type === 'tool_input_delta') {
        drafts.get(chunk.index)?.parts.push(chunk.partialJson)
      }
    }

    const assistantBlocks: ContentBlock[] = [...drafts.entries()]
      .sort(([left], [right]) => left - right)
      .map(([, draft]) => {
        if (draft.blockType === 'thinking') {
          const signature = draft.signatureParts.join('')
          return ContentBlockSchema.parse({
            type: ContentBlockType.THINKING,
            thinking: draft.parts.join(''),
            ...(signature.length > 0 ? { signature } : {}),
            ...(draft.redactedData ? { redactedData: draft.redactedData } : {}),
          })
        }
        return ContentBlockSchema.parse({
          type: ContentBlockType.TOOL_USE,
          id: draft.toolUseId ?? '',
          name: draft.toolName ?? '',
          input: JSON.parse(draft.parts.join('')) as Record<string, unknown>,
        })
      })

    const replayed = buildAnthropicMessagesRequest(
      createBaseRequest({
        messages: [
          {
            role: LlmMessageRole.USER,
            content: [{ type: ContentBlockType.TEXT, text: 'Check current time' }],
          },
          { role: LlmMessageRole.ASSISTANT, content: assistantBlocks },
          {
            role: LlmMessageRole.USER,
            content: [
              {
                type: ContentBlockType.TOOL_RESULT,
                toolUseId: 'toolu_rt_1',
                isError: false,
                content: [{ type: ContentBlockType.TEXT, text: '2026-12-10T00:00:00Z' }],
              },
            ],
          },
        ],
      }),
    )

    expect(replayed.messages[1]).toEqual({
      role: 'assistant',
      content: [
        { type: 'thinking', thinking: 'Initial reasoning.', signature: 'sig_init_partA_partB' },
        { type: 'redacted_thinking', data: 'EqoBCgIYAhIM_redacted_ciphertext_123' },
        { type: 'tool_use', id: 'toolu_rt_1', name: 'core.get_time', input: { tz: 'UTC' } },
      ],
    })
  })
})
