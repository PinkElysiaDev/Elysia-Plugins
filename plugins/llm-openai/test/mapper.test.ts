import {
  ContentBlockType,
  createStreamingToolCoordinator,
  createToolRegistry,
  FinishReason,
  LlmErrorCode,
  LlmMessageRole,
  type LlmStreamChunk,
  type LlmStreamRequest,
  StreamingToolAdmissionStatus,
  ToolApprovalPolicy,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import { ConfigErrorCode, ElysiaError } from '@elysia-ai/kernel'
import { describe, expect, it } from 'vitest'
import { z } from 'zod'
import {
  buildOpenAIEndpointUrl,
  buildOpenAIModelList,
  createChatCompletionsStreamMapper,
  createResponsesStreamMapper,
  DEFAULT_OPENAI_BASE_URL,
  DEFAULT_OPENAI_MODELS,
  DEFAULT_OPENAI_PROVIDER_ID,
  DEFAULT_OPENAI_REQUEST_TIMEOUT_MS,
  isOpenAIReasoningModel,
  mapChatFinishReason,
  mapRequestToChatCompletionsPayload,
  mapRequestToResponsesPayload,
  mapResponsesIncompleteReason,
  normalizeOpenAIUsage,
  OpenAIProviderConfigSchema,
  OpenAIWireApi,
  parseSseStream,
  resolveOpenAIApiKey,
  type SseFrame,
  sanitizeEndpointUrlForLog,
} from '../src/index.ts'

const ENCODER = new TextEncoder()
const SAMPLE_TEMPERATURE = 0.2
const SAMPLE_MAX_TOKENS = 1024
const SMALL_SSE_LIMIT_BYTES = 64
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_BAD_GATEWAY = 502

function createByteStream(chunks: readonly Uint8Array[]): ReadableStream<Uint8Array> {
  let cursor = 0
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      const next = chunks[cursor]
      if (!next) {
        controller.close()
        return
      }
      cursor += 1
      controller.enqueue(next)
    },
  })
}

async function collectFrames(
  stream: ReadableStream<Uint8Array>,
  maxEventBytes?: number,
): Promise<readonly SseFrame[]> {
  const controller = new AbortController()
  const frames: SseFrame[] = []
  for await (const frame of parseSseStream(stream, {
    signal: controller.signal,
    maxEventBytes,
  })) {
    frames.push(frame)
  }
  return frames
}

function createSampleLlmRequest(overrides?: Partial<LlmStreamRequest>): LlmStreamRequest {
  return {
    modelId: 'openai/gpt-5',
    system: ['  You are Elysia.  ', '', 'Be concise.'],
    messages: [
      {
        role: LlmMessageRole.USER,
        content: [
          { type: ContentBlockType.TEXT, text: 'Inspect this screenshot and file.' },
          {
            type: ContentBlockType.IMAGE,
            mimeType: 'image/png',
            url: 'https://example.com/screen.png',
          },
          {
            type: ContentBlockType.IMAGE,
            mimeType: 'image/jpeg',
            dataBase64: 'AQID',
          },
          {
            type: ContentBlockType.FILE,
            mimeType: 'text/plain',
            name: 'notes.txt',
            ref: 'file_123',
          },
        ],
      },
      {
        role: LlmMessageRole.ASSISTANT,
        content: [
          { type: ContentBlockType.THINKING, thinking: 'internal thought' },
          { type: ContentBlockType.TEXT, text: 'Calling weather tool.' },
          {
            type: ContentBlockType.TOOL_USE,
            id: 'call_weather_1',
            name: 'get_weather',
            input: { city: 'Tokyo' },
          },
        ],
      },
      {
        role: LlmMessageRole.USER,
        content: [
          {
            type: ContentBlockType.TOOL_RESULT,
            toolUseId: 'call_weather_1',
            isError: false,
            content: [{ type: ContentBlockType.TEXT, text: 'Sunny 24C' }],
          },
          { type: ContentBlockType.TEXT, text: 'Now summarize.' },
        ],
      },
    ],
    tools: [
      {
        name: 'get_weather',
        description: 'Fetch weather by city',
        inputSchema: {
          type: 'object',
          properties: { city: { type: 'string' } },
          required: ['city'],
        },
      },
    ],
    maxOutputTokens: SAMPLE_MAX_TOKENS,
    temperature: SAMPLE_TEMPERATURE,
    reasoningEffort: 'high',
    signal: new AbortController().signal,
    ...overrides,
  }
}

describe('OpenAIProviderConfigSchema, endpoint URLs & secret resolution', () => {
  it('applies safe defaults and supports Ollama unauthenticated mode', () => {
    const first = OpenAIProviderConfigSchema.parse({})
    const second = OpenAIProviderConfigSchema.parse({})
    expect(first.providerId).toBe(DEFAULT_OPENAI_PROVIDER_ID)
    expect(first.baseUrl).toBe(DEFAULT_OPENAI_BASE_URL)
    expect(first.wireApi).toBe(OpenAIWireApi.RESPONSES)
    expect(first.models).toEqual([...DEFAULT_OPENAI_MODELS])
    expect(first.requestTimeoutMs).toBe(DEFAULT_OPENAI_REQUEST_TIMEOUT_MS)
    expect(first.apiKey).toBeUndefined()
    expect(first.defaultHeaders).not.toBe(second.defaultHeaders)

    const ollama = OpenAIProviderConfigSchema.parse({
      providerId: 'ollama',
      displayName: 'Local Ollama',
      baseUrl: 'http://127.0.0.1:11434/v1',
      wireApi: OpenAIWireApi.CHAT_COMPLETIONS,
      models: ['qwen2.5:14b'],
      includeStreamUsageOption: false,
    })
    expect(resolveOpenAIApiKey(ollama)).toBeUndefined()
  })

  it('rejects disallowed protocols, strict unknown keys, and blank strings', () => {
    expect(() => OpenAIProviderConfigSchema.parse({ baseUrl: 'file:///etc/passwd' })).toThrow()
    expect(() => OpenAIProviderConfigSchema.parse({ unknownOption: true })).toThrow()
    expect(() => OpenAIProviderConfigSchema.parse({ apiKey: '   ' })).toThrow()
    expect(() => OpenAIProviderConfigSchema.parse({ providerId: 'bad/id' })).toThrow()
    expect(() => OpenAIProviderConfigSchema.parse({ models: ['openai/'] })).toThrow()
    expect(() => buildOpenAIEndpointUrl('ftp://example.com/v1', OpenAIWireApi.RESPONSES)).toThrow(
      ElysiaError,
    )
  })

  it('builds normalized endpoint URLs and strips credentials, query strings, and hashes for logs', () => {
    expect(buildOpenAIEndpointUrl('https://api.openai.com/v1///', OpenAIWireApi.RESPONSES)).toBe(
      'https://api.openai.com/v1/responses',
    )
    expect(
      buildOpenAIEndpointUrl('http://127.0.0.1:11434/v1/', OpenAIWireApi.CHAT_COMPLETIONS),
    ).toBe('http://127.0.0.1:11434/v1/chat/completions')

    const sanitized = sanitizeEndpointUrlForLog(
      'https://alice:top-secret-pass@gateway.example.com/v1/responses?api-key=leak#frag',
    )
    expect(sanitized).toBe('https://***:***@gateway.example.com/v1/responses')
    expect(sanitized).not.toContain('top-secret-pass')
    expect(sanitized).not.toContain('leak')
  })

  it('resolves secret placeholders and env placeholders dynamically and rejects missing secrets', () => {
    const secrets = new Map<string, string>([['openai_key', 'sk-from-store']])
    const getSecret = (key: string): string | undefined => secrets.get(key)
    const secretPlaceholder = (key: string): string => `$${`{secret:${key}}`}`
    const envPlaceholder = (key: string): string => `$${`{env:${key}}`}`

    const byRefConfig = OpenAIProviderConfigSchema.parse({
      apiKey: secretPlaceholder('openai_key'),
    })
    expect(resolveOpenAIApiKey(byRefConfig, getSecret)).toBe('sk-from-store')

    const envKey = 'ELYSIA_TEST_OPENAI_ENV_KEY'
    process.env[envKey] = 'sk-from-env'
    try {
      const byEnvConfig = OpenAIProviderConfigSchema.parse({ apiKey: envPlaceholder(envKey) })
      expect(resolveOpenAIApiKey(byEnvConfig, getSecret)).toBe('sk-from-env')
    } finally {
      delete process.env[envKey]
    }

    const missingConfig = OpenAIProviderConfigSchema.parse({
      apiKey: secretPlaceholder('absent_secret'),
    })
    expect(() => resolveOpenAIApiKey(missingConfig, getSecret)).toThrowError(
      expect.objectContaining({
        code: ConfigErrorCode.SECRET_NOT_FOUND,
        httpStatus: HTTP_STATUS_INTERNAL_ERROR,
      }),
    )
  })
})

describe('Model descriptors & 4-bucket mutually exclusive TokenUsageBuckets', () => {
  it('builds canonical model descriptors with family-aware capabilities, structured overrides, and prefix deduplication', () => {
    const models = buildOpenAIModelList('openai', [
      'openai/gpt-5',
      'gpt-5',
      'gpt-4.1',
      'gpt-4o-mini',
      {
        id: 'custom-gateway',
        displayName: 'Custom Gateway',
        contextWindow: 64_000,
        maxOutputTokens: 8_192,
        supportsVision: false,
      },
    ])
    expect(models.map((item) => item.id)).toEqual([
      'openai/gpt-5',
      'openai/gpt-4.1',
      'openai/gpt-4o-mini',
      'openai/custom-gateway',
    ])
    expect(models[0]?.capabilities.supportsThinking).toBe(true)
    expect(models[3]?.displayName).toBe('Custom Gateway')
    expect(models[3]?.capabilities).toMatchObject({
      contextWindow: 64_000,
      maxOutputTokens: 8_192,
      supportsVision: false,
    })
    expect(models[1]?.capabilities.contextWindow).toBe(1_000_000)
    expect(models[2]?.capabilities.supportsVision).toBe(true)
    expect(models[2]?.capabilities.supportsThinking).toBe(false)
  })

  it('subtracts cached_tokens and reasoning_tokens without double counting across APIs', () => {
    const responsesUsage = normalizeOpenAIUsage({
      input_tokens: 1000,
      input_tokens_details: { cached_tokens: 400 },
      output_tokens: 300,
      output_tokens_details: { reasoning_tokens: 120 },
    })
    expect(responsesUsage).toEqual({
      uncachedInput: 600,
      cacheRead: 400,
      cacheWrite: 0,
      output: 180,
      reasoning: 120,
    })

    const chatUsage = normalizeOpenAIUsage({
      prompt_tokens: 800,
      prompt_tokens_details: { cached_tokens: 250 },
      completion_tokens: 200,
      completion_tokens_details: { reasoning_tokens: 50 },
    })
    expect(chatUsage).toEqual({
      uncachedInput: 550,
      cacheRead: 250,
      cacheWrite: 0,
      output: 150,
      reasoning: 50,
    })

    const deepseekUsage = normalizeOpenAIUsage({
      prompt_tokens: 500,
      prompt_cache_hit_tokens: 320,
      completion_tokens: 100,
    })
    expect(deepseekUsage).toEqual({
      uncachedInput: 180,
      cacheRead: 320,
      cacheWrite: 0,
      output: 100,
      reasoning: 0,
    })

    const clamped = normalizeOpenAIUsage({
      prompt_tokens: 50,
      prompt_tokens_details: { cached_tokens: 90 },
      completion_tokens: 10,
      completion_tokens_details: { reasoning_tokens: 40 },
    })
    expect(clamped).toEqual({
      uncachedInput: 0,
      cacheRead: 90,
      cacheWrite: 0,
      output: 0,
      reasoning: 40,
    })
    expect(normalizeOpenAIUsage(null)).toBeNull()
    expect(normalizeOpenAIUsage({ prompt_tokens: Number.NaN })).toBeNull()
  })
})

describe('Request payload mapping for Chat Completions & Responses APIs', () => {
  it('maps multimodal, tool_use, tool_result, and options to Chat Completions payload', () => {
    const req = createSampleLlmRequest({ modelId: 'openai/gpt-4.1' })
    const payload = mapRequestToChatCompletionsPayload(req)
    expect(payload.model).toBe('gpt-4.1')
    expect(payload.stream).toBe(true)
    expect(payload.stream_options).toEqual({ include_usage: true })
    expect(payload.max_tokens).toBe(SAMPLE_MAX_TOKENS)
    expect(payload.max_completion_tokens).toBeUndefined()
    expect(payload.temperature).toBe(SAMPLE_TEMPERATURE)
    expect(payload.reasoning_effort).toBe('high')
    expect(payload.tools).toEqual([
      {
        type: 'function',
        function: {
          name: 'get_weather',
          description: 'Fetch weather by city',
          parameters: req.tools?.[0]?.inputSchema,
        },
      },
    ])

    const messages = payload.messages as readonly Record<string, unknown>[]
    expect(messages[0]).toEqual({ role: 'system', content: 'You are Elysia.\n\nBe concise.' })
    expect(messages[1]).toEqual({
      role: 'user',
      content: [
        { type: 'text', text: 'Inspect this screenshot and file.' },
        { type: 'image_url', image_url: { url: 'https://example.com/screen.png' } },
        { type: 'image_url', image_url: { url: 'data:image/jpeg;base64,AQID' } },
        { type: 'text', text: '[File: notes.txt (text/plain) ref=file_123]' },
      ],
    })
    expect(messages[2]).toEqual({
      role: 'assistant',
      content: 'Calling weather tool.',
      tool_calls: [
        {
          id: 'call_weather_1',
          type: 'function',
          function: { name: 'get_weather', arguments: '{"city":"Tokyo"}' },
        },
      ],
    })
    expect(messages[3]).toEqual({
      role: 'tool',
      tool_call_id: 'call_weather_1',
      content: 'Sunny 24C',
    })
    expect(messages[4]).toEqual({ role: 'user', content: 'Now summarize.' })

    const ollamaPayload = mapRequestToChatCompletionsPayload(
      createSampleLlmRequest({ modelId: 'ollama/qwen2.5', reasoningEffort: 'off' }),
      { includeStreamUsageOption: false },
    )
    expect(ollamaPayload.model).toBe('qwen2.5')
    expect(ollamaPayload.stream_options).toBeUndefined()
    expect(ollamaPayload.reasoning_effort).toBeUndefined()
    expect(ollamaPayload.max_tokens).toBe(SAMPLE_MAX_TOKENS)
    expect(ollamaPayload.temperature).toBe(SAMPLE_TEMPERATURE)
  })

  it('sends max_completion_tokens without temperature for gpt-5 and o-series reasoning models', () => {
    for (const reasoningName of [
      'gpt-5',
      'gpt-5-mini',
      'o1',
      'o1-mini',
      'o3',
      'o3-mini',
      'o4-mini',
    ]) {
      expect(isOpenAIReasoningModel(reasoningName)).toBe(true)
    }
    for (const standardName of [
      'gpt-4o',
      'gpt-4.1',
      'gpt-4.1-mini',
      'qwen2.5',
      'o300',
      'my-gpt-5',
    ]) {
      expect(isOpenAIReasoningModel(standardName)).toBe(false)
    }

    for (const modelId of ['openai/gpt-5', 'openai/o3-mini', 'openai/o4-mini']) {
      const chatPayload = mapRequestToChatCompletionsPayload(createSampleLlmRequest({ modelId }))
      expect(chatPayload.max_completion_tokens).toBe(SAMPLE_MAX_TOKENS)
      expect('max_tokens' in chatPayload).toBe(false)
      expect('temperature' in chatPayload).toBe(false)
      expect(chatPayload.reasoning_effort).toBe('high')

      const responsesPayload = mapRequestToResponsesPayload(createSampleLlmRequest({ modelId }))
      expect(responsesPayload.max_output_tokens).toBe(SAMPLE_MAX_TOKENS)
      expect('temperature' in responsesPayload).toBe(false)
      expect(responsesPayload.reasoning).toEqual({ effort: 'high' })
    }
  })

  it('maps system instructions, multimodal items, function_call, and function_call_output to Responses payload', () => {
    const req = createSampleLlmRequest({ modelId: 'openai/gpt-4.1' })
    const payload = mapRequestToResponsesPayload(req)
    expect(payload.model).toBe('gpt-4.1')
    expect(payload.stream).toBe(true)
    expect(payload.instructions).toBe('You are Elysia.\n\nBe concise.')
    expect(payload.max_output_tokens).toBe(SAMPLE_MAX_TOKENS)
    expect(payload.temperature).toBe(SAMPLE_TEMPERATURE)
    expect(payload.reasoning).toEqual({ effort: 'high' })
    expect(payload.tools).toEqual([
      {
        type: 'function',
        name: 'get_weather',
        description: 'Fetch weather by city',
        parameters: req.tools?.[0]?.inputSchema,
      },
    ])

    const input = payload.input as readonly Record<string, unknown>[]
    expect(input[0]).toEqual({
      type: 'message',
      role: 'user',
      content: [
        { type: 'input_text', text: 'Inspect this screenshot and file.' },
        { type: 'input_image', image_url: 'https://example.com/screen.png' },
        { type: 'input_image', image_url: 'data:image/jpeg;base64,AQID' },
        { type: 'input_text', text: '[File: notes.txt (text/plain) ref=file_123]' },
      ],
    })
    expect(input[1]).toEqual({
      type: 'message',
      role: 'assistant',
      content: [{ type: 'output_text', text: 'Calling weather tool.' }],
    })
    expect(input[2]).toEqual({
      type: 'function_call',
      call_id: 'call_weather_1',
      name: 'get_weather',
      arguments: '{"city":"Tokyo"}',
    })
    expect(input[3]).toEqual({
      type: 'function_call_output',
      call_id: 'call_weather_1',
      output: 'Sunny 24C',
    })
    expect(input[4]).toEqual({
      type: 'message',
      role: 'user',
      content: [{ type: 'input_text', text: 'Now summarize.' }],
    })
  })
})

describe('Chat Completions SSE stream mapper', () => {
  it('maps thinking, text, parallel fragmented tool_calls (including split names), and trailing usage', () => {
    const mapper = createChatCompletionsStreamMapper('openai/gpt-5')
    const events = [
      JSON.stringify({
        id: 'chatcmpl_1',
        choices: [{ index: 0, delta: { reasoning_content: 'Step 1. ' }, finish_reason: null }],
      }),
      JSON.stringify({
        id: 'chatcmpl_1',
        choices: [{ index: 0, delta: { content: 'Checking...' }, finish_reason: null }],
      }),
      JSON.stringify({
        id: 'chatcmpl_1',
        choices: [
          {
            index: 0,
            delta: {
              tool_calls: [{ index: 0, id: 'call_a', function: { name: 'get_', arguments: '' } }],
            },
            finish_reason: null,
          },
        ],
      }),
      JSON.stringify({
        id: 'chatcmpl_1',
        choices: [
          {
            index: 0,
            delta: {
              tool_calls: [
                { index: 0, function: { name: 'weather', arguments: '{"city":' } },
                { index: 1, id: 'call_b', function: { name: 'get_time', arguments: '{"tz":' } },
              ],
            },
            finish_reason: null,
          },
        ],
      }),
      JSON.stringify({
        id: 'chatcmpl_1',
        choices: [
          {
            index: 0,
            delta: {
              tool_calls: [
                { index: 0, function: { arguments: '"Tokyo"}' } },
                { index: 1, function: { arguments: '"UTC"}' } },
              ],
            },
            finish_reason: 'tool_calls',
          },
        ],
      }),
      JSON.stringify({
        id: 'chatcmpl_1',
        choices: [],
        usage: {
          prompt_tokens: 100,
          prompt_tokens_details: { cached_tokens: 30 },
          completion_tokens: 60,
          completion_tokens_details: { reasoning_tokens: 20 },
        },
      }),
      '[DONE]',
    ]

    const chunks: LlmStreamChunk[] = []
    for (const raw of events) {
      chunks.push(...mapper.handleEvent(null, raw))
    }
    chunks.push(...mapper.flush())

    expect(chunks).toEqual([
      { type: 'message_start', model: 'openai/gpt-5', requestId: 'chatcmpl_1' },
      { type: 'block_start', index: 0, blockType: 'thinking' },
      { type: 'thinking_delta', index: 0, thinking: 'Step 1. ' },
      { type: 'block_stop', index: 0 },
      { type: 'block_start', index: 1, blockType: 'text' },
      { type: 'text_delta', index: 1, text: 'Checking...' },
      { type: 'block_stop', index: 1 },
      {
        type: 'block_start',
        index: 2,
        blockType: 'tool_use',
        toolUseId: 'call_a',
        toolName: 'get_weather',
      },
      { type: 'tool_input_delta', index: 2, partialJson: '{"city":' },
      {
        type: 'block_start',
        index: 3,
        blockType: 'tool_use',
        toolUseId: 'call_b',
        toolName: 'get_time',
      },
      { type: 'tool_input_delta', index: 3, partialJson: '{"tz":' },
      { type: 'tool_input_delta', index: 2, partialJson: '"Tokyo"}' },
      { type: 'tool_input_delta', index: 3, partialJson: '"UTC"}' },
      { type: 'block_stop', index: 2 },
      { type: 'block_stop', index: 3 },
      {
        type: 'usage',
        usage: { uncachedInput: 70, cacheRead: 30, cacheWrite: 0, output: 40, reasoning: 20 },
      },
      { type: 'message_stop', finishReason: FinishReason.TOOL_USE },
    ])
  })

  it('deduplicates cumulative Chat Completions usage across multiple frames monotonically', () => {
    const mapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    const chunks = [
      ...mapper.handleEvent(
        null,
        JSON.stringify({
          id: 'cmpl_u1',
          choices: [{ delta: { content: 'A' }, finish_reason: null }],
          usage: { prompt_tokens: 100, completion_tokens: 10 },
        }),
      ),
      ...mapper.handleEvent(
        null,
        JSON.stringify({
          id: 'cmpl_u1',
          choices: [{ delta: { content: 'B' }, finish_reason: 'stop' }],
          usage: {
            prompt_tokens: 100,
            prompt_tokens_details: { cached_tokens: 40 },
            completion_tokens: 30,
            completion_tokens_details: { reasoning_tokens: 10 },
          },
        }),
      ),
      ...mapper.handleEvent(
        null,
        JSON.stringify({
          id: 'cmpl_u1',
          choices: [],
          usage: { prompt_tokens: 0, completion_tokens: 0 },
        }),
      ),
      ...mapper.handleEvent(null, '[DONE]'),
      ...mapper.flush(),
    ]

    const usageChunks = chunks.filter((chunk) => chunk.type === 'usage')
    expect(usageChunks).toEqual([
      {
        type: 'usage',
        usage: { uncachedInput: 60, cacheRead: 40, cacheWrite: 0, output: 20, reasoning: 10 },
      },
    ])
  })

  it('maps finish_reason length, classifies inline errors, and rejects truncated or empty streams', () => {
    expect(mapChatFinishReason('length')).toBe(FinishReason.LENGTH)
    expect(mapChatFinishReason('content_filter')).toBe(FinishReason.CONTENT_FILTER)
    expect(mapChatFinishReason('stop')).toBe(FinishReason.STOP)

    const lengthMapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    const out = [
      ...lengthMapper.handleEvent(
        null,
        JSON.stringify({
          id: 'c2',
          choices: [{ delta: { content: 'Partial' }, finish_reason: 'length' }],
        }),
      ),
      ...lengthMapper.handleEvent(null, '[DONE]'),
    ]
    expect(out.at(-1)).toEqual({ type: 'message_stop', finishReason: FinishReason.LENGTH })

    const overflowMapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    expect(() =>
      overflowMapper.handleEvent(
        null,
        JSON.stringify({
          error: { code: 'context_length_exceeded', message: 'Maximum context length reached' },
        }),
      ),
    ).toThrowError(
      expect.objectContaining({
        code: LlmErrorCode.CONTEXT_OVERFLOW,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
        retryable: false,
      }),
    )

    const rateMapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    expect(() =>
      rateMapper.handleEvent(
        null,
        JSON.stringify({ error: { code: 'rate_limit_exceeded', message: 'Slow down' } }),
      ),
    ).toThrowError(
      expect.objectContaining({
        code: LlmErrorCode.RATE_LIMITED,
        httpStatus: HTTP_STATUS_RATE_LIMITED,
        retryable: true,
      }),
    )

    const emptyDoneMapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    expect(() => emptyDoneMapper.handleEvent(null, '[DONE]')).toThrowError(
      expect.objectContaining({
        code: LlmErrorCode.UPSTREAM_ERROR,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      }),
    )

    const truncatedMapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    truncatedMapper.handleEvent(
      null,
      JSON.stringify({
        id: 'c3',
        choices: [{ delta: { content: 'cut off' }, finish_reason: null }],
      }),
    )
    expect(() => truncatedMapper.flush()).toThrowError(
      expect.objectContaining({
        code: LlmErrorCode.UPSTREAM_ERROR,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      }),
    )
  })

  it('emits early block_stop on callIndex transition and finish_reason=tool_calls before [DONE] to unlock mid-stream tool prefetch', async () => {
    const mapper = createChatCompletionsStreamMapper('openai/gpt-4.1')
    const registry = createToolRegistry()
    registry.register({
      name: 'read_file',
      description: 'Read file content',
      inputSchema: z.object({ path: z.string() }),
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [],
      needsApproval: ToolApprovalPolicy.NEVER,
      readOnly: true,
      destructive: false,
      concurrencySafe: true,
      execute: async () => ({ ok: true, content: [{ type: ContentBlockType.TEXT, text: 'ok' }] }),
    })

    const launchedCallIds: string[] = []
    const coordinator = createStreamingToolCoordinator({
      registry,
      pipeline: {
        executeCall: async (call) => {
          launchedCallIds.push(call.toolCallId)
          return {
            toolCallId: call.toolCallId,
            toolName: call.toolName,
            result: { ok: true, content: [{ type: ContentBlockType.TEXT, text: 'content' }] },
            shouldStopTurn: false,
          }
        },
        executeBatch: async () => [],
      },
      stepOptions: {
        sessionId: 'sess_early',
        turnId: 'turn_early',
        stepId: 'step_early',
        principal: { userId: 'u1', displayName: 'Alice', role: 'member', isAdmin: false },
        signal: new AbortController().signal,
      },
    })

    const feedChunks = (chunks: readonly LlmStreamChunk[]): readonly string[] => {
      const admitted: string[] = []
      for (const chunk of chunks) {
        const decision = coordinator.onChunk(chunk)
        if (decision?.status === StreamingToolAdmissionStatus.PREFETCHED) {
          admitted.push(decision.toolCallId)
        }
      }
      return admitted
    }

    // Tool 0 streams valid complete JSON across two frames.
    const frame1 = mapper.handleEvent(
      null,
      JSON.stringify({
        id: 'cmpl_early',
        choices: [
          {
            index: 0,
            delta: {
              tool_calls: [
                {
                  index: 0,
                  id: 'call_early_1',
                  function: { name: 'read_file', arguments: '{"path":' },
                },
              ],
            },
            finish_reason: null,
          },
        ],
      }),
    )
    expect(feedChunks(frame1)).toEqual([])

    const frame2 = mapper.handleEvent(
      null,
      JSON.stringify({
        id: 'cmpl_early',
        choices: [
          {
            index: 0,
            delta: { tool_calls: [{ index: 0, function: { arguments: '"a.ts"}' } }] },
            finish_reason: null,
          },
        ],
      }),
    )
    expect(frame2.some((chunk) => chunk.type === 'block_stop')).toBe(false)
    expect(feedChunks(frame2)).toEqual([])

    // Transition to higher callIndex=1 must immediately emit block_stop(0) and prefetch call_early_1 mid-stream!
    const frame3 = mapper.handleEvent(
      null,
      JSON.stringify({
        id: 'cmpl_early',
        choices: [
          {
            index: 0,
            delta: {
              tool_calls: [
                {
                  index: 1,
                  id: 'call_early_2',
                  function: { name: 'read_file', arguments: '{"path":"b.ts"}' },
                },
              ],
            },
            finish_reason: null,
          },
        ],
      }),
    )
    expect(frame3).toEqual([
      { type: 'block_stop', index: 0 },
      {
        type: 'block_start',
        index: 1,
        blockType: 'tool_use',
        toolUseId: 'call_early_2',
        toolName: 'read_file',
      },
      { type: 'tool_input_delta', index: 1, partialJson: '{"path":"b.ts"}' },
    ])
    expect(feedChunks(frame3)).toEqual(['call_early_1'])
    expect(launchedCallIds).toEqual(['call_early_1'])

    // finish_reason='tool_calls' must immediately emit block_stop(1) BEFORE trailing usage frame or [DONE]!
    const frame4 = mapper.handleEvent(
      null,
      JSON.stringify({
        id: 'cmpl_early',
        choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }],
      }),
    )
    expect(frame4).toEqual([{ type: 'block_stop', index: 1 }])
    expect(feedChunks(frame4)).toEqual(['call_early_2'])
    expect(launchedCallIds).toEqual(['call_early_1', 'call_early_2'])

    // Trailing usage frame and [DONE] must emit usage + message_stop with zero duplicate block_stop chunks.
    const frame5 = mapper.handleEvent(
      null,
      JSON.stringify({
        id: 'cmpl_early',
        choices: [],
        usage: { prompt_tokens: 50, completion_tokens: 20 },
      }),
    )
    expect(frame5).toEqual([])

    const doneChunks = mapper.handleEvent(null, '[DONE]')
    expect(doneChunks).toEqual([
      {
        type: 'usage',
        usage: { uncachedInput: 50, cacheRead: 0, cacheWrite: 0, output: 20, reasoning: 0 },
      },
      { type: 'message_stop', finishReason: FinishReason.TOOL_USE },
    ])

    await coordinator.discard('test_cleanup')
  })
})

describe('Responses API SSE stream mapper', () => {
  it('maps reasoning, output text, incremental + single-shot function calls, and response.completed usage', () => {
    const mapper = createResponsesStreamMapper('openai/gpt-5')
    const frames: ReadonlyArray<readonly [string, Record<string, unknown>]> = [
      ['response.created', { type: 'response.created', response: { id: 'resp_1' } }],
      [
        'response.reasoning_summary_text.delta',
        { type: 'response.reasoning_summary_text.delta', delta: 'Plan: call tools.' },
      ],
      ['response.reasoning_summary_text.done', { type: 'response.reasoning_summary_text.done' }],
      ['response.output_text.delta', { type: 'response.output_text.delta', delta: 'Running now.' }],
      ['response.output_text.done', { type: 'response.output_text.done' }],
      [
        'response.output_item.added',
        {
          type: 'response.output_item.added',
          output_index: 0,
          item: { id: 'fc_1', type: 'function_call', call_id: 'call_r1', name: 'read_file' },
        },
      ],
      [
        'response.function_call_arguments.delta',
        { type: 'response.function_call_arguments.delta', item_id: 'fc_1', delta: '{"path":' },
      ],
      [
        'response.function_call_arguments.delta',
        { type: 'response.function_call_arguments.delta', item_id: 'fc_1', delta: '"README.md"}' },
      ],
      [
        'response.function_call_arguments.done',
        {
          type: 'response.function_call_arguments.done',
          item_id: 'fc_1',
          arguments: '{"path":"README.md"}',
        },
      ],
      [
        'response.output_item.added',
        {
          type: 'response.output_item.added',
          output_index: 1,
          item: { id: 'fc_2', type: 'function_call', call_id: 'call_r2', name: 'stat_file' },
        },
      ],
      [
        'response.output_item.done',
        {
          type: 'response.output_item.done',
          item: { id: 'fc_2', type: 'function_call', arguments: '{"path":"README.md"}' },
        },
      ],
      [
        'response.completed',
        {
          type: 'response.completed',
          response: {
            id: 'resp_1',
            usage: {
              input_tokens: 500,
              input_tokens_details: { cached_tokens: 200 },
              output_tokens: 150,
              output_tokens_details: { reasoning_tokens: 50 },
            },
          },
        },
      ],
    ]

    const chunks: LlmStreamChunk[] = []
    for (const [eventName, payload] of frames) {
      chunks.push(...mapper.handleEvent(eventName, JSON.stringify(payload)))
    }
    chunks.push(...mapper.flush())

    expect(chunks).toEqual([
      { type: 'message_start', model: 'openai/gpt-5', requestId: 'resp_1' },
      { type: 'block_start', index: 0, blockType: 'thinking' },
      { type: 'thinking_delta', index: 0, thinking: 'Plan: call tools.' },
      { type: 'block_stop', index: 0 },
      { type: 'block_start', index: 1, blockType: 'text' },
      { type: 'text_delta', index: 1, text: 'Running now.' },
      { type: 'block_stop', index: 1 },
      {
        type: 'block_start',
        index: 2,
        blockType: 'tool_use',
        toolUseId: 'call_r1',
        toolName: 'read_file',
      },
      { type: 'tool_input_delta', index: 2, partialJson: '{"path":' },
      { type: 'tool_input_delta', index: 2, partialJson: '"README.md"}' },
      { type: 'block_stop', index: 2 },
      {
        type: 'block_start',
        index: 3,
        blockType: 'tool_use',
        toolUseId: 'call_r2',
        toolName: 'stat_file',
      },
      { type: 'tool_input_delta', index: 3, partialJson: '{"path":"README.md"}' },
      { type: 'block_stop', index: 3 },
      {
        type: 'usage',
        usage: { uncachedInput: 300, cacheRead: 200, cacheWrite: 0, output: 100, reasoning: 50 },
      },
      { type: 'message_stop', finishReason: FinishReason.TOOL_USE },
    ])
  })

  it('handles response.incomplete, response.failed context overflow, and premature EOF', () => {
    expect(mapResponsesIncompleteReason('max_output_tokens')).toBe(FinishReason.LENGTH)
    expect(mapResponsesIncompleteReason('content_filter')).toBe(FinishReason.CONTENT_FILTER)

    const incompleteMapper = createResponsesStreamMapper('openai/gpt-5')
    incompleteMapper.handleEvent(
      'response.output_text.delta',
      JSON.stringify({ type: 'response.output_text.delta', delta: 'Cut by token budget' }),
    )
    const terminal = incompleteMapper.handleEvent(
      'response.incomplete',
      JSON.stringify({
        type: 'response.incomplete',
        response: { incomplete_details: { reason: 'max_output_tokens' } },
      }),
    )
    expect(terminal).toEqual([
      { type: 'block_stop', index: 0 },
      { type: 'message_stop', finishReason: FinishReason.LENGTH },
    ])

    const failedMapper = createResponsesStreamMapper('openai/gpt-5')
    expect(() =>
      failedMapper.handleEvent(
        'response.failed',
        JSON.stringify({
          type: 'response.failed',
          response: {
            error: { code: 'context_length_exceeded', message: 'Prompt exceeds context window' },
          },
        }),
      ),
    ).toThrowError(
      expect.objectContaining({
        code: LlmErrorCode.CONTEXT_OVERFLOW,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
        retryable: false,
      }),
    )

    const truncatedMapper = createResponsesStreamMapper('openai/gpt-5')
    truncatedMapper.handleEvent(
      'response.created',
      JSON.stringify({ type: 'response.created', response: { id: 'resp_eof' } }),
    )
    expect(() => truncatedMapper.flush()).toThrowError(
      expect.objectContaining({
        code: LlmErrorCode.UPSTREAM_ERROR,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      }),
    )
  })
})

describe('parseSseStream incremental UTF-8, line endings & buffer bounds', () => {
  it('reassembles split multi-byte UTF-8, CRLF/CR/LF boundaries, comments, and multi-frame packets', async () => {
    const emojiPayload = ENCODER.encode('event: msg\r\ndata: 你好🌸\r\n\r\n')
    const splitIndex = 18
    const part1 = emojiPayload.subarray(0, splitIndex)
    const part2 = emojiPayload.subarray(splitIndex)
    const splitCr1 = ENCODER.encode(': keepalive comment\revent: custom\r')
    const emptyChunk = new Uint8Array(0)
    const splitCr2 = ENCODER.encode('\ndata: line1\r\ndata: line2\r\r')

    const frames = await collectFrames(
      createByteStream([part1, part2, splitCr1, emptyChunk, splitCr2]),
      SMALL_SSE_LIMIT_BYTES,
    )
    expect(frames).toEqual([
      { event: 'msg', data: '你好🌸' },
      { event: 'custom', data: 'line1\nline2' },
    ])

    const manySmallFrames = ENCODER.encode(
      'data: a\n\ndata: b\n\ndata: c\n\ndata: d\n\ndata: e\n\ndata: f\n\n',
    )
    const parsedMany = await collectFrames(createByteStream([manySmallFrames]), 16)
    expect(parsedMany.map((frame) => frame.data)).toEqual(['a', 'b', 'c', 'd', 'e', 'f'])
  })

  it('rejects oversized SSE frames and invalid maxEventBytes values', async () => {
    const oversized = createByteStream([ENCODER.encode(`data: ${'x'.repeat(80)}\n\n`)])
    await expect(collectFrames(oversized, SMALL_SSE_LIMIT_BYTES)).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: false,
    })

    const oversizedEvent = createByteStream([
      ENCODER.encode(`event: ${'e'.repeat(120)}\ndata: ok\n\n`),
    ])
    await expect(collectFrames(oversizedEvent, SMALL_SSE_LIMIT_BYTES)).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: false,
    })

    for (const invalidLimit of [0, -10, Number.NaN, Number.POSITIVE_INFINITY, 12.5]) {
      await expect(collectFrames(createByteStream([]), invalidLimit)).rejects.toMatchObject({
        code: ConfigErrorCode.VALIDATION_FAILED,
        httpStatus: HTTP_STATUS_BAD_REQUEST,
      })
    }
  })

  it('L1-N1/N3: detects dotted gpt-5.1 reasoning variants while excluding *-chat* variants consistently across payload & capabilities', () => {
    for (const reasoningModel of [
      'gpt-5',
      'gpt-5-mini',
      'gpt-5.1',
      'gpt-5.1-mini',
      'o3',
      'o4-mini',
    ]) {
      expect(isOpenAIReasoningModel(reasoningModel), reasoningModel).toBe(true)
      const payload = mapRequestToChatCompletionsPayload({
        modelId: `openai/${reasoningModel}`,
        system: [],
        messages: [],
        maxOutputTokens: 512,
        temperature: 0.3,
        signal: new AbortController().signal,
      })
      expect(payload.max_completion_tokens).toBe(512)
      expect(payload.max_tokens).toBeUndefined()
      expect(payload.temperature).toBeUndefined()
    }

    for (const chatModel of ['gpt-5-chat-latest', 'gpt-5.1-chat-latest', 'gpt-4.1', 'gpt-4o']) {
      expect(isOpenAIReasoningModel(chatModel), chatModel).toBe(false)
      const payload = mapRequestToChatCompletionsPayload({
        modelId: `openai/${chatModel}`,
        system: [],
        messages: [],
        maxOutputTokens: 512,
        temperature: 0.3,
        signal: new AbortController().signal,
      })
      expect(payload.max_tokens).toBe(512)
      expect(payload.max_completion_tokens).toBeUndefined()
      expect(payload.temperature).toBe(0.3)
    }

    const models = buildOpenAIModelList('openai', ['gpt-5.1', 'gpt-5-chat-latest'])
    expect(models.find((m) => m.displayName === 'gpt-5.1')?.capabilities.supportsThinking).toBe(
      true,
    )
    expect(
      models.find((m) => m.displayName === 'gpt-5-chat-latest')?.capabilities.supportsThinking,
    ).toBe(false)
  })
})
