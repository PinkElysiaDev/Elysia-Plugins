import {
  type AgentEventRecord,
  AgentLoopConfigSchema,
  type AppendEventInput,
  ContentBlockType,
  createToolRegistry,
  type DurableInbox,
  type EventAppender,
  FinishReason,
  LlmErrorCode,
  LlmMessageRole,
  LlmService,
  type LlmStreamChunk,
  type LlmStreamRequest,
  PromptComposer,
  type StreamingToolPipelineExecutor,
  ToolApprovalPolicy,
  ToolRiskLevel,
  TurnMachine,
  TurnPhase,
} from '@elysia-ai/agent'
import {
  type Context,
  createKernel,
  ElysiaError,
  type KernelHandle,
  LogLevel,
  RootChildGroup,
  Service,
  ShutdownReason,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'
import { anthropicLlmPlugin } from '../src/index.ts'
import { AnthropicLlmProvider, type FetchLike } from '../src/provider.ts'
import { parseSseStream } from '../src/sse.ts'

const INITIAL_API_KEY = 'sk-ant-secret-key-alpha-999111'
const ROTATED_API_KEY = 'sk-ant-secret-key-beta-888222'
const ECHOED_BEARER_TOKEN = 'tok_bearer_secret_777333'
const CREDENTIAL_PROXY_URL = 'https://ops:proxyPass654@gateway.example.test/v1'
const RETRY_AFTER_SECONDS = 2
const RETRY_AFTER_MS = 2_000
const SMALL_CHUNK_BYTES = 7
const SMALL_SSE_BUFFER_BYTES = 32
const INPUT_TOKENS = 512
const CACHE_READ_TOKENS = 2_048
const CACHE_WRITE_TOKENS = 256
const OUTPUT_TOKENS = 96
const HTTP_STATUS_OK = 200
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_OVERLOADED = 529
const HTTP_STATUS_BAD_GATEWAY = 502
const SECRET_PLACEHOLDER = `${'$'}{secret:anthropic.apiKey}`
const ENV_PLACEHOLDER = `${'$'}{env:ANTHROPIC_API_KEY}`

const activeKernels: KernelHandle[] = []

class MutableSecretConfigService extends Service {
  static readonly provide = 'config' as const
  private readonly secrets: Map<string, string>

  constructor(ctx: Context, initialSecrets: Readonly<Record<string, string>>) {
    super(ctx, 'config')
    this.secrets = new Map(Object.entries(initialSecrets))
  }

  setSecretValue(key: string, value: string): void {
    this.secrets.set(key, value)
  }

  listSecretKeys(): readonly string[] {
    return [...this.secrets.keys()]
  }

  getSecret(key: string): string | undefined {
    return this.secrets.get(key)
  }
}

function createSilentKernel(): {
  readonly kernel: KernelHandle
  readonly capturedLogs: string[]
} {
  const capturedLogs: string[] = []
  const kernel = createKernel({
    rootDir: '/virtual/llm-anthropic-test',
    logLevel: LogLevel.DEBUG,
    logDestination: {
      write(chunk: string): void {
        capturedLogs.push(chunk)
      },
    },
  })
  activeKernels.push(kernel)
  return { kernel, capturedLogs }
}

function createChunkedSseResponse(
  rawSseText: string,
  chunkByteSize: number = SMALL_CHUNK_BYTES,
): Response {
  const encoded = new TextEncoder().encode(rawSseText)
  let offset = 0
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (offset >= encoded.byteLength) {
        controller.close()
        return
      }
      const slice = encoded.subarray(offset, offset + chunkByteSize)
      offset += slice.byteLength
      controller.enqueue(slice)
    },
  })
  return new Response(stream, {
    status: HTTP_STATUS_OK,
    headers: { 'content-type': 'text/event-stream; charset=utf-8' },
  })
}

function buildValidAnthropicSsePayload(): string {
  const frames: ReadonlyArray<readonly [string, unknown]> = [
    [
      'message_start',
      {
        type: 'message_start',
        message: {
          id: 'msg_live_1',
          model: 'claude-sonnet-4-5',
          usage: {
            input_tokens: INPUT_TOKENS,
            cache_read_input_tokens: CACHE_READ_TOKENS,
            cache_creation_input_tokens: CACHE_WRITE_TOKENS,
            output_tokens: 1,
          },
        },
      },
    ],
    [
      'content_block_start',
      { type: 'content_block_start', index: 0, content_block: { type: 'thinking', thinking: '' } },
    ],
    [
      'content_block_delta',
      {
        type: 'content_block_delta',
        index: 0,
        delta: { type: 'thinking_delta', thinking: '分析中文请求' },
      },
    ],
    ['content_block_stop', { type: 'content_block_stop', index: 0 }],
    [
      'content_block_start',
      { type: 'content_block_start', index: 1, content_block: { type: 'text', text: '' } },
    ],
    [
      'content_block_delta',
      {
        type: 'content_block_delta',
        index: 1,
        delta: { type: 'text_delta', text: '你好世界！' },
      },
    ],
    ['content_block_stop', { type: 'content_block_stop', index: 1 }],
    [
      'content_block_start',
      {
        type: 'content_block_start',
        index: 2,
        content_block: { type: 'tool_use', id: 'toolu_abc', name: 'core.get_time', input: {} },
      },
    ],
    [
      'content_block_delta',
      {
        type: 'content_block_delta',
        index: 2,
        delta: { type: 'input_json_delta', partial_json: '{"tz":' },
      },
    ],
    [
      'content_block_delta',
      {
        type: 'content_block_delta',
        index: 2,
        delta: { type: 'input_json_delta', partial_json: '"UTC"}' },
      },
    ],
    ['content_block_stop', { type: 'content_block_stop', index: 2 }],
    [
      'message_delta',
      {
        type: 'message_delta',
        delta: { stop_reason: 'tool_use' },
        usage: { output_tokens: OUTPUT_TOKENS },
      },
    ],
    ['message_stop', { type: 'message_stop' }],
  ]

  return frames
    .map(
      ([eventName, payload]) => `event: ${eventName}\r\ndata: ${JSON.stringify(payload)}\r\n\r\n`,
    )
    .join('')
}

function createSampleRequest(overrides?: Partial<LlmStreamRequest>): LlmStreamRequest {
  return {
    modelId: 'anthropic/claude-sonnet-4-5',
    system: ['You are Elysia.'],
    messages: [
      {
        role: LlmMessageRole.USER,
        content: [{ type: ContentBlockType.TEXT, text: '现在几点？' }],
      },
    ],
    signal: new AbortController().signal,
    ...overrides,
  }
}

afterEach(async () => {
  while (activeKernels.length > 0) {
    const kernel = activeKernels.pop()
    await kernel?.shutdown({ reason: ShutdownReason.MANUAL, exitCode: 0 })
  }
})

describe('AnthropicLlmProvider end-to-end streaming, dynamic secrets, retries, and cancellation', () => {
  it('streams split UTF-8 CRLF SSE chunks, dynamically resolves rotated secrets, and integrates with LlmService', async () => {
    const { kernel } = createSilentKernel()
    let configService!: MutableSecretConfigService
    await kernel
      .mountRootChild(RootChildGroup.CONTROL_PLANE, (ctx) => {
        configService = new MutableSecretConfigService(ctx, {
          'anthropic.apiKey': INITIAL_API_KEY,
        })
      })
      .await()

    const sleepDelays: number[] = []
    await kernel
      .mountRootChild(RootChildGroup.BUSINESS, LlmService, {
        defaultMaxRetries: 2,
        retryBaseDelayMs: 500,
        retryJitterRatio: 0,
        sleep: async (delayMs: number, signal: AbortSignal) => {
          signal.throwIfAborted()
          sleepDelays.push(delayMs)
        },
        random: () => 0,
      })
      .await()

    const capturedApiKeys: string[] = []
    const capturedUrls: string[] = []
    const capturedBetas: string[] = []
    let attempt = 0

    const mockFetch: FetchLike = async (input, init) => {
      attempt += 1
      const headers = (init?.headers ?? {}) as Record<string, string>
      capturedUrls.push(String(input))
      capturedApiKeys.push(headers['x-api-key'] ?? '')
      capturedBetas.push(headers['anthropic-beta'] ?? '')

      if (attempt === 1) {
        return new Response(
          JSON.stringify({
            type: 'error',
            error: {
              type: 'rate_limit_error',
              message: `Rate limited for ${INITIAL_API_KEY} Bearer ${ECHOED_BEARER_TOKEN}`,
            },
          }),
          {
            status: HTTP_STATUS_RATE_LIMITED,
            headers: { 'retry-after': String(RETRY_AFTER_SECONDS) },
          },
        )
      }
      if (attempt === 2) {
        return new Response(
          JSON.stringify({
            type: 'error',
            error: { type: 'overloaded_error', message: 'Anthropic overloaded' },
          }),
          { status: HTTP_STATUS_OVERLOADED },
        )
      }
      return createChunkedSseResponse(buildValidAnthropicSsePayload(), SMALL_CHUNK_BYTES)
    }

    const llm = kernel.root.get('llm', true) as LlmService
    const provider = new AnthropicLlmProvider({
      config: {
        baseUrl: 'https://api.deepseek.com/anthropic',
        apiKey: SECRET_PLACEHOLDER,
        anthropicVersion: '2023-06-01',
        defaultHeaders: { 'anthropic-beta': 'prompt-caching-2024-07-31' },
      },
      configService,
      fetchFn: mockFetch,
    })
    llm.registerProvider(provider)

    const firstResult = await llm.complete(createSampleRequest())
    expect(attempt).toBe(3)
    expect(sleepDelays).toEqual([RETRY_AFTER_MS, 1_000])
    expect(capturedUrls[0]).toBe('https://api.deepseek.com/anthropic/v1/messages')
    expect(capturedBetas[0]).toBe('prompt-caching-2024-07-31')
    expect(firstResult.finishReason).toBe(FinishReason.TOOL_USE)
    expect(firstResult.content).toEqual([
      { type: ContentBlockType.THINKING, thinking: '分析中文请求' },
      { type: ContentBlockType.TEXT, text: '你好世界！' },
      {
        type: ContentBlockType.TOOL_USE,
        id: 'toolu_abc',
        name: 'core.get_time',
        input: { tz: 'UTC' },
      },
    ])
    expect(firstResult.usage).toEqual({
      uncachedInput: INPUT_TOKENS,
      cacheRead: CACHE_READ_TOKENS,
      cacheWrite: CACHE_WRITE_TOKENS,
      output: OUTPUT_TOKENS,
      reasoning: 0,
    })

    // Rotate secret dynamically at runtime -> next request immediately sends rotated key.
    configService.setSecretValue('anthropic.apiKey', ROTATED_API_KEY)
    await llm.complete(createSampleRequest())
    expect(capturedApiKeys[0]).toBe(INITIAL_API_KEY)
    expect(capturedApiKeys[capturedApiKeys.length - 1]).toBe(ROTATED_API_KEY)
  })

  it('maps HTTP context overflow without retrying and redacts all secrets from errors and logs', async () => {
    const loggedEntries: string[] = []
    const mockFetch: FetchLike = async () => {
      return new Response(
        JSON.stringify({
          type: 'error',
          error: {
            type: 'invalid_request_error',
            message: `prompt is too long (key=${INITIAL_API_KEY} Bearer ${ECHOED_BEARER_TOKEN} url=${CREDENTIAL_PROXY_URL})`,
          },
        }),
        { status: HTTP_STATUS_BAD_REQUEST },
      )
    }

    const provider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: mockFetch,
      logger: {
        debug: (obj, msg) => loggedEntries.push(JSON.stringify({ obj, msg })),
        warn: (obj, msg) => loggedEntries.push(JSON.stringify({ obj, msg })),
        error: (obj, msg) => loggedEntries.push(JSON.stringify({ obj, msg })),
      },
    })

    let caught: unknown
    try {
      for await (const _chunk of provider.stream(createSampleRequest())) {
        // Expect error before first chunk.
      }
    } catch (error: unknown) {
      caught = error
    }

    expect(caught).toBeInstanceOf(ElysiaError)
    const elysiaErr = caught as ElysiaError
    expect(elysiaErr.code).toBe(LlmErrorCode.CONTEXT_OVERFLOW)
    expect(elysiaErr.retryable).toBe(false)
    expect(elysiaErr.message).not.toContain(INITIAL_API_KEY)
    expect(elysiaErr.message).not.toContain(ECHOED_BEARER_TOKEN)
    expect(elysiaErr.message).not.toContain('proxyPass654')

    const allLogs = loggedEntries.join('\n')
    expect(allLogs).not.toContain(INITIAL_API_KEY)
    expect(allLogs).not.toContain(ECHOED_BEARER_TOKEN)
    expect(allLogs).not.toContain('proxyPass654')
  })

  it('aborts stalled streams immediately on AbortSignal and cancels/releases the underlying reader', async () => {
    let isReaderCancelled = false
    const firstFrame =
      'event: message_start\ndata: {"type":"message_start","message":{"id":"m1","model":"claude-sonnet-4-5"}}\n\n'
    const stalledBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(firstFrame))
      },
      cancel() {
        isReaderCancelled = true
      },
    })

    const provider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: async () =>
        new Response(stalledBody, {
          status: HTTP_STATUS_OK,
          headers: { 'content-type': 'text/event-stream' },
        }),
    })

    const abortController = new AbortController()
    const iterator = provider
      .stream(createSampleRequest({ signal: abortController.signal }))
      [Symbol.asyncIterator]()

    const firstChunk = await iterator.next()
    expect(firstChunk.value).toEqual({
      type: 'message_start',
      model: 'claude-sonnet-4-5',
      requestId: 'm1',
    })

    const stalledNextPromise = iterator.next()
    abortController.abort(new Error('user-stopped-generation'))

    await expect(stalledNextPromise).rejects.toThrow('user-stopped-generation')
    expect(isReaderCancelled).toBe(true)
  })

  it('rejects premature EOF before message_stop, enforces SSE buffer limits, and cleans up plugin via ctx.effect', async () => {
    const truncatedSse =
      'event: message_start\ndata: {"type":"message_start","message":{"id":"m2","model":"claude-sonnet-4-5"}}\n\n'
    const truncatedProvider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: async () => createChunkedSseResponse(truncatedSse),
    })

    await expect(async () => {
      for await (const _chunk of truncatedProvider.stream(createSampleRequest())) {
        // Consume until EOF error.
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: true,
    })

    // SSE buffer overflow & NaN maxBufferBytes checks.
    const oversizedBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(`data: ${'X'.repeat(128)}\n\n`))
        controller.close()
      },
    })
    await expect(async () => {
      for await (const _frame of parseSseStream(oversizedBody, {
        signal: new AbortController().signal,
        maxBufferBytes: SMALL_SSE_BUFFER_BYTES,
      })) {
        // Expect overflow rejection.
      }
    }).rejects.toMatchObject({ code: LlmErrorCode.UPSTREAM_ERROR })

    const emptyBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.close()
      },
    })
    await expect(async () => {
      for await (const _frame of parseSseStream(emptyBody, {
        signal: new AbortController().signal,
        maxBufferBytes: Number.NaN,
      })) {
        // Expect invalid maxBufferBytes rejection.
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })

    // Plugin lifecycle: mount anthropicLlmPlugin with inject: ['llm', 'config'] and verify auto-unregister on unload.
    const { kernel } = createSilentKernel()
    await kernel
      .mountRootChild(RootChildGroup.CONTROL_PLANE, (ctx) => {
        new MutableSecretConfigService(ctx, { 'anthropic.apiKey': INITIAL_API_KEY })
      })
      .await()
    await kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, {}).await()

    const pluginFiber = kernel.mountRootChild(RootChildGroup.BUSINESS, anthropicLlmPlugin, {
      apiKeySecretKey: 'anthropic.apiKey',
      models: ['claude-sonnet-4-5'],
    })
    await pluginFiber.await()

    const llm = kernel.root.get('llm', true) as LlmService
    expect(llm.getModelInfo('anthropic/claude-sonnet-4-5')?.providerId).toBe('anthropic')

    await pluginFiber.dispose()
    expect(llm.getModelInfo('anthropic/claude-sonnet-4-5')).toBeUndefined()
  })

  it('redacts secrets on pre-aborted signals, handles 413/401 non-retryable statuses, and resolves env placeholders', async () => {
    let fetchCalls = 0
    const preAbortedController = new AbortController()
    preAbortedController.abort(new Error(`cancelled with ${INITIAL_API_KEY}`))

    const preAbortedProvider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: async () => {
        fetchCalls += 1
        return createChunkedSseResponse(buildValidAnthropicSsePayload())
      },
    })

    let preAbortErr: unknown
    try {
      for await (const _chunk of preAbortedProvider.stream(
        createSampleRequest({ signal: preAbortedController.signal }),
      )) {
        // Expect immediate abort before fetch.
      }
    } catch (error: unknown) {
      preAbortErr = error
    }
    expect(fetchCalls).toBe(0)
    expect(preAbortErr).toBeInstanceOf(Error)
    expect((preAbortErr as Error).message).not.toContain(INITIAL_API_KEY)

    // HTTP 413 always maps to non-retryable CONTEXT_OVERFLOW even with generic proxy body.
    const payloadTooLargeProvider = new AnthropicLlmProvider({
      config: { apiKey: ENV_PLACEHOLDER },
      env: { ANTHROPIC_API_KEY: ROTATED_API_KEY },
      fetchFn: async (_input, init) => {
        const headers = (init?.headers ?? {}) as Record<string, string>
        expect(headers['x-api-key']).toBe(ROTATED_API_KEY)
        return new Response('Request Entity Too Large', { status: HTTP_STATUS_PAYLOAD_TOO_LARGE })
      },
    })
    await expect(async () => {
      for await (const _chunk of payloadTooLargeProvider.stream(createSampleRequest())) {
        // Expect 413 error.
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.CONTEXT_OVERFLOW,
      httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
      retryable: false,
    })

    // HTTP 401 maps to non-retryable UPSTREAM_ERROR; unresolved API key throws deterministically.
    const unauthorizedProvider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: async () =>
        new Response(
          JSON.stringify({
            type: 'error',
            error: { type: 'authentication_error', message: 'invalid x-api-key' },
          }),
          { status: HTTP_STATUS_UNAUTHORIZED },
        ),
    })
    await expect(async () => {
      for await (const _chunk of unauthorizedProvider.stream(createSampleRequest())) {
        // Expect 401 error.
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_UNAUTHORIZED,
      retryable: false,
    })

    const missingKeyProvider = new AnthropicLlmProvider({
      config: { apiKeySecretKey: 'missing.key' },
      fetchFn: async () => createChunkedSseResponse(buildValidAnthropicSsePayload()),
    })
    await expect(async () => {
      for await (const _chunk of missingKeyProvider.stream(createSampleRequest())) {
        // Expect missing key error.
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      retryable: false,
    })
  })

  it('preserves event across empty chunk between CR/LF, enforces maxBufferBytes on event/comment lines, and never hangs on stalled cancel()', async () => {
    const encoder = new TextEncoder()
    const splitCrEmptyLfBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode('event: message_start\r'))
        controller.enqueue(new Uint8Array(0))
        controller.enqueue(encoder.encode('\ndata: {"type":"message_start"}\r\n\r\n'))
        controller.close()
      },
    })
    const parsedFrames: Array<{ event: string | undefined; data: string }> = []
    for await (const frame of parseSseStream(splitCrEmptyLfBody, {
      signal: new AbortController().signal,
    })) {
      parsedFrames.push(frame)
    }
    expect(parsedFrames).toEqual([{ event: 'message_start', data: '{"type":"message_start"}' }])

    // Single-chunk oversized event: line and comment line must both enforce maxBufferBytes.
    const oversizedEventBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode(`event: ${'x'.repeat(200)}\ndata: ok\n\n`))
        controller.close()
      },
    })
    await expect(async () => {
      for await (const _frame of parseSseStream(oversizedEventBody, {
        signal: new AbortController().signal,
        maxBufferBytes: SMALL_SSE_BUFFER_BYTES,
      })) {
        // Expect overflow error on oversized event line.
      }
    }).rejects.toMatchObject({ code: LlmErrorCode.UPSTREAM_ERROR })

    const oversizedCommentBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(encoder.encode(`:${'c'.repeat(200)}\ndata: ok\n\n`))
        controller.close()
      },
    })
    await expect(async () => {
      for await (const _frame of parseSseStream(oversizedCommentBody, {
        signal: new AbortController().signal,
        maxBufferBytes: SMALL_SSE_BUFFER_BYTES,
      })) {
        // Expect overflow error on oversized comment line.
      }
    }).rejects.toMatchObject({ code: LlmErrorCode.UPSTREAM_ERROR })

    // Never hang when both pull() and cancel() return unresolved promises on AbortSignal.
    let isSseCancelInvoked = false
    const hangingSseBody = new ReadableStream<Uint8Array>({
      pull() {
        return new Promise<void>(() => {})
      },
      cancel() {
        isSseCancelInvoked = true
        return new Promise<void>(() => {})
      },
    })
    const sseAbort = new AbortController()
    const ssePromise = (async () => {
      for await (const _frame of parseSseStream(hangingSseBody, { signal: sseAbort.signal })) {
        // Expect immediate abort without hanging on cancel().
      }
    })()
    sseAbort.abort(new Error('sse-abort-with-hanging-cancel'))
    await expect(ssePromise).rejects.toThrow('sse-abort-with-hanging-cancel')
    expect(isSseCancelInvoked).toBe(true)

    let isErrorBodyCancelInvoked = false
    const hangingErrorBody = new ReadableStream<Uint8Array>({
      pull() {
        return new Promise<void>(() => {})
      },
      cancel() {
        isErrorBodyCancelInvoked = true
        return new Promise<void>(() => {})
      },
    })
    const httpErrorAbort = new AbortController()
    const provider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: async () => new Response(hangingErrorBody, { status: HTTP_STATUS_BAD_GATEWAY }),
    })
    const errorStreamPromise = (async () => {
      for await (const _chunk of provider.stream(
        createSampleRequest({ signal: httpErrorAbort.signal }),
      )) {
        // Expect immediate abort while reading stalled error body.
      }
    })()
    setTimeout(() => {
      httpErrorAbort.abort(new Error('error-body-abort-with-hanging-cancel'))
    }, 10)
    await expect(errorStreamPromise).rejects.toThrow('error-body-abort-with-hanging-cancel')
    expect(isErrorBodyCancelInvoked).toBe(true)
  })

  it('preserves thinking signature_delta and redacted_thinking end-to-end across TurnMachine multi-step tool round-trip and LlmService.complete()', async () => {
    const { kernel } = createSilentKernel()
    await kernel
      .mountRootChild(RootChildGroup.CONTROL_PLANE, (ctx) => {
        new MutableSecretConfigService(ctx, { 'anthropic.apiKey': INITIAL_API_KEY })
      })
      .await()
    await kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, {}).await()

    const step1Frames: ReadonlyArray<readonly [string, unknown]> = [
      [
        'message_start',
        {
          type: 'message_start',
          message: { id: 'msg_turn_1', model: 'claude-sonnet-4-5', usage: { input_tokens: 120 } },
        },
      ],
      [
        'content_block_start',
        {
          type: 'content_block_start',
          index: 0,
          content_block: { type: 'thinking', thinking: '' },
        },
      ],
      [
        'content_block_delta',
        {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'thinking_delta', thinking: 'Need UTC clock.' },
        },
      ],
      [
        'content_block_delta',
        {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'signature_delta', signature: 'sig_turn_alpha_' },
        },
      ],
      [
        'content_block_delta',
        {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'signature_delta', signature: 'beta_99' },
        },
      ],
      ['content_block_stop', { type: 'content_block_stop', index: 0 }],
      [
        'content_block_start',
        {
          type: 'content_block_start',
          index: 1,
          content_block: {
            type: 'redacted_thinking',
            data: 'EqoBCgIYAhIM_redacted_turn_payload',
          },
        },
      ],
      ['content_block_stop', { type: 'content_block_stop', index: 1 }],
      [
        'content_block_start',
        {
          type: 'content_block_start',
          index: 2,
          content_block: {
            type: 'tool_use',
            id: 'toolu_clock_1',
            name: 'core.get_time',
            input: {},
          },
        },
      ],
      [
        'content_block_delta',
        {
          type: 'content_block_delta',
          index: 2,
          delta: { type: 'input_json_delta', partial_json: '{"tz":"UTC"}' },
        },
      ],
      ['content_block_stop', { type: 'content_block_stop', index: 2 }],
      [
        'message_delta',
        {
          type: 'message_delta',
          delta: { stop_reason: 'tool_use' },
          usage: { output_tokens: 45 },
        },
      ],
      ['message_stop', { type: 'message_stop' }],
    ]
    const step2Frames: ReadonlyArray<readonly [string, unknown]> = [
      [
        'message_start',
        {
          type: 'message_start',
          message: { id: 'msg_turn_2', model: 'claude-sonnet-4-5', usage: { input_tokens: 180 } },
        },
      ],
      [
        'content_block_start',
        { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
      ],
      [
        'content_block_delta',
        {
          type: 'content_block_delta',
          index: 0,
          delta: { type: 'text_delta', text: 'Current UTC time is 2026-12-10T00:00:00Z.' },
        },
      ],
      ['content_block_stop', { type: 'content_block_stop', index: 0 }],
      [
        'message_delta',
        {
          type: 'message_delta',
          delta: { stop_reason: 'end_turn' },
          usage: { output_tokens: 20 },
        },
      ],
      ['message_stop', { type: 'message_stop' }],
    ]
    const encodeFrames = (frames: ReadonlyArray<readonly [string, unknown]>): string =>
      frames
        .map(([eventName, payload]) => `event: ${eventName}\ndata: ${JSON.stringify(payload)}\n\n`)
        .join('')

    const capturedRequestBodies: Array<Record<string, unknown>> = []
    let fetchCount = 0
    const provider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY },
      fetchFn: async (_input, init) => {
        fetchCount += 1
        capturedRequestBodies.push(
          JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>,
        )
        // Call 1: LlmService.complete(); Call 2: TurnMachine step 1; Call 3: TurnMachine step 2.
        const sse = fetchCount <= 2 ? encodeFrames(step1Frames) : encodeFrames(step2Frames)
        return createChunkedSseResponse(sse, SMALL_CHUNK_BYTES)
      },
    })

    const llm = kernel.root.get('llm', true) as LlmService
    llm.registerProvider(provider)

    // 1) Verify LlmService.complete() preserves both signature and redactedData.
    const directComplete = await llm.complete(createSampleRequest())
    expect(directComplete.content).toEqual([
      {
        type: ContentBlockType.THINKING,
        thinking: 'Need UTC clock.',
        signature: 'sig_turn_alpha_beta_99',
      },
      {
        type: ContentBlockType.THINKING,
        thinking: '',
        redactedData: 'EqoBCgIYAhIM_redacted_turn_payload',
      },
      {
        type: ContentBlockType.TOOL_USE,
        id: 'toolu_clock_1',
        name: 'core.get_time',
        input: { tz: 'UTC' },
      },
    ])

    // 2) Verify TurnMachine commits signed + redacted thinking blocks and replays them identically in step 2.
    const storedEvents: AgentEventRecord[] = []
    let nextSeq = 1
    const pushEvent = (input: AppendEventInput): AgentEventRecord => {
      const record: AgentEventRecord = {
        sessionId: input.sessionId,
        seq: nextSeq,
        turnId: input.turnId,
        stepId: input.stepId ?? null,
        type: input.type,
        surface: input.surface ?? 'append',
        ignorable: input.ignorable ?? 0,
        payload: input.payload,
        createdAt: input.createdAt ?? Date.now(),
      }
      nextSeq += 1
      storedEvents.push(record)
      return record
    }
    const stubAppender = {
      isClosed: false,
      append: async (input: AppendEventInput) => pushEvent(input),
      appendBatchInSession: async (_sessionId: string, inputs: readonly AppendEventInput[]) =>
        inputs.map((item) => pushEvent(item)),
      loadEventsFromLatestReplace: async () => [...storedEvents],
      addSessionTokenUsage: async () => {},
    } as unknown as EventAppender
    const stubInbox = {
      listPending: async () => ({ steer: [], followup: [] }),
      dequeueAllSteer: async () => [],
    } as unknown as DurableInbox
    const registry = createToolRegistry()
    registry.register({
      name: 'core.get_time',
      description: 'Read current UTC clock',
      inputSchema: z.object({ tz: z.string() }),
      riskLevel: ToolRiskLevel.LOW,
      requiredCapabilities: [],
      needsApproval: ToolApprovalPolicy.NEVER,
      readOnly: true,
      destructive: false,
      concurrencySafe: true,
      execute: async () => ({
        ok: true,
        content: [{ type: ContentBlockType.TEXT, text: '2026-12-10T00:00:00Z' }],
      }),
    })
    const stubPipeline: StreamingToolPipelineExecutor = {
      executeCall: async (call) => ({
        toolCallId: call.toolCallId,
        toolName: call.toolName,
        result: {
          ok: true,
          content: [{ type: ContentBlockType.TEXT, text: '2026-12-10T00:00:00Z' }],
        },
        shouldStopTurn: false,
      }),
      executeBatch: async (calls) =>
        calls.map((call) => ({
          toolCallId: call.toolCallId,
          toolName: call.toolName,
          result: {
            ok: true,
            content: [{ type: ContentBlockType.TEXT, text: '2026-12-10T00:00:00Z' }],
          },
          shouldStopTurn: false,
        })),
    }

    const machine = new TurnMachine({
      ctx: kernel.root,
      llm,
      appender: stubAppender,
      inbox: stubInbox,
      registry,
      pipeline: stubPipeline,
      promptComposer: new PromptComposer(),
      config: AgentLoopConfigSchema.parse({ enableStreamingToolPrefetch: false }),
      sessionId: 'sess_thinking_rt',
      turnId: 'turn_thinking_rt',
      modelId: 'anthropic/claude-sonnet-4-5',
      initialContent: [{ type: ContentBlockType.TEXT, text: 'What time is it in UTC?' }],
      principal: { userId: 'u_test', displayName: 'Tester', role: 'member', isAdmin: false },
      signal: new AbortController().signal,
    })

    const outcome = await machine.run()
    expect(outcome.finalPhase).toBe(TurnPhase.COMPLETED)
    expect(outcome.stepCount).toBe(2)
    expect(outcome.finalText).toBe('Current UTC time is 2026-12-10T00:00:00Z.')

    // Step 2 outbound payload (3rd fetch call) must replay exact thinking signature and redacted_thinking before tool_use.
    const step2Payload = capturedRequestBodies[2]
    const replayedMessages = step2Payload?.messages as Array<{
      readonly role: string
      readonly content: readonly Record<string, unknown>[]
    }>
    expect(replayedMessages[1]).toEqual({
      role: 'assistant',
      content: [
        {
          type: 'thinking',
          thinking: 'Need UTC clock.',
          signature: 'sig_turn_alpha_beta_99',
        },
        {
          type: 'redacted_thinking',
          data: 'EqoBCgIYAhIM_redacted_turn_payload',
        },
        {
          type: 'tool_use',
          id: 'toolu_clock_1',
          name: 'core.get_time',
          input: { tz: 'UTC' },
        },
      ],
    })
  })

  it('breaks out of SSE loop and cancels reader immediately on message_stop without waiting for keep-alive EOF', async () => {
    let isReaderCanceled = false
    const ssePayload = [
      'event: message_start\ndata: {"type":"message_start","message":{"id":"msg_ka","model":"claude-sonnet-4-5"}}\n\n',
      'event: content_block_start\ndata: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}\n\n',
      'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Done."}}\n\n',
      'event: content_block_stop\ndata: {"type":"content_block_stop","index":0}\n\n',
      'event: message_delta\ndata: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}\n\n',
      'event: message_stop\ndata: {"type":"message_stop"}\n\n',
    ].join('')

    // Keep-alive stream: delivers message_stop then leaves socket open forever unless cancelled.
    const keepAliveBody = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(ssePayload))
      },
      cancel() {
        isReaderCanceled = true
      },
    })

    const provider = new AnthropicLlmProvider({
      config: { apiKey: INITIAL_API_KEY, requestTimeoutMs: 1_000 },
      fetchFn: async () =>
        new Response(keepAliveBody, {
          status: HTTP_STATUS_OK,
          headers: { 'content-type': 'text/event-stream' },
        }),
    })

    const startedAt = Date.now()
    const receivedChunks: LlmStreamChunk[] = []
    for await (const chunk of provider.stream(createSampleRequest())) {
      receivedChunks.push(chunk)
    }

    expect(Date.now() - startedAt).toBeLessThan(500)
    expect(receivedChunks.at(-1)).toEqual({
      type: 'message_stop',
      finishReason: FinishReason.STOP,
    })
    expect(isReaderCanceled).toBe(true)
  })
})
