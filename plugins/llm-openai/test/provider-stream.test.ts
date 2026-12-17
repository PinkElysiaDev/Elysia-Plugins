import {
  ContentBlockType,
  FinishReason,
  LlmErrorCode,
  LlmMessageRole,
  LlmService,
  type LlmStreamChunk,
} from '@elysia-ai/agent'
import {
  type ConfigService,
  type Context,
  createKernel,
  ElysiaError,
  type KernelHandle,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import { afterEach, describe, expect, it } from 'vitest'
import {
  createLlmOpenAIPlugin,
  createOpenAIProvider,
  type OpenAIFetchFn,
  OpenAIWireApi,
} from '../src/index.ts'

const ENCODER = new TextEncoder()
const HTTP_STATUS_OK = 200
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_ABORTED = 499
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_GATEWAY_TIMEOUT = 504
const FIXED_NOW_MS = Date.parse('2026-12-09T00:00:00.000Z')
const SHORT_TIMEOUT_MS = 60
const VIRTUAL_ROOT_DIR = '/virtual/llm-openai-test'

interface CapturedFetchCall {
  readonly url: string
  readonly headers: Readonly<Record<string, string>>
  readonly body: Readonly<Record<string, unknown>>
}

class StubConfigService extends Service {
  static readonly provide = 'config' as const

  private readonly secrets = new Map<string, string>()

  constructor(ctx: Context, initialSecrets?: Record<string, string>) {
    super(ctx, StubConfigService.provide)
    if (initialSecrets) {
      for (const [key, value] of Object.entries(initialSecrets)) {
        this.secrets.set(key, value)
      }
    }
  }

  getSecret(key: string): string | undefined {
    return this.secrets.get(key)
  }

  setSecret(key: string, value: string): void {
    this.secrets.set(key, value)
  }

  listSecretKeys(): readonly string[] {
    return [...this.secrets.keys()]
  }
}

function createSseResponse(chunks: readonly string[], status = HTTP_STATUS_OK): Response {
  let cursor = 0
  const body = new ReadableStream<Uint8Array>({
    pull(controller) {
      const next = chunks[cursor]
      if (next === undefined) {
        controller.close()
        return
      }
      cursor += 1
      controller.enqueue(ENCODER.encode(next))
    },
  })
  return new Response(body, {
    status,
    headers: { 'content-type': 'text/event-stream; charset=utf-8' },
  })
}

function formatSseEvent(eventName: string | null, data: string): string {
  return eventName !== null ? `event: ${eventName}\ndata: ${data}\n\n` : `data: ${data}\n\n`
}

function captureRequest(input: string | URL, init?: RequestInit): CapturedFetchCall {
  const headerEntries: Record<string, string> = {}
  const rawHeaders = init?.headers
  if (rawHeaders instanceof Headers) {
    rawHeaders.forEach((value, key) => {
      headerEntries[key.toLowerCase()] = value
    })
  } else if (rawHeaders && !Array.isArray(rawHeaders)) {
    for (const [key, value] of Object.entries(rawHeaders)) {
      headerEntries[key.toLowerCase()] = String(value)
    }
  }
  const parsedBody =
    typeof init?.body === 'string' ? (JSON.parse(init.body) as Record<string, unknown>) : {}
  return { url: String(input), headers: headerEntries, body: parsedBody }
}

function createSimpleUserRequest(modelId: string, signal: AbortSignal) {
  return {
    modelId,
    system: ['System rules'],
    messages: [
      {
        role: LlmMessageRole.USER,
        content: [{ type: ContentBlockType.TEXT, text: 'Hello' }],
      },
    ],
    signal,
  } as const
}

describe('@elysia-ai/plugin-llm-openai end-to-end streaming, secrets, errors & lifecycle', () => {
  const activeKernels: KernelHandle[] = []

  afterEach(async () => {
    while (activeKernels.length > 0) {
      const kernel = activeKernels.pop()
      if (kernel) await kernel.shutdown()
    }
  })

  async function mountKernelWithLlm(
    initialSecrets?: Record<string, string>,
    sleepDelays?: number[],
  ) {
    const kernel = createKernel({
      rootDir: VIRTUAL_ROOT_DIR,
      logDestination: { write() {} },
    })
    activeKernels.push(kernel)
    const { root } = kernel
    const configFiber = kernel.mountRootChild(
      RootChildGroup.CONTROL_PLANE,
      StubConfigService,
      initialSecrets,
    )
    await configFiber
    const llmFiber = kernel.mountRootChild(RootChildGroup.BUSINESS, LlmService, {
      defaultMaxRetries: 2,
      retryBaseDelayMs: 50,
      sleep: async (delayMs: number, signal: AbortSignal) => {
        signal.throwIfAborted()
        sleepDelays?.push(delayMs)
      },
      now: () => FIXED_NOW_MS,
      random: () => 0,
    })
    await llmFiber
    const configSvc = root.get('config', true) as unknown as ConfigService & StubConfigService
    return { kernel, root, configSvc }
  }

  it('streams OpenAI Responses API through ctx.llm.complete() with tool JSON assembly and 4-bucket usage', async () => {
    const { root } = await mountKernelWithLlm({ openai_live: 'sk-resp-secret-001' })
    const captured: CapturedFetchCall[] = []
    const fetchFn: OpenAIFetchFn = async (input, init) => {
      captured.push(captureRequest(input, init))
      return createSseResponse([
        formatSseEvent(
          'response.created',
          JSON.stringify({ type: 'response.created', response: { id: 'resp_e2e' } }),
        ),
        formatSseEvent(
          'response.reasoning_summary_text.delta',
          JSON.stringify({ type: 'response.reasoning_summary_text.delta', delta: 'Thinking... ' }),
        ),
        formatSseEvent(
          'response.reasoning_summary_text.done',
          JSON.stringify({ type: 'response.reasoning_summary_text.done' }),
        ),
        formatSseEvent(
          'response.output_text.delta',
          JSON.stringify({ type: 'response.output_text.delta', delta: 'Checking weather.' }),
        ),
        formatSseEvent(
          'response.output_text.done',
          JSON.stringify({ type: 'response.output_text.done' }),
        ),
        formatSseEvent(
          'response.output_item.added',
          JSON.stringify({
            type: 'response.output_item.added',
            output_index: 0,
            item: { id: 'fc_9', type: 'function_call', call_id: 'call_9', name: 'get_weather' },
          }),
        ),
        formatSseEvent(
          'response.function_call_arguments.delta',
          JSON.stringify({
            type: 'response.function_call_arguments.delta',
            item_id: 'fc_9',
            delta: '{"city":"To',
          }),
        ),
        formatSseEvent(
          'response.function_call_arguments.delta',
          JSON.stringify({
            type: 'response.function_call_arguments.delta',
            item_id: 'fc_9',
            delta: 'kyo","units":"metric"}',
          }),
        ),
        formatSseEvent(
          'response.function_call_arguments.done',
          JSON.stringify({ type: 'response.function_call_arguments.done', item_id: 'fc_9' }),
        ),
        formatSseEvent(
          'response.completed',
          JSON.stringify({
            type: 'response.completed',
            response: {
              id: 'resp_e2e',
              usage: {
                input_tokens: 900,
                input_tokens_details: { cached_tokens: 300 },
                output_tokens: 250,
                output_tokens_details: { reasoning_tokens: 100 },
              },
            },
          }),
        ),
      ])
    }

    const plugin = createLlmOpenAIPlugin({ fetchFn, now: () => FIXED_NOW_MS })
    const fiber = root.plugin(plugin, {
      apiKey: `\${secret:openai_live}`,
      wireApi: OpenAIWireApi.RESPONSES,
      organization: 'org-elysia',
      project: 'proj-core',
      models: ['gpt-5'],
    })
    await fiber

    const result = await root.llm.complete(
      createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
    )

    expect(captured).toHaveLength(1)
    expect(captured[0]?.url).toBe('https://api.openai.com/v1/responses')
    expect(captured[0]?.headers.authorization).toBe('Bearer sk-resp-secret-001')
    expect(captured[0]?.headers['openai-organization']).toBe('org-elysia')
    expect(captured[0]?.headers['openai-project']).toBe('proj-core')
    expect(result.finishReason).toBe(FinishReason.TOOL_USE)
    expect(result.content).toEqual([
      { type: ContentBlockType.THINKING, thinking: 'Thinking... ' },
      { type: ContentBlockType.TEXT, text: 'Checking weather.' },
      {
        type: ContentBlockType.TOOL_USE,
        id: 'call_9',
        name: 'get_weather',
        input: { city: 'Tokyo', units: 'metric' },
      },
    ])
    expect(result.usage).toEqual({
      uncachedInput: 600,
      cacheRead: 300,
      cacheWrite: 0,
      output: 150,
      reasoning: 100,
    })
  })

  it('supports Chat Completions & unauthenticated Ollama gateways alongside official OpenAI (reusable)', async () => {
    const { root } = await mountKernelWithLlm({ openai_live: 'sk-main-001' })
    const captured: CapturedFetchCall[] = []
    const fetchFn: OpenAIFetchFn = async (input, init) => {
      captured.push(captureRequest(input, init))
      return createSseResponse([
        formatSseEvent(
          null,
          JSON.stringify({
            id: 'ollama_1',
            choices: [
              {
                index: 0,
                delta: {
                  tool_calls: [
                    { index: 0, id: 'call_o1', function: { name: 'calc', arguments: '{"x":' } },
                  ],
                },
                finish_reason: null,
              },
            ],
          }),
        ),
        formatSseEvent(
          null,
          JSON.stringify({
            id: 'ollama_1',
            choices: [
              {
                index: 0,
                delta: { tool_calls: [{ index: 0, function: { arguments: '42}' } }] },
                finish_reason: 'tool_calls',
              },
            ],
          }),
        ),
        formatSseEvent(
          null,
          JSON.stringify({
            id: 'ollama_1',
            choices: [],
            usage: { prompt_tokens: 40, completion_tokens: 15 },
          }),
        ),
        formatSseEvent(null, '[DONE]'),
      ])
    }

    const plugin = createLlmOpenAIPlugin({ fetchFn })
    await root.plugin(plugin, {
      providerId: 'openai',
      apiKey: `\${secret:openai_live}`,
      models: ['gpt-5'],
    })
    await root.plugin(plugin, {
      providerId: 'ollama',
      displayName: 'Local Ollama',
      baseUrl: 'http://127.0.0.1:11434/v1',
      wireApi: OpenAIWireApi.CHAT_COMPLETIONS,
      models: ['qwen2.5:14b'],
      includeStreamUsageOption: false,
      defaultHeaders: { 'Content-Type': 'text/plain', 'X-Gateway': 'local' },
    })

    expect(root.llm.listModels().map((item) => item.id)).toEqual([
      'openai/gpt-5',
      'ollama/qwen2.5:14b',
    ])

    const result = await root.llm.complete(
      createSimpleUserRequest('ollama/qwen2.5:14b', new AbortController().signal),
    )
    expect(captured).toHaveLength(1)
    expect(captured[0]?.url).toBe('http://127.0.0.1:11434/v1/chat/completions')
    expect(captured[0]?.headers.authorization).toBeUndefined()
    expect(captured[0]?.headers['content-type']).toBe('application/json')
    expect(captured[0]?.headers['x-gateway']).toBe('local')
    expect(captured[0]?.body.stream_options).toBeUndefined()
    expect(result.content).toEqual([
      { type: ContentBlockType.TOOL_USE, id: 'call_o1', name: 'calc', input: { x: 42 } },
    ])
    expect(result.usage).toEqual({
      uncachedInput: 40,
      cacheRead: 0,
      cacheWrite: 0,
      output: 15,
      reasoning: 0,
    })
  })

  it('dynamically rotates secrets via ctx.config.getSecret() and redacts all secrets from errors', async () => {
    const { root, configSvc } = await mountKernelWithLlm({ openai_rot: 'sk-secret-v1-alpha' })
    const seenAuthHeaders: string[] = []
    let shouldFailNext = false
    const customHeaderSecret = 'custom-proxy-token-999'
    const baseUrlPassword = 'proxy-pass-777'

    const fetchFn: OpenAIFetchFn = async (_input, init) => {
      const reqInfo = captureRequest('https://example.com', init)
      seenAuthHeaders.push(reqInfo.headers.authorization ?? '')
      if (shouldFailNext) {
        return new Response(
          JSON.stringify({
            error: {
              message: `Auth failed for ${reqInfo.headers.authorization} with ${customHeaderSecret} and ${baseUrlPassword}`,
            },
          }),
          { status: HTTP_STATUS_UNAUTHORIZED, headers: { 'content-type': 'application/json' } },
        )
      }
      return createSseResponse([
        formatSseEvent(
          'response.output_text.delta',
          JSON.stringify({ type: 'response.output_text.delta', delta: 'ok' }),
        ),
        formatSseEvent(
          'response.completed',
          JSON.stringify({ type: 'response.completed', response: { id: 'resp_rot' } }),
        ),
      ])
    }

    const plugin = createLlmOpenAIPlugin({ fetchFn })
    await root.plugin(plugin, {
      apiKey: `\${secret:openai_rot}`,
      baseUrl: `https://svc:${baseUrlPassword}@api.openai.com/v1`,
      defaultHeaders: { 'X-Api-Key': customHeaderSecret },
      models: ['gpt-5'],
    })

    await root.llm.complete(createSimpleUserRequest('openai/gpt-5', new AbortController().signal))
    configSvc.setSecret('openai_rot', 'sk-secret-v2-beta')
    await root.llm.complete(createSimpleUserRequest('openai/gpt-5', new AbortController().signal))

    expect(seenAuthHeaders).toEqual(['Bearer sk-secret-v1-alpha', 'Bearer sk-secret-v2-beta'])

    shouldFailNext = true
    let caughtError: unknown
    try {
      await root.llm.complete(createSimpleUserRequest('openai/gpt-5', new AbortController().signal))
    } catch (error: unknown) {
      caughtError = error
    }
    expect(ElysiaError.is(caughtError)).toBe(true)
    const err = caughtError as ElysiaError
    expect(err.httpStatus).toBe(HTTP_STATUS_UNAUTHORIZED)
    const serialized = `${err.message} ${JSON.stringify(err.details ?? {})}`
    expect(serialized).not.toContain('sk-secret-v2-beta')
    expect(serialized).not.toContain(customHeaderSecret)
    expect(serialized).not.toContain(baseUrlPassword)
  })

  it('parses Retry-After on HTTP 429 for LlmService backoff and classifies context overflow non-retryably', async () => {
    const sleepDelays: number[] = []
    const { root } = await mountKernelWithLlm({ openai_k: 'sk-retry-test' }, sleepDelays)
    let attempt = 0

    const fetchFn: OpenAIFetchFn = async () => {
      attempt += 1
      if (attempt === 1) {
        return new Response(JSON.stringify({ error: { message: 'Rate limit exceeded' } }), {
          status: HTTP_STATUS_RATE_LIMITED,
          headers: { 'retry-after': '2', 'content-type': 'application/json' },
        })
      }
      if (attempt === 2) {
        return new Response(JSON.stringify({ error: { message: 'Still busy' } }), {
          status: HTTP_STATUS_RATE_LIMITED,
          headers: {
            'retry-after': new Date(FIXED_NOW_MS + 3000).toUTCString(),
            'content-type': 'application/json',
          },
        })
      }
      return createSseResponse([
        formatSseEvent(
          'response.output_text.delta',
          JSON.stringify({ type: 'response.output_text.delta', delta: 'Recovered!' }),
        ),
        formatSseEvent(
          'response.completed',
          JSON.stringify({ type: 'response.completed', response: { id: 'resp_ok' } }),
        ),
      ])
    }

    await root.plugin(createLlmOpenAIPlugin({ fetchFn, now: () => FIXED_NOW_MS }), {
      apiKey: `\${secret:openai_k}`,
      models: ['gpt-5'],
    })

    const recovered = await root.llm.complete(
      createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
    )
    expect(attempt).toBe(3)
    expect(sleepDelays).toEqual([2000, 3000])
    expect(recovered.content).toEqual([{ type: ContentBlockType.TEXT, text: 'Recovered!' }])

    let overflowCalls = 0
    const overflowProvider = createOpenAIProvider({
      config: { providerId: 'overflow', apiKey: 'sk-ovf', models: ['gpt-5'] },
      fetchFn: async () => {
        overflowCalls += 1
        return new Response(
          JSON.stringify({
            error: { code: 'context_length_exceeded', message: 'Too many tokens sk-ovf' },
          }),
          { status: HTTP_STATUS_BAD_REQUEST, headers: { 'content-type': 'application/json' } },
        )
      },
    })
    root.llm.registerProvider(overflowProvider)

    let overflowErr: unknown
    try {
      await root.llm.complete(
        createSimpleUserRequest('overflow/gpt-5', new AbortController().signal),
      )
    } catch (error: unknown) {
      overflowErr = error
    }
    expect(overflowCalls).toBe(1)
    expect(overflowErr).toMatchObject({
      code: LlmErrorCode.CONTEXT_OVERFLOW,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
    })
    expect((overflowErr as ElysiaError).message).not.toContain('sk-ovf')

    let payloadTooLargeCalls = 0
    const tooLargeProvider = createOpenAIProvider({
      config: { providerId: 'toolarge', apiKey: 'sk-413-secret', models: ['gpt-5'] },
      fetchFn: async () => {
        payloadTooLargeCalls += 1
        return new Response('Payload too large for sk-413-secret', {
          status: HTTP_STATUS_PAYLOAD_TOO_LARGE,
          headers: { 'content-type': 'text/plain' },
        })
      },
    })
    root.llm.registerProvider(tooLargeProvider)

    let tooLargeErr: unknown
    try {
      await root.llm.complete(
        createSimpleUserRequest('toolarge/gpt-5', new AbortController().signal),
      )
    } catch (error: unknown) {
      tooLargeErr = error
    }
    expect(payloadTooLargeCalls).toBe(1)
    expect(tooLargeErr).toMatchObject({
      code: LlmErrorCode.CONTEXT_OVERFLOW,
      httpStatus: HTTP_STATUS_PAYLOAD_TOO_LARGE,
      retryable: false,
    })
    expect((tooLargeErr as ElysiaError).message).not.toContain('sk-413-secret')
  })

  it('aborts signal-ignoring streams deterministically, releases readers on break, and classifies timeout as retryable 504', async () => {
    let fetchInvocations = 0
    const literalSecret = 'sk-pre-literal-leak-check'
    const storeSecret = 'sk-pre-store-leak-check'
    const preAbortedController = new AbortController()
    preAbortedController.abort(new Error(`canceled with ${literalSecret} and ${storeSecret}`))
    const preAbortLiteralProvider = createOpenAIProvider({
      config: { apiKey: literalSecret },
      fetchFn: async () => {
        fetchInvocations += 1
        return createSseResponse([])
      },
    })
    let preLiteralErr: unknown
    try {
      for await (const _chunk of preAbortLiteralProvider.stream(
        createSimpleUserRequest('openai/gpt-5', preAbortedController.signal),
      )) {
        // unreachable
      }
    } catch (error: unknown) {
      preLiteralErr = error
    }
    expect(preLiteralErr).toMatchObject({
      code: LlmErrorCode.ABORTED,
      httpStatus: HTTP_STATUS_ABORTED,
      retryable: false,
    })
    expect((preLiteralErr as ElysiaError).message).not.toContain(literalSecret)

    const preAbortStoreProvider = createOpenAIProvider({
      config: { apiKey: `\${secret:openai_secret}` },
      getSecret: (key) => (key === 'openai_secret' ? storeSecret : undefined),
      fetchFn: async () => {
        fetchInvocations += 1
        return createSseResponse([])
      },
    })
    let preStoreErr: unknown
    try {
      for await (const _chunk of preAbortStoreProvider.stream(
        createSimpleUserRequest('openai/gpt-5', preAbortedController.signal),
      )) {
        // unreachable
      }
    } catch (error: unknown) {
      preStoreErr = error
    }
    expect(preStoreErr).toMatchObject({
      code: LlmErrorCode.ABORTED,
      httpStatus: HTTP_STATUS_ABORTED,
      retryable: false,
    })
    expect((preStoreErr as ElysiaError).message).not.toContain(storeSecret)

    const preAbortMissingSecretProvider = createOpenAIProvider({
      config: { apiKey: `\${secret:missing_secret}` },
      getSecret: () => undefined,
      fetchFn: async () => {
        fetchInvocations += 1
        return createSseResponse([])
      },
    })
    await expect(async () => {
      for await (const _chunk of preAbortMissingSecretProvider.stream(
        createSimpleUserRequest('openai/gpt-5', preAbortedController.signal),
      )) {
        // unreachable
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.ABORTED,
      httpStatus: HTTP_STATUS_ABORTED,
      retryable: false,
    })
    expect(fetchInvocations).toBe(0)

    let streamCanceledOnAbort = false
    const abortController = new AbortController()
    const abortProvider = createOpenAIProvider({
      config: { apiKey: 'sk-abort' },
      fetchFn: async () => {
        let emittedFirst = false
        const body = new ReadableStream<Uint8Array>({
          pull(controller) {
            if (!emittedFirst) {
              emittedFirst = true
              controller.enqueue(
                ENCODER.encode(
                  formatSseEvent(
                    'response.output_text.delta',
                    JSON.stringify({ type: 'response.output_text.delta', delta: 'hi' }),
                  ),
                ),
              )
              return
            }
            return new Promise(() => {})
          },
          cancel() {
            streamCanceledOnAbort = true
            return new Promise(() => {})
          },
        })
        return new Response(body, { status: HTTP_STATUS_OK })
      },
    })

    const receivedBeforeAbort: LlmStreamChunk[] = []
    await expect(async () => {
      for await (const chunk of abortProvider.stream(
        createSimpleUserRequest('openai/gpt-5', abortController.signal),
      )) {
        receivedBeforeAbort.push(chunk)
        if (chunk.type === 'text_delta') {
          abortController.abort(new Error('user stop'))
        }
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.ABORTED,
      httpStatus: HTTP_STATUS_ABORTED,
      retryable: false,
    })
    expect(receivedBeforeAbort.some((chunk) => chunk.type === 'text_delta')).toBe(true)
    expect(streamCanceledOnAbort).toBe(true)

    let streamCanceledOnBreak = false
    const breakProvider = createOpenAIProvider({
      config: { apiKey: 'sk-break' },
      fetchFn: async () => {
        const body = new ReadableStream<Uint8Array>({
          pull(controller) {
            controller.enqueue(
              ENCODER.encode(
                formatSseEvent(
                  'response.output_text.delta',
                  JSON.stringify({ type: 'response.output_text.delta', delta: 'chunk' }),
                ),
              ),
            )
          },
          cancel() {
            streamCanceledOnBreak = true
          },
        })
        return new Response(body, { status: HTTP_STATUS_OK })
      },
    })
    for await (const chunk of breakProvider.stream(
      createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
    )) {
      if (chunk.type === 'text_delta') break
    }
    expect(streamCanceledOnBreak).toBe(true)

    const timeoutProvider = createOpenAIProvider({
      config: { apiKey: 'sk-timeout', requestTimeoutMs: SHORT_TIMEOUT_MS },
      fetchFn: async (_input, init) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener(
            'abort',
            () => reject(new DOMException('The operation was aborted', 'AbortError')),
            { once: true },
          )
        }),
    })
    await expect(async () => {
      for await (const _chunk of timeoutProvider.stream(
        createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
      )) {
        // unreachable
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
      retryable: true,
    })

    const noBodyProvider = createOpenAIProvider({
      config: { apiKey: 'sk-nobody' },
      fetchFn: async () => new Response(null, { status: HTTP_STATUS_OK }),
    })
    await expect(async () => {
      for await (const _chunk of noBodyProvider.stream(
        createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
      )) {
        // unreachable
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: true,
    })
  })

  it('unregisters provider and aborts in-flight stream automatically on plugin fiber dispose', async () => {
    const { root } = await mountKernelWithLlm({ openai_unload: 'sk-unload-1' })
    let streamCanceled = false
    let markStreamStarted!: () => void
    const streamStarted = new Promise<void>((resolve) => {
      markStreamStarted = resolve
    })

    const fetchFn: OpenAIFetchFn = async () => {
      let emitted = false
      const body = new ReadableStream<Uint8Array>({
        pull(controller) {
          if (!emitted) {
            emitted = true
            markStreamStarted()
            controller.enqueue(
              ENCODER.encode(
                formatSseEvent(
                  'response.output_text.delta',
                  JSON.stringify({ type: 'response.output_text.delta', delta: 'working' }),
                ),
              ),
            )
            return
          }
          return new Promise(() => {})
        },
        cancel() {
          streamCanceled = true
        },
      })
      return new Response(body, { status: HTTP_STATUS_OK })
    }

    const fiber = root.plugin(createLlmOpenAIPlugin({ fetchFn }), {
      apiKey: `\${secret:openai_unload}`,
      models: ['gpt-5'],
    })
    await fiber
    expect(root.llm.listModels()).toHaveLength(1)

    const streamTask = (async () => {
      const iterable = await root.llm.stream(
        createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
      )
      for await (const _chunk of iterable) {
        // wait until plugin unloads
      }
    })()

    await streamStarted
    await fiber.dispose()

    await expect(streamTask).rejects.toMatchObject({
      code: LlmErrorCode.ABORTED,
      retryable: false,
    })
    expect(root.llm.listModels()).toEqual([])
    expect(streamCanceled).toBe(true)
  })

  it('bounds oversized HTTP 502 error bodies, cancels mid-stream timeouts as 504, and propagates length finishReason', async () => {
    const { root } = await mountKernelWithLlm({ openai_len: 'sk-len-secret' })
    const secretInBody = 'sk-502-secret-value'
    const hugeErrorProvider = createOpenAIProvider({
      config: { providerId: 'huge', apiKey: secretInBody, models: ['gpt-5'] },
      fetchFn: async () =>
        new Response(`prefix ${secretInBody} ${'Z'.repeat(32_768)}`, {
          status: HTTP_STATUS_BAD_GATEWAY,
          headers: { 'content-type': 'text/plain' },
        }),
    })
    let hugeErr: unknown
    try {
      for await (const _chunk of hugeErrorProvider.stream(
        createSimpleUserRequest('huge/gpt-5', new AbortController().signal),
      )) {
        // unreachable
      }
    } catch (error: unknown) {
      hugeErr = error
    }
    expect(hugeErr).toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: true,
    })
    expect((hugeErr as ElysiaError).message).not.toContain(secretInBody)
    expect((hugeErr as ElysiaError).message.length).toBeLessThanOrEqual(16_400)

    let midStreamCanceled = false
    const midStreamTimeoutProvider = createOpenAIProvider({
      config: { apiKey: 'sk-mid', requestTimeoutMs: SHORT_TIMEOUT_MS },
      fetchFn: async () =>
        new Response(
          new ReadableStream<Uint8Array>({
            pull() {
              return new Promise(() => {})
            },
            cancel() {
              midStreamCanceled = true
            },
          }),
          { status: HTTP_STATUS_OK },
        ),
    })
    await expect(async () => {
      for await (const _chunk of midStreamTimeoutProvider.stream(
        createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
      )) {
        // unreachable
      }
    }).rejects.toMatchObject({
      code: LlmErrorCode.UPSTREAM_ERROR,
      httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
      retryable: true,
    })
    expect(midStreamCanceled).toBe(true)

    expect(() => createOpenAIProvider({ maxSseEventBytes: 0 })).toThrow(ElysiaError)
    expect(() => createOpenAIProvider({ maxSseEventBytes: Number.NaN })).toThrow(ElysiaError)

    await root.plugin(
      createLlmOpenAIPlugin({
        fetchFn: async () =>
          createSseResponse([
            formatSseEvent(
              'response.output_text.delta',
              JSON.stringify({ type: 'response.output_text.delta', delta: 'Truncated output' }),
            ),
            formatSseEvent(
              'response.incomplete',
              JSON.stringify({
                type: 'response.incomplete',
                response: { incomplete_details: { reason: 'max_output_tokens' } },
              }),
            ),
          ]),
      }),
      {
        providerId: 'openai',
        apiKey: `\${secret:openai_len}`,
        wireApi: OpenAIWireApi.RESPONSES,
        models: ['gpt-5'],
      },
    )
    const lengthResult = await root.llm.complete(
      createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
    )
    expect(lengthResult.finishReason).toBe(FinishReason.LENGTH)
    expect(lengthResult.content).toEqual([
      { type: ContentBlockType.TEXT, text: 'Truncated output' },
    ])
  })

  it('breaks out of SSE stream immediately on message_stop for both Responses and Chat Completions without waiting for keep-alive EOF', async () => {
    let responsesReaderCanceled = false
    const responsesProvider = createOpenAIProvider({
      config: {
        apiKey: 'sk-keepalive-resp',
        wireApi: OpenAIWireApi.RESPONSES,
        requestTimeoutMs: 250,
        models: ['gpt-5'],
      },
      fetchFn: async (_input, init) => {
        const body = JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>
        expect('temperature' in body).toBe(false)
        const payload = [
          formatSseEvent(
            'response.output_text.delta',
            JSON.stringify({ type: 'response.output_text.delta', delta: 'Keep-alive ok' }),
          ),
          formatSseEvent(
            'response.completed',
            JSON.stringify({
              type: 'response.completed',
              response: { id: 'resp_ka', usage: { input_tokens: 10, output_tokens: 4 } },
            }),
          ),
        ].join('')
        const keepAliveStream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(ENCODER.encode(payload))
          },
          cancel() {
            responsesReaderCanceled = true
          },
        })
        return new Response(keepAliveStream, {
          status: HTTP_STATUS_OK,
          headers: { 'content-type': 'text/event-stream' },
        })
      },
    })

    const responsesChunks: LlmStreamChunk[] = []
    for await (const chunk of responsesProvider.stream({
      ...createSimpleUserRequest('openai/gpt-5', new AbortController().signal),
      temperature: 0.7,
      maxOutputTokens: 256,
    })) {
      responsesChunks.push(chunk)
    }
    expect(responsesChunks.at(-1)).toEqual({
      type: 'message_stop',
      finishReason: FinishReason.STOP,
    })
    expect(responsesReaderCanceled).toBe(true)

    let chatReaderCanceled = false
    const chatCapturedBodies: Array<Record<string, unknown>> = []
    const chatProvider = createOpenAIProvider({
      config: {
        apiKey: 'sk-keepalive-chat',
        wireApi: OpenAIWireApi.CHAT_COMPLETIONS,
        requestTimeoutMs: 250,
        models: ['o3-mini'],
      },
      fetchFn: async (_input, init) => {
        chatCapturedBodies.push(JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>)
        const payload = [
          formatSseEvent(
            null,
            JSON.stringify({
              id: 'cmpl_ka',
              choices: [
                { index: 0, delta: { content: 'Chat keep-alive ok' }, finish_reason: 'stop' },
              ],
            }),
          ),
          formatSseEvent(null, '[DONE]'),
        ].join('')
        const keepAliveStream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(ENCODER.encode(payload))
          },
          cancel() {
            chatReaderCanceled = true
          },
        })
        return new Response(keepAliveStream, {
          status: HTTP_STATUS_OK,
          headers: { 'content-type': 'text/event-stream' },
        })
      },
    })

    const chatChunks: LlmStreamChunk[] = []
    for await (const chunk of chatProvider.stream({
      ...createSimpleUserRequest('openai/o3-mini', new AbortController().signal),
      temperature: 0.5,
      maxOutputTokens: 512,
    })) {
      chatChunks.push(chunk)
    }
    expect(chatCapturedBodies[0]?.max_completion_tokens).toBe(512)
    expect('max_tokens' in (chatCapturedBodies[0] ?? {})).toBe(false)
    expect('temperature' in (chatCapturedBodies[0] ?? {})).toBe(false)
    expect(chatChunks.at(-1)).toEqual({
      type: 'message_stop',
      finishReason: FinishReason.STOP,
    })
    expect(chatReaderCanceled).toBe(true)
  })
})
