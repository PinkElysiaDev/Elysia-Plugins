import {
  LlmErrorCode,
  type LlmModelInfo,
  type LlmProvider,
  type LlmStreamChunk,
  type LlmStreamRequest,
  parseRetryAfterMs,
  raceWithAbortSignal,
} from '@elysia-ai/agent'
import {
  createSecretRedactor,
  ElysiaError,
  ErrorDomain,
  isPlainRecord,
  parseExactSecretReference,
  type SecretRedactor,
} from '@elysia-ai/kernel'
import {
  buildOpenAIEndpointUrl,
  type OpenAIProviderConfig,
  OpenAIProviderConfigSchema,
  OpenAIWireApi,
  resolveOpenAIApiKey,
  type SecretLookupFn,
  sanitizeEndpointUrlForLog,
} from './config.ts'
import {
  buildOpenAIModelList,
  createChatCompletionsStreamMapper,
  createResponsesStreamMapper,
  mapRequestToChatCompletionsPayload,
  mapRequestToResponsesPayload,
  type OpenAIStreamMapper,
} from './mapper.ts'
import { parseSseStream, validateMaxSseEventBytes } from './sse.ts'

/** Maximum UTF-8 bytes read from an upstream HTTP error response body (16 KiB). */
export const MAX_ERROR_BODY_BYTES = 16_384

const HTTP_METHOD_POST = 'POST'
const HEADER_CONTENT_TYPE = 'content-type'
const HEADER_ACCEPT = 'accept'
const HEADER_AUTHORIZATION = 'authorization'
const HEADER_ORGANIZATION = 'OpenAI-Organization'
const HEADER_PROJECT = 'OpenAI-Project'
const HEADER_ORGANIZATION_LOWER = HEADER_ORGANIZATION.toLowerCase()
const HEADER_PROJECT_LOWER = HEADER_PROJECT.toLowerCase()
const HEADER_RETRY_AFTER = 'retry-after'
const MEDIA_TYPE_JSON = 'application/json'
const MEDIA_TYPE_EVENT_STREAM = 'text/event-stream'
const BEARER_PREFIX = 'Bearer '
const SENSITIVE_NAME_PATTERN = /auth|key|token|secret/i

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_ABORTED = 499
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const HTTP_STATUS_GATEWAY_TIMEOUT = 504

const RETRYABLE_HTTP_STATUSES: ReadonlySet<number> = new Set([
  HTTP_STATUS_RATE_LIMITED,
  HTTP_STATUS_INTERNAL_ERROR,
  HTTP_STATUS_BAD_GATEWAY,
  HTTP_STATUS_SERVICE_UNAVAILABLE,
  HTTP_STATUS_GATEWAY_TIMEOUT,
])

const CONTEXT_OVERFLOW_CODES: ReadonlySet<string> = new Set([
  'context_length_exceeded',
  'string_above_max_length',
])

const CONTEXT_OVERFLOW_PATTERN =
  /context[_ ]length|maximum context length|too many tokens|context window/i

/**
 * Standard Fetch API function signature accepted by {@link OpenAIProvider} for deterministic tests.
 */
export type OpenAIFetchFn = (input: string | URL, init?: RequestInit) => Promise<Response>

/**
 * Construction options for {@link OpenAIProvider} and {@link createOpenAIProvider}.
 */
export interface OpenAIProviderOptions {
  /** Validated or partial OpenAI provider configuration (parsed with {@link OpenAIProviderConfigSchema}). */
  readonly config?: Partial<OpenAIProviderConfig>
  /** Dynamic secret lookup backed by `ctx.config.getSecret()`. */
  readonly getSecret?: SecretLookupFn
  /** Optional custom `fetch` implementation for deterministic streaming tests. */
  readonly fetchFn?: OpenAIFetchFn
  /** Optional injectable wall-clock function returning UTC milliseconds (for `Retry-After` dates). */
  readonly now?: () => number
  /** Optional SSE frame size ceiling in bytes. */
  readonly maxSseEventBytes?: number
}

interface RequestTimeoutGuard {
  readonly signal: AbortSignal
  readonly timeoutError: () => ElysiaError | undefined
  readonly cleanup: () => void
}

function collectConfiguredSecrets(
  config: OpenAIProviderConfig,
  apiKey: string | undefined,
): readonly string[] {
  const secrets: string[] = []
  if (apiKey !== undefined && apiKey.length > 0) {
    secrets.push(apiKey)
  }
  if (
    config.apiKey !== undefined &&
    config.apiKey.length > 0 &&
    parseExactSecretReference(config.apiKey) === null
  ) {
    secrets.push(config.apiKey)
  }
  try {
    const parsedUrl = new URL(config.baseUrl)
    if (parsedUrl.password.length > 0) secrets.push(parsedUrl.password)
    for (const [paramKey, paramValue] of parsedUrl.searchParams.entries()) {
      if (SENSITIVE_NAME_PATTERN.test(paramKey) && paramValue.length > 0) {
        secrets.push(paramValue)
      }
    }
  } catch {
    // baseUrl was already validated by schema.
  }
  for (const [headerKey, headerValue] of Object.entries(config.defaultHeaders)) {
    if (!SENSITIVE_NAME_PATTERN.test(headerKey) || headerValue.length === 0) continue
    secrets.push(headerValue)
    if (headerValue.startsWith(BEARER_PREFIX) && headerValue.length > BEARER_PREFIX.length) {
      secrets.push(headerValue.slice(BEARER_PREFIX.length))
    }
  }
  return secrets
}

function shouldSkipDefaultHeader(
  lowerKey: string,
  config: OpenAIProviderConfig,
  apiKey: string | undefined,
): boolean {
  return (
    lowerKey === HEADER_CONTENT_TYPE ||
    lowerKey === HEADER_ACCEPT ||
    (lowerKey === HEADER_AUTHORIZATION && apiKey !== undefined) ||
    (lowerKey === HEADER_ORGANIZATION_LOWER && config.organization !== undefined) ||
    (lowerKey === HEADER_PROJECT_LOWER && config.project !== undefined)
  )
}

function buildRequestHeaders(
  config: OpenAIProviderConfig,
  apiKey: string | undefined,
): Record<string, string> {
  const headers: Record<string, string> = {}
  for (const [key, value] of Object.entries(config.defaultHeaders)) {
    if (shouldSkipDefaultHeader(key.toLowerCase(), config, apiKey)) continue
    headers[key] = value
  }
  headers[HEADER_CONTENT_TYPE] = MEDIA_TYPE_JSON
  headers[HEADER_ACCEPT] = MEDIA_TYPE_EVENT_STREAM
  if (apiKey !== undefined) {
    headers[HEADER_AUTHORIZATION] = `${BEARER_PREFIX}${apiKey}`
  }
  if (config.organization !== undefined) {
    headers[HEADER_ORGANIZATION] = config.organization
  }
  if (config.project !== undefined) {
    headers[HEADER_PROJECT] = config.project
  }
  return headers
}

function createRequestTimeoutGuard(
  requestSignal: AbortSignal,
  timeoutMs: number,
  modelId: string,
): RequestTimeoutGuard {
  const timeoutController = new AbortController()
  let recordedTimeoutError: ElysiaError | undefined
  const timerId = setTimeout(() => {
    recordedTimeoutError = new ElysiaError({
      code: LlmErrorCode.UPSTREAM_ERROR,
      domain: ErrorDomain.AGENT,
      message: `OpenAI request for "${modelId}" timed out after ${String(timeoutMs)}ms`,
      httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
      retryable: true,
      details: { modelId, timeoutMs },
    })
    timeoutController.abort(recordedTimeoutError)
  }, timeoutMs)
  timerId.unref?.()

  return {
    signal: AbortSignal.any([requestSignal, timeoutController.signal]),
    timeoutError: () => recordedTimeoutError,
    cleanup: () => clearTimeout(timerId),
  }
}

async function readBoundedErrorText(response: Response, signal: AbortSignal): Promise<string> {
  if (!response.body) return ''
  const reader = response.body.getReader()
  const decoder = new TextDecoder('utf-8')
  const parts: string[] = []
  let totalBytes = 0

  try {
    while (totalBytes < MAX_ERROR_BODY_BYTES) {
      const readResult = await raceWithAbortSignal(reader.read(), signal)
      if (readResult.done || !readResult.value) break
      const remaining = MAX_ERROR_BODY_BYTES - totalBytes
      const slice =
        readResult.value.byteLength > remaining
          ? readResult.value.subarray(0, remaining)
          : readResult.value
      totalBytes += slice.byteLength
      parts.push(decoder.decode(slice, { stream: true }))
    }
    parts.push(decoder.decode())
    return parts.join('')
  } catch {
    return parts.join('')
  } finally {
    void reader.cancel().catch(() => {})
    reader.releaseLock()
  }
}

function parseOpenAIErrorEnvelope(rawBody: string): {
  readonly message: string
  readonly code: string
} {
  const trimmed = rawBody.trim()
  if (trimmed.length === 0) return { message: '', code: '' }
  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (isPlainRecord(parsed) && isPlainRecord(parsed.error)) {
      const message = typeof parsed.error.message === 'string' ? parsed.error.message : trimmed
      const code = typeof parsed.error.code === 'string' ? parsed.error.code : ''
      return { message, code }
    }
  } catch {
    // Non-JSON upstream error pages (e.g. nginx 502 HTML) fall back to raw snippet.
  }
  return { message: trimmed, code: '' }
}

interface HttpResponseErrorParams {
  readonly status: number
  readonly retryAfterHeader: string | null
  readonly rawBody: string
  readonly modelId: string
  readonly providerId: string
  readonly endpointForLog: string
  readonly redactor: SecretRedactor
  readonly nowMs: number
}

function buildHttpResponseError(params: HttpResponseErrorParams): ElysiaError {
  const { message, code } = parseOpenAIErrorEnvelope(params.rawBody)
  const fallback = `OpenAI upstream HTTP ${String(params.status)} at ${params.endpointForLog}`
  const safeMessage = params.redactor.redactString(message.length > 0 ? message : fallback)
  const retryAfterMs = parseRetryAfterMs(params.retryAfterHeader, params.nowMs)

  const details: Record<string, unknown> = {
    providerId: params.providerId,
    modelId: params.modelId,
    httpStatus: params.status,
  }
  if (code.length > 0) details.upstreamCode = code
  if (retryAfterMs !== null) details.retryAfterMs = retryAfterMs

  const isContextOverflow =
    params.status === HTTP_STATUS_PAYLOAD_TOO_LARGE ||
    CONTEXT_OVERFLOW_CODES.has(code) ||
    (params.status === HTTP_STATUS_BAD_REQUEST && CONTEXT_OVERFLOW_PATTERN.test(safeMessage))
  if (isContextOverflow) {
    return new ElysiaError({
      code: LlmErrorCode.CONTEXT_OVERFLOW,
      domain: ErrorDomain.AGENT,
      message: safeMessage,
      httpStatus:
        params.status === HTTP_STATUS_PAYLOAD_TOO_LARGE
          ? HTTP_STATUS_PAYLOAD_TOO_LARGE
          : HTTP_STATUS_BAD_REQUEST,
      retryable: false,
      details,
    })
  }

  const errorCode =
    params.status === HTTP_STATUS_RATE_LIMITED
      ? LlmErrorCode.RATE_LIMITED
      : LlmErrorCode.UPSTREAM_ERROR
  return new ElysiaError({
    code: errorCode,
    domain: ErrorDomain.AGENT,
    message: safeMessage,
    httpStatus: params.status,
    retryable: RETRYABLE_HTTP_STATUSES.has(params.status),
    details,
  })
}

function createAbortedError(
  reason: unknown,
  redactor: SecretRedactor,
  modelId: string,
): ElysiaError {
  if (ElysiaError.is(reason) && reason.code === LlmErrorCode.ABORTED) {
    return redactElysiaError(reason, redactor)
  }
  const reasonText =
    reason instanceof Error
      ? redactor.redactString(reason.message)
      : `OpenAI stream aborted for "${modelId}"`
  return new ElysiaError({
    code: LlmErrorCode.ABORTED,
    domain: ErrorDomain.AGENT,
    message: reasonText,
    httpStatus: HTTP_STATUS_ABORTED,
    retryable: false,
  })
}

function redactElysiaError(error: ElysiaError, redactor: SecretRedactor): ElysiaError {
  return new ElysiaError({
    code: error.code,
    domain: error.domain,
    message: redactor.redactString(error.message),
    httpStatus: error.httpStatus,
    retryable: error.retryable,
    details: error.details
      ? (redactor.redactValue(error.details) as Readonly<Record<string, unknown>>)
      : undefined,
  })
}

function sanitizeThrownError(
  error: unknown,
  redactor: SecretRedactor,
  requestSignal: AbortSignal,
  timeoutGuard: RequestTimeoutGuard,
  modelId: string,
): ElysiaError {
  const timeoutErr = timeoutGuard.timeoutError()
  if (!requestSignal.aborted && timeoutErr !== undefined) {
    return redactElysiaError(timeoutErr, redactor)
  }
  if (requestSignal.aborted) {
    return createAbortedError(error, redactor, modelId)
  }
  if (ElysiaError.is(error)) {
    return redactElysiaError(error, redactor)
  }
  const rawMessage = error instanceof Error ? error.message : String(error)
  return new ElysiaError({
    code: LlmErrorCode.UPSTREAM_ERROR,
    domain: ErrorDomain.AGENT,
    message: redactor.redactString(rawMessage),
    httpStatus: HTTP_STATUS_BAD_GATEWAY,
    retryable: true,
    details: { modelId },
  })
}

/**
 * Dual-mode OpenAI {@link LlmProvider} supporting both OpenAI Responses API (`responses`)
 * and Chat Completions (`chat_completions`) endpoints, including Ollama and compatible gateways.
 */
export class OpenAIProvider implements LlmProvider {
  /** Provider namespace registered on `ctx.llm` (defaults to `'openai'`). */
  readonly id: string
  /** Human-readable provider display name. */
  readonly displayName: string

  private readonly config: OpenAIProviderConfig
  private readonly models: readonly LlmModelInfo[]
  private readonly endpointUrl: string
  private readonly endpointForLog: string
  private readonly getSecret: SecretLookupFn | undefined
  private readonly fetchFn: OpenAIFetchFn
  private readonly now: () => number
  private readonly maxSseEventBytes: number | undefined

  /**
   * Construct an {@link OpenAIProvider} from validated configuration and optional runtime hooks.
   *
   * @param options - Provider configuration, dynamic secret lookup, custom `fetch`, and clock.
   */
  constructor(options?: OpenAIProviderOptions) {
    const parsedConfig = OpenAIProviderConfigSchema.parse(options?.config ?? {})
    this.config = parsedConfig
    this.id = parsedConfig.providerId
    this.displayName = parsedConfig.displayName
    this.models = buildOpenAIModelList(parsedConfig.providerId, parsedConfig.models)
    this.endpointUrl = buildOpenAIEndpointUrl(parsedConfig.baseUrl, parsedConfig.wireApi)
    this.endpointForLog = sanitizeEndpointUrlForLog(this.endpointUrl)
    this.getSecret = options?.getSecret
    this.fetchFn = options?.fetchFn ?? globalThis.fetch.bind(globalThis)
    this.now = options?.now ?? Date.now
    this.maxSseEventBytes =
      options?.maxSseEventBytes !== undefined
        ? validateMaxSseEventBytes(options.maxSseEventBytes)
        : undefined
  }

  /**
   * List all configured models advertised by this OpenAI provider instance.
   *
   * @returns Frozen list of {@link LlmModelInfo} entries.
   */
  listModels(): readonly LlmModelInfo[] {
    return this.models
  }

  /**
   * Open a streaming inference request using the configured `wireApi` (`responses` or `chat_completions`).
   *
   * Dynamically reads secrets per request via `getSecret`, enforces `AbortSignal` and optional
   * `requestTimeoutMs`, cancels underlying stream readers on early exit, and redacts all errors.
   *
   * @param req - Provider-neutral streaming inference request.
   * @returns Async iterable yielding standardized {@link LlmStreamChunk} frames.
   */
  stream(req: LlmStreamRequest): AsyncIterable<LlmStreamChunk> {
    return this.runStream(req)
  }

  private async *runStream(req: LlmStreamRequest): AsyncIterable<LlmStreamChunk> {
    if (req.signal.aborted) {
      throw this.createPreAbortError(req)
    }
    const apiKey = resolveOpenAIApiKey(this.config, this.getSecret)
    const redactor = createSecretRedactor(collectConfiguredSecrets(this.config, apiKey))
    const timeoutGuard = createRequestTimeoutGuard(
      req.signal,
      this.config.requestTimeoutMs,
      req.modelId,
    )

    try {
      const responseBody = await this.openValidatedResponse(
        req,
        apiKey,
        redactor,
        timeoutGuard.signal,
      )
      const mapper = this.createWireMapper(req.modelId)
      yield* this.streamMappedFrames(responseBody, mapper, timeoutGuard.signal)
    } catch (error: unknown) {
      throw sanitizeThrownError(error, redactor, req.signal, timeoutGuard, req.modelId)
    } finally {
      timeoutGuard.cleanup()
    }
  }

  private async *streamMappedFrames(
    responseBody: ReadableStream<Uint8Array>,
    mapper: OpenAIStreamMapper,
    signal: AbortSignal,
  ): AsyncGenerator<LlmStreamChunk> {
    for await (const frame of parseSseStream(responseBody, {
      signal,
      maxEventBytes: this.maxSseEventBytes,
    })) {
      for (const chunk of mapper.handleEvent(frame.event, frame.data)) {
        yield chunk
        if (chunk.type === 'message_stop') return
      }
    }
    for (const chunk of mapper.flush()) {
      yield chunk
    }
  }

  private createPreAbortError(req: LlmStreamRequest): ElysiaError {
    let resolvedApiKey: string | undefined
    try {
      resolvedApiKey = resolveOpenAIApiKey(this.config, this.getSecret)
    } catch {
      // Unconfigured secret on an already-aborted request must still surface ABORTED.
    }
    const redactor = createSecretRedactor(collectConfiguredSecrets(this.config, resolvedApiKey))
    return createAbortedError(req.signal.reason, redactor, req.modelId)
  }

  private async openValidatedResponse(
    req: LlmStreamRequest,
    apiKey: string | undefined,
    redactor: SecretRedactor,
    signal: AbortSignal,
  ): Promise<ReadableStream<Uint8Array>> {
    const response = await this.sendStreamingRequest(req, apiKey, signal)
    if (!response.ok) {
      const errorBody = await readBoundedErrorText(response, signal)
      throw buildHttpResponseError({
        status: response.status,
        retryAfterHeader: response.headers.get(HEADER_RETRY_AFTER),
        rawBody: errorBody,
        modelId: req.modelId,
        providerId: this.id,
        endpointForLog: this.endpointForLog,
        redactor,
        nowMs: this.now(),
      })
    }
    if (!response.body) {
      throw new ElysiaError({
        code: LlmErrorCode.UPSTREAM_ERROR,
        domain: ErrorDomain.AGENT,
        message: `OpenAI response from ${this.endpointForLog} contained no streaming body`,
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      })
    }
    return response.body
  }

  private async sendStreamingRequest(
    req: LlmStreamRequest,
    apiKey: string | undefined,
    signal: AbortSignal,
  ): Promise<Response> {
    const bodyPayload =
      this.config.wireApi === OpenAIWireApi.RESPONSES
        ? mapRequestToResponsesPayload(req)
        : mapRequestToChatCompletionsPayload(req, {
            includeStreamUsageOption: this.config.includeStreamUsageOption,
          })

    return raceWithAbortSignal(
      this.fetchFn(this.endpointUrl, {
        method: HTTP_METHOD_POST,
        headers: buildRequestHeaders(this.config, apiKey),
        body: JSON.stringify(bodyPayload),
        signal,
      }),
      signal,
    )
  }

  private createWireMapper(modelId: string): OpenAIStreamMapper {
    return this.config.wireApi === OpenAIWireApi.RESPONSES
      ? createResponsesStreamMapper(modelId)
      : createChatCompletionsStreamMapper(modelId)
  }
}

/**
 * Create a new {@link OpenAIProvider} instance.
 *
 * @param options - Provider configuration, dynamic secret lookup, and optional `fetchFn`.
 * @returns Configured {@link OpenAIProvider}.
 */
export function createOpenAIProvider(options?: OpenAIProviderOptions): OpenAIProvider {
  return new OpenAIProvider(options)
}
