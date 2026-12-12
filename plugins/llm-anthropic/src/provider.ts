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
  type ConfigService,
  createSecretRedactor,
  ElysiaError,
  ErrorDomain,
  isPlainRecord,
  isSensitiveFieldName,
  parseExactSecretReference,
  type SecretRedactor,
} from '@elysia-ai/kernel'
import {
  type AnthropicProviderConfig,
  type AnthropicProviderConfigInput,
  AnthropicProviderConfigSchema,
  resolveAnthropicMessagesUrl,
  resolveAnthropicModelCatalog,
} from './config.ts'
import {
  type AnthropicStreamMapperState,
  buildAnthropicMessagesRequest,
  createAnthropicStreamMapperState,
  isAnthropicContextOverflowMessage,
  mapAnthropicSseEventToChunks,
} from './mapper.ts'
import { parseSseStream } from './sse.ts'

const MAX_ERROR_BODY_BYTES = 16_384
const CONTENT_TYPE_JSON = 'application/json'
const ACCEPT_EVENT_STREAM = 'text/event-stream'
const HEADER_CONTENT_TYPE = 'content-type'
const HEADER_ACCEPT = 'accept'
const HEADER_API_KEY = 'x-api-key'
const HEADER_ANTHROPIC_VERSION = 'anthropic-version'
const HEADER_RETRY_AFTER = 'retry-after'
const HEADER_REQUEST_ID = 'request-id'
const HTTP_METHOD_POST = 'POST'
const UTF8_ENCODING = 'utf-8'

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
const HTTP_STATUS_GATEWAY_TIMEOUT = 504
const HTTP_STATUS_OVERLOADED = 529

const RETRYABLE_HTTP_STATUSES: ReadonlySet<number> = new Set([
  HTTP_STATUS_RATE_LIMITED,
  HTTP_STATUS_INTERNAL_ERROR,
  HTTP_STATUS_BAD_GATEWAY,
  HTTP_STATUS_SERVICE_UNAVAILABLE,
  HTTP_STATUS_GATEWAY_TIMEOUT,
  HTTP_STATUS_OVERLOADED,
])

const RESERVED_HEADER_NAMES: ReadonlySet<string> = new Set([
  HEADER_CONTENT_TYPE,
  HEADER_ACCEPT,
  HEADER_API_KEY,
  HEADER_ANTHROPIC_VERSION,
])

/** Minimal structured logger accepted by {@link AnthropicLlmProvider}. */
export interface AnthropicProviderLogger {
  debug(obj: unknown, msg?: string): void
  warn(obj: unknown, msg?: string): void
  error(obj: unknown, msg?: string): void
}

/** Injectable `fetch` signature accepted by {@link AnthropicLlmProvider}. */
export type FetchLike = (input: string | URL, init?: RequestInit) => Promise<Response>

/**
 * Construction options for {@link AnthropicLlmProvider}.
 */
export interface AnthropicProviderOptions {
  /** Provider configuration (validated through {@link AnthropicProviderConfigSchema}). */
  readonly config: AnthropicProviderConfigInput
  /** Optional `ctx.config` service used to dynamically read secrets and synchronize redaction. */
  readonly configService?: Pick<ConfigService, 'getSecret' | 'listSecretKeys'>
  /** Optional custom `fetch` implementation for deterministic testing or proxy transport. */
  readonly fetchFn?: FetchLike
  /** Optional structured logger (guaranteed never to receive plaintext secrets). */
  readonly logger?: AnthropicProviderLogger
  /** Optional environment map override for `${env:*}` placeholder resolution in tests. */
  readonly env?: Readonly<Record<string, string | undefined>>
}

function collectExtraSecretValues(
  configService: Pick<ConfigService, 'getSecret' | 'listSecretKeys'> | undefined,
  headers: Readonly<Record<string, string>>,
  resolvedApiKey: string,
): readonly string[] {
  const values: string[] = []
  if (resolvedApiKey.length > 0) {
    values.push(resolvedApiKey)
  }
  if (configService) {
    for (const key of configService.listSecretKeys()) {
      const secret = configService.getSecret(key)
      if (secret !== undefined && secret.length > 0) {
        values.push(secret)
      }
    }
  }
  for (const [headerName, headerValue] of Object.entries(headers)) {
    if (headerValue.length > 0 && isSensitiveFieldName(headerName)) {
      values.push(headerValue)
    }
  }
  return values
}

function resolveConfiguredApiKeyValue(
  rawApiKey: string,
  configService: Pick<ConfigService, 'getSecret'> | undefined,
  env: Readonly<Record<string, string | undefined>>,
): string {
  const ref = parseExactSecretReference(rawApiKey)
  if (ref?.source === 'secret') {
    return configService?.getSecret(ref.key)?.trim() ?? ''
  }
  if (ref?.source === 'env') {
    return env[ref.key]?.trim() ?? ''
  }
  return rawApiKey.trim()
}

function resolveApiKeyDynamically(
  config: AnthropicProviderConfig,
  configService: Pick<ConfigService, 'getSecret'> | undefined,
  env: Readonly<Record<string, string | undefined>>,
): string {
  if (config.apiKeySecretKey) {
    const resolved = configService?.getSecret(config.apiKeySecretKey)?.trim() ?? ''
    if (resolved.length > 0) return resolved
  }

  if (config.apiKey) {
    const resolved = resolveConfiguredApiKeyValue(config.apiKey, configService, env)
    if (resolved.length > 0) return resolved
  }

  throw new ElysiaError({
    code: LlmErrorCode.UPSTREAM_ERROR,
    domain: ErrorDomain.AGENT,
    message: `Anthropic API key for provider "${config.providerId}" is missing or unresolved`,
    httpStatus: HTTP_STATUS_INTERNAL_ERROR,
    retryable: false,
    details: { providerId: config.providerId },
  })
}

function buildRequestHeaders(
  config: AnthropicProviderConfig,
  apiKey: string,
): Record<string, string> {
  const headers: Record<string, string> = {}
  const customHeaders = { ...config.protocolHeaders, ...config.defaultHeaders }
  for (const [key, value] of Object.entries(customHeaders)) {
    if (RESERVED_HEADER_NAMES.has(key.toLowerCase())) continue
    headers[key] = value
  }
  headers[HEADER_CONTENT_TYPE] = CONTENT_TYPE_JSON
  headers[HEADER_ACCEPT] = ACCEPT_EVENT_STREAM
  headers[HEADER_ANTHROPIC_VERSION] = config.anthropicVersion
  headers[HEADER_API_KEY] = apiKey
  return headers
}

async function releaseErrorReaderSafely(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  isDone: boolean,
  isAborted: boolean,
): Promise<void> {
  if (isDone) {
    reader.releaseLock()
    return
  }
  const cancelPromise = reader.cancel().catch(() => {})
  if (isAborted) {
    void cancelPromise.finally(() => {
      try {
        reader.releaseLock()
      } catch {
        // Ignore release errors when the stream was already unlocked.
      }
    })
    return
  }
  await cancelPromise
  reader.releaseLock()
}

async function readBoundedErrorBody(response: Response, signal: AbortSignal): Promise<string> {
  if (!response.body) return ''
  const reader = response.body.getReader()
  const decoder = new TextDecoder(UTF8_ENCODING)
  let collected = ''
  let bytesRead = 0
  let isDone = false

  try {
    while (bytesRead < MAX_ERROR_BODY_BYTES) {
      const readResult = await raceWithAbortSignal(reader.read(), signal)
      if (readResult.done) {
        isDone = true
        break
      }
      const remaining = MAX_ERROR_BODY_BYTES - bytesRead
      const slice =
        readResult.value.byteLength > remaining
          ? readResult.value.subarray(0, remaining)
          : readResult.value
      bytesRead += slice.byteLength
      collected += decoder.decode(slice, { stream: true })
    }
    collected += decoder.decode()
    return collected
  } finally {
    await releaseErrorReaderSafely(reader, isDone, signal.aborted)
  }
}

function parseAnthropicErrorEnvelope(bodyText: string): {
  readonly errorType: string | undefined
  readonly message: string | undefined
} {
  const trimmed = bodyText.trim()
  if (trimmed.length === 0) return { errorType: undefined, message: undefined }
  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (!isPlainRecord(parsed) || !isPlainRecord(parsed.error)) {
      return { errorType: undefined, message: trimmed }
    }
    const errorType = typeof parsed.error.type === 'string' ? parsed.error.type : undefined
    const message = typeof parsed.error.message === 'string' ? parsed.error.message : trimmed
    return { errorType, message }
  } catch {
    return { errorType: undefined, message: trimmed }
  }
}

function buildHttpErrorFromResponse(
  status: number,
  headers: Headers,
  bodyText: string,
  redactor: SecretRedactor,
): ElysiaError {
  const { errorType, message } = parseAnthropicErrorEnvelope(bodyText)
  const rawRetryAfter = headers.get(HEADER_RETRY_AFTER)
  const retryAfterMs = rawRetryAfter !== null ? parseRetryAfterMs(rawRetryAfter) : null
  const requestId = headers.get(HEADER_REQUEST_ID)
  const safeMessage = redactor.redactString(
    message ?? `Anthropic Messages API returned HTTP ${status}`,
  )
  const details: Record<string, unknown> = { status }
  if (retryAfterMs !== null) details.retryAfterMs = retryAfterMs
  if (rawRetryAfter !== null) details.retryAfter = rawRetryAfter
  if (errorType !== undefined) details.errorType = errorType
  if (requestId !== null) details.requestId = requestId

  const isOverflow =
    status === HTTP_STATUS_PAYLOAD_TOO_LARGE ||
    (status === HTTP_STATUS_BAD_REQUEST &&
      isAnthropicContextOverflowMessage(safeMessage, errorType))

  const code = isOverflow
    ? LlmErrorCode.CONTEXT_OVERFLOW
    : status === HTTP_STATUS_RATE_LIMITED
      ? LlmErrorCode.RATE_LIMITED
      : LlmErrorCode.UPSTREAM_ERROR

  return new ElysiaError({
    code,
    domain: ErrorDomain.AGENT,
    message: safeMessage,
    httpStatus: status,
    retryable: !isOverflow && RETRYABLE_HTTP_STATUSES.has(status),
    details: redactor.redactValue(details) as Readonly<Record<string, unknown>>,
  })
}

function redactErrorIfElysia(error: unknown, redactor: SecretRedactor): unknown {
  if (!ElysiaError.is(error)) return error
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

function sanitizeAbortReason(reason: unknown, redactor: SecretRedactor): unknown {
  if (ElysiaError.is(reason)) {
    return redactErrorIfElysia(reason, redactor)
  }
  if (reason instanceof Error) {
    const safeMessage = redactor.redactString(reason.message)
    if (safeMessage === reason.message) return reason
    const cloned = new Error(safeMessage)
    cloned.name = reason.name
    return cloned
  }
  return redactor.redactString(String(reason))
}

function mapTransportFailure(
  error: unknown,
  callerSignal: AbortSignal,
  timeoutSignal: AbortSignal,
  redactor: SecretRedactor,
  timeoutMs: number,
): unknown {
  if (callerSignal.aborted) {
    return sanitizeAbortReason(callerSignal.reason, redactor)
  }
  if (timeoutSignal.aborted) {
    return new ElysiaError({
      code: LlmErrorCode.UPSTREAM_ERROR,
      domain: ErrorDomain.AGENT,
      message: `Anthropic Messages request timed out after ${timeoutMs}ms`,
      httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
      retryable: true,
      details: { timeoutMs },
    })
  }
  if (ElysiaError.is(error)) {
    return redactErrorIfElysia(error, redactor)
  }
  const rawMessage = error instanceof Error ? error.message : String(error)
  return new ElysiaError({
    code: LlmErrorCode.UPSTREAM_ERROR,
    domain: ErrorDomain.AGENT,
    message: redactor.redactString(rawMessage),
    httpStatus: HTTP_STATUS_BAD_GATEWAY,
    retryable: true,
  })
}

/**
 * Provider-neutral {@link LlmProvider} adapter targeting the Anthropic Messages streaming API
 * and Anthropic-compatible gateways (e.g. DeepSeek/GLM endpoints).
 *
 * Dynamically resolves API keys via `ctx.config.getSecret()`, never logs secret values, maps
 * `thinking`/`text`/`tool_use`/`tool_result` blocks and mutually exclusive 4-bucket token usage,
 * parses `Retry-After` headers on 429/529/5xx, and honors `AbortSignal` with guaranteed reader cleanup.
 */
export class AnthropicLlmProvider implements LlmProvider {
  readonly #config: AnthropicProviderConfig
  readonly #configService: Pick<ConfigService, 'getSecret' | 'listSecretKeys'> | undefined
  readonly #fetchFn: FetchLike
  readonly #logger: AnthropicProviderLogger | undefined
  readonly #env: Readonly<Record<string, string | undefined>>
  readonly #models: readonly LlmModelInfo[]
  readonly #endpointUrl: string

  /**
   * Construct a validated {@link AnthropicLlmProvider}.
   *
   * @param options - Provider configuration, optional `ConfigService`, `fetchFn`, and logger.
   */
  constructor(options: AnthropicProviderOptions) {
    this.#config = AnthropicProviderConfigSchema.parse(options.config)
    this.#configService = options.configService
    this.#fetchFn = options.fetchFn ?? ((input, init) => globalThis.fetch(input, init))
    this.#logger = options.logger
    this.#env = options.env ?? process.env
    this.#models = resolveAnthropicModelCatalog(this.#config)
    this.#endpointUrl = resolveAnthropicMessagesUrl(this.#config.baseUrl, this.#config.messagesPath)
  }

  /** Configured provider identifier (defaults to `'anthropic'`). */
  get id(): string {
    return this.#config.providerId
  }

  /** Human-readable provider display name. */
  get displayName(): string {
    return this.#config.displayName
  }

  /** Resolved Anthropic Messages endpoint URL. */
  get endpointUrl(): string {
    return this.#endpointUrl
  }

  /**
   * Return the frozen list of models configured for this provider.
   */
  listModels(): readonly LlmModelInfo[] {
    return this.#models
  }

  /**
   * Stream provider-neutral {@link LlmStreamChunk} frames from the Anthropic Messages API.
   *
   * @param req - Standardized streaming request carrying prompt, tools, and `AbortSignal`.
   * @returns Async iterable yielding `LlmStreamChunk` frames.
   */
  async *stream(req: LlmStreamRequest): AsyncIterable<LlmStreamChunk> {
    if (req.signal.aborted) {
      const configuredSecret = this.#config.apiKey
        ? resolveConfiguredApiKeyValue(this.#config.apiKey, this.#configService, this.#env)
        : ''
      const preAbortRedactor = createSecretRedactor(
        collectExtraSecretValues(
          this.#configService,
          { ...this.#config.protocolHeaders, ...this.#config.defaultHeaders },
          configuredSecret,
        ),
      )
      throw sanitizeAbortReason(req.signal.reason, preAbortRedactor)
    }

    const apiKey = resolveApiKeyDynamically(this.#config, this.#configService, this.#env)
    const headers = buildRequestHeaders(this.#config, apiKey)
    const redactor = createSecretRedactor(
      collectExtraSecretValues(this.#configService, headers, apiKey),
    )

    const requestBody = buildAnthropicMessagesRequest(req, {
      defaultMaxOutputTokens: this.#config.defaultMaxOutputTokens,
      isPromptCacheEnabled: this.#config.enablePromptCache,
      thinkingBudgetTokens: this.#config.thinkingBudgetTokens,
    })

    const timeoutSignal = AbortSignal.timeout(this.#config.requestTimeoutMs)
    const combinedSignal = AbortSignal.any([req.signal, timeoutSignal])
    const response = await this.#sendMessagesRequest(
      headers,
      requestBody,
      req.signal,
      timeoutSignal,
      combinedSignal,
      redactor,
    )

    yield* this.#consumeMessagesResponse(response, req, combinedSignal, timeoutSignal, redactor)
  }

  async #sendMessagesRequest(
    headers: Record<string, string>,
    requestBody: ReturnType<typeof buildAnthropicMessagesRequest>,
    callerSignal: AbortSignal,
    timeoutSignal: AbortSignal,
    combinedSignal: AbortSignal,
    redactor: SecretRedactor,
  ): Promise<Response> {
    let response: Response
    try {
      response = await raceWithAbortSignal(
        this.#fetchFn(this.#endpointUrl, {
          method: HTTP_METHOD_POST,
          headers,
          body: JSON.stringify(requestBody),
          signal: combinedSignal,
        }),
        combinedSignal,
      )
    } catch (error: unknown) {
      throw mapTransportFailure(
        error,
        callerSignal,
        timeoutSignal,
        redactor,
        this.#config.requestTimeoutMs,
      )
    }

    if (!response.ok) {
      await this.#readAndThrowHttpError(
        response,
        callerSignal,
        timeoutSignal,
        combinedSignal,
        redactor,
      )
    }
    return response
  }

  async #readAndThrowHttpError(
    response: Response,
    callerSignal: AbortSignal,
    timeoutSignal: AbortSignal,
    combinedSignal: AbortSignal,
    redactor: SecretRedactor,
  ): Promise<never> {
    let errorBody: string
    try {
      errorBody = await readBoundedErrorBody(response, combinedSignal)
    } catch (error: unknown) {
      throw mapTransportFailure(
        error,
        callerSignal,
        timeoutSignal,
        redactor,
        this.#config.requestTimeoutMs,
      )
    }
    const mappedError = buildHttpErrorFromResponse(
      response.status,
      response.headers,
      errorBody,
      redactor,
    )
    this.#logger?.warn(
      {
        providerId: this.#config.providerId,
        status: response.status,
        errorCode: mappedError.code,
        errorMessage: mappedError.message,
      },
      'Anthropic Messages API returned non-OK status',
    )
    throw mappedError
  }

  async *#consumeMessagesResponse(
    response: Response,
    req: LlmStreamRequest,
    combinedSignal: AbortSignal,
    timeoutSignal: AbortSignal,
    redactor: SecretRedactor,
  ): AsyncGenerator<LlmStreamChunk> {
    if (!response.body) {
      throw new ElysiaError({
        code: LlmErrorCode.UPSTREAM_ERROR,
        domain: ErrorDomain.AGENT,
        message: 'Anthropic Messages response returned an empty body',
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      })
    }

    const mapperState = createAnthropicStreamMapperState(req.modelId)
    try {
      yield* this.#streamSseFrames(response.body, combinedSignal, mapperState)
    } catch (error: unknown) {
      throw mapTransportFailure(
        error,
        req.signal,
        timeoutSignal,
        redactor,
        this.#config.requestTimeoutMs,
      )
    }

    if (!mapperState.hasEmittedStop) {
      throw new ElysiaError({
        code: LlmErrorCode.UPSTREAM_ERROR,
        domain: ErrorDomain.AGENT,
        message: 'Anthropic SSE stream terminated unexpectedly before message_stop',
        httpStatus: HTTP_STATUS_BAD_GATEWAY,
        retryable: true,
      })
    }
  }

  async *#streamSseFrames(
    body: ReadableStream<Uint8Array>,
    signal: AbortSignal,
    mapperState: AnthropicStreamMapperState,
  ): AsyncGenerator<LlmStreamChunk> {
    for await (const frame of parseSseStream(body, { signal })) {
      const chunks = mapAnthropicSseEventToChunks(frame.event, frame.data, mapperState)
      for (const chunk of chunks) {
        signal.throwIfAborted()
        yield chunk
        if (chunk.type === 'message_stop') return
      }
    }
  }
}
