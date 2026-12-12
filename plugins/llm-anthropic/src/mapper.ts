import {
  type ContentBlock,
  ContentBlockType,
  FinishReason,
  LlmErrorCode,
  type LlmMessage,
  LlmMessageRole,
  type LlmStreamChunk,
  type LlmStreamRequest,
  type LlmToolDefinition,
  normalizeProviderTokenUsage,
  parseCanonicalModelId,
  type TokenUsageBuckets,
} from '@elysia-ai/agent'
import { ElysiaError, ErrorDomain, isPlainRecord } from '@elysia-ai/kernel'
import {
  type AnthropicThinkingBudgetConfig,
  DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS,
} from './config.ts'

const EPHEMERAL_CACHE_CONTROL = Object.freeze({ type: 'ephemeral' as const })
const REASONING_EFFORT_OFF = 'off'
const MIN_THINKING_BUDGET_TOKENS = 1_024
const THINKING_OUTPUT_HEADROOM_TOKENS = 1_024
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_OVERLOADED = 529

const CONTEXT_OVERFLOW_PATTERNS: readonly RegExp[] = [
  /prompt is too long/i,
  /maximum context length/i,
  /exceeds? (?:the )?(?:context|token) (?:window|limit)/i,
  /context_length_exceeded/i,
  /input length and .* exceed context limit/i,
]

/** Cache control marker accepted on Anthropic Messages system blocks. */
export interface AnthropicCacheControl {
  readonly type: 'ephemeral'
}

/** System prompt text block sent in Anthropic Messages requests. */
export interface AnthropicSystemTextBlock {
  readonly type: 'text'
  readonly text: string
  readonly cache_control?: AnthropicCacheControl
}

/** Anthropic wire-format content block serialized inside `messages[].content`. */
export type AnthropicContentBlock =
  | { readonly type: 'text'; readonly text: string }
  | { readonly type: 'thinking'; readonly thinking: string; readonly signature: string }
  | { readonly type: 'redacted_thinking'; readonly data: string }
  | {
      readonly type: 'image'
      readonly source:
        | { readonly type: 'base64'; readonly media_type: string; readonly data: string }
        | { readonly type: 'url'; readonly url: string }
    }
  | {
      readonly type: 'tool_use'
      readonly id: string
      readonly name: string
      readonly input: Readonly<Record<string, unknown>>
    }
  | {
      readonly type: 'tool_result'
      readonly tool_use_id: string
      readonly content: readonly AnthropicContentBlock[]
      readonly is_error?: boolean
    }

/** Single alternating user/assistant turn in an Anthropic Messages wire payload. */
export interface AnthropicMessagePayload {
  readonly role: 'user' | 'assistant'
  readonly content: readonly AnthropicContentBlock[]
}

/** Tool declaration serialized in Anthropic Messages `tools[]`. */
export interface AnthropicToolPayload {
  readonly name: string
  readonly description: string
  readonly input_schema: Readonly<Record<string, unknown>>
}

/** Full JSON request body POSTed to Anthropic `/v1/messages`. */
export interface AnthropicMessagesRequestBody {
  readonly model: string
  readonly max_tokens: number
  readonly stream: true
  readonly system?: readonly AnthropicSystemTextBlock[]
  readonly messages: readonly AnthropicMessagePayload[]
  readonly tools?: readonly AnthropicToolPayload[]
  readonly temperature?: number
  readonly thinking?: { readonly type: 'enabled'; readonly budget_tokens: number }
}

/** Raw Anthropic usage object appearing in `message_start` or `message_delta`. */
export interface AnthropicUsagePayload {
  readonly input_tokens?: number
  readonly cache_read_input_tokens?: number
  readonly cache_creation_input_tokens?: number
  readonly output_tokens?: number
}

/** Options controlling {@link buildAnthropicMessagesRequest}. */
export interface BuildAnthropicRequestOptions {
  readonly defaultMaxOutputTokens?: number
  readonly isPromptCacheEnabled?: boolean
  readonly thinkingBudgetTokens?: AnthropicThinkingBudgetConfig
}

/** Mutable stream state tracked while translating Anthropic SSE events into `LlmStreamChunk`s. */
export interface AnthropicStreamMapperState {
  modelId: string
  finishReason: FinishReason
  hasReceivedUsage: boolean
  hasEmittedUsage: boolean
  hasEmittedStop: boolean
  uncachedInputTokens: number
  cacheReadInputTokens: number
  cacheCreationInputTokens: number
  outputTokens: number
  readonly activeBlockTypes: Map<number, 'text' | 'thinking' | 'tool_use'>
  readonly pendingToolInitialInputs: Map<number, Readonly<Record<string, unknown>>>
  readonly toolDeltaReceivedIndices: Set<number>
}

/**
 * Create a fresh {@link AnthropicStreamMapperState} for a single streaming inference call.
 *
 * @param fallbackModelId - Canonical model ID used if `message_start` omits a model name.
 * @returns Initialized mutable mapper state.
 */
export function createAnthropicStreamMapperState(
  fallbackModelId: string,
): AnthropicStreamMapperState {
  return {
    modelId: fallbackModelId,
    finishReason: FinishReason.STOP,
    hasReceivedUsage: false,
    hasEmittedUsage: false,
    hasEmittedStop: false,
    uncachedInputTokens: 0,
    cacheReadInputTokens: 0,
    cacheCreationInputTokens: 0,
    outputTokens: 0,
    activeBlockTypes: new Map(),
    pendingToolInitialInputs: new Map(),
    toolDeltaReceivedIndices: new Set(),
  }
}

/**
 * Determine whether an Anthropic error message or error type indicates a context window overflow.
 *
 * @param message - Upstream error description text.
 * @param errorType - Optional Anthropic `error.type` string.
 * @returns `true` when the error should map to `AGENT_LLM_CONTEXT_OVERFLOW`.
 */
export function isAnthropicContextOverflowMessage(message: string, errorType?: string): boolean {
  if (errorType === 'context_length_exceeded') return true
  return CONTEXT_OVERFLOW_PATTERNS.some((pattern) => pattern.test(message))
}

/**
 * Map an Anthropic `stop_reason` string into the provider-neutral {@link FinishReason}.
 *
 * @param stopReason - Raw `delta.stop_reason` string from `message_delta`.
 * @returns Standardized {@link FinishReason}.
 */
export function mapAnthropicStopReason(stopReason: string | null | undefined): FinishReason {
  switch (stopReason) {
    case 'tool_use':
      return FinishReason.TOOL_USE
    case 'max_tokens':
      return FinishReason.LENGTH
    case 'refusal':
      return FinishReason.CONTENT_FILTER
    default:
      return FinishReason.STOP
  }
}

/**
 * Normalize an Anthropic usage payload into mutually exclusive 4-bucket {@link TokenUsageBuckets}.
 *
 * Anthropic reports `input_tokens` exclusive of `cache_read_input_tokens` and
 * `cache_creation_input_tokens`, and folds thinking tokens into `output_tokens`.
 *
 * @param raw - Raw Anthropic usage metrics.
 * @returns Frozen mutually exclusive {@link TokenUsageBuckets}.
 */
export function mapAnthropicUsageToBuckets(raw: AnthropicUsagePayload): TokenUsageBuckets {
  return normalizeProviderTokenUsage({
    uncachedInput: raw.input_tokens ?? 0,
    cacheRead: raw.cache_read_input_tokens ?? 0,
    cacheWrite: raw.cache_creation_input_tokens ?? 0,
    output: raw.output_tokens ?? 0,
    reasoning: 0,
  })
}

function mapContentBlockToAnthropic(block: ContentBlock): AnthropicContentBlock | null {
  switch (block.type) {
    case ContentBlockType.TEXT:
      return { type: 'text', text: block.text }
    case ContentBlockType.THINKING:
      if (block.redactedData !== undefined && block.redactedData.length > 0) {
        return { type: 'redacted_thinking', data: block.redactedData }
      }
      if (!block.signature) return null
      return { type: 'thinking', thinking: block.thinking, signature: block.signature }
    case ContentBlockType.IMAGE:
      if (block.dataBase64) {
        return {
          type: 'image',
          source: { type: 'base64', media_type: block.mimeType, data: block.dataBase64 },
        }
      }
      if (block.url) {
        return { type: 'image', source: { type: 'url', url: block.url } }
      }
      throw new ElysiaError({
        code: LlmErrorCode.UPSTREAM_ERROR,
        domain: ErrorDomain.AGENT,
        message: 'Image content block must specify either dataBase64 or url',
        httpStatus: HTTP_STATUS_BAD_REQUEST,
        retryable: false,
      })
    case ContentBlockType.FILE:
      return {
        type: 'text',
        text: `[File attachment: name=${block.name}, mimeType=${block.mimeType}, ref=${block.ref}]`,
      }
    case ContentBlockType.TOOL_USE:
      return { type: 'tool_use', id: block.id, name: block.name, input: block.input }
    case ContentBlockType.TOOL_RESULT:
      return {
        type: 'tool_result',
        tool_use_id: block.toolUseId,
        content: mapNestedToolResultBlocks(block.content),
        ...(block.isError ? { is_error: true } : {}),
      }
  }
}

function mapNestedToolResultBlocks(
  blocks: readonly ContentBlock[],
): readonly AnthropicContentBlock[] {
  const mapped: AnthropicContentBlock[] = []
  for (const child of blocks) {
    const converted = mapContentBlockToAnthropic(child)
    if (converted) mapped.push(converted)
  }
  return mapped
}

function extractPlainTextFromBlocks(blocks: readonly ContentBlock[]): string {
  const parts: string[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TEXT && block.text.length > 0) {
      parts.push(block.text)
    }
  }
  return parts.join('\n')
}

function appendOrMergeAnthropicMessage(
  messages: AnthropicMessagePayload[],
  role: 'user' | 'assistant',
  blocks: readonly AnthropicContentBlock[],
): void {
  if (blocks.length === 0) return
  const previous = messages[messages.length - 1]
  if (previous && previous.role === role) {
    messages[messages.length - 1] = {
      role,
      content: [...previous.content, ...blocks],
    }
    return
  }
  messages.push({ role, content: blocks })
}

function partitionSystemAndMessages(
  systemInputs: readonly string[],
  rawMessages: readonly LlmMessage[],
  isPromptCacheEnabled: boolean,
): {
  readonly systemBlocks: readonly AnthropicSystemTextBlock[]
  readonly wireMessages: readonly AnthropicMessagePayload[]
} {
  const systemTexts: string[] = systemInputs.filter((text) => text.trim().length > 0)
  const wireMessages: AnthropicMessagePayload[] = []

  for (const message of rawMessages) {
    if (message.role === LlmMessageRole.SYSTEM) {
      const systemText = extractPlainTextFromBlocks(message.content)
      if (systemText.length === 0) continue
      if (wireMessages.length === 0) {
        systemTexts.push(systemText)
      } else {
        appendOrMergeAnthropicMessage(wireMessages, 'user', [{ type: 'text', text: systemText }])
      }
      continue
    }

    const mappedBlocks: AnthropicContentBlock[] = []
    for (const block of message.content) {
      const converted = mapContentBlockToAnthropic(block)
      if (converted) mappedBlocks.push(converted)
    }
    appendOrMergeAnthropicMessage(wireMessages, message.role, mappedBlocks)
  }

  const systemBlocks: AnthropicSystemTextBlock[] = systemTexts.map((text, index) => {
    const isLastBlock = index === systemTexts.length - 1
    if (isPromptCacheEnabled && isLastBlock) {
      return { type: 'text', text, cache_control: EPHEMERAL_CACHE_CONTROL }
    }
    return { type: 'text', text }
  })
  return { systemBlocks, wireMessages }
}

function resolveThinkingAndMaxTokens(
  req: LlmStreamRequest,
  options: BuildAnthropicRequestOptions | undefined,
): {
  readonly maxTokens: number
  readonly thinking: { readonly type: 'enabled'; readonly budget_tokens: number } | undefined
} {
  const defaultMaxTokens = options?.defaultMaxOutputTokens ?? DEFAULT_ANTHROPIC_MAX_OUTPUT_TOKENS
  const requestedMaxTokens = req.maxOutputTokens ?? defaultMaxTokens
  const effort = req.reasoningEffort

  if (!effort || effort === REASONING_EFFORT_OFF || !options?.thinkingBudgetTokens) {
    return { maxTokens: requestedMaxTokens, thinking: undefined }
  }

  const configuredBudget = options.thinkingBudgetTokens[effort]
  if (req.maxOutputTokens === undefined && requestedMaxTokens <= configuredBudget) {
    return {
      maxTokens: configuredBudget + THINKING_OUTPUT_HEADROOM_TOKENS,
      thinking: { type: 'enabled', budget_tokens: configuredBudget },
    }
  }
  if (requestedMaxTokens <= MIN_THINKING_BUDGET_TOKENS) {
    return { maxTokens: requestedMaxTokens, thinking: undefined }
  }
  const boundedBudget = Math.min(configuredBudget, requestedMaxTokens - 1)
  return {
    maxTokens: requestedMaxTokens,
    thinking: { type: 'enabled', budget_tokens: boundedBudget },
  }
}

function mapToolsToAnthropic(
  tools: readonly LlmToolDefinition[] | undefined,
): readonly AnthropicToolPayload[] | undefined {
  if (!tools || tools.length === 0) return undefined
  return tools.map((tool) => ({
    name: tool.name,
    description: tool.description,
    input_schema: tool.inputSchema,
  }))
}

/**
 * Translate a provider-neutral {@link LlmStreamRequest} into an Anthropic Messages wire body.
 *
 * Handles prompt caching markers, alternating role coalescing, system compaction messages,
 * tool declarations, and extended thinking budget invariants.
 *
 * @param req - Provider-neutral LLM stream request.
 * @param options - Optional output limit, prompt cache toggle, and thinking budget config.
 * @returns Serialized-ready {@link AnthropicMessagesRequestBody}.
 */
export function buildAnthropicMessagesRequest(
  req: LlmStreamRequest,
  options?: BuildAnthropicRequestOptions,
): AnthropicMessagesRequestBody {
  const { modelName } = parseCanonicalModelId(req.modelId)
  const isPromptCacheEnabled = options?.isPromptCacheEnabled ?? true
  const { systemBlocks, wireMessages } = partitionSystemAndMessages(
    req.system,
    req.messages,
    isPromptCacheEnabled,
  )
  const { maxTokens, thinking } = resolveThinkingAndMaxTokens(req, options)
  const tools = mapToolsToAnthropic(req.tools)

  return {
    model: modelName,
    max_tokens: maxTokens,
    stream: true,
    ...(systemBlocks.length > 0 ? { system: systemBlocks } : {}),
    messages: wireMessages,
    ...(tools ? { tools } : {}),
    // Anthropic forbids setting custom temperature alongside extended thinking.
    ...(thinking
      ? { thinking }
      : req.temperature !== undefined
        ? { temperature: req.temperature }
        : {}),
  }
}

function mergeMonotonicTokenCount(current: number, incoming: unknown): number {
  if (typeof incoming !== 'number' || !Number.isFinite(incoming) || incoming < 0) {
    return current
  }
  return Math.max(current, incoming)
}

function mergeUsageIntoState(
  state: AnthropicStreamMapperState,
  rawUsage: Record<string, unknown>,
): void {
  state.hasReceivedUsage = true
  state.uncachedInputTokens = mergeMonotonicTokenCount(
    state.uncachedInputTokens,
    rawUsage.input_tokens,
  )
  state.cacheReadInputTokens = mergeMonotonicTokenCount(
    state.cacheReadInputTokens,
    rawUsage.cache_read_input_tokens,
  )
  state.cacheCreationInputTokens = mergeMonotonicTokenCount(
    state.cacheCreationInputTokens,
    rawUsage.cache_creation_input_tokens,
  )
  state.outputTokens = mergeMonotonicTokenCount(state.outputTokens, rawUsage.output_tokens)
}

function buildUsageChunkFromState(state: AnthropicStreamMapperState): LlmStreamChunk {
  return {
    type: 'usage',
    usage: mapAnthropicUsageToBuckets({
      input_tokens: state.uncachedInputTokens,
      cache_read_input_tokens: state.cacheReadInputTokens,
      cache_creation_input_tokens: state.cacheCreationInputTokens,
      output_tokens: state.outputTokens,
    }),
  }
}

function mapThinkingBlockStart(
  index: number,
  block: Readonly<Record<string, unknown>>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  state.activeBlockTypes.set(index, 'thinking')
  const chunks: LlmStreamChunk[] = [{ type: 'block_start', index, blockType: 'thinking' }]
  if (typeof block.thinking === 'string' && block.thinking.length > 0) {
    chunks.push({ type: 'thinking_delta', index, thinking: block.thinking })
  }
  if (typeof block.signature === 'string' && block.signature.length > 0) {
    chunks.push({ type: 'thinking_signature_delta', index, signature: block.signature })
  }
  return chunks
}

function mapRedactedThinkingBlockStart(
  index: number,
  block: Readonly<Record<string, unknown>>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  if (typeof block.data !== 'string' || block.data.length === 0) return []
  state.activeBlockTypes.set(index, 'thinking')
  return [{ type: 'block_start', index, blockType: 'thinking', redactedData: block.data }]
}

function mapToolUseBlockStart(
  index: number,
  block: Readonly<Record<string, unknown>>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  state.activeBlockTypes.set(index, 'tool_use')
  if (isPlainRecord(block.input) && Object.keys(block.input).length > 0) {
    state.pendingToolInitialInputs.set(index, block.input)
  }
  return [
    {
      type: 'block_start',
      index,
      blockType: 'tool_use',
      toolUseId: typeof block.id === 'string' ? block.id : '',
      toolName: typeof block.name === 'string' ? block.name : '',
    },
  ]
}

function mapContentBlockStartEvent(
  payload: Record<string, unknown>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  const index = typeof payload.index === 'number' ? payload.index : -1
  const block = isPlainRecord(payload.content_block) ? payload.content_block : null
  if (index < 0 || !block || typeof block.type !== 'string') return []

  if (block.type === 'text') {
    state.activeBlockTypes.set(index, 'text')
    const chunks: LlmStreamChunk[] = [{ type: 'block_start', index, blockType: 'text' }]
    if (typeof block.text === 'string' && block.text.length > 0) {
      chunks.push({ type: 'text_delta', index, text: block.text })
    }
    return chunks
  }
  if (block.type === 'thinking') {
    return mapThinkingBlockStart(index, block, state)
  }
  if (block.type === 'redacted_thinking') {
    return mapRedactedThinkingBlockStart(index, block, state)
  }
  if (block.type === 'tool_use') {
    return mapToolUseBlockStart(index, block, state)
  }
  return []
}

function mapContentBlockDeltaEvent(
  payload: Record<string, unknown>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  const index = typeof payload.index === 'number' ? payload.index : -1
  const delta = isPlainRecord(payload.delta) ? payload.delta : null
  if (index < 0 || !delta || !state.activeBlockTypes.has(index)) return []

  if (delta.type === 'text_delta' && typeof delta.text === 'string') {
    return [{ type: 'text_delta', index, text: delta.text }]
  }
  if (delta.type === 'thinking_delta' && typeof delta.thinking === 'string') {
    return [{ type: 'thinking_delta', index, thinking: delta.thinking }]
  }
  if (
    delta.type === 'signature_delta' &&
    typeof delta.signature === 'string' &&
    delta.signature.length > 0
  ) {
    return [{ type: 'thinking_signature_delta', index, signature: delta.signature }]
  }
  if (delta.type === 'input_json_delta' && typeof delta.partial_json === 'string') {
    state.toolDeltaReceivedIndices.add(index)
    return [{ type: 'tool_input_delta', index, partialJson: delta.partial_json }]
  }
  return []
}

function mapContentBlockStopEvent(
  payload: Record<string, unknown>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  const index = typeof payload.index === 'number' ? payload.index : -1
  if (index < 0 || !state.activeBlockTypes.has(index)) return []

  const chunks: LlmStreamChunk[] = []
  const initialInput = state.pendingToolInitialInputs.get(index)
  if (initialInput !== undefined && !state.toolDeltaReceivedIndices.has(index)) {
    chunks.push({ type: 'tool_input_delta', index, partialJson: JSON.stringify(initialInput) })
  }
  state.pendingToolInitialInputs.delete(index)
  chunks.push({ type: 'block_stop', index })
  return chunks
}

function createAnthropicStreamError(payload: Record<string, unknown>): ElysiaError {
  const errObj = isPlainRecord(payload.error) ? payload.error : {}
  const errorType = typeof errObj.type === 'string' ? errObj.type : 'api_error'
  const message =
    typeof errObj.message === 'string' && errObj.message.length > 0
      ? errObj.message
      : `Anthropic stream error: ${errorType}`

  if (isAnthropicContextOverflowMessage(message, errorType)) {
    return new ElysiaError({
      code: LlmErrorCode.CONTEXT_OVERFLOW,
      domain: ErrorDomain.AGENT,
      message,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
      details: { errorType },
    })
  }
  if (errorType === 'rate_limit_error') {
    return new ElysiaError({
      code: LlmErrorCode.RATE_LIMITED,
      domain: ErrorDomain.AGENT,
      message,
      httpStatus: HTTP_STATUS_RATE_LIMITED,
      retryable: true,
      details: { errorType },
    })
  }
  const isAuthError = errorType === 'authentication_error' || errorType === 'permission_error'
  const httpStatus =
    errorType === 'overloaded_error'
      ? HTTP_STATUS_OVERLOADED
      : errorType === 'authentication_error'
        ? HTTP_STATUS_UNAUTHORIZED
        : errorType === 'permission_error'
          ? HTTP_STATUS_FORBIDDEN
          : HTTP_STATUS_INTERNAL_ERROR
  return new ElysiaError({
    code: LlmErrorCode.UPSTREAM_ERROR,
    domain: ErrorDomain.AGENT,
    message,
    httpStatus,
    retryable: !isAuthError && errorType !== 'invalid_request_error',
    details: { errorType },
  })
}

function mapMessageStartEvent(
  payload: Record<string, unknown>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  const message = isPlainRecord(payload.message) ? payload.message : {}
  if (typeof message.model === 'string' && message.model.length > 0) {
    state.modelId = message.model
  }
  if (isPlainRecord(message.usage)) {
    mergeUsageIntoState(state, message.usage)
  }
  const requestId = typeof message.id === 'string' ? message.id : undefined
  return [{ type: 'message_start', model: state.modelId, ...(requestId ? { requestId } : {}) }]
}

function mapMessageStopEvent(state: AnthropicStreamMapperState): readonly LlmStreamChunk[] {
  const chunks: LlmStreamChunk[] = []
  if (state.hasReceivedUsage && !state.hasEmittedUsage) {
    state.hasEmittedUsage = true
    chunks.push(buildUsageChunkFromState(state))
  }
  state.hasEmittedStop = true
  chunks.push({ type: 'message_stop', finishReason: state.finishReason })
  return chunks
}

function parseSseJsonPayload(trimmed: string): Record<string, unknown> | null {
  let parsed: unknown
  try {
    parsed = JSON.parse(trimmed)
  } catch (error: unknown) {
    throw new ElysiaError({
      code: LlmErrorCode.UPSTREAM_ERROR,
      domain: ErrorDomain.AGENT,
      message: 'Malformed JSON payload received in Anthropic SSE stream',
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: true,
      cause: error,
    })
  }
  return isPlainRecord(parsed) ? parsed : null
}

function applyMessageDeltaEvent(
  payload: Record<string, unknown>,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  const delta = isPlainRecord(payload.delta) ? payload.delta : {}
  if (typeof delta.stop_reason === 'string') {
    state.finishReason = mapAnthropicStopReason(delta.stop_reason)
  }
  if (isPlainRecord(payload.usage)) {
    mergeUsageIntoState(state, payload.usage)
  }
  return []
}

/**
 * Translate a single parsed Anthropic SSE frame (`event` + JSON `data`) into zero or more
 * provider-neutral {@link LlmStreamChunk} items while updating `state`.
 *
 * @param eventName - SSE `event:` line value (falls back to JSON `payload.type`).
 * @param rawData - Raw SSE `data:` JSON string.
 * @param state - Mutable stream state created by {@link createAnthropicStreamMapperState}.
 * @returns Ordered {@link LlmStreamChunk} array emitted for this SSE frame.
 */
export function mapAnthropicSseEventToChunks(
  eventName: string | undefined,
  rawData: string,
  state: AnthropicStreamMapperState,
): readonly LlmStreamChunk[] {
  const trimmed = rawData.trim()
  if (trimmed.length === 0) return []

  const parsed = parseSseJsonPayload(trimmed)
  if (!parsed) return []

  const effectiveType =
    typeof parsed.type === 'string' && parsed.type.length > 0 ? parsed.type : (eventName ?? '')

  switch (effectiveType) {
    case 'message_start':
      return mapMessageStartEvent(parsed, state)
    case 'content_block_start':
      return mapContentBlockStartEvent(parsed, state)
    case 'content_block_delta':
      return mapContentBlockDeltaEvent(parsed, state)
    case 'content_block_stop':
      return mapContentBlockStopEvent(parsed, state)
    case 'message_delta':
      return applyMessageDeltaEvent(parsed, state)
    case 'message_stop':
      return mapMessageStopEvent(state)
    case 'error':
      throw createAnthropicStreamError(parsed)
    default:
      return []
  }
}
