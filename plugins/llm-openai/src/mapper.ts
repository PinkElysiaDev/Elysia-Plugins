import {
  type ContentBlock,
  ContentBlockType,
  FinishReason,
  LlmErrorCode,
  type LlmMessage,
  LlmMessageRole,
  type LlmModelCapabilities,
  type LlmModelInfo,
  type LlmReasoningEffort,
  type LlmStreamChunk,
  type LlmStreamRequest,
  normalizeProviderTokenUsage,
  parseCanonicalModelId,
  type TokenUsageBuckets,
  type ToolResultContentBlock,
} from '@elysia-ai/agent'
import { ElysiaError, ErrorDomain, isPlainRecord } from '@elysia-ai/kernel'
import { normalizeOpenAIModelName, type OpenAIModelEntry } from './config.ts'

const DEFAULT_CONTEXT_WINDOW = 128_000
const REASONING_CONTEXT_WINDOW = 200_000
const LONG_CONTEXT_WINDOW = 1_000_000
const DEFAULT_MAX_OUTPUT_TOKENS = 16_384
const REASONING_MAX_OUTPUT_TOKENS = 32_768
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_RATE_LIMITED = 429
const HTTP_STATUS_BAD_GATEWAY = 502
const SYSTEM_JOIN_SEPARATOR = '\n\n'
const SSE_DONE_SENTINEL = '[DONE]'
const REASONING_EFFORT_OFF: LlmReasoningEffort = 'off'

const CONTEXT_OVERFLOW_CODE = 'context_length_exceeded'
const RATE_LIMIT_CODE = 'rate_limit_exceeded'
const CONTEXT_OVERFLOW_MESSAGE_PATTERN =
  /context[_ ]length|maximum context length|too many tokens|context window/i
const OPENAI_REASONING_MODEL_PATTERN = /^(?:gpt-5|o1|o3|o4)(?:$|[.-])/i
const OPENAI_CHAT_VARIANT_PATTERN = /(?:^|-)chat(?:$|-)/i

/**
 * Stateful translator converting OpenAI SSE JSON payloads into provider-neutral {@link LlmStreamChunk} frames.
 */
export interface OpenAIStreamMapper {
  /**
   * Process a single SSE frame (`event` type + raw `data` string) and return zero or more emitted chunks.
   *
   * @param eventName - Optional SSE `event:` line value (`null` for default `message`).
   * @param rawData - Raw SSE `data:` payload string.
   * @returns Ordered chunks emitted by this frame.
   */
  handleEvent(eventName: string | null, rawData: string): readonly LlmStreamChunk[]
  /**
   * Finalize stream state at HTTP body EOF, closing open blocks and validating clean completion.
   *
   * @returns Trailing chunks required to close the stream.
   * @throws {ElysiaError} With `AGENT_LLM_UPSTREAM_ERROR` (502, retryable) if stream truncated prematurely.
   */
  flush(): readonly LlmStreamChunk[]
}

interface ChatToolCallDraft {
  readonly blockIndex: number
  toolUseId: string
  toolName: string
  hasEmittedStart: boolean
  isClosed: boolean
  readonly pendingArgs: string[]
  readonly accumulatedArgs: string[]
}

interface ResponsesToolItemSlot {
  readonly blockIndex: number
  readonly callId: string
  readonly name: string
  hasReceivedDelta: boolean
  isClosed: boolean
}

/**
 * Determine whether an OpenAI model identifier belongs to the reasoning model family
 * (`gpt-5`, `gpt-5.1`, `o1`, `o3`, `o4` and their dotted/hyphenated variants, excluding
 * `*-chat*` chat-tuned variants) that uses `max_completion_tokens` in Chat Completions
 * and disallows custom `temperature`.
 *
 * @param modelName - Provider-local model name (without `<providerId>/` prefix).
 * @returns `true` when `modelName` matches an OpenAI reasoning model family.
 */
export function isOpenAIReasoningModel(modelName: string): boolean {
  const normalized = modelName.trim()
  if (OPENAI_CHAT_VARIANT_PATTERN.test(normalized)) return false
  return OPENAI_REASONING_MODEL_PATTERN.test(normalized)
}

function isCompleteJsonObject(rawJson: string): boolean {
  const trimmed = rawJson.trim()
  if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) return false
  try {
    return isPlainRecord(JSON.parse(trimmed))
  } catch {
    return false
  }
}

function inferModelCapabilities(modelName: string): LlmModelCapabilities {
  const lower = modelName.toLowerCase()
  const isReasoningFamily =
    isOpenAIReasoningModel(modelName) || lower.includes('reasoner') || lower.includes('deepseek-r1')
  const isGpt41Family = lower.startsWith('gpt-4.1')
  const supportsVision =
    lower.startsWith('gpt-4o') ||
    isGpt41Family ||
    lower.startsWith('gpt-5') ||
    lower.startsWith('o3') ||
    lower.startsWith('o4')

  return Object.freeze({
    contextWindow: isGpt41Family
      ? LONG_CONTEXT_WINDOW
      : isReasoningFamily
        ? REASONING_CONTEXT_WINDOW
        : DEFAULT_CONTEXT_WINDOW,
    maxOutputTokens: isReasoningFamily ? REASONING_MAX_OUTPUT_TOKENS : DEFAULT_MAX_OUTPUT_TOKENS,
    supportsVision,
    supportsTools: true,
    supportsThinking: isReasoningFamily,
    supportsPromptCache: true,
  })
}

/**
 * Construct canonical {@link LlmModelInfo} descriptors for configured OpenAI model entries
 * (supporting both plain string IDs and structured capability override objects).
 *
 * @param providerId - Provider prefix (e.g. `'openai'` or `'ollama'`).
 * @param modelEntries - Model identifiers or structured model entries configured for this provider.
 * @returns Frozen array of {@link LlmModelInfo} entries.
 */
export function buildOpenAIModelList(
  providerId: string,
  modelEntries: readonly (string | OpenAIModelEntry)[],
): readonly LlmModelInfo[] {
  const seenIds = new Set<string>()
  const models: LlmModelInfo[] = []
  for (const rawEntry of modelEntries) {
    const rawName = typeof rawEntry === 'string' ? rawEntry : rawEntry.id
    const modelName = normalizeOpenAIModelName(providerId, rawName)
    if (modelName.length === 0) continue
    const canonicalId = `${providerId}/${modelName}`
    if (seenIds.has(canonicalId)) continue
    seenIds.add(canonicalId)
    const baseCapabilities = inferModelCapabilities(modelName)
    const capabilities: LlmModelCapabilities =
      typeof rawEntry === 'string'
        ? baseCapabilities
        : Object.freeze({
            contextWindow: rawEntry.contextWindow ?? baseCapabilities.contextWindow,
            maxOutputTokens: rawEntry.maxOutputTokens ?? baseCapabilities.maxOutputTokens,
            supportsVision: rawEntry.supportsVision ?? baseCapabilities.supportsVision,
            supportsTools: rawEntry.supportsTools ?? baseCapabilities.supportsTools,
            supportsThinking: rawEntry.supportsThinking ?? baseCapabilities.supportsThinking,
            supportsPromptCache:
              rawEntry.supportsPromptCache ?? baseCapabilities.supportsPromptCache,
          })
    models.push(
      Object.freeze({
        id: canonicalId,
        providerId,
        displayName: typeof rawEntry === 'string' ? modelName : (rawEntry.displayName ?? modelName),
        capabilities,
      }),
    )
  }
  return Object.freeze(models)
}

function readOptionalNumber(
  record: Readonly<Record<string, unknown>>,
  key: string,
): number | undefined {
  const value = record[key]
  return typeof value === 'number' && Number.isFinite(value) ? value : undefined
}

interface RawUsageTotals {
  readonly totalInputTokens: number
  readonly cacheRead: number
  readonly totalOutputTokens: number
  readonly reasoning: number
}

function extractRawOpenAIUsage(rawUsage: unknown): RawUsageTotals | null {
  if (!isPlainRecord(rawUsage)) return null

  const totalInputTokens =
    readOptionalNumber(rawUsage, 'input_tokens') ?? readOptionalNumber(rawUsage, 'prompt_tokens')
  const totalOutputTokens =
    readOptionalNumber(rawUsage, 'output_tokens') ??
    readOptionalNumber(rawUsage, 'completion_tokens')
  if (totalInputTokens === undefined && totalOutputTokens === undefined) {
    return null
  }

  const inputDetails = isPlainRecord(rawUsage.input_tokens_details)
    ? rawUsage.input_tokens_details
    : isPlainRecord(rawUsage.prompt_tokens_details)
      ? rawUsage.prompt_tokens_details
      : undefined
  const outputDetails = isPlainRecord(rawUsage.output_tokens_details)
    ? rawUsage.output_tokens_details
    : isPlainRecord(rawUsage.completion_tokens_details)
      ? rawUsage.completion_tokens_details
      : undefined

  const cacheRead =
    (inputDetails ? readOptionalNumber(inputDetails, 'cached_tokens') : undefined) ??
    readOptionalNumber(rawUsage, 'prompt_cache_hit_tokens') ??
    0
  const reasoning =
    (outputDetails ? readOptionalNumber(outputDetails, 'reasoning_tokens') : undefined) ?? 0

  return {
    totalInputTokens: Math.max(0, totalInputTokens ?? 0),
    cacheRead: Math.max(0, cacheRead),
    totalOutputTokens: Math.max(0, totalOutputTokens ?? 0),
    reasoning: Math.max(0, reasoning),
  }
}

function mergeMonotonicRawUsage(
  current: RawUsageTotals | null,
  incoming: RawUsageTotals,
): RawUsageTotals {
  if (current === null) return incoming
  return {
    totalInputTokens: Math.max(current.totalInputTokens, incoming.totalInputTokens),
    cacheRead: Math.max(current.cacheRead, incoming.cacheRead),
    totalOutputTokens: Math.max(current.totalOutputTokens, incoming.totalOutputTokens),
    reasoning: Math.max(current.reasoning, incoming.reasoning),
  }
}

function rawUsageToBuckets(raw: RawUsageTotals): TokenUsageBuckets {
  return normalizeProviderTokenUsage({
    totalInputTokens: raw.totalInputTokens,
    cacheRead: raw.cacheRead,
    cacheWrite: 0,
    output: raw.totalOutputTokens,
    reasoning: raw.reasoning,
    isReasoningIncludedInOutput: true,
  })
}

/**
 * Normalize either OpenAI Chat Completions (`prompt_tokens`/`completion_tokens`) or Responses API
 * (`input_tokens`/`output_tokens`) usage objects into strictly mutually exclusive {@link TokenUsageBuckets}.
 *
 * Subtracts `cached_tokens` from total input tokens and `reasoning_tokens` from total output tokens
 * so no token is double-counted across buckets.
 *
 * @param rawUsage - Raw OpenAI usage JSON object.
 * @returns Frozen mutually exclusive {@link TokenUsageBuckets}, or `null` if invalid.
 */
export function normalizeOpenAIUsage(rawUsage: unknown): TokenUsageBuckets | null {
  const extracted = extractRawOpenAIUsage(rawUsage)
  return extracted === null ? null : rawUsageToBuckets(extracted)
}

/**
 * Map an OpenAI Chat Completions `finish_reason` string into a canonical {@link FinishReason}.
 *
 * @param rawReason - Raw provider `finish_reason` string.
 * @returns Normalized {@link FinishReason}.
 */
export function mapChatFinishReason(rawReason: unknown): FinishReason {
  switch (rawReason) {
    case 'length':
      return FinishReason.LENGTH
    case 'tool_calls':
    case 'function_call':
      return FinishReason.TOOL_USE
    case 'content_filter':
      return FinishReason.CONTENT_FILTER
    default:
      return FinishReason.STOP
  }
}

/**
 * Map an OpenAI Responses API `incomplete_details.reason` string into a canonical {@link FinishReason}.
 *
 * @param rawReason - Raw `incomplete_details.reason` string.
 * @returns Normalized {@link FinishReason}.
 */
export function mapResponsesIncompleteReason(rawReason: unknown): FinishReason {
  return rawReason === 'content_filter' ? FinishReason.CONTENT_FILTER : FinishReason.LENGTH
}

function serializeToolResultContent(block: ToolResultContentBlock): string {
  const parts: string[] = []
  for (const nested of block.content) {
    if (nested.type === ContentBlockType.TEXT) {
      parts.push(nested.text)
    } else if (nested.type === ContentBlockType.FILE) {
      parts.push(`[File: ${nested.name} (${nested.mimeType}) ref=${nested.ref}]`)
    } else {
      parts.push(JSON.stringify(nested))
    }
  }
  return parts.join('\n')
}

function formatImageUrl(block: Extract<ContentBlock, { readonly type: 'image' }>): string | null {
  if (block.url && block.url.length > 0) return block.url
  if (block.dataBase64 && block.dataBase64.length > 0) {
    return `data:${block.mimeType};base64,${block.dataBase64}`
  }
  return null
}

function extractJoinedTextBlocks(blocks: readonly ContentBlock[]): string {
  return blocks
    .filter((block) => block.type === ContentBlockType.TEXT)
    .map((block) => block.text)
    .join('\n')
}

function mapChatUserNonToolBlocks(blocks: readonly ContentBlock[]): string | readonly unknown[] {
  const hasImage = blocks.some((block) => block.type === ContentBlockType.IMAGE)
  if (!hasImage) {
    return blocks
      .map((block) =>
        block.type === ContentBlockType.TEXT
          ? block.text
          : block.type === ContentBlockType.FILE
            ? `[File: ${block.name} (${block.mimeType}) ref=${block.ref}]`
            : JSON.stringify(block),
      )
      .join('\n')
  }

  const parts: unknown[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TEXT) {
      parts.push({ type: 'text', text: block.text })
    } else if (block.type === ContentBlockType.IMAGE) {
      const url = formatImageUrl(block)
      if (url) parts.push({ type: 'image_url', image_url: { url } })
    } else if (block.type === ContentBlockType.FILE) {
      parts.push({
        type: 'text',
        text: `[File: ${block.name} (${block.mimeType}) ref=${block.ref}]`,
      })
    }
  }
  return parts
}

function mapChatUserMessage(blocks: readonly ContentBlock[]): readonly Record<string, unknown>[] {
  const output: Record<string, unknown>[] = []
  const regularBlocks: ContentBlock[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TOOL_RESULT) {
      output.push({
        role: 'tool',
        tool_call_id: block.toolUseId,
        content: serializeToolResultContent(block),
      })
    } else {
      regularBlocks.push(block)
    }
  }
  if (regularBlocks.length > 0) {
    output.push({ role: 'user', content: mapChatUserNonToolBlocks(regularBlocks) })
  }
  return output
}

function mapChatAssistantMessage(
  blocks: readonly ContentBlock[],
): readonly Record<string, unknown>[] {
  const textParts: string[] = []
  const toolCalls: Record<string, unknown>[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TEXT) {
      textParts.push(block.text)
    } else if (block.type === ContentBlockType.TOOL_USE) {
      toolCalls.push({
        id: block.id,
        type: 'function',
        function: { name: block.name, arguments: JSON.stringify(block.input) },
      })
    }
  }
  if (textParts.length === 0 && toolCalls.length === 0) return []
  const assistantMessage: Record<string, unknown> = {
    role: 'assistant',
    content: textParts.length > 0 ? textParts.join('') : null,
  }
  if (toolCalls.length > 0) {
    assistantMessage.tool_calls = toolCalls
  }
  return [assistantMessage]
}

function mapChatMessage(message: LlmMessage): readonly Record<string, unknown>[] {
  if (message.role === LlmMessageRole.SYSTEM) {
    const text = extractJoinedTextBlocks(message.content)
    return text.length > 0 ? [{ role: 'system', content: text }] : []
  }
  if (message.role === LlmMessageRole.USER) {
    return mapChatUserMessage(message.content)
  }
  return mapChatAssistantMessage(message.content)
}

function joinSystemSections(sections: readonly string[]): string {
  return sections
    .map((block) => block.trim())
    .filter((block) => block.length > 0)
    .join(SYSTEM_JOIN_SEPARATOR)
}

/**
 * Translate a provider-neutral {@link LlmStreamRequest} into an OpenAI Chat Completions JSON body.
 *
 * @param req - Streaming inference request from `ctx.llm`.
 * @param options - Optional toggle controlling `stream_options.include_usage`.
 * @returns Plain JSON-serializable request payload for `POST /chat/completions`.
 */
export function mapRequestToChatCompletionsPayload(
  req: LlmStreamRequest,
  options?: { readonly includeStreamUsageOption?: boolean },
): Record<string, unknown> {
  const { modelName } = parseCanonicalModelId(req.modelId)
  const messages: Record<string, unknown>[] = []
  const systemText = joinSystemSections(req.system)
  if (systemText.length > 0) {
    messages.push({ role: 'system', content: systemText })
  }
  for (const message of req.messages) {
    messages.push(...mapChatMessage(message))
  }

  const payload: Record<string, unknown> = { model: modelName, messages, stream: true }
  if (options?.includeStreamUsageOption !== false) {
    payload.stream_options = { include_usage: true }
  }
  if (req.tools && req.tools.length > 0) {
    payload.tools = req.tools.map((tool) => ({
      type: 'function',
      function: { name: tool.name, description: tool.description, parameters: tool.inputSchema },
    }))
  }
  const isReasoningModel = isOpenAIReasoningModel(modelName)
  if (req.maxOutputTokens !== undefined) {
    if (isReasoningModel) {
      payload.max_completion_tokens = req.maxOutputTokens
    } else {
      payload.max_tokens = req.maxOutputTokens
    }
  }
  if (req.temperature !== undefined && !isReasoningModel) {
    payload.temperature = req.temperature
  }
  if (req.reasoningEffort && req.reasoningEffort !== REASONING_EFFORT_OFF) {
    payload.reasoning_effort = req.reasoningEffort
  }
  return payload
}

function mapResponsesUserContent(
  blocks: readonly ContentBlock[],
): readonly Record<string, unknown>[] {
  const parts: Record<string, unknown>[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TEXT) {
      parts.push({ type: 'input_text', text: block.text })
    } else if (block.type === ContentBlockType.IMAGE) {
      const url = formatImageUrl(block)
      if (url) parts.push({ type: 'input_image', image_url: url })
    } else if (block.type === ContentBlockType.FILE) {
      parts.push({
        type: 'input_text',
        text: `[File: ${block.name} (${block.mimeType}) ref=${block.ref}]`,
      })
    }
  }
  return parts
}

function mapResponsesUserMessage(
  blocks: readonly ContentBlock[],
): readonly Record<string, unknown>[] {
  const items: Record<string, unknown>[] = []
  const regularBlocks: ContentBlock[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TOOL_RESULT) {
      items.push({
        type: 'function_call_output',
        call_id: block.toolUseId,
        output: serializeToolResultContent(block),
      })
    } else {
      regularBlocks.push(block)
    }
  }
  const contentParts = mapResponsesUserContent(regularBlocks)
  if (contentParts.length > 0) {
    items.push({ type: 'message', role: 'user', content: contentParts })
  }
  return items
}

function mapResponsesAssistantMessage(
  blocks: readonly ContentBlock[],
): readonly Record<string, unknown>[] {
  const items: Record<string, unknown>[] = []
  const textParts: Record<string, unknown>[] = []
  for (const block of blocks) {
    if (block.type === ContentBlockType.TEXT) {
      textParts.push({ type: 'output_text', text: block.text })
    } else if (block.type === ContentBlockType.TOOL_USE) {
      items.push({
        type: 'function_call',
        call_id: block.id,
        name: block.name,
        arguments: JSON.stringify(block.input),
      })
    }
  }
  if (textParts.length > 0) {
    items.unshift({ type: 'message', role: 'assistant', content: textParts })
  }
  return items
}

function mapResponsesMessage(message: LlmMessage): readonly Record<string, unknown>[] {
  if (message.role === LlmMessageRole.SYSTEM) {
    const text = extractJoinedTextBlocks(message.content)
    return text.length > 0
      ? [{ type: 'message', role: 'system', content: [{ type: 'input_text', text }] }]
      : []
  }
  if (message.role === LlmMessageRole.USER) {
    return mapResponsesUserMessage(message.content)
  }
  return mapResponsesAssistantMessage(message.content)
}

/**
 * Translate a provider-neutral {@link LlmStreamRequest} into an OpenAI Responses API JSON body.
 *
 * @param req - Streaming inference request from `ctx.llm`.
 * @returns Plain JSON-serializable request payload for `POST /responses`.
 */
export function mapRequestToResponsesPayload(req: LlmStreamRequest): Record<string, unknown> {
  const { modelName } = parseCanonicalModelId(req.modelId)
  const inputItems: Record<string, unknown>[] = []
  for (const message of req.messages) {
    inputItems.push(...mapResponsesMessage(message))
  }

  const payload: Record<string, unknown> = { model: modelName, input: inputItems, stream: true }
  const instructions = joinSystemSections(req.system)
  if (instructions.length > 0) payload.instructions = instructions
  if (req.tools && req.tools.length > 0) {
    payload.tools = req.tools.map((tool) => ({
      type: 'function',
      name: tool.name,
      description: tool.description,
      parameters: tool.inputSchema,
    }))
  }
  const isReasoningModel = isOpenAIReasoningModel(modelName)
  if (req.maxOutputTokens !== undefined) payload.max_output_tokens = req.maxOutputTokens
  if (req.temperature !== undefined && !isReasoningModel) {
    payload.temperature = req.temperature
  }
  if (req.reasoningEffort && req.reasoningEffort !== REASONING_EFFORT_OFF) {
    payload.reasoning = { effort: req.reasoningEffort }
  }
  return payload
}

function createStreamProtocolError(
  message: string,
  code: LlmErrorCode = LlmErrorCode.UPSTREAM_ERROR,
  httpStatus: number = HTTP_STATUS_BAD_GATEWAY,
  retryable: boolean = true,
): ElysiaError {
  return new ElysiaError({
    code,
    domain: ErrorDomain.AGENT,
    message,
    httpStatus,
    retryable,
  })
}

function classifyInlineStreamError(rawError: unknown, fallbackMessage: string): ElysiaError {
  const errorRecord = isPlainRecord(rawError) ? rawError : undefined
  const errorCode = typeof errorRecord?.code === 'string' ? errorRecord.code : ''
  const message =
    typeof errorRecord?.message === 'string' && errorRecord.message.length > 0
      ? errorRecord.message
      : fallbackMessage

  if (errorCode === CONTEXT_OVERFLOW_CODE || CONTEXT_OVERFLOW_MESSAGE_PATTERN.test(message)) {
    return createStreamProtocolError(
      message,
      LlmErrorCode.CONTEXT_OVERFLOW,
      HTTP_STATUS_BAD_REQUEST,
      false,
    )
  }
  if (errorCode === RATE_LIMIT_CODE) {
    return createStreamProtocolError(
      message,
      LlmErrorCode.RATE_LIMITED,
      HTTP_STATUS_RATE_LIMITED,
      true,
    )
  }
  return createStreamProtocolError(message)
}

function parseSseJsonObject(rawData: string, protocolLabel: string): Record<string, unknown> {
  let parsed: unknown
  try {
    parsed = JSON.parse(rawData)
  } catch (error: unknown) {
    throw createStreamProtocolError(
      `Malformed JSON in ${protocolLabel} SSE frame: ${error instanceof Error ? error.message : String(error)}`,
    )
  }
  if (!isPlainRecord(parsed)) {
    throw createStreamProtocolError(`Expected JSON object in ${protocolLabel} SSE frame`)
  }
  return parsed
}

class ChatCompletionsStreamMapperImpl implements OpenAIStreamMapper {
  private readonly canonicalModelId: string
  private hasEmittedStart = false
  private hasEmittedStop = false
  private hasReceivedDone = false
  private nextBlockIndex = 0
  private thinkingBlockIndex: number | null = null
  private textBlockIndex: number | null = null
  private pendingFinishReason: FinishReason | null = null
  private bufferedUsage: RawUsageTotals | null = null
  private readonly openBlockIndices = new Set<number>()
  private readonly toolDrafts = new Map<number, ChatToolCallDraft>()

  constructor(canonicalModelId: string) {
    this.canonicalModelId = canonicalModelId
  }

  handleEvent(_eventName: string | null, rawData: string): readonly LlmStreamChunk[] {
    if (this.hasEmittedStop) return []
    const trimmed = rawData.trim()
    if (trimmed.length === 0) return []
    if (trimmed === SSE_DONE_SENTINEL) {
      if (!this.hasEmittedStart) {
        throw createStreamProtocolError(
          'OpenAI Chat Completions stream ended with [DONE] before emitting any data chunk',
        )
      }
      this.hasReceivedDone = true
      return this.finalizeStream()
    }

    const payload = parseSseJsonObject(trimmed, 'OpenAI Chat Completions')
    if (payload.error !== undefined) {
      throw classifyInlineStreamError(payload.error, 'OpenAI Chat Completions stream error')
    }

    const chunks: LlmStreamChunk[] = []
    this.ensureMessageStart(payload, chunks)
    this.processFirstChoice(payload, chunks)
    const rawUsage = extractRawOpenAIUsage(payload.usage)
    if (rawUsage !== null) {
      this.bufferedUsage = mergeMonotonicRawUsage(this.bufferedUsage, rawUsage)
    }
    return chunks
  }

  flush(): readonly LlmStreamChunk[] {
    if (this.hasEmittedStop) return []
    if (!this.hasReceivedDone && this.pendingFinishReason === null) {
      throw createStreamProtocolError(
        'OpenAI Chat Completions stream ended unexpectedly before completion marker',
      )
    }
    return this.finalizeStream()
  }

  private ensureMessageStart(
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    if (this.hasEmittedStart) return
    this.hasEmittedStart = true
    const requestId = typeof payload.id === 'string' ? payload.id : undefined
    chunks.push({ type: 'message_start', model: this.canonicalModelId, requestId })
  }

  private processFirstChoice(
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const choices = Array.isArray(payload.choices) ? payload.choices : []
    const firstChoice = isPlainRecord(choices[0]) ? choices[0] : undefined
    if (!firstChoice) return
    const delta = isPlainRecord(firstChoice.delta) ? firstChoice.delta : undefined
    if (delta) {
      this.appendThinkingDelta(delta, chunks)
      this.appendTextDelta(delta, chunks)
      this.appendToolCallDeltas(delta.tool_calls, chunks)
    }
    if (typeof firstChoice.finish_reason === 'string') {
      this.pendingFinishReason = mapChatFinishReason(firstChoice.finish_reason)
      if (this.pendingFinishReason === FinishReason.TOOL_USE) {
        this.closeAllToolDrafts(chunks)
      }
    }
  }

  private appendThinkingDelta(
    delta: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const reasoning =
      typeof delta.reasoning_content === 'string'
        ? delta.reasoning_content
        : typeof delta.reasoning === 'string'
          ? delta.reasoning
          : ''
    if (reasoning.length === 0) return
    if (this.thinkingBlockIndex === null) {
      this.thinkingBlockIndex = this.allocateOpenBlock('thinking', chunks)
    }
    chunks.push({ type: 'thinking_delta', index: this.thinkingBlockIndex, thinking: reasoning })
  }

  private appendTextDelta(
    delta: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    if (typeof delta.content !== 'string' || delta.content.length === 0) return
    this.closeOpenBlock(this.thinkingBlockIndex, chunks)
    this.thinkingBlockIndex = null
    if (this.textBlockIndex === null) {
      this.textBlockIndex = this.allocateOpenBlock('text', chunks)
    }
    chunks.push({ type: 'text_delta', index: this.textBlockIndex, text: delta.content })
  }

  private allocateOpenBlock(blockType: 'text' | 'thinking', chunks: LlmStreamChunk[]): number {
    const blockIndex = this.nextBlockIndex
    this.nextBlockIndex += 1
    this.openBlockIndices.add(blockIndex)
    chunks.push({ type: 'block_start', index: blockIndex, blockType })
    return blockIndex
  }

  private closeOpenBlock(index: number | null, chunks: LlmStreamChunk[]): void {
    if (index === null || !this.openBlockIndices.has(index)) return
    this.openBlockIndices.delete(index)
    chunks.push({ type: 'block_stop', index })
  }

  private appendToolCallDeltas(rawToolCalls: unknown, chunks: LlmStreamChunk[]): void {
    if (!Array.isArray(rawToolCalls)) return
    this.closeOpenBlock(this.thinkingBlockIndex, chunks)
    this.thinkingBlockIndex = null
    this.closeOpenBlock(this.textBlockIndex, chunks)
    this.textBlockIndex = null
    for (const rawItem of rawToolCalls) {
      if (!isPlainRecord(rawItem)) continue
      this.applySingleToolDelta(rawItem, chunks)
    }
  }

  private resolveToolCallIndex(rawItem: Readonly<Record<string, unknown>>): number {
    if (typeof rawItem.index === 'number') return rawItem.index
    if (typeof rawItem.id === 'string' && rawItem.id.length > 0) {
      return this.toolDrafts.size
    }
    return Math.max(0, this.toolDrafts.size - 1)
  }

  private mergeToolDeltaMetadata(
    draft: ChatToolCallDraft,
    rawItem: Readonly<Record<string, unknown>>,
  ): void {
    if (typeof rawItem.id === 'string' && rawItem.id.length > 0) {
      draft.toolUseId = rawItem.id
    }
    const fnRecord = isPlainRecord(rawItem.function) ? rawItem.function : undefined
    if (typeof fnRecord?.name === 'string' && fnRecord.name.length > 0) {
      draft.toolName = `${draft.toolName}${fnRecord.name}`
    }
  }

  private applySingleToolDelta(
    rawItem: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const callIndex = this.resolveToolCallIndex(rawItem)
    const isNewCallIndex = !this.toolDrafts.has(callIndex)
    this.flushOtherUnstartedToolDrafts(callIndex, chunks)
    if (isNewCallIndex) {
      this.closeCompletedPrecedingToolDrafts(callIndex, chunks)
    }
    const draft = this.getOrCreateToolDraft(callIndex)
    if (draft.isClosed) return
    this.mergeToolDeltaMetadata(draft, rawItem)
    const fnRecord = isPlainRecord(rawItem.function) ? rawItem.function : undefined
    const partialArgs = typeof fnRecord?.arguments === 'string' ? fnRecord.arguments : ''
    if (partialArgs.length === 0) return
    draft.accumulatedArgs.push(partialArgs)
    if (!draft.hasEmittedStart && draft.toolName.length > 0) {
      this.emitToolStartAndFlushBuffer(draft, callIndex, chunks)
    }
    if (draft.hasEmittedStart) {
      chunks.push({ type: 'tool_input_delta', index: draft.blockIndex, partialJson: partialArgs })
      return
    }
    draft.pendingArgs.push(partialArgs)
  }

  private flushOtherUnstartedToolDrafts(activeCallIndex: number, chunks: LlmStreamChunk[]): void {
    for (const [callIndex, draft] of this.toolDrafts.entries()) {
      if (callIndex !== activeCallIndex && !draft.hasEmittedStart && draft.toolName.length > 0) {
        this.emitToolStartAndFlushBuffer(draft, callIndex, chunks)
      }
    }
  }

  private closeCompletedPrecedingToolDrafts(
    activeCallIndex: number,
    chunks: LlmStreamChunk[],
  ): void {
    const ordered = [...this.toolDrafts.entries()].sort(([left], [right]) => left - right)
    for (const [prevCallIndex, draft] of ordered) {
      if (prevCallIndex >= activeCallIndex || draft.isClosed || !draft.hasEmittedStart) {
        continue
      }
      if (isCompleteJsonObject(draft.accumulatedArgs.join(''))) {
        this.closeToolDraft(draft, chunks)
      }
    }
  }

  private closeAllToolDrafts(chunks: LlmStreamChunk[]): void {
    const ordered = [...this.toolDrafts.entries()].sort(([left], [right]) => left - right)
    for (const [callIndex, draft] of ordered) {
      if (draft.isClosed) continue
      if (!draft.hasEmittedStart) {
        this.emitToolStartAndFlushBuffer(draft, callIndex, chunks)
      }
      this.closeToolDraft(draft, chunks)
    }
  }

  private closeToolDraft(draft: ChatToolCallDraft, chunks: LlmStreamChunk[]): void {
    if (draft.isClosed) return
    draft.isClosed = true
    this.closeOpenBlock(draft.blockIndex, chunks)
  }

  private getOrCreateToolDraft(callIndex: number): ChatToolCallDraft {
    let draft = this.toolDrafts.get(callIndex)
    if (!draft) {
      draft = {
        blockIndex: this.nextBlockIndex,
        toolUseId: '',
        toolName: '',
        hasEmittedStart: false,
        isClosed: false,
        pendingArgs: [],
        accumulatedArgs: [],
      }
      this.nextBlockIndex += 1
      this.toolDrafts.set(callIndex, draft)
    }
    return draft
  }

  private emitToolStartAndFlushBuffer(
    draft: ChatToolCallDraft,
    callIndex: number,
    chunks: LlmStreamChunk[],
  ): void {
    draft.hasEmittedStart = true
    this.openBlockIndices.add(draft.blockIndex)
    chunks.push({
      type: 'block_start',
      index: draft.blockIndex,
      blockType: 'tool_use',
      toolUseId: draft.toolUseId || `call_${String(callIndex)}`,
      toolName: draft.toolName,
    })
    for (const buffered of draft.pendingArgs.splice(0)) {
      chunks.push({ type: 'tool_input_delta', index: draft.blockIndex, partialJson: buffered })
    }
  }

  private finalizeStream(): readonly LlmStreamChunk[] {
    if (this.hasEmittedStop) return []
    const chunks: LlmStreamChunk[] = []
    this.closeAllToolDrafts(chunks)
    for (const blockIndex of [...this.openBlockIndices].sort((left, right) => left - right)) {
      chunks.push({ type: 'block_stop', index: blockIndex })
    }
    this.openBlockIndices.clear()
    if (this.bufferedUsage !== null) {
      chunks.push({ type: 'usage', usage: rawUsageToBuckets(this.bufferedUsage) })
    }
    this.hasEmittedStop = true
    const finalReason =
      this.pendingFinishReason ??
      (this.toolDrafts.size > 0 ? FinishReason.TOOL_USE : FinishReason.STOP)
    chunks.push({ type: 'message_stop', finishReason: finalReason })
    return chunks
  }
}

class ResponsesStreamMapperImpl implements OpenAIStreamMapper {
  private readonly canonicalModelId: string
  private hasEmittedStart = false
  private hasEmittedStop = false
  private hasToolCalls = false
  private nextBlockIndex = 0
  private thinkingBlockIndex: number | null = null
  private textBlockIndex: number | null = null
  private readonly openBlockIndices = new Set<number>()
  private readonly toolByItemId = new Map<string, ResponsesToolItemSlot>()
  private readonly toolByOutputIndex = new Map<number, ResponsesToolItemSlot>()

  constructor(canonicalModelId: string) {
    this.canonicalModelId = canonicalModelId
  }

  handleEvent(eventName: string | null, rawData: string): readonly LlmStreamChunk[] {
    if (this.hasEmittedStop) return []
    const trimmed = rawData.trim()
    if (trimmed.length === 0 || trimmed === SSE_DONE_SENTINEL) return []

    const payload = parseSseJsonObject(trimmed, 'OpenAI Responses')
    const eventType = typeof payload.type === 'string' ? payload.type : (eventName ?? '')
    if (eventType === 'error') {
      throw classifyInlineStreamError(payload.error ?? payload, 'OpenAI Responses stream error')
    }

    const chunks: LlmStreamChunk[] = []
    const responseObj = isPlainRecord(payload.response) ? payload.response : undefined
    this.ensureStart(typeof responseObj?.id === 'string' ? responseObj.id : undefined, chunks)
    this.dispatchEvent(eventType, payload, chunks)
    return chunks
  }

  flush(): readonly LlmStreamChunk[] {
    if (this.hasEmittedStop) return []
    throw createStreamProtocolError(
      'OpenAI Responses stream ended unexpectedly before response.completed or response.incomplete',
    )
  }

  private ensureStart(requestId: string | undefined, chunks: LlmStreamChunk[]): void {
    if (this.hasEmittedStart) return
    this.hasEmittedStart = true
    chunks.push({ type: 'message_start', model: this.canonicalModelId, requestId })
  }

  private dispatchEvent(
    eventType: string,
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    switch (eventType) {
      case 'response.created':
        return
      case 'response.reasoning_summary_text.delta':
      case 'response.reasoning_text.delta':
        this.handleThinkingDelta(payload.delta, chunks)
        return
      case 'response.reasoning_summary_text.done':
      case 'response.reasoning_text.done':
        this.closeBlock(this.thinkingBlockIndex, chunks)
        this.thinkingBlockIndex = null
        return
      case 'response.output_text.delta':
        this.handleOutputTextDelta(payload.delta, chunks)
        return
      case 'response.output_text.done':
        this.closeBlock(this.textBlockIndex, chunks)
        this.textBlockIndex = null
        return
      case 'response.output_item.added':
        this.handleOutputItemAdded(payload, chunks)
        return
      case 'response.function_call_arguments.delta':
      case 'response.function_call_arguments.done':
        this.handleFunctionArgsEvent(eventType, payload, chunks)
        return
      case 'response.output_item.done':
        this.handleOutputItemDone(payload, chunks)
        return
      case 'response.completed':
      case 'response.incomplete':
      case 'response.failed':
        this.handleTerminalResponseEvent(eventType, payload, chunks)
        return
      default:
        return
    }
  }

  private handleThinkingDelta(rawDelta: unknown, chunks: LlmStreamChunk[]): void {
    if (typeof rawDelta !== 'string' || rawDelta.length === 0) return
    if (this.thinkingBlockIndex === null) {
      this.thinkingBlockIndex = this.nextBlockIndex
      this.nextBlockIndex += 1
      this.openBlockIndices.add(this.thinkingBlockIndex)
      chunks.push({ type: 'block_start', index: this.thinkingBlockIndex, blockType: 'thinking' })
    }
    chunks.push({ type: 'thinking_delta', index: this.thinkingBlockIndex, thinking: rawDelta })
  }

  private handleOutputTextDelta(rawDelta: unknown, chunks: LlmStreamChunk[]): void {
    if (typeof rawDelta !== 'string' || rawDelta.length === 0) return
    this.closeBlock(this.thinkingBlockIndex, chunks)
    this.thinkingBlockIndex = null
    if (this.textBlockIndex === null) {
      this.textBlockIndex = this.nextBlockIndex
      this.nextBlockIndex += 1
      this.openBlockIndices.add(this.textBlockIndex)
      chunks.push({ type: 'block_start', index: this.textBlockIndex, blockType: 'text' })
    }
    chunks.push({ type: 'text_delta', index: this.textBlockIndex, text: rawDelta })
  }

  private handleOutputItemAdded(
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const item = isPlainRecord(payload.item) ? payload.item : undefined
    if (!item) return
    if (item.type !== 'function_call') return
    this.closeBlock(this.thinkingBlockIndex, chunks)
    this.thinkingBlockIndex = null
    this.closeBlock(this.textBlockIndex, chunks)
    this.textBlockIndex = null
    this.hasToolCalls = true
    const blockIndex = this.nextBlockIndex
    this.nextBlockIndex += 1
    const callId =
      typeof item.call_id === 'string' && item.call_id.length > 0
        ? item.call_id
        : `call_${String(blockIndex)}`
    const name = typeof item.name === 'string' ? item.name : ''
    const slot: ResponsesToolItemSlot = {
      blockIndex,
      callId,
      name,
      hasReceivedDelta: false,
      isClosed: false,
    }
    if (typeof item.id === 'string' && item.id.length > 0) this.toolByItemId.set(item.id, slot)
    if (typeof payload.output_index === 'number') {
      this.toolByOutputIndex.set(payload.output_index, slot)
    }

    this.openBlockIndices.add(blockIndex)
    chunks.push({
      type: 'block_start',
      index: blockIndex,
      blockType: 'tool_use',
      toolUseId: callId,
      toolName: name,
    })
    if (typeof item.arguments === 'string' && item.arguments.length > 0) {
      slot.hasReceivedDelta = true
      chunks.push({ type: 'tool_input_delta', index: blockIndex, partialJson: item.arguments })
    }
  }

  private handleFunctionArgsEvent(
    eventType: string,
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const slot = this.resolveToolSlot(payload)
    if (!slot || slot.isClosed) return
    if (eventType === 'response.function_call_arguments.delta') {
      if (typeof payload.delta === 'string' && payload.delta.length > 0) {
        slot.hasReceivedDelta = true
        chunks.push({
          type: 'tool_input_delta',
          index: slot.blockIndex,
          partialJson: payload.delta,
        })
      }
      return
    }
    if (
      !slot.hasReceivedDelta &&
      typeof payload.arguments === 'string' &&
      payload.arguments.length > 0
    ) {
      slot.hasReceivedDelta = true
      chunks.push({
        type: 'tool_input_delta',
        index: slot.blockIndex,
        partialJson: payload.arguments,
      })
    }
    slot.isClosed = true
    this.closeBlock(slot.blockIndex, chunks)
  }

  private handleOutputItemDone(
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const slot = this.resolveToolSlot(payload)
    if (!slot || slot.isClosed) return
    const item = isPlainRecord(payload.item) ? payload.item : undefined
    if (
      !slot.hasReceivedDelta &&
      typeof item?.arguments === 'string' &&
      item.arguments.length > 0
    ) {
      slot.hasReceivedDelta = true
      chunks.push({ type: 'tool_input_delta', index: slot.blockIndex, partialJson: item.arguments })
    }
    slot.isClosed = true
    this.closeBlock(slot.blockIndex, chunks)
  }

  private handleTerminalResponseEvent(
    eventType: string,
    payload: Readonly<Record<string, unknown>>,
    chunks: LlmStreamChunk[],
  ): void {
    const responseObj = isPlainRecord(payload.response) ? payload.response : payload
    if (eventType === 'response.failed') {
      throw classifyInlineStreamError(
        responseObj.error ?? payload.error,
        'OpenAI Responses stream failed',
      )
    }
    this.closeAllOpenBlocks(chunks)
    const usage = normalizeOpenAIUsage(responseObj.usage)
    if (usage !== null) chunks.push({ type: 'usage', usage })
    this.hasEmittedStop = true
    if (eventType === 'response.incomplete') {
      const details = isPlainRecord(responseObj.incomplete_details)
        ? responseObj.incomplete_details
        : undefined
      chunks.push({
        type: 'message_stop',
        finishReason: mapResponsesIncompleteReason(details?.reason),
      })
      return
    }
    const finishReason = this.hasToolCalls ? FinishReason.TOOL_USE : FinishReason.STOP
    chunks.push({ type: 'message_stop', finishReason })
  }

  private resolveToolSlot(
    payload: Readonly<Record<string, unknown>>,
  ): ResponsesToolItemSlot | undefined {
    if (typeof payload.item_id === 'string') {
      const byId = this.toolByItemId.get(payload.item_id)
      if (byId) return byId
    }
    const item = isPlainRecord(payload.item) ? payload.item : undefined
    if (typeof item?.id === 'string') {
      const byNestedId = this.toolByItemId.get(item.id)
      if (byNestedId) return byNestedId
    }
    if (typeof payload.output_index === 'number') {
      return this.toolByOutputIndex.get(payload.output_index)
    }
    return undefined
  }

  private closeBlock(index: number | null, chunks: LlmStreamChunk[]): void {
    if (index === null || !this.openBlockIndices.has(index)) return
    this.openBlockIndices.delete(index)
    chunks.push({ type: 'block_stop', index })
  }

  private closeAllOpenBlocks(chunks: LlmStreamChunk[]): void {
    for (const index of [...this.openBlockIndices].sort((left, right) => left - right)) {
      chunks.push({ type: 'block_stop', index })
    }
    this.openBlockIndices.clear()
    this.thinkingBlockIndex = null
    this.textBlockIndex = null
  }
}

/**
 * Create a stateful SSE-to-{@link LlmStreamChunk} mapper for OpenAI Chat Completions streams.
 *
 * @param canonicalModelId - Canonical `<providerId>/<modelName>` identifier for `message_start`.
 * @returns Stateful {@link OpenAIStreamMapper}.
 */
export function createChatCompletionsStreamMapper(canonicalModelId: string): OpenAIStreamMapper {
  return new ChatCompletionsStreamMapperImpl(canonicalModelId)
}

/**
 * Create a stateful SSE-to-{@link LlmStreamChunk} mapper for OpenAI Responses API streams.
 *
 * @param canonicalModelId - Canonical `<providerId>/<modelName>` identifier for `message_start`.
 * @returns Stateful {@link OpenAIStreamMapper}.
 */
export function createResponsesStreamMapper(canonicalModelId: string): OpenAIStreamMapper {
  return new ResponsesStreamMapperImpl(canonicalModelId)
}
