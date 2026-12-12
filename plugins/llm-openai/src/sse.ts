import { LlmErrorCode, raceWithAbortSignal } from '@elysia-ai/agent'
import { ConfigErrorCode, ElysiaError, ErrorDomain } from '@elysia-ai/kernel'

/** Default maximum buffered UTF-8 bytes allowed for a single SSE frame (4 MiB). */
export const DEFAULT_MAX_SSE_EVENT_BYTES = 4 * 1024 * 1024

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_BAD_GATEWAY = 502
const SSE_EVENT_FIELD = 'event'
const SSE_DATA_FIELD = 'data'
const SSE_COMMENT_PREFIX = ':'
const SSE_FIELD_DELIMITER = ':'
const UTF8_ENCODING = 'utf-8'
const NEWLINE_CHAR = '\n'
const CR_CHAR = '\r'
const SPACE_CHAR = ' '
const CR_LINE_ENDING_PATTERN = /\r\n|\r/g

/**
 * Single parsed Server-Sent Events frame emitted by {@link parseSseStream}.
 */
export interface SseFrame {
  /** Optional SSE `event:` type, or `null` when omitted. */
  readonly event: string | null
  /** Joined `data:` lines for this frame. */
  readonly data: string
}

/**
 * Options controlling {@link parseSseStream} buffer bounds and cancellation.
 */
export interface ParseSseStreamOptions {
  /** Cancellation signal raced against every chunk read. */
  readonly signal: AbortSignal
  /** Maximum UTF-8 bytes permitted in a single buffered line/frame (defaults to `4 MiB`). */
  readonly maxEventBytes?: number
}

interface SseParserBuffer {
  remainder: string
  hasPendingCr: boolean
  eventName: string | null
  dataLines: string[]
  bufferedBytes: number
}

/**
 * Validate that a caller-supplied `maxEventBytes` ceiling is a positive safe integer.
 *
 * @param maxEventBytes - Candidate byte ceiling.
 * @returns Validated positive integer ceiling.
 * @throws {ElysiaError} With `CONFIG_VALIDATION_FAILED` (400) if `NaN`, non-integer, or `<= 0`.
 */
export function validateMaxSseEventBytes(maxEventBytes: number): number {
  if (!Number.isSafeInteger(maxEventBytes) || maxEventBytes <= 0) {
    throw new ElysiaError({
      code: ConfigErrorCode.VALIDATION_FAILED,
      domain: ErrorDomain.CONFIG,
      message: 'maxSseEventBytes must be a positive safe integer',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
      details: { maxEventBytes },
    })
  }
  return maxEventBytes
}

function createSseOverflowError(maxEventBytes: number): ElysiaError {
  return new ElysiaError({
    code: LlmErrorCode.UPSTREAM_ERROR,
    domain: ErrorDomain.AGENT,
    message: `OpenAI SSE frame exceeded maximum allowed size of ${String(maxEventBytes)} bytes`,
    httpStatus: HTTP_STATUS_BAD_GATEWAY,
    retryable: false,
    details: { maxEventBytes },
  })
}

function flushBufferedFrame(state: SseParserBuffer): SseFrame | null {
  if (state.dataLines.length === 0) {
    state.eventName = null
    state.bufferedBytes = 0
    return null
  }
  const frame: SseFrame = Object.freeze({
    event: state.eventName,
    data: state.dataLines.join(NEWLINE_CHAR),
  })
  state.eventName = null
  state.dataLines = []
  state.bufferedBytes = 0
  return frame
}

function applySseLine(
  line: string,
  state: SseParserBuffer,
  maxEventBytes: number,
): SseFrame | null {
  if (Buffer.byteLength(line, UTF8_ENCODING) > maxEventBytes) {
    throw createSseOverflowError(maxEventBytes)
  }
  if (line.length === 0) {
    return flushBufferedFrame(state)
  }
  if (line.startsWith(SSE_COMMENT_PREFIX)) {
    return null
  }

  const colonIndex = line.indexOf(SSE_FIELD_DELIMITER)
  const fieldName = colonIndex >= 0 ? line.slice(0, colonIndex) : line
  let fieldValue = colonIndex >= 0 ? line.slice(colonIndex + 1) : ''
  if (fieldValue.startsWith(SPACE_CHAR)) {
    fieldValue = fieldValue.slice(1)
  }

  if (fieldName === SSE_EVENT_FIELD) {
    state.bufferedBytes += Buffer.byteLength(fieldValue, UTF8_ENCODING)
    if (state.bufferedBytes > maxEventBytes) {
      throw createSseOverflowError(maxEventBytes)
    }
    state.eventName = fieldValue
    return null
  }
  if (fieldName === SSE_DATA_FIELD) {
    state.bufferedBytes += Buffer.byteLength(fieldValue, UTF8_ENCODING)
    if (state.bufferedBytes > maxEventBytes) {
      throw createSseOverflowError(maxEventBytes)
    }
    state.dataLines.push(fieldValue)
  }
  return null
}

function normalizeSseChunkNewlines(chunkText: string, state: SseParserBuffer): string {
  if (chunkText.length === 0) return ''
  let text = chunkText
  if (state.hasPendingCr) {
    state.hasPendingCr = false
    if (text.startsWith(NEWLINE_CHAR)) {
      text = text.slice(1)
    }
  }
  if (text.length === 0) return ''
  if (text.endsWith(CR_CHAR)) {
    state.hasPendingCr = true
  }
  return text.replace(CR_LINE_ENDING_PATTERN, NEWLINE_CHAR)
}

function drainDecodedText(
  chunkText: string,
  state: SseParserBuffer,
  maxEventBytes: number,
): readonly SseFrame[] {
  const normalized = normalizeSseChunkNewlines(chunkText, state)
  if (normalized.length === 0) return []

  const frames: SseFrame[] = []
  state.remainder += normalized

  let newlineIndex = state.remainder.indexOf(NEWLINE_CHAR)
  while (newlineIndex >= 0) {
    const line = state.remainder.slice(0, newlineIndex)
    state.remainder = state.remainder.slice(newlineIndex + 1)
    const emitted = applySseLine(line, state, maxEventBytes)
    if (emitted) frames.push(emitted)
    newlineIndex = state.remainder.indexOf(NEWLINE_CHAR)
  }

  if (state.bufferedBytes + Buffer.byteLength(state.remainder, UTF8_ENCODING) > maxEventBytes) {
    throw createSseOverflowError(maxEventBytes)
  }
  return frames
}

/**
 * Stream-parse a WHATWG `ReadableStream<Uint8Array>` of Server-Sent Events with incremental
 * UTF-8 decoding, bounded frame memory, real-time `AbortSignal` racing, and deterministic
 * reader cancellation & lock release in `finally`.
 *
 * @param body - Response body stream from `fetch()`.
 * @param options - Cancellation signal and optional frame byte limit.
 * @returns Async iterable yielding parsed {@link SseFrame} objects.
 */
export async function* parseSseStream(
  body: ReadableStream<Uint8Array>,
  options: ParseSseStreamOptions,
): AsyncIterable<SseFrame> {
  const maxEventBytes = validateMaxSseEventBytes(
    options.maxEventBytes ?? DEFAULT_MAX_SSE_EVENT_BYTES,
  )
  const decoder = new TextDecoder(UTF8_ENCODING)
  const reader = body.getReader()
  const state: SseParserBuffer = {
    remainder: '',
    hasPendingCr: false,
    eventName: null,
    dataLines: [],
    bufferedBytes: 0,
  }

  try {
    while (true) {
      options.signal.throwIfAborted()
      const readResult = await raceWithAbortSignal(reader.read(), options.signal)
      if (readResult.done) break
      if (readResult.value === undefined) continue
      const decoded = decoder.decode(readResult.value, { stream: true })
      for (const frame of drainDecodedText(decoded, state, maxEventBytes)) {
        yield frame
      }
    }

    options.signal.throwIfAborted()
    const trailing = decoder.decode()
    for (const frame of drainDecodedText(trailing, state, maxEventBytes)) {
      yield frame
    }
    if (state.remainder.length > 0) {
      const fromRemainder = applySseLine(state.remainder, state, maxEventBytes)
      if (fromRemainder) yield fromRemainder
    }
    const finalFrame = flushBufferedFrame(state)
    if (finalFrame) yield finalFrame
  } finally {
    void reader.cancel().catch(() => {})
    reader.releaseLock()
  }
}
