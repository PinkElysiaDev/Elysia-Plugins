import { LlmErrorCode, raceWithAbortSignal } from '@elysia-ai/agent'
import { ElysiaError, ErrorDomain } from '@elysia-ai/kernel'

/** Default upper byte ceiling for buffered incomplete SSE lines/events (4 MiB). */
export const DEFAULT_MAX_SSE_BUFFER_BYTES = 4 * 1024 * 1024

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_BAD_GATEWAY = 502
const FIELD_SEPARATOR = ':'
const FIELD_EVENT = 'event'
const FIELD_DATA = 'data'
const LINE_FEED = '\n'
const CARRIAGE_RETURN = '\r'
const SPACE_CHAR = ' '
const UTF8_ENCODING = 'utf-8'

/**
 * Single parsed Server-Sent Events frame emitted by {@link parseSseStream}.
 */
export interface SseEventFrame {
  /** Optional `event:` field value declared for this frame. */
  readonly event: string | undefined
  /** Concatenated `data:` lines joined with `\n`. */
  readonly data: string
}

/**
 * Options controlling {@link parseSseStream}.
 */
export interface ParseSseStreamOptions {
  /** AbortSignal canceling reads immediately and releasing the underlying stream reader. */
  readonly signal: AbortSignal
  /** Maximum buffered characters before aborting against malformed unbounded streams. */
  readonly maxBufferBytes?: number
}

interface SseParserBuffer {
  lineCarry: string
  currentEvent: string | undefined
  dataLines: string[]
  bufferedBytes: number
  isTrailingCr: boolean
}

function createSseBufferOverflowError(maxBufferBytes: number): ElysiaError {
  return new ElysiaError({
    code: LlmErrorCode.UPSTREAM_ERROR,
    domain: ErrorDomain.AGENT,
    message: `Anthropic SSE event exceeded maximum buffer limit (${maxBufferBytes} bytes)`,
    httpStatus: HTTP_STATUS_BAD_GATEWAY,
    retryable: false,
    details: { maxBufferBytes },
  })
}

function flushAccumulatedFrame(state: SseParserBuffer): SseEventFrame | null {
  if (state.dataLines.length === 0) {
    state.currentEvent = undefined
    state.bufferedBytes = 0
    return null
  }
  const frame: SseEventFrame = {
    event: state.currentEvent,
    data: state.dataLines.join(LINE_FEED),
  }
  state.currentEvent = undefined
  state.dataLines = []
  state.bufferedBytes = 0
  return frame
}

function addBufferedFieldBytes(
  state: SseParserBuffer,
  fieldValue: string,
  maxBufferBytes: number,
): void {
  state.bufferedBytes += Buffer.byteLength(fieldValue, UTF8_ENCODING)
  if (state.bufferedBytes > maxBufferBytes) {
    throw createSseBufferOverflowError(maxBufferBytes)
  }
}

function applySseLine(
  line: string,
  state: SseParserBuffer,
  maxBufferBytes: number,
): SseEventFrame | null {
  if (line.length === 0) {
    return flushAccumulatedFrame(state)
  }
  if (Buffer.byteLength(line, UTF8_ENCODING) > maxBufferBytes) {
    throw createSseBufferOverflowError(maxBufferBytes)
  }
  if (line.startsWith(FIELD_SEPARATOR)) {
    return null
  }

  const colonIndex = line.indexOf(FIELD_SEPARATOR)
  const fieldName = colonIndex >= 0 ? line.slice(0, colonIndex) : line
  let fieldValue = colonIndex >= 0 ? line.slice(colonIndex + 1) : ''
  if (fieldValue.startsWith(SPACE_CHAR)) {
    fieldValue = fieldValue.slice(1)
  }

  if (fieldName === FIELD_EVENT) {
    addBufferedFieldBytes(state, fieldValue, maxBufferBytes)
    state.currentEvent = fieldValue
    return null
  }
  if (fieldName === FIELD_DATA) {
    addBufferedFieldBytes(state, fieldValue, maxBufferBytes)
    state.dataLines.push(fieldValue)
  }
  return null
}

function advancePastLineBreak(
  decodedText: string,
  index: number,
  ch: string,
  state: SseParserBuffer,
): number {
  if (ch !== CARRIAGE_RETURN) return index
  const nextIndex = index + 1
  if (nextIndex < decodedText.length && decodedText[nextIndex] === LINE_FEED) {
    return nextIndex
  }
  if (nextIndex === decodedText.length) {
    state.isTrailingCr = true
  }
  return index
}

function consumeDecodedChunk(
  decodedText: string,
  state: SseParserBuffer,
  maxBufferBytes: number,
): readonly SseEventFrame[] {
  if (decodedText.length === 0) return []
  const frames: SseEventFrame[] = []
  let startIndex = 0
  if (state.isTrailingCr) {
    state.isTrailingCr = false
    if (decodedText.startsWith(LINE_FEED)) {
      startIndex = 1
    }
  }

  let cursor = startIndex
  for (let index = startIndex; index < decodedText.length; index += 1) {
    const ch = decodedText[index]
    if (ch !== LINE_FEED && ch !== CARRIAGE_RETURN) continue
    const line = state.lineCarry + decodedText.slice(cursor, index)
    state.lineCarry = ''
    const frame = applySseLine(line, state, maxBufferBytes)
    if (frame) frames.push(frame)
    index = advancePastLineBreak(decodedText, index, ch, state)
    cursor = index + 1
  }

  if (cursor < decodedText.length) {
    state.lineCarry += decodedText.slice(cursor)
    if (Buffer.byteLength(state.lineCarry, UTF8_ENCODING) > maxBufferBytes) {
      throw createSseBufferOverflowError(maxBufferBytes)
    }
  }
  return frames
}

async function releaseReaderSafely(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  isStreamCompleted: boolean,
  isAborted: boolean,
): Promise<void> {
  if (isStreamCompleted) {
    reader.releaseLock()
    return
  }
  const cancelPromise = reader.cancel().catch(() => {})
  if (isAborted) {
    // Avoid hanging forever when an underlying stream cancel() never settles on abort.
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

function resolveMaxBufferBytes(rawLimit: number | undefined): number {
  const value = rawLimit ?? DEFAULT_MAX_SSE_BUFFER_BYTES
  if (!Number.isFinite(value) || value <= 0) {
    throw new ElysiaError({
      code: LlmErrorCode.UPSTREAM_ERROR,
      domain: ErrorDomain.AGENT,
      message: 'SSE maxBufferBytes must be a positive finite number',
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
    })
  }
  return Math.trunc(value)
}

/**
 * Incrementally parse a UTF-8 Server-Sent Events `ReadableStream<Uint8Array>` into structured
 * {@link SseEventFrame} objects.
 *
 * Handles arbitrary chunk boundaries (including split multi-byte UTF-8 characters and `\r\n`
 * line breaks), honors `AbortSignal` without hanging on stalled upstream bodies, and always
 * cancels/releases the underlying `ReadableStreamDefaultReader` on exit or abort.
 *
 * @param body - Response body byte stream.
 * @param options - Cancellation signal and optional buffer byte limit.
 * @returns Async generator yielding parsed {@link SseEventFrame} items.
 */
export async function* parseSseStream(
  body: ReadableStream<Uint8Array>,
  options: ParseSseStreamOptions,
): AsyncGenerator<SseEventFrame> {
  const maxBufferBytes = resolveMaxBufferBytes(options.maxBufferBytes)
  const decoder = new TextDecoder(UTF8_ENCODING)
  const reader = body.getReader()
  const state: SseParserBuffer = {
    lineCarry: '',
    currentEvent: undefined,
    dataLines: [],
    bufferedBytes: 0,
    isTrailingCr: false,
  }
  let isStreamCompleted = false

  try {
    while (true) {
      options.signal.throwIfAborted()
      const readResult = await raceWithAbortSignal(reader.read(), options.signal)
      if (readResult.done) {
        isStreamCompleted = true
        break
      }
      const decoded = decoder.decode(readResult.value, { stream: true })
      for (const frame of consumeDecodedChunk(decoded, state, maxBufferBytes)) {
        yield frame
      }
    }

    const trailingText = decoder.decode()
    for (const frame of consumeDecodedChunk(trailingText, state, maxBufferBytes)) {
      yield frame
    }
    if (state.lineCarry.length > 0) {
      const carryFrame = applySseLine(state.lineCarry, state, maxBufferBytes)
      state.lineCarry = ''
      if (carryFrame) yield carryFrame
    }
    const finalFrame = flushAccumulatedFrame(state)
    if (finalFrame) yield finalFrame
  } finally {
    await releaseReaderSafely(reader, isStreamCompleted, options.signal.aborted)
  }
}
