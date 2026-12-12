/**
 * Built-in Microsoft Edge neural speech WebSocket driver (`edge-tts`).
 *
 * Uses `ws` by default and accepts an injectable `createWebSocket` transport factory
 * so both live Edge Speech streams and deterministic offline tests share one wire codec.
 */

import { createHash, randomBytes, randomUUID } from 'node:crypto'
import type { LookupFunction } from 'node:net'
import { createPinnedLookup } from '@elysia-ai/kernel'
import { type RawData, WebSocket } from 'ws'
import {
  createTtsError,
  DEFAULT_EDGE_TTS_VOICE,
  EdgeTtsChannelConfigSchema,
  formatTtsErrorMessage,
  TtsAudioFormat,
  TtsChannelKind,
  TtsErrorCode,
} from '../config.ts'
import {
  createLinkedTimeoutSignal,
  MAX_TTS_RESPONSE_BYTES,
  type ValidatedTtsEndpointTarget,
  validateTtsEndpointTarget,
  WEBSOCKET_ALLOWED_PROTOCOLS,
} from '../security.ts'
import type {
  TtsDriver,
  TtsDriverRuntimeContext,
  TtsSynthesisRequest,
  TtsSynthesisResult,
  TtsWebSocketLike,
} from './types.ts'

/** Built-in Microsoft Edge ReadAloud trusted client token. */
export const EDGE_TRUSTED_CLIENT_TOKEN = '6A5AA1D4EAFF4E9FB37E23D68491D6F4'

/** Current Microsoft Edge `Sec-MS-GEC-Version` handshake parameter value. */
export const EDGE_SEC_MS_GEC_VERSION = '1-130.0.2849.68'

/** Default Microsoft Edge ReadAloud WebSocket endpoint URL. */
export const DEFAULT_EDGE_TTS_ENDPOINT = `wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1?TrustedClientToken=${EDGE_TRUSTED_CLIENT_TOKEN}`

const DEFAULT_EDGE_TRUSTED_HOST = 'speech.platform.bing.com'
const EDGE_SEC_MS_GEC_QUERY_KEY = 'Sec-MS-GEC'
const EDGE_SEC_MS_GEC_VERSION_QUERY_KEY = 'Sec-MS-GEC-Version'
const EDGE_MS_PER_SECOND = 1_000
const EDGE_CLOCK_SKEW_RETRY_OFFSET_MS = 5_000
const EDGE_AUTH_RETRY_PATTERN = /\b(?:401|403|forbidden|unauthorized)\b/i
const WINDOWS_EPOCH_OFFSET_SECONDS = 11_644_473_600
const EDGE_GEC_WINDOW_SECONDS = 300
const WINDOWS_FILETIME_TICKS_PER_SECOND = 10_000_000n
const EDGE_MUID_RANDOM_BYTES = 16
const SHA256_ALGORITHM = 'sha256'
const HEX_ENCODING = 'hex'
const DEFAULT_EDGE_PITCH = '+0Hz'
const DEFAULT_EDGE_VOLUME = '+0%'
const DEFAULT_EDGE_ORIGIN = 'chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold'
const DEFAULT_EDGE_USER_AGENT =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36 Edg/130.0.0.0'
const PERCENT_SCALE = 100
const MIN_RATE_PERCENT = -50
const MAX_RATE_PERCENT = 100
const BINARY_HEADER_LENGTH_BYTES = 2
const WS_NORMAL_CLOSE_CODE = 1000
const AUDIO_PATH_HEADER = 'Path:audio'
const TURN_END_HEADER = 'Path:turn.end'

const EDGE_OUTPUT_FORMAT_BY_AUDIO_FORMAT: Readonly<Record<TtsAudioFormat, string>> = {
  [TtsAudioFormat.MP3]: 'audio-24khz-48kbitrate-mono-mp3',
  [TtsAudioFormat.WAV]: 'riff-24khz-16bit-mono-pcm',
  [TtsAudioFormat.OGG]: 'ogg-24khz-16bit-mono-opus',
}

/**
 * Compute the deterministic Microsoft Edge `Sec-MS-GEC` anti-abuse handshake token for a UTC timestamp.
 *
 * Converts Unix milliseconds to Windows file-time seconds (`+11644473600`), floors to the nearest
 * 300-second window, converts to 100-nanosecond ticks (`* 1e7`), concatenates
 * {@link EDGE_TRUSTED_CLIENT_TOKEN}, and returns the 64-character uppercase SHA-256 hex digest.
 *
 * @param nowMs - UTC epoch milliseconds (defaults to `Date.now()`).
 * @returns Deterministic 64-character uppercase SHA-256 hex token.
 */
export function generateSecMsGecToken(nowMs: number = Date.now()): string {
  const unixSeconds = Math.floor(nowMs / EDGE_MS_PER_SECOND)
  const windowsSeconds = unixSeconds + WINDOWS_EPOCH_OFFSET_SECONDS
  const remainder =
    ((windowsSeconds % EDGE_GEC_WINDOW_SECONDS) + EDGE_GEC_WINDOW_SECONDS) % EDGE_GEC_WINDOW_SECONDS
  const flooredSeconds = windowsSeconds - remainder
  const ticksText = (BigInt(flooredSeconds) * WINDOWS_FILETIME_TICKS_PER_SECOND).toString()
  return createHash(SHA256_ALGORITHM)
    .update(`${ticksText}${EDGE_TRUSTED_CLIENT_TOKEN}`, 'utf8')
    .digest(HEX_ENCODING)
    .toUpperCase()
}

/**
 * Append `Sec-MS-GEC` and `Sec-MS-GEC-Version` query parameters to an Edge-TTS WebSocket URL when
 * targeting the default Microsoft Edge endpoint (or when explicitly enabled via `shouldAttachSecMsGec`).
 *
 * @param validatedUrl - SSRF-validated WebSocket {@link URL}.
 * @param options - Optional clock timestamp and explicit toggle overriding default endpoint detection.
 * @returns Final WebSocket handshake URL string.
 */
export function buildEdgeTtsHandshakeUrl(
  validatedUrl: URL,
  options?: {
    readonly nowMs?: number
    readonly shouldAttachSecMsGec?: boolean
  },
): string {
  const isMicrosoftEndpoint = validatedUrl.hostname.toLowerCase() === DEFAULT_EDGE_TRUSTED_HOST
  const shouldAttach = options?.shouldAttachSecMsGec ?? isMicrosoftEndpoint
  if (!shouldAttach) return validatedUrl.href

  const handshakeUrl = new URL(validatedUrl.href)
  if (!handshakeUrl.searchParams.has(EDGE_SEC_MS_GEC_QUERY_KEY)) {
    handshakeUrl.searchParams.set(EDGE_SEC_MS_GEC_QUERY_KEY, generateSecMsGecToken(options?.nowMs))
  }
  if (!handshakeUrl.searchParams.has(EDGE_SEC_MS_GEC_VERSION_QUERY_KEY)) {
    handshakeUrl.searchParams.set(EDGE_SEC_MS_GEC_VERSION_QUERY_KEY, EDGE_SEC_MS_GEC_VERSION)
  }
  return handshakeUrl.href
}

function generateEdgeMuidCookieHeader(): string {
  const muidHex = randomBytes(EDGE_MUID_RANDOM_BYTES).toString(HEX_ENCODING).toUpperCase()
  return `muid=${muidHex}`
}

function resolvePinnedWsLookup(
  pinnedTarget?: ValidatedTtsEndpointTarget,
): LookupFunction | undefined {
  if (pinnedTarget?.resolvedAddresses && pinnedTarget.resolvedAddresses.length > 0) {
    return createPinnedLookup(pinnedTarget.resolvedAddresses)
  }
  if (pinnedTarget?.pinnedAddress !== undefined && pinnedTarget.family !== undefined) {
    return createPinnedLookup([
      { address: pinnedTarget.pinnedAddress, family: pinnedTarget.family },
    ])
  }
  return undefined
}

/**
 * Format a numeric speech speed multiplier (e.g. `1.25`) into an Edge SSML prosody rate string (`+25%`).
 *
 * @param speed - Speech multiplier (`1.0` produces `+0%`).
 * @returns Signed percentage rate string clamped to `[-50%, +100%]`.
 */
export function formatEdgeRateFromSpeed(speed: number): string {
  const rawPercent = Math.round((speed - 1) * PERCENT_SCALE)
  const clamped = Math.max(MIN_RATE_PERCENT, Math.min(MAX_RATE_PERCENT, rawPercent))
  return `${clamped >= 0 ? '+' : ''}${String(clamped)}%`
}

/**
 * Escape XML metacharacters before interpolating spoken text or voice attributes into SSML.
 *
 * @param rawText - Untrusted text fragment.
 * @returns XML-safe escaped string.
 */
export function escapeSsmlXml(rawText: string): string {
  return rawText
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;')
}

/**
 * Build the `speech.config` and `ssml` wire frames expected by the Edge ReadAloud WebSocket protocol.
 *
 * @param params - Request identifier, timestamp, voice, prosody, output format, and spoken text.
 * @returns Ordered `[speechConfigFrame, ssmlFrame]` tuple.
 */
export function buildEdgeTtsFrames(params: {
  readonly requestId: string
  readonly timestampUtc: string
  readonly voice: string
  readonly rate: string
  readonly pitch: string
  readonly volume: string
  readonly outputFormat: string
  readonly text: string
}): readonly [string, string] {
  const speechConfigBody = JSON.stringify({
    context: {
      synthesis: {
        audio: {
          metadataoptions: {
            sentenceBoundaryEnabled: 'false',
            wordBoundaryEnabled: 'false',
          },
          outputFormat: params.outputFormat,
        },
      },
    },
  })
  const speechConfigFrame =
    `X-Timestamp:${params.timestampUtc}\r\n` +
    `Content-Type:application/json; charset=utf-8\r\n` +
    `Path:speech.config\r\n\r\n${speechConfigBody}`

  const ssmlBody =
    `<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='zh-CN'>` +
    `<voice name='${escapeSsmlXml(params.voice)}'>` +
    `<prosody pitch='${escapeSsmlXml(params.pitch)}' rate='${escapeSsmlXml(params.rate)}' volume='${escapeSsmlXml(params.volume)}'>` +
    `${escapeSsmlXml(params.text)}</prosody></voice></speak>`

  const ssmlFrame =
    `X-RequestId:${params.requestId}\r\n` +
    `Content-Type:application/ssml+xml\r\n` +
    `X-Timestamp:${params.timestampUtc}\r\n` +
    `Path:ssml\r\n\r\n${ssmlBody}`

  return [speechConfigFrame, ssmlFrame]
}

/**
 * Extract the raw audio bytes from an Edge-TTS binary WebSocket frame (`uint16be headerLen + header + payload`).
 *
 * @param frame - Binary WebSocket payload.
 * @returns Audio byte slice when `Path:audio` is present, or `null` for non-audio binary frames.
 */
export function extractEdgeBinaryAudioChunk(frame: Uint8Array): Uint8Array | null {
  if (frame.byteLength < BINARY_HEADER_LENGTH_BYTES) return null
  const view = new DataView(frame.buffer, frame.byteOffset, frame.byteLength)
  const headerLength = view.getUint16(0, false)
  const payloadOffset = BINARY_HEADER_LENGTH_BYTES + headerLength
  if (payloadOffset > frame.byteLength) return null

  const headerText = new TextDecoder().decode(
    frame.subarray(BINARY_HEADER_LENGTH_BYTES, payloadOffset),
  )
  if (!headerText.includes(AUDIO_PATH_HEADER)) return null
  return frame.subarray(payloadOffset)
}

function normalizeRawWsData(data: RawData, isBinary: boolean): Uint8Array | string {
  if (!isBinary) {
    return typeof data === 'string'
      ? data
      : Buffer.isBuffer(data)
        ? data.toString('utf8')
        : String(data)
  }
  if (Buffer.isBuffer(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength)
  if (data instanceof ArrayBuffer) return new Uint8Array(data)
  if (Array.isArray(data)) {
    const merged = Buffer.concat(data)
    return new Uint8Array(merged.buffer, merged.byteOffset, merged.byteLength)
  }
  return new Uint8Array(0)
}

function bindWsListener(
  socket: WebSocket,
  event: 'open' | 'message' | 'error' | 'close',
  listener:
    | (() => void)
    | ((data: Uint8Array | string, isBinary: boolean) => void)
    | ((error: Error) => void)
    | ((code: number, reason: string) => void),
): void {
  if (event === 'open') {
    socket.on('open', listener as () => void)
    return
  }
  if (event === 'error') {
    socket.on('error', listener as (error: Error) => void)
    return
  }
  if (event === 'message') {
    const onMessage = listener as (data: Uint8Array | string, isBinary: boolean) => void
    socket.on('message', (rawData: RawData, isBinary: boolean) => {
      onMessage(normalizeRawWsData(rawData, isBinary), isBinary)
    })
    return
  }
  const onClose = listener as (code: number, reason: string) => void
  socket.on('close', (code: number, reason: Buffer) => {
    onClose(code, reason.toString('utf8'))
  })
}

function createDefaultEdgeWebSocket(
  url: string,
  options: {
    readonly headers?: Readonly<Record<string, string>>
    readonly pinnedTarget?: ValidatedTtsEndpointTarget
  },
): TtsWebSocketLike {
  const pinnedLookup = resolvePinnedWsLookup(options.pinnedTarget)
  const socket = new WebSocket(url, {
    headers: options.headers ? { ...options.headers } : undefined,
    followRedirects: false,
    ...(pinnedLookup !== undefined ? { lookup: pinnedLookup, autoSelectFamily: true } : {}),
  })
  return {
    send: (data) => socket.send(data),
    close: (code, reason) => {
      // Absorb late ws handshake errors (e.g. "closed before connection was established") during teardown.
      socket.on('error', () => {})
      if (socket.readyState === WebSocket.CONNECTING) {
        socket.terminate()
        return
      }
      if (socket.readyState === WebSocket.OPEN) {
        socket.close(code, reason)
      }
    },
    on: ((event, listener) => bindWsListener(socket, event, listener)) as TtsWebSocketLike['on'],
    removeAllListeners: () => {
      socket.removeAllListeners()
    },
  }
}

function mergeAudioChunks(chunks: readonly Uint8Array[], totalBytes: number): Uint8Array {
  const merged = new Uint8Array(totalBytes)
  let offset = 0
  for (const chunk of chunks) {
    merged.set(chunk, offset)
    offset += chunk.byteLength
  }
  return merged
}

interface EdgeStreamState {
  readonly chunks: Uint8Array[]
  totalBytes: number
  isSettled: boolean
}

function closeSocketSilently(socket: TtsWebSocketLike): void {
  try {
    socket.close(WS_NORMAL_CLOSE_CODE)
  } catch {
    // Ignore secondary close errors during teardown.
  }
}

function createAbortError(isTimedOut: boolean, timeoutMs: number): Error {
  return isTimedOut
    ? createTtsError({
        code: TtsErrorCode.DRIVER_TIMEOUT,
        message: `edge-tts synthesis timed out after ${String(timeoutMs)}ms`,
      })
    : createTtsError({
        code: TtsErrorCode.SYNTHESIS_ABORTED,
        message: 'edge-tts synthesis was aborted',
      })
}

function handleIncomingEdgeMessage(
  data: Uint8Array | string,
  isBinary: boolean,
  state: EdgeStreamState,
  onComplete: () => void,
  onFail: (error: Error) => void,
): void {
  if (state.isSettled) return
  if (!isBinary && typeof data === 'string') {
    if (data.includes(TURN_END_HEADER)) onComplete()
    return
  }
  if (!(data instanceof Uint8Array)) return
  const chunk = extractEdgeBinaryAudioChunk(data)
  if (chunk === null || chunk.byteLength === 0) return

  state.totalBytes += chunk.byteLength
  if (state.totalBytes > MAX_TTS_RESPONSE_BYTES) {
    onFail(
      createTtsError({
        code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
        message: `edge-tts audio payload exceeded limit (${String(MAX_TTS_RESPONSE_BYTES)} bytes)`,
      }),
    )
    return
  }
  state.chunks.push(chunk)
}

function attachEdgeSocketHandlers(params: {
  readonly socket: TtsWebSocketLike
  readonly frames: readonly [string, string]
  readonly state: EdgeStreamState
  readonly runtime: TtsDriverRuntimeContext
  readonly complete: () => void
  readonly fail: (error: Error) => void
}): void {
  params.socket.on('open', () => {
    if (params.state.isSettled) return
    params.socket.send(params.frames[0])
    params.socket.send(params.frames[1])
  })
  params.socket.on('message', (data, isBinary) => {
    handleIncomingEdgeMessage(data, isBinary, params.state, params.complete, params.fail)
  })
  params.socket.on('error', (error) => {
    params.fail(
      createTtsError({
        code: TtsErrorCode.DRIVER_NETWORK_ERROR,
        message: params.runtime.redactor.redactString(
          `edge-tts WebSocket error: ${formatTtsErrorMessage(error)}`,
        ),
        cause: error,
      }),
    )
  })
  params.socket.on('close', (code) => {
    params.fail(
      createTtsError({
        code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
        message: `edge-tts WebSocket closed before turn.end (code=${String(code)})`,
      }),
    )
  })
}

function finalizeEdgeAudioChunks(state: EdgeStreamState): Uint8Array {
  if (state.totalBytes === 0) {
    throw createTtsError({
      code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
      message: 'edge-tts completed turn without returning audio frames',
    })
  }
  return mergeAudioChunks(state.chunks, state.totalBytes)
}

function streamEdgeTtsAudio(params: {
  readonly socket: TtsWebSocketLike
  readonly frames: readonly [string, string]
  readonly callerSignal: AbortSignal
  readonly timeoutMs: number
  readonly runtime: TtsDriverRuntimeContext
}): Promise<Uint8Array> {
  const linked = createLinkedTimeoutSignal(params.callerSignal, params.timeoutMs)
  const state: EdgeStreamState = { chunks: [], totalBytes: 0, isSettled: false }

  return new Promise<Uint8Array>((resolve, reject) => {
    const finish = (): void => {
      linked.dispose()
      linked.signal.removeEventListener('abort', onAbort)
      params.socket.removeAllListeners()
      closeSocketSilently(params.socket)
    }
    const fail = (error: Error): void => {
      if (state.isSettled) return
      state.isSettled = true
      finish()
      reject(error)
    }
    const complete = (): void => {
      if (state.isSettled) return
      state.isSettled = true
      finish()
      try {
        resolve(finalizeEdgeAudioChunks(state))
      } catch (error: unknown) {
        reject(error)
      }
    }
    const onAbort = (): void => fail(createAbortError(linked.isTimedOut(), params.timeoutMs))

    if (linked.signal.aborted) {
      onAbort()
      return
    }
    linked.signal.addEventListener('abort', onAbort, { once: true })
    attachEdgeSocketHandlers({
      socket: params.socket,
      frames: params.frames,
      state,
      runtime: params.runtime,
      complete,
      fail,
    })
  })
}

async function resolveValidatedEdgeTarget(
  endpoint: string,
  runtime: TtsDriverRuntimeContext,
  signal: AbortSignal,
): Promise<ValidatedTtsEndpointTarget> {
  const rawEndpoint = endpoint.trim().length > 0 ? endpoint.trim() : DEFAULT_EDGE_TTS_ENDPOINT
  return validateTtsEndpointTarget(
    rawEndpoint,
    { ...runtime.ssrfPolicy, allowedProtocols: WEBSOCKET_ALLOWED_PROTOCOLS },
    { shouldResolveDns: true, dnsLookup: runtime.dnsLookup, signal },
  )
}

function isEdgeAuthRejectionError(error: unknown): boolean {
  const message = formatTtsErrorMessage(error)
  return EDGE_AUTH_RETRY_PATTERN.test(message)
}

function shouldAttachGecForTarget(validatedUrl: URL, explicitToggle: boolean | undefined): boolean {
  return explicitToggle ?? validatedUrl.hostname.toLowerCase() === DEFAULT_EDGE_TRUSTED_HOST
}

async function runEdgeTtsAttempt(params: {
  readonly validatedTarget: ValidatedTtsEndpointTarget
  readonly config: ReturnType<typeof EdgeTtsChannelConfigSchema.parse>
  readonly request: TtsSynthesisRequest
  readonly runtime: TtsDriverRuntimeContext
  readonly nowMs: number
  readonly voice: string
}): Promise<Uint8Array> {
  const handshakeUrl = buildEdgeTtsHandshakeUrl(params.validatedTarget.url, {
    nowMs: params.nowMs,
    shouldAttachSecMsGec: params.config.shouldAttachSecMsGec,
  })
  const frames = buildEdgeTtsFrames({
    requestId: randomUUID().replaceAll('-', ''),
    timestampUtc: new Date(params.nowMs).toUTCString(),
    voice: params.voice,
    rate: params.config.rate ?? formatEdgeRateFromSpeed(params.request.speed),
    pitch: params.config.pitch ?? DEFAULT_EDGE_PITCH,
    volume: params.config.volume ?? DEFAULT_EDGE_VOLUME,
    outputFormat:
      params.config.outputFormat ?? EDGE_OUTPUT_FORMAT_BY_AUDIO_FORMAT[params.request.format],
    text: params.request.text,
  })
  const handshakeHeaders = {
    Origin: DEFAULT_EDGE_ORIGIN,
    'User-Agent': DEFAULT_EDGE_USER_AGENT,
    Cookie: generateEdgeMuidCookieHeader(),
  }
  const socket =
    params.runtime.createWebSocket !== undefined
      ? params.runtime.createWebSocket(handshakeUrl, { headers: handshakeHeaders })
      : createDefaultEdgeWebSocket(handshakeUrl, {
          headers: handshakeHeaders,
          pinnedTarget: params.validatedTarget,
        })

  return streamEdgeTtsAudio({
    socket,
    frames,
    callerSignal: params.request.signal,
    timeoutMs: params.request.timeoutMs,
    runtime: params.runtime,
  })
}

/**
 * Standardized built-in Microsoft Edge neural speech (`edge-tts`) driver implementation.
 */
export const edgeTtsDriver: TtsDriver = {
  kind: TtsChannelKind.EDGE_TTS,

  resolveVoice(parsedConfig: Readonly<Record<string, unknown>>): string {
    const config = EdgeTtsChannelConfigSchema.parse(parsedConfig)
    return config.voice || DEFAULT_EDGE_TTS_VOICE
  },

  async synthesize(
    request: TtsSynthesisRequest,
    runtime: TtsDriverRuntimeContext,
  ): Promise<TtsSynthesisResult> {
    const config = EdgeTtsChannelConfigSchema.parse(request.parsedConfig)
    const validatedTarget = await resolveValidatedEdgeTarget(
      request.channel.endpoint,
      runtime,
      request.signal,
    )
    const nowMs = runtime.now !== undefined ? runtime.now() : Date.now()
    const voice = request.voice || config.voice

    try {
      const audioBytes = await runEdgeTtsAttempt({
        validatedTarget,
        config,
        request,
        runtime,
        nowMs,
        voice,
      })
      return { audioBytes, format: request.format, voice }
    } catch (error: unknown) {
      const canRetryClockSkew =
        !request.signal.aborted &&
        shouldAttachGecForTarget(validatedTarget.url, config.shouldAttachSecMsGec) &&
        isEdgeAuthRejectionError(error)
      if (!canRetryClockSkew) throw error

      const audioBytes = await runEdgeTtsAttempt({
        validatedTarget,
        config,
        request,
        runtime,
        nowMs: nowMs + EDGE_CLOCK_SKEW_RETRY_OFFSET_MS,
        voice,
      })
      return { audioBytes, format: request.format, voice }
    }
  },
}
