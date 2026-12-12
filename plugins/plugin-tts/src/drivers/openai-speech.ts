/**
 * OpenAI `/v1/audio/speech` compatible TTS driver (`openai-speech`).
 */

import {
  DEFAULT_OPENAI_SPEECH_VOICE,
  OpenAiSpeechChannelConfigSchema,
  resolveChannelEndpoint,
  TtsAudioFormat,
  TtsChannelKind,
} from '../config.ts'
import { safeFetchWithRedirects } from '../security.ts'
import {
  assertHttpSynthesisResponseOk,
  buildAuthenticatedHeaders,
  type TtsDriver,
  type TtsDriverRuntimeContext,
  type TtsSynthesisRequest,
  type TtsSynthesisResult,
} from './types.ts'

const CONTENT_TYPE_HEADER = 'Content-Type'
const CONTENT_TYPE_JSON = 'application/json'
const HTTP_METHOD_POST = 'POST'

const OPENAI_RESPONSE_FORMAT_MAP: Readonly<Record<TtsAudioFormat, string>> = {
  [TtsAudioFormat.MP3]: 'mp3',
  [TtsAudioFormat.WAV]: 'wav',
  [TtsAudioFormat.OGG]: 'opus',
}

/**
 * Resolved HTTP request descriptor built for an `openai-speech` synthesis call.
 */
export interface OpenAiSpeechPreparedRequest {
  readonly url: string
  readonly headers: Readonly<Record<string, string>>
  readonly body: Readonly<Record<string, unknown>>
  readonly voice: string
}

function buildEffectiveInstructions(
  baseInstructions: string | undefined,
  emotion: string | undefined,
): string | undefined {
  const parts: string[] = []
  if (baseInstructions !== undefined && baseInstructions.trim().length > 0) {
    parts.push(baseInstructions.trim())
  }
  if (emotion !== undefined && emotion.trim().length > 0) {
    parts.push(`Emotion: ${emotion.trim()}`)
  }
  return parts.length > 0 ? parts.join(' ') : undefined
}

/**
 * Construct the outbound URL, authenticated headers, and JSON body for an `openai-speech` request.
 *
 * @param request - Normalized synthesis request.
 * @param runtime - Driver runtime context supplying secret resolution and redaction.
 * @returns Prepared request metadata ready for SSRF-guarded fetch execution.
 */
export function buildOpenAiSpeechRequest(
  request: TtsSynthesisRequest,
  runtime: TtsDriverRuntimeContext,
): OpenAiSpeechPreparedRequest {
  const config = OpenAiSpeechChannelConfigSchema.parse(request.parsedConfig)
  const url = resolveChannelEndpoint(TtsChannelKind.OPENAI_SPEECH, request.channel.endpoint)
  const headers = buildAuthenticatedHeaders(
    config.headers,
    config.apiKey,
    runtime.resolveSecret,
    runtime.redactor,
  )
  headers[CONTENT_TYPE_HEADER] = CONTENT_TYPE_JSON

  const instructions = buildEffectiveInstructions(config.instructions, request.emotion)
  const body: Record<string, unknown> = {
    model: config.model,
    input: request.text,
    voice: request.voice || config.voice,
    response_format: OPENAI_RESPONSE_FORMAT_MAP[request.format],
    speed: request.speed,
  }
  if (instructions !== undefined) {
    body.instructions = instructions
  }

  return {
    url,
    headers,
    body,
    voice: String(body.voice),
  }
}

/**
 * Standardized OpenAI `/v1/audio/speech` TTS driver implementation.
 */
export const openAiSpeechDriver: TtsDriver = {
  kind: TtsChannelKind.OPENAI_SPEECH,

  resolveVoice(parsedConfig: Readonly<Record<string, unknown>>): string {
    const config = OpenAiSpeechChannelConfigSchema.parse(parsedConfig)
    return config.voice || DEFAULT_OPENAI_SPEECH_VOICE
  },

  async synthesize(
    request: TtsSynthesisRequest,
    runtime: TtsDriverRuntimeContext,
  ): Promise<TtsSynthesisResult> {
    const prepared = buildOpenAiSpeechRequest(request, runtime)
    const response = await safeFetchWithRedirects({
      url: prepared.url,
      method: HTTP_METHOD_POST,
      headers: prepared.headers,
      body: JSON.stringify(prepared.body),
      timeoutMs: request.timeoutMs,
      signal: request.signal,
      ssrfPolicy: runtime.ssrfPolicy,
      fetchFn: runtime.fetchFn,
      dnsLookup: runtime.dnsLookup,
      redactor: runtime.redactor,
    })

    assertHttpSynthesisResponseOk(response, TtsChannelKind.OPENAI_SPEECH, runtime.redactor)
    return {
      audioBytes: response.bytes,
      format: request.format,
      voice: prepared.voice,
    }
  },
}
