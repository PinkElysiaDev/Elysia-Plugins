/**
 * GPT-SoVITS v2/v3 HTTP TTS driver (`gpt-sovits`) with emotion preset switching
 * and controlled loopback-by-default SSRF boundaries.
 */

import { GptSovitsChannelConfigSchema, resolveChannelEndpoint, TtsChannelKind } from '../config.ts'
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

/**
 * Resolved HTTP request descriptor built for a `gpt-sovits` synthesis call.
 */
export interface GptSovitsPreparedRequest {
  readonly url: string
  readonly headers: Readonly<Record<string, string>>
  readonly body: Readonly<Record<string, unknown>>
  readonly voice: string
}

/**
 * Construct the outbound URL, headers, and GPT-SoVITS v2/v3 JSON payload (applying emotion presets).
 *
 * @param request - Normalized synthesis request.
 * @param runtime - Driver runtime context supplying secret resolution and redaction.
 * @returns Prepared request metadata ready for SSRF-guarded fetch execution.
 */
export function buildGptSovitsRequest(
  request: TtsSynthesisRequest,
  runtime: TtsDriverRuntimeContext,
): GptSovitsPreparedRequest {
  const config = GptSovitsChannelConfigSchema.parse(request.parsedConfig)
  const url = resolveChannelEndpoint(TtsChannelKind.GPT_SOVITS, request.channel.endpoint)
  const headers = buildAuthenticatedHeaders(
    config.headers,
    config.apiKey,
    runtime.resolveSecret,
    runtime.redactor,
  )
  headers[CONTENT_TYPE_HEADER] = CONTENT_TYPE_JSON

  const emotionPreset =
    request.emotion !== undefined ? config.emotionPresets[request.emotion] : undefined
  const refAudioPath = emotionPreset?.refAudioPath ?? config.refAudioPath
  const promptText = emotionPreset?.promptText ?? config.promptText
  const promptLang = emotionPreset?.promptLang ?? config.promptLang

  const body: Record<string, unknown> = {
    ...config.extraParams,
    text: request.text,
    text_lang: config.textLang,
    ref_audio_path: refAudioPath,
    prompt_text: promptText,
    prompt_lang: promptLang,
    media_type: request.format,
    speed_factor: request.speed,
  }

  return {
    url,
    headers,
    body,
    voice: request.voice || config.voice,
  }
}

/**
 * Standardized GPT-SoVITS v2/v3 HTTP TTS driver implementation.
 */
export const gptSovitsDriver: TtsDriver = {
  kind: TtsChannelKind.GPT_SOVITS,

  resolveVoice(parsedConfig: Readonly<Record<string, unknown>>): string {
    const config = GptSovitsChannelConfigSchema.parse(parsedConfig)
    return config.voice
  },

  async synthesize(
    request: TtsSynthesisRequest,
    runtime: TtsDriverRuntimeContext,
  ): Promise<TtsSynthesisResult> {
    const prepared = buildGptSovitsRequest(request, runtime)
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

    assertHttpSynthesisResponseOk(response, TtsChannelKind.GPT_SOVITS, runtime.redactor)
    return {
      audioBytes: response.bytes,
      format: request.format,
      voice: prepared.voice,
    }
  },
}
