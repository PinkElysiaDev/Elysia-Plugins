/**
 * Driver registry aggregating all 4 standardized TTS backends (`openai-speech`,
 * `gpt-sovits`, `http-template`, `edge-tts`).
 */

import { TtsChannelKind } from '../config.ts'
import { edgeTtsDriver } from './edge-tts.ts'
import { gptSovitsDriver } from './gpt-sovits.ts'
import { httpTemplateDriver } from './http-template.ts'
import { openAiSpeechDriver } from './openai-speech.ts'
import type { TtsDriver } from './types.ts'

export {
  buildEdgeTtsFrames,
  buildEdgeTtsHandshakeUrl,
  DEFAULT_EDGE_TTS_ENDPOINT,
  EDGE_SEC_MS_GEC_VERSION,
  EDGE_TRUSTED_CLIENT_TOKEN,
  edgeTtsDriver,
  escapeSsmlXml,
  extractEdgeBinaryAudioChunk,
  formatEdgeRateFromSpeed,
  generateSecMsGecToken,
} from './edge-tts.ts'
export {
  buildGptSovitsRequest,
  type GptSovitsPreparedRequest,
  gptSovitsDriver,
} from './gpt-sovits.ts'
export {
  buildHttpTemplateRequest,
  type HttpTemplatePreparedRequest,
  httpTemplateDriver,
} from './http-template.ts'
export {
  buildOpenAiSpeechRequest,
  type OpenAiSpeechPreparedRequest,
  openAiSpeechDriver,
} from './openai-speech.ts'
export {
  assertHttpSynthesisResponseOk,
  buildAuthenticatedHeaders,
  type TtsDriver,
  type TtsDriverRuntimeContext,
  type TtsSynthesisRequest,
  type TtsSynthesisResult,
  type TtsWebSocketFactory,
  type TtsWebSocketLike,
} from './types.ts'

/**
 * Default immutable map from {@link TtsChannelKind} to its built-in {@link TtsDriver}.
 */
export const DEFAULT_TTS_DRIVERS: Readonly<Record<TtsChannelKind, TtsDriver>> = Object.freeze({
  [TtsChannelKind.OPENAI_SPEECH]: openAiSpeechDriver,
  [TtsChannelKind.GPT_SOVITS]: gptSovitsDriver,
  [TtsChannelKind.HTTP_TEMPLATE]: httpTemplateDriver,
  [TtsChannelKind.EDGE_TTS]: edgeTtsDriver,
})

/**
 * Create a mutable or overridden TTS driver registry keyed by {@link TtsChannelKind}.
 *
 * @param overrides - Optional per-kind driver overrides (useful for tests or custom transports).
 * @returns Frozen lookup table covering all 4 standardized TTS driver kinds.
 */
export function createTtsDriverRegistry(
  overrides?: Partial<Readonly<Record<TtsChannelKind, TtsDriver>>>,
): Readonly<Record<TtsChannelKind, TtsDriver>> {
  return Object.freeze({
    ...DEFAULT_TTS_DRIVERS,
    ...overrides,
  })
}
