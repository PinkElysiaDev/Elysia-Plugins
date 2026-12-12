/**
 * Declarative HTTP template TTS driver (`http-template`).
 *
 * Supports `{{text}}`, `{{voice}}`, `{{speed}}`, `{{emotion}}`, and `{{format}}`
 * placeholders across URL, headers, and JSON/Form/Text request bodies, plus binary,
 * JSON base64, and SSRF-validated JSON audio-URL response extraction.
 */

import { isPlainRecord } from '@elysia-ai/kernel'
import {
  createTtsError,
  HttpTemplateBodyType,
  type HttpTemplateChannelConfig,
  HttpTemplateChannelConfigSchema,
  HttpTemplateMethod,
  HttpTemplateResponseMode,
  TtsChannelKind,
  TtsErrorCode,
} from '../config.ts'
import {
  assertOutboundHeadersSafe,
  classifyHostAddress,
  HostAddressClass,
  isTtsSensitiveFieldName,
  resolveSecretsInString,
  type SafeFetchResult,
  safeFetchWithRedirects,
  type TtsSsrfPolicy,
} from '../security.ts'
import {
  assertHttpSynthesisResponseOk,
  type TtsDriver,
  type TtsDriverRuntimeContext,
  type TtsSynthesisRequest,
  type TtsSynthesisResult,
} from './types.ts'

const TEMPLATE_TOKEN_PATTERN = /\{\{(text|voice|speed|emotion|format)\}\}/g
const EXACT_SPEED_TOKEN = '{{speed}}'
const DATA_URI_BASE64_PREFIX_PATTERN = /^data:[^;,]+;base64,/i
const HEADER_CONTROL_CHAR_PATTERN = /[\r\n]/g
const CONTENT_TYPE_HEADER = 'Content-Type'
const CONTENT_TYPE_JSON = 'application/json'
const CONTENT_TYPE_FORM = 'application/x-www-form-urlencoded'
const CONTENT_TYPE_TEXT = 'text/plain; charset=utf-8'
const MAX_TEMPLATE_DEPTH = 12
const FORBIDDEN_PATH_SEGMENTS: ReadonlySet<string> = new Set([
  '__proto__',
  'constructor',
  'prototype',
])

/**
 * Resolved HTTP request descriptor built for an `http-template` synthesis call.
 */
export interface HttpTemplatePreparedRequest {
  readonly url: string
  readonly method: HttpTemplateMethod
  readonly headers: Readonly<Record<string, string>>
  readonly body: string | undefined
  readonly voice: string
  readonly config: HttpTemplateChannelConfig
}

interface TemplateVariables {
  readonly text: string
  readonly voice: string
  readonly speed: number
  readonly emotion: string
  readonly format: string
}

function getTemplateVariableValue(variables: TemplateVariables, key: string): string {
  switch (key) {
    case 'text':
      return variables.text
    case 'voice':
      return variables.voice
    case 'speed':
      return String(variables.speed)
    case 'emotion':
      return variables.emotion
    case 'format':
      return variables.format
    default:
      return ''
  }
}

function interpolateStringTemplate(
  template: string,
  variables: TemplateVariables,
  encodeValue: (raw: string) => string,
): string {
  return template.replace(TEMPLATE_TOKEN_PATTERN, (_match, key: string) =>
    encodeValue(getTemplateVariableValue(variables, key)),
  )
}

function encodeJsonFragment(raw: string): string {
  return JSON.stringify(raw).slice(1, -1)
}

function interpolateJsonNode(
  node: unknown,
  variables: TemplateVariables,
  runtime: TtsDriverRuntimeContext,
  isSensitiveKey: boolean,
  depth: number,
): unknown {
  if (depth > MAX_TEMPLATE_DEPTH) return node
  if (typeof node === 'string') {
    const withSecrets = resolveSecretsInString(
      node,
      runtime.resolveSecret,
      runtime.redactor,
      isSensitiveKey,
    )
    if (withSecrets.trim() === EXACT_SPEED_TOKEN) return variables.speed
    return interpolateStringTemplate(withSecrets, variables, (value) => value)
  }
  if (Array.isArray(node)) {
    return node.map((item) => interpolateJsonNode(item, variables, runtime, false, depth + 1))
  }
  if (!isPlainRecord(node)) return node

  const output: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(node)) {
    output[key] = interpolateJsonNode(
      value,
      variables,
      runtime,
      isTtsSensitiveFieldName(key),
      depth + 1,
    )
  }
  return output
}

function buildTemplateHeaders(
  rawHeaders: Readonly<Record<string, string>>,
  variables: TemplateVariables,
  runtime: TtsDriverRuntimeContext,
): Record<string, string> {
  const headers: Record<string, string> = {}
  for (const [name, rawValue] of Object.entries(rawHeaders)) {
    const resolvedSecrets = resolveSecretsInString(
      rawValue,
      runtime.resolveSecret,
      runtime.redactor,
      isTtsSensitiveFieldName(name),
    )
    headers[name] = interpolateStringTemplate(resolvedSecrets, variables, (value) =>
      value.replace(HEADER_CONTROL_CHAR_PATTERN, ' '),
    )
  }
  return headers
}

function ensureContentType(headers: Record<string, string>, fallbackContentType: string): void {
  const hasContentType = Object.keys(headers).some(
    (key) => key.toLowerCase() === CONTENT_TYPE_HEADER.toLowerCase(),
  )
  if (!hasContentType) {
    headers[CONTENT_TYPE_HEADER] = fallbackContentType
  }
}

function buildJsonTemplateBody(
  template: string | Readonly<Record<string, unknown>> | undefined,
  variables: TemplateVariables,
  runtime: TtsDriverRuntimeContext,
): string {
  if (template === undefined) return JSON.stringify(variables)
  if (typeof template === 'string') {
    const withSecrets = resolveSecretsInString(
      template,
      runtime.resolveSecret,
      runtime.redactor,
      false,
    )
    return interpolateStringTemplate(withSecrets, variables, encodeJsonFragment)
  }
  return JSON.stringify(interpolateJsonNode(template, variables, runtime, false, 0))
}

function buildFormTemplateBody(
  template: string | Readonly<Record<string, unknown>> | undefined,
  variables: TemplateVariables,
  runtime: TtsDriverRuntimeContext,
): string {
  if (typeof template === 'string') {
    const withSecrets = resolveSecretsInString(
      template,
      runtime.resolveSecret,
      runtime.redactor,
      false,
    )
    return interpolateStringTemplate(withSecrets, variables, encodeURIComponent)
  }
  const sourceRecord = isPlainRecord(template) ? template : variables
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(sourceRecord)) {
    const resolved = interpolateJsonNode(value, variables, runtime, isTtsSensitiveFieldName(key), 0)
    params.set(key, String(resolved ?? ''))
  }
  return params.toString()
}

function buildTemplateBody(
  config: HttpTemplateChannelConfig,
  variables: TemplateVariables,
  headers: Record<string, string>,
  runtime: TtsDriverRuntimeContext,
): string | undefined {
  if (config.method === HttpTemplateMethod.GET || config.bodyType === HttpTemplateBodyType.NONE) {
    return undefined
  }
  if (config.bodyType === HttpTemplateBodyType.JSON) {
    ensureContentType(headers, CONTENT_TYPE_JSON)
    return buildJsonTemplateBody(config.bodyTemplate, variables, runtime)
  }
  if (config.bodyType === HttpTemplateBodyType.FORM) {
    ensureContentType(headers, CONTENT_TYPE_FORM)
    return buildFormTemplateBody(config.bodyTemplate, variables, runtime)
  }
  ensureContentType(headers, CONTENT_TYPE_TEXT)
  const rawTextTemplate = typeof config.bodyTemplate === 'string' ? config.bodyTemplate : '{{text}}'
  const withSecrets = resolveSecretsInString(
    rawTextTemplate,
    runtime.resolveSecret,
    runtime.redactor,
    false,
  )
  return interpolateStringTemplate(withSecrets, variables, (value) => value)
}

/**
 * Construct the interpolated URL, headers, and serialized request body for an `http-template` call.
 *
 * @param request - Normalized synthesis request.
 * @param runtime - Driver runtime context supplying secret resolution and redaction.
 * @returns Prepared HTTP request metadata.
 */
export function buildHttpTemplateRequest(
  request: TtsSynthesisRequest,
  runtime: TtsDriverRuntimeContext,
): HttpTemplatePreparedRequest {
  const config = HttpTemplateChannelConfigSchema.parse(request.parsedConfig)
  const voice = request.voice || config.voice
  const variables: TemplateVariables = {
    text: request.text,
    voice,
    speed: request.speed,
    emotion: request.emotion ?? '',
    format: request.format,
  }

  const rawEndpoint = request.channel.endpoint.trim()
  if (rawEndpoint.length === 0) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: 'http-template channel requires a non-empty endpoint URL',
    })
  }
  const url = interpolateStringTemplate(rawEndpoint, variables, encodeURIComponent)
  const headers = buildTemplateHeaders(config.headers, variables, runtime)
  const body = buildTemplateBody(config, variables, headers, runtime)
  assertOutboundHeadersSafe(headers)

  return {
    url,
    method: config.method,
    headers,
    body,
    voice,
    config,
  }
}

function readJsonDotPath(root: unknown, dotPath: string): unknown {
  let cursor: unknown = root
  for (const segment of dotPath.split('.')) {
    if (segment.length === 0 || FORBIDDEN_PATH_SEGMENTS.has(segment)) {
      throw createTtsError({
        code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
        message: `Forbidden JSON extraction path segment "${segment}"`,
      })
    }
    if (!isPlainRecord(cursor) || !Object.hasOwn(cursor, segment)) {
      return undefined
    }
    cursor = cursor[segment]
  }
  return cursor
}

function parseJsonAudioField(bytes: Uint8Array, responseAudioPath: string | undefined): string {
  if (responseAudioPath === undefined || responseAudioPath.trim().length === 0) {
    throw createTtsError({
      code: TtsErrorCode.INVALID_CHANNEL,
      message: 'http-template JSON response modes require responseAudioPath',
    })
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(new TextDecoder().decode(bytes))
  } catch (error: unknown) {
    throw createTtsError({
      code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
      message: 'http-template expected JSON response payload',
      cause: error,
    })
  }
  const extracted = readJsonDotPath(parsed, responseAudioPath.trim())
  if (typeof extracted !== 'string' || extracted.trim().length === 0) {
    throw createTtsError({
      code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
      message: `http-template response missing non-empty string at "${responseAudioPath}"`,
    })
  }
  return extracted.trim()
}

async function extractTemplateAudioBytes(
  response: SafeFetchResult,
  prepared: HttpTemplatePreparedRequest,
  request: TtsSynthesisRequest,
  runtime: TtsDriverRuntimeContext,
): Promise<Uint8Array> {
  if (prepared.config.responseMode === HttpTemplateResponseMode.BINARY) {
    return response.bytes
  }

  const fieldValue = parseJsonAudioField(response.bytes, prepared.config.responseAudioPath)
  if (prepared.config.responseMode === HttpTemplateResponseMode.JSON_BASE64) {
    const stripped = fieldValue.replace(DATA_URI_BASE64_PREFIX_PATTERN, '')
    const decoded = new Uint8Array(Buffer.from(stripped, 'base64'))
    if (decoded.byteLength === 0) {
      throw createTtsError({
        code: TtsErrorCode.DRIVER_PROTOCOL_ERROR,
        message: 'http-template base64 audio field decoded to zero bytes',
      })
    }
    return decoded
  }

  // Secondary JSON URL fetch must never pivot from a public endpoint into local loopback services.
  const isPrimaryLoopback =
    classifyHostAddress(new URL(response.finalUrl).hostname) === HostAddressClass.LOOPBACK
  const secondaryPolicy: TtsSsrfPolicy = isPrimaryLoopback
    ? runtime.ssrfPolicy
    : { ...runtime.ssrfPolicy, isLoopbackAllowed: false }
  const audioResponse = await safeFetchWithRedirects({
    url: fieldValue,
    method: HttpTemplateMethod.GET,
    headers: {},
    timeoutMs: request.timeoutMs,
    signal: request.signal,
    ssrfPolicy: secondaryPolicy,
    fetchFn: runtime.fetchFn,
    dnsLookup: runtime.dnsLookup,
    redactor: runtime.redactor,
  })
  assertHttpSynthesisResponseOk(audioResponse, TtsChannelKind.HTTP_TEMPLATE, runtime.redactor)
  return audioResponse.bytes
}

/**
 * Standardized declarative `http-template` TTS driver implementation.
 */
export const httpTemplateDriver: TtsDriver = {
  kind: TtsChannelKind.HTTP_TEMPLATE,

  resolveVoice(parsedConfig: Readonly<Record<string, unknown>>): string {
    const config = HttpTemplateChannelConfigSchema.parse(parsedConfig)
    return config.voice
  },

  async synthesize(
    request: TtsSynthesisRequest,
    runtime: TtsDriverRuntimeContext,
  ): Promise<TtsSynthesisResult> {
    const prepared = buildHttpTemplateRequest(request, runtime)
    const response = await safeFetchWithRedirects({
      url: prepared.url,
      method: prepared.method,
      headers: prepared.headers,
      body: prepared.body,
      timeoutMs: request.timeoutMs,
      signal: request.signal,
      ssrfPolicy: runtime.ssrfPolicy,
      fetchFn: runtime.fetchFn,
      dnsLookup: runtime.dnsLookup,
      redactor: runtime.redactor,
    })

    assertHttpSynthesisResponseOk(response, TtsChannelKind.HTTP_TEMPLATE, runtime.redactor)
    const audioBytes = await extractTemplateAudioBytes(response, prepared, request, runtime)
    return {
      audioBytes,
      format: request.format,
      voice: prepared.voice,
    }
  },
}
