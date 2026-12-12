/**
 * Anti-phishing and anti-prompt-injection sanitizer for inbound OneBot 11 JSON
 * (Ark/mini-program) and XML cards.
 */

import { createProtocolError, type Element, h, ProtocolErrorCode } from '@elysia-ai/protocol'
import {
  CardSecurityMode,
  DEFAULT_MAX_CARD_BYTES,
  ONEBOT_PLATFORM,
  type OneBotCardSecurityConfig,
} from './config.ts'

const MAX_SUMMARY_FIELD_CHARS = 200
const HTTP_STATUS_BAD_REQUEST = 400
const CARD_SUMMARY_PREFIX = '[卡片摘要]'
const OVERSIZED_CARD_PLACEHOLDER = '[已拦截超长卡片]'
const LINE_BREAK_AND_TAB_PATTERN = /[\r\n\t]+/g
const CONTROL_AND_FORMAT_CHAR_PATTERN = /[\p{Cc}\p{Cf}]/gu
const NON_HTTPS_SCHEME_URL_PATTERN = /\b(?!https\s*:\/\/)[a-z][a-z0-9+.-]*\s*:\/\/[^\s"'<>)]*/gi
const DANGEROUS_COLON_SCHEME_PATTERN =
  /\b(?:javascript|vbscript|data|file|blob|about)\s*:[^\s"'<>)]*/gi
const ASCII_UPPER_PATTERN = /[A-Z]/g
const WHITESPACE_CHAR_PATTERN = /\s/
const XML_TAG_STRIP_PATTERN = /<[^>]*>/g
const MULTI_SPACE_PATTERN = /\s{2,}/g
const XML_ENTITY_PATTERN = /&(?:amp|lt|gt|quot|#39);/g
const XML_ENTITY_MAP: Readonly<Record<string, string>> = {
  '&amp;': '&',
  '&lt;': '<',
  '&gt;': '>',
  '&quot;': '"',
  '&#39;': "'",
}

const DEFAULT_CARD_SECURITY: OneBotCardSecurityConfig = Object.freeze({
  mode: CardSecurityMode.REDACT_SUMMARY,
  allowRawCards: false,
  maxCardBytes: DEFAULT_MAX_CARD_BYTES,
})

/** Supported OneBot rich card segment kinds. */
export type OneBotCardKind = 'json' | 'xml'

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  const proto: unknown = Object.getPrototypeOf(value)
  return proto === Object.prototype || proto === null
}

function unescapeXmlEntities(input: string): string {
  return input.replace(XML_ENTITY_PATTERN, (entity) => XML_ENTITY_MAP[entity] ?? entity)
}

function foldAsciiLower(input: string): string {
  // 1:1 length-preserving ASCII folding avoids Unicode case-expansion offset drift (e.g. 'İ').
  return input.replace(ASCII_UPPER_PATTERN, (char) => char.toLowerCase())
}

function isXmlTagBoundaryChar(char: string | undefined): boolean {
  return char === '>' || char === '/' || (char !== undefined && WHITESPACE_CHAR_PATTERN.test(char))
}

/**
 * Sanitize a single extracted card metadata field by stripping control and BiDi/format
 * characters, all non-`https://` URI schemes (`ftp://`, `weixin://`, `mqqapi://`,
 * `http://`, `javascript:`, `file:`, `data:`, etc.), and truncating to `200` characters.
 *
 * @param rawField - Raw extracted string from a JSON or XML card.
 * @returns Cleaned, bounded plain-text field value.
 */
export function sanitizeCardField(rawField: string): string {
  const cleaned = rawField
    .replace(LINE_BREAK_AND_TAB_PATTERN, ' ')
    .replace(CONTROL_AND_FORMAT_CHAR_PATTERN, '')
    .replace(NON_HTTPS_SCHEME_URL_PATTERN, '')
    .replace(DANGEROUS_COLON_SCHEME_PATTERN, '')
    .replace(MULTI_SPACE_PATTERN, ' ')
    .trim()

  if (cleaned.length <= MAX_SUMMARY_FIELD_CHARS) return cleaned
  return `${cleaned.slice(0, MAX_SUMMARY_FIELD_CHARS)}...`
}

const WHITELISTED_META_KEYS = ['tag', 'title', 'desc'] as const

function collectSectionSummaryFields(
  sectionValue: Record<string, unknown>,
  outFields: string[],
): void {
  for (const fieldKey of WHITELISTED_META_KEYS) {
    if (!Object.hasOwn(sectionValue, fieldKey)) continue
    const candidate = sectionValue[fieldKey]
    if (typeof candidate !== 'string') continue
    const sanitized = sanitizeCardField(candidate)
    if (sanitized.length > 0) outFields.push(sanitized)
  }
}

function collectMetaSummaryFields(meta: Record<string, unknown>, outFields: string[]): void {
  for (const [sectionKey, sectionValue] of Object.entries(meta)) {
    if (!Object.hasOwn(meta, sectionKey) || !isPlainRecord(sectionValue)) continue
    collectSectionSummaryFields(sectionValue, outFields)
  }
}

function extractJsonCardFields(rawJson: string): string[] {
  let parsed: unknown
  try {
    parsed = JSON.parse(rawJson) as unknown
  } catch {
    return []
  }
  if (!isPlainRecord(parsed)) return []

  const fields: string[] = []
  if (Object.hasOwn(parsed, 'meta') && isPlainRecord(parsed.meta)) {
    collectMetaSummaryFields(parsed.meta, fields)
  }
  if (Object.hasOwn(parsed, 'prompt') && typeof parsed.prompt === 'string') {
    const prompt = sanitizeCardField(parsed.prompt)
    if (prompt.length > 0 && !fields.includes(prompt)) {
      fields.push(prompt)
    }
  }
  return fields
}

function findXmlTagBounds(
  rawXml: string,
  lowerXml: string,
  tagName: string,
  startFrom: number,
): { readonly openStart: number; readonly openEnd: number } | null {
  const openToken = `<${tagName}`
  let cursor = startFrom
  while (cursor < lowerXml.length) {
    const openStart = lowerXml.indexOf(openToken, cursor)
    if (openStart < 0) return null
    const afterName = lowerXml[openStart + openToken.length]
    if (!isXmlTagBoundaryChar(afterName)) {
      cursor = openStart + openToken.length
      continue
    }
    const openEnd = rawXml.indexOf('>', openStart + openToken.length)
    return openEnd < 0 ? null : { openStart, openEnd }
  }
  return null
}

function extractLinearXmlTagText(rawXml: string, lowerXml: string, tagName: string): string {
  let cursor = 0
  while (cursor < lowerXml.length) {
    const bounds = findXmlTagBounds(rawXml, lowerXml, tagName, cursor)
    if (bounds === null) return ''
    if (rawXml[bounds.openEnd - 1] === '/') {
      cursor = bounds.openEnd + 1
      continue
    }
    const closeStart = lowerXml.indexOf(`</${tagName}>`, bounds.openEnd + 1)
    if (closeStart < 0) return ''
    const inner = rawXml.slice(bounds.openEnd + 1, closeStart).replace(XML_TAG_STRIP_PATTERN, ' ')
    return sanitizeCardField(unescapeXmlEntities(inner))
  }
  return ''
}

function resolveAttrSearchRange(
  rawXml: string,
  lowerXml: string,
  scopeTag?: string,
): { readonly start: number; readonly end: number } | null {
  if (scopeTag === undefined) return { start: 0, end: rawXml.length }
  const bounds = findXmlTagBounds(rawXml, lowerXml, scopeTag, 0)
  return bounds === null ? null : { start: bounds.openStart, end: bounds.openEnd }
}

function extractLinearXmlAttr(
  rawXml: string,
  lowerXml: string,
  attrName: string,
  scopeTag?: string,
): string {
  const range = resolveAttrSearchRange(rawXml, lowerXml, scopeTag)
  if (range === null) return ''

  const token = `${attrName}=`
  let cursor = range.start
  while (cursor < range.end) {
    const keyIndex = lowerXml.indexOf(token, cursor)
    if (keyIndex < 0 || keyIndex >= range.end) return ''
    const prevChar = keyIndex > 0 ? rawXml[keyIndex - 1] : undefined
    if (prevChar === undefined || !WHITESPACE_CHAR_PATTERN.test(prevChar)) {
      cursor = keyIndex + 1
      continue
    }
    const quoteIndex = keyIndex + token.length
    const quote = rawXml[quoteIndex]
    if (quote !== '"' && quote !== "'") {
      cursor = quoteIndex
      continue
    }
    const valueEnd = rawXml.indexOf(quote, quoteIndex + 1)
    if (valueEnd < 0 || valueEnd > range.end) return ''
    return sanitizeCardField(unescapeXmlEntities(rawXml.slice(quoteIndex + 1, valueEnd)))
  }
  return ''
}

function extractXmlCardFields(rawXml: string): string[] {
  const lowerXml = foldAsciiLower(rawXml)
  const candidates = [
    extractLinearXmlAttr(rawXml, lowerXml, 'name', 'source'),
    extractLinearXmlTagText(rawXml, lowerXml, 'title'),
    extractLinearXmlTagText(rawXml, lowerXml, 'summary'),
    extractLinearXmlAttr(rawXml, lowerXml, 'brief'),
  ]
  const uniqueFields: string[] = []
  for (const field of candidates) {
    if (field.length > 0 && !uniqueFields.includes(field)) {
      uniqueFields.push(field)
    }
  }
  return uniqueFields
}

function formatCardSummary(fields: readonly string[]): string {
  if (fields.length === 0) return CARD_SUMMARY_PREFIX
  const deduplicated: string[] = []
  for (const field of fields) {
    if (!deduplicated.includes(field)) deduplicated.push(field)
  }
  return `${CARD_SUMMARY_PREFIX} ${deduplicated.join(' - ')}`
}

/**
 * Sanitize an inbound OneBot 11 `json` or `xml` rich card according to `cardSecurity`.
 *
 * - In `'drop'` mode, returns an empty element list.
 * - Rejects cards exceeding `maxCardBytes` without parsing, returning `[已拦截超长卡片]`.
 * - In default `'redact-summary'` mode, extracts only whitelisted summary fields, strips
 *   dangerous schemes and control chars, and omits `raw` elements unless `allowRawCards` is `true`.
 *
 * @param kind - Card segment kind (`'json'` or `'xml'`).
 * @param rawData - Raw string payload carried in `segment.data.data`.
 * @param config - Optional partial {@link OneBotCardSecurityConfig} overrides.
 * @returns Frozen sanitized {@link Element} array.
 */
export function sanitizeOneBotCard(
  kind: OneBotCardKind,
  rawData: string,
  config?: Partial<OneBotCardSecurityConfig>,
): readonly Element[] {
  const resolved: OneBotCardSecurityConfig = { ...DEFAULT_CARD_SECURITY, ...config }
  if (!Number.isFinite(resolved.maxCardBytes) || resolved.maxCardBytes <= 0) {
    throw createProtocolError({
      code: ProtocolErrorCode.INVALID_ELEMENT,
      message: `OneBot maxCardBytes must be a positive finite number (received ${String(resolved.maxCardBytes)})`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
    })
  }
  if (resolved.mode === CardSecurityMode.DROP) {
    return Object.freeze([])
  }

  if (Buffer.byteLength(rawData, 'utf8') > resolved.maxCardBytes) {
    return Object.freeze([h.text(OVERSIZED_CARD_PLACEHOLDER)])
  }

  const fields = kind === 'json' ? extractJsonCardFields(rawData) : extractXmlCardFields(rawData)
  const summary = formatCardSummary(fields)
  const elements: Element[] = [h.text(summary)]

  if (resolved.allowRawCards) {
    elements.push(h.raw(ONEBOT_PLATFORM, { type: kind, data: { data: rawData } }, summary))
  }
  return Object.freeze(elements)
}
