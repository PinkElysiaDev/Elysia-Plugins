/**
 * Lossless bidirectional translator between OneBot 11 CQ-code strings, OneBot 11
 * Array message segments, and Elysia-AI canonical {@link Element} AST nodes.
 *
 * Enforces single-pass CQ entity unescaping (decoding `&amp;` strictly last / once)
 * to eliminate double-decoding CQ injection vulnerabilities.
 */

import { type Element, ElementType, h } from '@elysia-ai/protocol'
import { sanitizeOneBotCard } from './card-sanitizer.ts'
import { ONEBOT_PLATFORM, type OneBotCardSecurityConfig } from './config.ts'

const CQ_OPEN_PREFIX = '[CQ:'
const CQ_OPEN_PREFIX_LENGTH = CQ_OPEN_PREFIX.length
const CQ_TYPE_PATTERN = /^[a-zA-Z0-9_-]+$/
const CQ_ENTITY_PATTERN = /&(?:amp|#91|#93|#44);/g
const CQ_UNESCAPE_MAP: Readonly<Record<string, string>> = {
  '&#91;': '[',
  '&#93;': ']',
  '&#44;': ',',
  '&amp;': '&',
}
const DEFAULT_FILE_NAME = 'file'
const FACE_FALLBACK_TEXT = '[表情]'
const POKE_FALLBACK_TEXT = '[戳一戳]'
const FORWARD_FALLBACK_TEXT = '[合并转发]'

/**
 * Standard OneBot 11 array message segment (`{ type, data }`).
 */
export interface OneBotSegment {
  /** OneBot segment type (e.g. `'text'`, `'at'`, `'reply'`, `'image'`, `'record'`). */
  readonly type: string
  /** Segment parameter map. */
  readonly data: Readonly<Record<string, unknown>>
}

/** Inbound OneBot 11 `message` wire format: either a CQ-code string or segment array. */
export type OneBotMessagePayload = string | readonly OneBotSegment[]

/**
 * Options controlling inbound OneBot message decoding in {@link oneBotMessageToElements}.
 */
export interface ParseOneBotMessageOptions {
  /** Optional card anti-phishing configuration applied to `json`/`xml` segments. */
  readonly cardSecurity?: Partial<OneBotCardSecurityConfig>
}

/**
 * Escape raw text for OneBot 11 CQ-code message body (`&` MUST be escaped first).
 *
 * @param input - Plain text string.
 * @returns Escaped CQ-code text safe outside `[CQ:...]` tags.
 */
export function escapeCQText(input: string): string {
  return input.replaceAll('&', '&amp;').replaceAll('[', '&#91;').replaceAll(']', '&#93;')
}

/**
 * Escape a parameter value embedded inside a `[CQ:type,key=value]` tag.
 *
 * @param input - Raw parameter value string.
 * @returns Escaped CQ parameter value with commas additionally encoded.
 */
export function escapeCQParam(input: string): string {
  return escapeCQText(input).replaceAll(',', '&#44;')
}

/**
 * Unescape OneBot 11 CQ entities in a single pass so `&amp;#91;` decodes once to
 * `&#91;` and can NEVER be double-decoded into `[`.
 *
 * @param input - Escaped CQ text or parameter value.
 * @returns Single-pass decoded string.
 */
export function unescapeCQ(input: string): string {
  return input.replace(CQ_ENTITY_PATTERN, (entity) => CQ_UNESCAPE_MAP[entity] ?? entity)
}

/**
 * Narrow an unknown value to a structurally valid {@link OneBotSegment}.
 *
 * @param value - Candidate segment object.
 * @returns `true` when `value` has string `type` and plain-object `data`.
 */
export function isOneBotSegment(value: unknown): value is OneBotSegment {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false
  const candidate = value as { type?: unknown; data?: unknown }
  return (
    typeof candidate.type === 'string' &&
    typeof candidate.data === 'object' &&
    candidate.data !== null &&
    !Array.isArray(candidate.data)
  )
}

function parseCQParams(rawBody: string, firstCommaIndex: number): Record<string, string> {
  const data: Record<string, string> = {}
  if (firstCommaIndex < 0) return data

  const pairs = rawBody.slice(firstCommaIndex + 1).split(',')
  for (const pair of pairs) {
    if (pair.length === 0) continue
    const eqIndex = pair.indexOf('=')
    if (eqIndex <= 0) continue
    const key = pair.slice(0, eqIndex).trim()
    if (key.length === 0) continue
    const rawValue = pair.slice(eqIndex + 1)
    data[key] = unescapeCQ(rawValue)
  }
  return data
}

function pushTextSegment(segments: OneBotSegment[], rawSlice: string): void {
  if (rawSlice.length === 0) return
  const decoded = unescapeCQ(rawSlice)
  const previous = segments[segments.length - 1]
  if (previous !== undefined && previous.type === 'text') {
    const prevText = readStringField(previous.data, 'text') ?? ''
    segments[segments.length - 1] = { type: 'text', data: { text: prevText + decoded } }
    return
  }
  segments.push({ type: 'text', data: { text: decoded } })
}

/**
 * Parse a OneBot 11 CQ-code string into canonical {@link OneBotSegment} array entries
 * using a linear single-pass index scanner (zero backtracking regexes).
 *
 * @param raw - Raw OneBot 11 CQ-code message string.
 * @returns Ordered array of decoded {@link OneBotSegment} objects.
 */
export function parseCQCodeToSegments(raw: string): OneBotSegment[] {
  const segments: OneBotSegment[] = []
  let cursor = 0

  while (cursor < raw.length) {
    const tagStart = raw.indexOf(CQ_OPEN_PREFIX, cursor)
    if (tagStart < 0) {
      pushTextSegment(segments, raw.slice(cursor))
      break
    }
    if (tagStart > cursor) {
      pushTextSegment(segments, raw.slice(cursor, tagStart))
    }

    const searchFrom = tagStart + CQ_OPEN_PREFIX_LENGTH
    const tagEnd = raw.indexOf(']', searchFrom)
    if (tagEnd < 0) {
      pushTextSegment(segments, raw.slice(tagStart))
      break
    }

    // If another "[CQ:" starts before "]", treat the unclosed prefix as literal text.
    const nestedOpen = raw.indexOf(CQ_OPEN_PREFIX, searchFrom)
    if (nestedOpen >= 0 && nestedOpen < tagEnd) {
      pushTextSegment(segments, raw.slice(tagStart, nestedOpen))
      cursor = nestedOpen
      continue
    }

    const body = raw.slice(searchFrom, tagEnd)
    const commaIndex = body.indexOf(',')
    const cqType = (commaIndex < 0 ? body : body.slice(0, commaIndex)).trim()
    if (!CQ_TYPE_PATTERN.test(cqType)) {
      pushTextSegment(segments, CQ_OPEN_PREFIX)
      cursor = searchFrom
      continue
    }

    segments.push({ type: cqType, data: parseCQParams(body, commaIndex) })
    cursor = tagEnd + 1
  }

  return segments
}

/**
 * Serialize an array of {@link OneBotSegment} entries into a OneBot 11 CQ-code string.
 *
 * @param segments - Segments to serialize.
 * @returns Escaped CQ-code wire string.
 */
export function stringifySegmentsToCQCode(segments: readonly OneBotSegment[]): string {
  const parts: string[] = []
  for (const segment of segments) {
    if (segment.type === 'text') {
      parts.push(escapeCQText(readStringField(segment.data, 'text') ?? ''))
      continue
    }
    const paramParts: string[] = []
    for (const [key, value] of Object.entries(segment.data)) {
      if (value === undefined || value === null) continue
      paramParts.push(`${key}=${escapeCQParam(String(value))}`)
    }
    const paramSuffix = paramParts.length > 0 ? `,${paramParts.join(',')}` : ''
    parts.push(`${CQ_OPEN_PREFIX}${segment.type}${paramSuffix}]`)
  }
  return parts.join('')
}

function readStringField(data: Readonly<Record<string, unknown>>, key: string): string | undefined {
  const value = data[key]
  if (typeof value === 'string') return value
  if (typeof value === 'number' || typeof value === 'boolean') return String(value)
  return undefined
}

function readNonEmptyString(
  data: Readonly<Record<string, unknown>>,
  key: string,
): string | undefined {
  const value = readStringField(data, key)
  return value !== undefined && value.length > 0 ? value : undefined
}

function resolveSegmentMediaSrc(data: Readonly<Record<string, unknown>>): string | undefined {
  return readNonEmptyString(data, 'url') ?? readNonEmptyString(data, 'file')
}

function formatRawSegmentFallback(segment: OneBotSegment): string | undefined {
  switch (segment.type) {
    case 'face':
      return FACE_FALLBACK_TEXT
    case 'poke':
      return POKE_FALLBACK_TEXT
    case 'forward':
      return FORWARD_FALLBACK_TEXT
    default:
      return undefined
  }
}

function convertSingleSegmentToElements(
  segment: OneBotSegment,
  options?: ParseOneBotMessageOptions,
): readonly Element[] {
  const data = segment.data
  switch (segment.type) {
    case 'text': {
      const text = readStringField(data, 'text') ?? ''
      return text.length > 0 ? [h.text(text)] : []
    }
    case 'at': {
      const qq = readNonEmptyString(data, 'qq')
      if (qq === undefined) return []
      return qq === 'all' ? [h.atAll()] : [h.at(qq, readNonEmptyString(data, 'name'))]
    }
    case 'reply': {
      const id = readNonEmptyString(data, 'id')
      return id !== undefined ? [h.quote(id)] : []
    }
    case 'image': {
      const src = resolveSegmentMediaSrc(data)
      return src !== undefined ? [h.image(src)] : []
    }
    case 'record': {
      const src = resolveSegmentMediaSrc(data)
      return src !== undefined ? [h.audio(src)] : []
    }
    case 'video': {
      const src = resolveSegmentMediaSrc(data)
      return src !== undefined ? [h.video(src)] : []
    }
    case 'file': {
      const src = resolveSegmentMediaSrc(data)
      if (src === undefined) return []
      const filename =
        readNonEmptyString(data, 'name') ?? readNonEmptyString(data, 'file') ?? DEFAULT_FILE_NAME
      return [h.file(src, filename)]
    }
    case 'json':
    case 'xml':
      return sanitizeOneBotCard(
        segment.type,
        readStringField(data, 'data') ?? '',
        options?.cardSecurity,
      )
    default:
      return [h.raw(ONEBOT_PLATFORM, segment, formatRawSegmentFallback(segment))]
  }
}

/**
 * Decode an inbound OneBot 11 CQ-code string or Array segment list into a normalized,
 * frozen Elysia-AI {@link Element} array.
 *
 * Identical semantic messages produce deep-equal `Element[]` regardless of wire format.
 *
 * @param message - Raw CQ string or array of {@link OneBotSegment} items.
 * @param options - Optional card sanitization settings.
 * @returns Normalized frozen {@link Element} array.
 */
export function oneBotMessageToElements(
  message: OneBotMessagePayload,
  options?: ParseOneBotMessageOptions,
): readonly Element[] {
  const segments = typeof message === 'string' ? parseCQCodeToSegments(message) : message
  const converted: Element[] = []
  for (const segment of segments) {
    converted.push(...convertSingleSegmentToElements(segment, options))
  }
  return h.normalize(converted)
}

/**
 * Convert a single normalized {@link Element} node into OneBot 11 outbound segments.
 *
 * Complex media resolution (`internal:media/`) and solo-message flushing for `audio`/`video`
 * are orchestrated by `OneBotMessageEncoder`.
 *
 * @param element - Normalized element node.
 * @returns Zero or more {@link OneBotSegment} objects representing `element`.
 */
export function elementToOneBotSegments(element: Element): OneBotSegment[] {
  switch (element.type) {
    case ElementType.TEXT:
      return [{ type: 'text', data: { text: (element as Element<'text'>).attrs.content } }]
    case ElementType.AT: {
      const attrs = (element as Element<'at'>).attrs
      if (attrs.type === 'all') return [{ type: 'at', data: { qq: 'all' } }]
      const targetId = attrs.id ?? ''
      return targetId.length > 0 ? [{ type: 'at', data: { qq: targetId } }] : []
    }
    case ElementType.SHARP: {
      const attrs = (element as Element<'sharp'>).attrs
      return [{ type: 'text', data: { text: `#${attrs.name ?? attrs.id}` } }]
    }
    case ElementType.QUOTE:
      return [{ type: 'reply', data: { id: (element as Element<'quote'>).attrs.id } }]
    case ElementType.IMAGE:
      return [{ type: 'image', data: { file: (element as Element<'image'>).attrs.src } }]
    case ElementType.AUDIO:
      return [{ type: 'record', data: { file: (element as Element<'audio'>).attrs.src } }]
    case ElementType.VIDEO:
      return [{ type: 'video', data: { file: (element as Element<'video'>).attrs.src } }]
    case ElementType.FILE: {
      const attrs = (element as Element<'file'>).attrs
      return [{ type: 'text', data: { text: `[文件: ${attrs.filename}] ${attrs.src}` } }]
    }
    case ElementType.RAW: {
      const attrs = (element as Element<'raw'>).attrs
      if (attrs.platform === ONEBOT_PLATFORM && isOneBotSegment(attrs.payload)) {
        return [attrs.payload]
      }
      return attrs.fallbackText ? [{ type: 'text', data: { text: attrs.fallbackText } }] : []
    }
    default: {
      const fallback = h.toPlainText([element])
      return fallback.length > 0 ? [{ type: 'text', data: { text: fallback } }] : []
    }
  }
}
