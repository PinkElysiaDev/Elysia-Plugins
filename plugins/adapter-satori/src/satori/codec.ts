/**
 * Lossless bidirectional Satori v1 Element XML/AST codec and Satori <-> Elysia
 * entity/event translators for `@elysia-ai/protocol/satori`.
 */

import { randomUUID } from 'node:crypto'
import {
  type BotStatusEvent,
  type Channel,
  type ChannelTarget,
  ChannelType,
  createProtocolError,
  type Element,
  type ElementAttrsMap,
  ElementType,
  type Fragment,
  type Guild,
  type GuildMember,
  GuildMemberChangeAction,
  type GuildMemberChangedEvent,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  isProtocolMethodName,
  type Login,
  LoginStatus,
  type Message,
  type MessageAuthor,
  type MessageDeletedEvent,
  type MessageQuoteRef,
  type MessageUpdatedEvent,
  type ParseElementOptions,
  ProtocolErrorCode,
  type ProtocolEventName,
  ProtocolLimits,
  type ProtocolMethodName,
  ProtocolRequestKind,
  type RequestEvent,
  type User,
} from '@elysia-ai/protocol'
import { formatFederatedPlatform } from './shared.ts'
import { filterSafeSatoriProxyUrls } from './ssrf.ts'
import {
  type SatoriChannel,
  SatoriChannelType,
  type SatoriElement,
  type SatoriEvent,
  SatoriEventType,
  type SatoriGuild,
  type SatoriGuildMember,
  type SatoriLogin,
  SatoriLoginStatus,
  type SatoriMessage,
  type SatoriUser,
} from './types.ts'

const HTTP_STATUS_BAD_REQUEST = 400
const CLOSING_TAG_PREFIX_LENGTH = 2
const ERROR_SNIPPET_LENGTH = 24
const DEFAULT_FILE_NAME = 'file'
const XML_TAG_NAME_PATTERN = /^[a-z][a-z0-9:_-]*$/i
const NUMERIC_TIMESTAMP_PATTERN = /^-?\d+(?:\.\d+)?$/
const WHITESPACE_CHAR_PATTERN = /\s/
const ATTR_NAME_CHAR_PATTERN = /[A-Za-z0-9:_-]/
const XML_ENTITY_PATTERN = /&(?:amp|lt|gt|quot|#39|apos);/g
const XML_UNESCAPE_MAP: Readonly<Record<string, string>> = {
  '&amp;': '&',
  '&lt;': '<',
  '&gt;': '>',
  '&quot;': '"',
  '&#39;': "'",
  '&apos;': "'",
}

const UNWRAP_PASSTHROUGH_TAGS: ReadonlySet<string> = new Set([
  'b',
  'strong',
  'i',
  'em',
  'u',
  'ins',
  's',
  'del',
  'code',
  'spl',
  'sup',
  'sub',
  'message',
])

const VALID_AT_TYPES: ReadonlySet<string> = new Set(['user', 'all', 'here', 'role'])
const VALID_BUTTON_TYPES: ReadonlySet<string> = new Set(['action', 'link', 'input'])
const VALID_BUTTON_STYLES: ReadonlySet<string> = new Set(['primary', 'secondary', 'danger'])
const VALID_MARKDOWN_FLAVORS: ReadonlySet<string> = new Set(['commonmark', 'gfm', 'telegram-v2'])
const SATORI_MEDIA_TAGS: ReadonlySet<string> = new Set([
  'img',
  ElementType.IMAGE,
  ElementType.AUDIO,
  ElementType.VIDEO,
  ElementType.FILE,
])
const SATORI_INTERACTIVE_TAGS: ReadonlySet<string> = new Set([
  ElementType.BUTTON,
  ElementType.CARD,
  ElementType.MARKDOWN,
  ElementType.RAW,
])
const SATORI_REFERENCE_TAGS: ReadonlySet<string> = new Set([
  ElementType.AT,
  ElementType.SHARP,
  ElementType.QUOTE,
])

interface SatoriXmlOpenFrame {
  readonly type: string
  readonly attrs: Record<string, string>
  readonly children: SatoriElement[]
}

interface SatoriXmlParseState {
  readonly xml: string
  readonly maxDepth: number
  readonly maxNodes: number
  readonly stack: SatoriXmlOpenFrame[]
  readonly rootChildren: SatoriElement[]
  cursor: number
  nodeCount: number
}

/**
 * Union describing one typed protocol event ready to be emitted via `ctx.emit`.
 */
export type ProtocolEventDispatch =
  | { readonly eventName: 'protocol/message'; readonly payload: InboundMessageEvent }
  | { readonly eventName: 'protocol/message-updated'; readonly payload: MessageUpdatedEvent }
  | { readonly eventName: 'protocol/message-deleted'; readonly payload: MessageDeletedEvent }
  | { readonly eventName: 'protocol/interaction'; readonly payload: InteractionEvent }
  | { readonly eventName: 'protocol/bot-status'; readonly payload: BotStatusEvent }
  | {
      readonly eventName: 'protocol/guild-member-changed'
      readonly payload: GuildMemberChangedEvent
    }
  | { readonly eventName: 'protocol/request'; readonly payload: RequestEvent }

/**
 * Input passed to {@link protocolEventToSatoriEvent} to encode one Elysia protocol event.
 */
export interface ProtocolEventToSatoriInput {
  /** Monotonic server sequence number assigned to this event. */
  readonly sn: number
  /** Authoritative Elysia protocol event channel name. */
  readonly eventName: ProtocolEventName
  /** Event payload matching `eventName`. */
  readonly payload:
    | InboundMessageEvent
    | MessageUpdatedEvent
    | MessageDeletedEvent
    | InteractionEvent
    | BotStatusEvent
    | GuildMemberChangedEvent
    | RequestEvent
  /** Wire login snapshot for the event's receiving bot. */
  readonly login: SatoriLogin
  /** Explicit override for `login-added` / `login-updated` / `login-removed` on `protocol/bot-status`. */
  readonly loginEventType?:
    | typeof SatoriEventType.LOGIN_ADDED
    | typeof SatoriEventType.LOGIN_UPDATED
    | typeof SatoriEventType.LOGIN_REMOVED
}

/**
 * Options passed to {@link satoriEventToProtocolDispatch} on the Satori client side.
 */
export interface SatoriEventToProtocolOptions {
  /** Optional isolation prefix applied to `event.login.platform`. */
  readonly platformPrefix?: string
  /** Optional fallback SSRF-safe `proxyUrls` advertised in `READY` or `META`. */
  readonly fallbackProxyUrls?: readonly string[]
}

function throwInvalidSatoriXml(
  message: string,
  details?: Readonly<Record<string, unknown>>,
): never {
  throw createProtocolError({
    code: ProtocolErrorCode.INVALID_ELEMENT,
    message,
    httpStatus: HTTP_STATUS_BAD_REQUEST,
    details,
  })
}

function unescapeSatoriXml(text: string): string {
  return text.replace(XML_ENTITY_PATTERN, (entity) => XML_UNESCAPE_MAP[entity] ?? entity)
}

function appendSatoriNode(state: SatoriXmlParseState, node: SatoriElement): void {
  state.nodeCount += 1
  if (state.nodeCount > state.maxNodes) {
    throwInvalidSatoriXml(`Satori XML exceeded maxNodes limit (${state.maxNodes})`, {
      maxNodes: state.maxNodes,
    })
  }
  const parent = state.stack[state.stack.length - 1]
  if (parent !== undefined) {
    parent.children.push(node)
    return
  }
  state.rootChildren.push(node)
}

function appendSatoriTextNode(state: SatoriXmlParseState, rawSlice: string): void {
  if (rawSlice.length === 0) return
  appendSatoriNode(
    state,
    Object.freeze({
      type: ElementType.TEXT,
      attrs: Object.freeze({ content: unescapeSatoriXml(rawSlice) }),
      children: Object.freeze([]),
    }),
  )
}

function findTagCloseIndex(xml: string, startIndex: number): number {
  let activeQuote: string | null = null
  for (let index = startIndex; index < xml.length; index += 1) {
    const ch = xml[index]
    if (activeQuote !== null) {
      if (ch === activeQuote) activeQuote = null
      continue
    }
    if (ch === '"' || ch === "'") {
      activeQuote = ch
      continue
    }
    if (ch === '>') return index
  }
  return -1
}

function skipWs(text: string, start: number): number {
  let cursor = start
  while (cursor < text.length && WHITESPACE_CHAR_PATTERN.test(text[cursor] ?? '')) {
    cursor += 1
  }
  return cursor
}

function readSingleSatoriAttr(
  attrSlice: string,
  startCursor: number,
): { readonly name: string; readonly value: string; readonly nextCursor: number } | null {
  let cursor = startCursor
  while (cursor < attrSlice.length && ATTR_NAME_CHAR_PATTERN.test(attrSlice[cursor] ?? '')) {
    cursor += 1
  }
  const name = attrSlice.slice(startCursor, cursor)
  if (name.length === 0) return null

  cursor = skipWs(attrSlice, cursor)
  if (attrSlice[cursor] !== '=') {
    return { name, value: 'true', nextCursor: cursor }
  }
  cursor = skipWs(attrSlice, cursor + 1)
  const quote = attrSlice[cursor]
  if (quote !== '"' && quote !== "'") return null

  const endQuote = attrSlice.indexOf(quote, cursor + 1)
  if (endQuote < 0) return null
  return {
    name,
    value: unescapeSatoriXml(attrSlice.slice(cursor + 1, endQuote)),
    nextCursor: endQuote + 1,
  }
}

function parseSatoriRawAttrs(attrSlice: string): Record<string, string> {
  const attrs: Record<string, string> = {}
  let cursor = skipWs(attrSlice, 0)
  while (cursor < attrSlice.length) {
    const parsed = readSingleSatoriAttr(attrSlice, cursor)
    if (parsed === null) {
      throwInvalidSatoriXml(
        `Malformed Satori XML attribute near "${attrSlice.slice(cursor, cursor + ERROR_SNIPPET_LENGTH)}"`,
      )
    }
    attrs[parsed.name] = parsed.value
    cursor = skipWs(attrSlice, parsed.nextCursor)
  }
  return attrs
}

function consumeSatoriClosingTag(state: SatoriXmlParseState, tagEnd: number): void {
  const tagName = state.xml
    .slice(state.cursor + CLOSING_TAG_PREFIX_LENGTH, tagEnd)
    .trim()
    .toLowerCase()
  const openFrame = state.stack.pop()
  if (openFrame === undefined || openFrame.type !== tagName) {
    throwInvalidSatoriXml(`Mismatched Satori XML closing tag </${tagName}>`, { tagName })
  }
  appendSatoriNode(
    state,
    Object.freeze({
      type: openFrame.type,
      attrs: Object.freeze({ ...openFrame.attrs }),
      children: Object.freeze(openFrame.children),
    }),
  )
  state.cursor = tagEnd + 1
}

function consumeSatoriOpeningTag(state: SatoriXmlParseState, tagEnd: number): void {
  const rawInner = state.xml.slice(state.cursor + 1, tagEnd)
  const isSelfClosing = rawInner.endsWith('/')
  const header = (isSelfClosing ? rawInner.slice(0, -1) : rawInner).trim()
  const firstSpace = header.search(WHITESPACE_CHAR_PATTERN)
  const rawTagName = firstSpace < 0 ? header : header.slice(0, firstSpace)
  if (!XML_TAG_NAME_PATTERN.test(rawTagName)) {
    appendSatoriTextNode(state, state.xml.slice(state.cursor, tagEnd + 1))
    state.cursor = tagEnd + 1
    return
  }

  const tagName = rawTagName.toLowerCase()
  const attrSlice = firstSpace < 0 ? '' : header.slice(firstSpace + 1)
  const attrs = parseSatoriRawAttrs(attrSlice)
  if (state.stack.length + 1 > state.maxDepth) {
    throwInvalidSatoriXml(`Satori XML exceeded maxDepth limit (${state.maxDepth})`, {
      maxDepth: state.maxDepth,
    })
  }
  if (isSelfClosing) {
    appendSatoriNode(
      state,
      Object.freeze({ type: tagName, attrs: Object.freeze(attrs), children: Object.freeze([]) }),
    )
  } else {
    state.stack.push({ type: tagName, attrs, children: [] })
  }
  state.cursor = tagEnd + 1
}

function hasNextSatoriXmlNode(state: SatoriXmlParseState): boolean {
  const nextLt = state.xml.indexOf('<', state.cursor)
  if (nextLt < 0) {
    appendSatoriTextNode(state, state.xml.slice(state.cursor))
    return false
  }
  if (nextLt > state.cursor) {
    appendSatoriTextNode(state, state.xml.slice(state.cursor, nextLt))
    state.cursor = nextLt
  }
  if (state.xml.startsWith('<!', state.cursor)) {
    throwInvalidSatoriXml('Satori XML DTD and entity declarations are forbidden')
  }
  const tagEnd = findTagCloseIndex(state.xml, state.cursor + 1)
  if (tagEnd < 0) {
    appendSatoriTextNode(state, state.xml.slice(state.cursor))
    return false
  }
  if (state.xml[state.cursor + 1] === '/') {
    consumeSatoriClosingTag(state, tagEnd)
  } else {
    consumeSatoriOpeningTag(state, tagEnd)
  }
  return true
}

/**
 * Parse a Satori v1 XML markup string into immutable {@link SatoriElement} AST nodes
 * while enforcing byte, depth, node-count, and anti-DTD/anti-double-decode limits.
 *
 * @param xml - Raw Satori v1 XML markup string.
 * @param options - Optional safety limit overrides.
 * @returns Frozen array of parsed {@link SatoriElement} nodes.
 */
export function parseSatoriElements(
  xml: string,
  options: ParseElementOptions = {},
): readonly SatoriElement[] {
  const maxBytes = options.maxBytes ?? ProtocolLimits.MAX_XML_BYTES
  const maxDepth = options.maxDepth ?? ProtocolLimits.MAX_ELEMENT_DEPTH
  const maxNodes = options.maxNodes ?? ProtocolLimits.MAX_ELEMENT_NODES

  const byteLength = Buffer.byteLength(xml, 'utf8')
  if (byteLength > maxBytes) {
    throwInvalidSatoriXml(`Satori XML (${byteLength} bytes) exceeds maxBytes (${maxBytes})`, {
      byteLength,
      maxBytes,
    })
  }
  const state: SatoriXmlParseState = {
    xml,
    maxDepth,
    maxNodes,
    stack: [],
    rootChildren: [],
    cursor: 0,
    nodeCount: 0,
  }
  while (state.cursor < xml.length && hasNextSatoriXmlNode(state)) {}

  const unclosed = state.stack.at(-1)
  if (unclosed !== undefined) {
    throwInvalidSatoriXml(`Unclosed Satori XML tag <${unclosed.type}>`, { tagName: unclosed.type })
  }
  return Object.freeze(state.rootChildren)
}

function serializeSatoriAttr(key: string, value: unknown): string | null {
  if (value === undefined) return null
  if (typeof value === 'string') return `${key}="${h.escape(value, true)}"`
  if (typeof value === 'number' || typeof value === 'boolean') {
    return `${key}="${String(value)}"`
  }
  return `${key}="${h.escape(JSON.stringify(value), true)}"`
}

function stringifySingleSatoriElement(node: SatoriElement): string {
  if (node.type === ElementType.TEXT) {
    const content = typeof node.attrs.content === 'string' ? node.attrs.content : ''
    return h.escape(content, false)
  }
  const attrParts: string[] = []
  for (const [key, value] of Object.entries(node.attrs)) {
    const encoded = serializeSatoriAttr(key, value)
    if (encoded !== null) attrParts.push(encoded)
  }
  const attrSuffix = attrParts.length > 0 ? ` ${attrParts.join(' ')}` : ''
  if (node.children.length === 0) {
    return `<${node.type}${attrSuffix}/>`
  }
  const inner = node.children.map(stringifySingleSatoriElement).join('')
  return `<${node.type}${attrSuffix}>${inner}</${node.type}>`
}

/**
 * Serialize {@link SatoriElement} AST nodes into canonical escaped Satori v1 XML.
 *
 * @param elements - Satori element nodes to serialize.
 * @returns Safe Satori v1 XML string.
 */
export function stringifySatoriElements(elements: readonly SatoriElement[]): string {
  return elements.map(stringifySingleSatoriElement).join('')
}

function pickDefinedAttrs(
  source: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  const result: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(source)) {
    if (value !== undefined) result[key] = value
  }
  return Object.freeze(result)
}

function createSatoriNode(
  type: string,
  attrs: Readonly<Record<string, unknown>>,
  children: readonly SatoriElement[] = [],
): SatoriElement {
  return Object.freeze({ type, attrs: pickDefinedAttrs(attrs), children: Object.freeze(children) })
}

function convertMediaElysiaToSatori(element: Element): SatoriElement {
  switch (element.type) {
    case ElementType.IMAGE: {
      const attrs = (element as Element<'image'>).attrs
      return createSatoriNode('img', {
        src: attrs.src,
        alt: attrs.alt,
        width: attrs.width,
        height: attrs.height,
        mime: attrs.mime,
        cache: attrs.cache,
        timeout: attrs.timeoutMs,
      })
    }
    case ElementType.AUDIO: {
      const attrs = (element as Element<'audio'>).attrs
      return createSatoriNode('audio', {
        src: attrs.src,
        duration: attrs.durationMs,
        title: attrs.title,
        mime: attrs.mime,
      })
    }
    case ElementType.VIDEO: {
      const attrs = (element as Element<'video'>).attrs
      return createSatoriNode('video', {
        src: attrs.src,
        poster: attrs.poster,
        duration: attrs.durationMs,
        width: attrs.width,
        height: attrs.height,
        mime: attrs.mime,
      })
    }
    default: {
      const attrs = (element as Element<'file'>).attrs
      return createSatoriNode('file', {
        src: attrs.src,
        title: attrs.filename,
        size: attrs.size,
        mime: attrs.mime,
      })
    }
  }
}

function convertSingleElysiaToSatori(element: Element): SatoriElement {
  switch (element.type) {
    case ElementType.TEXT:
    case ElementType.AT:
    case ElementType.SHARP:
      return createSatoriNode(element.type, element.attrs)
    case ElementType.QUOTE: {
      const attrs = (element as Element<'quote'>).attrs
      return createSatoriNode(
        'quote',
        { id: attrs.id, 'author-id': attrs.authorId, 'channel-id': attrs.channelId },
        elysiaElementsToSatori(element.children),
      )
    }
    case ElementType.IMAGE:
    case ElementType.AUDIO:
    case ElementType.VIDEO:
    case ElementType.FILE:
      return convertMediaElysiaToSatori(element)
    case ElementType.BUTTON:
    case ElementType.CARD:
      return createSatoriNode(element.type, element.attrs, elysiaElementsToSatori(element.children))
    case ElementType.MARKDOWN: {
      const attrs = (element as Element<'markdown'>).attrs
      return createSatoriNode('markdown', { flavor: attrs.flavor }, [
        createSatoriNode(ElementType.TEXT, { content: attrs.content }),
      ])
    }
    case ElementType.RAW: {
      const attrs = (element as Element<'raw'>).attrs
      return createSatoriNode('raw', {
        platform: attrs.platform,
        payload: JSON.stringify(attrs.payload),
        'fallback-text': attrs.fallbackText,
      })
    }
  }
}

/**
 * Convert normalized Elysia {@link Element} AST nodes into Satori v1 {@link SatoriElement} nodes
 * (mapping `image` to `<img>`, `file.filename` to `title`, and preserving all attributes losslessly).
 *
 * @param elements - Elysia rich-message elements.
 * @returns Frozen array of Satori v1 AST nodes.
 */
export function elysiaElementsToSatori(elements: readonly Element[]): readonly SatoriElement[] {
  return Object.freeze(elements.map(convertSingleElysiaToSatori))
}

function readOptionalString(
  attrs: Readonly<Record<string, unknown>>,
  key: string,
): string | undefined {
  const value = attrs[key]
  return typeof value === 'string' && value.length > 0 ? value : undefined
}

function readOptionalNumber(
  attrs: Readonly<Record<string, unknown>>,
  key: string,
): number | undefined {
  const raw = attrs[key]
  if (typeof raw === 'number' && Number.isFinite(raw)) return raw
  if (typeof raw !== 'string' || raw.trim().length === 0) return undefined
  const parsed = Number(raw.trim())
  return Number.isFinite(parsed) ? parsed : undefined
}

function readOptionalBoolean(
  attrs: Readonly<Record<string, unknown>>,
  key: string,
): boolean | undefined {
  const raw = attrs[key]
  if (typeof raw === 'boolean') return raw
  if (raw === 'true') return true
  if (raw === 'false') return false
  return undefined
}

function extractRawChildText(children: readonly SatoriElement[]): string {
  const parts: string[] = []
  for (const child of children) {
    if (child.type === ElementType.TEXT && typeof child.attrs.content === 'string') {
      parts.push(child.attrs.content)
      continue
    }
    parts.push(extractRawChildText(child.children))
  }
  return parts.join('')
}

function convertSatoriMediaToElysia(node: SatoriElement): Element | null {
  const src = readOptionalString(node.attrs, 'src')
  if (src === undefined) return null
  if (node.type === 'img' || node.type === ElementType.IMAGE) {
    return h.image(src, {
      alt: readOptionalString(node.attrs, 'alt'),
      width: readOptionalNumber(node.attrs, 'width'),
      height: readOptionalNumber(node.attrs, 'height'),
      mime: readOptionalString(node.attrs, 'mime'),
      cache: readOptionalBoolean(node.attrs, 'cache'),
      timeoutMs:
        readOptionalNumber(node.attrs, 'timeout') ?? readOptionalNumber(node.attrs, 'timeoutMs'),
    })
  }
  if (node.type === ElementType.AUDIO) {
    return h.audio(src, {
      durationMs:
        readOptionalNumber(node.attrs, 'duration') ?? readOptionalNumber(node.attrs, 'durationMs'),
      title: readOptionalString(node.attrs, 'title'),
      mime: readOptionalString(node.attrs, 'mime'),
    })
  }
  if (node.type === ElementType.VIDEO) {
    return h.video(src, {
      poster: readOptionalString(node.attrs, 'poster'),
      durationMs:
        readOptionalNumber(node.attrs, 'duration') ?? readOptionalNumber(node.attrs, 'durationMs'),
      width: readOptionalNumber(node.attrs, 'width'),
      height: readOptionalNumber(node.attrs, 'height'),
      mime: readOptionalString(node.attrs, 'mime'),
    })
  }
  const filename =
    readOptionalString(node.attrs, 'filename') ??
    readOptionalString(node.attrs, 'title') ??
    DEFAULT_FILE_NAME
  return h.file(src, filename, {
    size: readOptionalNumber(node.attrs, 'size'),
    mime: readOptionalString(node.attrs, 'mime') ?? readOptionalString(node.attrs, 'type'),
  })
}

function convertSatoriButtonToElysia(node: SatoriElement): Element {
  const rawType = readOptionalString(node.attrs, 'type')
  const buttonType = (
    rawType !== undefined && VALID_BUTTON_TYPES.has(rawType) ? rawType : 'action'
  ) as ElementAttrsMap['button']['type']
  const rawStyle = readOptionalString(node.attrs, 'style')
  const style = (
    rawStyle !== undefined && VALID_BUTTON_STYLES.has(rawStyle) ? rawStyle : undefined
  ) as ElementAttrsMap['button']['style']
  const href = readOptionalString(node.attrs, 'href')
  const id = readOptionalString(node.attrs, 'id') ?? href ?? ElementType.BUTTON
  return h.button(
    {
      id,
      type: buttonType,
      label: readOptionalString(node.attrs, 'label'),
      text: readOptionalString(node.attrs, 'text'),
      href,
      style,
      disabled: readOptionalBoolean(node.attrs, 'disabled'),
    },
    ...satoriElementsToElysia(node.children),
  )
}

function convertSatoriRawToElysia(node: SatoriElement): Element | null {
  const platform = readOptionalString(node.attrs, 'platform')
  if (platform === undefined) return null
  const rawPayload = node.attrs.payload
  let payload: unknown = rawPayload
  if (typeof rawPayload === 'string') {
    try {
      payload = JSON.parse(rawPayload) as unknown
    } catch {
      payload = rawPayload
    }
  }
  return h.raw(
    platform,
    payload,
    readOptionalString(node.attrs, 'fallback-text') ??
      readOptionalString(node.attrs, 'fallbackText'),
  )
}

function convertSatoriInteractiveToElysia(node: SatoriElement): Element | null {
  if (node.type === ElementType.BUTTON) return convertSatoriButtonToElysia(node)
  if (node.type === ElementType.CARD) {
    return h.card(
      {
        title: readOptionalString(node.attrs, 'title'),
        subtitle: readOptionalString(node.attrs, 'subtitle'),
        footer: readOptionalString(node.attrs, 'footer'),
        color: readOptionalString(node.attrs, 'color'),
        collapsible: readOptionalBoolean(node.attrs, 'collapsible'),
      },
      ...satoriElementsToElysia(node.children),
    )
  }
  if (node.type === ElementType.MARKDOWN) {
    const content = readOptionalString(node.attrs, 'content') ?? extractRawChildText(node.children)
    const rawFlavor = readOptionalString(node.attrs, 'flavor')
    const flavor = (
      rawFlavor !== undefined && VALID_MARKDOWN_FLAVORS.has(rawFlavor) ? rawFlavor : undefined
    ) as ElementAttrsMap['markdown']['flavor']
    return h.markdown(content, flavor)
  }
  return convertSatoriRawToElysia(node)
}

function convertSatoriReferenceNode(node: SatoriElement): Element | null {
  if (node.type === ElementType.AT) {
    const rawType = readOptionalString(node.attrs, 'type')
    const atType = (
      rawType !== undefined && VALID_AT_TYPES.has(rawType) ? rawType : undefined
    ) as ElementAttrsMap['at']['type']
    return h(ElementType.AT, {
      id: readOptionalString(node.attrs, 'id'),
      name: readOptionalString(node.attrs, 'name'),
      role: readOptionalString(node.attrs, 'role'),
      type: atType,
    })
  }
  if (node.type === ElementType.SHARP) {
    const id = readOptionalString(node.attrs, 'id')
    return id !== undefined ? h.sharp(id, readOptionalString(node.attrs, 'name')) : null
  }
  const id = readOptionalString(node.attrs, 'id')
  if (id === undefined) return null
  return h(
    ElementType.QUOTE,
    {
      id,
      authorId:
        readOptionalString(node.attrs, 'author-id') ?? readOptionalString(node.attrs, 'authorId'),
      channelId:
        readOptionalString(node.attrs, 'channel-id') ?? readOptionalString(node.attrs, 'channelId'),
    },
    ...satoriElementsToElysia(node.children),
  )
}

function convertSatoriFormattingNode(node: SatoriElement): readonly Element[] | null {
  if (node.type === ElementType.TEXT) {
    const content = typeof node.attrs.content === 'string' ? node.attrs.content : ''
    return content.length > 0 ? [h.text(content)] : []
  }
  if (node.type === 'br') return [h.text('\n')]
  if (node.type === 'p') return [...satoriElementsToElysia(node.children), h.text('\n')]
  if (node.type === 'a') {
    const href = readOptionalString(node.attrs, 'href')
    const label = extractRawChildText(node.children).trim()
    if (href === undefined) return satoriElementsToElysia(node.children)
    return [h.text(label.length > 0 && label !== href ? `${label} (${href})` : href)]
  }
  if (UNWRAP_PASSTHROUGH_TAGS.has(node.type)) return satoriElementsToElysia(node.children)
  return null
}

function convertSingleSatoriNode(node: SatoriElement): readonly Element[] {
  const formatted = convertSatoriFormattingNode(node)
  if (formatted !== null) return formatted
  let converted: Element | null = null
  if (SATORI_REFERENCE_TAGS.has(node.type)) converted = convertSatoriReferenceNode(node)
  else if (SATORI_MEDIA_TAGS.has(node.type)) converted = convertSatoriMediaToElysia(node)
  else if (SATORI_INTERACTIVE_TAGS.has(node.type)) {
    converted = convertSatoriInteractiveToElysia(node)
  }
  // Safe whitelist: unknown or incomplete XML tags degrade to literal escaped text.
  return [converted ?? h.text(stringifySingleSatoriElement(node))]
}

/**
 * Convert Satori v1 {@link SatoriElement} AST nodes into normalized immutable Elysia {@link Element} nodes.
 *
 * @param nodes - Satori AST nodes parsed from XML.
 * @returns Frozen normalized Elysia {@link Element} array.
 */
export function satoriElementsToElysia(nodes: readonly SatoriElement[]): readonly Element[] {
  const converted: Element[] = []
  for (const node of nodes) {
    converted.push(...convertSingleSatoriNode(node))
  }
  return h.normalize(converted)
}

/**
 * Serialize an Elysia {@link Fragment} into Satori v1 XML markup losslessly.
 *
 * @param fragment - Elysia rich-message fragment.
 * @returns Canonical Satori v1 XML string.
 */
export function serializeElementsToSatoriXml(fragment: Fragment): string {
  return stringifySatoriElements(elysiaElementsToSatori(h.normalize(fragment)))
}

/**
 * Parse Satori v1 XML markup into normalized immutable Elysia {@link Element} nodes.
 *
 * @param xml - Raw Satori v1 XML markup.
 * @param options - Optional safety limit overrides.
 * @returns Frozen normalized Elysia {@link Element} array.
 */
export function parseSatoriXmlToElements(
  xml: string,
  options?: ParseElementOptions,
): readonly Element[] {
  return satoriElementsToElysia(parseSatoriElements(xml, options))
}

/**
 * Convert an Elysia {@link LoginStatus} string literal into Satori v1 numeric status (`0..4`).
 *
 * @param status - Elysia login lifecycle status.
 * @returns Corresponding {@link SatoriLoginStatus} numeric value.
 */
export function loginStatusToSatori(status: LoginStatus): SatoriLoginStatus {
  switch (status) {
    case LoginStatus.ONLINE:
      return SatoriLoginStatus.ONLINE
    case LoginStatus.CONNECTING:
      return SatoriLoginStatus.CONNECT
    case LoginStatus.DISCONNECTING:
      return SatoriLoginStatus.DISCONNECT
    case LoginStatus.RECONNECTING:
      return SatoriLoginStatus.RECONNECT
    default:
      return SatoriLoginStatus.OFFLINE
  }
}

/**
 * Convert a Satori v1 numeric status (`0..4`) or Elysia status string to {@link LoginStatus}.
 *
 * @param status - Wire status code or string literal.
 * @returns Normalized Elysia {@link LoginStatus}.
 */
export function satoriStatusToLoginStatus(
  status: SatoriLoginStatus | LoginStatus | number | string | undefined,
): LoginStatus {
  switch (status) {
    case SatoriLoginStatus.ONLINE:
    case LoginStatus.ONLINE:
      return LoginStatus.ONLINE
    case SatoriLoginStatus.CONNECT:
    case LoginStatus.CONNECTING:
      return LoginStatus.CONNECTING
    case SatoriLoginStatus.DISCONNECT:
    case LoginStatus.DISCONNECTING:
      return LoginStatus.DISCONNECTING
    case SatoriLoginStatus.RECONNECT:
    case LoginStatus.RECONNECTING:
      return LoginStatus.RECONNECTING
    default:
      return LoginStatus.OFFLINE
  }
}

/**
 * Convert an Elysia {@link ChannelType} into Satori v1 numeric channel type (`0..3`).
 *
 * @param type - Elysia channel classification.
 * @returns Corresponding {@link SatoriChannelType} code.
 */
export function channelTypeToSatori(type: ChannelType): SatoriChannelType {
  switch (type) {
    case ChannelType.DIRECT:
      return SatoriChannelType.DIRECT
    case ChannelType.CATEGORY:
      return SatoriChannelType.CATEGORY
    case ChannelType.VOICE:
      return SatoriChannelType.VOICE
    default:
      return SatoriChannelType.TEXT
  }
}

/**
 * Convert a Satori v1 numeric channel type (`0..3`) or string to Elysia {@link ChannelType}.
 *
 * @param type - Wire channel type value.
 * @returns Normalized Elysia {@link ChannelType}.
 */
export function satoriChannelTypeToElysia(
  type: SatoriChannelType | ChannelType | number | string | undefined,
): ChannelType {
  switch (type) {
    case SatoriChannelType.DIRECT:
    case ChannelType.DIRECT:
      return ChannelType.DIRECT
    case SatoriChannelType.CATEGORY:
    case ChannelType.CATEGORY:
      return ChannelType.CATEGORY
    case SatoriChannelType.VOICE:
    case ChannelType.VOICE:
      return ChannelType.VOICE
    default:
      return ChannelType.TEXT
  }
}

/**
 * Normalize an inbound Satori wire timestamp into UTC epoch milliseconds.
 *
 * Accepts canonical Unix millisecond numbers as well as non-standard numeric strings,
 * ISO-8601 date strings (e.g. `'2026-12-09T20:27:05.123Z'`), and `Date` instances,
 * returning `fallback` for missing or unparseable values.
 *
 * @param raw - Raw inbound wire timestamp value.
 * @param fallback - Fallback UTC epoch millisecond value when `raw` is invalid or absent.
 * @returns Normalized finite UTC epoch milliseconds.
 */
export function normalizeSatoriTimestamp(raw: unknown, fallback: number): number {
  if (typeof raw === 'number') {
    return Number.isFinite(raw) ? raw : fallback
  }
  if (raw instanceof Date) {
    const epochMs = raw.getTime()
    return Number.isFinite(epochMs) ? epochMs : fallback
  }
  if (typeof raw !== 'string') return fallback
  const trimmed = raw.trim()
  if (trimmed.length === 0) return fallback
  if (NUMERIC_TIMESTAMP_PATTERN.test(trimmed)) {
    const parsedNum = Number(trimmed)
    return Number.isFinite(parsedNum) ? parsedNum : fallback
  }
  const parsedIso = Date.parse(trimmed)
  return Number.isFinite(parsedIso) ? parsedIso : fallback
}

function normalizeOptionalSatoriTimestamp(raw: unknown): number | undefined {
  if (raw === undefined || raw === null) return undefined
  const normalized = normalizeSatoriTimestamp(raw, Number.NaN)
  return Number.isFinite(normalized) ? normalized : undefined
}

/**
 * Convert an Elysia {@link Channel} entity into a Satori v1 wire {@link SatoriChannel}.
 *
 * @param channel - Elysia channel entity.
 * @returns Satori v1 wire channel object.
 */
export function elysiaChannelToSatoriChannel(channel: Channel): SatoriChannel {
  return {
    id: channel.id,
    type: channelTypeToSatori(channel.type),
    ...(channel.name !== undefined ? { name: channel.name } : {}),
    ...(channel.parentId !== undefined ? { parent_id: channel.parentId } : {}),
  }
}

/**
 * Convert an Elysia {@link Guild} entity into a Satori v1 wire {@link SatoriGuild}.
 *
 * @param guild - Elysia guild entity.
 * @returns Satori v1 wire guild object.
 */
export function elysiaGuildToSatoriGuild(guild: Guild): SatoriGuild {
  return {
    id: guild.id,
    ...(guild.name !== undefined ? { name: guild.name } : {}),
    ...(guild.avatar !== undefined ? { avatar: guild.avatar } : {}),
  }
}

/**
 * Convert an Elysia {@link User} entity into a Satori v1 wire {@link SatoriUser}.
 *
 * @param user - Elysia user entity.
 * @returns Satori v1 wire user object.
 */
export function elysiaUserToSatoriUser(user: User): SatoriUser {
  return {
    id: user.id,
    ...(user.name !== undefined ? { name: user.name } : {}),
    ...(user.nick !== undefined ? { nick: user.nick } : {}),
    ...(user.avatar !== undefined ? { avatar: user.avatar } : {}),
    is_bot: user.isBot,
  }
}

function userToSatoriUser(user: User): SatoriUser {
  return elysiaUserToSatoriUser(user)
}

function satoriUserToElysiaUser(user: SatoriUser | undefined, fallbackId: string): User {
  return {
    id: user?.id ?? fallbackId,
    ...(user?.name !== undefined ? { name: user.name } : {}),
    ...(user?.nick !== undefined ? { nick: user.nick } : {}),
    ...(user?.avatar !== undefined ? { avatar: user.avatar } : {}),
    isBot: Boolean(user?.is_bot),
  }
}

/**
 * Convert an Elysia {@link GuildMember} entity into a Satori v1 wire {@link SatoriGuildMember}.
 *
 * @param member - Elysia guild member entity.
 * @returns Satori v1 wire guild member object.
 */
export function elysiaMemberToSatoriMember(member: GuildMember): SatoriGuildMember {
  return {
    ...(member.user !== undefined ? { user: userToSatoriUser(member.user) } : {}),
    ...(member.nick !== undefined ? { nick: member.nick } : {}),
    ...(member.avatar !== undefined ? { avatar: member.avatar } : {}),
    ...(member.joinedAt !== undefined ? { joined_at: member.joinedAt } : {}),
    ...(member.roles !== undefined ? { roles: [...member.roles] } : {}),
  }
}

function memberToSatoriMember(member: GuildMember): SatoriGuildMember {
  return elysiaMemberToSatoriMember(member)
}

function satoriMemberToElysiaMember(
  member: SatoriGuildMember | undefined,
): GuildMember | undefined {
  if (member === undefined) return undefined
  const joinedAt = normalizeOptionalSatoriTimestamp(member.joined_at)
  return {
    ...(member.user !== undefined
      ? { user: satoriUserToElysiaUser(member.user, member.user.id) }
      : {}),
    ...(member.nick !== undefined ? { nick: member.nick } : {}),
    ...(member.avatar !== undefined ? { avatar: member.avatar } : {}),
    ...(joinedAt !== undefined ? { joinedAt } : {}),
    ...(member.roles !== undefined ? { roles: [...member.roles] } : {}),
  }
}

/**
 * Convert an Elysia {@link Login} snapshot into a Satori v1 wire {@link SatoriLogin}.
 *
 * @param login - Local Elysia bot login snapshot.
 * @param safeProxyUrls - Optional pre-validated SSRF-safe proxy URL prefixes.
 * @returns Wire {@link SatoriLogin} object.
 */
export function loginToSatoriLogin(login: Login, safeProxyUrls?: readonly string[]): SatoriLogin {
  const mergedProxyUrls = filterSafeSatoriProxyUrls([
    ...(login.proxyUrls ?? []),
    ...(safeProxyUrls ?? []),
  ])
  return {
    platform: login.platform,
    self_id: login.selfId,
    status: loginStatusToSatori(login.status),
    ...(login.user !== undefined ? { user: userToSatoriUser(login.user) } : {}),
    features: [...login.features],
    ...(mergedProxyUrls.length > 0 ? { proxy_urls: [...mergedProxyUrls] } : {}),
  }
}

/**
 * Convert a Satori v1 wire {@link SatoriLogin} into an Elysia {@link Login} snapshot,
 * filtering out unknown protocol methods and SSRF-unsafe `proxy_urls`.
 *
 * @param satoriLogin - Remote wire login object.
 * @param fallbackProxyUrls - Optional server-level `READY.proxy_urls` fallback list.
 * @param platformPrefix - Optional client isolation prefix.
 * @returns Normalized immutable Elysia {@link Login}.
 */
export function satoriLoginToElysiaLogin(
  satoriLogin: SatoriLogin,
  fallbackProxyUrls: readonly string[] = [],
  platformPrefix?: string,
): Login {
  const selfId = satoriLogin.self_id
  const features: ProtocolMethodName[] = []
  for (const methodName of satoriLogin.features ?? []) {
    if (isProtocolMethodName(methodName) && !features.includes(methodName)) {
      features.push(methodName)
    }
  }
  const safeProxyUrls = filterSafeSatoriProxyUrls([
    ...(satoriLogin.proxy_urls ?? []),
    ...fallbackProxyUrls,
  ])
  return Object.freeze({
    platform: formatFederatedPlatform(satoriLogin.platform, platformPrefix),
    botId: selfId,
    selfId,
    status: satoriStatusToLoginStatus(satoriLogin.status),
    ...(satoriLogin.user !== undefined
      ? { user: satoriUserToElysiaUser(satoriLogin.user, selfId) }
      : {}),
    features: Object.freeze(features),
    ...(safeProxyUrls.length > 0 ? { proxyUrls: safeProxyUrls } : {}),
    updatedAt: Date.now(),
  })
}

/**
 * Convert an Elysia {@link Message} entity into a Satori v1 wire {@link SatoriMessage}.
 *
 * @param message - Elysia message entity.
 * @returns Wire {@link SatoriMessage} carrying Satori XML `content`.
 */
export function elysiaMessageToSatoriMessage(message: Message): SatoriMessage {
  const quote: SatoriMessage | undefined =
    message.quote !== undefined
      ? {
          id: message.quote.id,
          content:
            message.quote.elements !== undefined
              ? serializeElementsToSatoriXml(message.quote.elements)
              : h.escape(message.quote.text ?? '', false),
          ...(message.quote.authorId !== undefined ? { user: { id: message.quote.authorId } } : {}),
        }
      : undefined
  return {
    id: message.id,
    content: serializeElementsToSatoriXml(message.elements),
    channel: {
      id: message.channel.id,
      type: channelTypeToSatori(message.channel.type),
      ...(message.channel.name !== undefined ? { name: message.channel.name } : {}),
      ...(message.channel.parentId !== undefined ? { parent_id: message.channel.parentId } : {}),
    },
    ...(message.guild !== undefined ? { guild: { ...message.guild } } : {}),
    user: userToSatoriUser(message.author.user),
    ...(message.author.member !== undefined
      ? { member: memberToSatoriMember(message.author.member) }
      : {}),
    created_at: message.createdAt,
    ...(message.updatedAt !== undefined ? { updated_at: message.updatedAt } : {}),
    ...(quote !== undefined ? { quote } : {}),
  }
}

/**
 * Convert a Satori v1 wire {@link SatoriMessage} into an Elysia {@link Message} entity,
 * computing `author.isSelf` strictly by `String(senderId) === String(selfId)`.
 *
 * @param satoriMessage - Wire Satori message payload.
 * @param target - Resolved Elysia {@link ChannelTarget}.
 * @param selfId - Receiving bot's own account ID.
 * @param metadata - Optional preserved message metadata bag.
 * @returns Immutable Elysia {@link Message}.
 */
export function satoriMessageToElysiaMessage(
  satoriMessage: SatoriMessage,
  target: ChannelTarget,
  selfId: string,
  metadata?: Readonly<Record<string, unknown>>,
): Message {
  const elements = parseSatoriXmlToElements(satoriMessage.content)
  const senderId = String(satoriMessage.user?.id ?? satoriMessage.member?.user?.id ?? '')
  const user = satoriUserToElysiaUser(satoriMessage.user ?? satoriMessage.member?.user, senderId)
  const author: MessageAuthor = {
    user,
    ...(satoriMessage.member !== undefined
      ? { member: satoriMemberToElysiaMember(satoriMessage.member) }
      : {}),
    isSelf: senderId.length > 0 && senderId === String(selfId),
  }
  const quote: MessageQuoteRef | undefined =
    satoriMessage.quote !== undefined ? buildQuoteRefFromSatori(satoriMessage.quote) : undefined

  const updatedAt = normalizeOptionalSatoriTimestamp(satoriMessage.updated_at)

  return {
    id: satoriMessage.id,
    elements,
    text: h.toPlainText(elements),
    channel: {
      id: satoriMessage.channel?.id ?? target.channelId,
      type: satoriChannelTypeToElysia(
        satoriMessage.channel?.type ??
          (target.isDirect ? SatoriChannelType.DIRECT : SatoriChannelType.TEXT),
      ),
      ...(satoriMessage.channel?.name !== undefined ? { name: satoriMessage.channel.name } : {}),
      ...(satoriMessage.channel?.parent_id !== undefined
        ? { parentId: satoriMessage.channel.parent_id }
        : {}),
      ...(target.guildId !== undefined ? { guildId: target.guildId } : {}),
    },
    ...(satoriMessage.guild !== undefined
      ? { guild: { ...satoriMessage.guild } }
      : target.guildId !== undefined
        ? { guild: { id: target.guildId } }
        : {}),
    author,
    ...(quote !== undefined ? { quote } : {}),
    createdAt: normalizeSatoriTimestamp(satoriMessage.created_at, Date.now()),
    ...(updatedAt !== undefined ? { updatedAt } : {}),
    ...(metadata !== undefined ? { metadata } : {}),
  }
}

function buildQuoteRefFromSatori(quote: SatoriMessage): MessageQuoteRef {
  const quoteElements = quote.content.length > 0 ? parseSatoriXmlToElements(quote.content) : []
  return {
    id: quote.id,
    ...(quote.user?.id !== undefined ? { authorId: quote.user.id } : {}),
    ...(quoteElements.length > 0
      ? { elements: quoteElements, text: h.toPlainText(quoteElements) }
      : {}),
  }
}

function encodeMessageProtocolEvent(
  sn: number,
  eventType: typeof SatoriEventType.MESSAGE_CREATED | typeof SatoriEventType.MESSAGE_UPDATED,
  payload: InboundMessageEvent | MessageUpdatedEvent,
  login: SatoriLogin,
): SatoriEvent {
  const satoriMsg = elysiaMessageToSatoriMessage(payload.message)
  const isAnonymous = payload.type === 'message' && payload.isAnonymous === true
  return {
    sn,
    type: eventType,
    timestamp: payload.timestamp,
    login,
    channel: satoriMsg.channel,
    ...(satoriMsg.guild !== undefined ? { guild: satoriMsg.guild } : {}),
    user: satoriMsg.user,
    ...(satoriMsg.member !== undefined ? { member: satoriMsg.member } : {}),
    message: satoriMsg,
    elysia: {
      eventId: payload.eventId,
      ...(payload.target.threadId !== undefined ? { threadId: payload.target.threadId } : {}),
      ...(isAnonymous ? { isAnonymous: true } : {}),
      ...(payload.message.metadata !== undefined ? { metadata: payload.message.metadata } : {}),
    },
  }
}

function encodeInteractionProtocolEvent(
  sn: number,
  payload: InteractionEvent,
  login: SatoriLogin,
): SatoriEvent {
  const isCommand = payload.kind === InteractionKind.COMMAND
  return {
    sn,
    type: isCommand ? SatoriEventType.INTERACTION_COMMAND : SatoriEventType.INTERACTION_BUTTON,
    timestamp: payload.timestamp,
    login,
    channel: {
      id: payload.target.channelId,
      type: payload.target.isDirect ? SatoriChannelType.DIRECT : SatoriChannelType.TEXT,
      ...(payload.target.threadId !== undefined ? { parent_id: payload.target.threadId } : {}),
    },
    ...(payload.target.guildId !== undefined ? { guild: { id: payload.target.guildId } } : {}),
    user: userToSatoriUser(payload.author.user),
    ...(payload.author.member !== undefined
      ? { member: memberToSatoriMember(payload.author.member) }
      : {}),
    ...(payload.messageId !== undefined ? { message: { id: payload.messageId, content: '' } } : {}),
    ...(isCommand
      ? { argv: { name: payload.actionId, options: payload.values } }
      : { button: { id: payload.actionId } }),
    elysia: {
      eventId: payload.eventId,
      ...(payload.target.threadId !== undefined ? { threadId: payload.target.threadId } : {}),
      interactionId: payload.interactionId,
      ...(payload.interactionToken !== undefined
        ? { interactionToken: payload.interactionToken }
        : {}),
      interactionKind: payload.kind,
      ...(payload.values !== undefined ? { interactionValues: payload.values } : {}),
    },
  }
}

function encodeMemberOrRequestEvent(
  sn: number,
  payload: GuildMemberChangedEvent | RequestEvent,
  login: SatoriLogin,
): SatoriEvent {
  if (payload.type === 'guild-member-changed') {
    const typeMap: Readonly<Record<GuildMemberChangeAction, string>> = {
      [GuildMemberChangeAction.ADDED]: SatoriEventType.GUILD_MEMBER_ADDED,
      [GuildMemberChangeAction.REMOVED]: SatoriEventType.GUILD_MEMBER_REMOVED,
      [GuildMemberChangeAction.UPDATED]: SatoriEventType.GUILD_MEMBER_UPDATED,
    }
    return {
      sn,
      type: typeMap[payload.action],
      timestamp: payload.timestamp,
      login,
      guild: { ...payload.guild },
      member: memberToSatoriMember(payload.member),
      user: userToSatoriUser(payload.user),
      ...(payload.operatorId !== undefined ? { operator: { id: payload.operatorId } } : {}),
      elysia: {
        eventId: payload.eventId,
        ...(payload.reason !== undefined ? { reason: payload.reason } : {}),
      },
    }
  }
  const requestTypeMap: Readonly<Record<ProtocolRequestKind, string>> = {
    [ProtocolRequestKind.FRIEND]: SatoriEventType.FRIEND_REQUEST,
    [ProtocolRequestKind.GUILD_INVITE]: SatoriEventType.GUILD_REQUEST,
    [ProtocolRequestKind.GUILD_MEMBER_JOIN]: SatoriEventType.GUILD_MEMBER_REQUEST,
  }
  return {
    sn,
    type: requestTypeMap[payload.kind],
    timestamp: payload.timestamp,
    login,
    user: userToSatoriUser(payload.user),
    ...(payload.guild !== undefined ? { guild: { ...payload.guild } } : {}),
    message: { id: payload.requestId, content: payload.comment ?? '' },
    elysia: { eventId: payload.eventId },
  }
}

function encodeDeletedMessageEvent(
  sn: number,
  deleted: MessageDeletedEvent,
  login: SatoriLogin,
): SatoriEvent {
  return {
    sn,
    type: SatoriEventType.MESSAGE_DELETED,
    timestamp: deleted.timestamp,
    login,
    channel: {
      id: deleted.target.channelId,
      type: deleted.target.isDirect ? SatoriChannelType.DIRECT : SatoriChannelType.TEXT,
      ...(deleted.target.threadId !== undefined ? { parent_id: deleted.target.threadId } : {}),
    },
    ...(deleted.target.guildId !== undefined ? { guild: { id: deleted.target.guildId } } : {}),
    message: { id: deleted.messageId, content: '' },
    ...(deleted.operatorId !== undefined ? { operator: { id: deleted.operatorId } } : {}),
    elysia: {
      eventId: deleted.eventId,
      ...(deleted.target.threadId !== undefined ? { threadId: deleted.target.threadId } : {}),
    },
  }
}

/**
 * Encode one of Elysia's 7 authoritative protocol events into a Satori v1 {@link SatoriEvent} frame.
 *
 * @param input - Monotonic `sn`, protocol event name/payload, and bot login snapshot.
 * @returns Wire {@link SatoriEvent}.
 */
export function protocolEventToSatoriEvent(input: ProtocolEventToSatoriInput): SatoriEvent {
  const { sn, payload, login } = input
  switch (input.eventName) {
    case 'protocol/message':
      return encodeMessageProtocolEvent(
        sn,
        SatoriEventType.MESSAGE_CREATED,
        payload as InboundMessageEvent,
        login,
      )
    case 'protocol/message-updated':
      return encodeMessageProtocolEvent(
        sn,
        SatoriEventType.MESSAGE_UPDATED,
        payload as MessageUpdatedEvent,
        login,
      )
    case 'protocol/message-deleted':
      return encodeDeletedMessageEvent(sn, payload as MessageDeletedEvent, login)
    case 'protocol/interaction':
      return encodeInteractionProtocolEvent(sn, payload as InteractionEvent, login)
    case 'protocol/bot-status': {
      const statusEvent = payload as BotStatusEvent
      return {
        sn,
        type: input.loginEventType ?? SatoriEventType.LOGIN_UPDATED,
        timestamp: statusEvent.timestamp,
        login,
        elysia: {
          eventId: statusEvent.eventId,
          previousStatus: statusEvent.previousStatus,
          ...(statusEvent.reason !== undefined ? { reason: statusEvent.reason } : {}),
        },
      }
    }
    case 'protocol/guild-member-changed':
    case 'protocol/request':
      return encodeMemberOrRequestEvent(
        sn,
        payload as GuildMemberChangedEvent | RequestEvent,
        login,
      )
  }
}

function buildTargetFromSatoriEvent(
  event: SatoriEvent,
  platform: string,
  botId: string,
): ChannelTarget | null {
  const channel = event.channel ?? event.message?.channel
  const channelId = channel?.id
  if (channelId === undefined || channelId.length === 0) return null
  const isDirect = satoriChannelTypeToElysia(channel?.type) === ChannelType.DIRECT
  const guildId = isDirect ? undefined : (event.guild?.id ?? event.message?.guild?.id)
  // Only populate threadId from explicit thread metadata; channel.parent_id may denote a category folder.
  const threadId = event.elysia?.threadId
  return {
    platform,
    botId,
    channelId,
    ...(guildId !== undefined ? { guildId } : {}),
    ...(threadId !== undefined ? { threadId } : {}),
    isDirect,
  }
}

function decodeDeletedMessageDispatch(
  event: SatoriEvent,
  target: ChannelTarget,
  platform: string,
  botId: string,
  eventId: string,
): ProtocolEventDispatch {
  return {
    eventName: 'protocol/message-deleted',
    payload: {
      eventId,
      type: 'message-deleted',
      platform,
      botId,
      timestamp: normalizeSatoriTimestamp(event.timestamp, Date.now()),
      target,
      messageId: event.message?.id ?? '',
      ...(event.operator?.id !== undefined ? { operatorId: event.operator.id } : {}),
      raw: event,
    },
  }
}

function decodeSatoriMessageDispatch(
  event: SatoriEvent,
  platform: string,
  botId: string,
): ProtocolEventDispatch | null {
  const target = buildTargetFromSatoriEvent(event, platform, botId)
  if (target === null || event.message === undefined) return null
  const eventId = event.elysia?.eventId ?? randomUUID()
  if (event.type === SatoriEventType.MESSAGE_DELETED) {
    return decodeDeletedMessageDispatch(event, target, platform, botId, eventId)
  }

  const message = satoriMessageToElysiaMessage(
    {
      ...event.message,
      channel: event.message.channel ?? event.channel,
      guild: event.message.guild ?? event.guild,
      user: event.message.user ?? event.user,
      member: event.message.member ?? event.member,
    },
    target,
    botId,
    event.elysia?.metadata,
  )
  const common = {
    eventId,
    platform,
    botId,
    timestamp: normalizeSatoriTimestamp(event.timestamp, Date.now()),
    target,
    message,
    raw: event,
  }
  if (event.type === SatoriEventType.MESSAGE_UPDATED) {
    return {
      eventName: 'protocol/message-updated',
      payload: { ...common, type: 'message-updated' },
    }
  }
  return {
    eventName: 'protocol/message',
    payload: {
      ...common,
      type: 'message',
      author: message.author,
      ...(event.elysia?.isAnonymous ? { isAnonymous: true } : {}),
    },
  }
}

function decodeSatoriInteractionDispatch(
  event: SatoriEvent,
  platform: string,
  botId: string,
): ProtocolEventDispatch | null {
  const target = buildTargetFromSatoriEvent(event, platform, botId)
  if (target === null) return null
  const senderId = String(event.user?.id ?? event.member?.user?.id ?? '')
  const user = satoriUserToElysiaUser(event.user ?? event.member?.user, senderId)
  const isCommand = event.type === SatoriEventType.INTERACTION_COMMAND
  const kind: InteractionKind =
    event.elysia?.interactionKind ?? (isCommand ? InteractionKind.COMMAND : InteractionKind.BUTTON)
  const actionId = isCommand ? (event.argv?.name ?? '') : (event.button?.id ?? '')
  if (actionId.length === 0) return null

  return {
    eventName: 'protocol/interaction',
    payload: {
      eventId: event.elysia?.eventId ?? randomUUID(),
      type: 'interaction',
      platform,
      botId,
      timestamp: normalizeSatoriTimestamp(event.timestamp, Date.now()),
      kind,
      interactionId: event.elysia?.interactionId ?? `${event.sn}`,
      ...(event.elysia?.interactionToken !== undefined
        ? { interactionToken: event.elysia.interactionToken }
        : {}),
      target,
      author: {
        user,
        ...(event.member !== undefined ? { member: satoriMemberToElysiaMember(event.member) } : {}),
        isSelf: senderId.length > 0 && senderId === String(botId),
      },
      actionId,
      ...(event.message?.id !== undefined ? { messageId: event.message.id } : {}),
      ...(event.elysia?.interactionValues !== undefined
        ? { values: event.elysia.interactionValues }
        : event.argv?.options !== undefined
          ? { values: event.argv.options }
          : {}),
      raw: event,
    },
  }
}

function decodeSatoriGuildMemberDispatch(
  event: SatoriEvent,
  platform: string,
  botId: string,
  eventId: string,
): ProtocolEventDispatch | null {
  if (event.guild === undefined) return null
  const user = satoriUserToElysiaUser(event.user ?? event.member?.user, event.user?.id ?? '')
  const action =
    event.type === SatoriEventType.GUILD_MEMBER_ADDED
      ? GuildMemberChangeAction.ADDED
      : event.type === SatoriEventType.GUILD_MEMBER_REMOVED
        ? GuildMemberChangeAction.REMOVED
        : GuildMemberChangeAction.UPDATED
  return {
    eventName: 'protocol/guild-member-changed',
    payload: {
      eventId,
      type: 'guild-member-changed',
      platform,
      botId,
      timestamp: normalizeSatoriTimestamp(event.timestamp, Date.now()),
      action,
      guild: { ...event.guild },
      member: satoriMemberToElysiaMember(event.member) ?? { user },
      user,
      ...(event.operator?.id !== undefined ? { operatorId: event.operator.id } : {}),
      ...(event.elysia?.reason !== undefined ? { reason: event.elysia.reason } : {}),
      raw: event,
    },
  }
}

function decodeSatoriMemberOrRequestDispatch(
  event: SatoriEvent,
  platform: string,
  botId: string,
): ProtocolEventDispatch | null {
  const eventId = event.elysia?.eventId ?? randomUUID()
  if (
    event.type === SatoriEventType.GUILD_MEMBER_ADDED ||
    event.type === SatoriEventType.GUILD_MEMBER_REMOVED ||
    event.type === SatoriEventType.GUILD_MEMBER_UPDATED
  ) {
    return decodeSatoriGuildMemberDispatch(event, platform, botId, eventId)
  }
  const requestKindMap: Readonly<Record<string, ProtocolRequestKind>> = {
    [SatoriEventType.FRIEND_REQUEST]: ProtocolRequestKind.FRIEND,
    [SatoriEventType.GUILD_REQUEST]: ProtocolRequestKind.GUILD_INVITE,
    [SatoriEventType.GUILD_MEMBER_REQUEST]: ProtocolRequestKind.GUILD_MEMBER_JOIN,
  }
  const kind = requestKindMap[event.type]
  if (kind === undefined || event.user === undefined) return null
  return {
    eventName: 'protocol/request',
    payload: {
      eventId,
      type: 'request',
      platform,
      botId,
      timestamp: normalizeSatoriTimestamp(event.timestamp, Date.now()),
      kind,
      requestId: event.message?.id ?? `${event.sn}`,
      user: satoriUserToElysiaUser(event.user, event.user.id),
      ...(event.guild !== undefined ? { guild: { ...event.guild } } : {}),
      ...(event.message?.content ? { comment: event.message.content } : {}),
      raw: event,
    },
  }
}

/**
 * Translate a Satori v1 wire {@link SatoriEvent} into a typed Elysia protocol event
 * ready for `ctx.emit`, or `null` when the wire event type is unrecognized or incomplete.
 *
 * Login lifecycle events (`login-added`, `login-updated`, `login-removed`) are handled
 * directly by {@link SatoriClientAdapter} to drive remote bot registration and status transitions.
 *
 * @param event - Inbound wire Satori v1 event frame body.
 * @param options - Optional client platform prefix and fallback proxy URLs.
 * @returns Typed {@link ProtocolEventDispatch} or `null`.
 */
export function satoriEventToProtocolDispatch(
  event: SatoriEvent,
  options: SatoriEventToProtocolOptions = {},
): ProtocolEventDispatch | null {
  const platform = formatFederatedPlatform(event.login.platform, options.platformPrefix)
  const botId = event.login.self_id

  if (
    event.type === SatoriEventType.MESSAGE_CREATED ||
    event.type === SatoriEventType.MESSAGE_UPDATED ||
    event.type === SatoriEventType.MESSAGE_DELETED
  ) {
    return decodeSatoriMessageDispatch(event, platform, botId)
  }
  if (
    event.type === SatoriEventType.INTERACTION_BUTTON ||
    event.type === SatoriEventType.INTERACTION_COMMAND
  ) {
    return decodeSatoriInteractionDispatch(event, platform, botId)
  }
  if (
    event.type === SatoriEventType.LOGIN_ADDED ||
    event.type === SatoriEventType.LOGIN_UPDATED ||
    event.type === SatoriEventType.LOGIN_REMOVED
  ) {
    const login = satoriLoginToElysiaLogin(
      event.login,
      options.fallbackProxyUrls,
      options.platformPrefix,
    )
    return {
      eventName: 'protocol/bot-status',
      payload: {
        eventId: event.elysia?.eventId ?? randomUUID(),
        type: 'bot-status',
        platform,
        botId,
        timestamp: normalizeSatoriTimestamp(event.timestamp, Date.now()),
        previousStatus: satoriStatusToLoginStatus(event.elysia?.previousStatus),
        status: login.status,
        login,
        ...(event.elysia?.reason !== undefined ? { reason: event.elysia.reason } : {}),
        raw: event,
      },
    }
  }
  return decodeSatoriMemberOrRequestDispatch(event, platform, botId)
}
