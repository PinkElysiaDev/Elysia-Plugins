/**
 * Inbound Lark/Feishu message payload codec translating `text`, `post`, `image`,
 * `audio`, `media`, `file`, and `interactive` messages into normalized Elysia `Element[]`
 * with exact `@_user_N` / `@_all` mention placeholder substitution.
 */

import { type Element, h } from '@elysia-ai/protocol'
import { isSafeHttpUrl } from './config.ts'
import { parseJsonObject } from './security.ts'

const LARK_IMAGE_URI_PREFIX = 'lark:image:'
const LARK_FILE_URI_PREFIX = 'lark:file:'
const ALL_MENTION_KEY = '@_all'
const ALL_USER_ID = 'all'
const REGEX_META_PATTERN = /[.*+?^${}()|[\]\\]/g
const SAFE_LARK_AT_ID_PATTERN = /^[a-zA-Z0-9._-]+$/
const LARK_AT_TAG_PATTERN = /<(\/?at)\b/gi
const FULLWIDTH_LESS_THAN = '＜'
const LARK_AT_ESCAPE_PATTERN = /[<">]/g
const LARK_AT_ESCAPE_MAP: Readonly<Record<string, string>> = {
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
}

/**
 * Mention descriptor carried in Lark `im.message.receive_v1` `message.mentions[]`.
 */
export interface LarkInboundMention {
  /** Placeholder token inside text content (e.g. `'@_user_1'` or `'@_all'`). */
  readonly key: string
  /** Structured platform IDs for the mentioned user or bot. */
  readonly id?: {
    readonly open_id?: string
    readonly user_id?: string
    readonly union_id?: string
  }
  /** Display name of the mentioned entity. */
  readonly name?: string
  /** Optional tenant key of the mentioned entity. */
  readonly tenant_key?: string
}

interface LarkPostNode {
  readonly tag?: string
  readonly text?: string
  readonly href?: string
  readonly user_id?: string
  readonly user_name?: string
  readonly image_key?: string
  readonly file_key?: string
  readonly duration?: number
}

interface LarkPostBody {
  readonly title?: string
  readonly content?: readonly (readonly LarkPostNode[])[]
}

function escapeRegExpLiteral(value: string): string {
  return value.replace(REGEX_META_PATTERN, '\\$&')
}

function resolveMentionTargetId(mention: LarkInboundMention): string {
  return mention.id?.open_id ?? mention.id?.user_id ?? mention.id?.union_id ?? mention.key
}

function buildMentionElement(mention: LarkInboundMention): Element<'at'> {
  const targetId = resolveMentionTargetId(mention)
  if (mention.key === ALL_MENTION_KEY || targetId === ALL_USER_ID) {
    return h.atAll()
  }
  return h.at(targetId, mention.name)
}

/**
 * Replace Lark `@_user_N` and `@_all` placeholder tokens in `rawText` with structured
 * `<at>` elements in a single pass, matching longer keys first to prevent `@_user_1`
 * from partially shadowing `@_user_10`.
 *
 * @param rawText - Raw Lark message text containing placeholder tokens.
 * @param mentions - Optional `message.mentions` array from the Lark event.
 * @returns Normalized immutable {@link Element} array.
 */
export function replaceLarkMentionPlaceholders(
  rawText: string,
  mentions: readonly LarkInboundMention[] = [],
): readonly Element[] {
  if (rawText.length === 0) return Object.freeze([])
  if (mentions.length === 0) return h.normalize(rawText)

  const mentionByKey = new Map<string, LarkInboundMention>()
  for (const mention of mentions) {
    if (mention.key.length > 0 && !mentionByKey.has(mention.key)) {
      mentionByKey.set(mention.key, mention)
    }
  }
  if (mentionByKey.size === 0) return h.normalize(rawText)

  const sortedKeys = [...mentionByKey.keys()].sort((left, right) => right.length - left.length)
  const tokenPattern = new RegExp(sortedKeys.map(escapeRegExpLiteral).join('|'), 'g')
  const parts: Element[] = []
  let cursor = 0

  for (const match of rawText.matchAll(tokenPattern)) {
    const matchIndex = match.index
    const matchedKey = match[0]
    if (matchIndex > cursor) {
      parts.push(h.text(rawText.slice(cursor, matchIndex)))
    }
    const mention = mentionByKey.get(matchedKey)
    if (mention !== undefined) {
      parts.push(buildMentionElement(mention))
    }
    cursor = matchIndex + matchedKey.length
  }

  if (cursor < rawText.length) {
    parts.push(h.text(rawText.slice(cursor)))
  }
  return h.normalize(parts)
}

function extractPostBody(parsed: Readonly<Record<string, unknown>>): LarkPostBody {
  if (Array.isArray(parsed.content)) {
    return parsed as unknown as LarkPostBody
  }
  for (const localeValue of Object.values(parsed)) {
    if (typeof localeValue === 'object' && localeValue !== null && !Array.isArray(localeValue)) {
      const candidate = localeValue as LarkPostBody
      if (Array.isArray(candidate.content)) return candidate
    }
  }
  return {}
}

function appendPostNode(output: Element[], node: LarkPostNode): void {
  if (node.tag === 'text' && typeof node.text === 'string' && node.text.length > 0) {
    output.push(h.text(node.text))
    return
  }
  if (node.tag === 'at' && typeof node.user_id === 'string') {
    output.push(node.user_id === ALL_USER_ID ? h.atAll() : h.at(node.user_id, node.user_name))
    return
  }
  if (node.tag === 'a') {
    const label = node.text ?? node.href ?? ''
    const suffix = node.href !== undefined && node.href !== label ? ` (${node.href})` : ''
    if (label.length > 0) output.push(h.text(`${label}${suffix}`))
    return
  }
  if (node.tag === 'img' && typeof node.image_key === 'string') {
    output.push(h.image(`${LARK_IMAGE_URI_PREFIX}${node.image_key}`))
    return
  }
  if (node.tag === 'media' && typeof node.file_key === 'string') {
    output.push(
      h.video(`${LARK_FILE_URI_PREFIX}${node.file_key}`, {
        ...(node.image_key !== undefined
          ? { poster: `${LARK_IMAGE_URI_PREFIX}${node.image_key}` }
          : {}),
        ...(typeof node.duration === 'number' ? { durationMs: node.duration } : {}),
      }),
    )
  }
}

function parseLarkPostMessage(parsed: Readonly<Record<string, unknown>>): readonly Element[] {
  const body = extractPostBody(parsed)
  const output: Element[] = []
  if (typeof body.title === 'string' && body.title.length > 0) {
    output.push(h.text(`${body.title}\n`))
  }
  const paragraphs = body.content ?? []
  for (let index = 0; index < paragraphs.length; index += 1) {
    if (index > 0) output.push(h.text('\n'))
    const lineNodes = paragraphs[index] ?? []
    for (const node of lineNodes) {
      appendPostNode(output, node)
    }
  }
  return h.normalize(output)
}

function extractInteractiveCardText(parsed: Readonly<Record<string, unknown>>): readonly Element[] {
  const titleObj = parsed.title as { readonly content?: string } | string | undefined
  const headerTitle = typeof titleObj === 'string' ? titleObj : titleObj?.content
  const lines: string[] = []
  if (typeof headerTitle === 'string' && headerTitle.length > 0) {
    lines.push(headerTitle)
  }
  const elements = parsed.elements
  if (Array.isArray(elements)) {
    for (const row of elements) {
      collectTextFromCardBlock(row, lines)
    }
  }
  return lines.length > 0 ? h.normalize(lines.join('\n')) : Object.freeze([])
}

function collectTextFromCardBlock(block: unknown, lines: string[]): void {
  if (Array.isArray(block)) {
    for (const item of block) collectTextFromCardBlock(item, lines)
    return
  }
  if (typeof block !== 'object' || block === null) return
  const record = block as Record<string, unknown>
  if (typeof record.text === 'string' && record.text.length > 0) {
    lines.push(record.text)
    return
  }
  if (typeof record.content === 'string' && record.content.length > 0) {
    lines.push(record.content)
  }
}

function parseLarkMediaElement(
  messageType: string,
  parsed: Readonly<Record<string, unknown>>,
): readonly Element[] {
  if (messageType === 'image' && typeof parsed.image_key === 'string') {
    return h.normalize(h.image(`${LARK_IMAGE_URI_PREFIX}${parsed.image_key}`))
  }
  if (typeof parsed.file_key !== 'string') return Object.freeze([])
  const fileUri = `${LARK_FILE_URI_PREFIX}${parsed.file_key}`
  if (messageType === 'audio') {
    return h.normalize(
      h.audio(fileUri, {
        ...(typeof parsed.duration === 'number' ? { durationMs: parsed.duration } : {}),
      }),
    )
  }
  if (messageType === 'media') {
    return h.normalize(
      h.video(fileUri, {
        ...(typeof parsed.image_key === 'string'
          ? { poster: `${LARK_IMAGE_URI_PREFIX}${parsed.image_key}` }
          : {}),
        ...(typeof parsed.duration === 'number' ? { durationMs: parsed.duration } : {}),
      }),
    )
  }
  const filename = typeof parsed.file_name === 'string' ? parsed.file_name : parsed.file_key
  return h.normalize(h.file(fileUri, filename))
}

/**
 * Parse a Lark inbound message (`message_type`, JSON `content`, and `mentions`)
 * into a normalized immutable Elysia {@link Element} array.
 *
 * @param messageType - Lark `message_type` (e.g. `'text'`, `'post'`, `'image'`, `'interactive'`).
 * @param rawContent - Raw JSON-encoded `message.content` string.
 * @param mentions - Optional `message.mentions` array for `@_user_N` substitution.
 * @returns Normalized immutable {@link Element} array.
 */
export function parseLarkInboundMessageContent(
  messageType: string,
  rawContent: string,
  mentions: readonly LarkInboundMention[] = [],
): readonly Element[] {
  const parsed = parseJsonObject(rawContent)
  if (parsed === null) {
    return replaceLarkMentionPlaceholders(rawContent, mentions)
  }
  if (messageType === 'text') {
    return replaceLarkMentionPlaceholders(String(parsed.text ?? ''), mentions)
  }
  if (messageType === 'post') return parseLarkPostMessage(parsed)
  if (messageType === 'interactive') return extractInteractiveCardText(parsed)
  if (
    messageType === 'image' ||
    messageType === 'audio' ||
    messageType === 'media' ||
    messageType === 'file'
  ) {
    return parseLarkMediaElement(messageType, parsed)
  }
  return rawContent.length > 0 ? h.normalize(rawContent) : Object.freeze([])
}

/**
 * Neutralize literal `<at` and `</at` markup inside untrusted text or markdown so
 * Lark/Feishu never interprets plain text as an executable `@all` or user mention tag.
 *
 * @param rawText - Untrusted outbound plain text or markdown string.
 * @returns Sanitized text with literal `<at` / `</at` tags converted to fullwidth `＜at` / `＜/at`.
 */
export function neutralizeLarkAtTags(rawText: string): string {
  return rawText.replace(LARK_AT_TAG_PATTERN, `${FULLWIDTH_LESS_THAN}$1`)
}

/**
 * Validate whether a candidate Lark `user_id` / `open_id` is safe to interpolate into an
 * outbound `<at>` tag for a non-broadcast mention (strictly forbidding `'all'`).
 *
 * @param userId - Candidate `Element<'at'>['attrs']['id']` string.
 * @returns `true` if `userId` matches `/^[a-zA-Z0-9._-]+$/` and is not `'all'`.
 */
export function isSafeLarkAtUserId(userId: string): boolean {
  return SAFE_LARK_AT_ID_PATTERN.test(userId) && userId.toLowerCase() !== ALL_USER_ID
}

/**
 * Escape `<`, `>`, and `"` inside Lark `<at>` display names so untrusted display labels
 * cannot break out of tag attributes or inject nested `<at>` markup.
 *
 * @param rawName - Candidate mention display label.
 * @returns Escaped label safe inside Lark `<at>` tags and `@name` fallbacks.
 */
export function escapeLarkAtDisplayName(rawName: string): string {
  return rawName.replace(LARK_AT_ESCAPE_PATTERN, (char) => LARK_AT_ESCAPE_MAP[char] ?? char)
}

function formatLarkAtElementToText(element: Element<'at'>): string {
  if (element.attrs.type === 'all') return '<at user_id="all">所有人</at>'
  const candidateId = element.attrs.id
  if (candidateId !== undefined && isSafeLarkAtUserId(candidateId)) {
    const safeLabel = escapeLarkAtDisplayName(element.attrs.name ?? candidateId)
    return `<at user_id="${candidateId}">${safeLabel}</at>`
  }
  const fallbackLabel = element.attrs.name ?? candidateId
  return fallbackLabel !== undefined && fallbackLabel.length > 0
    ? `@${escapeLarkAtDisplayName(fallbackLabel)}`
    : ''
}

function formatUntrustedElementToLarkText(element: Element): string {
  switch (element.type) {
    case 'text':
      return (element as Element<'text'>).attrs.content
    case 'markdown':
      return (element as Element<'markdown'>).attrs.content
    case 'sharp': {
      const sharp = element as Element<'sharp'>
      return `#${sharp.attrs.name ?? sharp.attrs.id}`
    }
    case 'image': {
      const image = element as Element<'image'>
      const label = image.attrs.alt ?? '图片'
      return isSafeHttpUrl(image.attrs.src) ? `[${label}] ${image.attrs.src}` : `[${label}]`
    }
    case 'file': {
      const file = element as Element<'file'>
      return isSafeHttpUrl(file.attrs.src)
        ? `[${file.attrs.filename}] ${file.attrs.src}`
        : `[${file.attrs.filename}]`
    }
    case 'raw':
      return (element as Element<'raw'>).attrs.fallbackText ?? ''
    default:
      return h.toPlainText(element)
  }
}

/**
 * Render an outbound `Element[]` chunk into plain text suitable for Lark `msg_type: 'text'`,
 * neutralizing literal `<at>` injection inside untrusted text/markdown while preserving
 * validated explicit `at` elements.
 *
 * @param elements - Normalized outbound elements.
 * @returns Lark text message content string with safe `<at user_id="...">` and media fallbacks.
 */
export function renderElementsToLarkText(elements: readonly Element[]): string {
  const output: string[] = []
  const untrustedRun: string[] = []
  const flushUntrusted = (): void => {
    if (untrustedRun.length === 0) return
    output.push(neutralizeLarkAtTags(untrustedRun.join('')))
    untrustedRun.length = 0
  }

  for (const element of elements) {
    if (element.type === 'at') {
      flushUntrusted()
      output.push(formatLarkAtElementToText(element as Element<'at'>))
      continue
    }
    untrustedRun.push(formatUntrustedElementToLarkText(element))
  }
  flushUntrusted()
  return output.join('')
}
