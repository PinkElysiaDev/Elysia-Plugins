/**
 * Bidirectional Discord wire ↔ Elysia-AI Element AST codec:
 * - Mention parsing (`<@id>`, `<@!id>`, `<#id>`, `<@&id>`, `@everyone`, `@here`) and reverse serialization
 * - 2000-character safe chunking preserving Markdown code fences, mentions, and UTF-16 surrogate pairs
 * - Native `button` -> Discord ActionRow mapping and `card` -> Discord Embed mapping
 */

import { createHash } from 'node:crypto'
import {
  type Element,
  ElementType,
  type Fragment,
  h,
  type MessageQuoteRef,
} from '@elysia-ai/protocol'
import {
  DISCORD_CUSTOM_ID_TOKEN_PREFIX,
  DISCORD_MAX_ACTION_ROWS,
  DISCORD_MAX_BUTTON_LABEL_LENGTH,
  DISCORD_MAX_COMPONENTS_PER_ROW,
  DISCORD_MAX_CUSTOM_ID_LENGTH,
  DISCORD_MAX_EMBED_DESCRIPTION_LENGTH,
  DISCORD_MAX_TEXT_LENGTH,
  DISCORD_PLATFORM_KEY,
  DISCORD_SAFE_CHUNK_LENGTH,
  DiscordApplicationCommandOptionType,
  DiscordButtonStyle,
  DiscordComponentType,
} from './constants.ts'
import type {
  DiscordActionRowComponent,
  DiscordAttachmentWire,
  DiscordButtonComponent,
  DiscordEditMessageBody,
  DiscordEmbed,
  DiscordMessageWire,
  DiscordSlashCommandDefinition,
  DiscordSlashCommandInput,
  DiscordSlashCommandOptionDefinition,
  DiscordUserWire,
} from './types.ts'

const DISCORD_MENTION_PATTERN = /<@!?(\d+)>|<@&(\d+)>|<#(\d+)>|@(everyone|here)\b/g
const MENTION_USER_GROUP = 1
const MENTION_ROLE_GROUP = 2
const MENTION_CHANNEL_GROUP = 3
const MENTION_EVERYONE_GROUP = 4
const HEX_COLOR_PATTERN = /^#?([0-9a-fA-F]{6})$/
const HEX_COLOR_GROUP = 1
const CODE_FENCE_LINE_PATTERN = /^```([A-Za-z0-9_+-]*)\s*$/
const CODE_FENCE_LANG_GROUP = 1
const HIGH_SURROGATE_MIN = 0xd800
const HIGH_SURROGATE_MAX = 0xdbff
const HEX_RADIX = 16
const CODE_FENCE_CLOSE = '\n```'
const MIN_SEARCH_WINDOW_RATIO = 2
const ELLIPSIS_SUFFIX = '...'
const MAX_SLASH_NAME_LENGTH = 32
const MAX_SLASH_DESCRIPTION_LENGTH = 100
const MAX_SLASH_OPTIONS = 25
const INVALID_SLASH_NAME_CHARS = /[^a-z0-9_-]+/g
const TRIM_DASHES_PATTERN = /^-+|-+$/g
const DEFAULT_SLASH_NAME = 'cmd'
const HTTP_PROTOCOL = 'http:'
const HTTPS_PROTOCOL = 'https:'
const IMAGE_MIME_PREFIX = 'image/'
const AUDIO_MIME_PREFIX = 'audio/'
const VIDEO_MIME_PREFIX = 'video/'
const CUSTOM_ID_HASH_ALGORITHM = 'sha256'
const CUSTOM_ID_HASH_ENCODING = 'base64url'
const DEFAULT_MAX_CUSTOM_ID_ENTRIES = 2_048

/** Encoder mapping arbitrary action IDs into Discord `<= 100`-char `custom_id` values. */
export type DiscordCustomIdEncoder = (actionId: string) => string

/** Resolver restoring a received Discord `custom_id` back to its full original `actionId`. */
export type DiscordCustomIdResolver = (rawCustomId: string) => string

/**
 * Compute a deterministic Discord-safe `custom_id` for `actionId`: returns `actionId`
 * verbatim when `<= 100` chars, or `ecid:<sha256-base64url>` (48 chars) when oversized.
 *
 * @param actionId - Full button action identifier.
 * @returns Wire-safe `custom_id` strictly within Discord's 100-character limit.
 */
export function createDiscordCustomIdToken(actionId: string): string {
  if (actionId.length <= DISCORD_MAX_CUSTOM_ID_LENGTH) return actionId
  const digest = createHash(CUSTOM_ID_HASH_ALGORITHM)
    .update(actionId, 'utf8')
    .digest(CUSTOM_ID_HASH_ENCODING)
  return `${DISCORD_CUSTOM_ID_TOKEN_PREFIX}${digest}`
}

/**
 * Bounded LRU bidirectional token store mapping oversized (`> 100`-character) Discord
 * component `custom_id` values to `ecid:<sha256-base64url>` and restoring the full
 * original `actionId` upon `INTERACTION_CREATE` without silent truncation.
 */
export class DiscordCustomIdStore {
  private readonly maxEntries: number
  private readonly tokenToActionId = new Map<string, string>()

  /**
   * Construct a {@link DiscordCustomIdStore}.
   *
   * @param maxEntries - Maximum hashed token mappings retained in LRU memory (defaults to `2,048`).
   */
  constructor(maxEntries = DEFAULT_MAX_CUSTOM_ID_ENTRIES) {
    this.maxEntries = Math.max(1, maxEntries)
  }

  /** Number of currently cached oversized `custom_id` token mappings. */
  get size(): number {
    return this.tokenToActionId.size
  }

  /**
   * Encode `actionId` into a Discord-safe `custom_id`, caching oversized mappings in LRU order.
   *
   * @param actionId - Original button action identifier.
   * @returns `actionId` verbatim if `<= 100` chars, else `ecid:<sha256-base64url>`.
   */
  encode(actionId: string): string {
    if (actionId.length <= DISCORD_MAX_CUSTOM_ID_LENGTH) return actionId
    const token = createDiscordCustomIdToken(actionId)
    if (this.tokenToActionId.has(token)) {
      this.tokenToActionId.delete(token)
    } else if (this.tokenToActionId.size >= this.maxEntries) {
      const oldestKey = this.tokenToActionId.keys().next().value
      if (oldestKey !== undefined) this.tokenToActionId.delete(oldestKey)
    }
    this.tokenToActionId.set(token, actionId)
    return token
  }

  /**
   * Resolve a received Discord component `custom_id` back to its full original `actionId`,
   * refreshing LRU recency on hit and returning `rawCustomId` unchanged if unmapped.
   *
   * @param rawCustomId - Wire `custom_id` received in `INTERACTION_CREATE`.
   * @returns Full original `actionId`.
   */
  resolve(rawCustomId: string): string {
    const resolved = this.tokenToActionId.get(rawCustomId)
    if (resolved === undefined) return rawCustomId
    this.tokenToActionId.delete(rawCustomId)
    this.tokenToActionId.set(rawCustomId, resolved)
    return resolved
  }

  /** Release all cached `custom_id` token mappings during shutdown. */
  clear(): void {
    this.tokenToActionId.clear()
  }
}

/** Options controlling inbound Discord content parsing in {@link parseDiscordContentToElements}. */
export interface ParseDiscordContentOptions {
  /** Resolved `message.mentions` user objects supplying display names for `<@id>` mentions. */
  readonly mentions?: readonly DiscordUserWire[]
  /** Whether Discord flagged `mention_everyone: true` on this message. */
  readonly isMentionEveryone?: boolean
}

/** Result produced when converting an `Element<'card'>` into a Discord Embed plus child buttons. */
export interface BuiltDiscordCard {
  /** Discord Embed wire object derived from the card attributes and body elements. */
  readonly embed: DiscordEmbed
  /** Any nested `button` elements extracted from inside the card for ActionRow placement. */
  readonly buttons: readonly Element<'button'>[]
}

interface ActiveFenceState {
  readonly language: string
}

function buildMentionNameLookup(
  mentions?: readonly DiscordUserWire[],
): ReadonlyMap<string, string> {
  const lookup = new Map<string, string>()
  if (mentions === undefined) return lookup
  for (const user of mentions) {
    const label = user.global_name ?? user.username
    if (label !== undefined && label.length > 0) {
      lookup.set(String(user.id), label)
    }
  }
  return lookup
}

function matchToMentionElement(
  match: RegExpExecArray,
  mentionNames: ReadonlyMap<string, string>,
  isMentionEveryone: boolean,
): Element | null {
  const userId = match[MENTION_USER_GROUP]
  if (userId !== undefined) {
    return h.at(userId, mentionNames.get(userId))
  }
  const roleId = match[MENTION_ROLE_GROUP]
  if (roleId !== undefined) {
    return h(ElementType.AT, { role: roleId, type: 'role' })
  }
  const channelId = match[MENTION_CHANNEL_GROUP]
  if (channelId !== undefined) {
    return h.sharp(channelId)
  }
  const keyword = match[MENTION_EVERYONE_GROUP]
  if (keyword !== undefined && isMentionEveryone) {
    return keyword === 'everyone' ? h.atAll() : h(ElementType.AT, { type: 'here' })
  }
  return null
}

/**
 * Parse a Discord message text string containing `<@id>`, `<@!id>`, `<@&roleId>`,
 * `<#channelId>`, and optional `@everyone`/`@here` mentions into normalized {@link Element} nodes.
 *
 * @param content - Raw Discord message `content` string.
 * @param options - Optional mention name lookup and `mention_everyone` flag.
 * @returns Frozen normalized {@link Element} list.
 */
export function parseDiscordContentToElements(
  content: string,
  options: ParseDiscordContentOptions = {},
): readonly Element[] {
  if (content.length === 0) return Object.freeze([])

  const mentionNames = buildMentionNameLookup(options.mentions)
  const isMentionEveryone = options.isMentionEveryone === true
  const nodes: Element[] = []
  let lastIndex = 0

  DISCORD_MENTION_PATTERN.lastIndex = 0
  let match = DISCORD_MENTION_PATTERN.exec(content)
  while (match !== null) {
    const mentionElement = matchToMentionElement(match, mentionNames, isMentionEveryone)
    if (mentionElement !== null) {
      if (match.index > lastIndex) {
        nodes.push(h.text(content.slice(lastIndex, match.index)))
      }
      nodes.push(mentionElement)
      lastIndex = match.index + match[0].length
    }
    match = DISCORD_MENTION_PATTERN.exec(content)
  }

  if (lastIndex < content.length) {
    nodes.push(h.text(content.slice(lastIndex)))
  }
  return h.normalize(nodes)
}

function attachmentToElement(attachment: DiscordAttachmentWire): Element {
  const mime = attachment.content_type?.toLowerCase() ?? ''
  if (mime.startsWith(IMAGE_MIME_PREFIX)) {
    return h.image(attachment.url, {
      alt: attachment.description,
      width: attachment.width ?? undefined,
      height: attachment.height ?? undefined,
      mime: attachment.content_type,
    })
  }
  if (mime.startsWith(AUDIO_MIME_PREFIX)) {
    return h.audio(attachment.url, { title: attachment.filename, mime: attachment.content_type })
  }
  if (mime.startsWith(VIDEO_MIME_PREFIX)) {
    return h.video(attachment.url, {
      width: attachment.width ?? undefined,
      height: attachment.height ?? undefined,
      mime: attachment.content_type,
    })
  }
  return h.file(attachment.url, attachment.filename, {
    size: attachment.size,
    mime: attachment.content_type,
  })
}

/**
 * Extract an optional {@link MessageQuoteRef} from a Discord message wire object.
 *
 * @param message - Raw Discord message payload.
 * @returns Normalized {@link MessageQuoteRef}, or `undefined` when not a reply.
 */
export function extractDiscordQuoteRef(message: DiscordMessageWire): MessageQuoteRef | undefined {
  const refId = message.message_reference?.message_id ?? message.referenced_message?.id
  if (refId === undefined || refId.length === 0) return undefined

  const referenced = message.referenced_message
  if (referenced === undefined || referenced === null) {
    return Object.freeze({ id: String(refId) })
  }
  const refElements = parseDiscordContentToElements(referenced.content ?? '', {
    mentions: referenced.mentions,
    isMentionEveryone: referenced.mention_everyone === true,
  })
  return Object.freeze({
    id: String(refId),
    authorId: referenced.author !== undefined ? String(referenced.author.id) : undefined,
    text: h.toPlainText(refElements),
    elements: refElements,
  })
}

/**
 * Convert a complete inbound Discord wire message (reply reference, text mentions,
 * and file/media attachments) into normalized immutable {@link Element} nodes.
 *
 * @param message - Inbound Discord message payload.
 * @returns Frozen normalized {@link Element} list.
 */
export function parseDiscordMessageToElements(message: DiscordMessageWire): readonly Element[] {
  const elements: Element[] = []
  const quoteId = message.message_reference?.message_id ?? message.referenced_message?.id
  if (quoteId !== undefined && quoteId.length > 0) {
    elements.push(
      h.quote(String(quoteId), {
        authorId:
          message.referenced_message?.author !== undefined
            ? String(message.referenced_message.author.id)
            : undefined,
        channelId: message.message_reference?.channel_id,
      }),
    )
  }

  const contentElements = parseDiscordContentToElements(message.content ?? '', {
    mentions: message.mentions,
    isMentionEveryone: message.mention_everyone === true,
  })
  elements.push(...contentElements)

  for (const attachment of message.attachments ?? []) {
    elements.push(attachmentToElement(attachment))
  }
  return h.normalize(elements)
}

function isHighSurrogate(text: string, index: number): boolean {
  const code = text.charCodeAt(index)
  return code >= HIGH_SURROGATE_MIN && code <= HIGH_SURROGATE_MAX
}

function avoidSplittingSurrogate(text: string, endIndex: number, minIndex: number): number {
  if (endIndex > minIndex && isHighSurrogate(text, endIndex - 1)) {
    return endIndex - 1
  }
  return endIndex
}

function updateCodeFenceState(
  slice: string,
  initialState: ActiveFenceState | null,
): ActiveFenceState | null {
  let state = initialState
  for (const line of slice.split('\n')) {
    const trimmed = line.trimEnd()
    const match = CODE_FENCE_LINE_PATTERN.exec(trimmed)
    if (match === null) continue
    state = state === null ? { language: match[CODE_FENCE_LANG_GROUP] ?? '' } : null
  }
  return state
}

function chooseSafeSplitIndex(text: string, cursor: number, budget: number): number {
  const hardEnd = Math.min(text.length, cursor + budget)
  if (hardEnd >= text.length) return text.length

  const minPreferred = cursor + Math.floor(budget / MIN_SEARCH_WINDOW_RATIO)
  const newlineIndex = text.lastIndexOf('\n', hardEnd - 1)
  if (newlineIndex >= minPreferred) return newlineIndex + 1

  const spaceIndex = text.lastIndexOf(' ', hardEnd - 1)
  if (spaceIndex >= minPreferred) return spaceIndex + 1

  return avoidSplittingSurrogate(text, hardEnd, cursor + 1)
}

/**
 * Split outbound Discord text into chunks strictly bounded by `maxLength`
 * (capped at Discord's hard `2,000`-character limit), preserving newline/word
 * boundaries, UTF-16 surrogate pairs, and Markdown fenced code blocks across splits.
 *
 * @param text - Outbound Discord message text.
 * @param maxLength - Maximum characters per chunk (defaults to `1,800`, capped at `2,000`).
 * @returns Non-empty list of chunks each guaranteed `<= Math.min(maxLength, 2000)`.
 */
export function splitDiscordText(
  text: string,
  maxLength: number = DISCORD_SAFE_CHUNK_LENGTH,
): readonly string[] {
  const effectiveMax = Math.max(1, Math.min(Math.trunc(maxLength), DISCORD_MAX_TEXT_LENGTH))
  if (text.length <= effectiveMax) return [text]

  const chunks: string[] = []
  let cursor = 0
  let activeFence: ActiveFenceState | null = null

  while (cursor < text.length) {
    const reopenPrefix: string = activeFence !== null ? `\`\`\`${activeFence.language}\n` : ''
    const hasRoomForFenceBookends: boolean =
      effectiveMax > reopenPrefix.length + CODE_FENCE_CLOSE.length + 1
    const prefix = hasRoomForFenceBookends ? reopenPrefix : ''
    const reserveClose = hasRoomForFenceBookends ? CODE_FENCE_CLOSE.length : 0
    const sliceBudget = Math.max(1, effectiveMax - prefix.length - reserveClose)

    const splitEnd = chooseSafeSplitIndex(text, cursor, sliceBudget)
    const rawSlice = text.slice(cursor, splitEnd)
    const nextFence = updateCodeFenceState(rawSlice, activeFence)
    const shouldCloseFence: boolean =
      nextFence !== null && splitEnd < text.length && hasRoomForFenceBookends
    const suffix = shouldCloseFence ? CODE_FENCE_CLOSE : ''

    chunks.push(`${prefix}${rawSlice}${suffix}`)
    activeFence = shouldCloseFence ? nextFence : null
    cursor = splitEnd
  }

  return chunks
}

function truncateText(value: string, maxLength: number): string {
  if (value.length <= maxLength) return value
  if (maxLength <= ELLIPSIS_SUFFIX.length) return value.slice(0, maxLength)
  return `${value.slice(0, maxLength - ELLIPSIS_SUFFIX.length)}${ELLIPSIS_SUFFIX}`
}

function mapButtonStyle(style: Element<'button'>['attrs']['style']): DiscordButtonStyle {
  if (style === 'primary') return DiscordButtonStyle.PRIMARY
  if (style === 'danger') return DiscordButtonStyle.DANGER
  return DiscordButtonStyle.SECONDARY
}

function isSafeHttpUrl(uri: string): boolean {
  try {
    const parsed = new URL(uri)
    return parsed.protocol === HTTP_PROTOCOL || parsed.protocol === HTTPS_PROTOCOL
  } catch {
    return false
  }
}

function elementToDiscordButton(
  element: Element<'button'>,
  encodeCustomId: DiscordCustomIdEncoder = createDiscordCustomIdToken,
): DiscordButtonComponent {
  const childLabel = h.toPlainText(element.children).trim()
  const rawLabel = element.attrs.label ?? element.attrs.text ?? (childLabel || element.attrs.id)
  const label = truncateText(rawLabel, DISCORD_MAX_BUTTON_LABEL_LENGTH)

  if (
    element.attrs.type === 'link' &&
    element.attrs.href !== undefined &&
    isSafeHttpUrl(element.attrs.href)
  ) {
    return {
      type: DiscordComponentType.BUTTON,
      style: DiscordButtonStyle.LINK,
      label,
      url: element.attrs.href,
      ...(element.attrs.disabled === true ? { disabled: true } : {}),
    }
  }

  return {
    type: DiscordComponentType.BUTTON,
    style: mapButtonStyle(element.attrs.style),
    label,
    custom_id: encodeCustomId(element.attrs.id),
    ...(element.attrs.disabled === true ? { disabled: true } : {}),
  }
}

/**
 * Pack Elysia-AI `button` elements into Discord ActionRow containers
 * (at most 5 buttons per row and 5 rows per message per Discord API v10 limits).
 *
 * @param buttons - Interactive `button` AST elements.
 * @param encodeCustomId - Optional stateful encoder mapping `> 100`-char action IDs to lossless tokens.
 * @returns Discord ActionRow component array ready for message payloads.
 */
export function buildDiscordActionRows(
  buttons: readonly Element<'button'>[],
  encodeCustomId: DiscordCustomIdEncoder = createDiscordCustomIdToken,
): readonly DiscordActionRowComponent[] {
  if (buttons.length === 0) return []
  const maxButtons = DISCORD_MAX_COMPONENTS_PER_ROW * DISCORD_MAX_ACTION_ROWS
  const capped = buttons
    .slice(0, maxButtons)
    .map((button) => elementToDiscordButton(button, encodeCustomId))
  const rows: DiscordActionRowComponent[] = []

  for (let offset = 0; offset < capped.length; offset += DISCORD_MAX_COMPONENTS_PER_ROW) {
    rows.push({
      type: DiscordComponentType.ACTION_ROW,
      components: capped.slice(offset, offset + DISCORD_MAX_COMPONENTS_PER_ROW),
    })
  }
  return rows
}

function parseHexColor(color: string | undefined): number | undefined {
  if (color === undefined) return undefined
  const match = HEX_COLOR_PATTERN.exec(color.trim())
  const hexDigits = match?.[HEX_COLOR_GROUP]
  if (hexDigits === undefined) return undefined
  return Number.parseInt(hexDigits, HEX_RADIX)
}

/**
 * Serialize a single inline AST node (`text`, `markdown`, `at`, `sharp`) into Discord wire text.
 *
 * @param element - Normalized AST element.
 * @returns Discord-formatted inline string, or `null` for non-inline nodes.
 */
export function formatDiscordInlineElement(element: Element): string | null {
  if (element.type === ElementType.TEXT) {
    return (element as Element<'text'>).attrs.content
  }
  if (element.type === ElementType.MARKDOWN) {
    return (element as Element<'markdown'>).attrs.content
  }
  if (element.type === ElementType.SHARP) {
    return `<#${(element as Element<'sharp'>).attrs.id}>`
  }
  if (element.type === ElementType.AT) {
    return formatDiscordAtElement(element as Element<'at'>)
  }
  return null
}

function formatDiscordAtElement(element: Element<'at'>): string {
  const { id, name, role, type } = element.attrs
  if (type === 'all') return '@everyone'
  if (type === 'here') return '@here'
  if (type === 'role' && role !== undefined) return `<@&${role}>`
  if (id !== undefined) return `<@${id}>`
  if (name !== undefined) return `@${name}`
  return ''
}

/**
 * Convert an Elysia-AI `card` element into a native Discord Embed plus any nested buttons.
 *
 * @param card - Normalized `card` element.
 * @returns Discord Embed object and extracted child `button` elements.
 */
export function buildDiscordEmbedFromCard(card: Element<'card'>): BuiltDiscordCard {
  const lines: string[] = []
  const buttons: Element<'button'>[] = []
  let imageUrl: string | undefined

  if (card.attrs.subtitle !== undefined && card.attrs.subtitle.length > 0) {
    lines.push(card.attrs.subtitle)
  }
  for (const child of card.children) {
    if (child.type === ElementType.BUTTON) {
      buttons.push(child as Element<'button'>)
      continue
    }
    if (child.type === ElementType.IMAGE && imageUrl === undefined) {
      const src = (child as Element<'image'>).attrs.src
      if (isSafeHttpUrl(src)) {
        imageUrl = src
        continue
      }
    }
    const inline = formatDiscordInlineElement(child)
    lines.push(inline ?? h.toPlainText(child))
  }

  const description = lines.join('\n').trim()
  const color = parseHexColor(card.attrs.color)
  const embed: DiscordEmbed = {
    ...(card.attrs.title !== undefined ? { title: card.attrs.title } : {}),
    ...(description.length > 0
      ? { description: truncateText(description, DISCORD_MAX_EMBED_DESCRIPTION_LENGTH) }
      : {}),
    ...(color !== undefined ? { color } : {}),
    ...(card.attrs.footer !== undefined ? { footer: { text: card.attrs.footer } } : {}),
    ...(imageUrl !== undefined ? { image: { url: imageUrl } } : {}),
  }

  return { embed, buttons }
}

/**
 * Encode a {@link Fragment} into a single-message Discord edit/update body
 * (`PATCH /channels/:id/messages/:msgId` or interaction `UPDATE_MESSAGE`).
 *
 * Always includes `components` (empty array when no buttons remain) so updating an
 * interactive approval card clears previously attached ActionRow buttons.
 *
 * @param fragment - Updated message content fragment.
 * @param encodeCustomId - Optional stateful encoder mapping `> 100`-char action IDs to lossless tokens.
 * @returns Single-message {@link DiscordEditMessageBody} bounded to 2,000 characters.
 */
export function buildDiscordEditPayload(
  fragment: Fragment,
  encodeCustomId: DiscordCustomIdEncoder = createDiscordCustomIdToken,
): DiscordEditMessageBody {
  const elements = h.normalize(fragment)
  const textParts: string[] = []
  const embeds: DiscordEmbed[] = []
  const buttons: Element<'button'>[] = []

  for (const element of elements) {
    if (element.type === ElementType.BUTTON) {
      buttons.push(element as Element<'button'>)
      continue
    }
    if (element.type === ElementType.CARD) {
      const built = buildDiscordEmbedFromCard(element as Element<'card'>)
      embeds.push(built.embed)
      buttons.push(...built.buttons)
      continue
    }
    const inline = formatDiscordInlineElement(element)
    if (inline !== null) {
      textParts.push(inline)
      continue
    }
    if (element.type === ElementType.RAW) {
      const rawAttrs = (element as Element<'raw'>).attrs
      if (rawAttrs.platform === DISCORD_PLATFORM_KEY && typeof rawAttrs.payload === 'string') {
        textParts.push(rawAttrs.payload)
      } else if (rawAttrs.fallbackText !== undefined) {
        textParts.push(rawAttrs.fallbackText)
      }
      continue
    }
    const fallback = h.toPlainText(element)
    if (fallback.length > 0) textParts.push(fallback)
  }

  return {
    content: truncateText(textParts.join(''), DISCORD_MAX_TEXT_LENGTH),
    embeds,
    components: buildDiscordActionRows(buttons, encodeCustomId),
  }
}

interface ZodLikeField {
  readonly type?: string
  readonly description?: string
  readonly isInt?: boolean
  unwrap?(): unknown
}

function normalizeSlashIdentifier(rawName: string): string {
  const cleaned = rawName
    .toLowerCase()
    .replace(INVALID_SLASH_NAME_CHARS, '-')
    .replace(TRIM_DASHES_PATTERN, '')
    .slice(0, MAX_SLASH_NAME_LENGTH)
  return cleaned.length > 0 ? cleaned : DEFAULT_SLASH_NAME
}

function unwrapZodLikeField(rawField: unknown): {
  readonly inner: ZodLikeField
  readonly isRequired: boolean
} {
  let current = rawField as ZodLikeField
  let isRequired = true
  while (
    (current.type === 'optional' || current.type === 'default' || current.type === 'prefault') &&
    typeof current.unwrap === 'function'
  ) {
    isRequired = false
    current = current.unwrap() as ZodLikeField
  }
  return { inner: current, isRequired }
}

function mapZodFieldToDiscordOptionType(field: ZodLikeField): DiscordApplicationCommandOptionType {
  if (field.type === 'boolean') return DiscordApplicationCommandOptionType.BOOLEAN
  if (field.type === 'number') {
    return field.isInt === true
      ? DiscordApplicationCommandOptionType.INTEGER
      : DiscordApplicationCommandOptionType.NUMBER
  }
  return DiscordApplicationCommandOptionType.STRING
}

function projectZodArgsSchemaToOptions(
  argsSchema: unknown,
): readonly DiscordSlashCommandOptionDefinition[] | undefined {
  if (typeof argsSchema !== 'object' || argsSchema === null || !('shape' in argsSchema)) {
    return undefined
  }
  const shape = (argsSchema as { readonly shape?: unknown }).shape
  if (typeof shape !== 'object' || shape === null || Array.isArray(shape)) return undefined

  const projected: DiscordSlashCommandOptionDefinition[] = []
  for (const [rawKey, rawField] of Object.entries(shape as Record<string, unknown>)) {
    if (typeof rawField !== 'object' || rawField === null) continue
    const outerDesc = (rawField as ZodLikeField).description
    const { inner, isRequired } = unwrapZodLikeField(rawField)
    const name = normalizeSlashIdentifier(rawKey)
    const rawDesc = (outerDesc ?? inner.description ?? rawKey).trim()
    projected.push({
      name,
      description: truncateText(rawDesc.length > 0 ? rawDesc : name, MAX_SLASH_DESCRIPTION_LENGTH),
      type: mapZodFieldToDiscordOptionType(inner),
      required: isRequired,
    })
  }
  if (projected.length === 0) return undefined
  projected.sort((left, right) => Number(right.required === true) - Number(left.required === true))
  return projected.slice(0, MAX_SLASH_OPTIONS)
}

function sanitizeSlashOption(
  option: DiscordSlashCommandOptionDefinition,
): DiscordSlashCommandOptionDefinition {
  const name = normalizeSlashIdentifier(option.name)
  const rawDesc = option.description.trim()
  return {
    name,
    description: truncateText(rawDesc.length > 0 ? rawDesc : name, MAX_SLASH_DESCRIPTION_LENGTH),
    type: option.type,
    ...(option.required !== undefined ? { required: option.required } : {}),
    ...(option.choices !== undefined ? { choices: option.choices } : {}),
    ...(option.options !== undefined ? { options: option.options.map(sanitizeSlashOption) } : {}),
  }
}

/**
 * Project either a native {@link DiscordSlashCommandDefinition} or a runtime
 * `CommandService` descriptor (carrying a Zod `argsSchema`) into a pure Discord REST v10
 * Slash Command object, stripping non-wire fields such as `argsSchema`.
 *
 * @param input - Slash command definition or runtime native slash descriptor.
 * @returns Pure wire-safe {@link DiscordSlashCommandDefinition}.
 */
export function projectDiscordSlashCommand(
  input: DiscordSlashCommandInput,
): DiscordSlashCommandDefinition {
  const name = normalizeSlashIdentifier(input.name)
  const rawDesc = input.description.trim()
  const description = truncateText(
    rawDesc.length > 0 ? rawDesc : name,
    MAX_SLASH_DESCRIPTION_LENGTH,
  )
  const options =
    input.options !== undefined
      ? input.options.map(sanitizeSlashOption)
      : projectZodArgsSchemaToOptions(input.argsSchema)

  return {
    name,
    description,
    ...(options !== undefined && options.length > 0 ? { options } : {}),
    ...(input.dm_permission !== undefined ? { dm_permission: input.dm_permission } : {}),
  }
}
