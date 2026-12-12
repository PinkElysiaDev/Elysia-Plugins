/**
 * Telegram HTML security escaping, Markdown-to-HTML rendering, 4096-character
 * auto-splitting, `InlineKeyboardMarkup` layout, and `setMyCommands` validation.
 */

import { type Element, h } from '@elysia-ai/protocol'
import { TELEGRAM_MAX_TEXT_LENGTH } from './config.ts'
import {
  type TelegramBotCommand,
  type TelegramCommandInput,
  TelegramCommandSkipReason,
  type TelegramInlineKeyboardButton,
  type TelegramInlineKeyboardMarkup,
  type TelegramSkippedCommand,
  type TelegramSyncCommandsResult,
} from './types.ts'

const SAFE_HREF_PROTOCOLS: readonly string[] = Object.freeze(['http:', 'https:'])
const HIGH_SURROGATE_MIN = 0xd800
const HIGH_SURROGATE_MAX = 0xdbff
const HALF_DIVISOR = 2
const LINK_LABEL_GROUP = 1
const LINK_HREF_GROUP = 2
const FENCED_LANG_GROUP = 1
const FENCED_BODY_GROUP = 2
const INLINE_CODE_GROUP = 3
const FENCED_OR_INLINE_CODE_PATTERN = /```([a-zA-Z0-9_+-]*)\n?([\s\S]*?)```|`([^`\n]+)`/g
const MARKDOWN_LINK_PATTERN = /\[([^\]]+)\]\(([^)\s]+)\)/g
const MARKDOWN_BOLD_PATTERN = /\*\*([^*\n]+)\*\*/g
const MARKDOWN_STRIKE_PATTERN = /~~([^~\n]+)~~/g
const MARKDOWN_ITALIC_PATTERN = /(?<!\*)\*([^*\n]+)\*(?!\*)/g

/** Maximum inline buttons arranged per Telegram keyboard row. */
export const TELEGRAM_MAX_BUTTONS_PER_ROW = 4

/** Maximum UTF-8 byte length permitted by Telegram for `callback_data`. */
export const TELEGRAM_MAX_CALLBACK_DATA_BYTES = 64

/** Maximum number of bot commands accepted by Telegram `setMyCommands`. */
export const TELEGRAM_MAX_COMMANDS = 100

/** Minimum length for a Telegram bot command description. */
export const TELEGRAM_MIN_COMMAND_DESCRIPTION_LENGTH = 1

/** Maximum length for a Telegram bot command description. */
export const TELEGRAM_MAX_COMMAND_DESCRIPTION_LENGTH = 256

/** Authoritative Telegram Bot API command name pattern (`^[a-z0-9_]{1,32}$`). */
export const TELEGRAM_COMMAND_NAME_PATTERN = /^[a-z0-9_]{1,32}$/

/**
 * Escape HTML metacharacters (`&`, `<`, `>`, `"`) for Telegram `parse_mode: 'HTML'`
 * to prevent rich-text and attribute injection.
 *
 * @param input - Untrusted raw plain text.
 * @returns HTML-escaped text safe to embed in Telegram HTML messages.
 */
export function escapeTelegramHtml(input: string): string {
  return input
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
}

/**
 * Check whether `rawUrl` uses an allowed `http://` or `https://` scheme for clickable links.
 *
 * @param rawUrl - Candidate link URL.
 * @returns `true` when `rawUrl` parses as `http:` or `https:`.
 */
export function isSafeTelegramHref(rawUrl: string): boolean {
  try {
    const parsed = new URL(rawUrl)
    return SAFE_HREF_PROTOCOLS.includes(parsed.protocol)
  } catch {
    return false
  }
}

function applyInlineStyles(escapedText: string): string {
  return escapedText
    .replace(MARKDOWN_BOLD_PATTERN, '<b>$1</b>')
    .replace(MARKDOWN_STRIKE_PATTERN, '<s>$1</s>')
    .replace(MARKDOWN_ITALIC_PATTERN, '<i>$1</i>')
}

function formatInlineMarkdownSegment(rawText: string): string {
  const parts: string[] = []
  let lastIndex = 0

  for (const match of rawText.matchAll(MARKDOWN_LINK_PATTERN)) {
    const matchStart = match.index
    if (matchStart > lastIndex) {
      parts.push(applyInlineStyles(escapeTelegramHtml(rawText.slice(lastIndex, matchStart))))
    }
    const label = match[LINK_LABEL_GROUP]
    const rawHref = match[LINK_HREF_GROUP]
    if (label !== undefined && rawHref !== undefined && isSafeTelegramHref(rawHref)) {
      parts.push(
        `<a href="${escapeTelegramHtml(rawHref)}">${applyInlineStyles(escapeTelegramHtml(label))}</a>`,
      )
    } else {
      parts.push(applyInlineStyles(escapeTelegramHtml(match[0])))
    }
    lastIndex = matchStart + match[0].length
  }

  if (lastIndex < rawText.length) {
    parts.push(applyInlineStyles(escapeTelegramHtml(rawText.slice(lastIndex))))
  }
  return parts.join('')
}

function formatCodeMatch(
  language: string | undefined,
  fencedBody: string | undefined,
  inlineBody: string | undefined,
): string {
  if (fencedBody !== undefined) {
    const escapedCode = escapeTelegramHtml(fencedBody)
    if (language !== undefined && language.length > 0) {
      return `<pre><code class="language-${escapeTelegramHtml(language)}">${escapedCode}</code></pre>`
    }
    return `<pre><code>${escapedCode}</code></pre>`
  }
  return `<code>${escapeTelegramHtml(inlineBody ?? '')}</code>`
}

/**
 * Safely convert a Markdown string into Telegram-compatible HTML while escaping all
 * raw HTML tags and blocking unsafe link schemes (`javascript:`, `data:`, etc.).
 *
 * @param markdown - Raw Markdown content.
 * @returns Sanitized Telegram HTML string.
 */
export function renderMarkdownToTelegramHtml(markdown: string): string {
  const output: string[] = []
  let lastIndex = 0

  for (const match of markdown.matchAll(FENCED_OR_INLINE_CODE_PATTERN)) {
    const matchStart = match.index
    if (matchStart > lastIndex) {
      output.push(formatInlineMarkdownSegment(markdown.slice(lastIndex, matchStart)))
    }
    output.push(
      formatCodeMatch(match[FENCED_LANG_GROUP], match[FENCED_BODY_GROUP], match[INLINE_CODE_GROUP]),
    )
    lastIndex = matchStart + match[0].length
  }

  if (lastIndex < markdown.length) {
    output.push(formatInlineMarkdownSegment(markdown.slice(lastIndex)))
  }
  return output.join('')
}

function isHighSurrogateCodeUnit(codeUnit: number): boolean {
  return codeUnit >= HIGH_SURROGATE_MIN && codeUnit <= HIGH_SURROGATE_MAX
}

function resolveSliceEnd(text: string, cursor: number, maxLength: number): number {
  let end = Math.min(text.length, cursor + maxLength)
  if (end >= text.length) return end

  const preferredFloor = cursor + Math.floor(maxLength / HALF_DIVISOR)
  const lastNewline = text.lastIndexOf('\n', end - 1)
  if (lastNewline >= preferredFloor) {
    return lastNewline + 1
  }
  if (end > cursor + 1 && isHighSurrogateCodeUnit(text.charCodeAt(end - 1))) {
    end -= 1
  }
  return end
}

/**
 * Split plain text into chunks bounded by `maxLength` (defaulting to Telegram's
 * 4096-character message limit), preferring newline boundaries and never splitting
 * UTF-16 surrogate pairs.
 *
 * @param text - Plain text string to partition.
 * @param maxLength - Maximum characters per chunk (defaults to `4096`).
 * @returns Ordered non-empty text chunks (returns `['']` for empty input).
 */
export function splitTelegramText(text: string, maxLength = TELEGRAM_MAX_TEXT_LENGTH): string[] {
  const effectiveMax = Math.max(1, Math.floor(maxLength))
  if (text.length <= effectiveMax) return [text]

  const chunks: string[] = []
  let cursor = 0
  while (cursor < text.length) {
    const end = resolveSliceEnd(text, cursor, effectiveMax)
    chunks.push(text.slice(cursor, end))
    cursor = end
  }
  return chunks
}

function resolveButtonLabel(element: Element<'button'>): string {
  const childText = h.toPlainText(element.children).trim()
  const candidate = element.attrs.label ?? element.attrs.text ?? childText
  const trimmed = candidate.trim()
  return trimmed.length > 0 ? trimmed : element.attrs.id
}

function mapSingleButton(
  element: Element<'button'>,
  encodeCallbackData: (actionId: string) => string,
): TelegramInlineKeyboardButton {
  const text = resolveButtonLabel(element)
  if (
    element.attrs.type === 'link' &&
    element.attrs.href !== undefined &&
    isSafeTelegramHref(element.attrs.href)
  ) {
    return { text, url: element.attrs.href }
  }
  return { text, callback_data: encodeCallbackData(element.attrs.id) }
}

/**
 * Convert normalized `Element<'button'>` nodes into a Telegram `InlineKeyboardMarkup`
 * grouped into rows of at most {@link TELEGRAM_MAX_BUTTONS_PER_ROW} buttons.
 *
 * @param buttons - Outbound `button` elements.
 * @param encodeCallbackData - Callback data encoder bounding payloads to 64 UTF-8 bytes.
 * @returns `InlineKeyboardMarkup` payload, or `undefined` when `buttons` is empty.
 */
export function buildTelegramInlineKeyboard(
  buttons: readonly Element<'button'>[],
  encodeCallbackData: (actionId: string) => string = (actionId) => actionId,
): TelegramInlineKeyboardMarkup | undefined {
  if (buttons.length === 0) return undefined

  const rows: TelegramInlineKeyboardButton[][] = []
  let currentRow: TelegramInlineKeyboardButton[] = []
  for (const button of buttons) {
    currentRow.push(mapSingleButton(button, encodeCallbackData))
    if (currentRow.length >= TELEGRAM_MAX_BUTTONS_PER_ROW) {
      rows.push(currentRow)
      currentRow = []
    }
  }
  if (currentRow.length > 0) {
    rows.push(currentRow)
  }
  return { inline_keyboard: rows }
}

/**
 * Validate a Telegram bot command name against Telegram's strict `^[a-z0-9_]{1,32}$` rule.
 *
 * @param commandName - Candidate command identifier (without leading `/`).
 * @returns `true` when `commandName` is valid for Telegram `setMyCommands`.
 */
export function isTelegramCommandNameValid(commandName: string): boolean {
  return TELEGRAM_COMMAND_NAME_PATTERN.test(commandName)
}

function isCommandDescriptionValid(description: string): boolean {
  return (
    description.length >= TELEGRAM_MIN_COMMAND_DESCRIPTION_LENGTH &&
    description.length <= TELEGRAM_MAX_COMMAND_DESCRIPTION_LENGTH
  )
}

/**
 * Filter and validate candidate slash commands against Telegram's strict `setMyCommands`
 * constraints (`^[a-z0-9_]{1,32}$`, description length 1-256, unique names, max 100 entries).
 *
 * @param commands - Candidate command descriptors.
 * @returns Frozen `{ synced, skipped }` breakdown ready to submit to `setMyCommands`.
 */
export function filterTelegramCommands(
  commands: readonly TelegramCommandInput[],
): TelegramSyncCommandsResult {
  const synced: TelegramBotCommand[] = []
  const skipped: TelegramSkippedCommand[] = []
  const seenNames = new Set<string>()

  for (const entry of commands) {
    const rawName = (entry.command ?? entry.name ?? '').trim()
    const description = entry.description.trim()
    if (!isTelegramCommandNameValid(rawName)) {
      skipped.push(Object.freeze({ rawName, reason: TelegramCommandSkipReason.INVALID_NAME }))
      continue
    }
    if (seenNames.has(rawName)) {
      skipped.push(Object.freeze({ rawName, reason: TelegramCommandSkipReason.DUPLICATE_NAME }))
      continue
    }
    if (!isCommandDescriptionValid(description)) {
      skipped.push(
        Object.freeze({ rawName, reason: TelegramCommandSkipReason.INVALID_DESCRIPTION }),
      )
      continue
    }
    if (synced.length >= TELEGRAM_MAX_COMMANDS) {
      skipped.push(Object.freeze({ rawName, reason: TelegramCommandSkipReason.LIMIT_EXCEEDED }))
      continue
    }
    seenNames.add(rawName)
    synced.push(Object.freeze({ command: rawName, description }))
  }

  return Object.freeze({
    synced: Object.freeze(synced),
    skipped: Object.freeze(skipped),
  })
}
