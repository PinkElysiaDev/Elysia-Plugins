/**
 * Text sanitizer and punctuation-aware sentence splitter for `@elysia-ai/plugin-tts`.
 *
 * Strips fenced code blocks, Markdown markup, raw URLs, Unicode emojis, symbol-only
 * kaomoji, and control/format characters, enforces `maxTextLength` without breaking
 * UTF-16 surrogate pairs, and splits text into short natural sentences for parallel
 * prefetch synthesis.
 */

import { DEFAULT_MAX_TEXT_LENGTH } from './config.ts'

/** Default maximum code-point length of a single emitted TTS sentence chunk. */
export const DEFAULT_MAX_SENTENCE_LENGTH = 80

const FENCED_CODE_BLOCK_PATTERN = /```[\s\S]*?```/g
const MARKDOWN_IMAGE_PATTERN = /!\[[^\]]*\]\([^)]*\)/g
const MARKDOWN_LINK_PATTERN = /\[([^\]]+)\]\((?:https?:\/\/|www\.)[^)]*\)/gi
const RAW_URL_PATTERN = /\b(?:https?:\/\/|ftp:\/\/|www\.)[^\s<>()[\]{}"']+/gi
const MARKDOWN_HEADING_OR_QUOTE_PATTERN = /^[ \t]*(?:#{1,6}[ \t]+|>[ \t]*|[-*+][ \t]+)/gm
const MARKDOWN_INLINE_EMPHASIS_PATTERN = /[*_~`]+/g
const EMOJI_AND_VARIATION_PATTERN = /\p{Extended_Pictographic}|\u200D|\uFE0E|\uFE0F/gu
const SYMBOL_KAOMOJI_PATTERN = /[（(][^()（）\p{L}\p{N}\s]{2,}[^()（）\p{L}\p{N}]*[)）]/gu
const BOX_AND_MISC_SYMBOL_PATTERN = /[\u2500-\u257F\u2600-\u27BF]/g
const ASCII_EMOTICON_PATTERN = /(?:^|\s)[:;8=][-^]?[)D(P/\\|](?=\s|$)/g
const CRLF_PATTERN = /\r\n?/g
const NON_NEWLINE_CONTROL_PATTERN = /[\p{Cc}\p{Cf}]+/gu
const HORIZONTAL_WHITESPACE_PATTERN = /[ \t\f\v\u3000]+/g
const MULTI_NEWLINE_PATTERN = /\n{2,}/g
const SPEAKABLE_CONTENT_PATTERN = /[\p{L}\p{N}]/u
const ASCII_DIGIT_PATTERN = /[0-9]/

const STRONG_TERMINATORS = new Set(['。', '！', '？', '…', '；', '!', '?', ';'])
const SECONDARY_DELIMITERS = new Set(['，', ',', '、', '：', ':', '—', '–', ' '])
const CLOSING_PUNCTUATION = new Set(['”', '」', '』', '’', '"', "'", ')', '）', ']', '】', '》'])
const ASCII_PERIOD = '.'
const NEWLINE_CHAR = '\n'

/**
 * Options controlling {@link splitTtsSentences}.
 */
export interface SplitTtsSentencesOptions {
  /** Maximum sanitized input length in Unicode code points (defaults to `400`). */
  readonly maxTextLength?: number
  /** Maximum length of each emitted sentence segment in Unicode code points (defaults to `80`). */
  readonly maxSentenceLength?: number
}

function stripNonNewlineControlChars(text: string): string {
  return text
    .split(NEWLINE_CHAR)
    .map((line) => line.replace(NON_NEWLINE_CONTROL_PATTERN, '').trim())
    .join(NEWLINE_CHAR)
}

function truncateCodePoints(text: string, maxLength: number): string {
  const codePoints = Array.from(text)
  if (codePoints.length <= maxLength) return text
  return codePoints.slice(0, maxLength).join('').trim()
}

function hasSpeakableContent(segment: string): boolean {
  return SPEAKABLE_CONTENT_PATTERN.test(segment)
}

function isSentenceTerminator(chars: readonly string[], index: number): boolean {
  const current = chars[index]
  if (current === undefined) return false
  if (STRONG_TERMINATORS.has(current)) return true
  if (current !== ASCII_PERIOD) return false
  const prev = chars[index - 1] ?? ''
  const next = chars[index + 1] ?? ''
  return !(ASCII_DIGIT_PATTERN.test(prev) && ASCII_DIGIT_PATTERN.test(next))
}

function consumeTrailingPunctuation(chars: readonly string[], startIndex: number): number {
  let cursor = startIndex
  while (cursor < chars.length) {
    const token = chars[cursor]
    if (
      token === undefined ||
      (!STRONG_TERMINATORS.has(token) && token !== ASCII_PERIOD && !CLOSING_PUNCTUATION.has(token))
    ) {
      break
    }
    cursor += 1
  }
  return cursor
}

function splitParagraphOnStrongPunctuation(paragraph: string): readonly string[] {
  const chars = Array.from(paragraph)
  const sentences: string[] = []
  let segmentStart = 0
  let index = 0

  while (index < chars.length) {
    if (!isSentenceTerminator(chars, index)) {
      index += 1
      continue
    }
    const endIndex = consumeTrailingPunctuation(chars, index + 1)
    const slice = chars.slice(segmentStart, endIndex).join('').trim()
    if (slice.length > 0) sentences.push(slice)
    segmentStart = endIndex
    index = endIndex
  }

  if (segmentStart < chars.length) {
    const tail = chars.slice(segmentStart).join('').trim()
    if (tail.length > 0) sentences.push(tail)
  }
  return sentences
}

function findSecondarySplitIndex(
  chars: readonly string[],
  start: number,
  maxEnd: number,
): number | null {
  for (let cursor = maxEnd - 1; cursor > start; cursor -= 1) {
    const char = chars[cursor]
    if (char !== undefined && SECONDARY_DELIMITERS.has(char)) {
      return cursor + 1
    }
  }
  return null
}

function splitOverlongSentence(sentence: string, maxSentenceLength: number): readonly string[] {
  const chars = Array.from(sentence)
  if (chars.length <= maxSentenceLength) return [sentence]

  const chunks: string[] = []
  let cursor = 0
  while (cursor < chars.length) {
    const remaining = chars.length - cursor
    if (remaining <= maxSentenceLength) {
      const tail = chars.slice(cursor).join('').trim()
      if (tail.length > 0) chunks.push(tail)
      break
    }
    const hardEnd = cursor + maxSentenceLength
    const splitEnd = findSecondarySplitIndex(chars, cursor, hardEnd) ?? hardEnd
    const chunk = chars.slice(cursor, splitEnd).join('').trim()
    if (chunk.length > 0) chunks.push(chunk)
    cursor = splitEnd
  }
  return chunks
}

/**
 * Sanitize raw input text for speech synthesis.
 *
 * Removes fenced code blocks, Markdown images/links/formatting, raw URLs, emojis,
 * symbol-only kaomoji, and invisible control characters, then enforces `maxTextLength`
 * at clean Unicode code-point boundaries.
 *
 * @param rawText - Untrusted or Markdown-formatted input text.
 * @param maxTextLength - Maximum retained code-point length (defaults to `400`).
 * @returns Clean speakable text (empty string when nothing speakable remains).
 */
export function sanitizeTtsText(
  rawText: string,
  maxTextLength: number = DEFAULT_MAX_TEXT_LENGTH,
): string {
  const normalized = rawText
    .replace(CRLF_PATTERN, NEWLINE_CHAR)
    .replace(FENCED_CODE_BLOCK_PATTERN, ' ')
    .replace(MARKDOWN_IMAGE_PATTERN, ' ')
    .replace(MARKDOWN_LINK_PATTERN, '$1')
    .replace(RAW_URL_PATTERN, ' ')
    .replace(MARKDOWN_HEADING_OR_QUOTE_PATTERN, '')
    .replace(MARKDOWN_INLINE_EMPHASIS_PATTERN, '')
    .replace(EMOJI_AND_VARIATION_PATTERN, ' ')
    .replace(SYMBOL_KAOMOJI_PATTERN, ' ')
    .replace(BOX_AND_MISC_SYMBOL_PATTERN, ' ')
    .replace(ASCII_EMOTICON_PATTERN, ' ')

  const collapsed = stripNonNewlineControlChars(normalized)
    .replace(HORIZONTAL_WHITESPACE_PATTERN, ' ')
    .replace(MULTI_NEWLINE_PATTERN, NEWLINE_CHAR)
    .trim()

  const truncated = truncateCodePoints(collapsed, Math.max(1, Math.floor(maxTextLength)))
  return hasSpeakableContent(truncated) ? truncated : ''
}

function appendParagraphSentences(
  paragraph: string,
  maxSentenceLength: number,
  target: string[],
): void {
  const trimmedParagraph = paragraph.trim()
  if (trimmedParagraph.length === 0) return
  for (const sentence of splitParagraphOnStrongPunctuation(trimmedParagraph)) {
    for (const chunk of splitOverlongSentence(sentence, maxSentenceLength)) {
      if (hasSpeakableContent(chunk)) target.push(chunk)
    }
  }
}

/**
 * Sanitize and split raw text into ordered short sentences ready for parallel TTS prefetch.
 *
 * @param rawText - Input text to sanitize and segment.
 * @param options - Optional text length and per-sentence length ceilings.
 * @returns Frozen ordered list of speakable non-empty sentences.
 */
export function splitTtsSentences(
  rawText: string,
  options?: SplitTtsSentencesOptions,
): readonly string[] {
  const maxTextLength = options?.maxTextLength ?? DEFAULT_MAX_TEXT_LENGTH
  const maxSentenceLength = Math.max(
    1,
    Math.floor(options?.maxSentenceLength ?? DEFAULT_MAX_SENTENCE_LENGTH),
  )

  const sanitized = sanitizeTtsText(rawText, maxTextLength)
  if (sanitized.length === 0) return Object.freeze([])

  const result: string[] = []
  for (const paragraph of sanitized.split(NEWLINE_CHAR)) {
    appendParagraphSentences(paragraph, maxSentenceLength, result)
  }
  return Object.freeze(result)
}
