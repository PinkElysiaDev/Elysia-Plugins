/**
 * Lark/Feishu Interactive Card v2 JSON compiler (`buildLarkInteractiveCard`) and
 * card-action callback response builder (`buildLarkCardActionResponse`).
 */

import { type Element, ElementType, h } from '@elysia-ai/protocol'
import { isSafeHttpUrl, LARK_PLATFORM } from './config.ts'
import {
  escapeLarkAtDisplayName,
  isSafeLarkAtUserId,
  neutralizeLarkAtTags,
} from './elements-codec.ts'

const CARD_SCHEMA_VERSION = '2.0'
const LARK_IMAGE_URI_PREFIX = 'lark:image:'
const LARK_BUTTON_ACTION_ID_KEY = 'elysia_action_id'
const LARK_BUTTON_TYPE_KEY = 'elysia_button_type'
const LARK_BUTTON_TEXT_KEY = 'elysia_button_text'
const DEFAULT_CARD_TEMPLATE = 'blue'
const SUPPORTED_HEADER_TEMPLATES: ReadonlySet<string> = new Set([
  'blue',
  'wathet',
  'turquoise',
  'green',
  'yellow',
  'orange',
  'red',
  'carmine',
  'violet',
  'purple',
  'indigo',
  'grey',
  'default',
])

/** Supported Lark card button visual styles. */
export type LarkCardButtonStyle = 'primary' | 'danger' | 'default'

/** Single interactive button compiled inside a Lark card `action` module. */
export interface LarkCardButton {
  readonly tag: 'button'
  readonly text: { readonly tag: 'plain_text'; readonly content: string }
  readonly type: LarkCardButtonStyle
  readonly disabled?: boolean
  readonly url?: string
  readonly value?: Readonly<Record<string, unknown>>
}

/** Supported element variants inside a Lark Interactive Card v2 `body.elements` array. */
export type LarkCardBodyElement =
  | { readonly tag: 'markdown'; readonly content: string }
  | { readonly tag: 'action'; readonly actions: readonly LarkCardButton[] }
  | {
      readonly tag: 'img'
      readonly img_key: string
      readonly alt: { readonly tag: 'plain_text'; readonly content: string }
    }

/** Optional title header block of a Lark Interactive Card v2 payload. */
export interface LarkCardHeader {
  readonly title: { readonly tag: 'plain_text'; readonly content: string }
  readonly subtitle?: { readonly tag: 'plain_text'; readonly content: string }
  readonly template: string
}

/** Complete Feishu/Lark Interactive Card v2 JSON object suitable for `POST` and `PATCH`. */
export interface LarkInteractiveCard {
  readonly schema: '2.0'
  readonly config: {
    readonly wide_screen_mode: true
    readonly update_multi: true
  }
  readonly header?: LarkCardHeader
  readonly body: {
    readonly elements: readonly LarkCardBodyElement[]
  }
}

/** Immediate HTTP/WS response payload returned to Lark for `card.action.trigger` callbacks. */
export interface LarkCardActionCallbackResponse {
  readonly toast?: {
    readonly type: 'info' | 'success' | 'warning' | 'error'
    readonly content: string
  }
  readonly card?: {
    readonly type: 'raw'
    readonly data: LarkInteractiveCard | Readonly<Record<string, unknown>>
  }
}

/** Options accepted by {@link buildLarkCardActionResponse}. */
export interface BuildLarkCardActionResponseOptions {
  /** Optional toast notification displayed immediately in the Lark client. */
  readonly toastText?: string
  /** Optional toast severity level (defaults to `'info'`). */
  readonly toastType?: 'info' | 'success' | 'warning' | 'error'
  /** Optional updated card payload replacing the clicked card immediately. */
  readonly updatedCard?: LarkInteractiveCard | Readonly<Record<string, unknown>>
}

interface CardBuildState {
  header: LarkCardHeader | undefined
  readonly bodyElements: LarkCardBodyElement[]
  readonly inlineBuffer: string[]
  readonly untrustedInlineBuffer: string[]
  readonly buttonBuffer: LarkCardButton[]
}

function mapButtonStyle(style: Element<'button'>['attrs']['style']): LarkCardButtonStyle {
  if (style === 'primary') return 'primary'
  if (style === 'danger') return 'danger'
  return 'default'
}

function resolveHeaderTemplate(color: string | undefined): string {
  if (color === undefined) return DEFAULT_CARD_TEMPLATE
  const normalized = color.trim().toLowerCase()
  return SUPPORTED_HEADER_TEMPLATES.has(normalized) ? normalized : DEFAULT_CARD_TEMPLATE
}

function compileButtonElement(element: Element<'button'>): LarkCardButton {
  const childLabel = h.toPlainText(element.children).trim()
  const label = element.attrs.label ?? (childLabel.length > 0 ? childLabel : element.attrs.id)
  const isSafeLinkButton =
    element.attrs.type === 'link' &&
    element.attrs.href !== undefined &&
    isSafeHttpUrl(element.attrs.href)

  if (isSafeLinkButton) {
    return {
      tag: 'button',
      text: { tag: 'plain_text', content: label },
      type: mapButtonStyle(element.attrs.style),
      ...(element.attrs.disabled === true ? { disabled: true } : {}),
      url: element.attrs.href,
    }
  }

  return {
    tag: 'button',
    text: { tag: 'plain_text', content: label },
    type: mapButtonStyle(element.attrs.style),
    ...(element.attrs.disabled === true ? { disabled: true } : {}),
    value: {
      [LARK_BUTTON_ACTION_ID_KEY]: element.attrs.id,
      [LARK_BUTTON_TYPE_KEY]: element.attrs.type,
      ...(element.attrs.text !== undefined ? { [LARK_BUTTON_TEXT_KEY]: element.attrs.text } : {}),
    },
  }
}

function flushUntrustedInlineBuffer(state: CardBuildState): void {
  if (state.untrustedInlineBuffer.length === 0) return
  state.inlineBuffer.push(neutralizeLarkAtTags(state.untrustedInlineBuffer.join('')))
  state.untrustedInlineBuffer.length = 0
}

function flushInlineBuffer(state: CardBuildState): void {
  flushUntrustedInlineBuffer(state)
  if (state.inlineBuffer.length === 0) return
  const content = state.inlineBuffer.join('').trim()
  state.inlineBuffer.length = 0
  if (content.length > 0) {
    state.bodyElements.push({ tag: 'markdown', content })
  }
}

function flushButtonBuffer(state: CardBuildState): void {
  if (state.buttonBuffer.length === 0) return
  state.bodyElements.push({ tag: 'action', actions: [...state.buttonBuffer] })
  state.buttonBuffer.length = 0
}

function appendMentionInline(state: CardBuildState, element: Element<'at'>): void {
  if (element.attrs.type === 'all') {
    flushUntrustedInlineBuffer(state)
    state.inlineBuffer.push('<at id=all></at>')
    return
  }
  const candidateId = element.attrs.id
  if (candidateId !== undefined && isSafeLarkAtUserId(candidateId)) {
    flushUntrustedInlineBuffer(state)
    state.inlineBuffer.push(`<at id=${candidateId}></at>`)
    return
  }
  const fallbackLabel = element.attrs.name ?? candidateId
  if (fallbackLabel !== undefined && fallbackLabel.length > 0) {
    state.untrustedInlineBuffer.push(`@${escapeLarkAtDisplayName(fallbackLabel)}`)
  }
}

function appendImageElement(state: CardBuildState, element: Element<'image'>): void {
  const src = element.attrs.src
  if (src.startsWith(LARK_IMAGE_URI_PREFIX)) {
    flushInlineBuffer(state)
    flushButtonBuffer(state)
    const imgKey = src.slice(LARK_IMAGE_URI_PREFIX.length)
    state.bodyElements.push({
      tag: 'img',
      img_key: imgKey,
      alt: { tag: 'plain_text', content: element.attrs.alt ?? '' },
    })
    return
  }
  const altLabel = element.attrs.alt ?? 'image'
  state.untrustedInlineBuffer.push(isSafeHttpUrl(src) ? `[${altLabel}](${src})` : `[${altLabel}]`)
}

function appendCardContainer(state: CardBuildState, element: Element<'card'>): void {
  flushInlineBuffer(state)
  flushButtonBuffer(state)
  if (state.header === undefined && element.attrs.title !== undefined) {
    state.header = {
      title: { tag: 'plain_text', content: element.attrs.title },
      ...(element.attrs.subtitle !== undefined
        ? { subtitle: { tag: 'plain_text', content: element.attrs.subtitle } }
        : {}),
      template: resolveHeaderTemplate(element.attrs.color),
    }
  } else if (element.attrs.title !== undefined) {
    state.untrustedInlineBuffer.push(`**${element.attrs.title}**\n`)
  }
  for (const child of element.children) {
    appendElementToCardState(state, child)
  }
  flushInlineBuffer(state)
  flushButtonBuffer(state)
  if (element.attrs.footer !== undefined && element.attrs.footer.length > 0) {
    state.bodyElements.push({
      tag: 'markdown',
      content: `*${neutralizeLarkAtTags(element.attrs.footer)}*`,
    })
  }
}

function appendElementToCardState(state: CardBuildState, element: Element): void {
  if (element.type === ElementType.BUTTON) {
    flushInlineBuffer(state)
    state.buttonBuffer.push(compileButtonElement(element as Element<'button'>))
    return
  }
  flushButtonBuffer(state)

  switch (element.type) {
    case ElementType.TEXT:
      state.untrustedInlineBuffer.push((element as Element<'text'>).attrs.content)
      return
    case ElementType.MARKDOWN:
      state.untrustedInlineBuffer.push((element as Element<'markdown'>).attrs.content)
      return
    case ElementType.AT:
      appendMentionInline(state, element as Element<'at'>)
      return
    case ElementType.SHARP: {
      const sharp = element as Element<'sharp'>
      state.untrustedInlineBuffer.push(`#${sharp.attrs.name ?? sharp.attrs.id}`)
      return
    }
    case ElementType.IMAGE:
      appendImageElement(state, element as Element<'image'>)
      return
    case ElementType.CARD:
      appendCardContainer(state, element as Element<'card'>)
      return
    case ElementType.FILE: {
      const file = element as Element<'file'>
      const rendered = isSafeHttpUrl(file.attrs.src)
        ? `[${file.attrs.filename}](${file.attrs.src})`
        : `[${file.attrs.filename}]`
      state.untrustedInlineBuffer.push(rendered)
      return
    }
    case ElementType.RAW: {
      const raw = element as Element<'raw'>
      if (raw.attrs.fallbackText !== undefined) {
        state.untrustedInlineBuffer.push(raw.attrs.fallbackText)
      }
      return
    }
    default:
      return
  }
}

function extractRawLarkCardOverride(
  elements: readonly Element[],
): Readonly<Record<string, unknown>> | null {
  if (elements.length !== 1) return null
  const first = elements[0]
  if (first === undefined || first.type !== ElementType.RAW) return null
  const raw = first as Element<'raw'>
  if (raw.attrs.platform !== LARK_PLATFORM) return null
  const payload = raw.attrs.payload
  if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) return null
  return payload as Readonly<Record<string, unknown>>
}

/**
 * Determine whether an element sequence contains rich interactive nodes requiring
 * a Lark Interactive Card (`button`, `card`, `markdown`, or Lark `raw` card).
 *
 * @param elements - Normalized outbound elements.
 * @returns `true` when interactive card encoding is required.
 */
export function hasLarkInteractiveElements(elements: readonly Element[]): boolean {
  return elements.some(
    (element) =>
      element.type === ElementType.BUTTON ||
      element.type === ElementType.CARD ||
      element.type === ElementType.MARKDOWN ||
      (element.type === ElementType.RAW &&
        (element as Element<'raw'>).attrs.platform === LARK_PLATFORM),
  )
}

/**
 * Compile normalized Elysia `Element[]` into a Feishu/Lark Interactive Card v2 JSON
 * payload (with `config.update_multi: true` for in-place `PATCH` streaming updates).
 *
 * @param elements - Normalized outbound AST elements.
 * @returns Serializable {@link LarkInteractiveCard} (or raw Lark card override).
 */
export function buildLarkInteractiveCard(
  elements: readonly Element[],
): LarkInteractiveCard | Readonly<Record<string, unknown>> {
  const rawOverride = extractRawLarkCardOverride(elements)
  if (rawOverride !== null) return rawOverride

  const state: CardBuildState = {
    header: undefined,
    bodyElements: [],
    inlineBuffer: [],
    untrustedInlineBuffer: [],
    buttonBuffer: [],
  }
  for (const element of elements) {
    appendElementToCardState(state, element)
  }
  flushInlineBuffer(state)
  flushButtonBuffer(state)

  if (state.bodyElements.length === 0) {
    state.bodyElements.push({ tag: 'markdown', content: ' ' })
  }

  return {
    schema: CARD_SCHEMA_VERSION,
    config: { wide_screen_mode: true, update_multi: true },
    ...(state.header !== undefined ? { header: state.header } : {}),
    body: { elements: state.bodyElements },
  }
}

/**
 * Build a synchronous Feishu/Lark `card.action.trigger` callback response payload
 * carrying an optional toast and/or immediate replacement card JSON.
 *
 * @param options - Optional toast message and replacement interactive card.
 * @returns Serializable {@link LarkCardActionCallbackResponse}.
 */
export function buildLarkCardActionResponse(
  options: BuildLarkCardActionResponseOptions = {},
): LarkCardActionCallbackResponse {
  return {
    ...(options.toastText !== undefined
      ? { toast: { type: options.toastType ?? 'info', content: options.toastText } }
      : {}),
    ...(options.updatedCard !== undefined
      ? { card: { type: 'raw', data: options.updatedCard } }
      : {}),
  }
}
