/**
 * Outbound {@link MessageEncoder} for QQ Open Platform covering all 12 `ElementType`
 * variants, native Markdown + 5-per-row inline keyboards, inline `data:image/*` material
 * upload & recycling, 3-phase COS chunked uploads, `preferBase64Image`, `preferActiveDirectImage`,
 * Guild/DMS `FormData` `file_image` uploads, passive `msg_id`/`msg_seq`, and single-retry recovery.
 */

import {
  type Bot,
  type ChannelTarget,
  type Element,
  ElementType,
  h,
  MessageEncoder,
  type SendOptions,
  serializeChannelTargetKey,
} from '@elysia-ai/protocol'
import { type QQApiClient, QQApiError, type QQUploadFileParams } from './api-client.ts'
import { type ParsedQQTarget, parseQQChannelId } from './channel-codec.ts'
import { QQ_PLATFORM, type QQConfig } from './config.ts'
import { probeImageMetadata } from './image-probe.ts'
import type { MessageReferenceCache, PassiveReplyTracker } from './state-caches.ts'
import {
  type QQArkBody,
  type QQCardBody,
  type QQKeyboardBody,
  type QQKeyboardButton,
  type QQKeyboardRow,
  type QQMarkdownBody,
  QQMediaFileType,
  type QQMessageSendResponse,
  QQMessageType,
  type QQOutboundV1Message,
  type QQOutboundV2Message,
  type QQPassiveReplyToken,
  type QQUploadFileResponse,
} from './types.ts'

const MAX_BUTTONS_PER_ROW = 5
const MEBIBYTE = 1024 * 1024
const INITIAL_PASSIVE_MSG_SEQ = 1
const NO_KEYBOARD_TARGET_INDEX = -1
const ERR_CODE_MSG_SEQ_DUPLICATE = 40054005
const ERR_CODE_EXPIRED_PASSIVE_REPLY = 40034005
const ERR_CODE_ACTIVE_IMAGE_DENIED_A = 40034102
const ERR_CODE_ACTIVE_IMAGE_DENIED_B = 22009
const QQ_BUTTON_STYLE_GRAY = 0
const QQ_BUTTON_STYLE_BLUE = 1
const QQ_BUTTON_ACTION_LINK = 0
const QQ_BUTTON_ACTION_COMMAND = 2
const QQ_BUTTON_PERMISSION_EVERYONE = 2
const HTTP_URL_PREFIX = 'http://'
const HTTPS_URL_PREFIX = 'https://'
const DATA_URI_PREFIX = 'data:'
const INTERNAL_MEDIA_URI_PREFIX = 'internal:media/'
const AT_EVERYONE_MENTION = '@everyone'
const EMPTY_MARKDOWN_PLACEHOLDER = ' '
const FORM_FIELD_CONTENT = 'content'
const FORM_FIELD_MSG_ID = 'msg_id'
const FORM_FIELD_EVENT_ID = 'event_id'
const FORM_FIELD_MESSAGE_REFERENCE = 'message_reference'
const FORM_FIELD_FILE_IMAGE = 'file_image'
const INLINE_DATA_IMAGE_PATTERN =
  /!\[([^\]]*)\]\((data:image\/[a-zA-Z0-9.+-]+;base64,[A-Za-z0-9+/=\s]+)\)/g

/** Narrow host contract required by {@link QQMessageEncoder}. */
export interface QQEncoderHost {
  readonly config: QQConfig
  readonly apiClient: QQApiClient
  readonly passiveTracker: PassiveReplyTracker
  readonly refCache: MessageReferenceCache
}

type QQOutboundV2Target = Extract<ParsedQQTarget, { readonly kind: 'group' | 'c2c' }>
type QQOutboundV1Target = Extract<ParsedQQTarget, { readonly kind: 'guild-channel' | 'guild-dms' }>

interface PendingMediaItem {
  readonly fileType: QQMediaFileType
  readonly src: string
  readonly filename?: string
  readonly mime?: string
}

type V2Segment =
  | { readonly kind: 'text'; readonly content: string; readonly shouldUseMarkdown: boolean }
  | { readonly kind: 'card'; readonly card: QQCardBody }
  | { readonly kind: 'media'; readonly mediaItem: PendingMediaItem }

interface RawOverridePayload {
  readonly ark?: QQArkBody
  readonly markdown?: QQMarkdownBody
  readonly keyboard?: QQKeyboardBody
  readonly card?: QQCardBody
  readonly content?: string
  readonly msg_type?: QQMessageType
  readonly [key: string]: unknown
}

function isRemoteHttpUrl(src: string): boolean {
  return src.startsWith(HTTPS_URL_PREFIX) || src.startsWith(HTTP_URL_PREFIX)
}

function isDataUri(src: string): boolean {
  return src.startsWith(DATA_URI_PREFIX)
}

function isInternalMediaUri(src: string): boolean {
  return src.startsWith(INTERNAL_MEDIA_URI_PREFIX)
}

function isV2ParsedTarget(target: ParsedQQTarget): target is QQOutboundV2Target {
  return target.kind === 'group' || target.kind === 'c2c'
}

function isActiveImageFallbackError(error: unknown): boolean {
  if (!(error instanceof QQApiError)) return false
  return (
    error.errCode === ERR_CODE_ACTIVE_IMAGE_DENIED_A ||
    error.errCode === ERR_CODE_ACTIVE_IMAGE_DENIED_B
  )
}

function hasV1PayloadContent(body: QQOutboundV1Message): boolean {
  return (
    body.content !== undefined ||
    body.markdown !== undefined ||
    body.image !== undefined ||
    body.ark !== undefined ||
    body.embed !== undefined ||
    body.keyboard !== undefined
  )
}

function packButtonsIntoRows(buttons: readonly QQKeyboardButton[]): readonly QQKeyboardRow[] {
  const rows: QQKeyboardRow[] = []
  for (let index = 0; index < buttons.length; index += MAX_BUTTONS_PER_ROW) {
    rows.push({ buttons: buttons.slice(index, index + MAX_BUTTONS_PER_ROW) })
  }
  return rows
}

function buildQQKeyboardButton(element: Element<'button'>): QQKeyboardButton {
  const label = element.attrs.label ?? (h.toPlainText(element.children).trim() || element.attrs.id)
  const isLink = element.attrs.type === 'link'
  const style: 0 | 1 =
    element.attrs.style === 'primary' ? QQ_BUTTON_STYLE_BLUE : QQ_BUTTON_STYLE_GRAY
  return {
    id: element.attrs.id,
    render_data: {
      label,
      visited_label: label,
      style,
    },
    action: {
      type: isLink ? QQ_BUTTON_ACTION_LINK : QQ_BUTTON_ACTION_COMMAND,
      permission: { type: QQ_BUTTON_PERMISSION_EVERYONE },
      data: isLink ? (element.attrs.href ?? '') : (element.attrs.text ?? element.attrs.id),
      ...(isLink ? {} : { enter: true }),
    },
  }
}

function findLastV2KeyboardTargetIndex(segments: readonly V2Segment[]): number {
  for (let index = segments.length - 1; index >= 0; index -= 1) {
    const segment = segments[index]
    if (segment?.kind === 'text' || segment?.kind === 'card') {
      return index
    }
  }
  return NO_KEYBOARD_TARGET_INDEX
}

function applyPassiveReplyFields(
  body: QQOutboundV2Message,
  passive: QQPassiveReplyToken,
  shouldAllowEventId = true,
): void {
  if (passive.msgId !== undefined) {
    body.msg_id = passive.msgId
    body.msg_seq = passive.msgSeq
    return
  }
  if (shouldAllowEventId && passive.eventId !== undefined) {
    body.event_id = passive.eventId
  }
}

/**
 * 6-stage outbound encoder translating Elysia-AI rich-message AST elements into
 * QQ Open Platform v2 (Group/C2C) or v1 (Guild/DMS) API calls.
 */
export class QQMessageEncoder extends MessageEncoder {
  private readonly host: QQEncoderHost
  private readonly parsedTarget: ParsedQQTarget
  private readonly targetKey: string
  private readonly textParts: string[] = []
  private readonly buttons: QQKeyboardButton[] = []
  private readonly mediaItems: PendingMediaItem[] = []
  private readonly v2Segments: V2Segment[] = []
  private readonly uploadedInlineImageIds: string[] = []
  private shouldUseMarkdown = false
  private hasV2Card = false
  private quoteMessageId: string | undefined
  private rawOverride: RawOverridePayload | undefined

  /**
   * Construct a {@link QQMessageEncoder} bound to a target QQ conversation.
   *
   * @param bot - Owning {@link Bot} instance.
   * @param host - QQ adapter host providing config, API client, and reply/reference caches.
   * @param target - Destination {@link ChannelTarget}.
   * @param options - Optional outbound send options.
   */
  constructor(bot: Bot, host: QQEncoderHost, target: ChannelTarget, options?: SendOptions) {
    super(bot, target, options)
    this.host = host
    this.parsedTarget = parseQQChannelId(target.channelId, target.guildId)
    this.targetKey = serializeChannelTargetKey(target)
  }

  private get isV2Surface(): boolean {
    return isV2ParsedTarget(this.parsedTarget)
  }

  protected override async visit(element: Element): Promise<void> {
    switch (element.type) {
      case ElementType.TEXT:
        this.textParts.push((element as Element<'text'>).attrs.content)
        return
      case ElementType.AT:
        this.visitAt(element as Element<'at'>)
        return
      case ElementType.SHARP:
        this.textParts.push(`<#${(element as Element<'sharp'>).attrs.id}>`)
        return
      case ElementType.QUOTE:
        this.quoteMessageId = (element as Element<'quote'>).attrs.id
        return
      case ElementType.MARKDOWN:
        this.shouldUseMarkdown = true
        this.textParts.push((element as Element<'markdown'>).attrs.content)
        return
      case ElementType.BUTTON:
        this.buttons.push(buildQQKeyboardButton(element as Element<'button'>))
        return
      case ElementType.IMAGE:
      case ElementType.VIDEO:
      case ElementType.AUDIO:
      case ElementType.FILE:
        this.visitMediaElement(element)
        return
      case ElementType.CARD:
        await this.visitCard(element as Element<'card'>)
        return
      case ElementType.RAW:
        this.visitRaw(element as Element<'raw'>)
        return
    }
  }

  protected override async flush(): Promise<void> {
    try {
      if (isV2ParsedTarget(this.parsedTarget)) {
        await this.flushV2Surface(this.parsedTarget)
      } else {
        await this.flushV1Surface(this.parsedTarget)
      }
    } finally {
      await this.recycleInlineImages()
      this.resetBuffer()
    }
  }

  private pushMediaItem(mediaItem: PendingMediaItem): void {
    this.mediaItems.push(mediaItem)
    if (this.isV2Surface) {
      this.commitCurrentV2TextSegment()
      this.v2Segments.push({ kind: 'media', mediaItem })
    }
  }

  private commitCurrentV2TextSegment(): void {
    const content = this.textParts.join('')
    const shouldUseMarkdown = this.shouldUseMarkdown
    this.textParts.length = 0
    this.shouldUseMarkdown = false
    if (content.length === 0) return
    this.v2Segments.push({ kind: 'text', content, shouldUseMarkdown })
  }

  private visitMediaElement(element: Element): void {
    switch (element.type) {
      case ElementType.IMAGE: {
        const imageElement = element as Element<'image'>
        this.pushMediaItem({
          fileType: QQMediaFileType.IMAGE,
          src: imageElement.attrs.src,
          mime: imageElement.attrs.mime,
        })
        return
      }
      case ElementType.VIDEO: {
        const videoElement = element as Element<'video'>
        this.pushMediaItem({
          fileType: QQMediaFileType.VIDEO,
          src: videoElement.attrs.src,
          mime: videoElement.attrs.mime,
        })
        return
      }
      case ElementType.AUDIO: {
        const audioElement = element as Element<'audio'>
        this.pushMediaItem({
          fileType: QQMediaFileType.AUDIO,
          src: audioElement.attrs.src,
          filename: audioElement.attrs.title,
          mime: audioElement.attrs.mime,
        })
        return
      }
      case ElementType.FILE: {
        const fileElement = element as Element<'file'>
        this.pushMediaItem({
          fileType: QQMediaFileType.FILE,
          src: fileElement.attrs.src,
          filename: fileElement.attrs.filename,
          mime: fileElement.attrs.mime,
        })
        return
      }
    }
  }

  private visitAt(element: Element<'at'>): void {
    if (element.attrs.type === 'all') {
      this.textParts.push(AT_EVERYONE_MENTION)
      return
    }
    const targetId = element.attrs.id ?? ''
    if (!this.isV2Surface) {
      this.textParts.push(`<@!${targetId}>`)
      return
    }
    if (this.host.config.messaging.shouldUseMarkdownForAt) {
      this.shouldUseMarkdown = true
      this.textParts.push(`<@${targetId}>`)
      return
    }
    this.textParts.push(`@${element.attrs.name ?? targetId}`)
  }

  private async visitCard(element: Element<'card'>): Promise<void> {
    if (this.isV2Surface) {
      this.commitCurrentV2TextSegment()
    }
    const summary = await this.collectCardChildSummary(element.children)
    if (this.isV2Surface) {
      this.commitV2CardSegment(element, summary)
      return
    }
    this.appendV1CardText(element, summary)
  }

  private async collectCardChildSummary(children: readonly Element[]): Promise<string> {
    const childTextParts: string[] = []
    for (const child of children) {
      if (child.type === ElementType.BUTTON) {
        this.buttons.push(buildQQKeyboardButton(child as Element<'button'>))
      } else if (child.type === ElementType.TEXT) {
        childTextParts.push((child as Element<'text'>).attrs.content)
      } else if (child.type === ElementType.MARKDOWN) {
        if (!this.isV2Surface) {
          this.shouldUseMarkdown = true
        }
        childTextParts.push((child as Element<'markdown'>).attrs.content)
      } else {
        await this.visit(child)
      }
    }
    return childTextParts.join('').trim()
  }

  private commitV2CardSegment(element: Element<'card'>, summary: string): void {
    const resolvedSummary = summary.length > 0 ? summary : element.attrs.subtitle
    this.commitCurrentV2TextSegment()
    this.v2Segments.push({
      kind: 'card',
      card: {
        ...(element.attrs.title !== undefined ? { title: element.attrs.title } : {}),
        ...(resolvedSummary ? { summary: resolvedSummary } : {}),
        ...(element.attrs.footer !== undefined ? { footer: element.attrs.footer } : {}),
      },
    })
    this.hasV2Card = true
  }

  private appendV1CardText(element: Element<'card'>, summary: string): void {
    if (element.attrs.title !== undefined) {
      this.textParts.push(`**${element.attrs.title}**\n`)
      this.shouldUseMarkdown = true
    }
    if (summary.length > 0) this.textParts.push(summary)
    if (element.attrs.footer !== undefined) {
      this.textParts.push(`\n${element.attrs.footer}`)
    }
  }

  private visitRaw(element: Element<'raw'>): void {
    if (
      element.attrs.platform === QQ_PLATFORM &&
      typeof element.attrs.payload === 'object' &&
      element.attrs.payload !== null
    ) {
      this.rawOverride = element.attrs.payload as RawOverridePayload
      return
    }
    if (element.attrs.fallbackText !== undefined && element.attrs.fallbackText.length > 0) {
      this.textParts.push(element.attrs.fallbackText)
    }
  }

  private resetBuffer(): void {
    this.textParts.length = 0
    this.buttons.length = 0
    this.mediaItems.length = 0
    this.v2Segments.length = 0
    this.uploadedInlineImageIds.length = 0
    this.shouldUseMarkdown = false
    this.hasV2Card = false
    this.quoteMessageId = undefined
    this.rawOverride = undefined
  }

  private allocatePassiveReply(): QQPassiveReplyToken {
    return this.host.passiveTracker.allocatePassiveReply(
      this.targetKey,
      this.quoteMessageId ?? this.options.quoteMessageId,
    )
  }

  private async recycleInlineImages(): Promise<void> {
    if (this.uploadedInlineImageIds.length === 0) return
    const pendingImageIds = [...this.uploadedInlineImageIds]
    this.uploadedInlineImageIds.length = 0
    for (const imageId of pendingImageIds) {
      await this.host.apiClient.recycleMarkdownInlineImage(imageId)
    }
  }

  private async rewriteInlineDataImages(markdown: string): Promise<string> {
    const matches = Array.from(markdown.matchAll(INLINE_DATA_IMAGE_PATTERN))
    if (matches.length === 0) return markdown
    let rewrittenMarkdown = markdown
    for (const match of matches) {
      const fullMatch = match[0]
      const altText = match[1] ?? ''
      const dataUri = match[2] ?? ''
      const resolved = await this.bot.ctx.protocol.resolveMedia(dataUri, {
        signal: this.effectiveSignal,
      })
      const uploaded = await this.host.apiClient.uploadMarkdownInlineImage(
        resolved.data,
        resolved.filename,
        this.effectiveSignal,
      )
      this.uploadedInlineImageIds.push(uploaded.imageId)
      const dimensions =
        uploaded.width > 0 && uploaded.height > 0
          ? `#${uploaded.width}px #${uploaded.height}px`
          : ''
      const label = altText.length > 0 ? `${altText} ${dimensions}`.trim() : dimensions
      rewrittenMarkdown = rewrittenMarkdown.replace(fullMatch, `![${label}](${uploaded.mediaUrl})`)
    }
    return rewrittenMarkdown
  }

  private buildV2MessageReference(): QQOutboundV2Message['message_reference'] | undefined {
    if (this.quoteMessageId === undefined) return undefined
    const refIdx = this.host.refCache.getRefIdx(this.target.channelId, this.quoteMessageId)
    return {
      message_id: refIdx ?? this.quoteMessageId,
      ignore_get_message_error: true,
    }
  }

  private recordSentMessageRef(response: QQMessageSendResponse): void {
    if (response.id === undefined || response.id.length === 0) return
    this.results.push(response.id)
    const refIdx = response.ext_info?.ref_idx
    if (typeof refIdx === 'string' && refIdx.length > 0) {
      this.host.refCache.record(this.target.channelId, response.id, refIdx)
    }
  }

  private async sendV2WithRetry(
    v2Target: QQOutboundV2Target,
    payload: QQOutboundV2Message,
  ): Promise<QQMessageSendResponse> {
    const sendOnce = (body: QQOutboundV2Message): Promise<QQMessageSendResponse> =>
      v2Target.kind === 'c2c'
        ? this.host.apiClient.sendC2CMessage(v2Target.userOpenid, body, this.effectiveSignal)
        : this.host.apiClient.sendGroupMessage(v2Target.groupOpenid, body, this.effectiveSignal)

    try {
      return await sendOnce(payload)
    } catch (error: unknown) {
      if (!(error instanceof QQApiError)) throw error
      const errCode = error.errCode
      const messaging = this.host.config.messaging

      if (errCode === ERR_CODE_MSG_SEQ_DUPLICATE && payload.msg_id !== undefined) {
        const nextSeq = this.host.passiveTracker.nextSequenceForMessage(
          payload.msg_id,
          payload.msg_seq ?? INITIAL_PASSIVE_MSG_SEQ,
        )
        return sendOnce({ ...payload, msg_seq: nextSeq })
      }
      if (
        messaging.retryExpiredReplyAsActive &&
        errCode === ERR_CODE_EXPIRED_PASSIVE_REPLY &&
        payload.msg_id !== undefined
      ) {
        const activePayload: QQOutboundV2Message = { ...payload }
        delete activePayload.msg_id
        delete activePayload.msg_seq
        delete activePayload.event_id
        return sendOnce(activePayload)
      }
      if (errCode !== undefined && messaging.retryErrorCodes.includes(errCode)) {
        return sendOnce(payload)
      }
      throw error
    }
  }

  private async sendAndRecordV2(
    v2Target: QQOutboundV2Target,
    payload: QQOutboundV2Message,
  ): Promise<void> {
    const sendResponse = await this.sendV2WithRetry(v2Target, payload)
    this.recordSentMessageRef(sendResponse)
  }

  private async flushV2Surface(v2Target: QQOutboundV2Target): Promise<void> {
    const hasKeyboard = this.buttons.length > 0
    const keyboard: QQKeyboardBody | undefined = hasKeyboard
      ? { content: { rows: packButtonsIntoRows(this.buttons) } }
      : undefined
    const messageRef = this.buildV2MessageReference()

    if (this.rawOverride !== undefined) {
      const body: QQOutboundV2Message = {
        msg_type: this.resolveRawMsgType(this.rawOverride),
        ...(this.rawOverride as Partial<QQOutboundV2Message>),
        ...(messageRef !== undefined ? { message_reference: messageRef } : {}),
      }
      applyPassiveReplyFields(body, this.allocatePassiveReply())
      await this.sendAndRecordV2(v2Target, body)
      return
    }

    if (this.hasV2Card) {
      await this.flushV2OrderedSegments(v2Target, keyboard, messageRef)
      return
    }

    await this.flushV2MergedTextAndMedia(v2Target, keyboard, messageRef)
  }

  private async flushV2OrderedSegments(
    v2Target: QQOutboundV2Target,
    keyboard: QQKeyboardBody | undefined,
    messageRef: QQOutboundV2Message['message_reference'] | undefined,
  ): Promise<void> {
    this.commitCurrentV2TextSegment()
    const keyboardTargetIndex =
      keyboard !== undefined
        ? findLastV2KeyboardTargetIndex(this.v2Segments)
        : NO_KEYBOARD_TARGET_INDEX

    for (const [index, segment] of this.v2Segments.entries()) {
      const segmentRef = index === 0 ? messageRef : undefined
      const segmentKeyboard = index === keyboardTargetIndex ? keyboard : undefined
      if (segment.kind === 'text') {
        await this.flushV2TextSegment(
          v2Target,
          segment.content,
          segment.shouldUseMarkdown,
          segmentKeyboard,
          segmentRef,
        )
        continue
      }
      if (segment.kind === 'card') {
        await this.flushV2CardSegment(v2Target, segment.card, segmentKeyboard, segmentRef)
        continue
      }
      await this.flushV2MediaItem(v2Target, segment.mediaItem, segmentRef)
    }
  }

  private async flushV2CardSegment(
    v2Target: QQOutboundV2Target,
    card: QQCardBody,
    keyboard: QQKeyboardBody | undefined,
    messageRef: QQOutboundV2Message['message_reference'] | undefined,
  ): Promise<void> {
    const cardBody: QQOutboundV2Message = {
      msg_type: QQMessageType.CARD,
      card,
      ...(keyboard !== undefined ? { keyboard } : {}),
      ...(messageRef !== undefined ? { message_reference: messageRef } : {}),
    }
    applyPassiveReplyFields(cardBody, this.allocatePassiveReply())
    await this.sendAndRecordV2(v2Target, cardBody)
  }

  private async flushV2MergedTextAndMedia(
    v2Target: QQOutboundV2Target,
    keyboard: QQKeyboardBody | undefined,
    messageRef: QQOutboundV2Message['message_reference'] | undefined,
  ): Promise<void> {
    this.commitCurrentV2TextSegment()
    const textChunks: string[] = []
    let shouldUseMarkdown = false
    for (const segment of this.v2Segments) {
      if (segment.kind !== 'text') continue
      textChunks.push(segment.content)
      if (segment.shouldUseMarkdown) shouldUseMarkdown = true
    }
    await this.flushV2TextSegment(
      v2Target,
      textChunks.join(''),
      shouldUseMarkdown,
      keyboard,
      messageRef,
    )
    for (const mediaItem of this.mediaItems) {
      await this.flushV2MediaItem(v2Target, mediaItem, messageRef)
    }
  }

  private async flushV2TextSegment(
    v2Target: QQOutboundV2Target,
    rawText: string,
    shouldUseMarkdown: boolean,
    keyboard: QQKeyboardBody | undefined,
    messageRef: QQOutboundV2Message['message_reference'] | undefined,
  ): Promise<void> {
    let textContent = rawText
    if (shouldUseMarkdown && textContent.length > 0) {
      textContent = await this.rewriteInlineDataImages(textContent)
    }
    const hasKeyboard = keyboard !== undefined
    if (textContent.length === 0 && !hasKeyboard) return

    const isMarkdownPayload = shouldUseMarkdown || hasKeyboard
    const body: QQOutboundV2Message = isMarkdownPayload
      ? {
          msg_type: QQMessageType.MARKDOWN,
          markdown: { content: textContent || EMPTY_MARKDOWN_PLACEHOLDER },
          ...(keyboard !== undefined ? { keyboard } : {}),
        }
      : {
          msg_type: QQMessageType.TEXT,
          content: textContent,
        }
    if (messageRef !== undefined) body.message_reference = messageRef
    applyPassiveReplyFields(body, this.allocatePassiveReply())
    await this.sendAndRecordV2(v2Target, body)
  }

  private resolveRawMsgType(raw: RawOverridePayload): QQMessageType {
    if (raw.msg_type !== undefined) return raw.msg_type
    if (raw.ark !== undefined) return QQMessageType.ARK
    if (raw.card !== undefined) return QQMessageType.CARD
    if (raw.markdown !== undefined) return QQMessageType.MARKDOWN
    return QQMessageType.TEXT
  }

  private uploadV2File(
    v2Target: QQOutboundV2Target,
    params: QQUploadFileParams,
  ): Promise<QQUploadFileResponse> {
    return v2Target.kind === 'c2c'
      ? this.host.apiClient.uploadC2CFile(v2Target.userOpenid, params, this.effectiveSignal)
      : this.host.apiClient.uploadGroupFile(v2Target.groupOpenid, params, this.effectiveSignal)
  }

  private async uploadV2MediaFile(
    v2Target: QQOutboundV2Target,
    mediaItem: PendingMediaItem,
  ): Promise<string | undefined> {
    if (isRemoteHttpUrl(mediaItem.src)) {
      const uploaded = await this.uploadV2File(v2Target, {
        fileType: mediaItem.fileType,
        url: mediaItem.src,
        srvSendMsg: false,
      })
      return uploaded.file_info
    }

    const resolved = await this.bot.ctx.protocol.resolveMedia(mediaItem.src, {
      signal: this.effectiveSignal,
    })
    const messaging = this.host.config.messaging
    const maxBase64Bytes = messaging.base64ImageMaxMiB * MEBIBYTE
    const canUseBase64 =
      mediaItem.fileType === QQMediaFileType.IMAGE &&
      messaging.preferBase64Image &&
      resolved.data.byteLength <= maxBase64Bytes

    if (canUseBase64) {
      const fileDataBase64 = Buffer.from(resolved.data).toString('base64')
      const uploaded = await this.uploadV2File(v2Target, {
        fileType: mediaItem.fileType,
        fileDataBase64,
        srvSendMsg: false,
      })
      return uploaded.file_info
    }

    const chunkedParams = {
      fileType: mediaItem.fileType,
      fileName: mediaItem.filename ?? resolved.filename,
      bytes: resolved.data,
    }
    const uploaded =
      v2Target.kind === 'c2c'
        ? await this.host.apiClient.uploadC2CFileChunked(
            v2Target.userOpenid,
            chunkedParams,
            this.effectiveSignal,
          )
        : await this.host.apiClient.uploadGroupFileChunked(
            v2Target.groupOpenid,
            chunkedParams,
            this.effectiveSignal,
          )
    return uploaded.file_info
  }

  private async flushV2MediaItem(
    v2Target: QQOutboundV2Target,
    mediaItem: PendingMediaItem,
    messageRef: QQOutboundV2Message['message_reference'] | undefined,
  ): Promise<void> {
    const fileInfo = await this.uploadV2MediaFile(v2Target, mediaItem)
    if (fileInfo === undefined || fileInfo.length === 0) return

    const basePayload: QQOutboundV2Message = {
      msg_type: QQMessageType.MEDIA,
      media: { file_info: fileInfo },
      ...(messageRef !== undefined ? { message_reference: messageRef } : {}),
    }

    // Prefer active direct send for images when configured, falling back to passive on 40034102/22009.
    if (
      this.host.config.messaging.preferActiveDirectImage &&
      mediaItem.fileType === QQMediaFileType.IMAGE
    ) {
      try {
        await this.sendAndRecordV2(v2Target, basePayload)
        return
      } catch (error: unknown) {
        if (!isActiveImageFallbackError(error)) throw error
      }
    }

    const passivePayload: QQOutboundV2Message = { ...basePayload }
    // QQ v2 forbids `event_id` on `msg_type: 7` rich-media payloads.
    applyPassiveReplyFields(passivePayload, this.allocatePassiveReply(), false)
    await this.sendAndRecordV2(v2Target, passivePayload)
  }

  private async sendAndRecordV1(
    v1Target: QQOutboundV1Target,
    payload: QQOutboundV1Message | FormData,
  ): Promise<void> {
    const sendResponse =
      v1Target.kind === 'guild-dms'
        ? await this.host.apiClient.sendGuildDmsMessage(
            v1Target.dmGuildId,
            payload,
            this.effectiveSignal,
          )
        : await this.host.apiClient.sendGuildChannelMessage(
            v1Target.channelId,
            payload,
            this.effectiveSignal,
          )
    this.recordSentMessageRef(sendResponse)
  }

  private async flushV1FormDataImage(
    v1Target: QQOutboundV1Target,
    imageItem: PendingMediaItem,
    textContent: string,
    passive: QQPassiveReplyToken,
  ): Promise<void> {
    const resolved = await this.bot.ctx.protocol.resolveMedia(imageItem.src, {
      signal: this.effectiveSignal,
    })
    const probed = probeImageMetadata(resolved.data)
    const mime = probed?.mime ?? resolved.mime
    const formData = new FormData()
    if (textContent.length > 0) formData.append(FORM_FIELD_CONTENT, textContent)
    if (passive.msgId !== undefined) formData.append(FORM_FIELD_MSG_ID, passive.msgId)
    else if (passive.eventId !== undefined) formData.append(FORM_FIELD_EVENT_ID, passive.eventId)
    if (this.quoteMessageId !== undefined) {
      formData.append(
        FORM_FIELD_MESSAGE_REFERENCE,
        JSON.stringify({ message_id: this.quoteMessageId, ignore_get_message_error: true }),
      )
    }
    formData.append(
      FORM_FIELD_FILE_IMAGE,
      new Blob([Uint8Array.from(resolved.data)], { type: mime }),
      resolved.filename,
    )
    await this.sendAndRecordV1(v1Target, formData)
  }

  private buildV1JsonPayload(
    textContent: string,
    imageItem: PendingMediaItem | undefined,
    passive: QQPassiveReplyToken,
  ): QQOutboundV1Message {
    const body: QQOutboundV1Message =
      this.rawOverride !== undefined
        ? { ...(this.rawOverride as Partial<QQOutboundV1Message>) }
        : {
            ...(textContent.length > 0
              ? this.shouldUseMarkdown
                ? { markdown: { content: textContent } }
                : { content: textContent }
              : {}),
            ...(imageItem !== undefined && isRemoteHttpUrl(imageItem.src)
              ? { image: imageItem.src }
              : {}),
            ...(this.buttons.length > 0
              ? { keyboard: { content: { rows: packButtonsIntoRows(this.buttons) } } }
              : {}),
          }
    if (this.quoteMessageId !== undefined) {
      body.message_reference = { message_id: this.quoteMessageId, ignore_get_message_error: true }
    }
    if (passive.msgId !== undefined) {
      body.msg_id = passive.msgId
    } else if (passive.eventId !== undefined) {
      body.event_id = passive.eventId
    }
    return body
  }

  private async flushV1Surface(v1Target: QQOutboundV1Target): Promise<void> {
    const passive = this.allocatePassiveReply()
    const textContent = this.textParts.join('')
    const imageItem = this.mediaItems.find(
      (mediaItem) => mediaItem.fileType === QQMediaFileType.IMAGE,
    )

    if (
      imageItem !== undefined &&
      (isDataUri(imageItem.src) || isInternalMediaUri(imageItem.src))
    ) {
      await this.flushV1FormDataImage(v1Target, imageItem, textContent, passive)
      return
    }

    const body = this.buildV1JsonPayload(textContent, imageItem, passive)
    if (!hasV1PayloadContent(body)) return
    await this.sendAndRecordV1(v1Target, body)
  }
}
