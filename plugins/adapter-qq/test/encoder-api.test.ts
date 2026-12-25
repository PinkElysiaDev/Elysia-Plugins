import { Context } from '@elysia-ai/kernel'
import { h, LoginStatus, ProtocolService, serializeChannelTargetKey } from '@elysia-ai/protocol'
import { describe, expect, it } from 'vitest'
import {
  createQQAdapter,
  encodeQQC2CTarget,
  encodeQQGroupTarget,
  encodeQQGuildChannelTarget,
  encodeQQGuildDmsTarget,
  QQApiClient,
  QQBot,
  QQConfigSchema,
  type QQFetchLike,
  QQMessageType,
  QQTokenManager,
  QQWebhookAdapter,
  QQWsAdapter,
} from '../src/index.ts'

const TEST_TOKEN_EXPIRES_IN_SECONDS = 7200
const HTTP_OK = 200
const HTTP_BAD_REQUEST = 400
const ERR_CODE_MSG_SEQ_DUPLICATE = 40054005
const ERR_CODE_EXPIRED_PASSIVE_REPLY = 40034005
const ERR_CODE_MEDIA_QUOTA_FULL = 40035007
const ERR_CODE_CHUNK_PART_RETRY = 40093001
const ERR_CODE_ACTIVE_IMAGE_DENIED = 40034102
const ERR_CODE_RETRYABLE_CUSTOM = 50001
const MUTE_DURATION_MS = 60_000
const COS_INLINE_UPLOAD_URL = 'https://cos.example.com/upload-img'
const COS_POOL_UPLOAD_URL = 'https://cos.example.com/pool-upload'
const COS_PART_URL_PREFIX = 'https://cos.example.com/part-'

const TINY_PNG_BYTES = Buffer.from([
  0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
  0x00, 0x00, 0x00, 0x10, 0x00, 0x00, 0x00, 0x20,
])
const TINY_PNG_DATA_URI = `data:image/png;base64,${TINY_PNG_BYTES.toString('base64')}`

interface RecordedCall {
  readonly method: string
  readonly url: string
  readonly body: unknown
  readonly isFormData: boolean
}

function createJsonResponse(payload: unknown, status = HTTP_OK): Response {
  return new Response(JSON.stringify(payload), { status })
}

function setupBot(
  configOverrides: Record<string, unknown>,
  handler: (call: RecordedCall, index: number) => Response | Promise<Response>,
) {
  const ctx = new Context()
  const protocol = new ProtocolService(ctx)

  const calls: RecordedCall[] = []
  const fetchImpl: QQFetchLike = async (input, init) => {
    const url = String(input)
    const method = init?.method ?? 'GET'
    const isFormData = init?.body instanceof FormData
    let parsedBody: unknown
    if (typeof init?.body === 'string' && init.body.length > 0) {
      parsedBody = JSON.parse(init.body) as unknown
    } else if (isFormData) {
      parsedBody = init?.body
    }
    if (url.endsWith('/getAppAccessToken')) {
      return createJsonResponse({
        access_token: 'tok-enc',
        expires_in: TEST_TOKEN_EXPIRES_IN_SECONDS,
      })
    }
    const call: RecordedCall = { method, url, body: parsedBody, isFormData }
    calls.push(call)
    return handler(call, calls.length - 1)
  }

  const config = QQConfigSchema.parse({
    appId: '102030',
    secret: 'enc-secret',
    ...configOverrides,
  })
  const tokenManager = new QQTokenManager({ ctx, config, fetchImpl })
  const apiClient = new QQApiClient({ ctx, config, tokenManager, fetchImpl })
  const bot = new QQBot(ctx, { botId: config.appId, config, apiClient })
  bot.setStatus(LoginStatus.ONLINE)
  protocol.registerBot(bot)
  return { ctx, bot, apiClient, tokenManager, calls }
}

describe('QQMessageEncoder & QQApiClient', () => {
  it('sends passive msg_id + msg_seq, retries 40054005 & 40034005 expired fallback, and records REFIDX', async () => {
    let attempt = 0
    const { bot, calls, tokenManager } = setupBot(
      {
        messaging: {
          retryExpiredReplyAsActive: true,
          retryErrorCodes: [ERR_CODE_RETRYABLE_CUSTOM],
        },
      },
      () => {
        attempt += 1
        if (attempt === 1) {
          return createJsonResponse(
            { err_code: ERR_CODE_MSG_SEQ_DUPLICATE, message: 'dup seq' },
            HTTP_BAD_REQUEST,
          )
        }
        if (attempt === 2) {
          return createJsonResponse({ id: 'out-1', ext_info: { ref_idx: 'REFIDX_OUT_1' } })
        }
        if (attempt === 3) {
          return createJsonResponse(
            { err_code: ERR_CODE_EXPIRED_PASSIVE_REPLY, message: 'expired' },
            HTTP_BAD_REQUEST,
          )
        }
        return createJsonResponse({ id: 'out-2' })
      },
    )

    try {
      const target = encodeQQGroupTarget(bot.botId, 'GRP_1')
      bot.passiveTracker.recordMessage(serializeChannelTargetKey(target), 'in-msg-1')

      const firstSendResult = await bot.sendMessage(target, [h.text('first reply')])
      expect(firstSendResult.messageIds).toEqual(['out-1'])
      expect((calls[0]?.body as Record<string, unknown> | undefined)?.msg_seq).toBe(1)
      expect((calls[1]?.body as Record<string, unknown> | undefined)?.msg_seq).toBe(2)
      expect(bot.refCache.getRefIdx('GRP_1', 'out-1')).toBe('REFIDX_OUT_1')

      const secondSendResult = await bot.sendMessage(target, [
        h.quote('out-1'),
        h.text('second reply'),
      ])
      expect(secondSendResult.messageIds).toEqual(['out-2'])
      const activeBody = calls[3]?.body as Record<string, unknown>
      expect(activeBody.msg_id).toBeUndefined()
      expect(activeBody.msg_seq).toBeUndefined()
      expect(activeBody.message_reference).toEqual({
        message_id: 'REFIDX_OUT_1',
        ignore_get_message_error: true,
      })
    } finally {
      tokenManager.dispose()
    }
  })

  it('packs Markdown + 6 buttons into 2 keyboard rows (5 + 1) and supports inline data:image upload with 40035007 eviction & recycling', async () => {
    let prepareCount = 0
    const { bot, calls, tokenManager } = setupBot({}, (call) => {
      if (call.url.endsWith('/v2/media-images/prepare')) {
        prepareCount += 1
        if (prepareCount === 2) {
          return createJsonResponse(
            { err_code: ERR_CODE_MEDIA_QUOTA_FULL, message: 'quota full' },
            HTTP_BAD_REQUEST,
          )
        }
        return createJsonResponse({
          image_id: `img-${prepareCount}`,
          upload_url: COS_INLINE_UPLOAD_URL,
        })
      }
      if (call.url === COS_INLINE_UPLOAD_URL) {
        return new Response('', { status: HTTP_OK })
      }
      if (call.url.endsWith('/v2/media-images/complete')) {
        return createJsonResponse({
          image_id: `img-${prepareCount}`,
          media_url: `qqbot-media://image/v1/img-${prepareCount}`,
        })
      }
      if (call.url.includes('/v2/media-images/') && call.method === 'DELETE') {
        return createJsonResponse({})
      }
      return createJsonResponse({ id: 'md-out-1' })
    })

    try {
      const target = encodeQQGroupTarget(bot.botId, 'GRP_MD')
      const buttons = [1, 2, 3, 4, 5].map((index) =>
        h.button({
          id: `b${index}`,
          type: 'action',
          label: `Btn ${index}`,
          style: index === 1 ? 'primary' : 'secondary',
        }),
      )
      buttons.push(
        h.button({ id: 'blink', type: 'link', label: 'Docs', href: 'https://elysia.ai' }),
      )

      await bot.sendMessage(target, [
        h.at('U_42'),
        h.markdown(`![diagram](${TINY_PNG_DATA_URI})`),
        ...buttons,
      ])

      const sendCall = calls.find((call) => call.url.endsWith('/v2/groups/GRP_MD/messages'))
      const payload = sendCall?.body as {
        msg_type: number
        markdown: { content: string }
        keyboard: { content: { rows: Array<{ buttons: unknown[] }> } }
      }
      expect(payload.msg_type).toBe(QQMessageType.MARKDOWN)
      expect(payload.markdown.content).toContain('<@U_42>')
      expect(payload.markdown.content).toContain('qqbot-media://image/v1/img-1')
      expect(payload.markdown.content).toContain('#16px #32px')
      expect(payload.keyboard.content.rows).toHaveLength(2)
      expect(payload.keyboard.content.rows[0]?.buttons).toHaveLength(5)
      expect(payload.keyboard.content.rows[1]?.buttons).toHaveLength(1)
      expect(
        calls.some(
          (call) => call.method === 'DELETE' && call.url.includes('/v2/media-images/img-1/delete'),
        ),
      ).toBe(true)
    } finally {
      tokenManager.dispose()
    }
  })

  it('supports preferBase64Image, preferActiveDirectImage fallback (40034102), and 3-phase COS chunked upload', async () => {
    let finishAttempts = 0
    let directSendAttempt = 0
    const { bot, calls, tokenManager } = setupBot(
      { messaging: { preferBase64Image: false, preferActiveDirectImage: true } },
      (call) => {
        if (call.url.endsWith('/upload_prepare')) {
          return createJsonResponse({
            upload_id: 'up-1',
            block_size: 16,
            parts: [
              { index: 1, presigned_url: `${COS_PART_URL_PREFIX}1` },
              { index: 2, presigned_url: `${COS_PART_URL_PREFIX}2` },
            ],
          })
        }
        if (call.url.startsWith(COS_PART_URL_PREFIX)) {
          return new Response('', { status: HTTP_OK })
        }
        if (call.url.endsWith('/upload_part_finish')) {
          finishAttempts += 1
          if (finishAttempts === 1) {
            return createJsonResponse(
              { err_code: ERR_CODE_CHUNK_PART_RETRY, message: 'retry part' },
              HTTP_BAD_REQUEST,
            )
          }
          return createJsonResponse({})
        }
        if (call.url.endsWith('/files')) {
          return createJsonResponse({ file_info: 'FILE_INFO_CHUNKED' })
        }
        if (call.url.endsWith('/messages')) {
          directSendAttempt += 1
          if (directSendAttempt === 1) {
            return createJsonResponse(
              { err_code: ERR_CODE_ACTIVE_IMAGE_DENIED, message: 'no active quota' },
              HTTP_BAD_REQUEST,
            )
          }
          return createJsonResponse({ id: 'img-out-1' })
        }
        return createJsonResponse({})
      },
    )

    try {
      const target = encodeQQC2CTarget(bot.botId, 'USER_COS')
      bot.passiveTracker.recordMessage(serializeChannelTargetKey(target), 'in-c2c-1')
      const sendResult = await bot.sendMessage(target, [h.image(TINY_PNG_DATA_URI)])
      expect(sendResult.messageIds).toEqual(['img-out-1'])
      expect(finishAttempts).toBe(3)
      const messageCalls = calls.filter((call) => call.url.endsWith('/v2/users/USER_COS/messages'))
      expect(messageCalls).toHaveLength(2)
      expect((messageCalls[0]?.body as Record<string, unknown> | undefined)?.msg_id).toBeUndefined()
      expect((messageCalls[1]?.body as Record<string, unknown> | undefined)?.msg_id).toBe(
        'in-c2c-1',
      )
    } finally {
      tokenManager.dispose()
    }
  })

  it('supports preferBase64Image, card (msg_type 8), raw Ark, Guild FormData upload, and 4-surface deleteMessage', async () => {
    const { bot, calls, tokenManager } = setupBot(
      { messaging: { preferBase64Image: true, base64ImageMaxMiB: 5 } },
      (call) => {
        if (call.url.endsWith('/files')) {
          return createJsonResponse({ file_info: 'FILE_B64' })
        }
        if (call.url.endsWith('/guilds/G_1')) {
          return createJsonResponse({ id: 'G_1', name: 'Test Guild', member_count: 10 })
        }
        if (call.url.endsWith('/channels/C_1')) {
          return createJsonResponse({ id: 'C_1', guild_id: 'G_1', name: 'general' })
        }
        return createJsonResponse({ id: 'ok-id' })
      },
    )

    try {
      const groupTarget = encodeQQGroupTarget(bot.botId, 'GRP_X')
      await bot.sendMessage(groupTarget, [h.image(TINY_PNG_DATA_URI)])
      const base64UploadCall = calls.find((call) => call.url.endsWith('/v2/groups/GRP_X/files'))
      expect((base64UploadCall?.body as Record<string, unknown> | undefined)?.file_data).toBe(
        TINY_PNG_BYTES.toString('base64'),
      )

      await bot.sendMessage(groupTarget, [
        h.card({ title: 'Title', footer: 'Foot' }, h.text('Body')),
      ])
      const cardCall = calls.filter((call) => call.url.endsWith('/v2/groups/GRP_X/messages'))[1]
      expect((cardCall?.body as Record<string, unknown> | undefined)?.msg_type).toBe(
        QQMessageType.CARD,
      )

      await bot.sendMessage(groupTarget, [h.raw('qq', { ark: { template_id: 23, kv: [] } })])
      const arkCall = calls.filter((call) => call.url.endsWith('/v2/groups/GRP_X/messages'))[2]
      expect((arkCall?.body as Record<string, unknown> | undefined)?.msg_type).toBe(
        QQMessageType.ARK,
      )

      const guildTarget = encodeQQGuildChannelTarget(bot.botId, 'G_1', 'C_1')
      await bot.sendMessage(guildTarget, [h.text('pic'), h.image(TINY_PNG_DATA_URI)])
      const guildCall = calls.find((call) => call.url.endsWith('/channels/C_1/messages'))
      expect(guildCall?.isFormData).toBe(true)
      const formData = guildCall?.body as FormData
      expect(formData.get('content')).toBe('pic')
      expect(formData.get('file_image')).toBeInstanceOf(Blob)

      await bot.deleteMessage(groupTarget, 'm1')
      await bot.deleteMessage(encodeQQC2CTarget(bot.botId, 'U_1'), 'm2')
      await bot.deleteMessage(guildTarget, 'm3')
      await bot.deleteMessage(encodeQQGuildDmsTarget(bot.botId, 'DMG_1'), 'm4')
      expect((await bot.getGuild('guild:G_1')).name).toBe('Test Guild')
      expect((await bot.getChannel('guild:C_1')).name).toBe('general')
      await bot.muteGroupMember('GRP_X', 'MEM_1', MUTE_DURATION_MS)
      await bot.resolveJoinRequest('GRP_X', 'REQ_1', true, 'welcome')

      expect(
        calls.some(
          (call) => call.method === 'DELETE' && call.url.endsWith('/v2/groups/GRP_X/messages/m1'),
        ),
      ).toBe(true)
      expect(
        calls.some(
          (call) => call.method === 'DELETE' && call.url.endsWith('/v2/users/U_1/messages/m2'),
        ),
      ).toBe(true)
      expect(
        calls.some(
          (call) => call.method === 'DELETE' && call.url.endsWith('/channels/C_1/messages/m3'),
        ),
      ).toBe(true)
      expect(
        calls.some(
          (call) => call.method === 'DELETE' && call.url.endsWith('/dms/DMG_1/messages/m4'),
        ),
      ).toBe(true)
      expect(
        calls.some(
          (call) =>
            call.method === 'PUT' && call.url.endsWith('/v2/groups/GRP_X/members/MEM_1/mute'),
        ),
      ).toBe(true)
      expect(
        calls.some(
          (call) =>
            call.method === 'PUT' && call.url.endsWith('/v2/groups/GRP_X/join_requests/REQ_1'),
        ),
      ).toBe(true)
    } finally {
      tokenManager.dispose()
    }
  })

  it('evicts pooled inline image on 40035007 quota full, rewrites sandbox gateway, creates DMS, and selects adapter factory', async () => {
    let prepareCalls = 0
    const { ctx, bot, apiClient, calls, tokenManager } = setupBot({ isSandbox: true }, (call) => {
      if (call.url.endsWith('/gateway')) {
        return createJsonResponse({ url: 'wss://api.sgroup.qq.com/websocket' })
      }
      if (call.url.endsWith('/users/@me/dms')) {
        return createJsonResponse({ guild_id: 'DMG_NEW', channel_id: 'DMC_NEW' })
      }
      if (call.url.endsWith('/v2/media-images/prepare')) {
        prepareCalls += 1
        if (prepareCalls === 2) {
          return createJsonResponse(
            { err_code: ERR_CODE_MEDIA_QUOTA_FULL, message: 'quota full' },
            HTTP_BAD_REQUEST,
          )
        }
        return createJsonResponse({
          image_id: `pool-${prepareCalls}`,
          upload_url: COS_POOL_UPLOAD_URL,
        })
      }
      if (call.url === COS_POOL_UPLOAD_URL) {
        return new Response('', { status: HTTP_OK })
      }
      if (call.url.endsWith('/v2/media-images/complete')) {
        return createJsonResponse({
          image_id: `pool-${prepareCalls}`,
          media_url: `qqbot-media://image/v1/pool-${prepareCalls}`,
        })
      }
      return createJsonResponse({ id: 'v1-ok' })
    })

    try {
      expect(apiClient.baseUrl).toBe('https://sandbox.api.sgroup.qq.com')
      expect((await apiClient.getGateway()).url).toBe('wss://sandbox.api.sgroup.qq.com/websocket')
      expect((await apiClient.createGuildDms('U_1', 'G_1')).guild_id).toBe('DMG_NEW')

      const firstUpload = await apiClient.uploadMarkdownInlineImage(TINY_PNG_BYTES, 'a.png')
      const secondUpload = await apiClient.uploadMarkdownInlineImage(TINY_PNG_BYTES, 'b.png')
      expect(firstUpload.imageId).toBe('pool-1')
      expect(secondUpload.imageId).toBe('pool-3')
      expect(
        calls.some(
          (call) => call.method === 'DELETE' && call.url.endsWith('/v2/media-images/pool-1/delete'),
        ),
      ).toBe(true)

      const dmsTarget = encodeQQGuildDmsTarget(bot.botId, 'DMG_NEW', 'DMC_NEW')
      await bot.sendMessage(dmsTarget, [
        h.markdown('hello **dms**'),
        h.image('https://cdn.qpic.cn/pic.png'),
        h.button({ id: 'ok', type: 'action', label: 'OK' }),
      ])
      expect(calls.some((call) => call.url.endsWith('/dms/DMG_NEW/messages'))).toBe(true)

      expect((await bot.getGuild('GRP_ONLY')).id).toBe('GRP_ONLY')
      expect((await bot.getChannel('private:U_1')).type).toBe('direct')
      expect((await bot.getChannel('GRP_ONLY')).type).toBe('text')

      const wsAdapter = createQQAdapter(
        ctx,
        QQConfigSchema.parse({ appId: '1', secret: 's', mode: 'websocket' }),
      )
      const webhookAdapter = createQQAdapter(
        ctx,
        QQConfigSchema.parse({ appId: '1', secret: 's', mode: 'webhook' }),
      )
      expect(wsAdapter).toBeInstanceOf(QQWsAdapter)
      expect(webhookAdapter).toBeInstanceOf(QQWebhookAdapter)
    } finally {
      tokenManager.dispose()
    }
  })

  it('PL09: sends V2 mixed text + multiple cards in exact order with monotonic msg_seq, quote on first, and keyboard on final segment', async () => {
    let sentCounter = 0
    const { bot, calls, tokenManager } = setupBot({}, () => {
      sentCounter += 1
      return createJsonResponse({ id: `seg-${sentCounter}` })
    })

    try {
      const groupTarget = encodeQQGroupTarget(bot.botId, 'GRP_MIXED')
      const groupKey = serializeChannelTargetKey(groupTarget)
      bot.passiveTracker.recordMessage(groupKey, 'in-grp-mixed')
      bot.refCache.record('GRP_MIXED', 'quoted-1', 'REFIDX_MIXED')

      await bot.sendMessage(groupTarget, [
        h.quote('quoted-1'),
        h.text('before '),
        h.card({ title: 'Card 1', footer: 'Foot 1' }, h.text('Body 1')),
        h.text(' after'),
        h.button({ id: 'btn_final', type: 'action', label: 'Confirm' }),
      ])

      const groupCalls = calls.filter((call) => call.url.endsWith('/v2/groups/GRP_MIXED/messages'))
      expect(groupCalls).toHaveLength(3)
      const [leadPayload, cardPayload, tailPayload] = groupCalls.map(
        (call) => call.body as Record<string, unknown>,
      )
      expect(leadPayload).toMatchObject({
        msg_type: QQMessageType.TEXT,
        content: 'before ',
        msg_id: 'in-grp-mixed',
        msg_seq: 1,
        message_reference: { message_id: 'REFIDX_MIXED', ignore_get_message_error: true },
      })
      expect(leadPayload?.keyboard).toBeUndefined()
      expect(cardPayload).toMatchObject({
        msg_type: QQMessageType.CARD,
        card: { title: 'Card 1', summary: 'Body 1', footer: 'Foot 1' },
        msg_id: 'in-grp-mixed',
        msg_seq: 2,
      })
      expect(cardPayload?.message_reference).toBeUndefined()
      expect(cardPayload?.keyboard).toBeUndefined()
      expect(tailPayload).toMatchObject({
        msg_type: QQMessageType.MARKDOWN,
        markdown: { content: ' after' },
        msg_id: 'in-grp-mixed',
        msg_seq: 3,
      })
      expect(tailPayload?.message_reference).toBeUndefined()
      expect(tailPayload?.keyboard).toBeDefined()

      const c2cTarget = encodeQQC2CTarget(bot.botId, 'USER_MIXED')
      bot.passiveTracker.recordMessage(serializeChannelTargetKey(c2cTarget), 'in-c2c-mixed')
      await bot.sendMessage(c2cTarget, [
        h.text('lead'),
        h.card({ title: 'C1' }, h.text('S1')),
        h.text('middle'),
        h.card({ title: 'C2' }, h.markdown('**S2**')),
        h.text('tail'),
      ])

      const c2cCalls = calls.filter((call) => call.url.endsWith('/v2/users/USER_MIXED/messages'))
      expect(c2cCalls).toHaveLength(5)
      const payloads = c2cCalls.map((call) => call.body as Record<string, unknown>)
      expect(payloads.map((payload) => payload.msg_type)).toEqual([
        QQMessageType.TEXT,
        QQMessageType.CARD,
        QQMessageType.TEXT,
        QQMessageType.CARD,
        QQMessageType.TEXT,
      ])
      expect(payloads.map((payload) => payload.msg_seq)).toEqual([1, 2, 3, 4, 5])
      expect(payloads[0]?.content).toBe('lead')
      expect(payloads[1]?.card).toEqual({ title: 'C1', summary: 'S1' })
      expect(payloads[2]?.content).toBe('middle')
      expect(payloads[3]?.card).toEqual({ title: 'C2', summary: '**S2**' })
      expect(payloads[4]?.content).toBe('tail')
    } finally {
      tokenManager.dispose()
    }
  })
})
