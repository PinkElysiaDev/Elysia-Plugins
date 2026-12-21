import { createPrivateKey, createPublicKey, verify } from 'node:crypto'
import { Context } from '@elysia-ai/kernel'
import { type InboundMessageEvent, ProtocolService } from '@elysia-ai/protocol'
import { describe, expect, it } from 'vitest'
import {
  deriveEd25519Seed,
  QQConfigSchema,
  QQOpcode,
  QQWebhookAdapter,
  type QQWebuiFetchApp,
  signQQWebhookChallenge,
} from '../src/index.ts'

const TEST_APP_ID = '102030405'
const TEST_SECRET = 'webhook-test-secret-key'
const LOOPBACK_HOST = '127.0.0.1'
const WEBHOOK_PATH = '/qq/webhook'
const DEFAULT_TEST_TIMESTAMP = '1700000100'
const MAX_TEST_BODY_BYTES = 1024
const OVERSIZED_BODY_BYTES = 2048
const HTTP_OK = 200
const HTTP_FORBIDDEN = 403
const HTTP_NOT_FOUND = 404
const HTTP_METHOD_NOT_ALLOWED = 405
const HTTP_PAYLOAD_TOO_LARGE = 413
const ED25519_PKCS8_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex')
const JSON_HEADERS = { 'Content-Type': 'application/json' }

function createTestContext(): Context {
  const ctx = new Context()
  new ProtocolService(ctx)
  return ctx
}

function buildSignedHeaders(
  body: string,
  timestamp = DEFAULT_TEST_TIMESTAMP,
  appId = TEST_APP_ID,
): Record<string, string> {
  const signature = signQQWebhookChallenge(TEST_SECRET, timestamp, body).signature
  return {
    ...JSON_HEADERS,
    'X-Bot-Appid': appId,
    'X-Signature-Timestamp': timestamp,
    'X-Signature-Ed25519': signature,
  }
}

function verifyChallengeSignature(
  eventTimestamp: string,
  plainToken: string,
  signatureHex: string,
): boolean {
  const privateKey = createPrivateKey({
    key: Buffer.concat([ED25519_PKCS8_PREFIX, deriveEd25519Seed(TEST_SECRET)]),
    format: 'der',
    type: 'pkcs8',
  })
  return verify(
    null,
    Buffer.from(`${eventTimestamp}${plainToken}`, 'utf8'),
    createPublicKey(privateKey),
    Buffer.from(signatureHex, 'hex'),
  )
}

function postWebhook(
  url: string,
  body: string,
  headers: Record<string, string> = JSON_HEADERS,
): Promise<Response> {
  return fetch(url, { method: 'POST', headers, body })
}

describe('QQWebhookAdapter (standalone HTTP & WebUI mount)', () => {
  it('handles Op 13 challenge, signed Op 0 dispatches, dedupe, and HTTP security guards', async () => {
    const ctx = createTestContext()
    const receivedEvents: InboundMessageEvent[] = []
    ctx.on('protocol/message', (event) => {
      receivedEvents.push(event)
    })

    const config = QQConfigSchema.parse({
      appId: TEST_APP_ID,
      secret: TEST_SECRET,
      mode: 'webhook',
      webhook: {
        host: LOOPBACK_HOST,
        port: 0,
        path: WEBHOOK_PATH,
        maxBodyBytes: MAX_TEST_BODY_BYTES,
      },
    })
    const adapter = new QQWebhookAdapter(ctx, config)
    const controller = new AbortController()
    await adapter.start(controller.signal)

    try {
      const port = adapter.listeningPort
      expect(port).toBeTypeOf('number')
      const baseUrl = `http://${LOOPBACK_HOST}:${port}`
      const webhookUrl = `${baseUrl}${WEBHOOK_PATH}`

      const notFoundResponse = await postWebhook(`${baseUrl}/other`, '{}')
      expect(notFoundResponse.status).toBe(HTTP_NOT_FOUND)
      const methodNotAllowedResponse = await fetch(webhookUrl, { method: 'GET' })
      expect(methodNotAllowedResponse.status).toBe(HTTP_METHOD_NOT_ALLOWED)

      const oversizedResponse = await postWebhook(webhookUrl, 'x'.repeat(OVERSIZED_BODY_BYTES))
      expect(oversizedResponse.status).toBe(HTTP_PAYLOAD_TOO_LARGE)

      const challengeResponse = await postWebhook(
        webhookUrl,
        JSON.stringify({
          op: QQOpcode.ADDRESS_VERIFICATION,
          d: { event_ts: '1700000099', plain_token: 'hello-qq-challenge' },
        }),
      )
      expect(challengeResponse.status).toBe(HTTP_OK)
      const challengeBody = (await challengeResponse.json()) as {
        plain_token: string
        signature: string
      }
      expect(challengeBody.plain_token).toBe('hello-qq-challenge')
      expect(
        verifyChallengeSignature('1700000099', 'hello-qq-challenge', challengeBody.signature),
      ).toBe(true)

      const dispatchBody = JSON.stringify({
        op: QQOpcode.DISPATCH,
        id: 'evt-group-1',
        t: 'GROUP_AT_MESSAGE_CREATE',
        d: {
          id: 'msg-1',
          group_openid: 'GRP_100',
          content: ' hello world',
          timestamp: '2026-12-22T00:00:00+08:00',
          author: { member_openid: 'MEM_1', username: 'Alice' },
          message_scene: { ext: ['msg_idx=REFIDX_IN_1'] },
        },
      })
      const badSignatureResponse = await postWebhook(webhookUrl, dispatchBody, {
        ...JSON_HEADERS,
        'X-Bot-Appid': TEST_APP_ID,
        'X-Signature-Timestamp': DEFAULT_TEST_TIMESTAMP,
        'X-Signature-Ed25519': '0'.repeat(128),
      })
      expect(badSignatureResponse.status).toBe(HTTP_FORBIDDEN)

      const wrongAppIdResponse = await postWebhook(
        webhookUrl,
        dispatchBody,
        buildSignedHeaders(dispatchBody, DEFAULT_TEST_TIMESTAMP, '999999999'),
      )
      expect(wrongAppIdResponse.status).toBe(HTTP_FORBIDDEN)

      const validDispatchResponse = await postWebhook(
        webhookUrl,
        dispatchBody,
        buildSignedHeaders(dispatchBody),
      )
      expect(validDispatchResponse.status).toBe(HTTP_OK)
      expect(await validDispatchResponse.json()).toEqual({ d: {}, op: QQOpcode.HTTP_CALLBACK_ACK })

      const duplicateResponse = await postWebhook(
        webhookUrl,
        dispatchBody,
        buildSignedHeaders(dispatchBody),
      )
      expect(duplicateResponse.status).toBe(HTTP_OK)
      expect(receivedEvents).toHaveLength(1)
      expect(receivedEvents[0]?.target.channelId).toBe('GRP_100')
      expect(receivedEvents[0]?.message.elements[0]?.type).toBe('at')

      const c2cBody = JSON.stringify({
        op: QQOpcode.DISPATCH,
        id: 'evt-c2c-1',
        t: 'C2C_MESSAGE_CREATE',
        d: {
          id: 'msg-c2c-1',
          content: 'hi bot',
          author: { user_openid: 'USER_42' },
        },
      })
      const c2cResponse = await postWebhook(webhookUrl, c2cBody, buildSignedHeaders(c2cBody))
      expect(c2cResponse.status).toBe(HTTP_OK)
      expect(receivedEvents).toHaveLength(2)
      expect(receivedEvents[1]?.target.channelId).toBe('private:USER_42')
      expect(receivedEvents[1]?.target.isDirect).toBe(true)
      expect(receivedEvents[1]?.target.guildId).toBeUndefined()
    } finally {
      await adapter.stop()
      await adapter.stop()
    }
    expect(adapter.listeningPort).toBeNull()
  })

  it('mounts onto soft-probed webui.registerPublicApp when mountOnWebui is true', async () => {
    const ctx = createTestContext()
    let mountedPath = ''
    const holder: { app: QQWebuiFetchApp | null } = { app: null }
    let isDisposed = false

    ctx.provide('webui', {
      registerPublicApp(basePath: string, app: QQWebuiFetchApp) {
        mountedPath = basePath
        holder.app = app
        return () => {
          isDisposed = true
        }
      },
    })

    const receivedEvents: InboundMessageEvent[] = []
    ctx.on('protocol/message', (event) => receivedEvents.push(event))

    const config = QQConfigSchema.parse({
      appId: TEST_APP_ID,
      secret: TEST_SECRET,
      mode: 'webhook',
      webhook: { mountOnWebui: true, path: WEBHOOK_PATH },
    })
    const adapter = new QQWebhookAdapter(ctx, config)
    await adapter.start(new AbortController().signal)

    expect(adapter.listeningPort).toBeNull()
    expect(mountedPath).toBe('/public/adapter-qq')
    expect(holder.app).not.toBeNull()
    if (holder.app === null) return

    const payload = JSON.stringify({
      op: QQOpcode.DISPATCH,
      id: 'evt-webui-1',
      t: 'C2C_MESSAGE_CREATE',
      d: { id: 'msg-w1', content: 'from webui', author: { user_openid: 'U_WEB' } },
    })
    const webuiResponse = await holder.app.fetch(
      new Request('http://localhost/', {
        method: 'POST',
        headers: buildSignedHeaders(payload),
        body: payload,
      }),
    )
    expect(webuiResponse.status).toBe(HTTP_OK)
    expect(await webuiResponse.json()).toEqual({ d: {}, op: QQOpcode.HTTP_CALLBACK_ACK })
    expect(receivedEvents).toHaveLength(1)

    await adapter.stop()
    expect(isDisposed).toBe(true)
  })

  it('supports allowInsecureLocalOnly on standalone loopback host', async () => {
    const ctx = createTestContext()
    const receivedEvents: InboundMessageEvent[] = []
    ctx.on('protocol/message', (event) => receivedEvents.push(event))

    const config = QQConfigSchema.parse({
      appId: TEST_APP_ID,
      secret: TEST_SECRET,
      mode: 'webhook',
      webhook: {
        host: LOOPBACK_HOST,
        port: 0,
        allowInsecureLocalOnly: true,
      },
    })
    const adapter = new QQWebhookAdapter(ctx, config)
    await adapter.start(new AbortController().signal)
    try {
      const localResponse = await postWebhook(
        `http://${LOOPBACK_HOST}:${adapter.listeningPort}${WEBHOOK_PATH}`,
        JSON.stringify({
          op: QQOpcode.DISPATCH,
          id: 'evt-local-1',
          t: 'C2C_MESSAGE_CREATE',
          d: { id: 'm-local', content: 'local ok', author: { user_openid: 'U_LOCAL' } },
        }),
      )
      expect(localResponse.status).toBe(HTTP_OK)
      expect(receivedEvents).toHaveLength(1)
    } finally {
      await adapter.stop()
    }
  })
})
