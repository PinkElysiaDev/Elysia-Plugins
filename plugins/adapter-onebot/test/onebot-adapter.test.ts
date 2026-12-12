import { createHmac } from 'node:crypto'
import { readFileSync } from 'node:fs'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { createKernel, ElysiaError, type KernelHandle, RootChildGroup } from '@elysia-ai/kernel'
import {
  type BotStatusEvent,
  type ChannelTarget,
  type Element,
  ElementType,
  type GuildMemberChangedEvent,
  h,
  INTERNAL_MEDIA_URI_PREFIX,
  type InboundMessageEvent,
  LoginStatus,
  type MessageDeletedEvent,
  ProtocolErrorCode,
  ProtocolService,
  type RequestEvent,
} from '@elysia-ai/protocol'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import WebSocket, { WebSocketServer } from 'ws'
import {
  MediaCachePolicy,
  ONEBOT_ASYNC_RETCODE,
  ONEBOT_PLATFORM,
  ONEBOT_RISK_RETCODE,
  OneBotBot,
  type OneBotConfig,
  OneBotConfigSchema,
  OneBotForwardWsAdapter,
  OneBotGuildRateLimiter,
  OneBotHttpAdapter,
  OneBotMode,
  OneBotReverseWsAdapter,
  type OneBotSegment,
  type OneBotWebuiFetchApp,
  type OneBotWebuiPublicAppOptions,
  oneBotAdapterPlugin,
  type WebuiWsHostSeam,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const CONDITION_POLL_INTERVAL_MS = 10
const CONDITION_TIMEOUT_MS = 2_000
const SHORT_RECONNECT_MS = 200
const DEFAULT_RISK_COOLDOWN_MS = 10_000
const ONEBOT_SAFE_CHUNK_LEN = 1_500
const HTTP_STATUS_NO_CONTENT = 204
const HTTP_STATUS_UNAUTHORIZED = 401
const WS_INTERNAL_ERROR_CLOSE_CODE = 1011
const WS_UNAUTHORIZED_CLOSE_CODE = 4001
const WS_BOT_CONFLICT_CLOSE_CODE = 4009

interface RecordedOneBotCall {
  readonly action: string
  readonly params: Record<string, unknown>
  readonly echo: string
}

function waitForCondition(
  predicate: () => boolean,
  timeoutMs = CONDITION_TIMEOUT_MS,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + timeoutMs
    const poll = (): void => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() >= deadline) {
        reject(new Error(`Condition not satisfied within ${timeoutMs}ms`))
        return
      }
      setTimeout(poll, CONDITION_POLL_INTERVAL_MS)
    }
    poll()
  })
}

async function startMockOneBotServer(
  onAction: (call: RecordedOneBotCall, socket: WebSocket) => void,
): Promise<{
  readonly server: WebSocketServer
  readonly port: number
  readonly headersList: Array<Record<string, string | string[] | undefined>>
  readonly sockets: WebSocket[]
  readonly close: () => Promise<void>
}> {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise<void>((resolve) => server.once('listening', resolve))
  const port = (server.address() as AddressInfo).port
  const headersList: Array<Record<string, string | string[] | undefined>> = []
  const sockets: WebSocket[] = []

  server.on('connection', (socket, request) => {
    headersList.push({ ...request.headers })
    sockets.push(socket)
    socket.on('message', (raw) => {
      const parsed = JSON.parse(raw.toString('utf8')) as RecordedOneBotCall
      onAction(parsed, socket)
    })
  })

  return {
    server,
    port,
    headersList,
    sockets,
    close: async () => {
      for (const socket of sockets) {
        if (socket.readyState <= WebSocket.OPEN) socket.terminate()
      }
      await new Promise<void>((resolve) => server.close(() => resolve()))
    },
  }
}

describe('OneBot 11 Forward WS, Reverse WS, HTTP modes, and media caching', () => {
  let kernel: KernelHandle

  beforeEach(async () => {
    kernel = createKernel({ rootDir: process.cwd(), logDestination: SILENT_LOG_DESTINATION })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
  })

  afterEach(async () => {
    await kernel.shutdown()
  })

  it('handles Forward WS auth headers, isSelf cross-type check, anonymous skip, solo audio, internal media, and retcode 1200', async () => {
    const receivedActions: RecordedOneBotCall[] = []
    let nextMessageId = 100
    let shouldTriggerRiskControl = false

    const mockServer = await startMockOneBotServer((call, socket) => {
      receivedActions.push(call)
      if (call.action === 'get_login_info') {
        socket.send(
          JSON.stringify({
            status: 'ok',
            retcode: 0,
            data: { user_id: 10001, nickname: 'ElysiaQQ' },
            echo: call.echo,
          }),
        )
        return
      }
      if (shouldTriggerRiskControl && call.action === 'send_group_msg') {
        socket.send(
          JSON.stringify({
            status: 'failed',
            retcode: ONEBOT_RISK_RETCODE,
            data: null,
            wording: '风控限制',
            echo: call.echo,
          }),
        )
        return
      }
      nextMessageId += 1
      socket.send(
        JSON.stringify({
          status: 'ok',
          retcode: 0,
          data: { message_id: nextMessageId },
          echo: call.echo,
        }),
      )
    })

    const inboundMessages: InboundMessageEvent[] = []
    const deletedEvents: MessageDeletedEvent[] = []
    const memberEvents: GuildMemberChangedEvent[] = []
    const requestEvents: RequestEvent[] = []

    kernel.root.on('protocol/message', (event) => inboundMessages.push(event))
    kernel.root.on('protocol/message-deleted', (event) => deletedEvents.push(event))
    kernel.root.on('protocol/guild-member-changed', (event) => memberEvents.push(event))
    kernel.root.on('protocol/request', (event) => requestEvents.push(event))

    try {
      const pluginFiber = await kernel.mountRootChild(
        RootChildGroup.BUSINESS,
        oneBotAdapterPlugin,
        {
          mode: OneBotMode.WS,
          endpoint: `ws://127.0.0.1:${mockServer.port}`,
          accessToken: 'napcat-secret-token-42',
        },
      )

      await waitForCondition(
        () => kernel.root.protocol.getBot('onebot', '10001')?.status === LoginStatus.ONLINE,
      )
      expect(mockServer.headersList[0]?.authorization).toBe('Bearer napcat-secret-token-42')
      const logsJson = JSON.stringify(kernel.logBuffer.queryAfter(0).items)
      expect(logsJson).not.toContain('napcat-secret-token-42')

      const bot = kernel.root.protocol.getBot('onebot', '10001')
      expect(bot?.features).toContain('message.create')
      expect(bot?.features).toContain('message.delete')

      const serverSocket = mockServer.sockets[0]
      if (serverSocket === undefined) throw new Error('expected connected server socket')

      // 1) Cross-type isSelf (self_id number 10001 === user_id string "10001") vs other bot 20002.
      serverSocket.send(
        JSON.stringify({
          post_type: 'message',
          message_type: 'group',
          self_id: 10001,
          user_id: '10001',
          group_id: 88888,
          message_id: 501,
          message: 'self echo',
        }),
      )
      serverSocket.send(
        JSON.stringify({
          post_type: 'message',
          message_type: 'group',
          self_id: 10001,
          user_id: 20002,
          group_id: 88888,
          message_id: 502,
          sub_type: 'anonymous',
          anonymous: { id: 9, name: '匿名成员', flag: 'anon-flag-1' },
          message: 'secret whisper',
        }),
      )
      // 2) Notice and request events.
      serverSocket.send(
        JSON.stringify({
          post_type: 'notice',
          notice_type: 'group_recall',
          self_id: 10001,
          group_id: 88888,
          user_id: 20002,
          operator_id: 10001,
          message_id: 502,
        }),
      )
      serverSocket.send(
        JSON.stringify({
          post_type: 'notice',
          notice_type: 'group_increase',
          self_id: 10001,
          group_id: 88888,
          user_id: 30003,
        }),
      )
      serverSocket.send(
        JSON.stringify({
          post_type: 'request',
          request_type: 'friend',
          self_id: 10001,
          user_id: 40004,
          flag: 'req-flag-9',
          comment: 'hello',
        }),
      )

      await waitForCondition(
        () =>
          inboundMessages.length === 2 &&
          deletedEvents.length === 1 &&
          memberEvents.length === 1 &&
          requestEvents.length === 1,
      )

      expect(inboundMessages[0]?.author.isSelf).toBe(true)
      expect(inboundMessages[1]?.author.isSelf).toBe(false)
      expect(inboundMessages[1]?.isAnonymous).toBe(true)
      expect(inboundMessages[1]?.message.metadata?.persistPolicy).toBe('skip')
      expect(deletedEvents[0]?.messageId).toBe('502')
      expect(memberEvents[0]?.action).toBe('added')
      expect(requestEvents[0]?.requestId).toBe('req-flag-9')

      // 3) Outbound quote-first, internal:media -> base64://, and solo audio flush separation.
      const mediaHandle = await kernel.root.protocol.registerMedia(
        new Uint8Array([0x47, 0x49, 0x46]),
        { filename: 'dot.gif', mime: 'image/gif' },
      )
      const target: ChannelTarget = {
        platform: 'onebot',
        botId: '10001',
        channelId: '88888',
        guildId: '88888',
        isDirect: false,
      }
      const sendResult = await kernel.root.protocol.send(
        target,
        [
          h.text('hello '),
          h.image(mediaHandle.uri),
          h.audio('https://gchat.qpic.cn/voice.amr'),
          h.text('after voice'),
        ],
        { quoteMessageId: '501' },
      )
      expect(sendResult.chunksSent).toBe(3)

      const groupSendCalls = receivedActions.filter((call) => call.action === 'send_group_msg')
      expect(groupSendCalls).toHaveLength(3)
      const firstSegments = groupSendCalls[0]?.params.message as OneBotSegment[]
      const secondSegments = groupSendCalls[1]?.params.message as OneBotSegment[]
      const thirdSegments = groupSendCalls[2]?.params.message as OneBotSegment[]

      expect(firstSegments[0]).toEqual({ type: 'reply', data: { id: '501' } })
      expect(firstSegments[2]).toEqual({ type: 'image', data: { file: 'base64://R0lG' } })
      expect(secondSegments).toEqual([
        { type: 'record', data: { file: 'https://gchat.qpic.cn/voice.amr' } },
      ])
      expect(thirdSegments).toEqual([{ type: 'text', data: { text: 'after voice' } }])

      // 3b) Solo audio with quoteMessageId must NOT send an empty bare reply packet.
      const beforeSoloAudioCount = receivedActions.filter(
        (call) => call.action === 'send_group_msg',
      ).length
      await kernel.root.protocol.send(target, [h.audio('https://gchat.qpic.cn/solo.amr')], {
        quoteMessageId: '501',
      })
      const afterSoloAudioCalls = receivedActions
        .filter((call) => call.action === 'send_group_msg')
        .slice(beforeSoloAudioCount)
      expect(afterSoloAudioCalls).toHaveLength(1)
      expect(afterSoloAudioCalls[0]?.params.message).toEqual([
        { type: 'record', data: { file: 'https://gchat.qpic.cn/solo.amr' } },
      ])

      // 3c) Oversized text with newline right at safeChunkLength must not exceed 1500 chars per chunk.
      const beforeChunkCount = receivedActions.filter(
        (call) => call.action === 'send_group_msg',
      ).length
      await kernel.root.protocol.send(target, `${'a'.repeat(ONEBOT_SAFE_CHUNK_LEN)}\nb`)
      const chunkCalls = receivedActions
        .filter((call) => call.action === 'send_group_msg')
        .slice(beforeChunkCount)
      expect(chunkCalls).toHaveLength(2)
      for (const call of chunkCalls) {
        const segs = call.params.message as OneBotSegment[]
        const text = String(segs[0]?.data.text ?? '')
        expect(text.length).toBeLessThanOrEqual(ONEBOT_SAFE_CHUNK_LEN)
      }

      // 4) retcode 1200 triggers PROTO_RATE_LIMITED with retryAfterMs >= 10000 and cools down.
      shouldTriggerRiskControl = true
      let riskError: unknown
      try {
        await kernel.root.protocol.send(target, 'risk test')
      } catch (error: unknown) {
        riskError = error
      }
      expect(riskError).toBeInstanceOf(AggregateError)
      const firstInnerError = (riskError as AggregateError).errors[0]
      expect(ElysiaError.is(firstInnerError)).toBe(true)
      expect((firstInnerError as ElysiaError).code).toBe(ProtocolErrorCode.RATE_LIMITED)
      expect(Number((firstInnerError as ElysiaError).details?.retryAfterMs)).toBeGreaterThanOrEqual(
        DEFAULT_RISK_COOLDOWN_MS,
      )

      // Disposing plugin fiber cleans up adapter and unregisters bot.
      await pluginFiber.dispose()
      expect(kernel.root.protocol.getBot('onebot', '10001')).toBeUndefined()
    } finally {
      await mockServer.close()
    }
  })

  it('prevents Reverse WS connection takeover race from dropping bot offline and supports WebUI soft-mount', async () => {
    const statusHistory: BotStatusEvent[] = []
    kernel.root.on('protocol/bot-status', (event) => statusHistory.push(event))

    const reverseConfig = OneBotConfigSchema.parse({
      mode: OneBotMode.WS_REVERSE,
      accessToken: 'reverse-secret-token',
      listen: { host: '127.0.0.1', port: 0, path: '/onebot/v11/ws', mountOnWebui: false },
    })
    const adapter = new OneBotReverseWsAdapter(kernel.root, reverseConfig)
    const controller = new AbortController()
    await adapter.start(controller.signal)

    const port = adapter.listeningPort
    if (port === null) throw new Error('expected ephemeral reverse ws port')

    const clientOne = new WebSocket(`ws://127.0.0.1:${port}/onebot/v11/ws`, {
      headers: {
        authorization: 'Bearer reverse-secret-token',
        'x-self-id': '20001',
      },
    })
    let clientTwo: WebSocket | null = null
    let badAuthClient: WebSocket | null = null

    try {
      await waitForCondition(
        () => kernel.root.protocol.getBot('onebot', '20001')?.status === LoginStatus.ONLINE,
      )

      // Unauthorized client must be closed with 4001.
      badAuthClient = new WebSocket(`ws://127.0.0.1:${port}/onebot/v11/ws`, {
        headers: { authorization: 'Bearer wrong-token', 'x-self-id': '20001' },
      })
      const badCloseCode = await new Promise<number>((resolve) => {
        badAuthClient?.once('close', (code) => resolve(code))
      })
      expect(badCloseCode).toBe(4001)

      // Connection #2 takes over X-Self-ID 20001 BEFORE Connection #1 finishes closing.
      const clientTwoFrames: RecordedOneBotCall[] = []
      clientTwo = new WebSocket(`ws://127.0.0.1:${port}/onebot/v11/ws`, {
        headers: { authorization: 'Bearer reverse-secret-token', 'x-self-id': '20001' },
      })
      clientTwo.on('message', (raw) => {
        const call = JSON.parse(raw.toString('utf8')) as RecordedOneBotCall
        clientTwoFrames.push(call)
        clientTwo?.send(
          JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 777 }, echo: call.echo }),
        )
      })
      await new Promise<void>((resolve) => clientTwo?.once('open', () => resolve()))
      await new Promise<void>((resolve) => {
        if (clientOne.readyState === WebSocket.CLOSED) {
          resolve()
          return
        }
        clientOne.once('close', () => resolve())
      })

      // Bot must have stayed ONLINE without emitting a spurious offline transition.
      expect(kernel.root.protocol.getBot('onebot', '20001')?.status).toBe(LoginStatus.ONLINE)
      expect(statusHistory.map((event) => event.status)).toEqual([LoginStatus.ONLINE])

      const sent = await kernel.root.protocol.send(
        {
          platform: 'onebot',
          botId: '20001',
          channelId: '555',
          isDirect: true,
        },
        'routed via socket 2',
      )
      expect(sent.messageIds).toEqual(['777'])
      expect(clientTwoFrames).toHaveLength(1)
    } finally {
      clientOne.terminate()
      clientTwo?.terminate()
      badAuthClient?.terminate()
      await adapter.stop()
    }

    // Verify optional soft-probed WebUI mount via registerPublicApp without hard dependency on @elysia-ai/webui.
    const capturedMount: {
      path: string | null
      subApp: OneBotWebuiFetchApp | null
      options?: OneBotWebuiPublicAppOptions
      isDetached: boolean
    } = { path: null, subApp: null, isDetached: false }
    const mockWebui: WebuiWsHostSeam = {
      registerPublicApp(basePath, subApp, options) {
        capturedMount.path = basePath
        capturedMount.subApp = subApp
        capturedMount.options = options
        return () => {
          capturedMount.isDetached = true
        }
      },
    }
    kernel.root.provide('webui' as never, mockWebui)
    const webuiAdapter = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'webui-reverse-token',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/webui-ws', mountOnWebui: true },
      }),
    )
    await webuiAdapter.start(new AbortController().signal)
    expect(capturedMount.path).toBe('/public/adapter-onebot')
    expect(capturedMount.options?.pluginId).toBe('adapter-onebot')
    expect(typeof capturedMount.options?.onUpgrade).toBe('function')
    expect(capturedMount.subApp).not.toBeNull()
    const nonUpgradeRes = await capturedMount.subApp?.fetch(
      new Request('http://127.0.0.1/public/adapter-onebot', { method: 'GET' }),
    )
    expect(nonUpgradeRes?.status).toBe(426)
    await webuiAdapter.stop()
    expect(capturedMount.isDetached).toBe(true)
  })

  it('supports HTTP action transport, HMAC-SHA1 webhook verification, and eager-small media preservation', async () => {
    const cdnBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x01, 0x02])
    let isCdnExpired = false
    const outboundRequests: Array<{ readonly url: string; readonly auth: string | null }> = []

    const mockFetch = async (input: URL | string, init?: RequestInit): Promise<Response> => {
      const url = typeof input === 'string' ? input : input.toString()
      if (url.startsWith('https://gchat.qpic.cn/')) {
        if (isCdnExpired) return new Response('gone', { status: 404 })
        return new Response(cdnBytes, {
          status: 200,
          headers: { 'content-type': 'image/png' },
        })
      }
      const headers = new Headers(init?.headers)
      outboundRequests.push({ url, auth: headers.get('authorization') })
      return new Response(JSON.stringify({ status: 'ok', retcode: 0, data: { message_id: 901 } }), {
        status: 200,
        headers: { 'content-type': 'application/json' },
      })
    }

    const inboundMessages: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundMessages.push(event))

    const httpConfig = OneBotConfigSchema.parse({
      mode: OneBotMode.HTTP,
      endpoint: 'http://127.0.0.1:5700',
      selfId: '30001',
      accessToken: 'http-secret-key',
      webhookSecret: 'hmac-secret-key',
      listen: { host: '127.0.0.1', port: 0, path: '/onebot/webhook', mountOnWebui: false },
      mediaCache: { policy: MediaCachePolicy.EAGER_SMALL },
    })

    const adapter = new OneBotHttpAdapter(kernel.root, httpConfig, { fetchFn: mockFetch })
    await adapter.start(new AbortController().signal)

    try {
      const port = adapter.listeningPort
      if (port === null) throw new Error('expected webhook server port')

      // Outbound HTTP action sends Bearer auth header.
      const sent = await kernel.root.protocol.send(
        { platform: 'onebot', botId: '30001', channelId: 'u-99', isDirect: true },
        'hello over http',
      )
      expect(sent.messageIds).toEqual(['901'])
      expect(outboundRequests[0]).toEqual({
        url: 'http://127.0.0.1:5700/send_private_msg',
        auth: 'Bearer http-secret-key',
      })

      // Tampered HMAC-SHA1 webhook signature is rejected with HTTP 401.
      const webhookPayload = JSON.stringify({
        post_type: 'message',
        message_type: 'private',
        self_id: 30001,
        user_id: 77777,
        message_id: 801,
        message: [{ type: 'image', data: { url: 'https://gchat.qpic.cn/expiring.png' } }],
      })
      const badRes = await fetch(`http://127.0.0.1:${port}/onebot/webhook`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-signature': 'sha1=deadbeef' },
        body: webhookPayload,
      })
      expect(badRes.status).toBe(401)

      // Valid HMAC-SHA1 signature succeeds and eagerly caches the whitelisted CDN image.
      const validSig = `sha1=${createHmac('sha1', 'hmac-secret-key').update(webhookPayload, 'utf8').digest('hex')}`
      const okRes = await fetch(`http://127.0.0.1:${port}/onebot/webhook`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-signature': validSig },
        body: webhookPayload,
      })
      expect(okRes.status).toBe(204)
      expect(inboundMessages).toHaveLength(1)
      expect(inboundMessages[0]?.target.isDirect).toBe(true)
      expect(inboundMessages[0]?.target.guildId).toBeUndefined()

      const cachedImage = inboundMessages[0]?.message.elements[0] as Element<'image'> | undefined
      expect(cachedImage?.type).toBe(ElementType.IMAGE)
      expect(cachedImage?.attrs.src.startsWith(INTERNAL_MEDIA_URI_PREFIX)).toBe(true)

      // Even after the remote QQ CDN returns 404, internal:media/<token> restores lossless bytes.
      isCdnExpired = true
      const restored = await kernel.root.protocol.resolveMedia(cachedImage?.attrs.src ?? '')
      expect(Array.from(restored.data)).toEqual(Array.from(cdnBytes))
      expect(restored.mime).toBe('image/png')

      // Non-whitelisted media host is rejected to prevent SSRF.
      const bot = kernel.root.protocol.getBot('onebot', '30001')
      const forwardCheck = new OneBotForwardWsAdapter(
        kernel.root,
        OneBotConfigSchema.parse({ mode: OneBotMode.WS, endpoint: 'ws://127.0.0.1:3001' }),
        { reconnectPolicy: { baseDelayMs: SHORT_RECONNECT_MS } },
      )
      await forwardCheck.stop()
      expect(bot).toBeInstanceOf(OneBotBot)
      if (bot instanceof OneBotBot) {
        await expect(bot.resolveOneBotMedia('http://127.0.0.1/secret.png')).rejects.toMatchObject({
          code: ProtocolErrorCode.INVALID_MEDIA_URI,
          httpStatus: 400,
        })
        await expect(
          bot.resolveOneBotMedia('https://gchat.qpic.cn/expiring.png', {
            timeoutMs: Number.NaN,
          }),
        ).rejects.toMatchObject({
          code: ProtocolErrorCode.INVALID_MEDIA_URI,
          httpStatus: 400,
        })
        await expect(
          bot.callAction('get_login_info', {}, { timeoutMs: Number.NaN }),
        ).rejects.toMatchObject({
          code: ProtocolErrorCode.UPSTREAM_FAILED,
          httpStatus: 400,
        })
      }
    } finally {
      await adapter.stop()
    }
  })

  it('maps HTTP 429 to PROTO_RATE_LIMITED, prevents ghost bot on aborted HTTP start, and awaits shared stopPromise', async () => {
    // 1) HTTP 429 maps to PROTO_RATE_LIMITED (429, retryable: true).
    const rateLimitedAdapter = new OneBotHttpAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        selfId: '30002',
        webhookSecret: 'http-rate-limit-secret',
      }),
      {
        fetchFn: async () =>
          new Response('too many', { status: 429, headers: { 'retry-after': '12' } }),
      },
    )
    await rateLimitedAdapter.start(new AbortController().signal)
    try {
      let caughtError: unknown
      try {
        await kernel.root.protocol.send(
          {
            platform: 'onebot',
            botId: '30002',
            channelId: 'g-429',
            guildId: 'g-429',
            isDirect: false,
          },
          'trigger 429',
        )
      } catch (error: unknown) {
        caughtError = error
      }
      expect(caughtError).toBeInstanceOf(AggregateError)
      const inner = (caughtError as AggregateError).errors[0]
      expect(ElysiaError.is(inner)).toBe(true)
      expect((inner as ElysiaError).code).toBe(ProtocolErrorCode.RATE_LIMITED)
      expect((inner as ElysiaError).httpStatus).toBe(429)
      expect((inner as ElysiaError).retryable).toBe(true)
    } finally {
      await rateLimitedAdapter.stop()
    }

    // 2) Aborting HTTP start() while get_login_info is in flight leaves ZERO ghost bot.
    const startAbortController = new AbortController()
    const releaseLogin = { resolve: null as (() => void) | null }
    const ghostCheckAdapter = new OneBotHttpAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        webhookSecret: 'http-ghost-check-secret',
      }),
      {
        fetchFn: () =>
          new Promise<Response>((resolve) => {
            releaseLogin.resolve = () =>
              resolve(
                new Response(
                  JSON.stringify({ status: 'ok', retcode: 0, data: { user_id: 30003 } }),
                  { status: 200, headers: { 'content-type': 'application/json' } },
                ),
              )
          }),
      },
    )
    const startTask = ghostCheckAdapter.start(startAbortController.signal)
    await waitForCondition(() => releaseLogin.resolve !== null)
    startAbortController.abort()
    releaseLogin.resolve?.()
    await startTask
    expect(kernel.root.protocol.getBot('onebot', '30003')).toBeUndefined()

    // 3) Concurrent stop() calls share stopPromise and wait until listening port is fully released.
    const reverseAdapter = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'hot-reload-secret',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/hot-reload', mountOnWebui: false },
      }),
    )
    const reverseAbort = new AbortController()
    await reverseAdapter.start(reverseAbort.signal)
    const boundPort = reverseAdapter.listeningPort
    if (boundPort === null) throw new Error('expected bound port')

    reverseAbort.abort() // triggers void this.stop()
    await reverseAdapter.stop() // MUST await the same stopPromise until server.close completes

    // Rebinding the exact same port immediately must succeed without EADDRINUSE.
    const reboundAdapter = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'hot-reload-secret',
        listen: {
          host: '127.0.0.1',
          port: boundPort,
          path: '/onebot/hot-reload',
          mountOnWebui: false,
        },
      }),
    )
    try {
      await reboundAdapter.start(new AbortController().signal)
      expect(reboundAdapter.listeningPort).toBe(boundPort)
    } finally {
      await reboundAdapter.stop()
    }
  })

  it('rejects OneBot HTTP and Reverse WS configs missing inbound credentials', async () => {
    expect(
      OneBotConfigSchema.safeParse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/webhook', mountOnWebui: false },
      }).success,
    ).toBe(false)
    expect(
      OneBotConfigSchema.safeParse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        webhookSecret: '   ',
      }).success,
    ).toBe(false)
    await expect(
      kernel.mountRootChild(RootChildGroup.BUSINESS, oneBotAdapterPlugin, {
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
      }),
    ).rejects.toThrow()
    expect(
      OneBotConfigSchema.safeParse({
        mode: OneBotMode.WS_REVERSE,
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/ws', mountOnWebui: false },
      }).success,
    ).toBe(false)
    expect(
      OneBotConfigSchema.safeParse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: '   ',
      }).success,
    ).toBe(false)
    expect(
      OneBotConfigSchema.safeParse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        accessToken: 'http-bearer-only',
      }).success,
    ).toBe(true)
  })

  it('rejects allowInsecureLocalOnly on non-loopback hosts and permits it on loopback hosts', () => {
    for (const nonLoopbackHost of ['0.0.0.0', '::', '192.168.1.25']) {
      expect(
        OneBotConfigSchema.safeParse({
          mode: OneBotMode.HTTP,
          endpoint: 'http://127.0.0.1:5700',
          allowInsecureLocalOnly: true,
          listen: { host: nonLoopbackHost, port: 0, path: '/onebot/webhook', mountOnWebui: false },
        }).success,
      ).toBe(false)
      expect(
        OneBotConfigSchema.safeParse({
          mode: OneBotMode.WS_REVERSE,
          allowInsecureLocalOnly: true,
          listen: { host: nonLoopbackHost, port: 0, path: '/onebot/ws', mountOnWebui: false },
        }).success,
      ).toBe(false)
      expect(
        OneBotConfigSchema.safeParse({
          mode: OneBotMode.WS_REVERSE,
          accessToken: 'valid-token',
          allowInsecureLocalOnly: true,
          listen: { host: nonLoopbackHost, port: 0, path: '/onebot/ws', mountOnWebui: false },
        }).success,
      ).toBe(false)
    }

    for (const loopbackHost of ['127.0.0.1', '::1', 'localhost']) {
      expect(
        OneBotConfigSchema.safeParse({
          mode: OneBotMode.WS_REVERSE,
          allowInsecureLocalOnly: true,
          listen: { host: loopbackHost, port: 0, path: '/onebot/ws', mountOnWebui: false },
        }).success,
      ).toBe(true)
      expect(
        OneBotConfigSchema.safeParse({
          mode: OneBotMode.HTTP,
          endpoint: 'http://127.0.0.1:5700',
          allowInsecureLocalOnly: true,
          listen: { host: loopbackHost, port: 0, path: '/onebot/webhook', mountOnWebui: false },
        }).success,
      ).toBe(true)
    }
  })

  it('fails closed with 401 at runtime for unconfigured HTTP webhooks and non-loopback dev bypass', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    const samplePayload = buildPrivateWebhookPayload(31001, 90001, 'forged webhook event')
    const unconfiguredConfig: OneBotConfig = {
      ...OneBotConfigSchema.parse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        selfId: '31001',
        webhookSecret: 'temp-secret',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/webhook', mountOnWebui: false },
      }),
      webhookSecret: undefined,
      accessToken: undefined,
      allowInsecureLocalOnly: false,
    }
    const unconfiguredHttp = new OneBotHttpAdapter(kernel.root, unconfiguredConfig)
    await unconfiguredHttp.start(new AbortController().signal)
    try {
      const response = await fetch(
        `http://127.0.0.1:${unconfiguredHttp.listeningPort}/onebot/webhook`,
        { method: 'POST', headers: { 'content-type': 'application/json' }, body: samplePayload },
      )
      expect(response.status).toBe(HTTP_STATUS_UNAUTHORIZED)
      expect(await unconfiguredHttp.handleWebhookPayload(Buffer.from(samplePayload, 'utf8'))).toBe(
        HTTP_STATUS_UNAUTHORIZED,
      )
      expect(inboundEvents).toHaveLength(0)
    } finally {
      await unconfiguredHttp.stop()
    }

    const unsafeNonLoopback = new OneBotHttpAdapter(kernel.root, {
      ...unconfiguredConfig,
      allowInsecureLocalOnly: true,
      listen: { host: '0.0.0.0', port: 0, path: '/onebot/webhook', mountOnWebui: false },
    })
    expect(await unsafeNonLoopback.handleWebhookPayload(Buffer.from(samplePayload, 'utf8'))).toBe(
      HTTP_STATUS_UNAUTHORIZED,
    )
  })

  it('authenticates HTTP webhooks via Bearer accessToken when webhookSecret is omitted', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    const samplePayload = buildPrivateWebhookPayload(31002, 90002, 'bearer authenticated event')
    const bearerHttp = new OneBotHttpAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        selfId: '31002',
        accessToken: 'http-bearer-secret',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/webhook', mountOnWebui: false },
      }),
    )
    await bearerHttp.start(new AbortController().signal)
    try {
      const hookUrl = `http://127.0.0.1:${bearerHttp.listeningPort}/onebot/webhook`
      expect((await fetch(hookUrl, { method: 'POST', body: samplePayload })).status).toBe(
        HTTP_STATUS_UNAUTHORIZED,
      )
      expect(
        (
          await fetch(hookUrl, {
            method: 'POST',
            headers: { authorization: 'Bearer wrong-token' },
            body: samplePayload,
          })
        ).status,
      ).toBe(HTTP_STATUS_UNAUTHORIZED)
      expect(
        (
          await fetch(hookUrl, {
            method: 'POST',
            headers: { authorization: 'Bearer http-bearer-secret' },
            body: samplePayload,
          })
        ).status,
      ).toBe(HTTP_STATUS_NO_CONTENT)
      expect(inboundEvents).toHaveLength(1)
    } finally {
      await bearerHttp.stop()
    }
  })

  it('closes unconfigured Reverse WS connections with 4001 and permits loopback allowInsecureLocalOnly', async () => {
    const unconfiguredReverse = new OneBotReverseWsAdapter(kernel.root, {
      ...OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'temp-rev-token',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/ws', mountOnWebui: false },
      }),
      accessToken: undefined,
      allowInsecureLocalOnly: false,
    })
    await unconfiguredReverse.start(new AbortController().signal)
    const rejectedClient = new WebSocket(
      `ws://127.0.0.1:${unconfiguredReverse.listeningPort}/onebot/ws`,
      { headers: { 'x-self-id': '32001' } },
    )
    try {
      expect((await waitForWsClose(rejectedClient)).code).toBe(WS_UNAUTHORIZED_CLOSE_CODE)
      expect(kernel.root.protocol.getBot('onebot', '32001')).toBeUndefined()
    } finally {
      rejectedClient.terminate()
      await unconfiguredReverse.stop()
    }

    const localDevReverse = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        allowInsecureLocalOnly: true,
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/ws', mountOnWebui: false },
      }),
    )
    await localDevReverse.start(new AbortController().signal)
    const localDevClient = new WebSocket(
      `ws://127.0.0.1:${localDevReverse.listeningPort}/onebot/ws`,
      { headers: { 'x-self-id': '32002' } },
    )
    try {
      await waitForCondition(
        () => kernel.root.protocol.getBot('onebot', '32002')?.status === LoginStatus.ONLINE,
      )
    } finally {
      localDevClient.terminate()
      await localDevReverse.stop()
    }
  })

  it('closes duplicate selfId Reverse WS connections with 4009 without crashing while original bot stays online', async () => {
    const uncaught = captureUncaughtExceptions()
    const primary = createLoopbackReverseAdapter(kernel, 'primary-secret', '/onebot/primary')
    const secondary = createLoopbackReverseAdapter(kernel, 'secondary-secret', '/onebot/secondary')
    let primaryClient: WebSocket | null = null
    let duplicateClient: WebSocket | null = null
    try {
      await primary.start(new AbortController().signal)
      await secondary.start(new AbortController().signal)
      primaryClient = connectReverseClientWithAck(
        primary.listeningPort ?? 0,
        '/onebot/primary',
        'primary-secret',
        '40001',
        4091,
      )
      await waitForCondition(
        () => kernel.root.protocol.getBot('onebot', '40001')?.status === LoginStatus.ONLINE,
      )

      duplicateClient = new WebSocket(
        `ws://127.0.0.1:${secondary.listeningPort}/onebot/secondary`,
        {
          headers: { authorization: 'Bearer secondary-secret', 'x-self-id': '40001' },
        },
      )
      expect(await waitForWsClose(duplicateClient)).toEqual({
        code: WS_BOT_CONFLICT_CLOSE_CODE,
        reason: 'bot registration conflict',
      })
      expect(uncaught.errors).toHaveLength(0)
      expect(kernel.root.protocol.getBot('onebot', '40001')?.status).toBe(LoginStatus.ONLINE)
      const delivery = await kernel.root.protocol.send(
        { platform: 'onebot', botId: '40001', channelId: 'u-alive', isDirect: true },
        'still alive after duplicate selfId',
      )
      expect(delivery.messageIds).toEqual(['4091'])
      expect(JSON.stringify(kernel.logBuffer.queryAfter(0).items)).toContain(
        'bot registration conflict',
      )
    } finally {
      uncaught.dispose()
      primaryClient?.terminate()
      duplicateClient?.terminate()
      await secondary.stop()
      await primary.stop()
    }
  })

  it('catches duplicate selfId on WebUI registerPublicApp reverse WS upgrade with 4009 without throwing', async () => {
    let mountedOptions: OneBotWebuiPublicAppOptions | undefined
    kernel.root.provide('webui' as never, {
      registerPublicApp(_basePath, _subApp, options) {
        mountedOptions = options
        return () => {}
      },
    } satisfies WebuiWsHostSeam)
    const webuiAdapter = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'webui-conflict-secret',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/webui-dup', mountOnWebui: true },
      }),
    )
    const seedBot = new OneBotBot(kernel.root, '40009', {
      rateLimiter: undefined as never,
      config: OneBotConfigSchema.parse({ mode: OneBotMode.WS, endpoint: 'ws://127.0.0.1:3001' }),
    })
    const disposeSeed = kernel.root.protocol.registerBot(seedBot)

    // Real HTTP server delegating upgrades with the exact WebuiService.registerPublicApp onUpgrade contract
    // (stripping Authorization header while preserving query string and X-Self-ID).
    const hostServer = createServer()
    hostServer.on('upgrade', (request, socket, head) => {
      const sanitizedHeaders: Record<string, string | readonly string[] | undefined> = {}
      for (const [key, value] of Object.entries(request.headers)) {
        if (key.toLowerCase() === 'authorization') continue
        sanitizedHeaders[key.toLowerCase()] = value
      }
      const pathname = new URL(request.url ?? '/', 'http://127.0.0.1').pathname
      void mountedOptions?.onUpgrade?.({
        request: { url: request.url, method: request.method, headers: sanitizedHeaders },
        socket,
        head,
        pathname,
      })
    })
    await new Promise<void>((resolve) => hostServer.listen(0, '127.0.0.1', resolve))
    const hostPort = (hostServer.address() as AddressInfo).port
    await webuiAdapter.start(new AbortController().signal)

    const clients: WebSocket[] = []
    try {
      // 1) Duplicate selfId 40009 closes with 4009 without crashing.
      const dupClient = new WebSocket(
        `ws://127.0.0.1:${hostPort}/public/adapter-onebot/onebot/webui-dup?access_token=webui-conflict-secret`,
        { headers: { 'x-self-id': '40009' } },
      )
      clients.push(dupClient)
      expect(await waitForWsClose(dupClient)).toEqual({
        code: WS_BOT_CONFLICT_CLOSE_CODE,
        reason: 'bot registration conflict',
      })

      // 2) Fresh selfId 40019 connects cleanly over WebUI registerPublicApp and comes ONLINE.
      const okClient = new WebSocket(
        `ws://127.0.0.1:${hostPort}/public/adapter-onebot/onebot/webui-dup?access_token=webui-conflict-secret`,
        { headers: { 'x-self-id': '40019' } },
      )
      clients.push(okClient)
      await waitForCondition(
        () => kernel.root.protocol.getBot('onebot', '40019')?.status === LoginStatus.ONLINE,
      )

      // 3) Unmatched subpath under /public/adapter-onebot is rejected with 404 before WS upgrade.
      const wrongPathStatus = await new Promise<number>((resolve, reject) => {
        const wrongClient = new WebSocket(
          `ws://127.0.0.1:${hostPort}/public/adapter-onebot/wrong?access_token=webui-conflict-secret`,
          { headers: { 'x-self-id': '40020' } },
        )
        wrongClient.on('error', () => {})
        wrongClient.once('unexpected-response', (_req, res) => {
          res.resume()
          resolve(res.statusCode ?? 0)
        })
        wrongClient.once('open', () => {
          clients.push(wrongClient)
          reject(new Error('expected 404 rejection'))
        })
      })
      expect(wrongPathStatus).toBe(404)
    } finally {
      for (const client of clients) client.terminate()
      disposeSeed()
      await webuiAdapter.stop()
      await new Promise<void>((resolve) => hostServer.close(() => resolve()))
    }
  })

  it('isolates arbitrary synchronous Reverse WS registration errors with close 1011 and zero uncaughtException', async () => {
    const uncaught = captureUncaughtExceptions()
    const adapter = createLoopbackReverseAdapter(kernel, 'sync-error-secret', '/onebot/sync-err')
    const originalRegisterBot = kernel.root.protocol.registerBot.bind(kernel.root.protocol)
    let client: WebSocket | null = null
    try {
      await adapter.start(new AbortController().signal)
      kernel.root.protocol.registerBot = (() => {
        throw new Error('simulated sync registration failure')
      }) as typeof kernel.root.protocol.registerBot
      client = new WebSocket(`ws://127.0.0.1:${adapter.listeningPort}/onebot/sync-err`, {
        headers: { authorization: 'Bearer sync-error-secret', 'x-self-id': '40010' },
      })
      expect((await waitForWsClose(client)).code).toBe(WS_INTERNAL_ERROR_CLOSE_CODE)
      expect(uncaught.errors).toHaveLength(0)
      expect(JSON.stringify(kernel.logBuffer.queryAfter(0).items)).toContain(
        'simulated sync registration failure',
      )
    } finally {
      kernel.root.protocol.registerBot = originalRegisterBot
      uncaught.dispose()
      client?.terminate()
      await adapter.stop()
    }
  })

  it('closes forward WS socket on get_login_info failure to reconnect, binds lazy-registered bot transport, accepts status:"async", and declares OneBot v11 only', async () => {
    // 1) Forward WS: attempt #1 fails get_login_info -> actively closes socket & reconnects -> attempt #2 succeeds and handles status:"async".
    let loginAttempts = 0
    let firstSocketCloseCode: number | null = null
    const mockServer = await startMockOneBotServer((call, socket) => {
      if (call.action === 'get_login_info') {
        loginAttempts += 1
        if (loginAttempts === 1) {
          socket.once('close', (code) => {
            firstSocketCloseCode = code
          })
          socket.send(
            JSON.stringify({
              status: 'failed',
              retcode: 1403,
              data: null,
              wording: 'temporary auth boot failure',
              echo: call.echo,
            }),
          )
          return
        }
        socket.send(
          JSON.stringify({
            status: 'ok',
            retcode: 0,
            data: { user_id: 50001, nickname: 'RecoveredBot' },
            echo: call.echo,
          }),
        )
        return
      }
      if (call.action === 'send_group_msg') {
        socket.send(
          JSON.stringify({
            status: 'async',
            retcode: ONEBOT_ASYNC_RETCODE,
            data: null,
            echo: call.echo,
          }),
        )
      }
    })

    const forwardAdapter = new OneBotForwardWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS,
        endpoint: `ws://127.0.0.1:${mockServer.port}`,
      }),
      { reconnectPolicy: { baseDelayMs: SHORT_RECONNECT_MS, maxDelayMs: 300, jitterRatio: 0 } },
    )
    const ctrl = new AbortController()
    try {
      await forwardAdapter.start(ctrl.signal)
      await waitForCondition(
        () =>
          loginAttempts >= 2 &&
          kernel.root.protocol.getBot('onebot', '50001')?.status === LoginStatus.ONLINE,
      )
      expect(firstSocketCloseCode).toBe(WS_INTERNAL_ERROR_CLOSE_CODE)
      expect(mockServer.sockets.length).toBeGreaterThanOrEqual(2)

      // Outbound send succeeding on OneBot async response (status: 'async', retcode: 1, data: null).
      const asyncSend = await kernel.root.protocol.send(
        {
          platform: 'onebot',
          botId: '50001',
          channelId: '77777',
          guildId: '77777',
          isDirect: false,
        },
        'async ws delivery',
      )
      expect(asyncSend.chunksSent).toBe(1)
      expect(asyncSend.messageIds).toHaveLength(1)
    } finally {
      ctrl.abort()
      await forwardAdapter.stop()
      await mockServer.close()
    }

    // 2) Lazy registration via early inbound event binds activeSocket transport and ONLINE immediately.
    const lazyActions: RecordedOneBotCall[] = []
    const lazyServer = await startMockOneBotServer((call, socket) => {
      lazyActions.push(call)
      if (call.action === 'get_login_info') {
        // Deliberately push an early inbound event carrying self_id before answering get_login_info.
        socket.send(
          JSON.stringify({
            post_type: 'message',
            message_type: 'private',
            self_id: 50005,
            user_id: 9001,
            message_id: 1,
            message: 'early ping',
          }),
        )
        return
      }
      if (call.action === 'send_private_msg') {
        socket.send(
          JSON.stringify({
            status: 'ok',
            retcode: 0,
            data: { message_id: 505 },
            echo: call.echo,
          }),
        )
      }
    })
    const lazyAdapter = new OneBotForwardWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS,
        endpoint: `ws://127.0.0.1:${lazyServer.port}`,
        actionTimeoutMs: 5_000,
      }),
    )
    const lazyCtrl = new AbortController()
    let lazyReplyIds: readonly string[] = []
    kernel.root.on('protocol/message', (event) => {
      if (event.botId !== '50005') return
      void kernel.root.protocol.send(event.target, 'instant lazy reply').then((res) => {
        lazyReplyIds = res.messageIds
      })
    })
    try {
      await lazyAdapter.start(lazyCtrl.signal)
      await waitForCondition(() => lazyReplyIds.length === 1)
      expect(kernel.root.protocol.getBot('onebot', '50005')?.status).toBe(LoginStatus.ONLINE)
      expect(lazyReplyIds).toEqual(['505'])
    } finally {
      lazyCtrl.abort()
      await lazyAdapter.stop()
      await lazyServer.close()
    }

    // 3) HTTP mode also accepts status: "async" / retcode: 1 as success.
    const asyncHttpAdapter = new OneBotHttpAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.HTTP,
        endpoint: 'http://127.0.0.1:5700',
        selfId: '50009',
        accessToken: 'async-http-secret',
      }),
      {
        fetchFn: async () =>
          new Response(
            JSON.stringify({ status: 'async', retcode: ONEBOT_ASYNC_RETCODE, data: null }),
            { status: 200, headers: { 'content-type': 'application/json' } },
          ),
      },
    )
    await asyncHttpAdapter.start(new AbortController().signal)
    try {
      const httpAsyncResult = await kernel.root.protocol.send(
        { platform: 'onebot', botId: '50009', channelId: 'u-1', isDirect: true },
        'async http delivery',
      )
      expect(httpAsyncResult.chunksSent).toBe(1)
    } finally {
      await asyncHttpAdapter.stop()
    }

    // 4) package.json accurately declares OneBot v11 without unimplemented v12 claims.
    const manifestPath = path.resolve(
      path.dirname(fileURLToPath(import.meta.url)),
      '../package.json',
    )
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
      readonly description: string
      readonly elysia: { readonly description: string }
    }
    expect(manifest.description).toContain('OneBot v11')
    expect(manifest.description).not.toContain('v12')
    expect(manifest.elysia.description).toContain('OneBot v11')
    expect(manifest.elysia.description).not.toContain('v12')
  })
  it('O1-M6/M7/M8: enforces reverse-WS ping/pong watchdog, preserves per-channel eager-small message order, and supports on-demand resolveInboundMedia', async () => {
    // 1. Reverse-WS ping/pong half-open watchdog closes silent clients with 4000
    const watchdogAdapter = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'watchdog-secret',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/watchdog', mountOnWebui: false },
      }),
      { reverseHeartbeatIntervalMs: 40, reverseHeartbeatTimeoutMs: 60 },
    )
    await watchdogAdapter.start(new AbortController().signal)
    let silentClient: WebSocket | null = null
    try {
      silentClient = new WebSocket(
        `ws://127.0.0.1:${String(watchdogAdapter.listeningPort)}/onebot/watchdog`,
        {
          headers: { authorization: 'Bearer watchdog-secret', 'x-self-id': '777001' },
          autoPong: false,
        },
      )
      const closeInfo = await waitForWsClose(silentClient)
      expect(closeInfo.code).toBe(4000)
      await waitForCondition(
        () =>
          kernel.root.protocol.getBot(ONEBOT_PLATFORM, '777001')?.status === LoginStatus.OFFLINE,
      )
    } finally {
      silentClient?.terminate()
      await watchdogAdapter.stop()
    }

    // 2. Per-channel serialization keeps message order intact under eager-small slow download
    const orderedIds: string[] = []
    kernel.root.on('protocol/message', (event) => {
      if (event.botId === '777002') orderedIds.push(event.message.id)
    })

    const eagerAdapter = new OneBotReverseWsAdapter(
      kernel.root,
      OneBotConfigSchema.parse({
        mode: OneBotMode.WS_REVERSE,
        accessToken: 'order-secret',
        listen: { host: '127.0.0.1', port: 0, path: '/onebot/order', mountOnWebui: false },
        mediaCache: {
          policy: 'eager-small',
          allowedHosts: ['multimedia.nt.qq.com.cn'],
        },
      }),
      {
        reverseHeartbeatIntervalMs: 0,
        fetchFn: async () => {
          await new Promise((resolve) => setTimeout(resolve, 70))
          return new Response(new Uint8Array([1, 2, 3, 4]), {
            status: 200,
            headers: { 'content-type': 'image/png' },
          })
        },
      },
    )
    await eagerAdapter.start(new AbortController().signal)
    const orderClient = new WebSocket(
      `ws://127.0.0.1:${String(eagerAdapter.listeningPort)}/onebot/order`,
      { headers: { authorization: 'Bearer order-secret', 'x-self-id': '777002' } },
    )
    try {
      await new Promise<void>((resolve) => orderClient.once('open', () => resolve()))
      // Frame 1 has slow eager image download; Frame 2 is plain text right after in same group
      orderClient.send(
        JSON.stringify({
          post_type: 'message',
          message_type: 'group',
          self_id: 777002,
          group_id: 9001,
          user_id: 1001,
          message_id: 101,
          message: '[CQ:image,url=https://multimedia.nt.qq.com.cn/slow.png]',
        }),
      )
      orderClient.send(
        JSON.stringify({
          post_type: 'message',
          message_type: 'group',
          self_id: 777002,
          group_id: 9001,
          user_id: 1001,
          message_id: 102,
          message: 'second plain message',
        }),
      )
      await waitForCondition(() => orderedIds.length === 2)
      expect(orderedIds).toEqual(['101', '102'])

      // 3. On-demand resolveInboundMedia caches whitelisted QQ CDN URL into internal:media/
      const onDemandBot = new OneBotBot(kernel.root, '777003', {
        rateLimiter: new OneBotGuildRateLimiter({}),
        config: OneBotConfigSchema.parse({
          mode: OneBotMode.WS,
          endpoint: 'ws://127.0.0.1:3001',
          mediaCache: { policy: 'on-demand', allowedHosts: ['multimedia.nt.qq.com.cn'] },
        }),
        fetchFn: async () =>
          new Response(new Uint8Array([9, 8, 7]), {
            status: 200,
            headers: { 'content-type': 'image/png' },
          }),
      })
      const resolved = await onDemandBot.resolveInboundMedia([
        h.image('https://multimedia.nt.qq.com.cn/pic.png'),
      ])
      expect((resolved[0] as { readonly attrs: { readonly src: string } }).attrs.src).toMatch(
        /^internal:media\//,
      )
    } finally {
      orderClient.terminate()
      await eagerAdapter.stop()
    }
  })

  it('exercises default un-mocked fetchPinnedWhitelistedMedia SSRF guard against a real loopback HTTP server', async () => {
    let serverHitCount = 0
    const mediaServer = createServer((_req, res) => {
      serverHitCount += 1
      res.writeHead(200, { 'content-type': 'image/png' })
      res.end(Buffer.from([0x89, 0x50, 0x4e, 0x47]))
    })
    await new Promise<void>((resolve) => mediaServer.listen(0, '127.0.0.1', () => resolve()))
    const port = (mediaServer.address() as AddressInfo).port

    try {
      // Omit fetchFn completely so OneBotBot takes the real default fetchPinnedWhitelistedMedia path.
      const defaultPinnedBot = new OneBotBot(kernel.root, '777004', {
        rateLimiter: new OneBotGuildRateLimiter({}),
        config: OneBotConfigSchema.parse({
          mode: OneBotMode.WS,
          endpoint: 'ws://127.0.0.1:3001',
          mediaCache: { policy: 'on-demand', allowedHosts: ['127.0.0.1'] },
        }),
      })

      await expect(
        defaultPinnedBot.resolveOneBotMedia(`http://127.0.0.1:${String(port)}/pic.png`),
      ).rejects.toMatchObject({
        code: ProtocolErrorCode.INVALID_MEDIA_URI,
      })
      // Pinned SSRF guard MUST block loopback BEFORE sending any HTTP request to the loopback server.
      expect(serverHitCount).toBe(0)
    } finally {
      await new Promise<void>((resolve) => mediaServer.close(() => resolve()))
    }
  })
})

function captureUncaughtExceptions(): {
  readonly errors: Error[]
  readonly dispose: () => void
} {
  const errors: Error[] = []
  const listener = (error: Error): void => {
    errors.push(error)
  }
  process.on('uncaughtException', listener)
  return {
    errors,
    dispose: () => {
      process.off('uncaughtException', listener)
    },
  }
}

function buildPrivateWebhookPayload(selfId: number, userId: number, text: string): string {
  return JSON.stringify({
    post_type: 'message',
    message_type: 'private',
    self_id: selfId,
    user_id: userId,
    message_id: userId,
    message: text,
  })
}

function waitForWsClose(
  socket: WebSocket,
): Promise<{ readonly code: number; readonly reason: string }> {
  return new Promise((resolve) => {
    socket.once('close', (code, reason) => resolve({ code, reason: reason.toString('utf8') }))
  })
}

function createLoopbackReverseAdapter(
  kernel: KernelHandle,
  accessToken: string,
  path: string,
): OneBotReverseWsAdapter {
  return new OneBotReverseWsAdapter(
    kernel.root,
    OneBotConfigSchema.parse({
      mode: OneBotMode.WS_REVERSE,
      accessToken,
      listen: { host: '127.0.0.1', port: 0, path, mountOnWebui: false },
    }),
  )
}

function connectReverseClientWithAck(
  port: number,
  path: string,
  accessToken: string,
  selfId: string,
  ackMessageId: number,
): WebSocket {
  const client = new WebSocket(`ws://127.0.0.1:${port}${path}`, {
    headers: { authorization: `Bearer ${accessToken}`, 'x-self-id': selfId },
  })
  client.on('message', (raw) => {
    const call = JSON.parse(raw.toString('utf8')) as RecordedOneBotCall
    client.send(
      JSON.stringify({
        status: 'ok',
        retcode: 0,
        data: { message_id: ackMessageId },
        echo: call.echo,
      }),
    )
  })
  return client
}
