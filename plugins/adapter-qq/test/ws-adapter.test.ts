import type { AddressInfo } from 'node:net'
import { Context } from '@elysia-ai/kernel'
import {
  type Element,
  type GuildMemberChangedEvent,
  type InboundMessageEvent,
  type InteractionEvent,
  LoginStatus,
  type MessageDeletedEvent,
  ProtocolService,
  type RequestEvent,
} from '@elysia-ai/protocol'
import { describe, expect, it } from 'vitest'
import { type WebSocket, WebSocketServer } from 'ws'
import { QQConfigSchema, type QQFetchLike, QQIntents, QQOpcode, QQWsAdapter } from '../src/index.ts'

const LOOPBACK_HOST = '127.0.0.1'
const DEFAULT_WAIT_TIMEOUT_MS = 3_000
const WAIT_POLL_INTERVAL_MS = 15
const WS_ZOMBIE_CLOSE_CODE = 4000
const TEST_TOKEN_EXPIRES_IN_SECONDS = 7200

function waitForCondition(
  predicate: () => boolean,
  timeoutMs = DEFAULT_WAIT_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  return new Promise((resolve, reject) => {
    const check = (): void => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() > deadline) {
        reject(new Error('Timed out waiting for condition'))
        return
      }
      setTimeout(check, WAIT_POLL_INTERVAL_MS)
    }
    check()
  })
}

async function startTestWsServer(): Promise<{
  readonly server: WebSocketServer
  readonly port: number
  readonly close: () => Promise<void>
}> {
  const server = new WebSocketServer({ host: LOOPBACK_HOST, port: 0 })
  await new Promise<void>((resolve) => server.once('listening', () => resolve()))
  const port = (server.address() as AddressInfo).port
  return {
    server,
    port,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  }
}

function sendJsonFrame(socket: WebSocket, frame: unknown): void {
  socket.send(JSON.stringify(frame))
}

function sendDispatchFrame(
  socket: WebSocket,
  seq: number,
  eventType: string,
  payload: unknown,
  eventId?: string,
): void {
  sendJsonFrame(socket, {
    op: QQOpcode.DISPATCH,
    s: seq,
    ...(eventId !== undefined ? { id: eventId } : {}),
    t: eventType,
    d: payload,
  })
}

describe('QQWsAdapter lifecycle & dispatch decoding', () => {
  it('completes Hello -> Identify -> Ready, decodes all event families, handles Reconnect/Resume & Invalid Session', async () => {
    const ctx = new Context()
    new ProtocolService(ctx)

    const messages: InboundMessageEvent[] = []
    const deletions: MessageDeletedEvent[] = []
    const interactions: InteractionEvent[] = []
    const memberChanges: GuildMemberChangedEvent[] = []
    const requests: RequestEvent[] = []
    ctx.on('protocol/message', (event) => messages.push(event))
    ctx.on('protocol/message-deleted', (event) => deletions.push(event))
    ctx.on('protocol/interaction', (event) => interactions.push(event))
    ctx.on('protocol/guild-member-changed', (event) => memberChanges.push(event))
    ctx.on('protocol/request', (event) => requests.push(event))

    const serverSockets: WebSocket[] = []
    const receivedFrames: Array<{ op: number; d?: Record<string, unknown> }> = []
    const wsServer = await startTestWsServer()

    wsServer.server.on('connection', (socket) => {
      serverSockets.push(socket)
      socket.on('message', (rawFrame) => {
        receivedFrames.push(
          JSON.parse(rawFrame.toString()) as { op: number; d?: Record<string, unknown> },
        )
      })
      sendJsonFrame(socket, { op: QQOpcode.HELLO, d: { heartbeat_interval: 120 } })
    })

    const fetchCalls: string[] = []
    const fetchImpl: QQFetchLike = async (input) => {
      const url = String(input)
      fetchCalls.push(url)
      if (url.endsWith('/getAppAccessToken')) {
        return new Response(
          JSON.stringify({ access_token: 'tok-ws-1', expires_in: TEST_TOKEN_EXPIRES_IN_SECONDS }),
          { status: 200 },
        )
      }
      if (url.endsWith('/users/@me')) {
        return new Response(
          JSON.stringify({ id: '102030', username: 'QQTestBot', union_openid: 'UNION_SELF' }),
          { status: 200 },
        )
      }
      return new Response('{}', { status: 200 })
    }

    const config = QQConfigSchema.parse({
      appId: '102030',
      secret: 'ws-secret',
      botType: 'private',
      mode: 'websocket',
      ws: {
        gatewayUrl: `ws://${LOOPBACK_HOST}:${wsServer.port}`,
        intents: QQIntents.GUILDS | QQIntents.GUILD_MESSAGES | QQIntents.GROUP_AND_C2C_EVENT,
        reconnectBaseDelayMs: 50,
        reconnectMaxDelayMs: 100,
        heartbeatTimeoutMs: 180,
      },
    })

    const adapter = new QQWsAdapter(ctx, config, {
      fetchImpl,
      reconnectPolicy: { baseDelayMs: 50, maxDelayMs: 100, jitterRatio: 0 },
    })
    const controller = new AbortController()
    await adapter.start(controller.signal)

    try {
      await waitForCondition(() => receivedFrames.some((frame) => frame.op === QQOpcode.IDENTIFY))
      const firstSocket = serverSockets[0]
      if (firstSocket === undefined) throw new Error('expected first socket')

      sendDispatchFrame(firstSocket, 1, 'READY', {
        session_id: 'sess-alpha',
        user: { id: '102030', username: 'QQTestBot' },
      })
      await waitForCondition(() => adapter.bot?.status === LoginStatus.ONLINE)
      expect(adapter.bot?.selfOpenid).toBe('UNION_SELF')

      await waitForCondition(() => receivedFrames.some((frame) => frame.op === QQOpcode.HEARTBEAT))
      sendJsonFrame(firstSocket, { op: QQOpcode.HEARTBEAT_ACK })

      sendDispatchFrame(
        firstSocket,
        2,
        'GROUP_MESSAGE_CREATE',
        {
          id: 'gm-1',
          group_openid: 'G_1',
          content: 'hello',
          author: { member_openid: 'UNION_SELF', username: 'Bot' },
          message_scene: { ext: ['msg_idx=REF_OWN', 'ref_msg_idx=REF_Q'] },
          msg_elements: [{ text: 'quoted text', author_id: 'U_Q' }],
        },
        'd-grp-1',
      )

      // Private bot AT_MESSAGE_CREATE is intentionally skipped to avoid duplication with MESSAGE_CREATE.
      sendDispatchFrame(
        firstSocket,
        3,
        'AT_MESSAGE_CREATE',
        { id: 'am-skip', guild_id: 'GLD_1', channel_id: 'CH_1', content: 'dup' },
        'd-at-skip',
      )

      sendDispatchFrame(
        firstSocket,
        4,
        'MESSAGE_CREATE',
        {
          id: 'gm-guild',
          guild_id: 'GLD_1',
          channel_id: 'CH_1',
          content: '<@!102030> see <#CH_2> @everyone',
          author: { id: 'U_GUILD', username: 'Bob' },
          attachments: [
            { content_type: 'image/png', url: 'cdn.qpic.cn/pic.png', filename: 'pic.png' },
          ],
        },
        'd-msg-guild',
      )

      sendDispatchFrame(
        firstSocket,
        5,
        'DIRECT_MESSAGE_CREATE',
        {
          id: 'dm-1',
          guild_id: 'DMG_9',
          channel_id: 'DMC_9',
          content: 'secret dm',
          author: { id: 'U_DM' },
        },
        'd-dms-1',
      )

      sendDispatchFrame(
        firstSocket,
        6,
        'INTERACTION_CREATE',
        {
          id: 'int-1',
          chat_type: 1,
          group_openid: 'G_1',
          group_member_openid: 'U_BTN',
          data: { resolved: { button_data: 'approve_1', message_id: 'gm-1' } },
        },
        'd-int-1',
      )

      sendDispatchFrame(
        firstSocket,
        7,
        'MESSAGE_DELETE',
        { message: { id: 'gm-guild', guild_id: 'GLD_1', channel_id: 'CH_1' } },
        'd-del-1',
      )
      sendDispatchFrame(
        firstSocket,
        8,
        'GROUP_MEMBER_ADD',
        { group_openid: 'G_1', member_openid: 'U_NEW' },
        'd-mem-1',
      )
      sendDispatchFrame(
        firstSocket,
        9,
        'GUILD_MEMBER_UPDATE',
        { guild_id: 'GLD_1', user: { id: 'U_GUILD' }, nick: 'NewNick' },
        'd-mem-2',
      )
      sendDispatchFrame(
        firstSocket,
        10,
        'GROUP_JOIN_REQUEST',
        { request_id: 'jr-1', group_openid: 'G_1', member_openid: 'U_JOIN', reason: 'hi' },
        'd-req-1',
      )
      sendDispatchFrame(firstSocket, 11, 'FRIEND_ADD', { user_openid: 'U_FRIEND' }, 'd-req-2')
      sendDispatchFrame(
        firstSocket,
        12,
        'GROUP_ADD_ROBOT',
        { group_openid: 'G_NEW', op_member_openid: 'U_ADMIN' },
        'd-req-3',
      )

      await waitForCondition(
        () =>
          messages.length === 3 &&
          deletions.length === 1 &&
          interactions.length === 1 &&
          memberChanges.length === 2 &&
          requests.length === 3,
      )

      expect(messages[0]?.author.isSelf).toBe(true)
      expect(messages[0]?.message.quote?.text).toBe('quoted text')
      expect(messages[1]?.target.channelId).toBe('guild:CH_1')
      const imageElement = messages[1]?.message.elements.find((element) => element.type === 'image')
      expect(
        imageElement?.type === 'image' ? (imageElement as Element<'image'>).attrs.src : '',
      ).toBe('https://cdn.qpic.cn/pic.png')
      expect(messages[2]?.target.channelId).toBe('dms:DMG_9:DMC_9')
      expect(fetchCalls.some((url) => url.endsWith('/interactions/int-1'))).toBe(true)

      sendJsonFrame(firstSocket, { op: QQOpcode.RECONNECT })
      await waitForCondition(() => receivedFrames.some((frame) => frame.op === QQOpcode.RESUME))
      const resumeFrame = receivedFrames.find((frame) => frame.op === QQOpcode.RESUME)
      expect(resumeFrame?.d?.session_id).toBe('sess-alpha')

      const secondSocket = serverSockets[1]
      if (secondSocket === undefined) throw new Error('expected second socket')
      sendDispatchFrame(secondSocket, 13, 'RESUMED', {})
      await waitForCondition(() => adapter.bot?.status === LoginStatus.ONLINE)

      const identifyCountBefore = receivedFrames.filter(
        (frame) => frame.op === QQOpcode.IDENTIFY,
      ).length
      sendJsonFrame(secondSocket, { op: QQOpcode.INVALID_SESSION, d: false })
      await waitForCondition(
        () =>
          receivedFrames.filter((frame) => frame.op === QQOpcode.IDENTIFY).length ===
          identifyCountBefore + 1,
      )
      expect(adapter.activeSessionId).toBeNull()
    } finally {
      await adapter.stop()
      await wsServer.close()
    }
  })

  it('closes zombie socket when heartbeat ACK times out', async () => {
    const ctx = new Context()
    new ProtocolService(ctx)

    let closeCode: number | null = null
    const wsServer = await startTestWsServer()

    wsServer.server.on('connection', (socket) => {
      socket.on('close', (code) => {
        closeCode = code
      })
      // Never send Op 11 HEARTBEAT_ACK so zombie timeout fires.
      sendJsonFrame(socket, { op: QQOpcode.HELLO, d: { heartbeat_interval: 60 } })
    })

    const fetchImpl: QQFetchLike = async () =>
      new Response(
        JSON.stringify({ access_token: 'tok-zombie', expires_in: TEST_TOKEN_EXPIRES_IN_SECONDS }),
        { status: 200 },
      )

    const config = QQConfigSchema.parse({
      appId: '102031',
      secret: 'zombie-secret',
      mode: 'websocket',
      ws: {
        gatewayUrl: `ws://${LOOPBACK_HOST}:${wsServer.port}`,
        reconnectBaseDelayMs: 500,
        reconnectMaxDelayMs: 500,
        heartbeatTimeoutMs: 70,
      },
    })
    const adapter = new QQWsAdapter(ctx, config, {
      fetchImpl,
      reconnectPolicy: { baseDelayMs: 500, maxDelayMs: 500, jitterRatio: 0 },
    })
    await adapter.start(new AbortController().signal)
    try {
      await waitForCondition(() => closeCode === WS_ZOMBIE_CLOSE_CODE)
      expect(closeCode).toBe(WS_ZOMBIE_CLOSE_CODE)
    } finally {
      await adapter.stop()
      await wsServer.close()
    }
  })
})
