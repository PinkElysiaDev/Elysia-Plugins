import type { AddressInfo } from 'node:net'
import {
  type ConfigService,
  createKernel,
  ElysiaError,
  type KernelHandle,
  RootChildGroup,
} from '@elysia-ai/kernel'
import {
  type BotStatusEvent,
  type ChannelTarget,
  ChannelType,
  type Element,
  ElementType,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  LoginStatus,
  ProtocolErrorCode,
  ProtocolService,
} from '@elysia-ai/protocol'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import WebSocket, { WebSocketServer } from 'ws'
import { z } from 'zod'
import {
  buildDiscordActionRows,
  createDiscordSecretLookup,
  DISCORD_CAPABILITIES,
  DISCORD_CUSTOM_ID_TOKEN_PREFIX,
  DISCORD_DEFAULT_INTENTS,
  DISCORD_MAX_CUSTOM_ID_LENGTH,
  DISCORD_MAX_TEXT_LENGTH,
  DISCORD_PLATFORM_KEY,
  DISCORD_SAFE_CHUNK_LENGTH,
  DiscordApplicationCommandOptionType,
  DiscordBot,
  DiscordButtonStyle,
  DiscordChannelCache,
  DiscordChannelType,
  DiscordComponentAckMode,
  DiscordComponentType,
  DiscordConfigSchema,
  DiscordCustomIdStore,
  DiscordGatewayAdapter,
  DiscordGatewayCloseCode,
  DiscordGatewayIntent,
  DiscordGatewayOpcode,
  type DiscordGatewayPayload,
  DiscordInteractionCallbackType,
  DiscordInteractionType,
  DiscordMessageFlag,
  DiscordRestClient,
  discordAdapterPlugin,
  parseDiscordContentToElements,
  resolveDiscordGatewayIntents,
  splitDiscordText,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const CONDITION_POLL_MS = 10
const CONDITION_TIMEOUT_MS = 3_000
const FAST_HEARTBEAT_INTERVAL_MS = 45
const FAST_RECONNECT_BASE_MS = 200
const BOT_SNOWFLAKE_ID = '100000000000000001'
const OTHER_BOT_SNOWFLAKE_ID = '100000000000000002'
const HUMAN_SNOWFLAKE_ID = '200000000000000001'
const APP_SNOWFLAKE_ID = '300000000000000001'
const GUILD_SNOWFLAKE_ID = '400000000000000001'
const PARENT_CHANNEL_ID = '500000000000000001'
const PUBLIC_THREAD_ID = '600000000000000001'
const PRIVATE_THREAD_ID = '600000000000000002'
const ANNOUNCEMENT_THREAD_ID = '600000000000000003'
const DM_CHANNEL_ID = '700000000000000001'
const SECRET_BOT_TOKEN = 'MTIzNDU2Nzg5.SECRET_TOKEN_VALUE.AbCdEfGhIjKlMnOpQrStUv'
const ROTATED_BOT_TOKEN = 'OTg3NjU0MzIx.ROTATED_SECRET_TOKEN.ZyXwVuTsRqPoNmLkJiHgFe'
const SECRET_INTERACTION_TOKEN = 'secret-interaction-token-99999'
const SECRET_TOKEN_PLACEHOLDER = `\${secret:discord.token}`

interface RecordedRestCall {
  readonly method: string
  readonly url: string
  readonly headers: Readonly<Record<string, string>>
  readonly body: unknown
}

interface MockGatewayConnection {
  readonly index: number
  readonly path: string
  readonly socket: WebSocket
  readonly received: DiscordGatewayPayload[]
  closeCode: number | null
}

interface MockGatewayHandle {
  readonly port: number
  readonly connections: MockGatewayConnection[]
  readonly close: () => Promise<void>
}

interface StubSecretStore {
  readonly getSecret: (key: string) => string | undefined
  readonly setSecretValue: (key: string, value: string) => void
}

function createStubSecretStore(initialSecrets: Readonly<Record<string, string>>): StubSecretStore {
  const secrets = new Map(Object.entries(initialSecrets))
  return {
    getSecret: (key: string) => secrets.get(key),
    setSecretValue: (key: string, value: string) => {
      secrets.set(key, value)
    },
  }
}

function waitForCondition(
  predicate: () => boolean,
  timeoutMs = CONDITION_TIMEOUT_MS,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + timeoutMs
    const tick = (): void => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() >= deadline) {
        reject(new Error(`Condition not satisfied within ${timeoutMs}ms`))
        return
      }
      setTimeout(tick, CONDITION_POLL_MS)
    }
    tick()
  })
}

async function startMockDiscordGateway(
  onConnect: (conn: MockGatewayConnection) => void,
  onClientFrame?: (conn: MockGatewayConnection, frame: DiscordGatewayPayload) => void,
): Promise<MockGatewayHandle> {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise<void>((resolve) => server.once('listening', resolve))
  const port = (server.address() as AddressInfo).port
  const connections: MockGatewayConnection[] = []

  server.on('connection', (socket, request) => {
    const conn: MockGatewayConnection = {
      index: connections.length,
      path: request.url ?? '/',
      socket,
      received: [],
      closeCode: null,
    }
    connections.push(conn)
    socket.on('close', (code) => {
      conn.closeCode = code
    })
    socket.on('message', (raw) => {
      const frame = JSON.parse(raw.toString('utf8')) as DiscordGatewayPayload
      conn.received.push(frame)
      onClientFrame?.(conn, frame)
    })
    onConnect(conn)
  })

  return {
    port,
    connections,
    close: async () => {
      for (const conn of connections) {
        if (conn.socket.readyState <= WebSocket.OPEN) conn.socket.terminate()
      }
      await new Promise<void>((resolve) => server.close(() => resolve()))
    },
  }
}

function sendGatewayJson(socket: WebSocket, frame: DiscordGatewayPayload): void {
  if (socket.readyState === WebSocket.OPEN) {
    socket.send(JSON.stringify(frame))
  }
}

function createJsonResponse(
  body: unknown,
  status = 200,
  headers: Readonly<Record<string, string>> = {},
): Response {
  const isNoContent = status === 204
  return new Response(isNoContent ? null : JSON.stringify(body), {
    status,
    headers: {
      ...(isNoContent ? {} : { 'content-type': 'application/json' }),
      ...headers,
    },
  })
}

function createRecordingFetch(
  responder: (call: RecordedRestCall, index: number) => Response | Promise<Response>,
): {
  readonly calls: RecordedRestCall[]
  readonly fetchFn: (input: URL | string, init?: RequestInit) => Promise<Response>
} {
  const calls: RecordedRestCall[] = []
  const fetchFn = async (input: URL | string, init?: RequestInit): Promise<Response> => {
    const url = typeof input === 'string' ? input : input.toString()
    const headers: Record<string, string> = {}
    if (init?.headers !== undefined) {
      const normalized = new Headers(init.headers)
      normalized.forEach((value, key) => {
        headers[key] = value
      })
    }
    let parsedBody: unknown
    if (typeof init?.body === 'string') {
      parsedBody = JSON.parse(init.body) as unknown
    } else {
      parsedBody = init?.body
    }
    const call: RecordedRestCall = {
      method: init?.method ?? 'GET',
      url,
      headers,
      body: parsedBody,
    }
    calls.push(call)
    return responder(call, calls.length - 1)
  }
  return { calls, fetchFn }
}

describe('Discord Gateway v10 & REST API v10 adapter', () => {
  let kernel: KernelHandle

  beforeEach(async () => {
    kernel = createKernel({ rootDir: process.cwd(), logDestination: SILENT_LOG_DESTINATION })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
  })

  afterEach(async () => {
    await kernel.shutdown()
  })

  it('completes HELLO -> IDENTIFY -> READY -> heartbeat ACK -> RESUME -> INVALID_SESSION(false) reset', async () => {
    let resumeGatewayUrl = ''
    let nextSessionNumber = 1

    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: FAST_HEARTBEAT_INTERVAL_MS },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.HEARTBEAT) {
          sendGatewayJson(conn.socket, { op: DiscordGatewayOpcode.HEARTBEAT_ACK })
          return
        }
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          const sessionId = `discord-session-${nextSessionNumber}`
          nextSessionNumber += 1
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: sessionId,
              resume_gateway_url: resumeGatewayUrl,
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaDiscord', bot: true },
              application: { id: APP_SNOWFLAKE_ID },
            },
          })
          return
        }
        if (frame.op === DiscordGatewayOpcode.RESUME) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 43,
            t: 'RESUMED',
            d: {},
          })
        }
      },
    )
    resumeGatewayUrl = `ws://127.0.0.1:${gateway.port}/resume`

    const customIntents = DiscordGatewayIntent.GUILDS | DiscordGatewayIntent.GUILD_MESSAGES
    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
      gateway: {
        url: `ws://127.0.0.1:${gateway.port}/gateway`,
        intents: customIntents,
        heartbeatJitterRatio: 0.2,
        invalidSessionDelayMinMs: 10,
        invalidSessionDelayMaxMs: 10,
      },
    })

    const adapter = new DiscordGatewayAdapter(kernel.root, config, {
      reconnectPolicy: { baseDelayMs: FAST_RECONNECT_BASE_MS, maxDelayMs: 300, jitterRatio: 0 },
      random: () => 0.5,
    })
    const controller = new AbortController()
    kernel.root.protocol.registerAdapter(adapter)

    try {
      await adapter.start(controller.signal)
      await waitForCondition(() => adapter.activeBot?.status === LoginStatus.ONLINE)

      const firstConn = gateway.connections[0]
      if (firstConn === undefined) throw new Error('expected initial gateway connection')

      // Verify IDENTIFY carried configured intents and token.
      const identify = firstConn.received.find((f) => f.op === DiscordGatewayOpcode.IDENTIFY)
      expect(identify?.d).toMatchObject({
        token: SECRET_BOT_TOKEN,
        intents: customIntents,
      })

      // Wait for at least 1 heartbeat + ACK on connection #1.
      await waitForCondition(() =>
        firstConn.received.some((f) => f.op === DiscordGatewayOpcode.HEARTBEAT),
      )

      // Advance sequence number to 42, then send OP 7 RECONNECT to trigger RESUME.
      sendGatewayJson(firstConn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 42,
        t: 'CHANNEL_CREATE',
        d: {
          id: PARENT_CHANNEL_ID,
          type: DiscordChannelType.GUILD_TEXT,
          guild_id: GUILD_SNOWFLAKE_ID,
        },
      })
      await waitForCondition(() => adapter.getSessionSnapshot().lastSeq === 42)
      sendGatewayJson(firstConn.socket, { op: DiscordGatewayOpcode.RECONNECT })

      // Verify connection #2 connects to resume_gateway_url and sends OP 6 RESUME with seq 42.
      await waitForCondition(
        () => gateway.connections.length >= 2 && adapter.activeBot?.status === LoginStatus.ONLINE,
      )
      const secondConn = gateway.connections[1]
      if (secondConn === undefined) throw new Error('expected resumed gateway connection')
      expect(secondConn.path).toContain('/resume')
      const resumeFrame = secondConn.received.find((f) => f.op === DiscordGatewayOpcode.RESUME)
      expect(resumeFrame?.d).toEqual({
        token: SECRET_BOT_TOKEN,
        session_id: 'discord-session-1',
        seq: 42,
      })

      // Send OP 9 INVALID_SESSION (d: false) -> clears session and sends fresh OP 2 IDENTIFY.
      sendGatewayJson(secondConn.socket, {
        op: DiscordGatewayOpcode.INVALID_SESSION,
        d: false,
      })
      await waitForCondition(() =>
        secondConn.received.some((f) => f.op === DiscordGatewayOpcode.IDENTIFY),
      )
      await waitForCondition(() => adapter.getSessionSnapshot().sessionId === 'discord-session-2')

      // Verify zero token leakage in logs and diagnostic session snapshot.
      expect(JSON.stringify(adapter.getSessionSnapshot())).not.toContain(SECRET_BOT_TOKEN)
      expect(JSON.stringify(kernel.logBuffer.queryAfter(0).items)).not.toContain(SECRET_BOT_TOKEN)
    } finally {
      controller.abort()
      await adapter.stop()
      await gateway.close()
    }
  })

  it('detects missing HEARTBEAT_ACK zombie connections and fences stale connectionId callbacks', async () => {
    let shouldSendAck = false
    const statusHistory: BotStatusEvent[] = []
    kernel.root.on('protocol/bot-status', (event) => statusHistory.push(event))

    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: FAST_HEARTBEAT_INTERVAL_MS },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.HEARTBEAT && shouldSendAck) {
          sendGatewayJson(conn.socket, { op: DiscordGatewayOpcode.HEARTBEAT_ACK })
          return
        }
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 7,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'zombie-sess-1',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaZombieCheck', bot: true },
            },
          })
          return
        }
        if (frame.op === DiscordGatewayOpcode.RESUME) {
          shouldSendAck = true
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 8,
            t: 'RESUMED',
            d: {},
          })
        }
      },
    )

    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      gateway: {
        url: `ws://127.0.0.1:${gateway.port}/gateway`,
        heartbeatJitterRatio: 0.25,
      },
    })
    const adapter = new DiscordGatewayAdapter(kernel.root, config, {
      reconnectPolicy: { baseDelayMs: FAST_RECONNECT_BASE_MS, maxDelayMs: 300, jitterRatio: 0 },
    })
    const controller = new AbortController()
    kernel.root.protocol.registerAdapter(adapter)

    try {
      await adapter.start(controller.signal)
      // Connection #1 drops due to missing ACK, reconnects as connection #2, and resumes online.
      await waitForCondition(
        () => gateway.connections.length >= 2 && adapter.activeBot?.status === LoginStatus.ONLINE,
      )
      expect(gateway.connections[0]?.closeCode).toBe(DiscordGatewayCloseCode.UNKNOWN_ERROR)
      const secondResume = gateway.connections[1]?.received.find(
        (f) => f.op === DiscordGatewayOpcode.RESUME,
      )
      expect(secondResume?.d).toMatchObject({ session_id: 'zombie-sess-1', seq: 7 })

      // Stale connectionId guard: delayed close/message from connection #1 must not affect connection #2.
      const staleConnId = adapter.currentConnectionId - 1
      const statusCountBefore = statusHistory.length
      const protectedAccess = adapter as unknown as {
        onClose(code: number, reason: string, connectionId: number): void
        onMessage(data: unknown, connectionId: number): Promise<void>
      }
      protectedAccess.onClose(
        DiscordGatewayCloseCode.AUTHENTICATION_FAILED,
        'stale close',
        staleConnId,
      )
      await protectedAccess.onMessage(
        JSON.stringify({ op: DiscordGatewayOpcode.INVALID_SESSION, d: false }),
        staleConnId,
      )

      expect(adapter.activeBot?.status).toBe(LoginStatus.ONLINE)
      expect(adapter.getSessionSnapshot().sessionId).toBe('zombie-sess-1')
      expect(statusHistory.length).toBe(statusCountBefore)
    } finally {
      controller.abort()
      await adapter.stop()
      await gateway.close()
    }
  })

  it('isolates PUBLIC/PRIVATE/ANNOUNCEMENT threads with parentId and strictly separates isSelf vs isBot and mentions', async () => {
    const restMock = createRecordingFetch((call) => {
      if (call.method === 'POST' && call.url.includes('/messages')) {
        return createJsonResponse({ id: 'out-thread-msg-1' })
      }
      return createJsonResponse({})
    })

    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'thread-sess-1',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaBot', bot: true },
            },
          })
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 2,
            t: 'GUILD_CREATE',
            d: {
              id: GUILD_SNOWFLAKE_ID,
              name: 'Test Guild',
              channels: [
                {
                  id: PARENT_CHANNEL_ID,
                  type: DiscordChannelType.GUILD_TEXT,
                  guild_id: GUILD_SNOWFLAKE_ID,
                  name: 'general',
                },
              ],
              threads: [
                {
                  id: PUBLIC_THREAD_ID,
                  type: DiscordChannelType.PUBLIC_THREAD,
                  guild_id: GUILD_SNOWFLAKE_ID,
                  parent_id: PARENT_CHANNEL_ID,
                  name: 'public-topic',
                },
              ],
            },
          })
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 3,
            t: 'THREAD_CREATE',
            d: {
              id: PRIVATE_THREAD_ID,
              type: DiscordChannelType.PRIVATE_THREAD,
              guild_id: GUILD_SNOWFLAKE_ID,
              parent_id: PARENT_CHANNEL_ID,
              name: 'private-topic',
            },
          })
        }
      },
    )

    const inboundMessages: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundMessages.push(event))

    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
      gateway: { url: `ws://127.0.0.1:${gateway.port}/gateway` },
    })
    const adapter = new DiscordGatewayAdapter(kernel.root, config, { fetchFn: restMock.fetchFn })
    const controller = new AbortController()
    kernel.root.protocol.registerAdapter(adapter)

    try {
      await adapter.start(controller.signal)
      await waitForCondition(() => adapter.activeBot?.status === LoginStatus.ONLINE)

      const conn = gateway.connections[0]
      if (conn === undefined) throw new Error('expected active connection')

      // 1) Public thread message from third-party bot (isBot: true, isSelf: false) with mentions.
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 4,
        t: 'MESSAGE_CREATE',
        d: {
          id: 'm-pub-1',
          channel_id: PUBLIC_THREAD_ID,
          guild_id: GUILD_SNOWFLAKE_ID,
          author: { id: OTHER_BOT_SNOWFLAKE_ID, username: 'HelperBot', bot: true },
          content: `Ping <@${BOT_SNOWFLAKE_ID}> and <@!${HUMAN_SNOWFLAKE_ID}> in <#${PARENT_CHANNEL_ID}>`,
          mentions: [
            { id: BOT_SNOWFLAKE_ID, username: 'ElysiaBot', bot: true },
            { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', global_name: 'AliceG', bot: false },
          ],
        },
      })
      // 2) Private thread message from self (isBot: true, isSelf: true).
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 5,
        t: 'MESSAGE_CREATE',
        d: {
          id: 'm-priv-1',
          channel_id: PRIVATE_THREAD_ID,
          guild_id: GUILD_SNOWFLAKE_ID,
          author: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaBot', bot: true },
          content: 'self echo in private thread',
        },
      })
      // 3) Announcement thread message (inline channel metadata) from human user.
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 6,
        t: 'MESSAGE_CREATE',
        d: {
          id: 'm-ann-1',
          channel_id: ANNOUNCEMENT_THREAD_ID,
          guild_id: GUILD_SNOWFLAKE_ID,
          channel: {
            id: ANNOUNCEMENT_THREAD_ID,
            type: DiscordChannelType.ANNOUNCEMENT_THREAD,
            guild_id: GUILD_SNOWFLAKE_ID,
            parent_id: PARENT_CHANNEL_ID,
            name: 'release-notes',
          },
          author: { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', bot: false },
          content: 'announcement thread reply',
        },
      })
      // 4) Direct message (no guildId, isDirect: true).
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 7,
        t: 'MESSAGE_CREATE',
        d: {
          id: 'm-dm-1',
          channel_id: DM_CHANNEL_ID,
          author: { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', bot: false },
          content: 'hello in dm',
        },
      })

      await waitForCondition(() => inboundMessages.length === 4)

      const [pubEvent, privEvent, annEvent, dmEvent] = inboundMessages
      expect(pubEvent?.target).toEqual({
        platform: DISCORD_PLATFORM_KEY,
        botId: BOT_SNOWFLAKE_ID,
        channelId: PARENT_CHANNEL_ID,
        guildId: GUILD_SNOWFLAKE_ID,
        threadId: PUBLIC_THREAD_ID,
        isDirect: false,
      })
      expect(pubEvent?.message.channel.parentId).toBe(PARENT_CHANNEL_ID)
      expect(pubEvent?.message.metadata).toMatchObject({
        isThread: true,
        channelKind: 'thread',
        discordChannelType: DiscordChannelType.PUBLIC_THREAD,
        parentId: PARENT_CHANNEL_ID,
      })
      expect(pubEvent?.author.user.isBot).toBe(true)
      expect(pubEvent?.author.isSelf).toBe(false)

      // Verify mention AST parsing (<@id>, <@!id>, <#id>).
      const atNodes = h.select(pubEvent?.message.elements ?? [], ElementType.AT)
      const sharpNodes = h.select(pubEvent?.message.elements ?? [], ElementType.SHARP)
      expect(atNodes.map((n) => ({ id: n.attrs.id, name: n.attrs.name }))).toEqual([
        { id: BOT_SNOWFLAKE_ID, name: 'ElysiaBot' },
        { id: HUMAN_SNOWFLAKE_ID, name: 'AliceG' },
      ])
      expect(sharpNodes.map((n) => n.attrs.id)).toEqual([PARENT_CHANNEL_ID])

      // Verify self message vs human user vs other thread types.
      expect(privEvent?.author.isSelf).toBe(true)
      expect(privEvent?.author.user.isBot).toBe(true)
      expect(privEvent?.target.threadId).toBe(PRIVATE_THREAD_ID)
      expect(privEvent?.message.channel.parentId).toBe(PARENT_CHANNEL_ID)

      expect(annEvent?.author.isSelf).toBe(false)
      expect(annEvent?.author.user.isBot).toBe(false)
      expect(annEvent?.target.threadId).toBe(ANNOUNCEMENT_THREAD_ID)
      expect(annEvent?.message.channel.parentId).toBe(PARENT_CHANNEL_ID)

      expect(dmEvent?.target).toEqual({
        platform: DISCORD_PLATFORM_KEY,
        botId: BOT_SNOWFLAKE_ID,
        channelId: DM_CHANNEL_ID,
        isDirect: true,
      })
      expect(dmEvent?.message.channel.type).toBe(ChannelType.DIRECT)

      // Outbound send targeting the thread posts to /channels/${PUBLIC_THREAD_ID}/messages with reverse mentions.
      if (pubEvent === undefined) throw new Error('expected public thread event')
      await kernel.root.protocol.send(pubEvent.target, [
        h.at(HUMAN_SNOWFLAKE_ID),
        ' check ',
        h.sharp(PARENT_CHANNEL_ID),
      ])
      expect(restMock.calls[0]?.url).toBe(
        `https://discord.mock.local/api/v10/channels/${PUBLIC_THREAD_ID}/messages`,
      )
      expect(restMock.calls[0]?.body).toEqual({
        content: `<@${HUMAN_SNOWFLAKE_ID}> check <#${PARENT_CHANNEL_ID}>`,
      })
    } finally {
      controller.abort()
      await adapter.stop()
      await gateway.close()
    }
  })

  it('handles Slash Command sync/inbound and ActionRow button MESSAGE_COMPONENT DEFERRED_UPDATE & UPDATE_MESSAGE', async () => {
    const restMock = createRecordingFetch((call) => {
      if (call.method === 'PUT' && call.url.includes('/commands')) {
        return createJsonResponse([
          {
            id: 'cmd-1',
            application_id: APP_SNOWFLAKE_ID,
            name: 'admin',
            description: 'Admin ops',
          },
        ])
      }
      if (call.url.endsWith('/callback')) {
        return createJsonResponse(null, 204)
      }
      return createJsonResponse({ id: 'msg-ack-1' })
    })

    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'interaction-sess-1',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaSlash', bot: true },
              application: { id: APP_SNOWFLAKE_ID },
            },
          })
        }
      },
    )

    const interactions: InteractionEvent[] = []
    kernel.root.on('protocol/interaction', (event) => interactions.push(event))

    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
      slashCommands: [
        {
          name: 'admin',
          description: 'Admin operations',
          options: [
            {
              name: 'ban',
              description: 'Ban user',
              type: DiscordApplicationCommandOptionType.SUB_COMMAND,
              options: [
                {
                  name: 'target',
                  description: 'Target user',
                  type: DiscordApplicationCommandOptionType.STRING,
                  required: true,
                },
              ],
            },
          ],
        },
      ],
      gateway: {
        url: `ws://127.0.0.1:${gateway.port}/gateway`,
        autoAckComponentMode: DiscordComponentAckMode.DEFERRED_UPDATE,
      },
    })

    const adapter = new DiscordGatewayAdapter(kernel.root, config, { fetchFn: restMock.fetchFn })
    const controller = new AbortController()
    kernel.root.protocol.registerAdapter(adapter)

    try {
      await adapter.start(controller.signal)
      await waitForCondition(() => adapter.activeBot?.status === LoginStatus.ONLINE)

      // 1) Slash command auto-sync ran on READY.
      await waitForCondition(() =>
        restMock.calls.some((call) => call.method === 'PUT' && call.url.endsWith('/commands')),
      )
      const syncCall = restMock.calls.find((call) => call.method === 'PUT')
      expect(syncCall?.url).toBe(
        `https://discord.mock.local/api/v10/applications/${APP_SNOWFLAKE_ID}/commands`,
      )
      expect(syncCall?.headers.authorization).toBe(`Bot ${SECRET_BOT_TOKEN}`)

      const bot = adapter.activeBot
      if (bot === null) throw new Error('expected active DiscordBot')
      expect(bot.capabilities).toEqual(DISCORD_CAPABILITIES)
      expect(bot.features).toContain('message.update')
      expect(bot.features).toContain('interaction.reply')
      expect(bot.features).toContain('interaction.update')

      // 2) Outbound ActionRow button + Embed card encoding.
      const target: ChannelTarget = {
        platform: DISCORD_PLATFORM_KEY,
        botId: BOT_SNOWFLAKE_ID,
        channelId: PARENT_CHANNEL_ID,
        guildId: GUILD_SNOWFLAKE_ID,
        isDirect: false,
      }
      await kernel.root.protocol.send(target, [
        h.card(
          { title: 'Tool Approval', color: '#ff5500', footer: 'Request #9' },
          h.text('Execute shell command?'),
          h.button({ id: 'approve:9', type: 'action', label: 'Approve', style: 'primary' }),
          h.button({ id: 'reject:9', type: 'action', label: 'Reject', style: 'danger' }),
          h.button({ id: 'docs', type: 'link', label: 'Docs', href: 'https://example.com' }),
        ),
      ])
      const sendCall = restMock.calls.find(
        (call) =>
          call.method === 'POST' && call.url.endsWith(`/channels/${PARENT_CHANNEL_ID}/messages`),
      )
      expect(sendCall?.body).toMatchObject({
        embeds: [
          {
            title: 'Tool Approval',
            description: 'Execute shell command?',
            color: 0xff5500,
            footer: { text: 'Request #9' },
          },
        ],
        components: [
          {
            type: DiscordComponentType.ACTION_ROW,
            components: [
              {
                type: DiscordComponentType.BUTTON,
                style: DiscordButtonStyle.PRIMARY,
                label: 'Approve',
                custom_id: 'approve:9',
              },
              {
                type: DiscordComponentType.BUTTON,
                style: DiscordButtonStyle.DANGER,
                label: 'Reject',
                custom_id: 'reject:9',
              },
              {
                type: DiscordComponentType.BUTTON,
                style: DiscordButtonStyle.LINK,
                label: 'Docs',
                url: 'https://example.com',
              },
            ],
          },
        ],
      })

      // 3) Inbound APPLICATION_COMMAND (nested subcommand) -> protocol/interaction (kind: 'command').
      const conn = gateway.connections[0]
      if (conn === undefined) throw new Error('expected gateway socket')
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 2,
        t: 'INTERACTION_CREATE',
        d: {
          id: 'int-cmd-1',
          application_id: APP_SNOWFLAKE_ID,
          type: DiscordInteractionType.APPLICATION_COMMAND,
          token: 'cmd-token-1',
          guild_id: GUILD_SNOWFLAKE_ID,
          channel_id: PARENT_CHANNEL_ID,
          member: {
            user: { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', bot: false },
            roles: ['role-admin'],
          },
          data: {
            id: 'cmd-1',
            name: 'admin',
            options: [
              {
                name: 'ban',
                type: DiscordApplicationCommandOptionType.SUB_COMMAND,
                options: [
                  {
                    name: 'target',
                    type: DiscordApplicationCommandOptionType.STRING,
                    value: '999',
                  },
                ],
              },
            ],
          },
        },
      })

      await waitForCondition(() => interactions.length === 1)
      expect(interactions[0]).toMatchObject({
        kind: InteractionKind.COMMAND,
        interactionId: 'int-cmd-1',
        actionId: 'admin ban',
        values: { target: '999' },
      })
      await bot.replyInteraction('int-cmd-1', 'Banned 999', { isEphemeral: true })
      const cmdCallback = restMock.calls.find((call) =>
        call.url.includes('/interactions/int-cmd-1/'),
      )
      expect(cmdCallback?.body).toMatchObject({
        type: DiscordInteractionCallbackType.CHANNEL_MESSAGE_WITH_SOURCE,
        data: { content: 'Banned 999', flags: DiscordMessageFlag.EPHEMERAL },
      })

      // 4) Inbound MESSAGE_COMPONENT -> auto DEFERRED_UPDATE_MESSAGE (type 6) + PATCH @original on update.
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 3,
        t: 'INTERACTION_CREATE',
        d: {
          id: 'int-btn-1',
          application_id: APP_SNOWFLAKE_ID,
          type: DiscordInteractionType.MESSAGE_COMPONENT,
          token: SECRET_INTERACTION_TOKEN,
          guild_id: GUILD_SNOWFLAKE_ID,
          channel_id: PUBLIC_THREAD_ID,
          channel: {
            id: PUBLIC_THREAD_ID,
            type: DiscordChannelType.PUBLIC_THREAD,
            guild_id: GUILD_SNOWFLAKE_ID,
            parent_id: PARENT_CHANNEL_ID,
          },
          member: { user: { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', bot: false } },
          message: { id: 'card-msg-1', channel_id: PUBLIC_THREAD_ID },
          data: { custom_id: 'approve:9', component_type: DiscordComponentType.BUTTON },
        },
      })
      await waitForCondition(() => interactions.length === 2)
      expect(interactions[1]).toMatchObject({
        kind: InteractionKind.BUTTON,
        interactionId: 'int-btn-1',
        actionId: 'approve:9',
        messageId: 'card-msg-1',
        target: { channelId: PARENT_CHANNEL_ID, threadId: PUBLIC_THREAD_ID },
      })

      const deferCall = restMock.calls.find((call) => call.url.includes('/interactions/int-btn-1/'))
      expect(deferCall?.body).toEqual({
        type: DiscordInteractionCallbackType.DEFERRED_UPDATE_MESSAGE,
      })

      await bot.updateInteractionMessage('int-btn-1', 'Approved by Alice')
      const patchOriginal = restMock.calls.find(
        (call) => call.method === 'PATCH' && call.url.endsWith('/messages/@original'),
      )
      expect(patchOriginal?.body).toEqual({
        content: 'Approved by Alice',
        embeds: [],
        components: [],
      })

      // 5) Direct UPDATE_MESSAGE (type 7) for un-deferred component interaction.
      bot.trackInboundInteraction(
        'int-btn-direct',
        'direct-token-2',
        DiscordInteractionType.MESSAGE_COMPONENT,
      )
      await bot.updateInteractionMessage('int-btn-direct', 'Updated directly')
      const directUpdate = restMock.calls.find((call) =>
        call.url.includes('/interactions/int-btn-direct/'),
      )
      expect(directUpdate?.body).toEqual({
        type: DiscordInteractionCallbackType.UPDATE_MESSAGE,
        data: { content: 'Updated directly', embeds: [], components: [] },
      })
    } finally {
      controller.abort()
      await adapter.stop()
      await gateway.close()
    }
  })

  it('throttles streaming editMessage PATCH calls and chunks >2000-char code-fenced messages safely', async () => {
    let clockMs = 10_000
    const sleepDurations: number[] = []
    let msgCounter = 0

    const restMock = createRecordingFetch((call) => {
      if (call.method === 'POST') {
        msgCounter += 1
        return createJsonResponse({ id: `chunk-msg-${msgCounter}` })
      }
      return createJsonResponse({ id: 'stream-msg-1' })
    })

    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
      streaming: { minEditIntervalMs: 600 },
    })
    const restClient = new DiscordRestClient(kernel.root, {
      config,
      fetchFn: restMock.fetchFn,
      now: () => clockMs,
      sleep: async (ms) => {
        sleepDurations.push(ms)
        clockMs += ms
      },
    })
    const bot = new DiscordBot(kernel.root, BOT_SNOWFLAKE_ID, {
      config,
      restClient,
      channelCache: new DiscordChannelCache(),
      now: () => clockMs,
      sleep: async (ms) => {
        sleepDurations.push(ms)
        clockMs += ms
      },
    })
    kernel.root.protocol.registerBot(bot)
    bot.setStatus(LoginStatus.ONLINE)

    const target: ChannelTarget = {
      platform: DISCORD_PLATFORM_KEY,
      botId: BOT_SNOWFLAKE_ID,
      channelId: PARENT_CHANNEL_ID,
      guildId: GUILD_SNOWFLAKE_ID,
      isDirect: false,
    }

    // 1) Streaming edits throttle at >= 600ms intervals.
    await bot.editMessage(target, 'stream-msg-1', 'Token 1')
    clockMs += 150
    await bot.editMessage(target, 'stream-msg-1', 'Token 1 + Token 2')
    clockMs += 600
    await bot.editMessage(target, 'stream-msg-1', 'Token 1 + Token 2 + Token 3')

    expect(sleepDurations).toEqual([450])
    const patchCalls = restMock.calls.filter((call) => call.method === 'PATCH')
    expect(patchCalls).toHaveLength(3)
    expect(patchCalls[2]?.body).toEqual({
      content: 'Token 1 + Token 2 + Token 3',
      embeds: [],
      components: [],
    })

    // 2) >2000-character fenced code block splits into safe <=1800-char chunks with quote on first and button on last.
    const longCode = `\`\`\`ts\n${'const line = "hello world";\n'.repeat(140)}\`\`\``
    expect(longCode.length).toBeGreaterThan(DISCORD_MAX_TEXT_LENGTH)

    const result = await kernel.root.protocol.send(target, [
      h.quote('orig-msg-99'),
      h.markdown(longCode),
      h.button({ id: 'done', type: 'action', label: 'Done', style: 'primary' }),
    ])
    expect(result.chunksSent).toBeGreaterThanOrEqual(2)

    const postCalls = restMock.calls.filter((call) => call.method === 'POST')
    expect(postCalls).toHaveLength(result.chunksSent)
    for (const call of postCalls) {
      const body = call.body as { readonly content?: string }
      expect((body.content ?? '').length).toBeLessThanOrEqual(DISCORD_SAFE_CHUNK_LENGTH)
      expect((body.content ?? '').length).toBeLessThanOrEqual(DISCORD_MAX_TEXT_LENGTH)
    }
    const firstPostBody = postCalls[0]?.body as
      | { readonly message_reference?: unknown; readonly content?: string }
      | undefined
    const secondPostBody = postCalls[1]?.body as { readonly content?: string } | undefined
    const lastPostBody = postCalls.at(-1)?.body as
      | { readonly components?: readonly unknown[] }
      | undefined

    expect(firstPostBody?.message_reference).toEqual({
      message_id: 'orig-msg-99',
      fail_if_not_exists: false,
    })
    expect(firstPostBody?.content?.endsWith('\n```')).toBe(true)
    expect(secondPostBody?.content?.startsWith('```ts\n')).toBe(true)
    expect(lastPostBody?.components).toHaveLength(1)
  })

  it('enforces per-route rate limits, 429 retry_after backoff, dynamic getSecret rotation, and zero secret leaks', async () => {
    const stubConfig = createStubSecretStore({ 'discord.token': SECRET_BOT_TOKEN })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, {
      name: 'stub-config-provider',
      apply(ctx) {
        ctx.provide('config', stubConfig as unknown as ConfigService)
      },
    })

    let clockMs = 50_000
    const sleeps: number[] = []
    let attempt429 = 0

    const restMock = createRecordingFetch((call) => {
      // Case A: 429 retry_after on channel 1
      if (call.url.includes('/channels/chan-429/messages')) {
        attempt429 += 1
        if (attempt429 === 1) {
          return createJsonResponse({ retry_after: 1.25, global: false }, 429, {
            'x-ratelimit-bucket': 'bucket-chan-msg',
          })
        }
        return createJsonResponse({ id: 'ok-after-429' })
      }
      // Case B: Proactive X-RateLimit-Remaining: 0 on channel A vs independent channel B
      if (call.url.includes('/channels/chan-a/messages')) {
        return createJsonResponse({ id: 'ok-chan-a' }, 200, {
          'x-ratelimit-bucket': 'shared-template-hash',
          'x-ratelimit-remaining': '0',
          'x-ratelimit-reset-after': '0.75',
        })
      }
      if (call.url.includes('/channels/chan-b/messages')) {
        return createJsonResponse({ id: 'ok-chan-b' }, 200, {
          'x-ratelimit-bucket': 'shared-template-hash',
          'x-ratelimit-remaining': '4',
          'x-ratelimit-reset-after': '1.0',
        })
      }
      // Case C: Error response echoing token & interaction path token
      if (call.url.includes('/channels/chan-leak/messages')) {
        return createJsonResponse(
          {
            code: 50001,
            message: `Rejected Bot ${ROTATED_BOT_TOKEN} on /interactions/99/${SECRET_INTERACTION_TOKEN}/callback`,
          },
          403,
        )
      }
      // Case D: Persistent 429 exhausting retries
      if (call.url.includes('/channels/chan-exhaust/messages')) {
        return createJsonResponse({ retry_after: 0.5, global: false }, 429)
      }
      throw new Error(
        `Network failure with Bot ${ROTATED_BOT_TOKEN} at /webhooks/1/${SECRET_INTERACTION_TOKEN}`,
      )
    })

    const config = DiscordConfigSchema.parse({
      token: SECRET_TOKEN_PLACEHOLDER,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
      rateLimit: { maxRetries: 2, defaultRetryAfterMs: 1_000, maxRetryAfterMs: 5_000 },
    })
    const restClient = new DiscordRestClient(kernel.root, {
      config,
      getSecret: createDiscordSecretLookup(kernel.root),
      fetchFn: restMock.fetchFn,
      now: () => clockMs,
      sleep: async (ms) => {
        sleeps.push(ms)
        clockMs += ms
      },
    })

    // 1) 429 retry_after backoff succeeds on retry 2.
    const recovered = await restClient.request<{ readonly id: string }>(
      'POST',
      '/channels/chan-429/messages',
      { body: { content: 'retry me' } },
    )
    expect(recovered.id).toBe('ok-after-429')
    expect(sleeps).toEqual([1_250])
    expect(restMock.calls[0]?.headers.authorization).toBe(`Bot ${SECRET_BOT_TOKEN}`)

    // 2) Proactive X-RateLimit-Remaining: 0 waits on chan-a, but chan-b (same bucket hash, different major channel) does NOT wait.
    sleeps.length = 0
    await restClient.request('POST', '/channels/chan-a/messages', { body: { content: 'a1' } })
    await restClient.request('POST', '/channels/chan-b/messages', { body: { content: 'b1' } })
    expect(sleeps).toEqual([])
    await restClient.request('POST', '/channels/chan-a/messages', { body: { content: 'a2' } })
    expect(sleeps).toEqual([750])

    // 3) Rotate secret dynamically via ctx.config.getSecret() without rebuilding restClient.
    stubConfig.setSecretValue('discord.token', ROTATED_BOT_TOKEN)

    // 4) Error responses & network throws scrub both bot token and interaction/webhook tokens.
    let caughtHttpError: unknown
    try {
      await restClient.request('POST', '/channels/chan-leak/messages', { body: { content: 'x' } })
    } catch (error: unknown) {
      caughtHttpError = error
    }
    expect(ElysiaError.is(caughtHttpError)).toBe(true)
    const serializedHttpError = JSON.stringify({
      message: (caughtHttpError as ElysiaError).message,
      details: (caughtHttpError as ElysiaError).details,
    })
    expect(serializedHttpError).not.toContain(ROTATED_BOT_TOKEN)
    expect(serializedHttpError).not.toContain(SECRET_INTERACTION_TOKEN)
    expect(restMock.calls.at(-1)?.headers.authorization).toBe(`Bot ${ROTATED_BOT_TOKEN}`)

    let caughtNetError: unknown
    try {
      await restClient.request('POST', '/channels/chan-net/messages', { body: { content: 'y' } })
    } catch (error: unknown) {
      caughtNetError = error
    }
    expect(ElysiaError.is(caughtNetError)).toBe(true)
    expect((caughtNetError as ElysiaError).message).not.toContain(ROTATED_BOT_TOKEN)
    expect((caughtNetError as ElysiaError).message).not.toContain(SECRET_INTERACTION_TOKEN)

    // 5) Exhausted 429 retries throw PROTO_RATE_LIMITED with retryAfterMs.
    let caught429: unknown
    try {
      await restClient.request('POST', '/channels/chan-exhaust/messages', {
        body: { content: 'z' },
      })
    } catch (error: unknown) {
      caught429 = error
    }
    expect(ElysiaError.is(caught429)).toBe(true)
    expect((caught429 as ElysiaError).code).toBe(ProtocolErrorCode.RATE_LIMITED)
    expect((caught429 as ElysiaError).details).toMatchObject({ retryAfterMs: 500 })

    // 6) Full log buffer contains zero secrets.
    const logsText = JSON.stringify(kernel.logBuffer.queryAfter(0).items)
    expect(logsText).not.toContain(SECRET_BOT_TOKEN)
    expect(logsText).not.toContain(ROTATED_BOT_TOKEN)
    expect(logsText).not.toContain(SECRET_INTERACTION_TOKEN)
  })

  it('mounts and unmounts cleanly via discordAdapterPlugin and validates helper edge cases', async () => {
    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'plugin-sess-1',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaPlugin', bot: true },
            },
          })
        }
      },
    )

    try {
      const fiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, discordAdapterPlugin, {
        token: SECRET_BOT_TOKEN,
        gateway: { url: `ws://127.0.0.1:${gateway.port}/gateway` },
      })

      await waitForCondition(
        () =>
          kernel.root.protocol.getBot(DISCORD_PLATFORM_KEY, BOT_SNOWFLAKE_ID)?.status ===
          LoginStatus.ONLINE,
      )
      await fiber.dispose()
      expect(kernel.root.protocol.getBot(DISCORD_PLATFORM_KEY, BOT_SNOWFLAKE_ID)).toBeUndefined()
    } finally {
      await gateway.close()
    }

    // Verify mention parser handles @everyone only when mention_everyone is true, and splitDiscordText never splits emoji pairs.
    const literalEveryone: readonly Element[] = parseDiscordContentToElements('say @everyone', {
      isMentionEveryone: false,
    })
    expect(h.select(literalEveryone, ElementType.AT)).toHaveLength(0)

    const activeEveryone = parseDiscordContentToElements('say @everyone', {
      isMentionEveryone: true,
    })
    expect(h.select(activeEveryone, ElementType.AT)[0]?.attrs.type).toBe('all')

    const emojiRun = '😀'.repeat(1_100)
    const emojiChunks = splitDiscordText(emojiRun, 1_800)
    expect(emojiChunks.length).toBeGreaterThanOrEqual(2)
    for (const chunk of emojiChunks) {
      expect(chunk.length).toBeLessThanOrEqual(1_800)
      expect(chunk.isWellFormed()).toBe(true)
    }
  })

  it('handles INVALID_SESSION(true) resume, createThread caching, and internal:media multipart upload', async () => {
    const restMock = createRecordingFetch((call) => {
      if (call.method === 'POST' && call.url.endsWith('/threads')) {
        return createJsonResponse({
          id: PUBLIC_THREAD_ID,
          type: DiscordChannelType.PUBLIC_THREAD,
          guild_id: GUILD_SNOWFLAKE_ID,
          parent_id: PARENT_CHANNEL_ID,
          name: 'agent-thread',
        })
      }
      return createJsonResponse({ id: 'multipart-msg-1' })
    })

    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 12,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'resumable-sess-9',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaMedia', bot: true },
            },
          })
          return
        }
        if (frame.op === DiscordGatewayOpcode.RESUME) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 13,
            t: 'RESUMED',
            d: {},
          })
        }
      },
    )

    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
      gateway: {
        url: `ws://127.0.0.1:${gateway.port}/gateway`,
        invalidSessionDelayMinMs: 10,
        invalidSessionDelayMaxMs: 10,
      },
    })
    const adapter = new DiscordGatewayAdapter(kernel.root, config, { fetchFn: restMock.fetchFn })
    const controller = new AbortController()
    kernel.root.protocol.registerAdapter(adapter)

    try {
      await adapter.start(controller.signal)
      await waitForCondition(() => adapter.activeBot?.status === LoginStatus.ONLINE)

      // 1) INVALID_SESSION(true) keeps session_id & lastSeq and re-sends OP 6 RESUME.
      const conn = gateway.connections[0]
      if (conn === undefined) throw new Error('expected active socket')
      sendGatewayJson(conn.socket, { op: DiscordGatewayOpcode.INVALID_SESSION, d: true })
      await waitForCondition(() => conn.received.some((f) => f.op === DiscordGatewayOpcode.RESUME))
      expect(adapter.getSessionSnapshot().sessionId).toBe('resumable-sess-9')

      // 2) createThread creates thread and returns Channel carrying parentId.
      const bot = adapter.activeBot
      if (bot === null) throw new Error('expected active DiscordBot')
      const createdThread = await bot.createThread(PARENT_CHANNEL_ID, { name: 'agent-thread' })
      expect(createdThread.id).toBe(PUBLIC_THREAD_ID)
      expect(createdThread.parentId).toBe(PARENT_CHANNEL_ID)

      // 3) internal:media/ image uploads via Discord FormData (payload_json + files[0]).
      const mediaHandle = await kernel.root.protocol.registerMedia(new Uint8Array([1, 2, 3, 4]), {
        filename: 'chart.png',
        mime: 'image/png',
      })
      await kernel.root.protocol.send(
        {
          platform: DISCORD_PLATFORM_KEY,
          botId: BOT_SNOWFLAKE_ID,
          channelId: PARENT_CHANNEL_ID,
          guildId: GUILD_SNOWFLAKE_ID,
          threadId: PUBLIC_THREAD_ID,
          isDirect: false,
        },
        ['Here is the chart:', h.image(mediaHandle.uri)],
      )
      const uploadCall = restMock.calls.find((call) =>
        call.url.endsWith(`/channels/${PUBLIC_THREAD_ID}/messages`),
      )
      expect(uploadCall?.body).toBeInstanceOf(FormData)
      const form = uploadCall?.body as FormData
      expect(JSON.parse(String(form.get('payload_json')))).toEqual({
        content: 'Here is the chart:',
      })
      expect(form.get('files[0]')).toBeInstanceOf(File)
    } finally {
      controller.abort()
      await adapter.stop()
      await gateway.close()
    }
  })

  it('guards link button schemes, projects runtime syncSlashCommands descriptors/AbortSignal, and scrubs aborted/interaction errors', async () => {
    // 1) Unsafe link button protocols (bypassing h.button via raw forged elements) degrade to custom_id action buttons; https:// stays LINK.
    const rows = buildDiscordActionRows([
      {
        type: ElementType.BUTTON,
        attrs: { id: 'xss', type: 'link', href: 'javascript:alert(1)', label: 'BadLink' },
        children: [],
      } as unknown as ReturnType<typeof h.button>,
      {
        type: ElementType.BUTTON,
        attrs: { id: 'data-xss', type: 'link', href: 'data:text/html,<script>', label: 'Data' },
        children: [],
      } as unknown as ReturnType<typeof h.button>,
      h.button({ id: 'good', type: 'link', href: 'https://elysia.example/docs', label: 'Docs' }),
    ])
    expect(rows[0]?.components).toEqual([
      {
        type: DiscordComponentType.BUTTON,
        style: DiscordButtonStyle.SECONDARY,
        label: 'BadLink',
        custom_id: 'xss',
      },
      {
        type: DiscordComponentType.BUTTON,
        style: DiscordButtonStyle.SECONDARY,
        label: 'Data',
        custom_id: 'data-xss',
      },
      {
        type: DiscordComponentType.BUTTON,
        style: DiscordButtonStyle.LINK,
        label: 'Docs',
        url: 'https://elysia.example/docs',
      },
    ])

    // 2) syncSlashCommands accepts runtime descriptors (stripping argsSchema) & bare AbortSignal.
    const restMock = createRecordingFetch((call) => {
      if (call.method === 'PUT' && call.url.endsWith('/commands')) {
        return createJsonResponse([])
      }
      if (call.url.includes('/interactions/int-bare-leak/')) {
        return createJsonResponse(
          { code: 50035, message: `Invalid interaction token ${SECRET_INTERACTION_TOKEN}` },
          400,
        )
      }
      const leakedAbortErr = new Error(
        `Aborted request with Authorization: Bot ${SECRET_BOT_TOKEN}`,
      )
      leakedAbortErr.name = 'AbortError'
      return Promise.reject(leakedAbortErr)
    })

    const config = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      apiBaseUrl: 'https://discord.mock.local/api/v10',
    })
    const restClient = new DiscordRestClient(kernel.root, { config, fetchFn: restMock.fetchFn })
    const bot = new DiscordBot(kernel.root, BOT_SNOWFLAKE_ID, {
      config,
      restClient,
      channelCache: new DiscordChannelCache(),
      applicationId: APP_SNOWFLAKE_ID,
    })

    const preAborted = new AbortController()
    preAborted.abort(new DOMException('cancelled', 'AbortError'))
    await expect(
      bot.syncSlashCommands([{ name: 'remind', description: 'Set reminder' }], preAborted.signal),
    ).rejects.toThrow()
    expect(restMock.calls).toHaveLength(0)

    const runtimeSignal = new AbortController().signal
    await bot.syncSlashCommands(
      [
        {
          name: 'remind',
          description: 'Create a reminder',
          argsSchema: z.object({
            delaySec: z.number().int().optional().describe('Delay in seconds'),
            text: z.string().describe('Reminder message'),
          }),
        },
      ],
      runtimeSignal,
    )
    const syncedBody = restMock.calls[0]?.body as readonly Record<string, unknown>[]
    expect(syncedBody).toEqual([
      {
        name: 'remind',
        description: 'Create a reminder',
        options: [
          {
            name: 'text',
            description: 'Reminder message',
            type: DiscordApplicationCommandOptionType.STRING,
            required: true,
          },
          {
            name: 'delaysec',
            description: 'Delay in seconds',
            type: DiscordApplicationCommandOptionType.INTEGER,
            required: false,
          },
        ],
      },
    ])
    expect(Object.hasOwn(syncedBody[0] ?? {}, 'argsSchema')).toBe(false)

    // 3) Unauthenticated interaction 400 echoing bare interactionToken scrubs token completely.
    let interactionErr: unknown
    try {
      await bot.deferComponentUpdate('int-bare-leak', SECRET_INTERACTION_TOKEN)
    } catch (error: unknown) {
      interactionErr = error
    }
    expect(ElysiaError.is(interactionErr)).toBe(true)
    expect((interactionErr as ElysiaError).message).not.toContain(SECRET_INTERACTION_TOKEN)

    // 4) Caller-aborted fetch error echoing Authorization: Bot <token> scrubs both message and stack.
    const abortController = new AbortController()
    const abortingFetch = async (): Promise<Response> => {
      abortController.abort()
      const err = new Error(`Aborted with Authorization: Bot ${SECRET_BOT_TOKEN}`)
      err.name = 'AbortError'
      throw err
    }
    const abortRestClient = new DiscordRestClient(kernel.root, {
      config,
      fetchFn: abortingFetch,
    })
    let abortErr: unknown
    try {
      await abortRestClient.request('GET', '/users/@me', { signal: abortController.signal })
    } catch (error: unknown) {
      abortErr = error
    }
    expect(abortErr).toBeInstanceOf(Error)
    expect((abortErr as Error).message).not.toContain(SECRET_BOT_TOKEN)
    expect((abortErr as Error).stack ?? '').not.toContain(SECRET_BOT_TOKEN)
  })

  it('excludes privileged MESSAGE_CONTENT from default intents, supports opt-in privilegedIntents, and logs 4014 Developer Portal guidance', async () => {
    expect((DISCORD_DEFAULT_INTENTS & DiscordGatewayIntent.MESSAGE_CONTENT) === 0).toBe(true)
    expect((DISCORD_DEFAULT_INTENTS & DiscordGatewayIntent.GUILD_MEMBERS) === 0).toBe(true)

    const defaultCfg = DiscordConfigSchema.parse({ token: SECRET_BOT_TOKEN })
    expect(defaultCfg.gateway.privilegedIntents).toEqual({
      messageContent: false,
      guildMembers: false,
    })
    expect(resolveDiscordGatewayIntents(defaultCfg.gateway)).toBe(DISCORD_DEFAULT_INTENTS)

    const optInCfg = DiscordConfigSchema.parse({
      token: SECRET_BOT_TOKEN,
      gateway: { privilegedIntents: { messageContent: true, guildMembers: true } },
    })
    expect(resolveDiscordGatewayIntents(optInCfg.gateway)).toBe(
      DISCORD_DEFAULT_INTENTS |
        DiscordGatewayIntent.MESSAGE_CONTENT |
        DiscordGatewayIntent.GUILD_MEMBERS,
    )

    // Verify default IDENTIFY omits MESSAGE_CONTENT, and opt-in + 4014 logs actionable Developer Portal guidance.
    let shouldCloseWith4014 = false
    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          if (shouldCloseWith4014) {
            conn.socket.close(DiscordGatewayCloseCode.DISALLOWED_INTENTS, 'Disallowed intent(s)')
            return
          }
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'non-priv-sess',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaDefault', bot: true },
            },
          })
        }
      },
    )

    const defaultAdapter = new DiscordGatewayAdapter(
      kernel.root,
      DiscordConfigSchema.parse({
        token: SECRET_BOT_TOKEN,
        gateway: { url: `ws://127.0.0.1:${gateway.port}/gateway` },
      }),
    )
    const defaultCtrl = new AbortController()
    try {
      await defaultAdapter.start(defaultCtrl.signal)
      await waitForCondition(() => defaultAdapter.activeBot?.status === LoginStatus.ONLINE)
      const firstIdentify = gateway.connections[0]?.received.find(
        (f) => f.op === DiscordGatewayOpcode.IDENTIFY,
      )
      const sentIntents = (firstIdentify?.d as { readonly intents?: number } | undefined)?.intents
      expect(sentIntents).toBe(DISCORD_DEFAULT_INTENTS)
      expect(((sentIntents ?? 0) & DiscordGatewayIntent.MESSAGE_CONTENT) === 0).toBe(true)
    } finally {
      defaultCtrl.abort()
      await defaultAdapter.stop()
    }

    shouldCloseWith4014 = true
    const privAdapter = new DiscordGatewayAdapter(
      kernel.root,
      DiscordConfigSchema.parse({
        token: SECRET_BOT_TOKEN,
        gateway: {
          url: `ws://127.0.0.1:${gateway.port}/gateway`,
          privilegedIntents: { messageContent: true },
        },
      }),
      { reconnectPolicy: { baseDelayMs: 50, maxDelayMs: 50, jitterRatio: 0 } },
    )
    const privCtrl = new AbortController()
    try {
      await privAdapter.start(privCtrl.signal)
      await waitForCondition(() =>
        kernel.logBuffer
          .queryAfter(0)
          .items.some((entry) => entry.message.includes('Discord Developer Portal')),
      )
      const privIdentify = gateway.connections[1]?.received.find(
        (f) => f.op === DiscordGatewayOpcode.IDENTIFY,
      )
      const privIntents = (privIdentify?.d as { readonly intents?: number } | undefined)?.intents
      expect(privIntents).toBe(DISCORD_DEFAULT_INTENTS | DiscordGatewayIntent.MESSAGE_CONTENT)
      const logMessages = kernel.logBuffer
        .queryAfter(0)
        .items.map((entry) => entry.message)
        .join('\n')
      expect(logMessages).toContain('4014')
      expect(logMessages).toContain('Privileged Gateway Intents')
    } finally {
      privCtrl.abort()
      await privAdapter.stop()
      await gateway.close()
    }
  })

  it('coalesces high-frequency streaming edits into trailing-edge PATCH, deduplicates identical payloads, and cleans up timers on dispose', async () => {
    vi.useFakeTimers()
    try {
      const restMock = createRecordingFetch((call) => {
        if (call.method === 'POST') return createJsonResponse({ id: 'coalesce-msg-1' })
        return createJsonResponse({ id: 'coalesce-msg-1' })
      })
      const config = DiscordConfigSchema.parse({
        token: SECRET_BOT_TOKEN,
        apiBaseUrl: 'https://discord.mock.local/api/v10',
        streaming: { minEditIntervalMs: 500 },
      })
      const restClient = new DiscordRestClient(kernel.root, { config, fetchFn: restMock.fetchFn })
      const bot = new DiscordBot(kernel.root, BOT_SNOWFLAKE_ID, {
        config,
        restClient,
        channelCache: new DiscordChannelCache(),
      })
      kernel.root.protocol.registerBot(bot)
      bot.setStatus(LoginStatus.ONLINE)

      const target: ChannelTarget = {
        platform: DISCORD_PLATFORM_KEY,
        botId: BOT_SNOWFLAKE_ID,
        channelId: PARENT_CHANNEL_ID,
        guildId: GUILD_SNOWFLAKE_ID,
        isDirect: false,
      }

      // Sending initial message records signature so identical edit is deduplicated with zero PATCH calls.
      const sent = await kernel.root.protocol.send(target, 'Initial draft')
      expect(sent.messageIds).toEqual(['coalesce-msg-1'])
      await bot.editMessage(target, 'coalesce-msg-1', 'Initial draft')
      expect(restMock.calls.filter((c) => c.method === 'PATCH')).toHaveLength(0)

      // Burst of 5 edits within 500ms: chunk 1 fires immediately, chunks 2..5 coalesce into 1 trailing PATCH for chunk 5.
      await bot.editMessage(target, 'coalesce-msg-1', 'Chunk 1')
      const trailingPromises = Promise.all([
        bot.editMessage(target, 'coalesce-msg-1', 'Chunk 2'),
        bot.editMessage(target, 'coalesce-msg-1', 'Chunk 3'),
        bot.editMessage(target, 'coalesce-msg-1', 'Chunk 4'),
        bot.editMessage(target, 'coalesce-msg-1', 'Chunk 5 FINAL'),
      ])
      expect(restMock.calls.filter((c) => c.method === 'PATCH')).toHaveLength(1)
      await vi.advanceTimersByTimeAsync(500)
      await trailingPromises

      const patchCalls = restMock.calls.filter((c) => c.method === 'PATCH')
      expect(patchCalls).toHaveLength(2)
      expect((patchCalls[1]?.body as { readonly content?: string })?.content).toBe('Chunk 5 FINAL')

      // Duplicate edit matching last committed content is skipped.
      await bot.editMessage(target, 'coalesce-msg-1', 'Chunk 5 FINAL')
      expect(restMock.calls.filter((c) => c.method === 'PATCH')).toHaveLength(2)

      // Pending trailing edit is rejected cleanly and timer cancelled when bot.dispose() runs.
      const pendingBeforeDispose = bot.editMessage(target, 'coalesce-msg-1', 'Never sent')
      const disposeAssertion = expect(pendingBeforeDispose).rejects.toMatchObject({
        code: ProtocolErrorCode.BOT_OFFLINE,
      })
      bot.dispose()
      await disposeAssertion
      await vi.advanceTimersByTimeAsync(1_000)
      expect(restMock.calls.filter((c) => c.method === 'PATCH')).toHaveLength(2)
    } finally {
      vi.useRealTimers()
    }
  })

  it('losslessly encodes >100-char button custom_id as ecid:<sha256-base64url> and restores full actionId on INTERACTION_CREATE', async () => {
    // Bounded LRU unit check on DiscordCustomIdStore.
    const lru = new DiscordCustomIdStore(2)
    const idA = `approval:${'a'.repeat(120)}`
    const idB = `approval:${'b'.repeat(120)}`
    const idC = `approval:${'c'.repeat(120)}`
    const tokA = lru.encode(idA)
    const tokB = lru.encode(idB)
    expect(tokA.startsWith(DISCORD_CUSTOM_ID_TOKEN_PREFIX)).toBe(true)
    expect(tokA.length).toBeLessThanOrEqual(DISCORD_MAX_CUSTOM_ID_LENGTH)
    expect(lru.resolve(tokA)).toBe(idA) // Refresh A in LRU so B is evicted when C enters.
    const tokC = lru.encode(idC)
    expect(lru.size).toBe(2)
    expect(lru.resolve(tokA)).toBe(idA)
    expect(lru.resolve(tokC)).toBe(idC)
    expect(lru.resolve(tokB)).toBe(tokB)

    // Full Gateway + REST round-trip for a 150-char approval action ID.
    const longActionId = `fusion:approval:approve:${'x'.repeat(130)}`
    expect(longActionId.length).toBeGreaterThan(DISCORD_MAX_CUSTOM_ID_LENGTH)

    const restMock = createRecordingFetch((call) => {
      if (call.url.endsWith('/callback')) return createJsonResponse(null, 204)
      return createJsonResponse({ id: 'long-cid-msg-1' })
    })
    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'custom-id-sess',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaCustomId', bot: true },
              application: { id: APP_SNOWFLAKE_ID },
            },
          })
        }
      },
    )

    const interactions: InteractionEvent[] = []
    kernel.root.on('protocol/interaction', (event) => interactions.push(event))

    const adapter = new DiscordGatewayAdapter(
      kernel.root,
      DiscordConfigSchema.parse({
        token: SECRET_BOT_TOKEN,
        apiBaseUrl: 'https://discord.mock.local/api/v10',
        gateway: {
          url: `ws://127.0.0.1:${gateway.port}/gateway`,
          autoAckComponentMode: DiscordComponentAckMode.NONE,
        },
      }),
      { fetchFn: restMock.fetchFn },
    )
    const ctrl = new AbortController()
    kernel.root.protocol.registerAdapter(adapter)
    try {
      await adapter.start(ctrl.signal)
      await waitForCondition(() => adapter.activeBot?.status === LoginStatus.ONLINE)

      const target: ChannelTarget = {
        platform: DISCORD_PLATFORM_KEY,
        botId: BOT_SNOWFLAKE_ID,
        channelId: PARENT_CHANNEL_ID,
        guildId: GUILD_SNOWFLAKE_ID,
        isDirect: false,
      }
      await kernel.root.protocol.send(target, [
        h.text('Confirm deployment'),
        h.button({ id: longActionId, type: 'action', label: 'Confirm', style: 'primary' }),
      ])
      const postCall = restMock.calls.find((c) => c.method === 'POST')
      const rows = (
        postCall?.body as {
          readonly components?: readonly {
            readonly components: readonly { readonly custom_id?: string }[]
          }[]
        }
      )?.components
      const wireCustomId = rows?.[0]?.components[0]?.custom_id ?? ''
      expect(wireCustomId.startsWith(DISCORD_CUSTOM_ID_TOKEN_PREFIX)).toBe(true)
      expect(wireCustomId.length).toBeLessThanOrEqual(DISCORD_MAX_CUSTOM_ID_LENGTH)
      expect(wireCustomId).not.toBe(longActionId.slice(0, DISCORD_MAX_CUSTOM_ID_LENGTH))

      const conn = gateway.connections[0]
      if (conn === undefined) throw new Error('expected active gateway connection')
      sendGatewayJson(conn.socket, {
        op: DiscordGatewayOpcode.DISPATCH,
        s: 2,
        t: 'INTERACTION_CREATE',
        d: {
          id: 'int-long-cid-1',
          application_id: APP_SNOWFLAKE_ID,
          type: DiscordInteractionType.MESSAGE_COMPONENT,
          token: 'long-cid-token',
          guild_id: GUILD_SNOWFLAKE_ID,
          channel_id: PARENT_CHANNEL_ID,
          member: { user: { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', bot: false } },
          message: { id: 'long-cid-msg-1', channel_id: PARENT_CHANNEL_ID },
          data: { custom_id: wireCustomId, component_type: DiscordComponentType.BUTTON },
        },
      })
      await waitForCondition(() => interactions.length === 1)
      expect(interactions[0]?.actionId).toBe(longActionId)
    } finally {
      ctrl.abort()
      await adapter.stop()
      await gateway.close()
    }
  })

  it('O2-N1/N2: disables redundant RFC ws.ping watchdog and logs one-shot warning for empty guild messages without MESSAGE_CONTENT', async () => {
    const restMock = createRecordingFetch(() => createJsonResponse({ id: 'msg-noop' }))
    const gateway = await startMockDiscordGateway(
      (conn) => {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.HELLO,
          d: { heartbeat_interval: 30_000 },
        })
      },
      (conn, frame) => {
        if (frame.op === DiscordGatewayOpcode.IDENTIFY) {
          sendGatewayJson(conn.socket, {
            op: DiscordGatewayOpcode.DISPATCH,
            s: 1,
            t: 'READY',
            d: {
              v: 10,
              session_id: 'intent-warn-sess',
              user: { id: BOT_SNOWFLAKE_ID, username: 'ElysiaIntentWarn', bot: true },
              application: { id: APP_SNOWFLAKE_ID },
            },
          })
        }
      },
    )
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))

    const adapter = new DiscordGatewayAdapter(
      kernel.root,
      DiscordConfigSchema.parse({
        token: SECRET_BOT_TOKEN,
        apiBaseUrl: 'https://discord.mock.local/api/v10',
        gateway: {
          url: `ws://127.0.0.1:${gateway.port}/gateway`,
        },
      }),
      { fetchFn: restMock.fetchFn, random: () => 0.5 },
    )
    kernel.root.protocol.registerAdapter(adapter)

    // Base WsClientAdapter heartbeatIntervalMs must be disabled (0) so Discord relies solely on OP1/OP11.
    expect(
      (adapter as unknown as { readonly policy: { readonly heartbeatIntervalMs: number } }).policy
        .heartbeatIntervalMs,
    ).toBe(0)

    const ctrl = new AbortController()
    try {
      await adapter.start(ctrl.signal)
      await waitForCondition(() => adapter.activeBot?.status === LoginStatus.ONLINE)

      const conn = gateway.connections[0]
      if (conn === undefined) throw new Error('expected active gateway connection')

      // Two consecutive empty guild messages with default intents (MESSAGE_CONTENT disabled)
      for (const msgId of ['empty-1', 'empty-2']) {
        sendGatewayJson(conn.socket, {
          op: DiscordGatewayOpcode.DISPATCH,
          s: msgId === 'empty-1' ? 2 : 3,
          t: 'MESSAGE_CREATE',
          d: {
            id: msgId,
            channel_id: PARENT_CHANNEL_ID,
            guild_id: GUILD_SNOWFLAKE_ID,
            content: '',
            author: { id: HUMAN_SNOWFLAKE_ID, username: 'Alice', bot: false },
            timestamp: '2026-01-01T00:00:00.000Z',
          },
        })
      }
      await waitForCondition(() => inboundEvents.length === 2)

      const intentWarns = kernel.logBuffer
        .queryAfter(0)
        .items.filter(
          (entry) =>
            entry.level === 'warn' &&
            entry.message.includes('gateway.privilegedIntents.messageContent'),
        )
      expect(intentWarns).toHaveLength(1)
    } finally {
      ctrl.abort()
      await adapter.stop()
      await gateway.close()
    }
  })
})
