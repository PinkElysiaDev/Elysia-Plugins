import { randomUUID } from 'node:crypto'
import { createConnection } from 'node:net'
import {
  type CancellableOptions,
  type Context,
  createKernel,
  definePlugin,
  ElysiaError,
  type KernelHandle,
  RootChildGroup,
} from '@elysia-ai/kernel'
import {
  Bot,
  type BotCapabilities,
  type Channel,
  type ChannelTarget,
  ChannelType,
  type Element,
  type Guild,
  GuildMemberChangeAction,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  LoginStatus,
  type Message,
  MessageEncoder,
  ProtocolErrorCode,
  ProtocolRequestKind,
  ProtocolService,
  type ResolvedMedia,
  type SendOptions,
  type User,
} from '@elysia-ai/protocol'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import WebSocket, { WebSocketServer } from 'ws'
import { normalizeSatoriTimestamp } from '../src/satori/codec.ts'
import {
  filterSafeSatoriProxyUrls,
  isBlockedIpAddress,
  parseSatoriXmlToElements,
  protocolEventToSatoriEvent,
  SatoriChannelType,
  SatoriClientAdapter,
  SatoriCloseCode,
  type SatoriDnsLookupFn,
  SatoriEventRingBuffer,
  type SatoriFetchLike,
  SatoriLoginStatus,
  SatoriOpcode,
  SatoriRemoteBot,
  SatoriServer,
  SatoriServerConfigSchema,
  type SatoriSignalFrame,
  satoriEventToProtocolDispatch,
  satoriMessageToElysiaMessage,
  serializeElementsToSatoriXml,
  validateSatoriProxyUrl,
} from '../src/satori/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const TEST_TOKEN = 'satori-federation-secret-token-2026'
const WRONG_TOKEN = 'satori-federation-wrong-token-0000'
const TEST_PLATFORM = 'mockchat'
const TEST_BOT_ID = 'bot-10001'
const SECOND_BOT_ID = 'bot-20002'
const ALLOWED_PROXY_PREFIX = 'https://cdn.example.com/media/'
const ALLOWED_PROXY_TARGET = 'https://cdn.example.com/media/avatar.png'
const PUBLIC_TEST_IP = '93.184.216.34'
const FAST_RECONNECT_MS = 100
const POLL_INTERVAL_MS = 15
const DEFAULT_WAIT_MS = 3_000
const FIVE_MINUTES_MS = 300_000
const PAST_REPLAY_WINDOW_MS = 301_000
const RING_TEST_CAPACITY = 100
const BASE_EPOCH_MS = 1_700_000_000_000
const MAX_SMALL_JSON_BYTES = 256
const MAX_SMALL_PROXY_BYTES = 64
const REPLAY_EVENT_COUNT = 5
const WS_INTERNAL_ERROR_CLOSE_CODE = 1011
const WS_RESTART_CLOSE_CODE = 1012
const AHEAD_CLIENT_SN = 10
const THIRD_PARTY_INITIAL_SN = 100
const THIRD_PARTY_RESTART_DELAY_MS = 20
const HTTP_STATUS_OK = 200
const HTTP_STATUS_FOUND = 302
const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_FORBIDDEN = 403
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_UNSUPPORTED_MEDIA_TYPE = 415
const HTTP_STATUS_NOT_IMPLEMENTED = 501
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503

const MOCK_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: true,
  minEditIntervalMs: 300,
  nativeQuote: true,
  nativeThread: true,
  nativeButtons: true,
  nativeMarkdown: true,
  maxTextLength: 4_000,
  safeChunkLength: 3_500,
  recommendedRatePerSec: 5,
})

interface RecordedOutboundCall {
  readonly target: ChannelTarget
  readonly elements: readonly Element[]
  readonly quoteMessageId?: string
}

class MockEncoder extends MessageEncoder {
  private readonly bufferedElements: Element[] = []
  private readonly sink: MockLocalBot

  constructor(bot: MockLocalBot, target: ChannelTarget, options?: SendOptions) {
    super(bot, target, options)
    this.sink = bot
  }

  protected override async visit(element: Element): Promise<void> {
    this.bufferedElements.push(element)
  }

  protected override async flush(): Promise<void> {
    if (this.bufferedElements.length === 0) return
    const msgId = this.sink.recordOutbound(
      this.target,
      [...this.bufferedElements],
      this.options.quoteMessageId,
    )
    this.bufferedElements.length = 0
    this.results.push(msgId)
  }
}

class MockLocalBot extends Bot {
  readonly platform: string
  readonly botId: string
  readonly capabilities = MOCK_CAPABILITIES
  readonly sentCalls: RecordedOutboundCall[] = []
  readonly editedCalls: Array<{
    readonly messageId: string
    readonly elements: readonly Element[]
  }> = []
  readonly deletedMessageIds: string[] = []
  readonly uploadedMedia: ResolvedMedia[] = []
  readonly getGuildCalls: string[] = []
  readonly getUserCalls: string[] = []
  readonly getChannelCalls: string[] = []
  readonly reactionCalls: Array<{
    readonly op: 'create' | 'delete'
    readonly target: ChannelTarget
    readonly messageId: string
    readonly emoji: string | undefined
  }> = []
  readonly interactionReplies: Array<{
    readonly interactionId: string
    readonly content: string | readonly Element[]
  }> = []
  readonly createdChannels: Array<{
    readonly parentChannelId: string
    readonly name: string
    readonly messageId?: string
  }> = []
  readonly interactionUpdates: Array<{
    readonly target: ChannelTarget
    readonly messageId: string
    readonly content: readonly Element[]
  }> = []
  private nextMessageSeq = 0
  private readonly advertisedProxyUrls: readonly string[]

  constructor(
    ctx: Context,
    platform = TEST_PLATFORM,
    botId = TEST_BOT_ID,
    proxyUrls: readonly string[] = [ALLOWED_PROXY_PREFIX],
  ) {
    super(ctx)
    this.platform = platform
    this.botId = botId
    this.advertisedProxyUrls = proxyUrls
  }

  recordOutbound(
    target: ChannelTarget,
    elements: readonly Element[],
    quoteMessageId?: string,
  ): string {
    this.nextMessageSeq += 1
    this.sentCalls.push({ target, elements, quoteMessageId })
    return `srv-msg-${this.nextMessageSeq}`
  }

  override toLogin() {
    return Object.freeze({ ...super.toLogin(), proxyUrls: this.advertisedProxyUrls })
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new MockEncoder(this, target, options)
  }

  override async editMessage(
    _target: ChannelTarget,
    messageId: string,
    content: Parameters<Bot['editMessage']>[2],
  ): Promise<void> {
    this.editedCalls.push({ messageId, elements: h.normalize(content) })
  }

  override async deleteMessage(_target: ChannelTarget, messageId: string): Promise<void> {
    this.deletedMessageIds.push(messageId)
  }

  override async uploadMedia(media: ResolvedMedia): Promise<string> {
    this.uploadedMedia.push(media)
    return `https://cdn.example.com/media/uploaded-${media.filename}`
  }

  async getGuild(guildId: string, _options?: CancellableOptions): Promise<Guild> {
    this.getGuildCalls.push(guildId)
    return { id: guildId, name: 'Elysia Guild' }
  }

  async getUser(userId: string, _options?: CancellableOptions): Promise<User> {
    this.getUserCalls.push(userId)
    return { id: userId, name: `User-${userId}`, isBot: false }
  }

  async getChannel(channelId: string, _options?: CancellableOptions): Promise<Channel> {
    this.getChannelCalls.push(channelId)
    return { id: channelId, type: ChannelType.TEXT, name: 'general', parentId: 'cat-1' }
  }

  async getMessage(
    target: ChannelTarget,
    messageId: string,
    _options?: CancellableOptions,
  ): Promise<Message> {
    const elements = h.normalize('fetched body')
    return {
      id: messageId,
      elements,
      text: 'fetched body',
      channel: { id: target.channelId, type: ChannelType.TEXT, guildId: target.guildId },
      author: { user: { id: 'u-5', name: 'Alice', isBot: false }, isSelf: false },
      createdAt: BASE_EPOCH_MS,
    }
  }

  async createReaction(
    target: ChannelTarget,
    messageId: string,
    emoji: string,
    _options?: CancellableOptions,
  ): Promise<void> {
    this.reactionCalls.push({ op: 'create', target, messageId, emoji })
  }

  async deleteReaction(
    target: ChannelTarget,
    messageId: string,
    emoji?: string,
    _options?: CancellableOptions,
  ): Promise<void> {
    this.reactionCalls.push({ op: 'delete', target, messageId, emoji })
  }

  async createChannel(
    parentChannelId: string,
    params: { readonly name: string; readonly messageId?: string },
    _options?: CancellableOptions,
  ): Promise<Channel> {
    this.createdChannels.push({
      parentChannelId,
      name: params.name,
      messageId: params.messageId,
    })
    return {
      id: 'thread-new-1',
      type: ChannelType.TEXT,
      name: params.name,
      parentId: parentChannelId,
    }
  }

  async replyInteraction(
    interactionId: string,
    content: string | readonly Element[],
    _options?: Record<string, unknown>,
  ): Promise<void> {
    this.interactionReplies.push({ interactionId, content })
  }

  async updateInteractionMessage(
    target: ChannelTarget,
    messageId: string,
    content: readonly Element[],
    _options?: CancellableOptions,
  ): Promise<void> {
    this.interactionUpdates.push({ target, messageId, content })
  }
}

function waitForCondition(predicate: () => boolean, timeoutMs = DEFAULT_WAIT_MS): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const deadline = Date.now() + timeoutMs
    const poll = (): void => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() >= deadline) {
        reject(new Error(`Condition was not satisfied within ${timeoutMs}ms`))
        return
      }
      setTimeout(poll, POLL_INTERVAL_MS)
    }
    poll()
  })
}

function createSampleInboundMessage(
  botId: string,
  messageId: string,
  text: string,
  senderId = 'user-42',
  isSenderBot = false,
): InboundMessageEvent {
  const elements = h.normalize(text)
  const author = {
    user: { id: senderId, name: `User ${senderId}`, isBot: isSenderBot },
    isSelf: senderId === botId,
  }
  return {
    eventId: randomUUID(),
    type: 'message',
    platform: TEST_PLATFORM,
    botId,
    timestamp: Date.now(),
    target: {
      platform: TEST_PLATFORM,
      botId,
      channelId: 'ch-general',
      guildId: 'guild-1',
      isDirect: false,
    },
    author,
    message: {
      id: messageId,
      elements,
      text: h.toPlainText(elements),
      channel: { id: 'ch-general', type: ChannelType.TEXT, guildId: 'guild-1' },
      guild: { id: 'guild-1', name: 'Guild One' },
      author,
      createdAt: Date.now(),
    },
  }
}

function closeAllServerSockets(targetServer: SatoriServer, reason: string): void {
  const rawSockets = (targetServer as unknown as { clients: Set<{ socket: WebSocket }> }).clients
  for (const session of rawSockets) {
    session.socket.close(WS_RESTART_CLOSE_CODE, reason)
  }
}

function createPublicDnsLookup(): SatoriDnsLookupFn {
  return async () => [{ address: PUBLIC_TEST_IP, family: 4 }]
}

function postSatoriMethod(
  baseUrl: string,
  method: string,
  headers: Readonly<Record<string, string>>,
  body = '{}',
): Promise<Response> {
  return fetch(`${baseUrl}/v1/${method}`, { method: 'POST', headers, body })
}

function sendRawTcpRequest(port: number, rawHttpRequest: string): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    const chunks: Buffer[] = []
    const socket = createConnection({ host: '127.0.0.1', port }, () => {
      socket.write(rawHttpRequest)
    })
    socket.on('data', (chunk) => chunks.push(chunk))
    socket.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')))
    socket.on('error', (error) => reject(error))
  })
}

async function mountKernelWithProtocol(): Promise<KernelHandle> {
  const kernel = createKernel({ rootDir: process.cwd(), logDestination: SILENT_LOG_DESTINATION })
  await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
  return kernel
}

function installProcessErrorTrap(): {
  readonly uncaught: unknown[]
  readonly unhandled: unknown[]
  dispose(): void
} {
  const uncaught: unknown[] = []
  const unhandled: unknown[] = []
  const onUncaught = (error: unknown): void => {
    uncaught.push(error)
  }
  const onUnhandled = (reason: unknown): void => {
    unhandled.push(reason)
  }
  process.on('uncaughtException', onUncaught)
  process.on('unhandledRejection', onUnhandled)
  return {
    uncaught,
    unhandled,
    dispose: () => {
      process.off('uncaughtException', onUncaught)
      process.off('unhandledRejection', onUnhandled)
    },
  }
}

describe('Satori v1 Element XML/AST codec', () => {
  it('round-trips all 12 Elysia elements through Satori XML losslessly', () => {
    const original = h.normalize([
      h.quote('q-99', { authorId: 'u-1', channelId: 'c-1' }),
      h.at('u-42', 'Alice'),
      h.text(' & '),
      h.atAll(),
      h.sharp('ch-7', 'dev'),
      h.image('https://cdn.example.com/a.png', {
        alt: 'cover',
        width: 640,
        height: 480,
        cache: true,
      }),
      h.audio('https://cdn.example.com/a.mp3', { durationMs: 3200, title: 'voice' }),
      h.video('https://cdn.example.com/v.mp4', {
        poster: 'https://cdn.example.com/p.jpg',
        width: 1280,
      }),
      h.file('https://cdn.example.com/spec.pdf', 'spec.pdf', {
        size: 4096,
        mime: 'application/pdf',
      }),
      h.button({ id: 'approve-1', type: 'action', style: 'primary' }, 'Approve'),
      h.markdown('# Title\n\n- item 1', 'gfm'),
      h.card({ title: 'Notice', footer: 'Footer', collapsible: true }, 'Body text'),
      h.raw('mockchat', { stickerId: 77 }, '[sticker]'),
    ])

    const xml = serializeElementsToSatoriXml(original)
    expect(xml).toContain('<img ')
    expect(parseSatoriXmlToElements(xml)).toEqual(original)
  })

  it('prevents XML double-decoding injection, blocks DTD, and keeps unknown tags as text', () => {
    const injected = parseSatoriXmlToElements(
      '&amp;lt;at id=&quot;1&quot;/&amp;gt;<script>x</script>',
    )
    expect(injected).toEqual([h.text('&lt;at id="1"/&gt;<script>x</script>')])
    expect(() => parseSatoriXmlToElements('<!DOCTYPE x [<!ENTITY a "b">]>')).toThrow(ElysiaError)
  })

  it('preserves channel.parentId without polluting target.threadId on categorized text channels', () => {
    const baseEvent = createSampleInboundMessage(TEST_BOT_ID, 'cat-1', 'hello category')
    const categorizedEvent: InboundMessageEvent = {
      ...baseEvent,
      message: {
        ...baseEvent.message,
        channel: { ...baseEvent.message.channel, parentId: 'cat_text_channels' },
      },
    }
    const login = {
      platform: TEST_PLATFORM,
      self_id: TEST_BOT_ID,
      status: SatoriLoginStatus.ONLINE,
    }
    const wire = protocolEventToSatoriEvent({
      sn: 1,
      eventName: 'protocol/message',
      payload: categorizedEvent,
      login,
    })
    const decoded = satoriEventToProtocolDispatch(wire)
    expect(decoded?.eventName).toBe('protocol/message')
    if (decoded?.eventName === 'protocol/message') {
      expect(decoded.payload.target.threadId).toBeUndefined()
      expect(decoded.payload.message.channel.parentId).toBe('cat_text_channels')
    }

    const threadedWire = protocolEventToSatoriEvent({
      sn: 2,
      eventName: 'protocol/message',
      payload: {
        ...categorizedEvent,
        target: { ...categorizedEvent.target, threadId: 'thread-42' },
      },
      login,
    })
    const decodedThread = satoriEventToProtocolDispatch(threadedWire)
    expect(decodedThread?.eventName).toBe('protocol/message')
    if (decodedThread?.eventName === 'protocol/message') {
      expect(decodedThread.payload.target.threadId).toBe('thread-42')
    }
  })

  it('normalizes both Unix ms integers and non-standard ISO-8601 strings in inbound timestamps', () => {
    const isoCreated = '2026-12-09T20:27:05.123Z'
    const isoUpdated = '2026-12-09T20:28:10.000Z'
    const expectedCreatedMs = Date.parse(isoCreated)
    const expectedUpdatedMs = Date.parse(isoUpdated)

    expect(normalizeSatoriTimestamp(BASE_EPOCH_MS, 0)).toBe(BASE_EPOCH_MS)
    expect(normalizeSatoriTimestamp(isoCreated, 0)).toBe(expectedCreatedMs)
    expect(normalizeSatoriTimestamp(String(BASE_EPOCH_MS), 0)).toBe(BASE_EPOCH_MS)
    expect(normalizeSatoriTimestamp('not-a-timestamp', 12345)).toBe(12345)

    const target: ChannelTarget = {
      platform: TEST_PLATFORM,
      botId: TEST_BOT_ID,
      channelId: 'ch-iso',
      guildId: 'g-iso',
      isDirect: false,
    }
    const decodedMessage = satoriMessageToElysiaMessage(
      {
        id: 'iso-msg-1',
        content: 'hello iso',
        created_at: isoCreated as unknown as number,
        updated_at: isoUpdated as unknown as number,
      },
      target,
      TEST_BOT_ID,
    )
    expect(decodedMessage.createdAt).toBe(expectedCreatedMs)
    expect(decodedMessage.updatedAt).toBe(expectedUpdatedMs)

    const decodedEvent = satoriEventToProtocolDispatch({
      sn: 7,
      type: 'message-created',
      timestamp: isoCreated as unknown as number,
      login: { platform: TEST_PLATFORM, self_id: TEST_BOT_ID, status: SatoriLoginStatus.ONLINE },
      channel: { id: 'ch-iso', type: SatoriChannelType.TEXT },
      guild: { id: 'g-iso' },
      message: {
        id: 'iso-msg-2',
        content: 'event iso',
        created_at: isoCreated as unknown as number,
      },
    })
    expect(decodedEvent?.eventName).toBe('protocol/message')
    if (decodedEvent?.eventName === 'protocol/message') {
      expect(decodedEvent.payload.timestamp).toBe(expectedCreatedMs)
      expect(decodedEvent.payload.message.createdAt).toBe(expectedCreatedMs)
    }
  })

  it('rejects SatoriServer tokens shorter than 16 characters in both schema and constructor', async () => {
    expect(SatoriServerConfigSchema.safeParse({ token: 'short-token-15!' }).success).toBe(false)
    expect(SatoriServerConfigSchema.safeParse({ token: 'valid-token-16ch' }).success).toBe(true)

    const kernel = await mountKernelWithProtocol()
    try {
      expect(() => new SatoriServer(kernel.root, { token: 'too-short-15chr' })).toThrow(ElysiaError)
    } finally {
      await kernel.shutdown()
    }
  })
})

describe('Satori v1 bidirectional federation (Server <-> Client)', () => {
  let serverKernel: KernelHandle
  let clientKernel: KernelHandle
  let server: SatoriServer
  let client: SatoriClientAdapter
  let localBot: MockLocalBot
  let clientAbort: AbortController

  beforeEach(async () => {
    serverKernel = await mountKernelWithProtocol()
    clientKernel = await mountKernelWithProtocol()

    localBot = new MockLocalBot(serverKernel.root)
    serverKernel.root.protocol.registerBot(localBot)
    localBot.setUser({ id: TEST_BOT_ID, name: 'ElysiaLocal', isBot: true })
    localBot.setStatus(LoginStatus.ONLINE)

    server = new SatoriServer(serverKernel.root, {
      host: '127.0.0.1',
      port: 0,
      token: TEST_TOKEN,
      maxJsonBodyBytes: MAX_SMALL_JSON_BYTES,
      proxyUrlAllowlist: [ALLOWED_PROXY_PREFIX],
      dnsLookup: createPublicDnsLookup(),
    })
    await server.start()

    clientAbort = new AbortController()
    client = new SatoriClientAdapter(clientKernel.root, {
      endpoint: server.endpointUrl as string,
      token: TEST_TOKEN,
      reconnectPolicy: {
        baseDelayMs: FAST_RECONNECT_MS,
        maxDelayMs: FAST_RECONNECT_MS,
        jitterRatio: 0,
      },
      dnsLookup: createPublicDnsLookup(),
    })
    clientKernel.root.protocol.registerAdapter(client)
    await client.start(clientAbort.signal)
    await client.waitUntilReady()
  })

  afterEach(async () => {
    clientAbort.abort()
    await client.stop()
    await server.stop()
    await clientKernel.shutdown()
    await serverKernel.shutdown()
  })

  it('mirrors bots and forwards outbound ProtocolMethods with AbortSignal', async () => {
    const remoteBot = clientKernel.root.protocol.getBot(TEST_PLATFORM, TEST_BOT_ID)
    expect(remoteBot).toBeInstanceOf(SatoriRemoteBot)
    expect(remoteBot?.status).toBe(LoginStatus.ONLINE)
    expect(remoteBot?.features).toEqual(localBot.features)

    const target: ChannelTarget = {
      platform: TEST_PLATFORM,
      botId: TEST_BOT_ID,
      channelId: 'ch-1',
      guildId: 'g-1',
      isDirect: false,
    }
    const sendResult = await clientKernel.root.protocol.send(
      target,
      [h.at('u-9', 'Bob'), h.text(' hi! '), h.image('https://cdn.example.com/media/1.png')],
      { quoteMessageId: 'q-10' },
    )
    expect(sendResult.messageIds).toEqual(['srv-msg-1'])
    expect(localBot.sentCalls[0]?.quoteMessageId).toBe('q-10')

    await remoteBot?.editMessage(target, 'srv-msg-1', 'updated content')
    await remoteBot?.deleteMessage(target, 'srv-msg-1')
    const uploadedUrl = await remoteBot?.uploadMedia({
      data: new Uint8Array([1, 2, 3, 4]),
      filename: 'clip.png',
      mime: 'image/png',
    })
    expect(localBot.editedCalls).toHaveLength(1)
    expect(localBot.deletedMessageIds).toEqual(['srv-msg-1'])
    expect(uploadedUrl).toBe('https://cdn.example.com/media/uploaded-clip.png')

    const typedRemote = remoteBot as SatoriRemoteBot & {
      getGuild: (
        params: Record<string, unknown>,
      ) => Promise<{ readonly id: string; readonly name: string }>
      getUser: (
        params: Record<string, unknown>,
      ) => Promise<{ readonly id: string; readonly name: string; readonly is_bot: boolean }>
      getChannel: (
        params: Record<string, unknown>,
      ) => Promise<{ readonly id: string; readonly type: number; readonly parent_id: string }>
      createReaction: (params: Record<string, unknown>) => Promise<Record<string, unknown>>
      deleteReaction: (params: Record<string, unknown>) => Promise<Record<string, unknown>>
      replyInteraction: (params: Record<string, unknown>) => Promise<Record<string, unknown>>
    }
    expect(await typedRemote.getGuild({ guild_id: 'g-99' })).toEqual({
      id: 'g-99',
      name: 'Elysia Guild',
    })
    // Native Bot.getGuild must receive exact positional string guildId (never a snake_case object).
    expect(localBot.getGuildCalls).toEqual(['g-99'])

    expect(await typedRemote.getUser({ user_id: 'u-42' })).toEqual({
      id: 'u-42',
      name: 'User-u-42',
      is_bot: false,
    })
    expect(localBot.getUserCalls).toEqual(['u-42'])

    expect(await typedRemote.getChannel({ channel_id: 'ch-77' })).toEqual({
      id: 'ch-77',
      type: SatoriChannelType.TEXT,
      name: 'general',
      parent_id: 'cat-1',
    })
    expect(localBot.getChannelCalls).toEqual(['ch-77'])

    await typedRemote.createReaction({
      channel_id: 'ch-1',
      guild_id: 'g-1',
      message_id: 'srv-msg-1',
      emoji: '👍',
    })
    await typedRemote.deleteReaction({
      channel_id: 'ch-1',
      guild_id: 'g-1',
      message_id: 'srv-msg-1',
      emoji: '👍',
    })
    expect(localBot.reactionCalls).toEqual([
      {
        op: 'create',
        target: {
          platform: TEST_PLATFORM,
          botId: TEST_BOT_ID,
          channelId: 'ch-1',
          guildId: 'g-1',
          isDirect: false,
        },
        messageId: 'srv-msg-1',
        emoji: '👍',
      },
      {
        op: 'delete',
        target: {
          platform: TEST_PLATFORM,
          botId: TEST_BOT_ID,
          channelId: 'ch-1',
          guildId: 'g-1',
          isDirect: false,
        },
        messageId: 'srv-msg-1',
        emoji: '👍',
      },
    ])

    await typedRemote.replyInteraction({ interaction_id: 'int-9', content: 'Approved' })
    expect(localBot.interactionReplies).toEqual([{ interactionId: 'int-9', content: 'Approved' }])

    const createdChannel = await typedRemote.callMethod<{
      readonly id: string
      readonly name: string
      readonly parent_id: string
    }>('channel.create', {
      channel_id: 'ch-parent',
      data: { name: 'incident-thread', message_id: 'srv-msg-1' },
    })
    expect(createdChannel).toEqual({
      id: 'thread-new-1',
      type: SatoriChannelType.TEXT,
      name: 'incident-thread',
      parent_id: 'ch-parent',
    })
    expect(localBot.createdChannels).toEqual([
      { parentChannelId: 'ch-parent', name: 'incident-thread', messageId: 'srv-msg-1' },
    ])

    const fetchedMessage = await typedRemote.callMethod<{
      readonly id: string
      readonly content: string
      readonly created_at: number
    }>('message.get', { channel_id: 'ch-1', guild_id: 'g-1', message_id: 'srv-msg-1' })
    expect(fetchedMessage.id).toBe('srv-msg-1')
    expect(fetchedMessage.content).toBe('fetched body')
    expect(fetchedMessage.created_at).toBe(BASE_EPOCH_MS)

    await typedRemote.callMethod('interaction.update', {
      channel_id: 'ch-1',
      guild_id: 'g-1',
      message_id: 'srv-msg-1',
      content: 'Updated card',
    })
    expect(localBot.interactionUpdates).toHaveLength(1)
    expect(localBot.interactionUpdates[0]?.messageId).toBe('srv-msg-1')
    expect(localBot.interactionUpdates[0]?.target.channelId).toBe('ch-1')

    // Cascaded SatoriServer exposing SatoriRemoteBot continues passthrough without mis-mapping params.
    const relayServer = new SatoriServer(clientKernel.root, {
      host: '127.0.0.1',
      port: 0,
      token: TEST_TOKEN,
    })
    await relayServer.start()
    try {
      const relayResponse = await postSatoriMethod(
        relayServer.endpointUrl as string,
        'guild.get',
        {
          authorization: `Bearer ${TEST_TOKEN}`,
          'content-type': 'application/json',
          'satori-platform': TEST_PLATFORM,
          'satori-user-id': TEST_BOT_ID,
        },
        JSON.stringify({ guild_id: 'g-cascade-7' }),
      )
      expect(relayResponse.status).toBe(HTTP_STATUS_OK)
      expect(await relayResponse.json()).toEqual({ id: 'g-cascade-7', name: 'Elysia Guild' })
      expect(localBot.getGuildCalls).toContain('g-cascade-7')
    } finally {
      await relayServer.stop()
    }

    const aborted = new AbortController()
    aborted.abort(new Error('cancelled-by-caller'))
    await expect(
      typedRemote.callMethod('guild.get', { guild_id: 'g-99' }, { signal: aborted.signal }),
    ).rejects.toThrow('cancelled-by-caller')
  })

  it('relays inbound messages and interactions while strictly separating isSelf from user.isBot', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    const interactionEvents: InteractionEvent[] = []
    clientKernel.root.on('protocol/message', (ev) => inboundEvents.push(ev))
    clientKernel.root.on('protocol/interaction', (ev) => interactionEvents.push(ev))

    serverKernel.root.emit(
      'protocol/message',
      createSampleInboundMessage(TEST_BOT_ID, 'in-1', 'from another bot', 'other-bot-9', true),
    )
    serverKernel.root.emit(
      'protocol/message',
      createSampleInboundMessage(TEST_BOT_ID, 'in-2', 'self echo', TEST_BOT_ID, true),
    )
    serverKernel.root.emit('protocol/interaction', {
      eventId: randomUUID(),
      type: 'interaction',
      platform: TEST_PLATFORM,
      botId: TEST_BOT_ID,
      timestamp: Date.now(),
      kind: InteractionKind.BUTTON,
      interactionId: 'int-1',
      target: {
        platform: TEST_PLATFORM,
        botId: TEST_BOT_ID,
        channelId: 'ch-1',
        guildId: 'g-1',
        isDirect: false,
      },
      author: { user: { id: 'u-7', name: 'Carol', isBot: false }, isSelf: false },
      actionId: 'approve_tool',
      messageId: 'srv-msg-1',
    })

    await waitForCondition(() => inboundEvents.length === 2 && interactionEvents.length === 1)
    expect(inboundEvents[0]?.author.user.isBot).toBe(true)
    expect(inboundEvents[0]?.author.isSelf).toBe(false)
    expect(inboundEvents[1]?.author.isSelf).toBe(true)
    expect(interactionEvents[0]?.actionId).toBe('approve_tool')
  })

  it('replays missed events in exact sn order on reconnect without drops or duplicates', async () => {
    const receivedIds: string[] = []
    clientKernel.root.on('protocol/message', (ev) => receivedIds.push(ev.message.id))

    serverKernel.root.emit(
      'protocol/message',
      createSampleInboundMessage(TEST_BOT_ID, 'm-0', 'before'),
    )
    await waitForCondition(() => receivedIds.includes('m-0'))
    const snBeforeDrop = client.lastSequenceNumber
    expect(snBeforeDrop).toBeGreaterThan(0)

    closeAllServerSockets(server, 'simulated network drop')
    await waitForCondition(() => !client.isReady)

    for (let idx = 1; idx <= REPLAY_EVENT_COUNT; idx += 1) {
      serverKernel.root.emit(
        'protocol/message',
        createSampleInboundMessage(TEST_BOT_ID, `m-${idx}`, `missed #${idx}`),
      )
    }

    await client.waitUntilReady()
    await waitForCondition(() => receivedIds.length === REPLAY_EVENT_COUNT + 1)
    expect(receivedIds).toEqual(['m-0', 'm-1', 'm-2', 'm-3', 'm-4', 'm-5'])
    expect(client.lastSequenceNumber).toBe((snBeforeDrop ?? 0) + REPLAY_EVENT_COUNT)
  })

  it('synchronizes login-added, login-updated, and login-removed remote bot lifecycles', async () => {
    const secondBot = new MockLocalBot(serverKernel.root, TEST_PLATFORM, SECOND_BOT_ID)
    const disposeSecond = serverKernel.root.protocol.registerBot(secondBot)
    secondBot.setStatus(LoginStatus.ONLINE)

    await waitForCondition(
      () =>
        clientKernel.root.protocol.getBot(TEST_PLATFORM, SECOND_BOT_ID)?.status ===
        LoginStatus.ONLINE,
    )

    secondBot.setStatus(LoginStatus.RECONNECTING)
    await waitForCondition(
      () =>
        clientKernel.root.protocol.getBot(TEST_PLATFORM, SECOND_BOT_ID)?.status ===
        LoginStatus.RECONNECTING,
    )

    disposeSecond()
    await waitForCondition(
      () => clientKernel.root.protocol.getBot(TEST_PLATFORM, SECOND_BOT_ID) === undefined,
    )
  })

  it('enforces Bearer auth, headers, Content-Type, JSON syntax, body limit, and capability checks', async () => {
    const base = server.endpointUrl as string
    const authJson = {
      authorization: `Bearer ${TEST_TOKEN}`,
      'content-type': 'application/json',
      'x-platform': TEST_PLATFORM,
      'x-self-id': TEST_BOT_ID,
    }

    const unauth = await postSatoriMethod(base, 'login.get', {
      ...authJson,
      authorization: `Bearer ${WRONG_TOKEN}`,
    })
    expect(unauth.status).toBe(HTTP_STATUS_UNAUTHORIZED)
    expect(await unauth.text()).not.toContain(TEST_TOKEN)

    expect((await fetch(`${base}/v1/login.get`, { method: 'GET' })).status).toBe(
      HTTP_STATUS_METHOD_NOT_ALLOWED,
    )
    expect((await postSatoriMethod(base, 'not.a.method', authJson)).status).toBe(
      HTTP_STATUS_NOT_FOUND,
    )
    expect(
      (await postSatoriMethod(base, 'login.get', { ...authJson, 'satori-platform': 'other' }))
        .status,
    ).toBe(HTTP_STATUS_BAD_REQUEST)
    expect((await postSatoriMethod(base, 'message.create', authJson, '{bad-json')).status).toBe(
      HTTP_STATUS_BAD_REQUEST,
    )
    expect((await postSatoriMethod(base, 'message.create', authJson, '[]')).status).toBe(
      HTTP_STATUS_BAD_REQUEST,
    )
    expect(
      (
        await postSatoriMethod(base, 'message.create', {
          ...authJson,
          'content-type': 'text/plain',
        })
      ).status,
    ).toBe(HTTP_STATUS_UNSUPPORTED_MEDIA_TYPE)
    expect(
      (
        await postSatoriMethod(
          base,
          'message.create',
          authJson,
          JSON.stringify({ channel_id: 'c1', content: 'x'.repeat(MAX_SMALL_JSON_BYTES * 2) }),
        )
      ).status,
    ).toBe(HTTP_STATUS_PAYLOAD_TOO_LARGE)
    expect((await postSatoriMethod(base, 'guild.member.kick', authJson)).status).toBe(
      HTTP_STATUS_NOT_IMPLEMENTED,
    )
    expect(
      (await postSatoriMethod(base, 'message.create', { ...authJson, 'x-self-id': 'absent-bot' }))
        .status,
    ).toBe(HTTP_STATUS_SERVICE_UNAVAILABLE)
  })

  it('rejects bad WS IDENTIFY tokens with 4001 and answers authenticated PING with PONG', async () => {
    const base = server.endpointUrl as string
    const badAbort = new AbortController()
    const badClient = new SatoriClientAdapter(clientKernel.root, {
      endpoint: base,
      token: WRONG_TOKEN,
      platformPrefix: 'bad',
    })
    await badClient.start(badAbort.signal)
    await expect(badClient.waitUntilReady()).rejects.toThrow(ElysiaError)
    badAbort.abort()
    await badClient.stop()

    const wsUrl = `${base.replace(/^http/, 'ws')}/v1/events`
    const unauthWs = new WebSocket(wsUrl)
    await new Promise<void>((resolve) => unauthWs.once('open', resolve))
    const closeCodePromise = new Promise<number>((resolve) =>
      unauthWs.once('close', (code) => resolve(code)),
    )
    unauthWs.send(JSON.stringify({ op: SatoriOpcode.PING }))
    expect(await closeCodePromise).toBe(SatoriCloseCode.UNAUTHORIZED)

    const frames: SatoriSignalFrame[] = []
    const authWs = new WebSocket(wsUrl)
    await new Promise<void>((resolve) => authWs.once('open', resolve))
    authWs.on('message', (data) => frames.push(JSON.parse(String(data)) as SatoriSignalFrame))
    authWs.send(JSON.stringify({ op: SatoriOpcode.IDENTIFY, body: { token: TEST_TOKEN } }))
    await waitForCondition(() => frames.some((frame) => frame.op === SatoriOpcode.READY))
    authWs.send(JSON.stringify({ op: SatoriOpcode.PING }))
    await waitForCondition(() => frames.some((frame) => frame.op === SatoriOpcode.PONG))
    authWs.close(SatoriCloseCode.NORMAL)
  })

  it('returns 400 without crashing on malformed HTTP and WS Upgrade URLs', async () => {
    const port = server.listeningPort as number
    const uncaught: unknown[] = []
    const onUncaught = (error: unknown): void => {
      uncaught.push(error)
    }
    process.on('uncaughtException', onUncaught)
    try {
      const httpReply = await sendRawTcpRequest(
        port,
        'GET http://[invalid HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n',
      )
      expect(httpReply).toContain('HTTP/1.1 400')

      const wsReply = await sendRawTcpRequest(
        port,
        'GET http://[invalid HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n',
      )
      expect(wsReply).toContain('HTTP/1.1 400')
      expect(uncaught).toHaveLength(0)

      // Confirm server remains healthy after malformed packets.
      const healthyRes = await postSatoriMethod(server.endpointUrl as string, 'login.get', {
        authorization: `Bearer ${TEST_TOKEN}`,
        'content-type': 'application/json',
        'x-platform': TEST_PLATFORM,
        'x-self-id': TEST_BOT_ID,
      })
      expect(healthyRes.status).toBe(HTTP_STATUS_OK)
    } finally {
      process.off('uncaughtException', onUncaught)
    }
  })
})

describe('Satori replay ring window, SSRF proxy defenses, and ctx.effect cleanup', () => {
  let kernel: KernelHandle

  beforeEach(async () => {
    kernel = await mountKernelWithProtocol()
  })

  afterEach(async () => {
    await kernel.shutdown()
  })

  it('evicts events past the 5-minute replay window and reports gap detection', () => {
    let fakeNow = BASE_EPOCH_MS
    const ring = new SatoriEventRingBuffer({
      replayWindowMs: FIVE_MINUTES_MS,
      maxBufferedEvents: RING_TEST_CAPACITY,
      now: () => fakeNow,
    })
    const makeEvent = (sn: number) => ({
      sn,
      type: 'message-created',
      timestamp: fakeNow,
      login: { platform: TEST_PLATFORM, self_id: TEST_BOT_ID, status: SatoriLoginStatus.ONLINE },
    })

    ring.append(makeEvent)
    ring.append(makeEvent)
    expect(ring.replayAfter(0).events.map((ev) => ev.sn)).toEqual([1, 2])

    fakeNow += PAST_REPLAY_WINDOW_MS
    ring.append(makeEvent)
    const afterExpiry = ring.replayAfter(1)
    expect(afterExpiry.isGapDetected).toBe(true)
    expect(afterExpiry.events).toEqual([])
    expect(ring.replayAfter(2).events.map((ev) => ev.sn)).toEqual([3])
  })

  it('filters SSRF-unsafe proxyUrls on SatoriRemoteBot and validates CIDR/DNS/prefix rules', async () => {
    expect(isBlockedIpAddress('127.0.0.1')).toBe(true)
    expect(isBlockedIpAddress('169.254.169.254')).toBe(true)
    expect(isBlockedIpAddress('::1')).toBe(true)
    expect(isBlockedIpAddress('::ffff:127.0.0.1')).toBe(true)
    expect(isBlockedIpAddress('::ffff:0:127.0.0.1')).toBe(true)
    expect(isBlockedIpAddress('::ffff:0:169.254.169.254')).toBe(true)
    expect(isBlockedIpAddress('fc00::1')).toBe(true)
    expect(isBlockedIpAddress('fe80::1')).toBe(true)
    expect(isBlockedIpAddress(PUBLIC_TEST_IP)).toBe(false)

    await expect(validateSatoriProxyUrl('http://[::ffff:0:127.0.0.1]/latest')).rejects.toThrow(
      ElysiaError,
    )
    await expect(
      validateSatoriProxyUrl('http://[::ffff:0:169.254.169.254]/latest'),
    ).rejects.toThrow(ElysiaError)

    const mixedUrls = [
      'file:///etc/passwd',
      'gopher://127.0.0.1:6379/',
      'http://127.0.0.1:5140/api/config',
      'http://169.254.169.254/latest/meta-data/',
      'http://metadata.google.internal/computeMetadata/v1/',
      ALLOWED_PROXY_PREFIX,
    ]
    expect(filterSafeSatoriProxyUrls(mixedUrls)).toEqual([ALLOWED_PROXY_PREFIX])

    const rebindingDns: SatoriDnsLookupFn = async (hostname) => {
      if (hostname === 'rebind.example.com') {
        return [
          { address: PUBLIC_TEST_IP, family: 4 },
          { address: '169.254.169.254', family: 4 },
        ]
      }
      return [{ address: PUBLIC_TEST_IP, family: 4 }]
    }
    const remoteBot = new SatoriRemoteBot(kernel.root, {
      endpoint: 'http://127.0.0.1:5500',
      resolveToken: () => TEST_TOKEN,
      login: {
        platform: TEST_PLATFORM,
        self_id: TEST_BOT_ID,
        status: SatoriLoginStatus.ONLINE,
        proxy_urls: mixedUrls,
      },
      dnsLookup: rebindingDns,
    })
    expect(remoteBot.proxyUrls).toEqual([ALLOWED_PROXY_PREFIX])
    await expect(
      remoteBot.validateProxyUrl('https://cdn.example.com.evil.com/media/a.png'),
    ).rejects.toThrow(ElysiaError)
    await expect(
      validateSatoriProxyUrl('https://rebind.example.com/a.png', { dnsLookup: rebindingDns }),
    ).rejects.toThrow(ElysiaError)
  })

  it('scrubs Bearer tokens and URL credentials across HTTP errors, network causes, and aborted fetches', async () => {
    const secretToken = 'satori_super_secret_token_987654321'
    const secretPass = 'SUPER_PASS_999'

    const echo401Bot = new SatoriRemoteBot(kernel.root, {
      endpoint: 'http://127.0.0.1:5500',
      resolveToken: () => secretToken,
      login: { platform: TEST_PLATFORM, self_id: TEST_BOT_ID, status: SatoriLoginStatus.ONLINE },
      fetchFn: async () =>
        new Response(JSON.stringify({ message: `Rejected Bearer ${secretToken}` }), {
          status: HTTP_STATUS_UNAUTHORIZED,
        }),
    })
    const echoErr = await echo401Bot.callMethod('login.get').catch((error: unknown) => error)
    expect(echoErr).toBeInstanceOf(ElysiaError)
    expect((echoErr as Error).message).not.toContain(secretToken)

    const causeLeakBot = new SatoriRemoteBot(kernel.root, {
      endpoint: 'http://127.0.0.1:5500',
      resolveToken: () => secretToken,
      login: { platform: TEST_PLATFORM, self_id: TEST_BOT_ID, status: SatoriLoginStatus.ONLINE },
      fetchFn: async () => {
        throw new Error(
          `connect failed http://user:${secretPass}@peer.test/v1 with Bearer ${secretToken}`,
        )
      },
    })
    const causeErr = await causeLeakBot.callMethod('login.get').catch((error: unknown) => error)
    const serializedCause = `${(causeErr as Error).message} ${(causeErr as Error).stack ?? ''} ${String((causeErr as Error).cause)}`
    expect(serializedCause).not.toContain(secretToken)
    expect(serializedCause).not.toContain(secretPass)

    const abortController = new AbortController()
    const abortLeakBot = new SatoriRemoteBot(kernel.root, {
      endpoint: 'http://127.0.0.1:5500',
      resolveToken: () => secretToken,
      login: { platform: TEST_PLATFORM, self_id: TEST_BOT_ID, status: SatoriLoginStatus.ONLINE },
      fetchFn: async () => {
        abortController.abort()
        throw new Error(`aborted http://user:${secretPass}@peer.test with Bearer ${secretToken}`)
      },
    })
    const abortErr = await abortLeakBot
      .callMethod('login.get', {}, { signal: abortController.signal })
      .catch((error: unknown) => error)
    const serializedAbort = `${(abortErr as Error).message} ${(abortErr as Error).stack ?? ''}`
    expect(serializedAbort).not.toContain(secretToken)
    expect(serializedAbort).not.toContain(secretPass)
  })

  it('blocks private/metadata/redirect/path-traversal SSRF and enforces maxProxyBytes on /v1/proxy', async () => {
    const mockFetch: SatoriFetchLike = async (input) => {
      const url = String(input)
      if (url.endsWith('redirect.png')) {
        return new Response(null, {
          status: HTTP_STATUS_FOUND,
          headers: { location: 'http://169.254.169.254/latest/meta-data/' },
        })
      }
      if (url.endsWith('huge.bin')) {
        return new Response(new Uint8Array(MAX_SMALL_PROXY_BYTES * 2), { status: HTTP_STATUS_OK })
      }
      return new Response(new Uint8Array([9, 8, 7]), {
        status: HTTP_STATUS_OK,
        headers: { 'content-type': 'image/png' },
      })
    }
    const proxyServer = new SatoriServer(kernel.root, {
      port: 0,
      token: TEST_TOKEN,
      proxyUrlAllowlist: [ALLOWED_PROXY_PREFIX],
      maxProxyBytes: MAX_SMALL_PROXY_BYTES,
      dnsLookup: createPublicDnsLookup(),
      fetchFn: mockFetch,
    })
    await proxyServer.start()

    try {
      const base = proxyServer.endpointUrl as string
      const headers = { authorization: `Bearer ${TEST_TOKEN}` }
      const blocked = [
        'http://127.0.0.1:5140/api/config',
        'http://169.254.169.254/latest/meta-data/',
        'file:///etc/passwd',
        'https://cdn.example.com/media/../../etc/passwd',
        'https://cdn.example.com/media/redirect.png',
        'https://unlisted.example.com/pic.png',
      ]
      for (const badTarget of blocked) {
        const res = await fetch(`${base}/v1/proxy/${encodeURIComponent(badTarget)}`, { headers })
        expect(res.status, `expected 403 for ${badTarget}`).toBe(HTTP_STATUS_FORBIDDEN)
      }

      const hugeRes = await fetch(
        `${base}/v1/proxy/${encodeURIComponent('https://cdn.example.com/media/huge.bin')}`,
        { headers },
      )
      expect(hugeRes.status).toBe(HTTP_STATUS_PAYLOAD_TOO_LARGE)

      const okRes = await fetch(`${base}/v1/proxy/${encodeURIComponent(ALLOWED_PROXY_TARGET)}`, {
        headers,
      })
      expect(okRes.status).toBe(HTTP_STATUS_OK)
      expect(okRes.headers.get('x-content-type-options')).toBe('nosniff')
      expect(new Uint8Array(await okRes.arrayBuffer())).toEqual(new Uint8Array([9, 8, 7]))
    } finally {
      await proxyServer.stop()
    }
  })

  it('uses L0 DNS-pinned guard (single lookup) when fetchFn is omitted and blocks rebinding IPs', async () => {
    let dnsCalls = 0
    const pinnedProxyServer = new SatoriServer(kernel.root, {
      port: 0,
      token: TEST_TOKEN,
      proxyUrlAllowlist: [ALLOWED_PROXY_PREFIX],
      dnsLookup: async () => {
        dnsCalls += 1
        return [{ address: '169.254.169.254', family: 4 }]
      },
    })
    await pinnedProxyServer.start()
    try {
      const base = pinnedProxyServer.endpointUrl as string
      const res = await fetch(`${base}/v1/proxy/${encodeURIComponent(ALLOWED_PROXY_TARGET)}`, {
        headers: { authorization: `Bearer ${TEST_TOKEN}` },
      })
      expect(res.status).toBe(HTTP_STATUS_FORBIDDEN)
      expect(dnsCalls).toBe(1)
    } finally {
      await pinnedProxyServer.stop()
    }
  })

  it('supports basePath prefix, propagates member/request events, and closes via ctx.effect', async () => {
    const clientKernel = await mountKernelWithProtocol()
    const bot = new MockLocalBot(kernel.root)
    kernel.root.protocol.registerBot(bot)
    bot.setStatus(LoginStatus.ONLINE)

    let serverRef: SatoriServer | null = null
    const serverFiber = kernel.root.plugin(
      definePlugin({
        name: 'satori-effect-test',
        inject: ['protocol'] as const,
        async apply(ctx) {
          serverRef = new SatoriServer(ctx, { port: 0, basePath: '/satori', token: TEST_TOKEN })
          await serverRef.start()
        },
      }),
    )
    await waitForCondition(() => serverRef?.listeningPort !== null && serverRef !== null)
    const mountedServer = serverRef as unknown as SatoriServer

    const cliAbort = new AbortController()
    const cli = new SatoriClientAdapter(clientKernel.root, {
      endpoint: mountedServer.endpointUrl as string,
      token: TEST_TOKEN,
    })
    clientKernel.root.protocol.registerAdapter(cli)
    await cli.start(cliAbort.signal)
    await cli.waitUntilReady()

    let memberAction: string | undefined
    let requestKind: string | undefined
    clientKernel.root.on('protocol/guild-member-changed', (ev) => {
      memberAction = ev.action
    })
    clientKernel.root.on('protocol/request', (ev) => {
      requestKind = ev.kind
    })

    kernel.root.emit('protocol/guild-member-changed', {
      eventId: randomUUID(),
      type: 'guild-member-changed',
      platform: TEST_PLATFORM,
      botId: TEST_BOT_ID,
      timestamp: Date.now(),
      action: GuildMemberChangeAction.ADDED,
      guild: { id: 'g-1', name: 'Guild' },
      member: { user: { id: 'u-8', name: 'Newbie', isBot: false } },
      user: { id: 'u-8', name: 'Newbie', isBot: false },
    })
    kernel.root.emit('protocol/request', {
      eventId: randomUUID(),
      type: 'request',
      platform: TEST_PLATFORM,
      botId: TEST_BOT_ID,
      timestamp: Date.now(),
      kind: ProtocolRequestKind.FRIEND,
      requestId: 'req-55',
      user: { id: 'u-9', name: 'Friend', isBot: false },
      comment: 'hello!',
    })

    await waitForCondition(() => memberAction !== undefined && requestKind !== undefined)
    expect(memberAction).toBe(GuildMemberChangeAction.ADDED)
    expect(requestKind).toBe(ProtocolRequestKind.FRIEND)

    cliAbort.abort()
    await cli.stop()
    await serverFiber.dispose()
    expect(mountedServer.listeningPort).toBeNull()
    await clientKernel.shutdown()
  })

  it('catches PROTO_BOT_CONFLICT without platformPrefix while keeping local and other remote bots healthy', async () => {
    const serverKernel = await mountKernelWithProtocol()
    const serverCollidingBot = new MockLocalBot(serverKernel.root, TEST_PLATFORM, TEST_BOT_ID)
    const serverHealthyBot = new MockLocalBot(serverKernel.root, TEST_PLATFORM, SECOND_BOT_ID)
    serverKernel.root.protocol.registerBot(serverCollidingBot)
    serverKernel.root.protocol.registerBot(serverHealthyBot)
    serverCollidingBot.setStatus(LoginStatus.ONLINE)
    serverHealthyBot.setStatus(LoginStatus.ONLINE)

    const satoriServer = new SatoriServer(serverKernel.root, {
      host: '127.0.0.1',
      port: 0,
      token: TEST_TOKEN,
      dnsLookup: createPublicDnsLookup(),
    })
    await satoriServer.start()

    // Pre-register a local bot with the same (platform, self_id) on the client node.
    const clientLocalBot = new MockLocalBot(kernel.root, TEST_PLATFORM, TEST_BOT_ID)
    kernel.root.protocol.registerBot(clientLocalBot)
    clientLocalBot.setStatus(LoginStatus.ONLINE)

    const errorTrap = installProcessErrorTrap()
    const clientAbort = new AbortController()
    const clientAdapter = new SatoriClientAdapter(kernel.root, {
      endpoint: satoriServer.endpointUrl as string,
      token: TEST_TOKEN,
      dnsLookup: createPublicDnsLookup(),
    })
    kernel.root.protocol.registerAdapter(clientAdapter)

    try {
      await clientAdapter.start(clientAbort.signal)
      await clientAdapter.waitUntilReady()

      expect(kernel.root.protocol.getBot(TEST_PLATFORM, TEST_BOT_ID)).toBe(clientLocalBot)
      expect(clientAdapter.isOwnedBot(clientLocalBot)).toBe(false)

      const remoteHealthyBot = kernel.root.protocol.getBot(TEST_PLATFORM, SECOND_BOT_ID)
      expect(remoteHealthyBot).toBeInstanceOf(SatoriRemoteBot)
      expect(remoteHealthyBot?.status).toBe(LoginStatus.ONLINE)
      expect(remoteHealthyBot !== undefined && clientAdapter.isOwnedBot(remoteHealthyBot)).toBe(
        true,
      )

      const sendResult = await kernel.root.protocol.send(
        {
          platform: TEST_PLATFORM,
          botId: SECOND_BOT_ID,
          channelId: 'ch-healthy',
          guildId: 'g-1',
          isDirect: false,
        },
        'remote bot still healthy',
      )
      expect(sendResult.messageIds).toEqual(['srv-msg-1'])
      expect(serverHealthyBot.sentCalls).toHaveLength(1)

      serverCollidingBot.setStatus(LoginStatus.RECONNECTING)
      const relayedIds: string[] = []
      kernel.root.on('protocol/message', (ev) => relayedIds.push(ev.message.id))
      serverKernel.root.emit(
        'protocol/message',
        createSampleInboundMessage(SECOND_BOT_ID, 'healthy-in-1', 'after conflict update'),
      )
      await waitForCondition(() => relayedIds.includes('healthy-in-1'))

      expect(errorTrap.uncaught).toEqual([])
      expect(errorTrap.unhandled).toEqual([])
      const serializedErrors = JSON.stringify(
        kernel.logBuffer.queryAfter(0).items.filter((entry) => entry.level === 'error'),
      )
      expect(serializedErrors).toContain(ProtocolErrorCode.BOT_CONFLICT)
      expect(serializedErrors).toContain('platformPrefix')

      clientAbort.abort()
      await clientAdapter.stop()
      expect(kernel.root.protocol.getBot(TEST_PLATFORM, TEST_BOT_ID)).toBe(clientLocalBot)
      expect(kernel.root.protocol.getBot(TEST_PLATFORM, SECOND_BOT_ID)).toBeUndefined()
    } finally {
      errorTrap.dispose()
      clientAbort.abort()
      await clientAdapter.stop()
      await satoriServer.stop()
      await serverKernel.shutdown()
    }
  })

  it('P2-N1: catches synchronous throws in WS message/IDENTIFY path and closes socket with 1011 without crashing process', async () => {
    const serverKernel = await mountKernelWithProtocol()
    const errorTrap = installProcessErrorTrap()
    let shouldThrowTokenError = false
    const satoriServer = new SatoriServer(serverKernel.root, {
      host: '127.0.0.1',
      port: 0,
      resolveToken: () => {
        if (shouldThrowTokenError) {
          throw new Error('simulated secret store failure')
        }
        return TEST_TOKEN
      },
    })

    let clientSocket: WebSocket | null = null
    try {
      await satoriServer.start()
      const endpoint = satoriServer.endpointUrl
      expect(endpoint).not.toBeNull()
      const wsUrl = (endpoint as string).replace(/^http:/, 'ws:')

      shouldThrowTokenError = true
      clientSocket = new WebSocket(`${wsUrl}/v1/events`)
      const closeCode = await new Promise<number>((resolve, reject) => {
        clientSocket?.once('open', () => {
          clientSocket?.send(
            JSON.stringify({ op: SatoriOpcode.IDENTIFY, body: { token: TEST_TOKEN } }),
          )
        })
        clientSocket?.once('close', (code) => resolve(code))
        clientSocket?.once('error', (error) => reject(error))
      })

      expect(closeCode).toBe(WS_INTERNAL_ERROR_CLOSE_CODE)
      expect(errorTrap.uncaught).toEqual([])
      expect(errorTrap.unhandled).toEqual([])
      const serverErrors = serverKernel.logBuffer
        .queryAfter(0)
        .items.filter((entry) => entry.level === 'error')
      expect(
        serverErrors.some((entry) =>
          entry.message.includes('unexpected error in satori server websocket message handler'),
        ),
      ).toBe(true)
    } finally {
      clientSocket?.terminate()
      errorTrap.dispose()
      await satoriServer.stop()
      await serverKernel.shutdown()
    }
  })

  it('PL03: signals gap on sequence reset, replays same-instance events cleanly, and delivers events after server restart with or without stream_id', async () => {
    const ring = new SatoriEventRingBuffer({
      replayWindowMs: FIVE_MINUTES_MS,
      maxBufferedEvents: RING_TEST_CAPACITY,
    })
    const makeRingEvent = (sn: number) => ({
      sn,
      type: 'message-created',
      timestamp: BASE_EPOCH_MS,
      login: { platform: TEST_PLATFORM, self_id: TEST_BOT_ID, status: SatoriLoginStatus.ONLINE },
    })
    ring.append(makeRingEvent)
    ring.append(makeRingEvent)
    const resetReplay = ring.replayAfter(AHEAD_CLIENT_SN)
    expect(resetReplay.isGapDetected).toBe(true)
    expect(resetReplay.events.map((event) => event.sn)).toEqual([1, 2])
    expect(ring.replayAfter(2)).toEqual({ events: [], isGapDetected: false })

    // (a) Same-instance reconnect replays missed events and ignores duplicate sn frames.
    const sameServerKernel = await mountKernelWithProtocol()
    const sameBot = new MockLocalBot(sameServerKernel.root)
    sameServerKernel.root.protocol.registerBot(sameBot)
    sameBot.setStatus(LoginStatus.ONLINE)

    const serverOne = new SatoriServer(sameServerKernel.root, {
      host: '127.0.0.1',
      port: 0,
      token: TEST_TOKEN,
    })
    let serverTwo: SatoriServer | null = null
    const clientKernel = await mountKernelWithProtocol()
    const restartAbort = new AbortController()
    let restartClient: SatoriClientAdapter | null = null
    const thirdPartyKernel = await mountKernelWithProtocol()
    const thirdPartyAbort = new AbortController()
    let thirdPartyClient: SatoriClientAdapter | null = null
    let thirdPartyWss: WebSocketServer | null = null

    try {
      await serverOne.start()
      const boundPort = serverOne.listeningPort
      expect(boundPort).not.toBeNull()
      const endpointUrl = serverOne.endpointUrl as string

      restartClient = new SatoriClientAdapter(clientKernel.root, {
        endpoint: endpointUrl,
        token: TEST_TOKEN,
        reconnectPolicy: {
          baseDelayMs: FAST_RECONNECT_MS,
          maxDelayMs: FAST_RECONNECT_MS,
          jitterRatio: 0,
        },
      })
      const receivedIds: string[] = []
      clientKernel.root.on('protocol/message', (event) => receivedIds.push(event.message.id))

      await restartClient.start(restartAbort.signal)
      await restartClient.waitUntilReady()

      for (const sequenceIndex of [1, 2, 3]) {
        sameServerKernel.root.emit(
          'protocol/message',
          createSampleInboundMessage(
            TEST_BOT_ID,
            `old-${sequenceIndex}`,
            `old message ${sequenceIndex}`,
          ),
        )
      }
      await waitForCondition(() => receivedIds.length === 3)
      expect(restartClient.lastSequenceNumber).toBe(3)

      closeAllServerSockets(serverOne, 'drop for same-instance replay')
      await waitForCondition(() => !restartClient?.isReady)
      sameServerKernel.root.emit(
        'protocol/message',
        createSampleInboundMessage(TEST_BOT_ID, 'old-4', 'missed same instance'),
      )
      await restartClient.waitUntilReady()
      await waitForCondition(() => receivedIds.includes('old-4'))
      expect(receivedIds).toEqual(['old-1', 'old-2', 'old-3', 'old-4'])
      expect(restartClient.lastSequenceNumber).toBe(4)

      // (b) Fresh SatoriServer instance restarts sequence at 0 with a new stream_id.
      await serverOne.stop()
      await waitForCondition(() => !restartClient?.isReady)

      serverTwo = new SatoriServer(sameServerKernel.root, {
        host: '127.0.0.1',
        port: boundPort as number,
        token: TEST_TOKEN,
      })
      await serverTwo.start()
      await restartClient.waitUntilReady()
      await waitForCondition(() => restartClient?.lastSequenceNumber === undefined)

      for (const sequenceIndex of [1, 2, 3, 4]) {
        sameServerKernel.root.emit(
          'protocol/message',
          createSampleInboundMessage(
            TEST_BOT_ID,
            `new-${sequenceIndex}`,
            `new message ${sequenceIndex}`,
          ),
        )
      }
      await waitForCondition(() =>
        ['new-1', 'new-2', 'new-3', 'new-4'].every((id) => receivedIds.includes(id)),
      )
      expect(receivedIds.slice(-4)).toEqual(['new-1', 'new-2', 'new-3', 'new-4'])
      expect(restartClient.lastSequenceNumber).toBe(4)

      // (c) Third-party server without stream_id restarts from sn = 1 after lastSn = 100.
      thirdPartyWss = new WebSocketServer({ host: '127.0.0.1', port: 0, path: '/v1/events' })
      await new Promise<void>((resolve) => thirdPartyWss?.once('listening', () => resolve()))
      const wsPort = (thirdPartyWss.address() as { port: number }).port
      let connectionCount = 0
      const makeWireEvent = (sn: number, id: string) => ({
        sn,
        type: 'message-created',
        timestamp: Date.now(),
        login: {
          platform: TEST_PLATFORM,
          self_id: TEST_BOT_ID,
          status: SatoriLoginStatus.ONLINE,
        },
        channel: { id: 'ch-tp', type: SatoriChannelType.TEXT },
        user: { id: 'u-tp', name: 'ThirdPartyUser', is_bot: false },
        message: { id, content: `tp-${id}` },
      })

      thirdPartyWss.on('connection', (socket) => {
        connectionCount += 1
        const currentConnection = connectionCount
        socket.on('message', (raw) => {
          const frame = JSON.parse(String(raw)) as SatoriSignalFrame
          if (frame.op !== SatoriOpcode.IDENTIFY) return
          socket.send(
            JSON.stringify({
              op: SatoriOpcode.READY,
              body: {
                logins: [
                  {
                    platform: TEST_PLATFORM,
                    self_id: TEST_BOT_ID,
                    status: SatoriLoginStatus.ONLINE,
                  },
                ],
                proxy_urls: [],
              },
            }),
          )
          if (currentConnection === 1) {
            socket.send(
              JSON.stringify({
                op: SatoriOpcode.EVENT,
                body: makeWireEvent(THIRD_PARTY_INITIAL_SN, 'tp-100'),
              }),
            )
            setTimeout(
              () => socket.close(WS_RESTART_CLOSE_CODE, 'third-party restart'),
              THIRD_PARTY_RESTART_DELAY_MS,
            )
            return
          }
          socket.send(JSON.stringify({ op: SatoriOpcode.EVENT, body: makeWireEvent(1, 'tp-1') }))
          socket.send(JSON.stringify({ op: SatoriOpcode.EVENT, body: makeWireEvent(2, 'tp-2') }))
          socket.send(JSON.stringify({ op: SatoriOpcode.EVENT, body: makeWireEvent(3, 'tp-3') }))
          socket.send(
            JSON.stringify({ op: SatoriOpcode.EVENT, body: makeWireEvent(3, 'tp-3-dup') }),
          )
        })
      })

      const thirdPartyIds: string[] = []
      thirdPartyKernel.root.on('protocol/message', (event) => thirdPartyIds.push(event.message.id))
      thirdPartyClient = new SatoriClientAdapter(thirdPartyKernel.root, {
        endpoint: `http://127.0.0.1:${wsPort}`,
        token: TEST_TOKEN,
        reconnectPolicy: {
          baseDelayMs: FAST_RECONNECT_MS,
          maxDelayMs: FAST_RECONNECT_MS,
          jitterRatio: 0,
        },
      })
      await thirdPartyClient.start(thirdPartyAbort.signal)
      await waitForCondition(() => thirdPartyIds.length === 4)
      expect(thirdPartyIds).toEqual(['tp-100', 'tp-1', 'tp-2', 'tp-3'])
      expect(thirdPartyClient.lastSequenceNumber).toBe(3)
    } finally {
      thirdPartyAbort.abort()
      await thirdPartyClient?.stop()
      if (thirdPartyWss !== null) {
        await new Promise<void>((resolve) => thirdPartyWss?.close(() => resolve()))
      }
      await thirdPartyKernel.shutdown()
      restartAbort.abort()
      await restartClient?.stop()
      await serverTwo?.stop()
      await serverOne.stop()
      await sameServerKernel.shutdown()
    }
  })
})
