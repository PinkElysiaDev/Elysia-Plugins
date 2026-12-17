import { createHash, randomUUID } from 'node:crypto'
import { createServer, type IncomingMessage } from 'node:http'
import type { AddressInfo, Socket } from 'node:net'
import path from 'node:path'
import {
  AgentEventName,
  AgentService,
  ContentBlockType,
  FinishReason,
  LlmService,
  MemoryCategory,
  MemoryVisibility,
  ToolApprovalPolicy,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import { ApprovalNotifyMode, BotAgentFusionService } from '@elysia-ai/bot-agent'
import { DatabaseService, MemoryNamespaceType } from '@elysia-ai/database'
import {
  type BootstrapResult,
  bootstrapKernel,
  type Context,
  createKernel,
  type DefaultChannelRoutingConfig,
  type KernelHandle,
  type KernelPlugin,
  LogLevel,
  RootChildGroup,
  ShutdownReason,
  type UserId,
} from '@elysia-ai/kernel'
import {
  DiscordComponentAckMode,
  DiscordComponentType,
  DiscordConfigSchema,
  DiscordGatewayAdapter,
  DiscordGatewayOpcode,
  type DiscordGatewayPayload,
  DiscordInteractionType,
  DiscordChannelType as DiscordWireChannelType,
} from '@elysia-ai/plugin-adapter-discord'
import {
  computeLarkSignature,
  encryptLarkPayload,
  LarkConfigSchema,
  LarkMode,
  LarkWebhookAdapter,
} from '@elysia-ai/plugin-adapter-lark'
import {
  createSatoriAdapterRuntime,
  SatoriAdapterConfigSchema,
  SatoriAdapterMode,
  SatoriRemoteBot,
} from '@elysia-ai/plugin-adapter-satori'
import {
  TELEGRAM_PLATFORM,
  TelegramConfigSchema,
  TelegramMode,
  TelegramWebhookAdapter,
} from '@elysia-ai/plugin-adapter-telegram'
import { createMemoryPlugin } from '@elysia-ai/plugin-memory'
import {
  Bot,
  type BotCapabilities,
  type ChannelTarget,
  ChannelType,
  type Element,
  h,
  type InboundMessageEvent,
  LoginStatus,
  MessageEncoder,
  ProtocolService,
  type SendOptions,
} from '@elysia-ai/protocol'
import {
  ChannelRoutingMode,
  CommandServiceImpl,
  FilterServiceImpl,
  I18nServiceImpl,
  IdentityServiceImpl,
  PermissionServiceImpl,
  RuntimeServiceImpl,
  SelfMessagePolicy,
  UnownedChannelFallback,
} from '@elysia-ai/runtime'
import {
  createMockLlmProvider,
  createTempWorkspace,
  type TempWorkspace,
  waitForEvent,
} from '@elysia-ai/test-utils'
import { afterEach, describe, expect, it } from 'vitest'
import { z } from 'zod'

const SILENT_LOG_DESTINATION = { write(): void {} }
const LOOPBACK_HOST = '127.0.0.1'
const EPHEMERAL_PORT = 0
const CONFIG_FILENAME = 'elysia.config.json'
const DEFAULT_DB_RELATIVE_URL = 'file:./data/elysia.db'
const MOCK_MODEL_ID = 'mock/elysia-v1'
const JSON_INDENT = 2
const ZERO_AUDIT_GRACE_MS = 0
const CLEAN_SHUTDOWN_EXIT_CODE = 0
const CONDITION_POLL_MS = 10
const CONDITION_TIMEOUT_MS = 5_000
const EVENT_WAIT_TIMEOUT_MS = 5_000
const FAST_EDIT_INTERVAL_MS = 10
const FUSION_EDIT_THROTTLE_MS = 200
const FAST_RATE_INTERVAL_MS = 100
const FAST_RATE_BURST = 10
const FAST_SATORI_RECONNECT_MS = 30
const FAST_LARK_CARD_ACK_MS = 40
const DEFAULT_FAILOVER_GRACE_MS = 30_000
const ADMIN_RANK = 100
const MEMBER_RANK = 10
const HTTP_STATUS_OK = 200
const WS_RESTART_CLOSE_CODE = 1012
const BASE_UNIX_SEC = 1_700_000_000

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11'
const WS_FIN_BIT = 0x80
const WS_MASK_BIT = 0x80
const WS_OPCODE_MASK = 0x0f
const WS_PAYLOAD_LEN_MASK = 0x7f
const WS_OPCODE_TEXT = 0x01
const WS_OPCODE_CLOSE = 0x08
const WS_OPCODE_PING = 0x09
const WS_OPCODE_PONG = 0x0a
const WS_HEADER_MIN_BYTES = 2
const WS_SMALL_LEN_MAX = 125
const WS_EXTENDED_LEN_16 = 126
const WS_EXTENDED_LEN_64 = 127
const WS_LEN16_BYTES = 2
const WS_LEN64_BYTES = 8
const WS_MAX_UINT16 = 65_535
const WS_MASK_KEY_BYTES = 4

const SATORI_TOKEN = 'm5-satori-federation-secret-token'
const SATORI_PLATFORM = 'onebot'
const SATORI_LOCAL_BOT_ID = 'satori-local-bot-1'

const TG_BOT_ID = 90001
const TG_BOT_ID_STR = String(TG_BOT_ID)
const TG_BOT_TOKEN = '90001:M5_INTEGRATION_TG_TOKEN'
const TG_WEBHOOK_SECRET = 'm5_tg_webhook_secret_token'
const TG_USER_ALICE_ID = 71001
const TG_USER_MEMBER_ID = 71002
const TG_DM_CHAT_ID = 71001
const TG_GROUP_CHAT_ID = -100998877

const DC_BOT_ID = '100000000000000101'
const DC_APP_ID = '200000000000000101'
const DC_GUILD_ID = '300000000000000101'
const DC_PARENT_CHANNEL_ID = '400000000000000101'
const DC_THREAD_ALPHA_ID = '500000000000000101'
const DC_THREAD_BETA_ID = '500000000000000102'
const DC_DM_CHANNEL_ID = '600000000000000101'
const DC_USER_ALICE_ID = '700000000000000101'
const DC_USER_BLOCKED_ID = '700000000000000102'
const DC_BOT_TOKEN = 'M5_DISCORD_TOKEN.SECRET_PART.SIGNATURE_PART'

const LARK_APP_ID = 'cli_m5_lark_app'
const LARK_BOT_OPEN_ID = 'ou_m5_lark_bot'
const LARK_APP_SECRET = 'sec_m5_lark_app_secret'
const LARK_ENCRYPT_KEY = 'enc_m5_lark_encrypt_key'
const LARK_VERIFY_TOKEN = 'vtok_m5_lark_verify_token'
const LARK_TENANT_TOKEN = 't-m5-lark-tenant-token'
const LARK_TENANT_KEY = 'tenant_m5_corp'
const LARK_DM_CHAT_ID = 'oc_m5_lark_dm_1'
const LARK_USER_ALICE_ID = 'ou_m5_lark_alice'
const LARK_TOKEN_EXPIRE_SEC = 7_200

const EXTRACT_BIND_CODE_PATTERN =
  /[ABCDEFGHJKMNPQRSTVWXYZ23456789]{4}-[ABCDEFGHJKMNPQRSTVWXYZ23456789]{4}/

const BASIC_BOT_CAPS: BotCapabilities = Object.freeze({
  streamingEdit: false,
  minEditIntervalMs: null,
  nativeQuote: true,
  nativeThread: false,
  nativeButtons: false,
  nativeMarkdown: false,
  maxTextLength: 4_000,
  safeChunkLength: 3_500,
  recommendedRatePerSec: 5,
})

const DEFAULT_SHARED_ROUTING: DefaultChannelRoutingConfig = Object.freeze({
  mode: ChannelRoutingMode.SHARED,
  fallback: UnownedChannelFallback.CLAIM,
  allowMentionOverride: true,
  failoverGraceMs: DEFAULT_FAILOVER_GRACE_MS,
})

const EXCLUSIVE_CLAIM_ROUTING: DefaultChannelRoutingConfig = Object.freeze({
  mode: ChannelRoutingMode.EXCLUSIVE_AUTO,
  fallback: UnownedChannelFallback.CLAIM,
  allowMentionOverride: true,
  failoverGraceMs: DEFAULT_FAILOVER_GRACE_MS,
})

interface DecodedWsFrame {
  readonly opcode: number
  readonly payload: Buffer
  readonly consumedBytes: number
}

interface MinimalWsConnection {
  readonly socket: Socket
  readonly sendText: (text: string) => void
  readonly destroy: () => void
}

interface MinimalWsServer {
  readonly port: number
  readonly connections: Set<MinimalWsConnection>
  readonly close: () => Promise<void>
}

interface RecordedHttpCall {
  readonly method: string
  readonly url: string
  readonly body: unknown
}

interface M5StackHandle {
  readonly workspace: TempWorkspace
  readonly kernel: KernelHandle
  readonly shutdown: () => Promise<void>
}

type CleanupCallback = () => Promise<void> | void

const activeCleanups: CleanupCallback[] = []

afterEach(async () => {
  while (activeCleanups.length > 0) {
    const cleanup = activeCleanups.pop()
    if (cleanup !== undefined) await cleanup()
  }
})

async function waitForCondition(
  predicate: () => boolean,
  description: string,
  timeoutMs = CONDITION_TIMEOUT_MS,
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error(`Timed out waiting for: ${description}`)
    }
    await new Promise((resolve) => setTimeout(resolve, CONDITION_POLL_MS))
  }
}

function createJsonResponse(payload: unknown, status = HTTP_STATUS_OK): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json' },
  })
}

function parseOptionalJsonBody(rawBody: RequestInit['body']): unknown {
  if (typeof rawBody !== 'string' || rawBody.length === 0) return rawBody ?? {}
  try {
    return JSON.parse(rawBody) as unknown
  } catch {
    return rawBody
  }
}

function encodeWsFrame(opcode: number, payload: Buffer): Buffer {
  const len = payload.length
  if (len <= WS_SMALL_LEN_MAX) {
    const header = Buffer.alloc(WS_HEADER_MIN_BYTES)
    header[0] = WS_FIN_BIT | opcode
    header[1] = len
    return Buffer.concat([header, payload])
  }
  if (len <= WS_MAX_UINT16) {
    const header = Buffer.alloc(WS_HEADER_MIN_BYTES + WS_LEN16_BYTES)
    header[0] = WS_FIN_BIT | opcode
    header[1] = WS_EXTENDED_LEN_16
    header.writeUInt16BE(len, WS_HEADER_MIN_BYTES)
    return Buffer.concat([header, payload])
  }
  const header = Buffer.alloc(WS_HEADER_MIN_BYTES + WS_LEN64_BYTES)
  header[0] = WS_FIN_BIT | opcode
  header[1] = WS_EXTENDED_LEN_64
  header.writeBigUInt64BE(BigInt(len), WS_HEADER_MIN_BYTES)
  return Buffer.concat([header, payload])
}

function tryDecodeWsFrame(buffer: Buffer): DecodedWsFrame | null {
  if (buffer.length < WS_HEADER_MIN_BYTES) return null
  const firstByte = buffer[0] ?? 0
  const secondByte = buffer[1] ?? 0
  const opcode = firstByte & WS_OPCODE_MASK
  const isMasked = (secondByte & WS_MASK_BIT) !== 0
  let payloadLen = secondByte & WS_PAYLOAD_LEN_MASK
  let offset = WS_HEADER_MIN_BYTES

  if (payloadLen === WS_EXTENDED_LEN_16) {
    if (buffer.length < offset + WS_LEN16_BYTES) return null
    payloadLen = buffer.readUInt16BE(offset)
    offset += WS_LEN16_BYTES
  } else if (payloadLen === WS_EXTENDED_LEN_64) {
    if (buffer.length < offset + WS_LEN64_BYTES) return null
    payloadLen = Number(buffer.readBigUInt64BE(offset))
    offset += WS_LEN64_BYTES
  }

  const maskLen = isMasked ? WS_MASK_KEY_BYTES : 0
  const totalBytes = offset + maskLen + payloadLen
  if (buffer.length < totalBytes) return null

  const payload = Buffer.alloc(payloadLen)
  if (isMasked) {
    for (let idx = 0; idx < payloadLen; idx += 1) {
      payload[idx] =
        (buffer[offset + WS_MASK_KEY_BYTES + idx] ?? 0) ^
        (buffer[offset + (idx % WS_MASK_KEY_BYTES)] ?? 0)
    }
  } else {
    buffer.copy(payload, 0, offset, offset + payloadLen)
  }
  return { opcode, payload, consumedBytes: totalBytes }
}

function buildWsUpgradeHandshake(secKey: string): string {
  const acceptKey = createHash('sha1').update(`${secKey}${WS_GUID}`).digest('base64')
  return [
    'HTTP/1.1 101 Switching Protocols',
    'Upgrade: websocket',
    'Connection: Upgrade',
    `Sec-WebSocket-Accept: ${acceptKey}`,
    '',
    '',
  ].join('\r\n')
}

function attachWsFrameReader(
  socket: Socket,
  conn: MinimalWsConnection,
  onText: (conn: MinimalWsConnection, text: string) => void,
  onClose: () => void,
): void {
  let pending = Buffer.alloc(0)
  socket.on('data', (chunk: Buffer) => {
    pending = Buffer.concat([pending, chunk])
    let frame = tryDecodeWsFrame(pending)
    while (frame !== null) {
      pending = pending.subarray(frame.consumedBytes)
      if (frame.opcode === WS_OPCODE_PING) {
        socket.write(encodeWsFrame(WS_OPCODE_PONG, frame.payload))
      } else if (frame.opcode === WS_OPCODE_CLOSE) {
        socket.end(encodeWsFrame(WS_OPCODE_CLOSE, Buffer.alloc(0)))
      } else if (frame.opcode === WS_OPCODE_TEXT) {
        onText(conn, frame.payload.toString('utf8'))
      }
      frame = tryDecodeWsFrame(pending)
    }
  })
  socket.once('close', onClose)
  socket.once('error', onClose)
}

async function startMinimalWsServer(
  onConnect: (conn: MinimalWsConnection) => void,
  onText: (conn: MinimalWsConnection, text: string) => void,
): Promise<MinimalWsServer> {
  const httpServer = createServer()
  const connections = new Set<MinimalWsConnection>()

  httpServer.on('upgrade', (request: IncomingMessage, socket: Socket) => {
    socket.write(buildWsUpgradeHandshake(String(request.headers['sec-websocket-key'] ?? '')))
    const conn: MinimalWsConnection = {
      socket,
      sendText: (text) => {
        if (!socket.destroyed)
          socket.write(encodeWsFrame(WS_OPCODE_TEXT, Buffer.from(text, 'utf8')))
      },
      destroy: () => {
        if (!socket.destroyed) socket.destroy()
      },
    }
    connections.add(conn)
    attachWsFrameReader(socket, conn, onText, () => connections.delete(conn))
    onConnect(conn)
  })

  await new Promise<void>((resolve) => httpServer.listen(EPHEMERAL_PORT, LOOPBACK_HOST, resolve))
  const port = (httpServer.address() as AddressInfo).port
  return {
    port,
    connections,
    close: async () => {
      for (const conn of [...connections]) conn.destroy()
      connections.clear()
      await new Promise<void>((resolve) => httpServer.close(() => resolve()))
    },
  }
}

class LocalCaptureEncoder extends MessageEncoder {
  readonly #onFlush: (text: string) => string
  readonly #parts: string[] = []

  constructor(
    bot: Bot,
    target: ChannelTarget,
    options: SendOptions,
    onFlush: (text: string) => string,
  ) {
    super(bot, target, options)
    this.#onFlush = onFlush
  }

  protected async visit(element: Element): Promise<void> {
    this.#parts.push(h.toPlainText(element))
  }

  async flush(): Promise<void> {
    const text = this.#parts.join('')
    this.#parts.length = 0
    if (text.length === 0) return
    this.results.push(this.#onFlush(text))
  }
}

class LocalLoopbackBot extends Bot {
  readonly platform: string
  readonly botId: string
  readonly capabilities: BotCapabilities = BASIC_BOT_CAPS
  readonly sent: { readonly channelId: string; readonly text: string }[] = []
  #seq = 1

  constructor(ctx: Context, platform: string, botId: string) {
    super(ctx)
    this.platform = platform
    this.botId = botId
  }

  createEncoder(target: ChannelTarget, options: SendOptions = {}): MessageEncoder {
    return new LocalCaptureEncoder(this, target, options, (text) => {
      this.sent.push({ channelId: target.channelId, text })
      return `${this.botId}-msg-${String(this.#seq++)}`
    })
  }
}

function buildConfigJson(defaultChannelRouting: DefaultChannelRoutingConfig): string {
  const payload = {
    schemaVersion: 1,
    runtime: {
      prefixes: ['/'],
      nicknames: ['Elysia'],
      defaultLocale: 'zh-CN',
      selfMessagePolicy: SelfMessagePolicy.OBSERVE_ONLY,
      strictSecrets: false,
      defaultChannelRouting,
      log: { level: 'error', file: { enabled: false } },
    },
    database: { dialect: 'sqlite', url: DEFAULT_DB_RELATIVE_URL },
    agent: { defaultModel: MOCK_MODEL_ID, maxStepsPerTurn: 10, maxConcurrentTurns: 4 },
    entries: [],
  }
  return `${JSON.stringify(payload, null, JSON_INDENT)}\n`
}

async function mountM5BusinessServices(
  kernel: KernelHandle,
  rootDir: string,
  shouldMountAgent: boolean,
): Promise<void> {
  const services: {
    readonly plugin: KernelPlugin<Record<string, unknown>>
    readonly config?: Record<string, unknown>
  }[] = [
    { plugin: ProtocolService as KernelPlugin<Record<string, unknown>> },
    { plugin: IdentityServiceImpl as KernelPlugin<Record<string, unknown>> },
    { plugin: I18nServiceImpl as KernelPlugin<Record<string, unknown>> },
    { plugin: FilterServiceImpl as KernelPlugin<Record<string, unknown>> },
    { plugin: PermissionServiceImpl as KernelPlugin<Record<string, unknown>> },
    { plugin: RuntimeServiceImpl as KernelPlugin<Record<string, unknown>> },
    { plugin: CommandServiceImpl as KernelPlugin<Record<string, unknown>> },
  ]
  if (shouldMountAgent) {
    services.push(
      { plugin: LlmService as KernelPlugin<Record<string, unknown>> },
      {
        plugin: AgentService as KernelPlugin<Record<string, unknown>>,
        config: { workspaceRoot: rootDir },
      },
      {
        plugin: createMemoryPlugin() as unknown as KernelPlugin<Record<string, unknown>>,
        config: {},
      },
      {
        plugin: BotAgentFusionService as KernelPlugin<Record<string, unknown>>,
        config: {
          config: {
            coalesce: { enabled: false },
            rateLimit: {
              minIntervalMsPerChannel: FAST_RATE_INTERVAL_MS,
              burstSize: FAST_RATE_BURST,
            },
            streaming: { editThrottleMs: FUSION_EDIT_THROTTLE_MS, showToolSummary: true },
            trigger: { directAutoReply: true, mentionSelf: true, prefixes: ['!'] },
            approvalRelay: { notifyMode: ApprovalNotifyMode.CHANNEL_CARD },
          },
        },
      },
    )
  }
  for (const spec of services) {
    const fiber = kernel.mountRootChild(RootChildGroup.BUSINESS, spec.plugin, spec.config)
    await Promise.resolve(fiber)
  }
}

async function createM5Stack(options?: {
  readonly shouldMountAgent?: boolean
  readonly routing?: DefaultChannelRoutingConfig
}): Promise<M5StackHandle> {
  const workspace = await createTempWorkspace({
    prefix: 'elysia-m5-',
    files: { [CONFIG_FILENAME]: buildConfigJson(options?.routing ?? DEFAULT_SHARED_ROUTING) },
  })
  activeCleanups.push(() => workspace.cleanup())
  const configPath = path.join(workspace.rootDir, CONFIG_FILENAME)
  const bootstrap: BootstrapResult = await bootstrapKernel({
    kernelOptions: {
      rootDir: workspace.rootDir,
      configPath,
      logLevel: LogLevel.ERROR,
      logDestination: SILENT_LOG_DESTINATION,
    },
    configOptions: { configPath },
    mountDatabase: async (kernel) => {
      await Promise.resolve(
        kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService, {
          baseDir: workspace.rootDir,
        }),
      )
    },
    mountBusinessCore: async (kernel) => {
      await mountM5BusinessServices(kernel, workspace.rootDir, options?.shouldMountAgent ?? true)
    },
    auditGraceMs: ZERO_AUDIT_GRACE_MS,
  })
  const shutdown = async (): Promise<void> => {
    if (!bootstrap.kernel.isShuttingDown()) {
      await bootstrap.kernel.shutdown({
        reason: ShutdownReason.MANUAL,
        exitCode: CLEAN_SHUTDOWN_EXIT_CODE,
      })
    }
    await workspace.cleanup()
  }
  activeCleanups.push(shutdown)
  return { workspace, kernel: bootstrap.kernel, shutdown }
}

function resolveRequestUrl(input: string | URL | Request): string {
  if (typeof input === 'string') return input
  if (input instanceof URL) return input.toString()
  return input.url
}

function createTelegramMockFetch(calls: RecordedHttpCall[]): typeof fetch {
  let nextMsgId = 100
  return async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const url = resolveRequestUrl(input)
    const method = url.slice(url.lastIndexOf('/') + 1)
    calls.push({ method, url, body: parseOptionalJsonBody(init?.body) })
    if (method === 'getMe') {
      return createJsonResponse({
        ok: true,
        result: { id: TG_BOT_ID, is_bot: true, first_name: 'ElysiaTG', username: 'elysia_tg' },
      })
    }
    if (method === 'sendMessage') {
      nextMsgId += 1
      return createJsonResponse({
        ok: true,
        result: {
          message_id: nextMsgId,
          date: BASE_UNIX_SEC,
          chat: { id: TG_DM_CHAT_ID, type: 'private' },
        },
      })
    }
    return createJsonResponse({ ok: true, result: true })
  }
}

async function mountTelegramFixture(ctx: Context) {
  const calls: RecordedHttpCall[] = []
  const config = TelegramConfigSchema.parse({
    mode: TelegramMode.WEBHOOK,
    botToken: TG_BOT_TOKEN,
    selfId: TG_BOT_ID_STR,
    streamingEditMinIntervalMs: FAST_EDIT_INTERVAL_MS,
    webhook: {
      host: LOOPBACK_HOST,
      port: EPHEMERAL_PORT,
      path: '/telegram/webhook',
      secretToken: TG_WEBHOOK_SECRET,
    },
  })
  const adapter = new TelegramWebhookAdapter(ctx, config, {
    fetchFn: createTelegramMockFetch(calls),
  })
  const controller = new AbortController()
  ctx.protocol.registerAdapter(adapter)
  await adapter.start(controller.signal)
  activeCleanups.push(async () => {
    controller.abort()
    await adapter.stop()
  })

  const webhookUrl = `http://${LOOPBACK_HOST}:${String(adapter.listeningPort)}/telegram/webhook`
  const postUpdate = async (update: Record<string, unknown>): Promise<number> => {
    const res = await fetch(webhookUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-telegram-bot-api-secret-token': TG_WEBHOOK_SECRET,
      },
      body: JSON.stringify(update),
    })
    return res.status
  }
  return { adapter, calls, postUpdate }
}

function sendDiscordReadyAndGuild(conn: MinimalWsConnection): void {
  const sendDispatch = (seq: number, type: string, data: unknown): void => {
    conn.sendText(JSON.stringify({ op: DiscordGatewayOpcode.DISPATCH, s: seq, t: type, d: data }))
  }
  sendDispatch(1, 'READY', {
    v: 10,
    session_id: 'm5-dc-sess-1',
    user: { id: DC_BOT_ID, username: 'ElysiaDC', bot: true },
    application: { id: DC_APP_ID },
  })
  sendDispatch(2, 'GUILD_CREATE', {
    id: DC_GUILD_ID,
    name: 'M5 Guild',
    channels: [
      {
        id: DC_PARENT_CHANNEL_ID,
        type: DiscordWireChannelType.GUILD_TEXT,
        guild_id: DC_GUILD_ID,
        name: 'general',
      },
    ],
    threads: [
      {
        id: DC_THREAD_ALPHA_ID,
        type: DiscordWireChannelType.PRIVATE_THREAD,
        guild_id: DC_GUILD_ID,
        parent_id: DC_PARENT_CHANNEL_ID,
        name: 'thread-alpha',
      },
      {
        id: DC_THREAD_BETA_ID,
        type: DiscordWireChannelType.PUBLIC_THREAD,
        guild_id: DC_GUILD_ID,
        parent_id: DC_PARENT_CHANNEL_ID,
        name: 'thread-beta',
      },
    ],
  })
}

function createDiscordMockFetch(calls: RecordedHttpCall[]): typeof fetch {
  let nextMsgId = 200
  return async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const method = (init?.method ?? 'GET').toUpperCase()
    const url = resolveRequestUrl(input)
    calls.push({ method, url, body: parseOptionalJsonBody(init?.body) })
    if (method === 'POST' && url.endsWith('/messages')) {
      nextMsgId += 1
      return createJsonResponse({ id: `dc-msg-${String(nextMsgId)}` })
    }
    if (method === 'PATCH') {
      return createJsonResponse({ id: `dc-msg-${String(nextMsgId)}` })
    }
    return createJsonResponse({ ok: true })
  }
}

async function mountDiscordFixture(ctx: Context) {
  let gatewaySeq = 10
  const calls: RecordedHttpCall[] = []
  let activeConn: MinimalWsConnection | null = null
  const gateway = await startMinimalWsServer(
    (conn) => {
      activeConn = conn
      conn.sendText(
        JSON.stringify({ op: DiscordGatewayOpcode.HELLO, d: { heartbeat_interval: 30_000 } }),
      )
    },
    (conn, raw) => {
      const frame = JSON.parse(raw) as DiscordGatewayPayload
      if (frame.op === DiscordGatewayOpcode.IDENTIFY) sendDiscordReadyAndGuild(conn)
    },
  )

  const config = DiscordConfigSchema.parse({
    token: DC_BOT_TOKEN,
    apiBaseUrl: 'https://discord.mock.local/api/v10',
    streaming: { minEditIntervalMs: FAST_EDIT_INTERVAL_MS },
    gateway: {
      url: `ws://${LOOPBACK_HOST}:${String(gateway.port)}/gateway`,
      autoAckComponentMode: DiscordComponentAckMode.DEFERRED_UPDATE,
    },
  })
  const adapter = new DiscordGatewayAdapter(ctx, config, {
    fetchFn: createDiscordMockFetch(calls),
  })
  const controller = new AbortController()
  ctx.protocol.registerAdapter(adapter)
  await adapter.start(controller.signal)
  await waitForCondition(
    () => adapter.activeBot?.status === LoginStatus.ONLINE,
    'discord bot online',
  )
  activeCleanups.push(async () => {
    controller.abort()
    await adapter.stop()
    await gateway.close()
  })

  const dispatchEvent = (type: string, data: unknown): void => {
    gatewaySeq += 1
    activeConn?.sendText(
      JSON.stringify({ op: DiscordGatewayOpcode.DISPATCH, s: gatewaySeq, t: type, d: data }),
    )
  }
  return { adapter, calls, dispatchEvent }
}

function createLarkMockFetch(calls: RecordedHttpCall[]): typeof fetch {
  let nextMsgId = 300
  return async (input: string | URL | Request, init?: RequestInit): Promise<Response> => {
    const method = (init?.method ?? 'GET').toUpperCase()
    const url = resolveRequestUrl(input)
    calls.push({ method, url, body: parseOptionalJsonBody(init?.body) })
    if (url.endsWith('/open-apis/auth/v3/tenant_access_token/internal')) {
      return createJsonResponse({
        code: 0,
        msg: 'ok',
        tenant_access_token: LARK_TENANT_TOKEN,
        expire: LARK_TOKEN_EXPIRE_SEC,
      })
    }
    if (url.endsWith('/open-apis/bot/v3/info')) {
      return createJsonResponse({
        code: 0,
        msg: 'ok',
        bot: { open_id: LARK_BOT_OPEN_ID, app_name: 'ElysiaLark' },
      })
    }
    if (method === 'POST' && url.includes('/open-apis/im/v1/messages')) {
      nextMsgId += 1
      return createJsonResponse({
        code: 0,
        msg: 'ok',
        data: { message_id: `om_m5_${String(nextMsgId)}` },
      })
    }
    return createJsonResponse({ code: 0, msg: 'ok', data: {} })
  }
}

function createLarkSignedPoster(
  webhookUrl: string,
): (payload: Record<string, unknown>) => Promise<number> {
  return async (payload: Record<string, unknown>): Promise<number> => {
    const encryptedBody = JSON.stringify({
      encrypt: encryptLarkPayload(JSON.stringify(payload), LARK_ENCRYPT_KEY),
    })
    const ts = String(BASE_UNIX_SEC)
    const nonce = randomUUID()
    const signature = computeLarkSignature(ts, nonce, LARK_ENCRYPT_KEY, encryptedBody)
    const res = await fetch(webhookUrl, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-lark-request-timestamp': ts,
        'x-lark-request-nonce': nonce,
        'x-lark-signature': signature,
      },
      body: encryptedBody,
    })
    return res.status
  }
}

async function mountLarkFixture(ctx: Context) {
  const calls: RecordedHttpCall[] = []
  const config = LarkConfigSchema.parse({
    mode: LarkMode.WEBHOOK,
    appId: LARK_APP_ID,
    botId: LARK_BOT_OPEN_ID,
    appSecret: LARK_APP_SECRET,
    encryptKey: LARK_ENCRYPT_KEY,
    verificationToken: LARK_VERIFY_TOKEN,
    streaming: { minEditIntervalMs: FAST_EDIT_INTERVAL_MS, useInteractiveCardForStreaming: true },
    cardAckWaitMs: FAST_LARK_CARD_ACK_MS,
    webhook: {
      host: LOOPBACK_HOST,
      port: EPHEMERAL_PORT,
      path: '/lark/webhook',
    },
  })
  const adapter = new LarkWebhookAdapter(ctx, config, { fetchFn: createLarkMockFetch(calls) })
  const controller = new AbortController()
  ctx.protocol.registerAdapter(adapter)
  await adapter.start(controller.signal)
  activeCleanups.push(async () => {
    controller.abort()
    await adapter.stop()
  })

  const webhookUrl = `http://${LOOPBACK_HOST}:${String(adapter.listeningPort)}/lark/webhook`
  return { adapter, calls, postSignedEvent: createLarkSignedPoster(webhookUrl) }
}

function makeSimpleInboundEvent(input: {
  readonly platform: string
  readonly botId: string
  readonly channelId: string
  readonly userId: string
  readonly text: string
  readonly elements?: readonly Element[]
  readonly messageId?: string
}): InboundMessageEvent {
  const elements = input.elements ?? [h.text(input.text)]
  const author = { user: { id: input.userId, name: input.userId, isBot: false }, isSelf: false }
  return {
    eventId: randomUUID(),
    type: 'message',
    platform: input.platform,
    botId: input.botId,
    timestamp: Date.now(),
    target: {
      platform: input.platform,
      botId: input.botId,
      channelId: input.channelId,
      guildId: 'guild-m5',
      isDirect: false,
    },
    message: {
      id: input.messageId ?? randomUUID(),
      elements,
      text: input.text,
      channel: {
        id: input.channelId,
        type: ChannelType.TEXT,
        name: 'M5 Group',
        guildId: 'guild-m5',
      },
      author,
      createdAt: Date.now(),
    },
    author,
  }
}

async function promotePlatformAdmin(
  ctx: Context,
  platform: string,
  platformUid: string,
  displayName: string,
) {
  const account = await ctx.identity.resolveOrCreateAccount({ platform, platformUid, displayName })
  await ctx.identity.setUserLevel(account.id, ADMIN_RANK)
  return account
}

function registerInspectTool(ctx: Context, executedArgs: string[]): void {
  ctx.agent.registerTool({
    name: 'ops.inspect',
    description: 'Fast read-only status probe',
    inputSchema: z.object({ label: z.string() }),
    readOnly: true,
    destructive: false,
    concurrencySafe: true,
    riskLevel: ToolRiskLevel.LOW,
    requiredCapabilities: [],
    needsApproval: ToolApprovalPolicy.NEVER,
    execute: async (args) => {
      executedArgs.push(args.label)
      return {
        ok: true,
        content: [{ type: ContentBlockType.TEXT, text: `inspected:${args.label}` }],
      }
    },
  })
}

function registerHighRiskDeployTool(ctx: Context, deployments: string[]): void {
  ctx.agent.registerTool({
    name: 'ops.deploy_prod',
    description: 'High-risk production deployment requiring G3 approval',
    inputSchema: z.object({ env: z.string() }),
    readOnly: false,
    destructive: true,
    concurrencySafe: false,
    riskLevel: ToolRiskLevel.HIGH,
    requiredCapabilities: [],
    needsApproval: ToolApprovalPolicy.ALWAYS,
    execute: async (args) => {
      deployments.push(args.env)
      return { ok: true, content: [{ type: ContentBlockType.TEXT, text: `deployed:${args.env}` }] }
    },
  })
}

function enqueueTwoStepToolScript(
  mockLlm: ReturnType<typeof createMockLlmProvider>,
  toolName: string,
  toolArgs: Record<string, unknown>,
  finalText: string,
): void {
  mockLlm.enqueueTurns([
    {
      toolCalls: [{ id: `tc-${randomUUID()}`, name: toolName, input: toolArgs }],
      finishReason: FinishReason.TOOL_USE,
    },
    {
      text: finalText,
      finishReason: FinishReason.STOP,
    },
  ])
}

type TelegramFixture = Awaited<ReturnType<typeof mountTelegramFixture>>
type DiscordFixture = Awaited<ReturnType<typeof mountDiscordFixture>>
type LarkFixture = Awaited<ReturnType<typeof mountLarkFixture>>
type MockLlmHandle = ReturnType<typeof createMockLlmProvider>

function buildLarkDmTextPayload(
  eventId: string,
  messageId: string,
  text: string,
): Record<string, unknown> {
  return {
    schema: '2.0',
    header: {
      event_id: eventId,
      event_type: 'im.message.receive_v1',
      token: LARK_VERIFY_TOKEN,
      tenant_key: LARK_TENANT_KEY,
    },
    event: {
      sender: { sender_id: { open_id: LARK_USER_ALICE_ID }, sender_type: 'user' },
      message: {
        message_id: messageId,
        chat_id: LARK_DM_CHAT_ID,
        chat_type: 'p2p',
        message_type: 'text',
        content: JSON.stringify({ text }),
      },
    },
  }
}

function buildLarkCardClickPayload(eventId: string, actionId: string): Record<string, unknown> {
  return {
    schema: '2.0',
    header: {
      event_id: eventId,
      event_type: 'card.action.trigger',
      token: LARK_VERIFY_TOKEN,
      tenant_key: LARK_TENANT_KEY,
    },
    event: {
      operator: { open_id: LARK_USER_ALICE_ID, name: 'AliceLark' },
      token: 'c_lark_click_1',
      action: { tag: 'button', value: { elysia_action_id: actionId } },
      context: { open_message_id: 'om_m5_card', open_chat_id: LARK_DM_CHAT_ID, chat_type: 'p2p' },
    },
  }
}

function extractTelegramApproveData(
  calls: readonly RecordedHttpCall[],
  approvalId: string,
): string {
  const cardCall = calls.find(
    (c) => c.method === 'sendMessage' && JSON.stringify(c.body).includes(approvalId),
  )
  const body = (cardCall?.body ?? {}) as {
    readonly reply_markup?: { readonly inline_keyboard?: { readonly callback_data?: string }[][] }
  }
  const approveData = body.reply_markup?.inline_keyboard?.[0]?.[0]?.callback_data ?? ''
  expect(approveData).toContain(approvalId)
  return approveData
}

function extractDiscordApproveId(calls: readonly RecordedHttpCall[], approvalId: string): string {
  const cardCall = calls.find(
    (c) =>
      c.method === 'POST' &&
      c.url.endsWith('/messages') &&
      JSON.stringify(c.body).includes(approvalId),
  )
  const body = (cardCall?.body ?? {}) as {
    readonly components?: { readonly components?: { readonly custom_id?: string }[] }[]
  }
  const customId = body.components?.[0]?.components?.[0]?.custom_id ?? ''
  expect(customId).toContain(approvalId)
  return customId
}

async function postTelegramApprovalCallback(
  tg: TelegramFixture,
  updateId: number,
  callbackId: string,
  userId: number,
  firstName: string,
  data: string,
): Promise<void> {
  await tg.postUpdate({
    update_id: updateId,
    callback_query: {
      id: callbackId,
      from: { id: userId, is_bot: false, first_name: firstName },
      message: {
        message_id: 101,
        date: BASE_UNIX_SEC,
        chat: { id: TG_GROUP_CHAT_ID, type: 'supergroup' },
      },
      data,
    },
  })
}

function buildTelegramGroupMsg(updateId: number, messageId: number, text: string) {
  return {
    update_id: updateId,
    message: {
      message_id: messageId,
      date: BASE_UNIX_SEC,
      from: { id: TG_USER_ALICE_ID, is_bot: false, first_name: 'Alice' },
      chat: { id: TG_GROUP_CHAT_ID, type: 'supergroup', title: 'Ops' },
      text,
    },
  }
}

async function runTelegramApprovalLoop(
  ctx: Context,
  tg: TelegramFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  enqueueTwoStepToolScript(mockLlm, 'ops.deploy_prod', { env: 'tg-prod' }, 'TG deploy done')
  const approvalP = waitForEvent(ctx, AgentEventName.APPROVAL_REQUESTED, {
    timeoutMs: EVENT_WAIT_TIMEOUT_MS,
  })
  const turnEndP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  expect(await tg.postUpdate(buildTelegramGroupMsg(901, 501, '!deploy tg-prod'))).toBe(
    HTTP_STATUS_OK,
  )

  const [approvalEvent] = await approvalP
  const hasCard = () =>
    tg.calls.some(
      (c) =>
        c.method === 'sendMessage' && JSON.stringify(c.body).includes(approvalEvent.approvalId),
    )
  await waitForCondition(hasCard, 'telegram approval card sent')
  const approveData = extractTelegramApproveData(tg.calls, approvalEvent.approvalId)

  await postTelegramApprovalCallback(tg, 902, 'cq-unauth-1', TG_USER_MEMBER_ID, 'Bob', approveData)
  await waitForCondition(
    () => tg.calls.some((c) => c.method === 'answerCallbackQuery'),
    'telegram unauthorized callback answered',
  )
  expect((await ctx.agent.getApproval(approvalEvent.approvalId))?.status).toBe('pending')

  await postTelegramApprovalCallback(tg, 903, 'cq-admin-1', TG_USER_ALICE_ID, 'Alice', approveData)
  await turnEndP
  await waitForCondition(
    () =>
      tg.calls.some(
        (c) => c.method === 'editMessageText' && JSON.stringify(c.body).includes('审批已通过'),
      ),
    'telegram approval card edited to approved',
  )
}

async function runDiscordApprovalLoop(
  ctx: Context,
  dc: DiscordFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  enqueueTwoStepToolScript(mockLlm, 'ops.deploy_prod', { env: 'dc-prod' }, 'DC deploy done')
  const approvalP = waitForEvent(ctx, AgentEventName.APPROVAL_REQUESTED, {
    timeoutMs: EVENT_WAIT_TIMEOUT_MS,
  })
  const turnEndP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  dc.dispatchEvent('MESSAGE_CREATE', {
    id: 'dc-in-apr-1',
    channel_id: DC_DM_CHANNEL_ID,
    author: { id: DC_USER_ALICE_ID, username: 'AliceDC', bot: false },
    content: 'deploy dc-prod',
  })

  const [approvalEvent] = await approvalP
  await waitForCondition(
    () =>
      dc.calls.some(
        (c) =>
          c.method === 'POST' &&
          c.url.endsWith('/messages') &&
          JSON.stringify(c.body).includes(approvalEvent.approvalId),
      ),
    'discord approval card sent',
  )
  const approveCustomId = extractDiscordApproveId(dc.calls, approvalEvent.approvalId)
  dc.dispatchEvent('INTERACTION_CREATE', {
    id: 'dc-int-apr-1',
    application_id: DC_APP_ID,
    type: DiscordInteractionType.MESSAGE_COMPONENT,
    token: 'dc-int-token-1',
    channel_id: DC_DM_CHANNEL_ID,
    user: { id: DC_USER_ALICE_ID, username: 'AliceDC', bot: false },
    message: { id: 'dc-msg-card', channel_id: DC_DM_CHANNEL_ID },
    data: { custom_id: approveCustomId, component_type: DiscordComponentType.BUTTON },
  })
  await turnEndP
  await waitForCondition(
    () =>
      dc.calls.some((c) => c.method === 'PATCH' && JSON.stringify(c.body).includes('审批已通过')),
    'discord approval card patched to approved',
  )
}

function assertLarkApprovalCard(calls: readonly RecordedHttpCall[], approvalId: string): string {
  const cardCall = calls.find(
    (c) =>
      c.method === 'POST' &&
      c.url.includes('/open-apis/im/v1/messages') &&
      JSON.stringify(c.body).includes(approvalId),
  )
  const cardBody = (cardCall?.body ?? {}) as {
    readonly msg_type?: string
    readonly content?: string
  }
  expect(cardBody.msg_type).toBe('interactive')
  const approveActionId = `fusion:approval:approve:${approvalId}`
  expect(cardBody.content).toContain(approveActionId)
  return approveActionId
}

async function runLarkApprovalLoop(
  ctx: Context,
  lark: LarkFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  enqueueTwoStepToolScript(mockLlm, 'ops.deploy_prod', { env: 'lark-prod' }, 'Lark deploy done')
  const approvalP = waitForEvent(ctx, AgentEventName.APPROVAL_REQUESTED, {
    timeoutMs: EVENT_WAIT_TIMEOUT_MS,
  })
  const turnEndP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  const inbound = buildLarkDmTextPayload('evt_lark_apr_msg_1', 'om_in_apr_1', 'deploy lark-prod')
  expect(await lark.postSignedEvent(inbound)).toBe(HTTP_STATUS_OK)

  const [approvalEvent] = await approvalP
  await waitForCondition(
    () =>
      lark.calls.some(
        (c) =>
          c.method === 'POST' &&
          c.url.includes('/open-apis/im/v1/messages') &&
          JSON.stringify(c.body).includes(approvalEvent.approvalId),
      ),
    'lark approval interactive card sent',
  )
  const approveActionId = assertLarkApprovalCard(lark.calls, approvalEvent.approvalId)
  const clickPayload = buildLarkCardClickPayload('evt_lark_apr_click_1', approveActionId)
  expect(await lark.postSignedEvent(clickPayload)).toBe(HTTP_STATUS_OK)
  await turnEndP
  await waitForCondition(
    () =>
      lark.calls.some(
        (c) =>
          c.method === 'PATCH' &&
          c.url.includes('/open-apis/im/v1/messages/') &&
          JSON.stringify(c.body).includes('审批已通过'),
      ),
    'lark approval card patched to approved',
  )
}

async function startSatoriHostFixture() {
  const serverKernel = createKernel({
    rootDir: '/virtual/m5-satori-host',
    logLevel: LogLevel.ERROR,
    logDestination: SILENT_LOG_DESTINATION,
  })
  activeCleanups.push(async () => {
    if (!serverKernel.isShuttingDown()) {
      await serverKernel.shutdown({ reason: ShutdownReason.MANUAL, exitCode: 0 })
    }
  })
  await Promise.resolve(serverKernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService))
  const localBot = new LocalLoopbackBot(serverKernel.root, SATORI_PLATFORM, SATORI_LOCAL_BOT_ID)
  serverKernel.root.protocol.registerBot(localBot)
  localBot.setStatus(LoginStatus.ONLINE)

  const serverRuntime = await createSatoriAdapterRuntime(
    serverKernel.root,
    SatoriAdapterConfigSchema.parse({
      mode: SatoriAdapterMode.SERVER,
      server: { host: LOOPBACK_HOST, port: EPHEMERAL_PORT, token: SATORI_TOKEN },
    }),
  )
  activeCleanups.push(() => serverRuntime.stop())
  const endpointUrl = serverRuntime.server?.endpointUrl ?? ''
  expect(endpointUrl).toContain('http://127.0.0.1:')
  return { serverKernel, localBot, serverRuntime, endpointUrl }
}

function forceDropSatoriSessions(
  serverRuntime: Awaited<ReturnType<typeof createSatoriAdapterRuntime>>,
): void {
  const rawClients = (
    serverRuntime.server as unknown as {
      clients: Set<{ socket: { close(code: number, reason: string): void } }>
    }
  ).clients
  for (const session of rawClients) {
    session.socket.close(WS_RESTART_CLOSE_CODE, 'simulated-drop')
  }
}

async function verifyTelegramStreamingEdit(
  ctx: Context,
  tg: TelegramFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  enqueueTwoStepToolScript(mockLlm, 'ops.inspect', { label: 'tg' }, 'TG streamed final')
  const doneP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  expect(
    await tg.postUpdate({
      update_id: 101,
      message: {
        message_id: 11,
        date: BASE_UNIX_SEC,
        from: { id: TG_USER_ALICE_ID, is_bot: false, first_name: 'Alice' },
        chat: { id: TG_DM_CHAT_ID, type: 'private' },
        text: 'inspect tg',
      },
    }),
  ).toBe(HTTP_STATUS_OK)
  await doneP
  await waitForCondition(
    () =>
      tg.calls.some(
        (c) =>
          c.method === 'editMessageText' && JSON.stringify(c.body).includes('TG streamed final'),
      ),
    'telegram editMessageText fired',
  )
}

async function verifyDiscordStreamingEdit(
  ctx: Context,
  dc: DiscordFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  enqueueTwoStepToolScript(mockLlm, 'ops.inspect', { label: 'dc' }, 'DC streamed final')
  const doneP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  dc.dispatchEvent('MESSAGE_CREATE', {
    id: 'dc-in-1',
    channel_id: DC_DM_CHANNEL_ID,
    author: { id: DC_USER_ALICE_ID, username: 'AliceDC', bot: false },
    content: 'inspect dc',
  })
  await doneP
  await waitForCondition(
    () =>
      dc.calls.some(
        (c) => c.method === 'PATCH' && JSON.stringify(c.body).includes('DC streamed final'),
      ),
    'discord PATCH streaming edit fired',
  )
}

async function verifyLarkStreamingEdit(
  ctx: Context,
  lark: LarkFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  enqueueTwoStepToolScript(mockLlm, 'ops.inspect', { label: 'lark' }, 'Lark streamed final')
  const doneP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  expect(
    await lark.postSignedEvent(
      buildLarkDmTextPayload('evt_lark_stream_1', 'om_in_stream_1', 'inspect lark'),
    ),
  ).toBe(HTTP_STATUS_OK)
  await doneP
  await waitForCondition(
    () =>
      lark.calls.some(
        (c) => c.method === 'PATCH' && JSON.stringify(c.body).includes('Lark streamed final'),
      ),
    'lark interactive card PATCH fired',
  )
}

async function dispatchDiscordThreadMention(
  ctx: Context,
  dc: DiscordFixture,
  mockLlm: MockLlmHandle,
  params: {
    readonly msgId: string
    readonly threadId: string
    readonly text: string
    readonly reply: string
  },
): Promise<void> {
  mockLlm.enqueueTurn({ text: params.reply })
  const doneP = waitForEvent(ctx, AgentEventName.TURN_END, { timeoutMs: EVENT_WAIT_TIMEOUT_MS })
  dc.dispatchEvent('MESSAGE_CREATE', {
    id: params.msgId,
    channel_id: params.threadId,
    guild_id: DC_GUILD_ID,
    author: { id: DC_USER_ALICE_ID, username: 'AliceDC', bot: false },
    content: `<@${DC_BOT_ID}> ${params.text}`,
    mentions: [{ id: DC_BOT_ID, username: 'ElysiaDC', bot: true }],
  })
  await doneP
}

async function queryChannelRoutingRow(ctx: Context, platform: string, channelId: string) {
  return ctx.db.kysely
    .selectFrom('channels')
    .select(['routing_mode', 'primary_bot_id'])
    .where('platform', '=', platform)
    .where('channel_id', '=', channelId)
    .executeTakeFirst()
}

async function verifyAdminClaimHandover(
  ctx: Context,
  initialWinner: string,
  standbyBotId: string,
  standbyBot: LocalLoopbackBot,
  winnerBot: LocalLoopbackBot,
): Promise<void> {
  const sendRaceCmd = (botId: string, userId: string, text: string, elements?: Element[]) =>
    ctx.runtime.dispatchInbound(
      makeSimpleInboundEvent({
        platform: 'onebot',
        botId,
        channelId: 'grp-race',
        userId,
        text,
        elements,
      }),
    )

  await sendRaceCmd(initialWinner, 'u-ops-admin', '/unclaim')
  expect(await queryChannelRoutingRow(ctx, 'onebot', 'grp-race')).toEqual({
    routing_mode: ChannelRoutingMode.INHERIT,
    primary_bot_id: null,
  })

  await sendRaceCmd(standbyBotId, 'u-ops-admin', '/claim', [h.at(standbyBotId), h.text(' /claim')])
  expect(await queryChannelRoutingRow(ctx, 'onebot', 'grp-race')).toEqual({
    routing_mode: ChannelRoutingMode.PRIMARY_BOT,
    primary_bot_id: standbyBotId,
  })

  winnerBot.sent.length = 0
  standbyBot.sent.length = 0
  await sendRaceCmd(initialWinner, 'u-member-1', '/ping')
  await sendRaceCmd(standbyBotId, 'u-member-1', '/ping')
  expect(standbyBot.sent.map((item) => item.text)).toEqual(['pong'])
  expect(winnerBot.sent).toHaveLength(0)
}

async function bindAliceTelegramToDiscord(
  ctx: Context,
  tg: TelegramFixture,
  dc: DiscordFixture,
): Promise<UserId> {
  expect(
    await tg.postUpdate({
      update_id: 201,
      message: {
        message_id: 21,
        date: BASE_UNIX_SEC,
        from: { id: TG_USER_ALICE_ID, is_bot: false, first_name: 'Alice' },
        chat: { id: TG_DM_CHAT_ID, type: 'private' },
        text: '/bind',
      },
    }),
  ).toBe(HTTP_STATUS_OK)
  await waitForCondition(
    () => tg.calls.some((c) => c.method === 'sendMessage'),
    'telegram bind code issued',
  )
  const sentBody = JSON.stringify(tg.calls.find((c) => c.method === 'sendMessage')?.body ?? '')
  const bindCode = EXTRACT_BIND_CODE_PATTERN.exec(sentBody)?.[0] ?? ''
  expect(bindCode.length).toBeGreaterThan(0)

  dc.dispatchEvent('MESSAGE_CREATE', {
    id: 'dc-bind-1',
    channel_id: DC_DM_CHANNEL_ID,
    author: { id: DC_USER_ALICE_ID, username: 'AliceDC', bot: false },
    content: `/bind ${bindCode}`,
  })
  await waitForCondition(
    () =>
      dc.calls.some(
        (c) =>
          c.method === 'POST' &&
          c.url.endsWith('/messages') &&
          JSON.stringify(c.body).includes('绑定成功'),
      ),
    'discord bind confirmation sent',
  )
  const aliceTg = await ctx.identity.resolveAccount(TELEGRAM_PLATFORM, String(TG_USER_ALICE_ID))
  const aliceDc = await ctx.identity.resolveAccount('discord', DC_USER_ALICE_ID)
  if (aliceTg === null) throw new Error('Expected Alice Telegram account to exist')
  expect(aliceDc?.id).toBe(aliceTg.id)
  return aliceTg.id
}

async function verifyCrossPlatformMemoryRecall(
  ctx: Context,
  dc: DiscordFixture,
  mockLlm: MockLlmHandle,
  unifiedUserId: string,
): Promise<void> {
  const memory = ctx.agent.memory
  if (memory == null) throw new Error('Expected plugin-memory to attach ctx.agent.memory')
  await memory.upsert({
    namespaceType: MemoryNamespaceType.USER,
    namespaceId: unifiedUserId,
    category: MemoryCategory.PREFERENCE,
    title: 'Favorite Drink',
    content: 'Alice always drinks iced matcha latte',
    visibility: MemoryVisibility.PUBLIC,
  })
  await memory.upsert({
    namespaceType: MemoryNamespaceType.USER,
    namespaceId: unifiedUserId,
    category: MemoryCategory.FACT,
    title: 'Private PIN',
    content: 'Alice private banking PIN is 8842',
    visibility: MemoryVisibility.PRIVATE,
  })

  mockLlm.enqueueTurn({ text: 'You love iced matcha latte!' })
  const recallDone = waitForEvent(ctx, AgentEventName.TURN_END, {
    timeoutMs: EVENT_WAIT_TIMEOUT_MS,
  })
  dc.dispatchEvent('MESSAGE_CREATE', {
    id: 'dc-mem-1',
    channel_id: DC_PARENT_CHANNEL_ID,
    guild_id: DC_GUILD_ID,
    author: { id: DC_USER_ALICE_ID, username: 'AliceDC', bot: false },
    content: `<@${DC_BOT_ID}> what drink do I prefer?`,
    mentions: [{ id: DC_BOT_ID, username: 'ElysiaDC', bot: true }],
  })
  await recallDone

  const systemPrompt = (mockLlm.capturedRequests[0]?.system ?? []).join('\n')
  expect(systemPrompt).toContain('<memory-context>')
  expect(systemPrompt).toContain('iced matcha latte')
  expect(systemPrompt).not.toContain('8842')
}

async function verifyBlockedCannotSelfUnban(ctx: Context, dc: DiscordFixture): Promise<void> {
  const blockedDc = await ctx.identity.resolveOrCreateAccount({
    platform: 'discord',
    platformUid: DC_USER_BLOCKED_ID,
    displayName: 'BlockedUser',
  })
  await ctx.identity.setUserLevel(blockedDc.id, 0)
  const cleanMember = await ctx.identity.resolveOrCreateAccount({
    platform: TELEGRAM_PLATFORM,
    platformUid: String(TG_USER_MEMBER_ID),
    displayName: 'FreshMember',
  })
  expect(cleanMember.level).toBe(MEMBER_RANK)
  const freshTicket = await ctx.identity.createBindCode(cleanMember.id, TELEGRAM_PLATFORM)
  dc.calls.length = 0
  dc.dispatchEvent('MESSAGE_CREATE', {
    id: 'dc-blocked-bind',
    channel_id: DC_DM_CHANNEL_ID,
    author: { id: DC_USER_BLOCKED_ID, username: 'BlockedUser', bot: false },
    content: `/bind ${freshTicket.code}`,
  })
  await waitForCondition(
    () => dc.calls.some((c) => c.method === 'POST' && c.url.endsWith('/messages')),
    'blocked user bind rejection sent',
  )
  expect((await ctx.identity.resolveAccount('discord', DC_USER_BLOCKED_ID))?.level).toBe(0)
}

async function verifySafeUnbindProtection(
  ctx: Context,
  tg: TelegramFixture,
  unifiedUserId: UserId,
): Promise<void> {
  const postAliceDm = (updateId: number, msgId: number, text: string) =>
    tg.postUpdate({
      update_id: updateId,
      message: {
        message_id: msgId,
        date: BASE_UNIX_SEC,
        from: { id: TG_USER_ALICE_ID, is_bot: false, first_name: 'Alice' },
        chat: { id: TG_DM_CHAT_ID, type: 'private' },
        text,
      },
    })

  tg.calls.length = 0
  await postAliceDm(202, 22, '/unbind discord')
  await waitForCondition(
    () => tg.calls.some((c) => c.method === 'sendMessage'),
    'telegram unbind discord reply',
  )
  expect(await ctx.identity.listIdentities(unifiedUserId)).toHaveLength(1)

  tg.calls.length = 0
  await postAliceDm(203, 23, '/unbind telegram')
  await waitForCondition(
    () => tg.calls.some((c) => c.method === 'sendMessage'),
    'telegram refuse last unbind reply',
  )
  expect(JSON.stringify(tg.calls.find((c) => c.method === 'sendMessage')?.body)).toContain(
    '最后一个平台凭据',
  )
  expect(await ctx.identity.listIdentities(unifiedUserId)).toHaveLength(1)
}

async function connectSatoriRemoteClient(endpointUrl: string) {
  const remoteStack = await createM5Stack({ shouldMountAgent: false })
  const replayedInboundTexts: string[] = []
  remoteStack.kernel.root.on('protocol/message', (event: InboundMessageEvent) => {
    if (event.target.platform === SATORI_PLATFORM) replayedInboundTexts.push(event.message.text)
  })
  remoteStack.kernel.root.commands.register({
    name: 'echo',
    description: 'Echo input text over Satori federation',
    args: z.object({ msg: z.string().min(1).meta({ positional: 0 }) }),
    handler: ({ args }) => `echo:${args.msg}`,
  })
  const clientRuntime = await createSatoriAdapterRuntime(
    remoteStack.kernel.root,
    SatoriAdapterConfigSchema.parse({
      mode: SatoriAdapterMode.CLIENT,
      client: { endpoint: endpointUrl, token: SATORI_TOKEN },
    }),
    {
      reconnectPolicy: {
        baseDelayMs: FAST_SATORI_RECONNECT_MS,
        maxDelayMs: FAST_SATORI_RECONNECT_MS,
        jitterRatio: 0,
      },
    },
  )
  activeCleanups.push(() => clientRuntime.stop())
  await clientRuntime.client?.waitUntilReady()
  return { remoteStack, clientRuntime, replayedInboundTexts }
}

function captureDiscordThreadEvents(ctx: Context): Array<{
  readonly channelId: string
  readonly threadId: string | undefined
  readonly parentId: string | undefined
}> {
  const observed: Array<{
    readonly channelId: string
    readonly threadId: string | undefined
    readonly parentId: string | undefined
  }> = []
  ctx.on('protocol/message', (event: InboundMessageEvent) => {
    if (event.target.platform === 'discord') {
      observed.push({
        channelId: event.target.channelId,
        threadId: event.target.threadId,
        parentId: event.message.channel.parentId,
      })
    }
  })
  return observed
}

async function assertDiscordThreadSessionsIsolated(
  ctx: Context,
  dc: DiscordFixture,
  mockLlm: MockLlmHandle,
): Promise<void> {
  const betaRequestJson = JSON.stringify(mockLlm.capturedRequests[1]?.messages ?? [])
  expect(betaRequestJson).toContain('beta-question-99')
  expect(betaRequestJson).not.toContain('alpha-secret-token-42')

  const sessions = await ctx.db.kysely
    .selectFrom('agent_sessions')
    .select(['id', 'conversation_key', 'thread_id'])
    .execute()
  expect(sessions).toHaveLength(2)
  expect(sessions.every((s) => s.conversation_key.startsWith('th:discord:'))).toBe(true)
  expect(new Set(sessions.map((s) => s.thread_id))).toEqual(
    new Set([DC_THREAD_ALPHA_ID, DC_THREAD_BETA_ID]),
  )
  expect(dc.calls.some((c) => c.url.endsWith(`/channels/${DC_THREAD_ALPHA_ID}/messages`))).toBe(
    true,
  )
  expect(dc.calls.some((c) => c.url.endsWith(`/channels/${DC_THREAD_BETA_ID}/messages`))).toBe(true)
}

describe('M5 multi-platform federation, official adapters, routing ops, and cross-platform identity', () => {
  it('S1: relays commands over Satori v1 federation and replays missed events in exact sn order after WS drop', async () => {
    const host = await startSatoriHostFixture()
    const { remoteStack, clientRuntime, replayedInboundTexts } = await connectSatoriRemoteClient(
      host.endpointUrl,
    )
    expect(
      remoteStack.kernel.root.protocol.getBot(SATORI_PLATFORM, SATORI_LOCAL_BOT_ID),
    ).toBeInstanceOf(SatoriRemoteBot)

    const emitHostCmd = (text: string) =>
      host.serverKernel.root.emit(
        'protocol/message',
        makeSimpleInboundEvent({
          platform: SATORI_PLATFORM,
          botId: SATORI_LOCAL_BOT_ID,
          channelId: 'ch-fed-1',
          userId: 'u-fed-1',
          text,
        }),
      )
    emitHostCmd('/echo before-drop')
    await waitForCondition(() => host.localBot.sent.length === 1, 'satori pre-drop echo reply')

    forceDropSatoriSessions(host.serverRuntime)
    await waitForCondition(() => clientRuntime.client?.isReady === false, 'satori client dropped')
    emitHostCmd('/echo missed-1')
    emitHostCmd('/echo missed-2')
    await clientRuntime.client?.waitUntilReady()
    await waitForCondition(
      () => host.localBot.sent.length === 3,
      'satori replayed replies delivered',
    )

    expect(replayedInboundTexts).toEqual(['/echo before-drop', '/echo missed-1', '/echo missed-2'])
    expect(host.localBot.sent[0]?.text).toBe('echo:before-drop')
    expect(
      host.localBot.sent
        .slice(1)
        .map((item) => item.text)
        .sort(),
    ).toEqual(['echo:missed-1', 'echo:missed-2'])
  })

  it('S2A: drives in-place streamingEdit updates on Telegram, Discord, and Lark via BotAgentFusion', async () => {
    const stack = await createM5Stack()
    const ctx = stack.kernel.root
    const mockLlm = createMockLlmProvider()
    ctx.llm.registerProvider(mockLlm)
    const inspected: string[] = []
    registerInspectTool(ctx, inspected)

    const tg = await mountTelegramFixture(ctx)
    const dc = await mountDiscordFixture(ctx)
    const lark = await mountLarkFixture(ctx)

    await verifyTelegramStreamingEdit(ctx, tg, mockLlm)
    await verifyDiscordStreamingEdit(ctx, dc, mockLlm)
    await verifyLarkStreamingEdit(ctx, lark, mockLlm)
    expect(inspected).toEqual(['tg', 'dc', 'lark'])
  })

  it('S2B: auto-isolates Discord ChannelType.THREAD turns into independent thread_isolated sessions without ambient leakage', async () => {
    const stack = await createM5Stack()
    const ctx = stack.kernel.root
    const mockLlm = createMockLlmProvider()
    ctx.llm.registerProvider(mockLlm)
    const dc = await mountDiscordFixture(ctx)
    const observedThreads = captureDiscordThreadEvents(ctx)

    await dispatchDiscordThreadMention(ctx, dc, mockLlm, {
      msgId: 'dc-th-msg-1',
      threadId: DC_THREAD_ALPHA_ID,
      text: 'alpha-secret-token-42',
      reply: 'Reply in thread alpha',
    })
    await dispatchDiscordThreadMention(ctx, dc, mockLlm, {
      msgId: 'dc-th-msg-2',
      threadId: DC_THREAD_BETA_ID,
      text: 'beta-question-99',
      reply: 'Reply in thread beta',
    })

    await waitForCondition(
      () => dc.calls.filter((c) => c.method === 'POST' && c.url.endsWith('/messages')).length >= 2,
      'both discord thread replies delivered',
    )
    expect(observedThreads).toEqual([
      {
        channelId: DC_PARENT_CHANNEL_ID,
        threadId: DC_THREAD_ALPHA_ID,
        parentId: DC_PARENT_CHANNEL_ID,
      },
      {
        channelId: DC_PARENT_CHANNEL_ID,
        threadId: DC_THREAD_BETA_ID,
        parentId: DC_PARENT_CHANNEL_ID,
      },
    ])
    await assertDiscordThreadSessionsIsolated(ctx, dc, mockLlm)
  })

  it('S2C: completes G3 ApprovalBroker native button callbacks on Telegram, Discord, and Lark', async () => {
    const stack = await createM5Stack()
    const ctx = stack.kernel.root
    const mockLlm = createMockLlmProvider()
    ctx.llm.registerProvider(mockLlm)
    const deployments: string[] = []
    registerHighRiskDeployTool(ctx, deployments)

    const tg = await mountTelegramFixture(ctx)
    const dc = await mountDiscordFixture(ctx)
    const lark = await mountLarkFixture(ctx)

    await promotePlatformAdmin(ctx, TELEGRAM_PLATFORM, String(TG_USER_ALICE_ID), 'AliceTG')
    await ctx.identity.resolveOrCreateAccount({
      platform: TELEGRAM_PLATFORM,
      platformUid: String(TG_USER_MEMBER_ID),
      displayName: 'MemberBob',
    })
    await promotePlatformAdmin(ctx, 'discord', DC_USER_ALICE_ID, 'AliceDC')
    await promotePlatformAdmin(ctx, 'lark', LARK_USER_ALICE_ID, 'AliceLark')

    await runTelegramApprovalLoop(ctx, tg, mockLlm)
    await runDiscordApprovalLoop(ctx, dc, mockLlm)
    await runLarkApprovalLoop(ctx, lark, mockLlm)
    expect(deployments).toEqual(['tg-prod', 'dc-prod', 'lark-prod'])
  })

  it('S3: enforces exclusive-auto single CAS winner, blocks member /claim, and persists admin /unclaim + /claim switch', async () => {
    const stack = await createM5Stack({
      shouldMountAgent: false,
      routing: EXCLUSIVE_CLAIM_ROUTING,
    })
    const ctx = stack.kernel.root
    const botAlpha = new LocalLoopbackBot(ctx, 'onebot', 'bot-alpha')
    const botBeta = new LocalLoopbackBot(ctx, 'onebot', 'bot-beta')
    for (const bot of [botAlpha, botBeta]) {
      bot.setStatus(LoginStatus.ONLINE)
      ctx.protocol.registerBot(bot)
    }
    ctx.commands.register({ name: 'ping', description: 'Ping', handler: () => 'pong' })
    await promotePlatformAdmin(ctx, 'onebot', 'u-ops-admin', 'OpsAdmin')

    await Promise.all(
      ['bot-alpha', 'bot-beta'].map((botId) =>
        ctx.runtime.dispatchInbound(
          makeSimpleInboundEvent({
            platform: 'onebot',
            botId,
            channelId: 'grp-race',
            userId: 'u-member-1',
            text: '/ping',
          }),
        ),
      ),
    )
    expect(botAlpha.sent.length + botBeta.sent.length).toBe(1)
    const initialWinner = botAlpha.sent.length === 1 ? 'bot-alpha' : 'bot-beta'
    const standbyBotId = initialWinner === 'bot-alpha' ? 'bot-beta' : 'bot-alpha'
    const winnerBot = initialWinner === 'bot-alpha' ? botAlpha : botBeta
    const standbyBot = standbyBotId === 'bot-alpha' ? botAlpha : botBeta

    await ctx.runtime.dispatchInbound(
      makeSimpleInboundEvent({
        platform: 'onebot',
        botId: standbyBotId,
        channelId: 'grp-race',
        userId: 'u-member-1',
        text: '/claim',
        elements: [h.at(standbyBotId), h.text(' /claim')],
      }),
    )
    expect(standbyBot.sent[0]?.text).toContain('权限不足')
    expect((await ctx.runtime.getChannel('onebot', 'grp-race'))?.primaryBotId).toBe(initialWinner)
    await verifyAdminClaimHandover(ctx, initialWinner, standbyBotId, standbyBot, winnerBot)
  })

  it('S4: binds Telegram and Discord via /bind, recalls cross-platform memory, blocks level=0 self-unban, and protects final /unbind', async () => {
    const stack = await createM5Stack()
    const ctx = stack.kernel.root
    const mockLlm = createMockLlmProvider()
    ctx.llm.registerProvider(mockLlm)
    const tg = await mountTelegramFixture(ctx)
    const dc = await mountDiscordFixture(ctx)

    const unifiedUserId = await bindAliceTelegramToDiscord(ctx, tg, dc)
    await verifyCrossPlatformMemoryRecall(ctx, dc, mockLlm, unifiedUserId)
    await verifyBlockedCannotSelfUnban(ctx, dc)
    await verifySafeUnbindProtection(ctx, tg, unifiedUserId)
  })
})
