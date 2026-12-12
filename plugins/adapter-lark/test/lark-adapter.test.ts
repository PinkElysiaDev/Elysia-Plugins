import { request as httpRequest } from 'node:http'
import type { AddressInfo } from 'node:net'
import {
  createKernel,
  ElysiaError,
  type KernelHandle,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import {
  type ChannelTarget,
  ChannelType,
  type Element,
  ElementType,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  LoginStatus,
  type MessageDeletedEvent,
  ProtocolErrorCode,
  ProtocolService,
} from '@elysia-ai/protocol'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import WebSocket, { WebSocketServer } from 'ws'
import {
  BoundedEventDeduplicator,
  buildLarkInteractiveCard,
  computeLarkSignature,
  decryptLarkPayload,
  encryptLarkPayload,
  type FetchLike,
  LARK_CAPABILITIES,
  LARK_PLATFORM,
  LarkApiClient,
  type LarkConfig,
  LarkConfigSchema,
  LarkMode,
  LarkTokenManager,
  LarkWebhookAdapter,
  type LarkWebuiFetchApp,
  type LarkWebuiHttpHostSeam,
  type LarkWebuiPublicAppOptions,
  LarkWsAdapter,
  larkAdapterPlugin,
  parseLarkInboundMessageContent,
  renderElementsToLarkText,
  replaceLarkMentionPlaceholders,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const CONDITION_POLL_INTERVAL_MS = 10
const CONDITION_TIMEOUT_MS = 2_500
const TEST_APP_ID = 'cli_test_app_999'
const TEST_BOT_OPEN_ID = 'ou_self_bot_001'
const TEST_OTHER_BOT_OPEN_ID = 'ou_third_party_bot_002'
const TEST_APP_SECRET = 'sec_lark_super_secret_do_not_leak'
const TEST_ENCRYPT_KEY = 'enc_lark_aes_key_never_expose'
const TEST_VERIFY_TOKEN = 'vtok_lark_verify_token_hidden'
const TEST_TENANT_TOKEN_1 = 't-tenant-secret-token-alpha'
const TEST_TENANT_TOKEN_2 = 't-tenant-secret-token-beta'
const TEST_TENANT_KEY = 'tenant_enterprise_42'
const TEST_GROUP_CHAT_ID = 'oc_enterprise_group_100'
const TEST_DM_CHAT_ID = 'oc_direct_chat_200'
const TEST_OWNER_ID = 'ou_ceo_owner'
const TEST_ADMIN_ID = 'ou_ops_manager'
const TEST_MEMBER_ID = 'ou_dev_member'
const TEST_EXPIRE_SECONDS = 7_200
const TEST_REFRESH_SKEW_MS = 300_000
const TEST_BASE_TIME_MS = 1_700_000_000_000
const PROACTIVE_ADVANCE_MS = 6_950_000
const SHORT_EDIT_INTERVAL_MS = 50
const SHORT_HEARTBEAT_INTERVAL_MS = 60
const SHORT_HEARTBEAT_TIMEOUT_MS = 80
const SHORT_RECONNECT_DELAY_MS = 40
const SHORT_DEDUPE_TTL_MS = 5_000
const SMALL_DEDUPE_CAPACITY = 3
const SMALL_WEBHOOK_MAX_BYTES = 1_024
const CONCURRENT_TOKEN_CALLS = 10
const HTTP_STATUS_OK = 200
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_NOT_FOUND = 404
const HTTP_STATUS_METHOD_NOT_ALLOWED = 405
const HTTP_STATUS_PAYLOAD_TOO_LARGE = 413
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const LARK_CODE_TOKEN_EXPIRED = 99991663
const LARK_CODE_RATE_LIMITED = 99991400
const TWO_SECONDS_MS = 2_000
const SIX_SECONDS_MS = 6_000
const TAMPERED_CIPHER_BYTES = 48
const OVERSIZE_EXTRA_BYTES = 128

interface RecordedFetchCall {
  readonly method: string
  readonly url: string
  readonly headers: Readonly<Record<string, string>>
  readonly body: unknown
}

interface DefaultMockFetchOptions {
  readonly wsUrl?: string
  readonly onPatch?: (messageId: string, card: unknown) => void
  readonly onSend?: (body: unknown) => string
}

class MockSecretConfigService extends Service {
  static readonly provide = 'config' as const
  private readonly secrets: ReadonlyMap<string, string>
  webuiHost: string | undefined = undefined

  constructor(ctx: KernelHandle['root'], secrets: Readonly<Record<string, string>>) {
    super(ctx, MockSecretConfigService.provide)
    this.secrets = new Map(Object.entries(secrets))
  }

  getSecret(key: string): string | undefined {
    return this.secrets.get(key)
  }

  getSnapshot(): { readonly data: { readonly webui?: { readonly host?: string } } } {
    return { data: this.webuiHost !== undefined ? { webui: { host: this.webuiHost } } : {} }
  }
}

function createJsonResponse(
  body: unknown,
  status = HTTP_STATUS_OK,
  headers: Readonly<Record<string, string>> = {},
): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'Content-Type': 'application/json', ...headers },
  })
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

function normalizeRequestHeaders(raw: RequestInit['headers']): Record<string, string> {
  const result: Record<string, string> = {}
  if (raw === undefined) return result
  if (raw instanceof Headers) {
    raw.forEach((value, key) => {
      result[key.toLowerCase()] = value
    })
    return result
  }
  if (!Array.isArray(raw)) {
    for (const [key, value] of Object.entries(raw)) {
      if (typeof value === 'string') result[key.toLowerCase()] = value
    }
  }
  return result
}

function parseJsonBody(raw: RequestInit['body']): unknown {
  if (typeof raw !== 'string') return raw
  try {
    return JSON.parse(raw) as unknown
  } catch {
    return raw
  }
}

function getKernelSecret(kernel: KernelHandle, key: string): string | undefined {
  const cfg = kernel.root.get('config', true)
  return cfg?.getSecret(key)
}

function formatSecretRef(key: string): string {
  return `\${secret:${key}}`
}

function createBaseLarkConfig(overrides: Record<string, unknown> = {}): LarkConfig {
  return LarkConfigSchema.parse({
    mode: LarkMode.WEBHOOK,
    appId: TEST_APP_ID,
    botId: TEST_BOT_OPEN_ID,
    appSecret: formatSecretRef('lark.app_secret'),
    encryptKey: formatSecretRef('lark.encrypt_key'),
    verificationToken: formatSecretRef('lark.verification_token'),
    apiBaseUrl: 'https://open.feishu.test',
    webhook: {
      host: '127.0.0.1',
      port: 0,
      path: '/lark/webhook',
      maxBodyBytes: SMALL_WEBHOOK_MAX_BYTES * 64,
    },
    streaming: {
      minEditIntervalMs: SHORT_EDIT_INTERVAL_MS,
      useInteractiveCardForStreaming: true,
    },
    ...overrides,
  })
}

function buildSignedEncryptedWebhookRequest(
  payload: unknown,
  encryptKey = TEST_ENCRYPT_KEY,
  timestamp = '1700000100',
  nonce = 'nonce-abc-123',
): { readonly body: string; readonly headers: Record<string, string> } {
  const encrypted = encryptLarkPayload(JSON.stringify(payload), encryptKey)
  const body = JSON.stringify({ encrypt: encrypted })
  const signature = computeLarkSignature(timestamp, nonce, encryptKey, body)
  return {
    body,
    headers: {
      'Content-Type': 'application/json',
      'X-Lark-Request-Timestamp': timestamp,
      'X-Lark-Request-Nonce': nonce,
      'X-Lark-Signature': signature,
    },
  }
}

function buildLarkMessageWebhookPayload(params: {
  readonly eventId: string
  readonly messageId: string
  readonly chatId: string
  readonly chatType: 'p2p' | 'group'
  readonly senderId: string
  readonly senderType?: 'user' | 'app'
  readonly text: string
  readonly rootId?: string
  readonly parentId?: string
  readonly threadId?: string
  readonly mentions?: readonly Record<string, unknown>[]
}): Record<string, unknown> {
  return {
    schema: '2.0',
    header: {
      event_id: params.eventId,
      event_type: 'im.message.receive_v1',
      token: TEST_VERIFY_TOKEN,
      tenant_key: TEST_TENANT_KEY,
      create_time: String(TEST_BASE_TIME_MS),
    },
    event: {
      sender: {
        sender_id: { open_id: params.senderId },
        sender_type: params.senderType ?? 'user',
      },
      message: {
        message_id: params.messageId,
        chat_id: params.chatId,
        chat_type: params.chatType,
        message_type: 'text',
        content: JSON.stringify({ text: params.text }),
        ...(params.rootId !== undefined ? { root_id: params.rootId } : {}),
        ...(params.parentId !== undefined ? { parent_id: params.parentId } : {}),
        ...(params.threadId !== undefined ? { thread_id: params.threadId } : {}),
        ...(params.mentions !== undefined ? { mentions: params.mentions } : {}),
      },
    },
  }
}

function createRecordingFetch(
  handler: (call: RecordedFetchCall, init?: RequestInit) => Promise<Response> | Response,
): { readonly fetchFn: FetchLike; readonly calls: RecordedFetchCall[] } {
  const calls: RecordedFetchCall[] = []
  const fetchFn: FetchLike = async (input, init) => {
    const call: RecordedFetchCall = {
      method: (init?.method ?? 'GET').toUpperCase(),
      url: String(input),
      headers: normalizeRequestHeaders(init?.headers),
      body: parseJsonBody(init?.body),
    }
    calls.push(call)
    return handler(call, init)
  }
  return { fetchFn, calls }
}

function matchReadOnlyLarkRoute(call: RecordedFetchCall, wsUrl?: string): Response | null {
  if (call.url.endsWith('/open-apis/auth/v3/tenant_access_token/internal')) {
    return createJsonResponse({
      code: 0,
      msg: 'ok',
      tenant_access_token: TEST_TENANT_TOKEN_1,
      expire: TEST_EXPIRE_SECONDS,
    })
  }
  if (call.url.endsWith('/open-apis/bot/v3/info')) {
    return createJsonResponse({
      code: 0,
      msg: 'ok',
      bot: { open_id: TEST_BOT_OPEN_ID, app_name: 'ElysiaLark' },
    })
  }
  if (call.url.endsWith('/callback/ws/endpoint') && wsUrl !== undefined) {
    return createJsonResponse({
      code: 0,
      msg: 'ok',
      data: { URL: wsUrl, ClientConfig: { PingInterval: 10 } },
    })
  }
  if (call.url.endsWith(`/open-apis/im/v1/chats/${TEST_GROUP_CHAT_ID}`)) {
    return createJsonResponse({
      code: 0,
      msg: 'ok',
      data: {
        chat_id: TEST_GROUP_CHAT_ID,
        name: 'Enterprise Engineering',
        owner_id: TEST_OWNER_ID,
        chat_mode: 'group',
        tenant_key: TEST_TENANT_KEY,
        user_count: '42',
      },
    })
  }
  if (call.url.endsWith(`/open-apis/im/v1/chats/${TEST_GROUP_CHAT_ID}/managers`)) {
    return createJsonResponse({ code: 0, msg: 'ok', data: { manager_ids: [TEST_ADMIN_ID] } })
  }
  return null
}

function buildDefaultLarkMockFetch(options: DefaultMockFetchOptions = {}): {
  readonly fetchFn: FetchLike
  readonly calls: RecordedFetchCall[]
} {
  let msgSeq = 0
  return createRecordingFetch((call) => {
    const readHit = matchReadOnlyLarkRoute(call, options.wsUrl)
    if (readHit !== null) return readHit
    if (call.url.endsWith('/open-apis/im/v1/images')) {
      return createJsonResponse({ code: 0, msg: 'ok', data: { image_key: 'img_uploaded_1' } })
    }
    if (call.method === 'PATCH' && call.url.includes('/open-apis/im/v1/messages/')) {
      const messageId = call.url.split('/').at(-1) ?? ''
      const contentStr = (call.body as { readonly content?: string })?.content ?? '{}'
      options.onPatch?.(messageId, JSON.parse(contentStr) as unknown)
      return createJsonResponse({ code: 0, msg: 'ok', data: {} })
    }
    if (call.method === 'POST' && call.url.includes('/open-apis/im/v1/messages')) {
      msgSeq += 1
      const id = options.onSend?.(call.body) ?? `om_sent_${msgSeq}`
      return createJsonResponse({ code: 0, msg: 'ok', data: { message_id: id } })
    }
    return createJsonResponse({ code: 0, msg: 'ok', data: {} })
  })
}

async function startMockLarkWsServer(
  onFrame: (frame: Record<string, unknown>, socket: WebSocket) => void,
): Promise<{
  readonly port: number
  readonly sockets: WebSocket[]
  readonly receivedFrames: Array<Record<string, unknown>>
  readonly close: () => Promise<void>
}> {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
  await new Promise<void>((resolve) => server.once('listening', resolve))
  const port = (server.address() as AddressInfo).port
  const sockets: WebSocket[] = []
  const receivedFrames: Array<Record<string, unknown>> = []

  server.on('connection', (socket) => {
    sockets.push(socket)
    socket.on('message', (raw) => {
      const parsed = JSON.parse(raw.toString('utf8')) as Record<string, unknown>
      receivedFrames.push(parsed)
      onFrame(parsed, socket)
    })
  })

  return {
    port,
    sockets,
    receivedFrames,
    close: async () => {
      for (const socket of sockets) {
        if (socket.readyState <= WebSocket.OPEN) socket.terminate()
      }
      await new Promise<void>((resolve) => server.close(() => resolve()))
    },
  }
}

async function postSignedWebhook(url: string, payload: unknown): Promise<Response> {
  const req = buildSignedEncryptedWebhookRequest(payload)
  return fetch(url, { method: 'POST', headers: req.headers, body: req.body })
}

describe('Lark Open Platform adapter (@elysia-ai/adapter-lark)', () => {
  let kernel: KernelHandle

  beforeEach(async () => {
    kernel = createKernel({ rootDir: process.cwd(), logDestination: SILENT_LOG_DESTINATION })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
    kernel.root.plugin(
      class extends MockSecretConfigService {
        constructor(ctx: KernelHandle['root']) {
          super(ctx, {
            'lark.app_secret': TEST_APP_SECRET,
            'lark.encrypt_key': TEST_ENCRYPT_KEY,
            'lark.verification_token': TEST_VERIFY_TOKEN,
          })
        }
      },
    )
  })

  afterEach(async () => {
    await kernel.shutdown()
  })

  it('coalesces concurrent tenant_access_token refreshes (single-flight) and refreshes proactively before expiry', async () => {
    let nowMs = TEST_BASE_TIME_MS
    let tokenFetchCount = 0
    let releaseFirstToken!: () => void
    const firstTokenGate = new Promise<void>((resolve) => {
      releaseFirstToken = resolve
    })

    const { fetchFn } = createRecordingFetch(async () => {
      tokenFetchCount += 1
      if (tokenFetchCount === 1) await firstTokenGate
      const token = tokenFetchCount === 1 ? TEST_TENANT_TOKEN_1 : TEST_TENANT_TOKEN_2
      return createJsonResponse({
        code: 0,
        msg: 'ok',
        tenant_access_token: token,
        expire: TEST_EXPIRE_SECONDS,
      })
    })

    const config = createBaseLarkConfig({ token: { refreshSkewMs: TEST_REFRESH_SKEW_MS } })
    const getSecret = (key: string) => getKernelSecret(kernel, key)
    const manager = new LarkTokenManager({ config, getSecret, fetchFn, now: () => nowMs })

    const abortController = new AbortController()
    const pendingCalls = Array.from({ length: CONCURRENT_TOKEN_CALLS }, () => manager.getToken())
    const abortedCall = manager.getToken({ signal: abortController.signal })
    abortController.abort(new Error('caller cancelled'))
    await expect(abortedCall).rejects.toThrow('caller cancelled')

    releaseFirstToken()
    const resolvedTokens = await Promise.all(pendingCalls)
    expect(tokenFetchCount).toBe(1)
    expect(resolvedTokens.every((token) => token === TEST_TENANT_TOKEN_1)).toBe(true)

    nowMs = TEST_BASE_TIME_MS + PROACTIVE_ADVANCE_MS
    expect(await manager.getToken()).toBe(TEST_TENANT_TOKEN_2)
    expect(tokenFetchCount).toBe(2)
  })

  it('retries expired tenant tokens on Lark code 99991663 and maps 99991400 to PROTO_RATE_LIMITED', async () => {
    let tokenFetchCount = 0
    let apiAttempt = 0
    let shouldRateLimit = false

    const { fetchFn } = createRecordingFetch((call) => {
      if (call.url.endsWith('/open-apis/auth/v3/tenant_access_token/internal')) {
        tokenFetchCount += 1
        return createJsonResponse({
          code: 0,
          msg: 'ok',
          tenant_access_token: tokenFetchCount === 1 ? TEST_TENANT_TOKEN_1 : TEST_TENANT_TOKEN_2,
          expire: TEST_EXPIRE_SECONDS,
        })
      }
      if (shouldRateLimit) {
        return createJsonResponse(
          { code: LARK_CODE_RATE_LIMITED, msg: 'rate limited' },
          HTTP_STATUS_OK,
          { 'Retry-After': '2' },
        )
      }
      apiAttempt += 1
      if (apiAttempt === 1) {
        return createJsonResponse({ code: LARK_CODE_TOKEN_EXPIRED, msg: 'token expired' })
      }
      return createJsonResponse({ code: 0, msg: 'ok', data: { message_id: 'om_retried_1' } })
    })

    const config = createBaseLarkConfig()
    const getSecret = (key: string) => getKernelSecret(kernel, key)
    const tokenManager = new LarkTokenManager({ config, getSecret, fetchFn })
    const apiClient = new LarkApiClient({ config, getSecret, tokenManager, fetchFn })

    const sent = await apiClient.sendMessage({
      receiveIdType: 'chat_id',
      receiveId: TEST_GROUP_CHAT_ID,
      msgType: 'text',
      content: JSON.stringify({ text: 'hello' }),
    })
    expect(sent.message_id).toBe('om_retried_1')
    expect(tokenFetchCount).toBe(2)

    shouldRateLimit = true
    await expect(
      apiClient.sendMessage({
        receiveIdType: 'chat_id',
        receiveId: TEST_GROUP_CHAT_ID,
        msgType: 'text',
        content: JSON.stringify({ text: 'throttled' }),
      }),
    ).rejects.toSatisfy((error: unknown) => {
      expect(ElysiaError.is(error)).toBe(true)
      const err = error as ElysiaError
      expect(err.code).toBe(ProtocolErrorCode.RATE_LIMITED)
      expect(err.httpStatus).toBe(HTTP_STATUS_TOO_MANY_REQUESTS)
      expect(err.retryable).toBe(true)
      expect(err.details?.retryAfterMs).toBe(TWO_SECONDS_MS)
      return true
    })
  })

  it('rejects invalid Webhook signatures, tampered AES ciphertexts, bad tokens, and oversized bodies while answering encrypted url_verification', async () => {
    const config = createBaseLarkConfig({
      webhook: {
        host: '127.0.0.1',
        port: 0,
        path: '/lark/webhook',
        maxBodyBytes: SMALL_WEBHOOK_MAX_BYTES,
      },
    })
    const adapter = new LarkWebhookAdapter(kernel.root, config, {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
    })
    await adapter.start(new AbortController().signal)

    try {
      const base = `http://127.0.0.1:${adapter.listeningPort}`
      const webhookUrl = `${base}/lark/webhook`
      expect((await fetch(`${base}/wrong`, { method: 'POST' })).status).toBe(HTTP_STATUS_NOT_FOUND)
      expect((await fetch(webhookUrl, { method: 'GET' })).status).toBe(
        HTTP_STATUS_METHOD_NOT_ALLOWED,
      )
      expect(
        (
          await fetch(webhookUrl, {
            method: 'POST',
            body: 'x'.repeat(SMALL_WEBHOOK_MAX_BYTES + OVERSIZE_EXTRA_BYTES),
          })
        ).status,
      ).toBe(HTTP_STATUS_PAYLOAD_TOO_LARGE)

      const challenge = {
        type: 'url_verification',
        token: TEST_VERIFY_TOKEN,
        challenge: 'challenge_xyz_99',
      }
      const signed = buildSignedEncryptedWebhookRequest(challenge)
      const badSigRes = await fetch(webhookUrl, {
        method: 'POST',
        headers: { ...signed.headers, 'X-Lark-Signature': 'deadbeef'.repeat(8) },
        body: signed.body,
      })
      expect(badSigRes.status).toBe(HTTP_STATUS_UNAUTHORIZED)

      const tamperedBody = JSON.stringify({
        encrypt: Buffer.alloc(TAMPERED_CIPHER_BYTES, 0xaa).toString('base64'),
      })
      const tamperedSig = computeLarkSignature('1700000101', 'n2', TEST_ENCRYPT_KEY, tamperedBody)
      const tamperedRes = await fetch(webhookUrl, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Lark-Request-Timestamp': '1700000101',
          'X-Lark-Request-Nonce': 'n2',
          'X-Lark-Signature': tamperedSig,
        },
        body: tamperedBody,
      })
      expect(tamperedRes.status).toBe(HTTP_STATUS_UNAUTHORIZED)
      expect(await tamperedRes.text()).not.toContain(TEST_ENCRYPT_KEY)

      const badTokenRes = await postSignedWebhook(webhookUrl, { ...challenge, token: 'wrong_tok' })
      expect(badTokenRes.status).toBe(HTTP_STATUS_UNAUTHORIZED)

      const okRes = await fetch(webhookUrl, {
        method: 'POST',
        headers: signed.headers,
        body: signed.body,
      })
      expect(okRes.status).toBe(HTTP_STATUS_OK)
      expect(await okRes.json()).toEqual({ challenge: 'challenge_xyz_99' })
    } finally {
      await adapter.stop()
    }
  })

  it('deduplicates replayed event_id webhooks and bounds BoundedEventDeduplicator via LRU + TTL', async () => {
    const adapter = new LarkWebhookAdapter(kernel.root, createBaseLarkConfig(), {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
    })
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    await adapter.start(new AbortController().signal)

    try {
      const webhookUrl = `http://127.0.0.1:${adapter.listeningPort}/lark/webhook`
      const payload = buildLarkMessageWebhookPayload({
        eventId: 'evt_dedupe_001',
        messageId: 'om_in_1',
        chatId: TEST_DM_CHAT_ID,
        chatType: 'p2p',
        senderId: TEST_MEMBER_ID,
        text: 'hello once',
      })
      expect((await postSignedWebhook(webhookUrl, payload)).status).toBe(HTTP_STATUS_OK)
      const replayRes = await postSignedWebhook(webhookUrl, payload)
      expect(replayRes.status).toBe(HTTP_STATUS_OK)
      expect(await replayRes.json()).toEqual({ code: 0, msg: 'duplicate_ignored' })
      expect(inboundEvents).toHaveLength(1)
    } finally {
      await adapter.stop()
    }

    let clock = TEST_BASE_TIME_MS
    const deduper = new BoundedEventDeduplicator({
      maxEntries: SMALL_DEDUPE_CAPACITY,
      ttlMs: SHORT_DEDUPE_TTL_MS,
      now: () => clock,
    })
    expect(deduper.isDuplicateAndRecord('e1')).toBe(false)
    expect(deduper.isDuplicateAndRecord('e2')).toBe(false)
    expect(deduper.isDuplicateAndRecord('e3')).toBe(false)
    expect(deduper.isDuplicateAndRecord('e1')).toBe(true)
    expect(deduper.isDuplicateAndRecord('e4')).toBe(false)
    expect(deduper.size).toBe(SMALL_DEDUPE_CAPACITY)
    expect(deduper.isDuplicateAndRecord('e2')).toBe(false)
    clock += SIX_SECONDS_MS
    expect(deduper.isDuplicateAndRecord('e4')).toBe(false)
    expect(decryptLarkPayload('invalid-base64', TEST_ENCRYPT_KEY)).toBeNull()
  })

  it('compiles Interactive Card v2 buttons, advertises full capabilities, and throttles streaming PATCH updates', async () => {
    const patchedCards: Array<{ readonly messageId: string; readonly card: unknown }> = []
    const sentBodies: unknown[] = []
    const { fetchFn } = buildDefaultLarkMockFetch({
      onPatch: (messageId, card) => patchedCards.push({ messageId, card }),
      onSend: (body) => {
        sentBodies.push(body)
        return `om_card_${sentBodies.length}`
      },
    })

    const adapter = new LarkWebhookAdapter(kernel.root, createBaseLarkConfig(), { fetchFn })
    await adapter.start(new AbortController().signal)
    try {
      const bot = adapter.bot
      if (bot === null) throw new Error('expected active LarkBot')
      expect(bot.capabilities).toMatchObject({
        ...LARK_CAPABILITIES,
        streamingEdit: true,
        nativeButtons: true,
        nativeThread: true,
        minEditIntervalMs: SHORT_EDIT_INTERVAL_MS,
      })
      expect(bot.features).toEqual(
        expect.arrayContaining([
          'message.create',
          'message.update',
          'message.delete',
          'interaction.reply',
          'interaction.update',
          'upload.create',
        ]),
      )

      const target: ChannelTarget = {
        platform: LARK_PLATFORM,
        botId: TEST_BOT_OPEN_ID,
        channelId: TEST_GROUP_CHAT_ID,
        guildId: TEST_GROUP_CHAT_ID,
        isDirect: false,
      }
      const sendRes = await kernel.root.protocol.send(target, [
        h.card(
          { title: '工具审批单', color: 'orange', footer: 'Elysia Approval' },
          h.markdown('是否允许执行 **deploy**?'),
          h.button({
            id: 'fusion:approval:approve:apr_42',
            type: 'action',
            label: '批准',
            style: 'primary',
          }),
          h.button({
            id: 'fusion:approval:reject:apr_42',
            type: 'action',
            label: '拒绝',
            style: 'danger',
          }),
          h.button({ id: 'docs', type: 'link', label: '详情', href: 'https://example.com/42' }),
        ),
      ])
      expect(sendRes.messageIds).toEqual(['om_card_1'])
      const sentWire = sentBodies[0] as { readonly msg_type: string; readonly content: string }
      expect(sentWire.msg_type).toBe('interactive')
      expect(sentWire.content).toContain('"update_multi":true')
      expect(sentWire.content).toContain('fusion:approval:approve:apr_42')

      await bot.editMessage(target, 'om_card_1', 'Stream chunk 1')
      await bot.editMessage(target, 'om_card_1', 'Stream chunk 1')
      await Promise.all([
        bot.editMessage(target, 'om_card_1', 'Stream chunk 2'),
        bot.editMessage(target, 'om_card_1', 'Stream chunk FINAL'),
      ])
      expect(patchedCards).toHaveLength(2)
      expect(JSON.stringify(patchedCards[1]?.card)).toContain('Stream chunk FINAL')
    } finally {
      await adapter.stop()
    }
  })

  it('dispatches protocol/interaction for card.action.trigger and returns immediate updated card response', async () => {
    const adapter = new LarkWebhookAdapter(kernel.root, createBaseLarkConfig(), {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
    })
    await adapter.start(new AbortController().signal)

    try {
      const bot = adapter.bot
      if (bot === null) throw new Error('expected active LarkBot')
      const interactions: InteractionEvent[] = []
      kernel.root.on('protocol/interaction', (event) => {
        interactions.push(event)
        void bot.replyInteraction(
          event.interactionId,
          [h.card({ title: '审批已通过', color: 'green' }, '操作人: ou_ops_manager')],
          { shouldUpdateCard: true, toastType: 'success' },
        )
      })

      const webhookUrl = `http://127.0.0.1:${adapter.listeningPort}/lark/webhook`
      const cbRes = await postSignedWebhook(webhookUrl, {
        schema: '2.0',
        header: {
          event_id: 'evt_card_click_1',
          event_type: 'card.action.trigger',
          token: TEST_VERIFY_TOKEN,
          tenant_key: TEST_TENANT_KEY,
        },
        event: {
          operator: { open_id: TEST_ADMIN_ID, name: 'OpsAdmin', roles: ['sec-approver'] },
          token: 'c_one_time_token_99',
          action: { tag: 'button', value: { elysia_action_id: 'fusion:approval:approve:apr_42' } },
          context: {
            open_message_id: 'om_card_1',
            open_chat_id: TEST_GROUP_CHAT_ID,
            chat_type: 'group',
          },
        },
      })
      expect(cbRes.status).toBe(HTTP_STATUS_OK)
      const body = (await cbRes.json()) as {
        readonly toast?: { readonly type: string }
        readonly card?: {
          readonly type: string
          readonly data: { readonly header?: { readonly template: string } }
        }
      }
      expect(body.toast?.type).toBe('success')
      expect(body.card?.type).toBe('raw')
      expect(body.card?.data.header?.template).toBe('green')
      expect(interactions[0]).toMatchObject({
        kind: InteractionKind.BUTTON,
        actionId: 'fusion:approval:approve:apr_42',
        messageId: 'om_card_1',
      })
      expect(interactions[0]?.author.member?.roles).toContain('sec-approver')
    } finally {
      await adapter.stop()
    }
  })

  it('replaces @_user_N mentions cleanly, parses post messages, maps threads/DM/enterprise roles, and separates isSelf from third-party bots', async () => {
    const replaced = replaceLarkMentionPlaceholders(
      '@_user_1 和 @_user_10 请看 @_all 以及 @_user_99',
      [
        { key: '@_user_1', id: { open_id: 'ou_u1' }, name: 'Alice' },
        { key: '@_user_10', id: { open_id: 'ou_u10' }, name: 'Bob10' },
        { key: '@_all', id: { open_id: 'all' }, name: '所有人' },
      ],
    )
    const atNodes = replaced.filter((el): el is Element<'at'> => el.type === ElementType.AT)
    expect(atNodes.map((n) => n.attrs)).toEqual([
      { id: 'ou_u1', name: 'Alice', type: 'user' },
      { id: 'ou_u10', name: 'Bob10', type: 'user' },
      { type: 'all' },
    ])
    expect(h.toPlainText(replaced)).toContain('@_user_99')

    const postElements = parseLarkInboundMessageContent(
      'post',
      JSON.stringify({
        zh_cn: {
          title: '日报',
          content: [
            [
              { tag: 'at', user_id: 'ou_u1', user_name: 'Alice' },
              { tag: 'text', text: ' OK' },
            ],
          ],
        },
      }),
    )
    expect(h.toPlainText(postElements)).toContain('日报')

    const { fetchFn, calls } = buildDefaultLarkMockFetch()
    const config = createBaseLarkConfig({ enterprise: { syncChatRoles: true } })
    const adapter = new LarkWebhookAdapter(kernel.root, config, { fetchFn })
    const inboundEvents: InboundMessageEvent[] = []
    const deletedEvents: MessageDeletedEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    kernel.root.on('protocol/message-deleted', (event) => deletedEvents.push(event))

    await adapter.start(new AbortController().signal)
    try {
      const url = `http://127.0.0.1:${adapter.listeningPort}/lark/webhook`
      await postSignedWebhook(
        url,
        buildLarkMessageWebhookPayload({
          eventId: 'evt_owner',
          messageId: 'om_thread_1',
          chatId: TEST_GROUP_CHAT_ID,
          chatType: 'group',
          senderId: TEST_OWNER_ID,
          text: '@_user_1 检查发布单',
          rootId: 'om_root_10',
          parentId: 'om_parent_20',
          threadId: 'omt_topic_30',
          mentions: [{ key: '@_user_1', id: { open_id: TEST_BOT_OPEN_ID }, name: 'Elysia' }],
        }),
      )
      await postSignedWebhook(
        url,
        buildLarkMessageWebhookPayload({
          eventId: 'evt_other_bot',
          messageId: 'om_other_bot',
          chatId: TEST_GROUP_CHAT_ID,
          chatType: 'group',
          senderId: TEST_OTHER_BOT_OPEN_ID,
          senderType: 'app',
          text: 'ci green',
        }),
      )
      await postSignedWebhook(
        url,
        buildLarkMessageWebhookPayload({
          eventId: 'evt_self_bot',
          messageId: 'om_self_bot',
          chatId: TEST_GROUP_CHAT_ID,
          chatType: 'group',
          senderId: TEST_BOT_OPEN_ID,
          senderType: 'app',
          text: 'self echo',
        }),
      )
      await postSignedWebhook(
        url,
        buildLarkMessageWebhookPayload({
          eventId: 'evt_dm_p2p',
          messageId: 'om_dm_1',
          chatId: TEST_DM_CHAT_ID,
          chatType: 'p2p',
          senderId: TEST_MEMBER_ID,
          text: 'private ping',
        }),
      )
      await postSignedWebhook(url, {
        schema: '2.0',
        header: {
          event_id: 'evt_recall_1',
          event_type: 'im.message.recalled_v1',
          token: TEST_VERIFY_TOKEN,
        },
        event: { message_id: 'om_dm_1', chat_id: TEST_DM_CHAT_ID, chat_type: 'p2p' },
      })

      const [ownerEv, otherBotEv, selfBotEv, dmEv] = inboundEvents
      expect(ownerEv?.target.threadId).toBe('om_root_10')
      expect(ownerEv?.message.metadata?.larkThreadId).toBe('omt_topic_30')
      expect(ownerEv?.message.quote?.id).toBe('om_parent_20')
      expect(ownerEv?.author.member?.roles).toEqual(['owner', 'admin', 'member'])
      expect(ownerEv?.message.metadata?.enterprise).toMatchObject({
        isGroupOwner: true,
        isGroupAdmin: true,
        tenantKey: TEST_TENANT_KEY,
      })
      expect(otherBotEv?.author.user.isBot).toBe(true)
      expect(otherBotEv?.author.isSelf).toBe(false)
      expect(selfBotEv?.author.isSelf).toBe(true)
      expect(dmEv?.target.isDirect).toBe(true)
      expect(dmEv?.target.guildId).toBeUndefined()
      expect(dmEv?.message.channel.type).toBe(ChannelType.DIRECT)
      expect(deletedEvents[0]?.messageId).toBe('om_dm_1')

      await kernel.root.protocol.send(
        {
          platform: LARK_PLATFORM,
          botId: TEST_BOT_OPEN_ID,
          channelId: TEST_GROUP_CHAT_ID,
          guildId: TEST_GROUP_CHAT_ID,
          threadId: 'om_root_10',
          isDirect: false,
        },
        'thread reply',
      )
      const replyCall = calls.find((c) =>
        c.url.endsWith('/open-apis/im/v1/messages/om_root_10/reply'),
      )
      expect(
        (replyCall?.body as { readonly reply_in_thread?: boolean } | undefined)?.reply_in_thread,
      ).toBe(true)
    } finally {
      await adapter.stop()
    }
  })

  it('operates WS long-connection mode with heartbeat timeout reconnect, encrypted frame ACK/dedupe, and clean teardown', async () => {
    let shouldAnswerPong = true
    const mockWs = await startMockLarkWsServer((frame, socket) => {
      if (frame.type === 'ping' && shouldAnswerPong) {
        socket.send(JSON.stringify({ type: 'pong', seq: frame.seq }))
      }
    })
    const { fetchFn } = buildDefaultLarkMockFetch({ wsUrl: `ws://127.0.0.1:${mockWs.port}/ws` })
    const config = createBaseLarkConfig({
      mode: LarkMode.WS,
      ws: {
        heartbeatIntervalMs: SHORT_HEARTBEAT_INTERVAL_MS,
        heartbeatTimeoutMs: SHORT_HEARTBEAT_TIMEOUT_MS,
      },
    })
    const adapter = new LarkWsAdapter(kernel.root, config, {
      fetchFn,
      reconnectPolicy: { baseDelayMs: SHORT_RECONNECT_DELAY_MS, maxDelayMs: 80, jitterRatio: 0 },
    })
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))

    try {
      await adapter.start(new AbortController().signal)
      await waitForCondition(
        () =>
          kernel.root.protocol.getBot(LARK_PLATFORM, TEST_BOT_OPEN_ID)?.status ===
          LoginStatus.ONLINE,
      )
      const firstConnId = adapter.currentConnectionId
      const encrypted = encryptLarkPayload(
        JSON.stringify(
          buildLarkMessageWebhookPayload({
            eventId: 'evt_ws_1',
            messageId: 'om_ws_1',
            chatId: TEST_GROUP_CHAT_ID,
            chatType: 'group',
            senderId: TEST_MEMBER_ID,
            text: 'hello over ws',
          }),
        ),
        TEST_ENCRYPT_KEY,
      )
      const firstSocket = mockWs.sockets[0]
      if (firstSocket === undefined) throw new Error('expected first WS socket')
      firstSocket.send(
        JSON.stringify({ type: 'event', frameId: 'fr_1', payload: { encrypt: encrypted } }),
      )
      firstSocket.send(
        JSON.stringify({ type: 'event', frameId: 'fr_2', payload: { encrypt: encrypted } }),
      )

      await waitForCondition(() =>
        mockWs.receivedFrames.some((frame) => frame.type === 'ack' && frame.frameId === 'fr_2'),
      )
      expect(inboundEvents).toHaveLength(1)

      shouldAnswerPong = false
      await waitForCondition(() => mockWs.sockets.length >= 2)
      shouldAnswerPong = true
      await waitForCondition(
        () =>
          adapter.currentConnectionId > firstConnId &&
          kernel.root.protocol.getBot(LARK_PLATFORM, TEST_BOT_OPEN_ID)?.status ===
            LoginStatus.ONLINE,
      )
      await adapter.stop()
      expect(kernel.root.protocol.getBot(LARK_PLATFORM, TEST_BOT_OPEN_ID)).toBeUndefined()
    } finally {
      await adapter.stop()
      await mockWs.close()
    }
  })

  it('scrubs all secrets from errors and logs and cleanly unmounts larkAdapterPlugin via ctx.effect', async () => {
    const { fetchFn } = createRecordingFetch((call) => {
      if (call.url.endsWith('/open-apis/auth/v3/tenant_access_token/internal')) {
        return createJsonResponse({
          code: 0,
          msg: 'ok',
          tenant_access_token: TEST_TENANT_TOKEN_1,
          expire: TEST_EXPIRE_SECONDS,
        })
      }
      return createJsonResponse({
        code: 99999,
        msg: `leaked ${TEST_APP_SECRET} ${TEST_ENCRYPT_KEY} ${TEST_VERIFY_TOKEN} Bearer ${TEST_TENANT_TOKEN_1}`,
      })
    })

    const config = createBaseLarkConfig()
    const getSecret = (key: string) => getKernelSecret(kernel, key)
    const tokenManager = new LarkTokenManager({ config, getSecret, fetchFn })
    const apiClient = new LarkApiClient({ config, getSecret, tokenManager, fetchFn })

    let caughtMessage = ''
    try {
      await apiClient.deleteMessage('om_secret_probe')
    } catch (error: unknown) {
      caughtMessage = error instanceof Error ? error.message : String(error)
    }
    expect(caughtMessage.length).toBeGreaterThan(0)
    for (const secret of [
      TEST_APP_SECRET,
      TEST_ENCRYPT_KEY,
      TEST_VERIFY_TOKEN,
      TEST_TENANT_TOKEN_1,
    ]) {
      expect(caughtMessage).not.toContain(secret)
    }

    const fiber = await kernel.mountRootChild(RootChildGroup.BUSINESS, larkAdapterPlugin, {
      mode: LarkMode.WEBHOOK,
      appId: TEST_APP_ID,
      botId: TEST_BOT_OPEN_ID,
      appSecretKey: 'lark.app_secret',
      encryptKeySecretKey: 'lark.encrypt_key',
      verificationTokenSecretKey: 'lark.verification_token',
      webhook: { host: '127.0.0.1', port: 0, path: '/lark/plugin-hook' },
    })
    expect(kernel.root.protocol.getBot(LARK_PLATFORM, TEST_BOT_OPEN_ID)?.status).toBe(
      LoginStatus.ONLINE,
    )
    await fiber.dispose()
    expect(kernel.root.protocol.getBot(LARK_PLATFORM, TEST_BOT_OPEN_ID)).toBeUndefined()

    const logsJson = JSON.stringify(kernel.logBuffer.queryAfter(0).items)
    for (const secret of [
      TEST_APP_SECRET,
      TEST_ENCRYPT_KEY,
      TEST_VERIFY_TOKEN,
      TEST_TENANT_TOKEN_1,
    ]) {
      expect(logsJson).not.toContain(secret)
    }
  })

  it('hardens chunked oversized webhook bodies (413), blocks javascript: link buttons, and scrubs caller-aborted errors', async () => {
    const forgedJavascriptButton = {
      type: ElementType.BUTTON,
      attrs: { id: 'xss_btn', type: 'link', label: 'Bad', href: 'javascript:alert(1)' },
      children: [],
    } as unknown as ReturnType<typeof h.button>
    const safeCard = buildLarkInteractiveCard([forgedJavascriptButton])
    expect(JSON.stringify(safeCard)).not.toContain('javascript:')
    expect(JSON.stringify(safeCard)).toContain('xss_btn')

    const config = createBaseLarkConfig({
      webhook: {
        host: '127.0.0.1',
        port: 0,
        path: '/lark/webhook',
        maxBodyBytes: SMALL_WEBHOOK_MAX_BYTES,
      },
    })
    const adapter = new LarkWebhookAdapter(kernel.root, config, {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
    })
    await adapter.start(new AbortController().signal)
    try {
      const chunkedStatus = await new Promise<number>((resolve, reject) => {
        const request = httpRequest(
          {
            host: '127.0.0.1',
            port: adapter.listeningPort ?? 0,
            path: '/lark/webhook',
            method: 'POST',
            headers: { 'Transfer-Encoding': 'chunked' },
          },
          (response) => {
            response.resume()
            resolve(response.statusCode ?? 0)
          },
        )
        request.on('error', reject)
        request.write('a'.repeat(SMALL_WEBHOOK_MAX_BYTES))
        request.end('b'.repeat(OVERSIZE_EXTRA_BYTES))
      })
      expect(chunkedStatus).toBe(HTTP_STATUS_PAYLOAD_TOO_LARGE)
    } finally {
      await adapter.stop()
    }

    const abortCtrl = new AbortController()
    const { fetchFn } = createRecordingFetch((call) => {
      if (call.url.endsWith('/open-apis/auth/v3/tenant_access_token/internal')) {
        return createJsonResponse({
          code: 0,
          msg: 'ok',
          tenant_access_token: TEST_TENANT_TOKEN_1,
          expire: TEST_EXPIRE_SECONDS,
        })
      }
      abortCtrl.abort(new Error('user cancel'))
      throw new Error(`aborted with Bearer ${TEST_TENANT_TOKEN_1} and ${TEST_APP_SECRET}`)
    })
    const getSecret = (key: string) => getKernelSecret(kernel, key)
    const tokenManager = new LarkTokenManager({ config, getSecret, fetchFn })
    const apiClient = new LarkApiClient({ config, getSecret, tokenManager, fetchFn })
    let abortedMsg = ''
    try {
      await apiClient.deleteMessage('om_abort_probe', { signal: abortCtrl.signal })
    } catch (error: unknown) {
      abortedMsg = error instanceof Error ? `${error.message} ${error.stack ?? ''}` : String(error)
    }
    expect(abortedMsg).not.toContain(TEST_TENANT_TOKEN_1)
    expect(abortedMsg).not.toContain(TEST_APP_SECRET)
  })

  it('reuses rotated token across concurrent 99991663 retries without redundant third refresh', async () => {
    let tokenFetchCount = 0
    let sendCallCount = 0
    const { fetchFn } = createRecordingFetch(async (call) => {
      if (call.url.endsWith('/open-apis/auth/v3/tenant_access_token/internal')) {
        tokenFetchCount += 1
        return createJsonResponse({
          code: 0,
          msg: 'ok',
          tenant_access_token: tokenFetchCount === 1 ? TEST_TENANT_TOKEN_1 : TEST_TENANT_TOKEN_2,
          expire: TEST_EXPIRE_SECONDS,
        })
      }
      sendCallCount += 1
      const auth = call.headers.authorization
      if (auth === `Bearer ${TEST_TENANT_TOKEN_1}`) {
        if (sendCallCount === 2) {
          await new Promise<void>((resolve) => setTimeout(resolve, SHORT_EDIT_INTERVAL_MS))
        }
        return createJsonResponse({ code: LARK_CODE_TOKEN_EXPIRED, msg: 'token expired' })
      }
      return createJsonResponse({
        code: 0,
        msg: 'ok',
        data: { message_id: `om_ok_${sendCallCount}` },
      })
    })

    const config = createBaseLarkConfig()
    const getSecret = (key: string) => getKernelSecret(kernel, key)
    const tokenManager = new LarkTokenManager({ config, getSecret, fetchFn })
    const apiClient = new LarkApiClient({ config, getSecret, tokenManager, fetchFn })
    await tokenManager.getToken()

    const [first, second] = await Promise.all([
      apiClient.sendMessage({
        receiveIdType: 'chat_id',
        receiveId: TEST_GROUP_CHAT_ID,
        msgType: 'text',
        content: JSON.stringify({ text: 'req1' }),
      }),
      apiClient.sendMessage({
        receiveIdType: 'chat_id',
        receiveId: TEST_GROUP_CHAT_ID,
        msgType: 'text',
        content: JSON.stringify({ text: 'req2' }),
      }),
    ])
    expect(first.message_id).toContain('om_ok_')
    expect(second.message_id).toContain('om_ok_')
    expect(tokenFetchCount).toBe(2)
  })

  it('isolates aborted caller A from coalesced trailing edit caller B and blocks unsafe card file URIs and empty text images', async () => {
    const fileCard = buildLarkInteractiveCard([
      h.card({ title: 'Docs' }, [h.file('javascript:alert(1)', 'evil.pdf')]),
    ])
    expect(JSON.stringify(fileCard)).not.toContain('javascript:')
    expect(JSON.stringify(fileCard)).toContain('[evil.pdf]')

    const patchedCards: unknown[] = []
    const sentBodies: unknown[] = []
    const { fetchFn } = buildDefaultLarkMockFetch({
      onPatch: (_messageId, card) => patchedCards.push(card),
      onSend: (body) => {
        sentBodies.push(body)
        return `om_plain_${sentBodies.length}`
      },
    })
    const config = createBaseLarkConfig({
      streaming: {
        minEditIntervalMs: SHORT_EDIT_INTERVAL_MS,
        useInteractiveCardForStreaming: false,
      },
    })
    const adapter = new LarkWebhookAdapter(kernel.root, config, { fetchFn })
    await adapter.start(new AbortController().signal)

    try {
      const bot = adapter.bot
      if (bot === null) throw new Error('expected active LarkBot')
      const target: ChannelTarget = {
        platform: LARK_PLATFORM,
        botId: TEST_BOT_OPEN_ID,
        channelId: TEST_GROUP_CHAT_ID,
        guildId: TEST_GROUP_CHAT_ID,
        isDirect: false,
      }

      // Plain-text mode image sends non-empty fallback text (never {"text":""}).
      await kernel.root.protocol.send(target, [
        h.image('https://cdn.example.com/pic.png', { alt: 'cat' }),
      ])
      const wire = sentBodies[0] as { readonly msg_type: string; readonly content: string }
      expect(wire.msg_type).toBe('text')
      expect(JSON.parse(wire.content)).toEqual({ text: '[cat] https://cdn.example.com/pic.png' })

      // Coalesced trailing edit: caller A aborts, caller B still succeeds cleanly.
      await bot.editMessage(target, 'om_stream_iso', 'seed')
      const ctrlA = new AbortController()
      const ctrlB = new AbortController()
      const editA = bot.editMessage(target, 'om_stream_iso', 'chunk 1', { signal: ctrlA.signal })
      const editB = bot.editMessage(target, 'om_stream_iso', 'chunk 2', { signal: ctrlB.signal })
      ctrlA.abort(new Error('caller A cancelled'))
      await expect(editA).rejects.toThrow('caller A cancelled')
      await expect(editB).resolves.toBeUndefined()
      expect(patchedCards).toHaveLength(2)
      expect(JSON.stringify(patchedCards[1])).toContain('chunk 2')
    } finally {
      await adapter.stop()
    }
  })

  it('scrubs listener exception secrets from webhook logs and preserves early WS frames when botId is omitted', async () => {
    const loggedLines: string[] = []
    const captureKernel = createKernel({
      rootDir: process.cwd(),
      logDestination: {
        write: (line: string): void => {
          loggedLines.push(line)
        },
      },
    })
    await captureKernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
    captureKernel.root.plugin(
      class extends MockSecretConfigService {
        constructor(ctx: KernelHandle['root']) {
          super(ctx, {
            'lark.app_secret': TEST_APP_SECRET,
            'lark.encrypt_key': TEST_ENCRYPT_KEY,
            'lark.verification_token': TEST_VERIFY_TOKEN,
          })
        }
      },
    )

    let shouldThrowSecretLookup = true
    const webhookAdapter = new LarkWebhookAdapter(captureKernel.root, createBaseLarkConfig(), {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
      getSecret: (key: string) => {
        if (key === 'lark.verification_token' && shouldThrowSecretLookup) {
          shouldThrowSecretLookup = false
          throw new Error(
            `webhook crash ${TEST_APP_SECRET} ${TEST_ENCRYPT_KEY} ${TEST_VERIFY_TOKEN}`,
          )
        }
        return getKernelSecret(captureKernel, key)
      },
    })
    await webhookAdapter.start(new AbortController().signal)
    try {
      const url = `http://127.0.0.1:${webhookAdapter.listeningPort}/lark/webhook`
      const res = await postSignedWebhook(
        url,
        buildLarkMessageWebhookPayload({
          eventId: 'evt_crash_log',
          messageId: 'om_crash_1',
          chatId: TEST_DM_CHAT_ID,
          chatType: 'p2p',
          senderId: TEST_MEMBER_ID,
          text: 'boom',
        }),
      )
      expect(res.status).toBe(500)
      const combinedLogs = loggedLines.join('\n')
      for (const secret of [TEST_APP_SECRET, TEST_ENCRYPT_KEY, TEST_VERIFY_TOKEN]) {
        expect(combinedLogs).not.toContain(secret)
      }
    } finally {
      await webhookAdapter.stop()
      await captureKernel.shutdown()
    }

    // Early WS frame sent immediately on connection when config.botId is omitted (delayed getBotInfo).
    const earlyPayload = buildLarkMessageWebhookPayload({
      eventId: 'evt_early_ws_1',
      messageId: 'om_early_1',
      chatId: TEST_GROUP_CHAT_ID,
      chatType: 'group',
      senderId: TEST_MEMBER_ID,
      text: 'early frame delivered',
    })
    const server = new WebSocketServer({ host: '127.0.0.1', port: 0 })
    await new Promise<void>((resolve) => server.once('listening', resolve))
    const wsPort = (server.address() as AddressInfo).port
    const acks: Array<Record<string, unknown>> = []
    server.on('connection', (socket) => {
      socket.send(
        JSON.stringify({ type: 'event', frameId: 'early_frame_1', payload: earlyPayload }),
      )
      socket.on('message', (raw) => {
        const parsed = JSON.parse(raw.toString('utf8')) as Record<string, unknown>
        if (parsed.type === 'ack') acks.push(parsed)
      })
    })

    const { fetchFn } = createRecordingFetch(async (call) => {
      if (call.url.endsWith('/open-apis/bot/v3/info')) {
        await new Promise<void>((resolve) => setTimeout(resolve, SHORT_HEARTBEAT_TIMEOUT_MS))
        return createJsonResponse({
          code: 0,
          msg: 'ok',
          bot: { open_id: TEST_BOT_OPEN_ID, app_name: 'ElysiaLark' },
        })
      }
      return (
        matchReadOnlyLarkRoute(call, `ws://127.0.0.1:${wsPort}/ws`) ??
        createJsonResponse({ code: 0, data: {} })
      )
    })
    const wsConfig = createBaseLarkConfig({ mode: LarkMode.WS, botId: undefined })
    const wsAdapter = new LarkWsAdapter(kernel.root, wsConfig, { fetchFn })
    const received: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => received.push(event))

    try {
      await wsAdapter.start(new AbortController().signal)
      await waitForCondition(() => received.length === 1 && acks.length === 1)
      expect(received[0]?.message.text).toBe('early frame delivered')
      expect(acks[0]?.frameId).toBe('early_frame_1')
    } finally {
      await wsAdapter.stop()
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })

  it('rejects Lark webhook configs without encryptKey or verificationToken', async () => {
    expect(
      LarkConfigSchema.safeParse({
        mode: LarkMode.WEBHOOK,
        appId: TEST_APP_ID,
        appSecret: TEST_APP_SECRET,
      }).success,
    ).toBe(false)
    expect(
      LarkConfigSchema.safeParse({
        mode: LarkMode.WEBHOOK,
        appId: TEST_APP_ID,
        appSecret: TEST_APP_SECRET,
        encryptKey: '   ',
      }).success,
    ).toBe(false)
    await expect(
      kernel.mountRootChild(RootChildGroup.BUSINESS, larkAdapterPlugin, {
        mode: LarkMode.WEBHOOK,
        appId: TEST_APP_ID,
        appSecretKey: 'lark.app_secret',
      }),
    ).rejects.toThrow()

    for (const variant of [
      { encryptKey: TEST_ENCRYPT_KEY },
      { encryptKeySecretKey: 'lark.encrypt_key' },
      { verificationToken: TEST_VERIFY_TOKEN },
      { verificationTokenSecretKey: 'lark.verification_token' },
    ]) {
      expect(
        LarkConfigSchema.safeParse({
          mode: LarkMode.WEBHOOK,
          appId: TEST_APP_ID,
          appSecret: TEST_APP_SECRET,
          ...variant,
        }).success,
      ).toBe(true)
    }
    expect(
      LarkConfigSchema.safeParse({
        mode: LarkMode.WS,
        appId: TEST_APP_ID,
        appSecret: TEST_APP_SECRET,
      }).success,
    ).toBe(true)
  })

  it('rejects Lark allowInsecureLocalOnly on non-loopback hosts and permits it on loopback', () => {
    for (const nonLoopbackHost of ['0.0.0.0', '::', '192.168.10.20']) {
      expect(
        LarkConfigSchema.safeParse({
          mode: LarkMode.WEBHOOK,
          appId: TEST_APP_ID,
          appSecret: TEST_APP_SECRET,
          allowInsecureLocalOnly: true,
          webhook: { host: nonLoopbackHost, port: 0, path: '/lark/webhook' },
        }).success,
      ).toBe(false)
      expect(
        LarkConfigSchema.safeParse({
          mode: LarkMode.WEBHOOK,
          appId: TEST_APP_ID,
          appSecret: TEST_APP_SECRET,
          verificationToken: TEST_VERIFY_TOKEN,
          allowInsecureLocalOnly: true,
          webhook: { host: nonLoopbackHost, port: 0, path: '/lark/webhook' },
        }).success,
      ).toBe(false)
    }

    for (const loopbackHost of ['127.0.0.1', '::1', 'localhost']) {
      expect(
        LarkConfigSchema.safeParse({
          mode: LarkMode.WEBHOOK,
          appId: TEST_APP_ID,
          appSecret: TEST_APP_SECRET,
          allowInsecureLocalOnly: true,
          webhook: { host: loopbackHost, port: 0, path: '/lark/webhook' },
        }).success,
      ).toBe(true)
    }
  })

  it('returns 401 webhook_credentials_unconfigured at runtime and blocks forged open_id events', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    const forgedPayload = JSON.stringify(
      buildLarkMessageWebhookPayload({
        eventId: 'evt_forged_open_id',
        messageId: 'om_forged_1',
        chatId: TEST_DM_CHAT_ID,
        chatType: 'p2p',
        senderId: TEST_OWNER_ID,
        text: '/admin spoofed command',
      }),
    )
    const unconfiguredConfig: LarkConfig = {
      ...createBaseLarkConfig(),
      encryptKey: undefined,
      encryptKeySecretKey: undefined,
      verificationToken: undefined,
      verificationTokenSecretKey: undefined,
      allowInsecureLocalOnly: false,
    }
    const unconfiguredAdapter = new LarkWebhookAdapter(kernel.root, unconfiguredConfig, {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
    })
    await unconfiguredAdapter.start(new AbortController().signal)
    try {
      const response = await fetch(
        `http://127.0.0.1:${unconfiguredAdapter.listeningPort}/lark/webhook`,
        { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: forgedPayload },
      )
      expect(response.status).toBe(HTTP_STATUS_UNAUTHORIZED)
      expect(await response.json()).toEqual({ error: 'webhook_credentials_unconfigured' })
      expect(inboundEvents).toHaveLength(0)
    } finally {
      await unconfiguredAdapter.stop()
    }
  })

  it('blocks runtime non-loopback allowInsecureLocalOnly bypass with 401', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    const samplePayload = JSON.stringify(
      buildLarkMessageWebhookPayload({
        eventId: 'evt_non_loopback_bypass',
        messageId: 'om_non_loopback_1',
        chatId: TEST_DM_CHAT_ID,
        chatType: 'p2p',
        senderId: TEST_OWNER_ID,
        text: 'blocked non-loopback event',
      }),
    )
    let mountedApp: LarkWebuiFetchApp | null = null
    let mountedBasePath: string | null = null
    let mountedOptions: LarkWebuiPublicAppOptions | undefined
    kernel.root.provide('webui' as never, {
      registerPublicApp(basePath, subApp, options) {
        mountedBasePath = basePath
        mountedApp = subApp
        mountedOptions = options
        return () => {}
      },
    } satisfies LarkWebuiHttpHostSeam)
    const nonLoopbackAdapter = new LarkWebhookAdapter(
      kernel.root,
      {
        ...createBaseLarkConfig(),
        encryptKey: undefined,
        verificationToken: undefined,
        allowInsecureLocalOnly: true,
        webhook: { ...createBaseLarkConfig().webhook, host: '0.0.0.0', mountOnWebui: true },
      },
      { fetchFn: buildDefaultLarkMockFetch().fetchFn },
    )
    await nonLoopbackAdapter.start(new AbortController().signal)
    try {
      expect(mountedBasePath).toBe('/public/adapter-lark')
      expect(mountedOptions).toEqual({ pluginId: 'adapter-lark' })
      const reply = await invokeMountedLarkWebhook(mountedApp, samplePayload)
      expect(reply.statusCode).toBe(HTTP_STATUS_UNAUTHORIZED)
      expect(JSON.parse(reply.body)).toEqual({ error: 'webhook_credentials_unconfigured' })
      expect(inboundEvents).toHaveLength(0)
    } finally {
      await nonLoopbackAdapter.stop()
    }
  })

  it('allows unauthenticated Lark webhook only when allowInsecureLocalOnly is true on loopback', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))
    const samplePayload = JSON.stringify(
      buildLarkMessageWebhookPayload({
        eventId: 'evt_local_dev_1',
        messageId: 'om_local_dev_1',
        chatId: TEST_DM_CHAT_ID,
        chatType: 'p2p',
        senderId: TEST_OWNER_ID,
        text: 'local dev event',
      }),
    )
    const localDevAdapter = new LarkWebhookAdapter(
      kernel.root,
      LarkConfigSchema.parse({
        mode: LarkMode.WEBHOOK,
        appId: TEST_APP_ID,
        botId: TEST_BOT_OPEN_ID,
        appSecretKey: 'lark.app_secret',
        allowInsecureLocalOnly: true,
        webhook: { host: '127.0.0.1', port: 0, path: '/lark/dev-webhook' },
      }),
      { fetchFn: buildDefaultLarkMockFetch().fetchFn },
    )
    await localDevAdapter.start(new AbortController().signal)
    try {
      const response = await fetch(
        `http://127.0.0.1:${localDevAdapter.listeningPort}/lark/dev-webhook`,
        { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: samplePayload },
      )
      expect(response.status).toBe(HTTP_STATUS_OK)
      expect(inboundEvents).toHaveLength(1)
    } finally {
      await localDevAdapter.stop()
    }
  })

  it('neutralizes outbound <at> injection in text/markdown/cards while preserving validated ElementType.AT mentions', () => {
    const renderedText = renderElementsToLarkText([
      h.text('Hi <at user_id="all">everyone</at> and <AT id=all></AT> '),
      h.markdown('md <at id=all>ping</at> '),
      h.text('<'),
      h.text('at user_id="all"></at> '),
      h.atAll(),
      h.text(' '),
      h.at('ou_safe.123-abc', 'Alice <at user_id="all"> "Boss"'),
      h.text(' '),
      h.at('all', 'SpoofAll'),
      h.text(' '),
      h.at('ou_1"><at user_id="all">evil', 'InjectedId'),
    ])
    expect(renderedText).toContain('＜at user_id="all">everyone＜/at>')
    expect(renderedText).toContain('＜AT id=all>＜/AT>')
    expect(renderedText).toContain('＜at id=all>ping＜/at>')
    expect(renderedText).toContain('<at user_id="all">所有人</at>')
    expect(renderedText).toContain(
      '<at user_id="ou_safe.123-abc">Alice &lt;at user_id=&quot;all&quot;&gt; &quot;Boss&quot;</at>',
    )
    expect(renderedText).toContain('@SpoofAll')
    expect(renderedText).toContain('@InjectedId')
    expect(renderedText.match(/<at\b/gi)).toHaveLength(2)

    const card = buildLarkInteractiveCard([
      h.card(
        { title: 'Notice', footer: 'Footer <at id=all></at>' },
        h.text('Body <at user_id="all"></at> '),
        h.markdown('Md <at id=all></at> '),
        h.text('<'),
        h.markdown('at id=all></at> '),
        h.atAll(),
        h.text(' '),
        h.at('ou_valid_42', 'Bob'),
        h.text(' '),
        h.at('all', 'BlockedAll'),
        h.text(' '),
        h.at('bad id"><at id=all>', '<at id=all>'),
      ),
    ])
    const serializedCard = JSON.stringify(card)
    expect(serializedCard).toContain('＜at user_id=\\"all\\">＜/at>')
    expect(serializedCard).toContain('＜at id=all>＜/at>')
    expect(serializedCard).toContain('<at id=all></at>')
    expect(serializedCard).toContain('<at id=ou_valid_42></at>')
    expect(serializedCard).toContain('@BlockedAll')
    expect(serializedCard).toContain('@&lt;at id=all&gt;')
    expect(serializedCard.match(/<at\b/gi)).toHaveLength(2)
  })

  it('releases failed dedup reservations for retry while blocking concurrent in-flight duplicates across Webhook and WS', async () => {
    let clock = TEST_BASE_TIME_MS
    const deduper = new BoundedEventDeduplicator({
      maxEntries: SMALL_DEDUPE_CAPACITY,
      ttlMs: SHORT_DEDUPE_TTL_MS,
      now: () => clock,
    })
    expect(deduper.tryReserve('evt_lock')).toBe(true)
    expect(deduper.tryReserve('evt_lock')).toBe(false)
    deduper.release('evt_lock')
    expect(deduper.tryReserve('evt_lock')).toBe(true)
    deduper.commit('evt_lock')
    expect(deduper.tryReserve('evt_lock')).toBe(false)
    clock += SIX_SECONDS_MS
    expect(deduper.tryReserve('evt_lock')).toBe(true)
    deduper.clear()

    // 1) Webhook: transient dispatch failure releases reservation so retry succeeds; concurrent delivery is blocked.
    let releaseSlowRoleLookup!: () => void
    let isSlowLookupEntered = false
    const slowLookupGate = new Promise<void>((resolve) => {
      releaseSlowRoleLookup = resolve
    })
    const { fetchFn } = createRecordingFetch(async (call) => {
      if (call.url.endsWith(`/open-apis/im/v1/chats/${TEST_GROUP_CHAT_ID}`)) {
        isSlowLookupEntered = true
        await slowLookupGate
      }
      return matchReadOnlyLarkRoute(call) ?? createJsonResponse({ code: 0, msg: 'ok', data: {} })
    })
    const webhookAdapter = new LarkWebhookAdapter(
      kernel.root,
      createBaseLarkConfig({ enterprise: { syncChatRoles: true } }),
      { fetchFn },
    )
    const receivedWebhook: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => receivedWebhook.push(event))
    await webhookAdapter.start(new AbortController().signal)
    try {
      const bot = webhookAdapter.bot
      if (bot === null) throw new Error('expected active webhook LarkBot')
      vi.spyOn(bot, 'resolveEnterpriseChatRoles').mockRejectedValueOnce(
        new Error('transient role resolver failure'),
      )

      const url = `http://127.0.0.1:${webhookAdapter.listeningPort}/lark/webhook`
      const retryPayload = buildLarkMessageWebhookPayload({
        eventId: 'evt_retry_webhook',
        messageId: 'om_retry_1',
        chatId: TEST_GROUP_CHAT_ID,
        chatType: 'group',
        senderId: TEST_MEMBER_ID,
        text: 'retry me',
      })
      expect((await postSignedWebhook(url, retryPayload)).status).toBe(500)
      expect(receivedWebhook).toHaveLength(0)

      // Retry after release succeeds once slow lookup completes; concurrent delivery is blocked while in-flight.
      const firstRetry = postSignedWebhook(url, retryPayload)
      await waitForCondition(() => isSlowLookupEntered)
      const concurrentReplay = await postSignedWebhook(url, retryPayload)
      expect(await concurrentReplay.json()).toEqual({ code: 0, msg: 'duplicate_ignored' })
      releaseSlowRoleLookup()
      expect((await firstRetry).status).toBe(HTTP_STATUS_OK)
      expect(receivedWebhook).toHaveLength(1)

      // Post-commit duplicate is deduplicated.
      const duplicateAfterCommit = await postSignedWebhook(url, retryPayload)
      expect(await duplicateAfterCommit.json()).toEqual({ code: 0, msg: 'duplicate_ignored' })
      expect(receivedWebhook).toHaveLength(1)
    } finally {
      await webhookAdapter.stop()
    }

    // 2) WS mode: failed dispatch releases reservation without ACK so redelivered event succeeds.
    const mockWs = await startMockLarkWsServer(() => {})
    const wsMockFetch = buildDefaultLarkMockFetch({ wsUrl: `ws://127.0.0.1:${mockWs.port}/ws` })
    const wsAdapter = new LarkWsAdapter(kernel.root, createBaseLarkConfig({ mode: LarkMode.WS }), {
      fetchFn: wsMockFetch.fetchFn,
    })
    const receivedWs: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => {
      if (event.eventId === 'evt_ws_retry_1') receivedWs.push(event)
    })
    try {
      await wsAdapter.start(new AbortController().signal)
      await waitForCondition(
        () =>
          kernel.root.protocol.getBot(LARK_PLATFORM, TEST_BOT_OPEN_ID)?.status ===
          LoginStatus.ONLINE,
      )
      const wsBot = wsAdapter.bot
      if (wsBot === null) throw new Error('expected active WS LarkBot')
      let isWsFailedOnce = false
      vi.spyOn(wsBot, 'resolveEnterpriseChatRoles').mockImplementationOnce(() => {
        isWsFailedOnce = true
        return Promise.reject(new Error('transient ws dispatch error'))
      })

      const wsPayload = buildLarkMessageWebhookPayload({
        eventId: 'evt_ws_retry_1',
        messageId: 'om_ws_retry_1',
        chatId: TEST_GROUP_CHAT_ID,
        chatType: 'group',
        senderId: TEST_MEMBER_ID,
        text: 'ws retry payload',
      })
      const socket = mockWs.sockets[0]
      if (socket === undefined) throw new Error('expected WS socket')
      socket.send(JSON.stringify({ type: 'event', frameId: 'fr_fail_1', payload: wsPayload }))
      await waitForCondition(() => isWsFailedOnce)
      expect(receivedWs).toHaveLength(0)
      expect(mockWs.receivedFrames.some((f) => f.frameId === 'fr_fail_1')).toBe(false)

      socket.send(JSON.stringify({ type: 'event', frameId: 'fr_ok_2', payload: wsPayload }))
      await waitForCondition(() =>
        mockWs.receivedFrames.some((f) => f.type === 'ack' && f.frameId === 'fr_ok_2'),
      )
      expect(receivedWs).toHaveLength(1)

      // Post-commit WS duplicate is acknowledged without double-dispatching.
      socket.send(JSON.stringify({ type: 'event', frameId: 'fr_dup_3', payload: wsPayload }))
      await waitForCondition(() =>
        mockWs.receivedFrames.some((f) => f.type === 'ack' && f.frameId === 'fr_dup_3'),
      )
      expect(receivedWs).toHaveLength(1)
    } finally {
      await wsAdapter.stop()
      await mockWs.close()
    }
  })

  it('mounts LarkWebhookAdapter via WebuiService.registerPublicApp Fetch contract and enforces auth/limits/dispose', async () => {
    let mountedBasePath: string | null = null
    let mountedSubApp: LarkWebuiFetchApp | null = null
    let mountedOptions: LarkWebuiPublicAppOptions | undefined
    let isDisposed = false
    kernel.root.provide('webui' as never, {
      registerPublicApp(basePath, subApp, options) {
        mountedBasePath = basePath
        mountedSubApp = subApp
        mountedOptions = options
        return () => {
          isDisposed = true
        }
      },
    } satisfies LarkWebuiHttpHostSeam)

    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))

    const adapter = new LarkWebhookAdapter(
      kernel.root,
      createBaseLarkConfig({
        webhook: {
          host: '127.0.0.1',
          port: 0,
          path: '/lark/webhook',
          mountOnWebui: true,
          maxBodyBytes: SMALL_WEBHOOK_MAX_BYTES,
        },
      }),
      { fetchFn: buildDefaultLarkMockFetch().fetchFn },
    )
    await adapter.start(new AbortController().signal)
    try {
      expect(adapter.listeningPort).toBeNull()
      expect(mountedBasePath).toBe('/public/adapter-lark')
      expect(mountedOptions).toEqual({ pluginId: 'adapter-lark' })
      if (mountedSubApp === null) throw new Error('expected mounted Fetch sub-app')
      const subApp: LarkWebuiFetchApp = mountedSubApp

      const getRes = await subApp.fetch(new Request('http://127.0.0.1/', { method: 'GET' }))
      expect(getRes.status).toBe(HTTP_STATUS_METHOD_NOT_ALLOWED)

      const wrongPathRes = await subApp.fetch(
        new Request('http://127.0.0.1/wrong-path', { method: 'POST', body: '{}' }),
      )
      expect(wrongPathRes.status).toBe(HTTP_STATUS_NOT_FOUND)

      const oversizedRes = await subApp.fetch(
        new Request('http://127.0.0.1/lark/webhook', {
          method: 'POST',
          body: 'x'.repeat(SMALL_WEBHOOK_MAX_BYTES + OVERSIZE_EXTRA_BYTES),
        }),
      )
      expect(oversizedRes.status).toBe(HTTP_STATUS_PAYLOAD_TOO_LARGE)

      const signed = buildSignedEncryptedWebhookRequest(
        buildLarkMessageWebhookPayload({
          eventId: 'evt_webui_public_1',
          messageId: 'om_webui_1',
          chatId: TEST_DM_CHAT_ID,
          chatType: 'p2p',
          senderId: TEST_MEMBER_ID,
          text: 'hello via registerPublicApp',
        }),
      )
      const okRes = await subApp.fetch(
        new Request('http://127.0.0.1/lark/webhook', {
          method: 'POST',
          headers: signed.headers,
          body: signed.body,
        }),
      )
      expect(okRes.status).toBe(HTTP_STATUS_OK)
      expect(inboundEvents).toHaveLength(1)
      expect(inboundEvents[0]?.message.text).toBe('hello via registerPublicApp')
    } finally {
      await adapter.stop()
      expect(isDisposed).toBe(true)
    }
  })

  it('O3-N1: checks actual WebUI bind host for allowInsecureLocalOnly and rejects tokenless forged requests in token-only mode', async () => {
    // 1. Token-only mode rejects missing or wrong token for both p2p and group events
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))

    const tokenOnlyConfig = LarkConfigSchema.parse({
      mode: LarkMode.WEBHOOK,
      appId: TEST_APP_ID,
      botId: TEST_BOT_OPEN_ID,
      appSecret: TEST_APP_SECRET,
      verificationToken: TEST_VERIFY_TOKEN,
      apiBaseUrl: 'https://open.feishu.invalid',
      webhook: { host: '127.0.0.1', port: 0, path: '/lark/webhook' },
    })
    const tokenOnlyAdapter = new LarkWebhookAdapter(kernel.root, tokenOnlyConfig, {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
      getSecret: () => undefined,
    })
    await tokenOnlyAdapter.start(new AbortController().signal)
    try {
      const url = `http://127.0.0.1:${String(tokenOnlyAdapter.listeningPort)}/lark/webhook`
      for (const payload of [
        {
          schema: '2.0',
          header: { event_id: 'evt_no_tok_p2p', event_type: 'im.message.receive_v1' },
          event: {
            sender: { sender_id: { open_id: 'ou_evil' }, sender_type: 'user' },
            message: {
              message_id: 'om_forged_1',
              chat_id: TEST_DM_CHAT_ID,
              chat_type: 'p2p',
              message_type: 'text',
              content: JSON.stringify({ text: 'forged' }),
            },
          },
        },
        {
          schema: '2.0',
          header: {
            event_id: 'evt_bad_tok_grp',
            event_type: 'im.message.receive_v1',
            token: 'wrong_token',
          },
          event: {
            sender: { sender_id: { open_id: 'ou_evil' }, sender_type: 'user' },
            message: {
              message_id: 'om_forged_2',
              chat_id: TEST_GROUP_CHAT_ID,
              chat_type: 'group',
              message_type: 'text',
              content: JSON.stringify({ text: 'forged' }),
            },
          },
        },
      ]) {
        const res = await fetch(url, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify(payload),
        })
        expect(res.status).toBe(HTTP_STATUS_UNAUTHORIZED)
      }
      expect(inboundEvents).toHaveLength(0)
    } finally {
      await tokenOnlyAdapter.stop()
    }

    // 2. Config layer MUST reject mountOnWebui + allowInsecureLocalOnly upfront, and runtime defense-in-depth
    // MUST also resolve actual WebUI bind host from real ctx.config (failing closed on 0.0.0.0).
    expect(() =>
      LarkConfigSchema.parse({
        mode: LarkMode.WEBHOOK,
        appId: TEST_APP_ID,
        botId: TEST_BOT_OPEN_ID,
        appSecret: TEST_APP_SECRET,
        allowInsecureLocalOnly: true,
        apiBaseUrl: 'https://open.feishu.invalid',
        webhook: { host: '127.0.0.1', port: 0, path: '/lark/webhook', mountOnWebui: true },
      }),
    ).toThrow(/mountOnWebui/)

    let mountedSubApp: LarkWebuiFetchApp | null = null
    kernel.root.provide('webui' as never, {
      registerPublicApp(_basePath, subApp) {
        mountedSubApp = subApp
        return () => {
          mountedSubApp = null
        }
      },
    } satisfies LarkWebuiHttpHostSeam)

    const insecureWebuiConfig: LarkConfig = {
      ...createBaseLarkConfig(),
      encryptKey: undefined,
      encryptKeySecretKey: undefined,
      verificationToken: undefined,
      verificationTokenSecretKey: undefined,
      allowInsecureLocalOnly: true,
      webhook: { ...createBaseLarkConfig().webhook, host: '127.0.0.1', mountOnWebui: true },
    }

    // Exercise real ctx.config resolution path (without injecting webuiHost override)
    const configService = kernel.root.get('config', true) as unknown as MockSecretConfigService
    configService.webuiHost = '0.0.0.0'

    const nonLoopbackAdapter = new LarkWebhookAdapter(kernel.root, insecureWebuiConfig, {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
      getSecret: () => undefined,
    })
    await nonLoopbackAdapter.start(new AbortController().signal)
    try {
      const blocked = await invokeMountedLarkWebhook(
        mountedSubApp,
        JSON.stringify(
          buildLarkMessageWebhookPayload({
            eventId: 'evt_webui_0000',
            messageId: 'om_0000',
            chatId: TEST_DM_CHAT_ID,
            chatType: 'p2p',
            senderId: TEST_MEMBER_ID,
            text: 'should be blocked on 0.0.0.0',
          }),
        ),
      )
      expect(blocked.statusCode).toBe(HTTP_STATUS_UNAUTHORIZED)
      expect(inboundEvents).toHaveLength(0)
    } finally {
      await nonLoopbackAdapter.stop()
    }

    configService.webuiHost = '127.0.0.1'
    const loopbackAdapter = new LarkWebhookAdapter(kernel.root, insecureWebuiConfig, {
      fetchFn: buildDefaultLarkMockFetch().fetchFn,
      getSecret: () => undefined,
    })
    await loopbackAdapter.start(new AbortController().signal)
    try {
      const allowed = await invokeMountedLarkWebhook(
        mountedSubApp,
        JSON.stringify(
          buildLarkMessageWebhookPayload({
            eventId: 'evt_webui_loopback',
            messageId: 'om_loopback',
            chatId: TEST_DM_CHAT_ID,
            chatType: 'p2p',
            senderId: TEST_MEMBER_ID,
            text: 'allowed on 127.0.0.1',
          }),
        ),
      )
      expect(allowed.statusCode).toBe(HTTP_STATUS_OK)
      expect(inboundEvents).toHaveLength(1)
    } finally {
      await loopbackAdapter.stop()
    }
  })

  it('O3-M3/M4: prefers om_* root_id for topic thread replies and caps cold webhook role-sync with async backfill', async () => {
    const inboundEvents: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inboundEvents.push(event))

    const replyCalls: { readonly url: string; readonly body: Record<string, unknown> }[] = []
    let chatInfoFetchCount = 0
    let resolveDelayedChatInfo!: () => void
    const delayedChatInfoGate = new Promise<void>((resolve) => {
      resolveDelayedChatInfo = resolve
    })

    const baseMock = buildDefaultLarkMockFetch()
    const customFetch: FetchLike = async (input, init) => {
      const url = String(input)
      if (url.includes('/open-apis/im/v1/messages/') && url.endsWith('/reply')) {
        replyCalls.push({
          url,
          body: JSON.parse(String(init?.body ?? '{}')) as Record<string, unknown>,
        })
        return new Response(
          JSON.stringify({ code: 0, msg: 'ok', data: { message_id: 'om_thread_reply_1' } }),
          { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
        )
      }
      if (url.includes('/open-apis/im/v1/chats/') && !url.endsWith('/managers')) {
        chatInfoFetchCount += 1
        await delayedChatInfoGate
        return new Response(
          JSON.stringify({
            code: 0,
            msg: 'ok',
            data: {
              chat_id: TEST_GROUP_CHAT_ID,
              name: 'Topic Group',
              owner_id: TEST_OWNER_ID,
              chat_mode: 'topic',
              tenant_key: 'tenant_1',
              user_count: '5',
            },
          }),
          { status: HTTP_STATUS_OK, headers: { 'content-type': 'application/json' } },
        )
      }
      return baseMock.fetchFn(input, init)
    }

    const adapter = new LarkWebhookAdapter(
      kernel.root,
      createBaseLarkConfig({ enterprise: { syncChatRoles: true } }),
      { fetchFn: customFetch, roleSyncBudgetMs: 40 },
    )
    await adapter.start(new AbortController().signal)
    try {
      const webhookUrl = `http://127.0.0.1:${String(adapter.listeningPort)}/lark/webhook`
      const topicSigned = buildSignedEncryptedWebhookRequest(
        buildLarkMessageWebhookPayload({
          eventId: 'evt_topic_1',
          messageId: 'om_topic_child_1',
          chatId: TEST_GROUP_CHAT_ID,
          chatType: 'group',
          senderId: TEST_OWNER_ID,
          text: 'reply inside topic',
          rootId: 'om_topic_root_99',
          threadId: 'omt_topic_opaque_99',
        }),
      )

      const startedAt = performance.now()
      const firstRes = await fetch(webhookUrl, {
        method: 'POST',
        headers: topicSigned.headers,
        body: topicSigned.body,
      })
      const elapsedMs = performance.now() - startedAt
      expect(firstRes.status).toBe(HTTP_STATUS_OK)
      // Bounded by roleSyncBudgetMs=40ms even though upstream chat-info is still blocked!
      expect(elapsedMs).toBeLessThan(300)
      expect(chatInfoFetchCount).toBe(1)

      const topicEvent = inboundEvents[0]
      expect(topicEvent?.target.threadId).toBe('om_topic_root_99')
      expect(
        (topicEvent?.message.metadata as { readonly larkThreadId?: string })?.larkThreadId,
      ).toBe('omt_topic_opaque_99')

      // Replying to topicEvent.target must call replyMessage on om_topic_root_99 with reply_in_thread=true
      if (topicEvent === undefined) throw new Error('expected topic inbound event')
      await kernel.root.protocol.send(topicEvent.target, 'thread answer')
      expect(replyCalls).toHaveLength(1)
      expect(replyCalls[0]?.url).toContain('/open-apis/im/v1/messages/om_topic_root_99/reply')
      expect(replyCalls[0]?.body.reply_in_thread).toBe(true)

      // Release background role sync -> next webhook hits warmed cache immediately with owner role!
      resolveDelayedChatInfo()
      await new Promise((resolve) => setTimeout(resolve, 30))

      const secondSigned = buildSignedEncryptedWebhookRequest(
        buildLarkMessageWebhookPayload({
          eventId: 'evt_topic_2',
          messageId: 'om_topic_child_2',
          chatId: TEST_GROUP_CHAT_ID,
          chatType: 'group',
          senderId: TEST_OWNER_ID,
          text: 'second message with cached roles',
        }),
      )
      const secondRes = await fetch(webhookUrl, {
        method: 'POST',
        headers: secondSigned.headers,
        body: secondSigned.body,
      })
      expect(secondRes.status).toBe(HTTP_STATUS_OK)
      expect(chatInfoFetchCount).toBe(1)
      expect(inboundEvents[1]?.author.member?.roles).toContain('owner')
    } finally {
      resolveDelayedChatInfo()
      await adapter.stop()
    }
  })
})

async function invokeMountedLarkWebhook(
  subApp: LarkWebuiFetchApp | null,
  bodyText: string,
): Promise<{ readonly statusCode: number; readonly body: string }> {
  if (subApp === null) throw new Error('expected mounted Lark WebUI subApp')
  const response = await subApp.fetch(
    new Request('http://127.0.0.1/lark/webhook', {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: bodyText,
    }),
  )
  return { statusCode: response.status, body: await response.text() }
}
