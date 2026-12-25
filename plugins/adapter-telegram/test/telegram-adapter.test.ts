import { request as httpRequest } from 'node:http'
import { createKernel, ElysiaError, type KernelHandle, RootChildGroup } from '@elysia-ai/kernel'
import {
  type ChannelTarget,
  h,
  type InboundMessageEvent,
  type InteractionEvent,
  InteractionKind,
  LoginStatus,
  type MessageUpdatedEvent,
  ProtocolErrorCode,
  ProtocolService,
} from '@elysia-ai/protocol'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'
import {
  buildTelegramMessageKey,
  createTelegramAdapter,
  DEFAULT_CALLBACK_ANSWER_FALLBACK_DELAY_MS,
  escapeTelegramHtml,
  filterTelegramCommands,
  renderMarkdownToTelegramHtml,
  splitTelegramText,
  TELEGRAM_CAPABILITIES,
  TELEGRAM_MAX_TEXT_LENGTH,
  TELEGRAM_PLATFORM,
  TELEGRAM_PLUGIN_ID,
  TELEGRAM_WEBUI_PUBLIC_BASE_PATH,
  type TelegramBot,
  TelegramCommandSkipReason,
  TelegramConfigSchema,
  TelegramEditThrottler,
  TelegramMode,
  type TelegramPollingAdapter,
  TelegramWebhookAdapter,
  type TelegramWebuiHostSeam,
  type TelegramWebuiPublicApp,
  type TelegramWebuiPublicAppOptions,
  telegramAdapterPlugin,
  verifyTelegramWebhookSecret,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const TEST_BOT_ID = 10001
const TEST_BOT_ID_STR = String(TEST_BOT_ID)
const TEST_BOT_TOKEN = '10001:SUPER_SECRET_BOT_TOKEN_XYZ'
const TEST_ROTATED_TOKEN = '10001:ROTATED_SECRET_BOT_TOKEN_ABC'
const TEST_WEBHOOK_SECRET = 'tg_webhook_secret_token_987654'
const TEST_FORGED_SECRET = 'tg_webhook_secret_token_WRONG!'
const TEST_GROUP_CHAT_ID = -100123456789
const TEST_THREAD_ID = 42
const TEST_DIRECT_USER_ID = 55001
const TEST_THIRD_PARTY_BOT_ID = 80002
const TEST_HUMAN_USER_ID = 70001
const CONDITION_POLL_INTERVAL_MS = 5
const CONDITION_TIMEOUT_MS = 2_000
const FAST_BACKOFF_BASE_MS = 20
const FAST_BACKOFF_MAX_MS = 200
const FAST_EDIT_INTERVAL_MS = 50
const FAST_CALLBACK_FALLBACK_DELAY_MS = 40
const ASYNC_APPROVAL_LISTENER_DELAY_MS = 50
const ASYNC_APPROVAL_FALLBACK_DELAY_MS = 140
const POST_FALLBACK_SETTLE_DELAY_MS = 180
const DISPOSE_FALLBACK_SETTLE_DELAY_MS = 90
const LARGE_MESSAGE_LENGTH = 9_000
const RETRY_AFTER_THREE_SEC = 3
const RETRY_AFTER_THREE_MS = 3_000
const RETRY_AFTER_FIVE_SEC = 5
const RETRY_AFTER_FIVE_MS = 5_000
const SMALL_WEBHOOK_LIMIT_BYTES = 1_024
const OVERSIZED_BODY_BYTES = 2_048
const CHUNKED_OVERSIZED_PART_BYTES = 400
const CHUNKED_OVERSIZED_PART_COUNT = 3
const OVERSIZED_CARD_TITLE_LENGTH = 5_000
const LONG_ACTION_ID_LENGTH = 90
const OVERLONG_COMMAND_NAME_LENGTH = 33
const OVERLONG_DESCRIPTION_LENGTH = 260
const BASE_UNIX_TIME = 1_700_000_000
const STREAM_EDIT_MESSAGE_ID = 99
const STREAM_EDIT_MESSAGE_ID_STR = String(STREAM_EDIT_MESSAGE_ID)
const INFLIGHT_EDIT_MESSAGE_ID_STR = '100'
const STALE_ABORT_SETTLE_DELAY_MS = FAST_EDIT_INTERVAL_MS * 2

interface RecordedApiCall {
  readonly url: string
  readonly method: string
  readonly body: Record<string, unknown> | FormData
}

function createJsonResponse(
  payload: unknown,
  status = 200,
  headers?: Record<string, string>,
): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json', ...(headers ?? {}) },
  })
}

function parseApiMethodFromUrl(rawUrl: string): string {
  const pathname = new URL(rawUrl).pathname
  const slashIndex = pathname.lastIndexOf('/')
  return slashIndex >= 0 ? pathname.slice(slashIndex + 1) : pathname
}

function createRecordedFetch(
  handler: (call: RecordedApiCall, init?: RequestInit) => Promise<Response> | Response,
): {
  readonly calls: RecordedApiCall[]
  readonly fetchFn: (input: URL | string, init?: RequestInit) => Promise<Response>
} {
  const calls: RecordedApiCall[] = []
  const fetchFn = async (input: URL | string, init?: RequestInit): Promise<Response> => {
    const url = typeof input === 'string' ? input : input.toString()
    const method = parseApiMethodFromUrl(url)
    const rawBody = init?.body
    const body =
      rawBody instanceof FormData
        ? rawBody
        : typeof rawBody === 'string' && rawBody.length > 0
          ? (JSON.parse(rawBody) as Record<string, unknown>)
          : {}
    const call: RecordedApiCall = { url, method, body }
    calls.push(call)
    return handler(call, init)
  }
  return { calls, fetchFn }
}

function waitForCondition(
  predicate: () => boolean,
  timeoutMs = CONDITION_TIMEOUT_MS,
): Promise<void> {
  return new Promise((resolve, reject) => {
    const deadline = Date.now() + timeoutMs
    const check = (): void => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() >= deadline) {
        reject(new Error(`Condition timed out after ${timeoutMs}ms`))
        return
      }
      setTimeout(check, CONDITION_POLL_INTERVAL_MS)
    }
    check()
  })
}

function sendChunkedHttpPost(
  port: number,
  path: string,
  headers: Readonly<Record<string, string>>,
  chunks: readonly string[],
): Promise<number> {
  return new Promise<number>((resolve, reject) => {
    const req = httpRequest(
      {
        hostname: '127.0.0.1',
        port,
        path,
        method: 'POST',
        headers: { ...headers, 'transfer-encoding': 'chunked' },
      },
      (res) => {
        res.resume()
        resolve(res.statusCode ?? 0)
      },
    )
    req.on('error', reject)
    for (const chunk of chunks) {
      req.write(chunk)
    }
    req.end()
  })
}

function createGetMeResponse(): Response {
  return createJsonResponse({
    ok: true,
    result: {
      id: TEST_BOT_ID,
      is_bot: true,
      first_name: 'Elysia',
      username: 'elysia_test_bot',
    },
  })
}

function delayMs(durationMs: number): Promise<void> {
  return new Promise((resolve) => {
    setTimeout(resolve, durationMs)
  })
}

interface MountedPublicAppEntry {
  readonly basePath: string
  readonly subApp: TelegramWebuiPublicApp
  readonly options: TelegramWebuiPublicAppOptions | undefined
}

/**
 * Minimal test harness matching `@elysia-ai/webui`'s `WebuiService.registerPublicApp`
 * path validation, admin-credential stripping, and prefix-rewritten `subApp.fetch` dispatch.
 */
function createWebuiPublicAppHost(): {
  readonly host: TelegramWebuiHostSeam
  readonly getMounted: () => MountedPublicAppEntry | null
  readonly dispatch: (
    rawPath: string,
    init?: RequestInit & { duplex?: 'half' },
  ) => Promise<Response>
} {
  let mounted: MountedPublicAppEntry | null = null

  const host: TelegramWebuiHostSeam = {
    registerPublicApp(basePath, subApp, options) {
      const expectedPrefix = `/public/${options?.pluginId ?? ''}`
      if (
        options?.pluginId === undefined ||
        (basePath !== expectedPrefix && !basePath.startsWith(`${expectedPrefix}/`))
      ) {
        throw new Error(`Forbidden public app path "${basePath}" for plugin "${options?.pluginId}"`)
      }
      const entry: MountedPublicAppEntry = { basePath, subApp, options }
      mounted = entry
      return () => {
        if (mounted === entry) mounted = null
      }
    },
  }

  const dispatch = async (
    rawPath: string,
    init: RequestInit & { duplex?: 'half' } = {},
  ): Promise<Response> => {
    if (mounted === null) {
      return new Response('Not Found', { status: 404 })
    }
    const incomingUrl = new URL(rawPath, 'http://127.0.0.1:8080')
    const { basePath, subApp } = mounted
    const isMatched =
      incomingUrl.pathname === basePath || incomingUrl.pathname.startsWith(`${basePath}/`)
    if (!isMatched) {
      return new Response('Not Found', { status: 404 })
    }

    const remainder = incomingUrl.pathname.slice(basePath.length)
    incomingUrl.pathname =
      remainder.length === 0 ? '/' : remainder.startsWith('/') ? remainder : `/${remainder}`

    const sanitizedHeaders = new Headers(init.headers)
    sanitizedHeaders.delete('authorization')
    const rawCookie = sanitizedHeaders.get('cookie')
    if (rawCookie !== null) {
      const filteredCookie = rawCookie
        .split(';')
        .map((part) => part.trim())
        .filter((part) => !part.startsWith('elysia_session='))
        .join('; ')
      if (filteredCookie.length > 0) {
        sanitizedHeaders.set('cookie', filteredCookie)
      } else {
        sanitizedHeaders.delete('cookie')
      }
    }

    const requestInit: RequestInit & { duplex?: 'half' } = {
      method: init.method ?? 'GET',
      headers: sanitizedHeaders,
    }
    if (init.body !== undefined) {
      requestInit.body = init.body
      if (init.duplex !== undefined) requestInit.duplex = init.duplex
    }
    return subApp.fetch(new Request(incomingUrl.toString(), requestInit))
  }

  return {
    host,
    getMounted: () => mounted,
    dispatch,
  }
}

describe('Telegram Bot API adapter (@elysia-ai/plugin-adapter-telegram)', () => {
  let kernel: KernelHandle

  beforeEach(async () => {
    kernel = createKernel({ rootDir: process.cwd(), logDestination: SILENT_LOG_DESTINATION })
    await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
  })

  afterEach(async () => {
    await kernel.shutdown()
  })

  it('polls getUpdates with monotonic offset, handles backoff recovery, forum threads, author.isSelf vs user.isBot, and AbortSignal exit', async () => {
    const inboundMessages: InboundMessageEvent[] = []
    const editedMessages: MessageUpdatedEvent[] = []
    const sleepDelays: number[] = []
    let pollCount = 0

    kernel.root.on('protocol/message', (event) => inboundMessages.push(event))
    kernel.root.on('protocol/message-updated', (event) => editedMessages.push(event))

    const { calls, fetchFn } = createRecordedFetch((call, init) => {
      if (call.method === 'getMe') return createGetMeResponse()
      if (call.method !== 'getUpdates') {
        return createJsonResponse({ ok: true, result: true })
      }
      pollCount += 1
      if (pollCount === 1) {
        return createJsonResponse({
          ok: true,
          result: [
            {
              update_id: 100,
              message: {
                message_id: 11,
                message_thread_id: TEST_THREAD_ID,
                date: BASE_UNIX_TIME,
                from: {
                  id: TEST_HUMAN_USER_ID,
                  is_bot: false,
                  first_name: 'Alice',
                  username: 'alice',
                },
                chat: {
                  id: TEST_GROUP_CHAT_ID,
                  type: 'supergroup',
                  title: 'Forum Group',
                  is_forum: true,
                },
                text: 'hello topic',
              },
            },
            {
              update_id: 101,
              message: {
                message_id: 12,
                date: BASE_UNIX_TIME + 1,
                from: { id: TEST_THIRD_PARTY_BOT_ID, is_bot: true, first_name: 'OtherBot' },
                chat: { id: TEST_GROUP_CHAT_ID, type: 'supergroup', title: 'Forum Group' },
                text: 'from third-party bot',
              },
            },
            {
              update_id: 102,
              message: {
                message_id: 13,
                date: BASE_UNIX_TIME + 2,
                from: {
                  id: TEST_BOT_ID,
                  is_bot: true,
                  first_name: 'Elysia',
                  username: 'elysia_test_bot',
                },
                chat: { id: TEST_DIRECT_USER_ID, type: 'private', first_name: 'Bob' },
                text: 'self echo check',
              },
            },
          ],
        })
      }
      if (pollCount === 2) {
        return createJsonResponse(
          { ok: false, error_code: 500, description: 'temporary outage' },
          500,
        )
      }
      if (pollCount === 3) {
        return createJsonResponse({
          ok: true,
          result: [
            {
              // Duplicate stale update_id MUST be ignored without regressing offset.
              update_id: 102,
              message: {
                message_id: 13,
                date: BASE_UNIX_TIME + 2,
                from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Alice' },
                chat: { id: TEST_DIRECT_USER_ID, type: 'private' },
                text: 'duplicate stale update',
              },
            },
            {
              update_id: 103,
              edited_message: {
                message_id: 11,
                message_thread_id: TEST_THREAD_ID,
                date: BASE_UNIX_TIME,
                edit_date: BASE_UNIX_TIME + 10,
                from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Alice' },
                chat: { id: TEST_GROUP_CHAT_ID, type: 'supergroup', title: 'Forum Group' },
                text: 'edited topic message',
              },
            },
          ],
        })
      }
      return new Promise<Response>((_resolve, reject) => {
        init?.signal?.addEventListener(
          'abort',
          () => reject(new DOMException('Aborted', 'AbortError')),
          { once: true },
        )
      })
    })

    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.POLLING,
      botToken: TEST_BOT_TOKEN,
      polling: {
        timeoutSec: 1,
        backoffBaseMs: FAST_BACKOFF_BASE_MS,
        backoffMaxMs: FAST_BACKOFF_MAX_MS,
      },
    })
    const adapter = createTelegramAdapter(kernel.root, config, {
      fetchFn,
      sleepFn: async (delayMs) => {
        sleepDelays.push(delayMs)
      },
    }) as TelegramPollingAdapter

    const controller = new AbortController()
    await adapter.start(controller.signal)
    await waitForCondition(() => editedMessages.length === 1 && pollCount >= 4)

    expect(adapter.currentOffset).toBe(104)
    expect(sleepDelays).toEqual([FAST_BACKOFF_BASE_MS])

    const pollOffsets = calls
      .filter((entry) => entry.method === 'getUpdates')
      .map((entry) => (entry.body as Record<string, unknown>).offset)
    expect(pollOffsets.slice(0, 4)).toEqual([undefined, 103, 103, 104])

    // Verify 3 inbound messages (stale duplicate update_id=102 skipped) and strict isSelf vs isBot.
    expect(inboundMessages).toHaveLength(3)
    expect(inboundMessages[0]?.target).toEqual({
      platform: TELEGRAM_PLATFORM,
      botId: TEST_BOT_ID_STR,
      channelId: String(TEST_GROUP_CHAT_ID),
      guildId: String(TEST_GROUP_CHAT_ID),
      threadId: String(TEST_THREAD_ID),
      isDirect: false,
    })
    expect(inboundMessages[0]?.author.isSelf).toBe(false)
    expect(inboundMessages[0]?.author.user.isBot).toBe(false)

    // Third-party bot: user.isBot === true, author.isSelf === false!
    expect(inboundMessages[1]?.author.user.isBot).toBe(true)
    expect(inboundMessages[1]?.author.isSelf).toBe(false)

    // Self bot in direct chat: author.isSelf === true, user.isBot === true, guildId omitted!
    expect(inboundMessages[2]?.author.isSelf).toBe(true)
    expect(inboundMessages[2]?.author.user.isBot).toBe(true)
    expect(inboundMessages[2]?.target.isDirect).toBe(true)
    expect(inboundMessages[2]?.target.guildId).toBeUndefined()

    expect(editedMessages[0]?.message.text).toBe('edited topic message')
    expect(editedMessages[0]?.target.threadId).toBe(String(TEST_THREAD_ID))

    controller.abort()
    await adapter.stop()
    expect(kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR)).toBeUndefined()
  })

  it('enforces constant-time webhook secret_token auth, body byte limits, dedup, and optional WebUI mount', async () => {
    const received: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => received.push(event))

    expect(verifyTelegramWebhookSecret(TEST_WEBHOOK_SECRET, TEST_WEBHOOK_SECRET)).toBe(true)
    expect(verifyTelegramWebhookSecret(TEST_FORGED_SECRET, TEST_WEBHOOK_SECRET)).toBe(false)
    expect(verifyTelegramWebhookSecret(undefined, TEST_WEBHOOK_SECRET)).toBe(false)
    expect(verifyTelegramWebhookSecret('', TEST_WEBHOOK_SECRET)).toBe(false)

    const { fetchFn } = createRecordedFetch((call) => {
      if (call.method === 'getMe') return createGetMeResponse()
      return createJsonResponse({ ok: true, result: true })
    })

    const secretMap = new Map<string, string>([
      ['telegram.bot_token', TEST_BOT_TOKEN],
      ['telegram.webhook_secret', TEST_WEBHOOK_SECRET],
    ])
    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: `\${secret:telegram.bot_token}`,
      webhook: {
        host: '127.0.0.1',
        port: 0,
        path: '/hooks/telegram',
        secretToken: `\${secret:telegram.webhook_secret}`,
        maxBodyBytes: SMALL_WEBHOOK_LIMIT_BYTES,
      },
    })
    const adapter = new TelegramWebhookAdapter(kernel.root, config, {
      fetchFn,
      getSecret: (key) => secretMap.get(key),
    })

    const controller = new AbortController()
    await adapter.start(controller.signal)
    const port = adapter.listeningPort
    expect(port).not.toBeNull()
    expect(port ?? 0).toBeGreaterThan(0)
    const webhookUrl = `http://127.0.0.1:${port}/hooks/telegram`

    const validUpdatePayload = JSON.stringify({
      update_id: 500,
      message: {
        message_id: 21,
        date: BASE_UNIX_TIME,
        from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Carol' },
        chat: { id: TEST_DIRECT_USER_ID, type: 'private', first_name: 'Carol' },
        text: 'webhook hello',
      },
    })

    // Missing secret token -> 401
    const missingAuthResp = await fetch(webhookUrl, { method: 'POST', body: validUpdatePayload })
    expect(missingAuthResp.status).toBe(401)

    // Forged secret token -> 401
    const forgedAuthResp = await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'x-telegram-bot-api-secret-token': TEST_FORGED_SECRET },
      body: validUpdatePayload,
    })
    expect(forgedAuthResp.status).toBe(401)

    // Wrong route -> 404 & wrong HTTP method -> 405
    const wrongPathResp = await fetch(`http://127.0.0.1:${port}/wrong`, { method: 'POST' })
    expect(wrongPathResp.status).toBe(404)
    const wrongMethodResp = await fetch(webhookUrl, { method: 'GET' })
    expect(wrongMethodResp.status).toBe(405)

    // Oversized body with Content-Length -> 413
    const oversizedResp = await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'x-telegram-bot-api-secret-token': TEST_WEBHOOK_SECRET },
      body: 'x'.repeat(OVERSIZED_BODY_BYTES),
    })
    expect(oversizedResp.status).toBe(413)

    // Oversized Transfer-Encoding: chunked body without Content-Length -> 413 (not ECONNRESET)
    const chunkedParts = Array.from({ length: CHUNKED_OVERSIZED_PART_COUNT }, () =>
      'c'.repeat(CHUNKED_OVERSIZED_PART_BYTES),
    )
    const chunkedStatus = await sendChunkedHttpPost(
      port ?? 0,
      '/hooks/telegram',
      { 'x-telegram-bot-api-secret-token': TEST_WEBHOOK_SECRET },
      chunkedParts,
    )
    expect(chunkedStatus).toBe(413)

    // Malformed JSON -> 400
    const badJsonResp = await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'x-telegram-bot-api-secret-token': TEST_WEBHOOK_SECRET },
      body: '{invalid-json',
    })
    expect(badJsonResp.status).toBe(400)

    // Valid secret token -> 200 & emits message once (duplicate update_id deduplicated)
    const okResp = await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'x-telegram-bot-api-secret-token': TEST_WEBHOOK_SECRET },
      body: validUpdatePayload,
    })
    expect(okResp.status).toBe(200)

    const dupResp = await fetch(webhookUrl, {
      method: 'POST',
      headers: { 'x-telegram-bot-api-secret-token': TEST_WEBHOOK_SECRET },
      body: validUpdatePayload,
    })
    expect(dupResp.status).toBe(200)

    expect(received).toHaveLength(1)
    expect(received[0]?.message.text).toBe('webhook hello')

    await adapter.stop()

    // Verify optional soft-probed WebUI registerPublicApp mount seam (matches real WebuiService)
    const webuiHarness = createWebuiPublicAppHost()
    kernel.root.provide('webui' as never, webuiHarness.host)

    const webuiConfig = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      webhook: {
        path: '/hooks/telegram-webui',
        secretToken: TEST_WEBHOOK_SECRET,
        maxBodyBytes: SMALL_WEBHOOK_LIMIT_BYTES,
        mountOnWebui: true,
      },
    })
    const webuiAdapter = new TelegramWebhookAdapter(kernel.root, webuiConfig, { fetchFn })
    await webuiAdapter.start(new AbortController().signal)
    expect(webuiAdapter.listeningPort).toBeNull()
    expect(webuiHarness.getMounted()?.basePath).toBe(TELEGRAM_WEBUI_PUBLIC_BASE_PATH)
    expect(webuiHarness.getMounted()?.options).toEqual({ pluginId: TELEGRAM_PLUGIN_ID })

    const webuiUpdatePayload = JSON.stringify({
      update_id: 501,
      message: {
        message_id: 22,
        date: BASE_UNIX_TIME,
        from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Dave' },
        chat: { id: TEST_DIRECT_USER_ID, type: 'private' },
        text: 'via webui route',
      },
    })

    // Missing or forged secret token -> 401
    expect(
      (
        await webuiHarness.dispatch(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, {
          method: 'POST',
          body: webuiUpdatePayload,
        })
      ).status,
    ).toBe(401)
    expect(
      (
        await webuiHarness.dispatch(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, {
          method: 'POST',
          headers: { 'X-Telegram-Bot-Api-Secret-Token': TEST_FORGED_SECRET },
          body: webuiUpdatePayload,
        })
      ).status,
    ).toBe(401)

    // Wrong HTTP method -> 405; unknown subpath -> 404
    expect(
      (await webuiHarness.dispatch(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, { method: 'GET' })).status,
    ).toBe(405)
    expect(
      (
        await webuiHarness.dispatch(`${TELEGRAM_WEBUI_PUBLIC_BASE_PATH}/unknown`, {
          method: 'POST',
          headers: { 'X-Telegram-Bot-Api-Secret-Token': TEST_WEBHOOK_SECRET },
          body: webuiUpdatePayload,
        })
      ).status,
    ).toBe(404)

    // Oversized body with Content-Length & streamed body without Content-Length -> 413
    expect(
      (
        await webuiHarness.dispatch(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, {
          method: 'POST',
          headers: {
            'X-Telegram-Bot-Api-Secret-Token': TEST_WEBHOOK_SECRET,
            'Content-Length': String(OVERSIZED_BODY_BYTES),
          },
          body: 'x'.repeat(OVERSIZED_BODY_BYTES),
        })
      ).status,
    ).toBe(413)
    const oversizedStream = new ReadableStream<Uint8Array>({
      start(controller) {
        const encoder = new TextEncoder()
        for (let index = 0; index < CHUNKED_OVERSIZED_PART_COUNT; index += 1) {
          controller.enqueue(encoder.encode('c'.repeat(CHUNKED_OVERSIZED_PART_BYTES)))
        }
        controller.close()
      },
    })
    expect(
      (
        await webuiHarness.dispatch(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, {
          method: 'POST',
          headers: { 'X-Telegram-Bot-Api-Secret-Token': TEST_WEBHOOK_SECRET },
          body: oversizedStream,
          duplex: 'half',
        })
      ).status,
    ).toBe(413)

    // Valid POST to /public/adapter-telegram (with admin credentials stripped by WebUI) -> 200
    const webuiRootResult = await webuiHarness.dispatch(TELEGRAM_WEBUI_PUBLIC_BASE_PATH, {
      method: 'POST',
      headers: {
        Authorization: 'Bearer admin-should-be-stripped',
        Cookie: 'elysia_session=admin-cookie-stripped',
        'X-Telegram-Bot-Api-Secret-Token': TEST_WEBHOOK_SECRET,
      },
      body: webuiUpdatePayload,
    })
    expect(webuiRootResult.status).toBe(200)
    expect(await webuiRootResult.text()).toBe('{"ok":true}')
    expect(received).toHaveLength(2)
    expect(received[1]?.message.text).toBe('via webui route')

    // Valid POST to /public/adapter-telegram/hooks/telegram-webui (configured subpath) -> 200
    const webuiSubpathResult = await webuiHarness.dispatch(
      `${TELEGRAM_WEBUI_PUBLIC_BASE_PATH}/hooks/telegram-webui`,
      {
        method: 'POST',
        headers: { 'X-Telegram-Bot-Api-Secret-Token': TEST_WEBHOOK_SECRET },
        body: JSON.stringify({
          update_id: 502,
          message: {
            message_id: 23,
            date: BASE_UNIX_TIME + 1,
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Eve' },
            chat: { id: TEST_DIRECT_USER_ID, type: 'private' },
            text: 'via webui subpath',
          },
        }),
      },
    )
    expect(webuiSubpathResult.status).toBe(200)
    expect(received).toHaveLength(3)
    expect(received[2]?.message.text).toBe('via webui subpath')

    await webuiAdapter.stop()
    expect(webuiHarness.getMounted()).toBeNull()

    // Fallback to standalone HTTP server when webui service does not expose registerPublicApp
    const fallbackConfig = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      webhook: {
        host: '127.0.0.1',
        port: 0,
        secretToken: TEST_WEBHOOK_SECRET,
        mountOnWebui: true,
      },
    })
    const noWebuiKernel = createKernel({
      rootDir: process.cwd(),
      logDestination: SILENT_LOG_DESTINATION,
    })
    await noWebuiKernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
    try {
      const fallbackAdapter = new TelegramWebhookAdapter(noWebuiKernel.root, fallbackConfig, {
        fetchFn,
      })
      await fallbackAdapter.start(new AbortController().signal)
      expect(fallbackAdapter.listeningPort ?? 0).toBeGreaterThan(0)
      await fallbackAdapter.stop()
    } finally {
      await noWebuiKernel.shutdown()
    }
  })

  it('escapes HTML injection, splits 4096+ text, encodes inline_keyboard buttons, handles callback_query + answerCallbackQuery, and uploads internal media', async () => {
    let nextMessageId = 300
    const { calls, fetchFn } = createRecordedFetch((call) => {
      if (call.method === 'getMe') return createGetMeResponse()
      if (call.method === 'sendMessage' || call.method === 'sendPhoto') {
        nextMessageId += 1
        return createJsonResponse({
          ok: true,
          result: {
            message_id: nextMessageId,
            date: BASE_UNIX_TIME,
            chat: { id: TEST_GROUP_CHAT_ID, type: 'supergroup' },
          },
        })
      }
      return createJsonResponse({ ok: true, result: true })
    })

    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      callbackAnswerFallbackDelayMs: FAST_CALLBACK_FALLBACK_DELAY_MS,
      webhook: {
        host: '127.0.0.1',
        port: 0,
        secretToken: TEST_WEBHOOK_SECRET,
      },
    })
    const adapter = new TelegramWebhookAdapter(kernel.root, config, { fetchFn })
    await adapter.start(new AbortController().signal)

    const bot = kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR) as TelegramBot
    expect(bot.status).toBe(LoginStatus.ONLINE)
    expect(bot.capabilities).toEqual(TELEGRAM_CAPABILITIES)
    expect(bot.features).toEqual(
      expect.arrayContaining([
        'message.create',
        'message.update',
        'message.delete',
        'reaction.create',
        'reaction.delete',
        'interaction.reply',
        'interaction.update',
        'login.get',
      ]),
    )

    const topicTarget: ChannelTarget = {
      platform: TELEGRAM_PLATFORM,
      botId: TEST_BOT_ID_STR,
      channelId: String(TEST_GROUP_CHAT_ID),
      guildId: String(TEST_GROUP_CHAT_ID),
      threadId: String(TEST_THREAD_ID),
      isDirect: false,
    }

    // 1. HTML injection escaping + quote reply_parameters + inline_keyboard buttons + long callback data
    const longActionId = `fusion:approval:approve:${'x'.repeat(LONG_ACTION_ID_LENGTH)}`
    await kernel.root.protocol.send(topicTarget, [
      h.quote('77'),
      h.text('<script>alert("xss")</script> & <b>fake</b>'),
      h.button({ id: longActionId, type: 'action', label: '批准' }),
      h.button({ id: 'fusion:approval:reject:appr_1', type: 'action', label: '拒绝' }),
      h.button({ id: 'docs_link', type: 'link', label: '文档', href: 'https://example.com/docs' }),
    ])

    const sendCall = calls.find((entry) => entry.method === 'sendMessage')
    expect(sendCall).toBeDefined()
    const sendBody = sendCall?.body as Record<string, unknown>
    expect(sendBody.chat_id).toBe(TEST_GROUP_CHAT_ID)
    expect(sendBody.message_thread_id).toBe(TEST_THREAD_ID)
    expect(sendBody.reply_parameters).toEqual({ message_id: 77 })
    expect(sendBody.parse_mode).toBe('HTML')
    expect(sendBody.text).toBe(
      '&lt;script&gt;alert(&quot;xss&quot;)&lt;/script&gt; &amp; &lt;b&gt;fake&lt;/b&gt;',
    )

    const markup = sendBody.reply_markup as {
      inline_keyboard: Array<Array<{ text: string; callback_data?: string; url?: string }>>
    }
    expect(markup.inline_keyboard).toHaveLength(1)
    const firstRow = markup.inline_keyboard[0] ?? []
    expect(firstRow[0]?.text).toBe('批准')
    expect(Buffer.byteLength(firstRow[0]?.callback_data ?? '', 'utf8')).toBeLessThanOrEqual(64)
    expect(firstRow[1]).toEqual({ text: '拒绝', callback_data: 'fusion:approval:reject:appr_1' })
    expect(firstRow[2]).toEqual({ text: '文档', url: 'https://example.com/docs' })

    // 2. Callback query -> protocol/interaction (lossless >64B actionId) + listener replyInteraction
    const interactions: InteractionEvent[] = []
    kernel.root.on('protocol/interaction', (event) => {
      interactions.push(event)
      if (event.interactionId === 'cq_explicit') {
        void bot.replyInteraction(event.interactionId, '审批已通过')
      }
    })

    const encodedLongToken = firstRow[0]?.callback_data ?? ''
    const cbStatus1 = await adapter.handleWebhookPayload(
      Buffer.from(
        JSON.stringify({
          update_id: 600,
          callback_query: {
            id: 'cq_explicit',
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Admin' },
            message: {
              message_id: 301,
              message_thread_id: TEST_THREAD_ID,
              date: BASE_UNIX_TIME,
              chat: { id: TEST_GROUP_CHAT_ID, type: 'supergroup' },
            },
            data: encodedLongToken,
          },
        }),
        'utf8',
      ),
      TEST_WEBHOOK_SECRET,
    )
    expect(cbStatus1).toBe(200)
    expect(interactions[0]?.kind).toBe(InteractionKind.BUTTON)
    expect(interactions[0]?.actionId).toBe(longActionId)
    expect(interactions[0]?.target.threadId).toBe(String(TEST_THREAD_ID))
    expect(interactions[0]?.messageId).toBe('301')

    // 3. Callback query with NO explicit replyInteraction -> automatic timely answerCallbackQuery
    const cbStatus2 = await adapter.handleWebhookPayload(
      Buffer.from(
        JSON.stringify({
          update_id: 601,
          callback_query: {
            id: 'cq_auto',
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Admin' },
            message: {
              message_id: 301,
              date: BASE_UNIX_TIME,
              chat: { id: TEST_GROUP_CHAT_ID, type: 'supergroup' },
            },
            data: 'fusion:approval:reject:appr_1',
          },
        }),
        'utf8',
      ),
      TEST_WEBHOOK_SECRET,
    )
    expect(cbStatus2).toBe(200)

    await waitForCondition(
      () => calls.filter((entry) => entry.method === 'answerCallbackQuery').length === 2,
    )
    const answerCalls = calls.filter((entry) => entry.method === 'answerCallbackQuery')
    expect(answerCalls).toHaveLength(2)
    expect(answerCalls[0]?.body).toEqual({
      callback_query_id: 'cq_explicit',
      text: '审批已通过',
    })
    expect(answerCalls[1]?.body).toEqual({ callback_query_id: 'cq_auto' })

    // 4. 4096-character auto-splitting (plain text + oversized card title)
    const largeText = 'A'.repeat(LARGE_MESSAGE_LENGTH)
    const splitResult = await kernel.root.protocol.send(topicTarget, largeText)
    expect(splitResult.messageIds).toHaveLength(3)
    const largeSendTexts = calls
      .filter((entry) => entry.method === 'sendMessage')
      .slice(1)
      .map((entry) => String((entry.body as Record<string, unknown>).text))
    expect(largeSendTexts.every((chunk) => chunk.length <= TELEGRAM_MAX_TEXT_LENGTH)).toBe(true)
    expect(largeSendTexts.join('')).toBe(largeText)

    const sendCountBeforeCard = calls.filter((entry) => entry.method === 'sendMessage').length
    const cardResult = await kernel.root.protocol.send(
      topicTarget,
      h.card(
        { title: 'T'.repeat(OVERSIZED_CARD_TITLE_LENGTH), subtitle: 'Sub', footer: 'Foot' },
        h.text('body'),
      ),
    )
    expect(cardResult.messageIds.length).toBeGreaterThanOrEqual(2)
    const cardChunks = calls
      .filter((entry) => entry.method === 'sendMessage')
      .slice(sendCountBeforeCard)
      .map((entry) => String((entry.body as Record<string, unknown>).text))
    expect(cardChunks.every((chunk) => chunk.length <= TELEGRAM_MAX_TEXT_LENGTH)).toBe(true)
    expect(cardChunks.join('')).toContain('body')

    // 5. Internal media multipart FormData upload + reactions + deleteMessage + getLogin
    const mediaHandle = await kernel.root.protocol.registerMedia(new Uint8Array([1, 2, 3, 4]), {
      filename: 'chart.png',
      mime: 'image/png',
    })
    await kernel.root.protocol.send(topicTarget, [h.text('Caption'), h.image(mediaHandle.uri)])
    const photoCall = calls.find((entry) => entry.method === 'sendPhoto')
    expect(photoCall?.body).toBeInstanceOf(FormData)

    await bot.createReaction(topicTarget, '301', '👍')
    await bot.deleteReaction(topicTarget, '301')
    await bot.deleteMessage(topicTarget, '301')
    const login = await bot.getLogin()
    expect(login.user?.id).toBe(TEST_BOT_ID_STR)

    expect(calls.some((entry) => entry.method === 'setMessageReaction')).toBe(true)
    expect(calls.some((entry) => entry.method === 'deleteMessage')).toBe(true)

    await adapter.stop()
  })

  it('throttles and coalesces streaming editMessageText, deduplicates unchanged content, and tolerates 400 message is not modified', async () => {
    const editedPayloads: string[] = []
    let shouldReturnNotModified = false

    const { fetchFn } = createRecordedFetch((call) => {
      if (call.method === 'sendMessage') {
        return createJsonResponse({
          ok: true,
          result: {
            message_id: 700,
            date: BASE_UNIX_TIME,
            chat: { id: TEST_DIRECT_USER_ID, type: 'private' },
          },
        })
      }
      if (call.method === 'editMessageText') {
        if (shouldReturnNotModified) {
          return createJsonResponse(
            { ok: false, error_code: 400, description: 'Bad Request: message is not modified' },
            400,
          )
        }
        editedPayloads.push(String((call.body as Record<string, unknown>).text))
        return createJsonResponse({ ok: true, result: { message_id: 700 } })
      }
      return createJsonResponse({ ok: true, result: true })
    })

    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      streamingEditMinIntervalMs: FAST_EDIT_INTERVAL_MS,
      webhook: { host: '127.0.0.1', port: 0, secretToken: TEST_WEBHOOK_SECRET },
    })
    const adapter = new TelegramWebhookAdapter(kernel.root, config, { fetchFn })
    await adapter.start(new AbortController().signal)

    const bot = kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR) as TelegramBot
    const target: ChannelTarget = {
      platform: TELEGRAM_PLATFORM,
      botId: TEST_BOT_ID_STR,
      channelId: String(TEST_DIRECT_USER_ID),
      isDirect: true,
    }

    const sent = await kernel.root.protocol.send(target, 'Initial draft')
    const messageId = sent.messageIds[0] ?? ''

    // Deduplicate edit identical to initial sent content -> 0 API calls
    await bot.editMessage(target, messageId, 'Initial draft')
    expect(editedPayloads).toHaveLength(0)

    // Burst concurrent streaming deltas -> first executes immediately, middle drafts coalesce into trailing final
    await Promise.all([
      bot.editMessage(target, messageId, 'Step 1'),
      bot.editMessage(target, messageId, 'Step 1 + 2'),
      bot.editMessage(target, messageId, 'Step 1 + 2 + 3 <final>'),
    ])
    expect(editedPayloads).toEqual(['Step 1', 'Step 1 + 2 + 3 &lt;final&gt;'])

    // Editing again with identical final text -> deduplicated (still 2 calls)
    await bot.editMessage(target, messageId, 'Step 1 + 2 + 3 <final>')
    expect(editedPayloads).toHaveLength(2)

    // Untracked message returning Telegram 400 "message is not modified" resolves cleanly
    shouldReturnNotModified = true
    await expect(bot.editMessage(target, '999', 'unchanged on server')).resolves.toBeUndefined()

    await adapter.stop()
  })

  it('backs off on 429 retry_after, throws PROTO_RATE_LIMITED on exhaustion, and never leaks Bot Token in errors or logs', async () => {
    const capturedLogs: string[] = []
    const loggingKernel = createKernel({
      rootDir: process.cwd(),
      logDestination: {
        write: (line: string): void => {
          capturedLogs.push(line)
        },
      },
    })
    await loggingKernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)

    try {
      const secrets = new Map<string, string>([['tg.token', TEST_BOT_TOKEN]])
      const recordedSleeps: number[] = []
      const usedUrls: string[] = []
      let sendAttempts = 0
      let mode: 'retry-then-ok' | 'exhaust-429' | 'network-leak' = 'retry-then-ok'

      const { fetchFn } = createRecordedFetch((call) => {
        usedUrls.push(call.url)
        if (call.method !== 'sendMessage') {
          return createJsonResponse({ ok: true, result: true })
        }
        sendAttempts += 1
        if (mode === 'retry-then-ok' && sendAttempts === 1) {
          return createJsonResponse(
            {
              ok: false,
              error_code: 429,
              description: `Too Many Requests: retry after ${RETRY_AFTER_THREE_SEC}`,
              parameters: { retry_after: RETRY_AFTER_THREE_SEC },
            },
            429,
          )
        }
        if (mode === 'exhaust-429') {
          return createJsonResponse(
            {
              ok: false,
              error_code: 429,
              description: `Too Many Requests for ${call.url}`,
              parameters: { retry_after: RETRY_AFTER_FIVE_SEC },
            },
            429,
          )
        }
        if (mode === 'network-leak') {
          const inner = new Error(`ECONNRESET connecting to ${call.url}`)
          throw new TypeError(`fetch failed for ${call.url}`, { cause: inner })
        }
        return createJsonResponse({
          ok: true,
          result: {
            message_id: 800 + sendAttempts,
            date: BASE_UNIX_TIME,
            chat: { id: TEST_DIRECT_USER_ID, type: 'private' },
          },
        })
      })

      const secretPlaceholder = '$' + '{secret:tg.token}'
      // Provide mock ctx.config service to verify real ctx.config.getSecret() dynamic lookup path.
      loggingKernel.root.provide('config' as never, {
        getSecret: (key: string) => secrets.get(key),
      })
      const config = TelegramConfigSchema.parse({
        mode: TelegramMode.WEBHOOK,
        botToken: secretPlaceholder,
        selfId: TEST_BOT_ID_STR,
        maxRetries: 1,
        webhook: { host: '127.0.0.1', port: 0, secretToken: TEST_WEBHOOK_SECRET },
      })
      const adapter = new TelegramWebhookAdapter(loggingKernel.root, config, {
        fetchFn,
        sleepFn: async (delayMs) => {
          recordedSleeps.push(delayMs)
        },
      })
      await adapter.start(new AbortController().signal)

      const target: ChannelTarget = {
        platform: TELEGRAM_PLATFORM,
        botId: TEST_BOT_ID_STR,
        channelId: String(TEST_DIRECT_USER_ID),
        isDirect: true,
      }

      // 1. Transparent 429 retry_after backoff then success
      const firstResult = await loggingKernel.root.protocol.send(target, 'retry me')
      expect(firstResult.messageIds).toHaveLength(1)
      expect(recordedSleeps).toEqual([RETRY_AFTER_THREE_MS])

      // 2. Secret rotation via dynamic getSecret() takes effect on next request
      secrets.set('tg.token', TEST_ROTATED_TOKEN)
      await loggingKernel.root.protocol.send(target, 'after rotation')
      expect(usedUrls.at(-1)).toContain(`/bot${TEST_ROTATED_TOKEN}/sendMessage`)

      // 3. Exhausted 429 throws PROTO_RATE_LIMITED with retryAfterMs and zero token leak
      mode = 'exhaust-429'
      let rateLimitError: unknown
      try {
        await loggingKernel.root.protocol.send(target, 'rate limited')
      } catch (error: unknown) {
        rateLimitError = error
      }
      expect(rateLimitError).toBeInstanceOf(AggregateError)
      const innerRateErr = (rateLimitError as AggregateError).errors[0]
      expect(ElysiaError.is(innerRateErr)).toBe(true)
      const typedRateErr = innerRateErr as ElysiaError
      expect(typedRateErr.code).toBe(ProtocolErrorCode.RATE_LIMITED)
      expect(typedRateErr.httpStatus).toBe(429)
      expect(typedRateErr.retryable).toBe(true)
      expect(typedRateErr.details?.retryAfterMs).toBe(RETRY_AFTER_FIVE_MS)
      expect(typedRateErr.message).not.toContain(TEST_ROTATED_TOKEN)
      expect(typedRateErr.message).toContain('/bot***')

      // 4. Network error containing raw /bot<token>/ in message, stack, and nested cause -> zero token leak!
      mode = 'network-leak'
      let networkError: unknown
      try {
        await loggingKernel.root.protocol.send(target, 'trigger network error')
      } catch (error: unknown) {
        networkError = error
      }
      const innerNetErr = (networkError as AggregateError).errors[0] as ElysiaError
      const causeErr = innerNetErr.cause as Error
      const nestedCause = causeErr.cause as Error
      const serializedErrors = [
        innerNetErr.message,
        innerNetErr.stack ?? '',
        JSON.stringify(innerNetErr.details ?? {}),
        causeErr.message,
        causeErr.stack ?? '',
        nestedCause.message,
        nestedCause.stack ?? '',
        JSON.stringify(loggingKernel.logBuffer.queryAfter(0).items),
        ...capturedLogs,
      ].join('\n')

      expect(serializedErrors).not.toContain(TEST_BOT_TOKEN)
      expect(serializedErrors).not.toContain(TEST_ROTATED_TOKEN)
      expect(serializedErrors).toContain('/bot***')

      await adapter.stop()

      // 5. setWebhook error echoing secret_token must redact webhook secretToken too!
      const webhookLeakConfig = TelegramConfigSchema.parse({
        mode: TelegramMode.WEBHOOK,
        botToken: TEST_BOT_TOKEN,
        selfId: TEST_BOT_ID_STR,
        webhook: {
          host: '127.0.0.1',
          port: 0,
          secretToken: TEST_WEBHOOK_SECRET,
          publicUrl: 'https://bot.example.com/hooks/telegram',
          shouldRegisterWebhook: true,
        },
      })
      const leakWebhookAdapter = new TelegramWebhookAdapter(loggingKernel.root, webhookLeakConfig, {
        fetchFn: async () =>
          createJsonResponse(
            {
              ok: false,
              error_code: 400,
              description: `Bad Request: invalid secret_token ${TEST_WEBHOOK_SECRET} for /bot${TEST_BOT_TOKEN}/setWebhook`,
            },
            400,
          ),
      })
      let webhookErr: unknown
      try {
        await leakWebhookAdapter.start(new AbortController().signal)
      } catch (error: unknown) {
        webhookErr = error
      }
      expect(ElysiaError.is(webhookErr)).toBe(true)
      const typedWebhookErr = webhookErr as ElysiaError
      const webhookErrDump = `${typedWebhookErr.message}\n${JSON.stringify(typedWebhookErr.details ?? {})}`
      expect(webhookErrDump).not.toContain(TEST_WEBHOOK_SECRET)
      expect(webhookErrDump).not.toContain(TEST_BOT_TOKEN)
    } finally {
      await loggingKernel.shutdown()
    }
  })

  it('filters and synchronizes valid Telegram slash commands via setMyCommands and supports formatting utilities', async () => {
    const { calls, fetchFn } = createRecordedFetch((call) => {
      if (call.method === 'getMe') return createGetMeResponse()
      return createJsonResponse({ ok: true, result: true })
    })

    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      webhook: { host: '127.0.0.1', port: 0, secretToken: TEST_WEBHOOK_SECRET },
    })
    const adapter = new TelegramWebhookAdapter(kernel.root, config, { fetchFn })
    await adapter.start(new AbortController().signal)

    const bot = kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR) as TelegramBot
    const syncResult = await bot.syncCommands([
      { command: 'help', description: 'Show available commands' },
      { command: 'bind_account', description: 'Bind cross-platform account' },
      { command: 'help', description: 'Duplicate command name' },
      { command: 'BadUpper', description: 'Invalid uppercase characters' },
      { command: 'bad-hyphen', description: 'Invalid hyphen character' },
      { command: 'group ban', description: 'Space is not allowed in Telegram command' },
      { command: 'a'.repeat(OVERLONG_COMMAND_NAME_LENGTH), description: 'Name exceeds 32 chars' },
      { command: 'empty_desc', description: '   ' },
      { command: 'long_desc', description: 'd'.repeat(OVERLONG_DESCRIPTION_LENGTH) },
    ])

    expect(syncResult.synced).toEqual([
      { command: 'help', description: 'Show available commands' },
      { command: 'bind_account', description: 'Bind cross-platform account' },
    ])
    expect(syncResult.skipped).toEqual([
      { rawName: 'help', reason: TelegramCommandSkipReason.DUPLICATE_NAME },
      { rawName: 'BadUpper', reason: TelegramCommandSkipReason.INVALID_NAME },
      { rawName: 'bad-hyphen', reason: TelegramCommandSkipReason.INVALID_NAME },
      { rawName: 'group ban', reason: TelegramCommandSkipReason.INVALID_NAME },
      {
        rawName: 'a'.repeat(OVERLONG_COMMAND_NAME_LENGTH),
        reason: TelegramCommandSkipReason.INVALID_NAME,
      },
      { rawName: 'empty_desc', reason: TelegramCommandSkipReason.INVALID_DESCRIPTION },
      { rawName: 'long_desc', reason: TelegramCommandSkipReason.INVALID_DESCRIPTION },
    ])

    const setCmdCall = calls.find((entry) => entry.method === 'setMyCommands')
    expect(setCmdCall?.body).toEqual({ commands: syncResult.synced })

    // Runtime CommandService bridge compatibility
    await bot.syncSlashCommands([{ name: 'status', description: 'Show status' }])
    expect(calls.filter((entry) => entry.method === 'setMyCommands')).toHaveLength(2)

    // Verify pure formatter edge cases: HTML escape, Markdown anti-XSS, 4096 split, Zod config rejections
    expect(escapeTelegramHtml(`<a href="x">&</a>`)).toBe(
      '&lt;a href=&quot;x&quot;&gt;&amp;&lt;/a&gt;',
    )
    expect(
      renderMarkdownToTelegramHtml(
        '**bold** <script>1</script> [bad](javascript:alert(1)) [ok](https://a.test/p*q?x=1&y=2&z=<tag>) `<b>c</b>`',
      ),
    ).toBe(
      '<b>bold</b> &lt;script&gt;1&lt;/script&gt; [bad](javascript:alert(1)) <a href="https://a.test/p*q?x=1&amp;y=2&amp;z=&lt;tag&gt;">ok</a> <code>&lt;b&gt;c&lt;/b&gt;</code>',
    )
    expect(splitTelegramText('😀'.repeat(2_050), TELEGRAM_MAX_TEXT_LENGTH)).toHaveLength(2)
    expect(filterTelegramCommands([{ name: 'ok_1', description: 'Valid' }]).synced).toHaveLength(1)

    expect(TelegramConfigSchema.safeParse({ mode: TelegramMode.POLLING }).success).toBe(false)
    expect(
      TelegramConfigSchema.safeParse({ mode: TelegramMode.WEBHOOK, botToken: TEST_BOT_TOKEN })
        .success,
    ).toBe(false)
    expect(telegramAdapterPlugin.name).toBe('adapter-telegram')
    expect(telegramAdapterPlugin.inject).toEqual(['protocol'])

    await adapter.stop()
  })

  it('unconditionally calls deleteWebhook before polling even when shouldDropPendingUpdates is false, eliminating 409 Conflict', async () => {
    const inbound: InboundMessageEvent[] = []
    kernel.root.on('protocol/message', (event) => inbound.push(event))

    let isWebhookActive = true
    let conflictCount = 0
    let pollCount = 0

    const { calls, fetchFn } = createRecordedFetch((call, init) => {
      if (call.method === 'deleteWebhook') {
        isWebhookActive = false
        return createJsonResponse({ ok: true, result: true })
      }
      if (call.method === 'getMe') return createGetMeResponse()
      if (call.method === 'getUpdates') {
        pollCount += 1
        if (isWebhookActive) {
          conflictCount += 1
          return createJsonResponse(
            {
              ok: false,
              error_code: 409,
              description: "Conflict: can't use getUpdates method while webhook is active",
            },
            409,
          )
        }
        if (pollCount === 1) {
          return createJsonResponse({
            ok: true,
            result: [
              {
                update_id: 900,
                message: {
                  message_id: 91,
                  date: BASE_UNIX_TIME,
                  from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Alice' },
                  chat: { id: TEST_DIRECT_USER_ID, type: 'private' },
                  text: 'recovered after deleteWebhook',
                },
              },
            ],
          })
        }
        return new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener(
            'abort',
            () => reject(new DOMException('Aborted', 'AbortError')),
            { once: true },
          )
        })
      }
      return createJsonResponse({ ok: true, result: true })
    })

    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.POLLING,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      polling: {
        timeoutSec: 1,
        shouldDropPendingUpdates: false,
        backoffBaseMs: FAST_BACKOFF_BASE_MS,
        backoffMaxMs: FAST_BACKOFF_MAX_MS,
      },
    })
    const adapter = createTelegramAdapter(kernel.root, config, {
      fetchFn,
      sleepFn: async () => {},
    }) as TelegramPollingAdapter

    const controller = new AbortController()
    await adapter.start(controller.signal)
    await waitForCondition(() => inbound.length === 1)

    const deleteIndex = calls.findIndex((entry) => entry.method === 'deleteWebhook')
    const firstPollIndex = calls.findIndex((entry) => entry.method === 'getUpdates')
    expect(deleteIndex).toBeGreaterThanOrEqual(0)
    expect(firstPollIndex).toBeGreaterThan(deleteIndex)
    expect(calls[deleteIndex]?.body).toEqual({ drop_pending_updates: false })
    expect(conflictCount).toBe(0)
    expect(inbound[0]?.message.text).toBe('recovered after deleteWebhook')

    controller.abort()
    await adapter.stop()

    // Also verify shouldDropPendingUpdates: true forwards drop_pending_updates: true
    const dropCalls: RecordedApiCall[] = []
    const dropConfig = TelegramConfigSchema.parse({
      mode: TelegramMode.POLLING,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      polling: { timeoutSec: 1, shouldDropPendingUpdates: true },
    })
    const dropAdapter = createTelegramAdapter(kernel.root, dropConfig, {
      fetchFn: async (input, init) => {
        const url = typeof input === 'string' ? input : input.toString()
        const method = parseApiMethodFromUrl(url)
        const body =
          typeof init?.body === 'string' && init.body.length > 0
            ? (JSON.parse(init.body) as Record<string, unknown>)
            : {}
        dropCalls.push({ url, method, body })
        if (method === 'getUpdates') {
          return new Promise<Response>((_resolve, reject) => {
            init?.signal?.addEventListener(
              'abort',
              () => reject(new DOMException('Aborted', 'AbortError')),
              { once: true },
            )
          })
        }
        return createJsonResponse({ ok: true, result: true })
      },
    })
    const dropController = new AbortController()
    await dropAdapter.start(dropController.signal)
    expect(dropCalls.find((entry) => entry.method === 'deleteWebhook')?.body).toEqual({
      drop_pending_updates: true,
    })
    dropController.abort()
    await dropAdapter.stop()
  })

  it('lets async 50ms ApprovalRouter replyInteraction deliver toast text without fallback race or duplicate answer', async () => {
    const defaultParsed = TelegramConfigSchema.parse({
      mode: TelegramMode.POLLING,
      botToken: TEST_BOT_TOKEN,
    })
    expect(defaultParsed.callbackAnswerFallbackDelayMs).toBe(
      DEFAULT_CALLBACK_ANSWER_FALLBACK_DELAY_MS,
    )

    const { calls, fetchFn } = createRecordedFetch(() =>
      createJsonResponse({ ok: true, result: true }),
    )
    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      callbackAnswerFallbackDelayMs: ASYNC_APPROVAL_FALLBACK_DELAY_MS,
      webhook: { host: '127.0.0.1', port: 0, secretToken: TEST_WEBHOOK_SECRET },
    })
    const adapter = new TelegramWebhookAdapter(kernel.root, config, { fetchFn })
    await adapter.start(new AbortController().signal)

    const bot = kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR) as TelegramBot
    let hasAsyncReplyFinished = false
    kernel.root.on('protocol/interaction', (event) => {
      void (async () => {
        await delayMs(ASYNC_APPROVAL_LISTENER_DELAY_MS)
        await bot.replyInteraction(event.interactionId, '已批准')
        hasAsyncReplyFinished = true
      })()
    })

    const status = await adapter.handleWebhookPayload(
      Buffer.from(
        JSON.stringify({
          update_id: 950,
          callback_query: {
            id: 'cq_async_approval',
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Admin' },
            message: {
              message_id: 401,
              date: BASE_UNIX_TIME,
              chat: { id: TEST_GROUP_CHAT_ID, type: 'supergroup' },
            },
            data: 'fusion:approval:approve:appr_async',
          },
        }),
        'utf8',
      ),
      TEST_WEBHOOK_SECRET,
    )
    expect(status).toBe(200)

    // Immediately after webhook returns, fallback must NOT have stolen the claim synchronously.
    expect(calls.filter((entry) => entry.method === 'answerCallbackQuery')).toHaveLength(0)

    await waitForCondition(() => hasAsyncReplyFinished)
    // Wait past the fallback grace period to confirm the cancelled timer never emits a second empty answer.
    await delayMs(POST_FALLBACK_SETTLE_DELAY_MS)

    const answerCalls = calls.filter((entry) => entry.method === 'answerCallbackQuery')
    expect(answerCalls).toHaveLength(1)
    expect(answerCalls[0]?.body).toEqual({
      callback_query_id: 'cq_async_approval',
      text: '已批准',
    })

    await adapter.stop()
  })

  it('sends empty fallback answer when unhandled, releases callbackQueryId on HTTP error for retry, and clears timers on dispose', async () => {
    const failedOnceIds = new Set<string>(['cq_fallback_error', 'cq_reply_error'])
    const { calls, fetchFn } = createRecordedFetch((call) => {
      if (call.method === 'answerCallbackQuery') {
        const callbackId = String((call.body as Record<string, unknown>).callback_query_id)
        if (failedOnceIds.has(callbackId)) {
          failedOnceIds.delete(callbackId)
          return createJsonResponse(
            { ok: false, error_code: 500, description: 'temporary telegram upstream error' },
            500,
          )
        }
      }
      return createJsonResponse({ ok: true, result: true })
    })

    const config = TelegramConfigSchema.parse({
      mode: TelegramMode.WEBHOOK,
      botToken: TEST_BOT_TOKEN,
      selfId: TEST_BOT_ID_STR,
      callbackAnswerFallbackDelayMs: FAST_CALLBACK_FALLBACK_DELAY_MS,
      webhook: { host: '127.0.0.1', port: 0, secretToken: TEST_WEBHOOK_SECRET },
    })
    const adapter = new TelegramWebhookAdapter(kernel.root, config, { fetchFn })
    await adapter.start(new AbortController().signal)
    const bot = kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR) as TelegramBot

    // 1. Unhandled callback_query -> empty fallback fires after grace period
    await adapter.handleWebhookPayload(
      Buffer.from(
        JSON.stringify({
          update_id: 960,
          callback_query: {
            id: 'cq_fallback_ok',
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Alice' },
            data: 'noop',
          },
        }),
        'utf8',
      ),
      TEST_WEBHOOK_SECRET,
    )
    expect(calls.filter((entry) => entry.method === 'answerCallbackQuery')).toHaveLength(0)
    await waitForCondition(() =>
      calls.some(
        (entry) =>
          entry.method === 'answerCallbackQuery' &&
          (entry.body as Record<string, unknown>).callback_query_id === 'cq_fallback_ok',
      ),
    )
    expect(
      calls.find(
        (entry) =>
          entry.method === 'answerCallbackQuery' &&
          (entry.body as Record<string, unknown>).callback_query_id === 'cq_fallback_ok',
      )?.body,
    ).toEqual({ callback_query_id: 'cq_fallback_ok' })

    // 2. Fallback HTTP failure releases callbackQueryId so subsequent retry/recovery succeeds
    await adapter.handleWebhookPayload(
      Buffer.from(
        JSON.stringify({
          update_id: 961,
          callback_query: {
            id: 'cq_fallback_error',
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Alice' },
            data: 'retry_after_fallback_err',
          },
        }),
        'utf8',
      ),
      TEST_WEBHOOK_SECRET,
    )
    await waitForCondition(() => !failedOnceIds.has('cq_fallback_error'))
    // Let the failed catch block finish releasing the claim before retrying.
    await delayMs(FAST_CALLBACK_FALLBACK_DELAY_MS)
    await bot.replyInteraction('cq_fallback_error', '恢复成功')

    const recoveredCalls = calls.filter(
      (entry) =>
        entry.method === 'answerCallbackQuery' &&
        (entry.body as Record<string, unknown>).callback_query_id === 'cq_fallback_error',
    )
    expect(recoveredCalls).toHaveLength(2)
    expect(recoveredCalls[0]?.body).toEqual({ callback_query_id: 'cq_fallback_error' })
    expect(recoveredCalls[1]?.body).toEqual({
      callback_query_id: 'cq_fallback_error',
      text: '恢复成功',
    })

    // 3. Explicit replyInteraction HTTP failure also releases claim so retry succeeds
    await expect(bot.replyInteraction('cq_reply_error', '重试反馈')).rejects.toThrow()
    await expect(bot.replyInteraction('cq_reply_error', '重试反馈')).resolves.toBeUndefined()
    expect(
      calls.filter(
        (entry) =>
          entry.method === 'answerCallbackQuery' &&
          (entry.body as Record<string, unknown>).callback_query_id === 'cq_reply_error',
      ),
    ).toHaveLength(2)

    // 4. Disposing bot (via adapter.stop) cancels pending fallback timers cleanly
    await adapter.handleWebhookPayload(
      Buffer.from(
        JSON.stringify({
          update_id: 962,
          callback_query: {
            id: 'cq_disposed_before_fallback',
            from: { id: TEST_HUMAN_USER_ID, is_bot: false, first_name: 'Alice' },
            data: 'cancelled',
          },
        }),
        'utf8',
      ),
      TEST_WEBHOOK_SECRET,
    )
    await adapter.stop()
    await delayMs(DISPOSE_FALLBACK_SETTLE_DELAY_MS)
    expect(
      calls.some(
        (entry) =>
          entry.method === 'answerCallbackQuery' &&
          (entry.body as Record<string, unknown>).callback_query_id ===
            'cq_disposed_before_fallback',
      ),
    ).toBe(false)
  })

  it('PL10: isolates per-waiter aborts in coalesced TelegramEditThrottler batches and bot.editMessage calls', async () => {
    const dispatchedTexts: string[] = []
    const { fetchFn } = createRecordedFetch((call, init) => {
      if (call.method === 'getMe') return createGetMeResponse()
      if (call.method === 'editMessageText') {
        if (init?.signal?.aborted) {
          return Promise.reject(init.signal.reason ?? new DOMException('Aborted', 'AbortError'))
        }
        dispatchedTexts.push(String((call.body as Record<string, unknown>).text ?? ''))
        return createJsonResponse({ ok: true, result: { message_id: STREAM_EDIT_MESSAGE_ID } })
      }
      return createJsonResponse({ ok: true, result: true })
    })

    const adapter = createTelegramAdapter(
      kernel.root,
      TelegramConfigSchema.parse({
        botToken: TEST_BOT_TOKEN,
        mode: TelegramMode.WEBHOOK,
        streamingEditMinIntervalMs: FAST_EDIT_INTERVAL_MS,
        webhook: { host: '127.0.0.1', port: 0, secretToken: TEST_WEBHOOK_SECRET },
      }),
      { fetchFn },
    )
    await adapter.start(new AbortController().signal)
    const bot = kernel.root.protocol.getBot(TELEGRAM_PLATFORM, TEST_BOT_ID_STR) as TelegramBot
    const target: ChannelTarget = {
      platform: TELEGRAM_PLATFORM,
      botId: TEST_BOT_ID_STR,
      channelId: String(TEST_GROUP_CHAT_ID),
      guildId: String(TEST_GROUP_CHAT_ID),
      isDirect: false,
    }

    try {
      // (a) third aborts before timer -> third rejects, second resolves & dispatches second's text
      const thirdAbort = new AbortController()
      await bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'first')
      const secondPromise = bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'second')
      const thirdPromise = bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'third', {
        signal: thirdAbort.signal,
      })
      thirdAbort.abort(new DOMException('third aborted', 'AbortError'))
      await expect(thirdPromise).rejects.toThrow()
      await expect(secondPromise).resolves.toBeUndefined()
      expect(dispatchedTexts).toEqual(['first', 'second'])

      // (b) second aborts while third remains -> second rejects, third dispatches
      const secondAbort = new AbortController()
      const nextSecondPromise = bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'second-b', {
        signal: secondAbort.signal,
      })
      const nextThirdPromise = bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'third-b')
      secondAbort.abort(new DOMException('second aborted', 'AbortError'))
      await expect(nextSecondPromise).rejects.toThrow()
      await expect(nextThirdPromise).resolves.toBeUndefined()
      expect(dispatchedTexts).toEqual(['first', 'second', 'third-b'])

      // (c) both second and third abort before timer -> nothing stale is dispatched
      const firstAbortController = new AbortController()
      const secondAbortController = new AbortController()
      const firstAbortedEdit = bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'stale-a', {
        signal: firstAbortController.signal,
      })
      const secondAbortedEdit = bot.editMessage(target, STREAM_EDIT_MESSAGE_ID_STR, 'stale-b', {
        signal: secondAbortController.signal,
      })
      firstAbortController.abort()
      secondAbortController.abort()
      await expect(firstAbortedEdit).rejects.toThrow()
      await expect(secondAbortedEdit).rejects.toThrow()
      await delayMs(STALE_ABORT_SETTLE_DELAY_MS)
      expect(dispatchedTexts).toEqual(['first', 'second', 'third-b'])
    } finally {
      await adapter.stop()
    }

    // (d) aborting the chosen trailing waiter while in-flight keeps the batch alive for earlier waiters
    const throttler = new TelegramEditThrottler({ minIntervalMs: FAST_EDIT_INTERVAL_MS })
    const messageKey = buildTelegramMessageKey(
      String(TEST_GROUP_CHAT_ID),
      INFLIGHT_EDIT_MESSAGE_ID_STR,
    )
    let releaseInFlight: (() => void) | undefined
    let observedBatchSignal: AbortSignal | undefined
    try {
      await throttler.scheduleEdit(messageKey, 'sig-1', async () => {})
      const trailingAbort = new AbortController()
      const earlierPromise = throttler.scheduleEdit(messageKey, 'sig-2', async () => {})
      const trailingPromise = throttler.scheduleEdit(
        messageKey,
        'sig-3',
        (batchSignal) => {
          observedBatchSignal = batchSignal
          return new Promise<void>((resolve) => {
            releaseInFlight = resolve
          })
        },
        trailingAbort.signal,
      )
      await waitForCondition(() => observedBatchSignal !== undefined)
      trailingAbort.abort(new DOMException('trailing aborted in flight', 'AbortError'))
      await expect(trailingPromise).rejects.toThrow()
      expect(observedBatchSignal?.aborted).toBe(false)
      releaseInFlight?.()
      await expect(earlierPromise).resolves.toBe(true)
    } finally {
      throttler.dispose()
    }
  })
})
