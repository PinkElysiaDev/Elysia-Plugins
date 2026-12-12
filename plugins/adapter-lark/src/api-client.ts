/**
 * Lark/Feishu Open Platform REST API client with automatic Bearer `tenant_access_token`
 * injection, single-retry token rotation on auth expiration, `99991400` / HTTP `429`
 * rate-limit mapping, strict secret scrubbing, and injectable `fetch`.
 */

import type { CancellableOptions } from '@elysia-ai/kernel'
import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import type { FetchLike, LarkTokenManager } from './auth.ts'
import {
  collectLarkSecretsForScrubbing,
  type LarkConfig,
  type LarkSecretLookupFn,
  resolveLarkAppSecret,
  sanitizeLarkError,
  scrubLarkSecrets,
} from './config.ts'

const TRAILING_SLASHES_PATTERN = /\/+$/
const SECONDS_TO_MS = 1_000
const DEFAULT_RATE_LIMIT_RETRY_MS = 1_000
const LARK_RATE_LIMIT_CODE = 99991400
const TOKEN_EXPIRED_LARK_CODES: ReadonlySet<number> = new Set([99991663, 99991664, 99991668])
const HTTP_STATUS_UNAUTHORIZED = 401
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_SERVER_ERROR_MIN = 500
const MESSAGES_PATH = '/open-apis/im/v1/messages'
const BOT_INFO_PATH = '/open-apis/bot/v3/info'
const CHATS_PATH = '/open-apis/im/v1/chats'
const UPLOAD_IMAGE_PATH = '/open-apis/im/v1/images'
const UPLOAD_FILE_PATH = '/open-apis/im/v1/files'
const WS_ENDPOINT_PATH = '/callback/ws/endpoint'

/**
 * Constructor options for {@link LarkApiClient}.
 */
export interface LarkApiClientOptions {
  /** Validated Lark adapter configuration. */
  readonly config: LarkConfig
  /** Dynamic secret lookup backed by `ctx.config.getSecret()`. */
  readonly getSecret: LarkSecretLookupFn
  /** Shared single-flight `tenant_access_token` manager. */
  readonly tokenManager: LarkTokenManager
  /** Optional injectable `fetch` implementation for offline deterministic tests. */
  readonly fetchFn?: FetchLike
}

/** Outbound message creation parameters for `POST /open-apis/im/v1/messages`. */
export interface LarkSendMessageParams {
  readonly receiveIdType: 'chat_id' | 'open_id' | 'user_id' | 'union_id'
  readonly receiveId: string
  readonly msgType: string
  readonly content: string
  readonly uuid?: string
}

/** Outbound reply parameters for `POST /open-apis/im/v1/messages/:message_id/reply`. */
export interface LarkReplyMessageParams {
  readonly msgType: string
  readonly content: string
  readonly shouldReplyInThread?: boolean
  readonly uuid?: string
}

/** Returned data from Lark message send/reply endpoints. */
export interface LarkSentMessageData {
  readonly message_id: string
  readonly root_id?: string
  readonly parent_id?: string
  readonly thread_id?: string
  readonly chat_id?: string
  readonly create_time?: string
}

/** Returned bot metadata from `GET /open-apis/bot/v3/info`. */
export interface LarkBotInfo {
  readonly open_id: string
  readonly app_name?: string
  readonly avatar_url?: string
}

/** Returned enterprise group metadata from `GET /open-apis/im/v1/chats/:chat_id`. */
export interface LarkChatInfo {
  readonly chat_id?: string
  readonly name?: string
  readonly avatar?: string
  readonly owner_id?: string
  readonly chat_mode?: string
  readonly chat_type?: string
  readonly external?: boolean
  readonly tenant_key?: string
  readonly user_count?: string | number
}

/** Returned enterprise group manager list from `GET /open-apis/im/v1/chats/:chat_id/managers`. */
export interface LarkChatManagersData {
  readonly manager_ids?: readonly string[]
}

/** Returned message record from `GET /open-apis/im/v1/messages/:message_id`. */
export interface LarkMessageRecord {
  readonly message_id: string
  readonly root_id?: string
  readonly parent_id?: string
  readonly thread_id?: string
  readonly msg_type?: string
  readonly create_time?: string
  readonly update_time?: string
  readonly chat_id?: string
  readonly sender?: {
    readonly id?: string
    readonly sender_type?: string
    readonly tenant_key?: string
  }
  readonly body?: {
    readonly content?: string
  }
}

/** Returned long-connection WS endpoint configuration from `POST /callback/ws/endpoint`. */
export interface LarkWsEndpointConfig {
  readonly url: string
  readonly pingIntervalMs?: number
}

interface LarkApiEnvelope<TData = unknown> {
  readonly code?: number
  readonly msg?: string
  readonly data?: TData
  readonly bot?: LarkBotInfo
}

interface LarkWsEndpointResponse {
  readonly code?: number
  readonly msg?: string
  readonly data?: {
    readonly URL?: string
    readonly ClientConfig?: {
      readonly PingInterval?: number
    }
  }
}

function buildApiUrl(baseUrl: string, apiPath: string): string {
  return `${baseUrl.replace(TRAILING_SLASHES_PATTERN, '')}${apiPath}`
}

function combineRequestSignals(signal: AbortSignal | undefined, timeoutMs: number): AbortSignal {
  const timeoutSignal = AbortSignal.timeout(timeoutMs)
  return signal !== undefined ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal
}

function parseRetryAfterMs(response: Response): number {
  const retryAfter =
    response.headers.get('retry-after') ?? response.headers.get('x-ogw-ratelimit-reset')
  if (retryAfter !== null) {
    const parsedSeconds = Number(retryAfter.trim())
    if (Number.isFinite(parsedSeconds) && parsedSeconds > 0) {
      return Math.round(parsedSeconds * SECONDS_TO_MS)
    }
  }
  return DEFAULT_RATE_LIMIT_RETRY_MS
}

/**
 * Authenticated Lark/Feishu REST client managing Bearer token injection, one-shot
 * token expiration retries, `99991400` / HTTP `429` rate-limit errors, and secret scrubbing.
 */
export class LarkApiClient {
  private readonly config: LarkConfig
  private readonly getSecret: LarkSecretLookupFn
  private readonly tokenManager: LarkTokenManager
  private readonly fetchFn: FetchLike

  /**
   * Construct a {@link LarkApiClient}.
   *
   * @param options - Configuration, secret lookup, token manager, and optional `fetchFn`.
   */
  constructor(options: LarkApiClientOptions) {
    this.config = options.config
    this.getSecret = options.getSecret
    this.tokenManager = options.tokenManager
    this.fetchFn = options.fetchFn ?? ((input, init) => fetch(input, init))
  }

  /** Send a new message to a chat or direct user via `POST /open-apis/im/v1/messages`. */
  async sendMessage(
    params: LarkSendMessageParams,
    options?: CancellableOptions,
  ): Promise<LarkSentMessageData> {
    const query = `receive_id_type=${encodeURIComponent(params.receiveIdType)}`
    const envelope = await this.requestJson<LarkSentMessageData>(
      'POST',
      `${MESSAGES_PATH}?${query}`,
      {
        receive_id: params.receiveId,
        msg_type: params.msgType,
        content: params.content,
        ...(params.uuid !== undefined ? { uuid: params.uuid } : {}),
      },
      options,
    )
    if (envelope.data?.message_id === undefined) {
      throw this.createUpstreamError('Lark sendMessage response omitted data.message_id', false)
    }
    return envelope.data
  }

  /** Reply to an existing message (optionally inside its thread) via `POST /open-apis/im/v1/messages/:id/reply`. */
  async replyMessage(
    messageId: string,
    params: LarkReplyMessageParams,
    options?: CancellableOptions,
  ): Promise<LarkSentMessageData> {
    const path = `${MESSAGES_PATH}/${encodeURIComponent(messageId)}/reply`
    const envelope = await this.requestJson<LarkSentMessageData>(
      'POST',
      path,
      {
        msg_type: params.msgType,
        content: params.content,
        ...(params.shouldReplyInThread !== undefined
          ? { reply_in_thread: params.shouldReplyInThread }
          : {}),
        ...(params.uuid !== undefined ? { uuid: params.uuid } : {}),
      },
      options,
    )
    if (envelope.data?.message_id === undefined) {
      throw this.createUpstreamError('Lark replyMessage response omitted data.message_id', false)
    }
    return envelope.data
  }

  /** Update an interactive card message in place via `PATCH /open-apis/im/v1/messages/:message_id`. */
  async patchMessage(
    messageId: string,
    cardJson: string,
    options?: CancellableOptions,
  ): Promise<void> {
    const path = `${MESSAGES_PATH}/${encodeURIComponent(messageId)}`
    await this.requestJson('PATCH', path, { content: cardJson }, options)
  }

  /** Recall / delete a message via `DELETE /open-apis/im/v1/messages/:message_id`. */
  async deleteMessage(messageId: string, options?: CancellableOptions): Promise<void> {
    const path = `${MESSAGES_PATH}/${encodeURIComponent(messageId)}`
    await this.requestJson('DELETE', path, undefined, options)
  }

  /** Fetch a single message by ID via `GET /open-apis/im/v1/messages/:message_id`. */
  async getMessage(messageId: string, options?: CancellableOptions): Promise<LarkMessageRecord> {
    const path = `${MESSAGES_PATH}/${encodeURIComponent(messageId)}`
    const envelope = await this.requestJson<{ readonly items?: readonly LarkMessageRecord[] }>(
      'GET',
      path,
      undefined,
      options,
    )
    const record = envelope.data?.items?.[0]
    if (record === undefined) {
      throw this.createUpstreamError(`Lark message "${messageId}" not found`, false)
    }
    return record
  }

  /** Add an emoji reaction via `POST /open-apis/im/v1/messages/:message_id/reactions`. */
  async createReaction(
    messageId: string,
    emojiType: string,
    options?: CancellableOptions,
  ): Promise<string> {
    const path = `${MESSAGES_PATH}/${encodeURIComponent(messageId)}/reactions`
    const envelope = await this.requestJson<{ readonly reaction_id?: string }>(
      'POST',
      path,
      { reaction_type: { emoji_type: emojiType } },
      options,
    )
    return envelope.data?.reaction_id ?? ''
  }

  /** Remove an emoji reaction via `DELETE /open-apis/im/v1/messages/:message_id/reactions/:reaction_id`. */
  async deleteReaction(
    messageId: string,
    reactionId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    const path = `${MESSAGES_PATH}/${encodeURIComponent(messageId)}/reactions/${encodeURIComponent(reactionId)}`
    await this.requestJson('DELETE', path, undefined, options)
  }

  /** Retrieve the bot's own `open_id`, display name, and avatar via `GET /open-apis/bot/v3/info`. */
  async getBotInfo(options?: CancellableOptions): Promise<LarkBotInfo> {
    const envelope = await this.requestJson<{ readonly bot?: LarkBotInfo }>(
      'GET',
      BOT_INFO_PATH,
      undefined,
      options,
    )
    const botInfo = envelope.bot ?? envelope.data?.bot
    if (botInfo?.open_id === undefined) {
      throw this.createUpstreamError('Lark bot info response omitted bot.open_id', false)
    }
    return botInfo
  }

  /** Retrieve enterprise group metadata via `GET /open-apis/im/v1/chats/:chat_id`. */
  async getChatInfo(chatId: string, options?: CancellableOptions): Promise<LarkChatInfo> {
    const path = `${CHATS_PATH}/${encodeURIComponent(chatId)}`
    const envelope = await this.requestJson<LarkChatInfo>('GET', path, undefined, options)
    return envelope.data ?? {}
  }

  /** Retrieve enterprise group admin/manager IDs via `GET /open-apis/im/v1/chats/:chat_id/managers`. */
  async getChatManagers(chatId: string, options?: CancellableOptions): Promise<readonly string[]> {
    const path = `${CHATS_PATH}/${encodeURIComponent(chatId)}/managers`
    const envelope = await this.requestJson<LarkChatManagersData>('GET', path, undefined, options)
    return Object.freeze([...(envelope.data?.manager_ids ?? [])])
  }

  /** Upload a binary image via `POST /open-apis/im/v1/images` and return its `image_key`. */
  async uploadImage(
    imageBytes: Uint8Array,
    mime: string,
    filename: string,
    options?: CancellableOptions,
  ): Promise<string> {
    const form = new FormData()
    form.append('image_type', 'message')
    form.append('image', new Blob([new Uint8Array(imageBytes)], { type: mime }), filename)
    const envelope = await this.requestMultipart<{ readonly image_key?: string }>(
      UPLOAD_IMAGE_PATH,
      form,
      options,
    )
    if (envelope.data?.image_key === undefined) {
      throw this.createUpstreamError('Lark uploadImage response omitted data.image_key', false)
    }
    return envelope.data.image_key
  }

  /** Upload a binary file via `POST /open-apis/im/v1/files` and return its `file_key`. */
  async uploadFile(
    fileBytes: Uint8Array,
    mime: string,
    filename: string,
    options?: CancellableOptions,
  ): Promise<string> {
    const form = new FormData()
    form.append('file_type', 'stream')
    form.append('file_name', filename)
    form.append('file', new Blob([new Uint8Array(fileBytes)], { type: mime }), filename)
    const envelope = await this.requestMultipart<{ readonly file_key?: string }>(
      UPLOAD_FILE_PATH,
      form,
      options,
    )
    if (envelope.data?.file_key === undefined) {
      throw this.createUpstreamError('Lark uploadFile response omitted data.file_key', false)
    }
    return envelope.data.file_key
  }

  /**
   * Fetch a dynamic long-connection WebSocket endpoint URL from Lark Open Platform
   * (`POST /callback/ws/endpoint`) using `appId` and dynamically resolved `appSecret`.
   *
   * @param options - Optional cancellation signal and timeout.
   * @returns Resolved WebSocket URL and optional server-recommended heartbeat interval.
   */
  async fetchWsEndpoint(options?: CancellableOptions): Promise<LarkWsEndpointConfig> {
    const appSecret = resolveLarkAppSecret(this.config, this.getSecret)
    const secrets = this.collectSecrets([appSecret])
    const signal = combineRequestSignals(
      options?.signal,
      options?.timeoutMs ?? this.config.requestTimeoutMs,
    )
    const url = buildApiUrl(this.config.apiBaseUrl, WS_ENDPOINT_PATH)

    const response = await this.executeFetch(
      url,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json; charset=utf-8' },
        body: JSON.stringify({ AppID: this.config.appId, AppSecret: appSecret }),
        signal,
      },
      secrets,
      options?.signal,
    )

    const parsed = (await this.readJsonOrThrow(response, secrets)) as LarkWsEndpointResponse
    const wsUrl = parsed.data?.URL
    if (!response.ok || parsed.code !== 0 || typeof wsUrl !== 'string' || wsUrl.length === 0) {
      const safeMsg = scrubLarkSecrets(parsed.msg ?? `HTTP ${response.status}`, secrets)
      throw this.createUpstreamError(
        `Lark WS endpoint negotiation failed (code=${String(parsed.code ?? response.status)}): ${safeMsg}`,
        response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
      )
    }
    const pingSec = parsed.data?.ClientConfig?.PingInterval
    return {
      url: wsUrl,
      ...(pingSec !== undefined && pingSec > 0 ? { pingIntervalMs: pingSec * SECONDS_TO_MS } : {}),
    }
  }

  private async requestJson<TData = unknown>(
    method: 'GET' | 'POST' | 'PATCH' | 'DELETE',
    apiPath: string,
    body: unknown,
    options?: CancellableOptions,
  ): Promise<LarkApiEnvelope<TData>> {
    return this.executeAuthenticatedRequest<TData>(
      apiPath,
      (token, signal) => ({
        method,
        headers: {
          Authorization: `Bearer ${token}`,
          ...(body !== undefined ? { 'Content-Type': 'application/json; charset=utf-8' } : {}),
        },
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
        signal,
      }),
      options,
    )
  }

  private async requestMultipart<TData = unknown>(
    apiPath: string,
    form: FormData,
    options?: CancellableOptions,
  ): Promise<LarkApiEnvelope<TData>> {
    return this.executeAuthenticatedRequest<TData>(
      apiPath,
      (token, signal) => ({
        method: 'POST',
        headers: { Authorization: `Bearer ${token}` },
        body: form,
        signal,
      }),
      options,
    )
  }

  private async executeAuthenticatedRequest<TData>(
    apiPath: string,
    buildInit: (token: string, signal: AbortSignal) => RequestInit,
    options?: CancellableOptions,
    hasRetriedAuth = false,
  ): Promise<LarkApiEnvelope<TData>> {
    // Invalidation uses expectedToken matching, so concurrent retries reuse any newly rotated token.
    const token = await this.tokenManager.getToken({ signal: options?.signal })
    const secrets = this.collectSecrets([token])
    const signal = combineRequestSignals(
      options?.signal,
      options?.timeoutMs ?? this.config.requestTimeoutMs,
    )
    const url = buildApiUrl(this.config.apiBaseUrl, apiPath)
    const response = await this.executeFetch(
      url,
      buildInit(token, signal),
      secrets,
      options?.signal,
    )

    if (response.status === HTTP_STATUS_TOO_MANY_REQUESTS) {
      throw this.createRateLimitError(parseRetryAfterMs(response), HTTP_STATUS_TOO_MANY_REQUESTS)
    }

    const envelope = (await this.readJsonOrThrow(response, secrets)) as LarkApiEnvelope<TData>
    const isAuthExpired =
      response.status === HTTP_STATUS_UNAUTHORIZED ||
      (envelope.code !== undefined && TOKEN_EXPIRED_LARK_CODES.has(envelope.code))
    if (isAuthExpired && !hasRetriedAuth) {
      this.tokenManager.invalidateToken(token)
      return this.executeAuthenticatedRequest<TData>(apiPath, buildInit, options, true)
    }

    if (envelope.code === LARK_RATE_LIMIT_CODE) {
      throw this.createRateLimitError(parseRetryAfterMs(response), envelope.code)
    }

    if (!response.ok || (envelope.code !== undefined && envelope.code !== 0)) {
      const safeMsg = scrubLarkSecrets(envelope.msg ?? `HTTP ${response.status}`, secrets)
      throw this.createUpstreamError(
        `Lark API ${apiPath} failed (code=${String(envelope.code ?? response.status)}): ${safeMsg}`,
        response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
        { apiPath, larkCode: envelope.code, httpStatus: response.status },
      )
    }
    return envelope
  }

  private async executeFetch(
    url: string,
    init: RequestInit,
    secrets: readonly string[],
    callerSignal: AbortSignal | undefined,
  ): Promise<Response> {
    try {
      return await this.fetchFn(url, init)
    } catch (error: unknown) {
      if (callerSignal?.aborted) throw sanitizeLarkError(error, secrets)
      const rawMessage = error instanceof Error ? error.message : String(error)
      throw this.createUpstreamError(
        `Lark HTTP request failed: ${scrubLarkSecrets(rawMessage, secrets)}`,
        true,
      )
    }
  }

  private async readJsonOrThrow(response: Response, secrets: readonly string[]): Promise<unknown> {
    try {
      return (await response.json()) as unknown
    } catch (error: unknown) {
      const rawMessage = error instanceof Error ? error.message : String(error)
      throw this.createUpstreamError(
        `Lark API returned invalid JSON (HTTP ${response.status}): ${scrubLarkSecrets(rawMessage, secrets)}`,
        response.status >= HTTP_STATUS_SERVER_ERROR_MIN,
      )
    }
  }

  private collectSecrets(extra: readonly (string | undefined)[]): readonly string[] {
    return collectLarkSecretsForScrubbing(this.config, this.getSecret, [
      this.tokenManager.cachedTokenForRedaction,
      ...extra,
    ])
  }

  private createRateLimitError(retryAfterMs: number, larkCode: number): Error {
    return createProtocolError({
      code: ProtocolErrorCode.RATE_LIMITED,
      message: `Lark API rate limited (code=${larkCode}); retry after ${retryAfterMs}ms`,
      httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
      retryable: true,
      details: { retryAfterMs, larkCode },
    })
  }

  private createUpstreamError(
    message: string,
    isRetryable: boolean,
    details?: Readonly<Record<string, unknown>>,
  ): Error {
    return createProtocolError({
      code: ProtocolErrorCode.UPSTREAM_FAILED,
      message,
      httpStatus: HTTP_STATUS_BAD_GATEWAY,
      retryable: isRetryable,
      details,
    })
  }
}
