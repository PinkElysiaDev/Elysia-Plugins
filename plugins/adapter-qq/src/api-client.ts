/**
 * QQ Open Platform REST API client, single-flight `AppAccessToken` manager,
 * 3-phase COS chunked uploader, and Markdown inline image material pool.
 */

import { createHash } from 'node:crypto'
import type { Context } from '@elysia-ai/kernel'
import {
  collectQQSecretsForScrubbing,
  DEFAULT_QQ_ENDPOINT,
  type QQConfig,
  type QQSecretLookupFn,
  resolveQQSecret,
  sanitizeQQErrorMessage,
} from './config.ts'
import { probeImageMetadata } from './image-probe.ts'
import type {
  QQAccessTokenResponse,
  QQChunkedUploadPrepareRequest,
  QQChunkedUploadPrepareResponse,
  QQFetchLike,
  QQGatewayResponse,
  QQGuildChannelInfo,
  QQGuildDmsSession,
  QQGuildInfo,
  QQMediaFileType,
  QQMediaImageCompleteResponse,
  QQMediaImagePrepareResponse,
  QQMessageSendResponse,
  QQOutboundV1Message,
  QQOutboundV2Message,
  QQUploadedMediaImage,
  QQUploadFileResponse,
  QQUserPayload,
} from './types.ts'

const MILLISECONDS_PER_SECOND = 1_000
const MEBIBYTE = 1024 * 1024
const TOKEN_REFRESH_LEAD_SECONDS = 40
const MIN_TOKEN_REFRESH_DELAY_MS = 1_000
const DEFAULT_TOKEN_EXPIRES_IN_SECONDS = 7_200
const MD5_10M_LIMIT_BYTES = 10_002_432
const CHUNK_PART_RETRY_ERR_CODE = 40093001
const MEDIA_IMAGE_QUOTA_FULL_ERR_CODE = 40035007
const MEDIA_IMAGE_POOL_LIMIT = 100
const MEDIA_IMAGE_URI_PREFIX = 'qqbot-media://image/v1/'
const MEDIA_IMAGES_PREPARE_PATH = '/v2/media-images/prepare'
const MEDIA_IMAGES_COMPLETE_PATH = '/v2/media-images/complete'
const TRACE_ID_HEADER = 'x-tps-trace-id'
const HEADER_AUTHORIZATION = 'Authorization'
const HEADER_UNION_APPID = 'X-Union-Appid'
const HEADER_CONTENT_TYPE = 'Content-Type'
const CONTENT_TYPE_JSON = 'application/json'
const AUTH_SCHEME_QQBOT = 'QQBot'
const SANDBOX_HOST_PREFIX = 'sandbox.'
const OFFICIAL_API_HOSTNAME = 'api.sgroup.qq.com'
const SANDBOX_REWRITE_HOSTS: ReadonlySet<string> = new Set([
  OFFICIAL_API_HOSTNAME,
  'api.bot.qq.com',
])
const TRAILING_SLASHES_PATTERN = /\/+$/
const DEFAULT_PART_BLOCK_SIZE = 10 * MEBIBYTE
const CHUNK_FINISH_MAX_RETRIES = 2
const HTTP_STATUS_NETWORK_ERROR = 0
const HTTP_STATUS_BAD_GATEWAY = 502
const DEFAULT_INTERACTION_ACK_CODE = 0
const DEFAULT_IMAGE_MIME = 'image/png'
const DEFAULT_IMAGE_EXT = 'png'
const DEFAULT_IMAGE_BASENAME = 'image'
const HIDE_TIP_QUERY = '?hidetip=true'
const HASH_ALGORITHM_MD5 = 'md5'
const HASH_ALGORITHM_SHA1 = 'sha1'
const HEX_ENCODING = 'hex'
const ERROR_MESSAGE_FIELDS = ['message', 'msg', 'error'] as const

/** Structured error thrown by {@link QQApiClient} and {@link QQTokenManager}. */
export class QQApiError extends Error {
  readonly status: number
  readonly errCode: number | undefined
  readonly traceId: string | undefined

  constructor(
    message: string,
    options: {
      readonly status: number
      readonly errCode?: number
      readonly traceId?: string
      readonly cause?: unknown
    },
  ) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined)
    this.name = 'QQApiError'
    this.status = options.status
    this.errCode = options.errCode
    this.traceId = options.traceId
  }
}

/**
 * Rewrite official QQ production API hosts to their sandbox equivalents when `isSandbox` is true,
 * strictly avoiding double `sandbox.sandbox.` prefixes.
 */
export function resolveQQApiBaseUrl(endpoint: string, isSandbox: boolean): string {
  const trimmed = endpoint.trim().replace(TRAILING_SLASHES_PATTERN, '')
  if (!isSandbox) return trimmed
  try {
    const parsed = new URL(trimmed)
    const lowerHost = parsed.hostname.toLowerCase()
    if (lowerHost.startsWith(SANDBOX_HOST_PREFIX) || !SANDBOX_REWRITE_HOSTS.has(lowerHost)) {
      return trimmed
    }
    parsed.hostname = `${SANDBOX_HOST_PREFIX}${parsed.hostname}`
    return parsed.toString().replace(TRAILING_SLASHES_PATTERN, '')
  } catch {
    return trimmed
  }
}

function rewriteGatewayUrlForEndpoint(
  gatewayUrl: string,
  baseUrl: string,
  isSandbox: boolean,
): string {
  if (!isSandbox && baseUrl === DEFAULT_QQ_ENDPOINT) {
    return gatewayUrl
  }
  try {
    const parsedGatewayUrl = new URL(gatewayUrl)
    const parsedApiUrl = new URL(baseUrl)
    if (parsedGatewayUrl.hostname.toLowerCase() === OFFICIAL_API_HOSTNAME) {
      parsedGatewayUrl.hostname = parsedApiUrl.hostname
    }
    return parsedGatewayUrl.toString()
  } catch {
    return gatewayUrl
  }
}

function extractNumericErrorCode(payload: unknown): number | undefined {
  if (typeof payload !== 'object' || payload === null) return undefined
  const record = payload as Record<string, unknown>
  const rawCode = record.err_code ?? record.code
  if (typeof rawCode === 'number' && Number.isFinite(rawCode)) return rawCode
  if (typeof rawCode === 'string' && rawCode.trim().length > 0) {
    const parsedCode = Number(rawCode)
    if (Number.isFinite(parsedCode)) return parsedCode
  }
  return undefined
}

function extractErrorMessage(payload: unknown, fallback: string): string {
  if (typeof payload !== 'object' || payload === null) return fallback
  const record = payload as Record<string, unknown>
  for (const fieldName of ERROR_MESSAGE_FIELDS) {
    const value = record[fieldName]
    if (typeof value === 'string' && value.trim().length > 0) return value
  }
  return fallback
}

function computeHashHex(algorithm: string, bytes: Uint8Array): string {
  return createHash(algorithm).update(bytes).digest(HEX_ENCODING)
}

function computeBufferHashes(bytes: Uint8Array): {
  readonly md5: string
  readonly sha1: string
  readonly md5_10m: string
} {
  const md5 = computeHashHex(HASH_ALGORITHM_MD5, bytes)
  const sha1 = computeHashHex(HASH_ALGORITHM_SHA1, bytes)
  const md5_10m =
    bytes.byteLength <= MD5_10M_LIMIT_BYTES
      ? md5
      : computeHashHex(HASH_ALGORITHM_MD5, bytes.subarray(0, MD5_10M_LIMIT_BYTES))
  return { md5, sha1, md5_10m }
}

function formatErrorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error)
}

function buildTimeoutRequestSignal(timeoutMs: number, callerSignal?: AbortSignal): AbortSignal {
  const timeoutSignal = AbortSignal.timeout(timeoutMs)
  return callerSignal ? AbortSignal.any([callerSignal, timeoutSignal]) : timeoutSignal
}

function parseJsonOrText(rawText: string): unknown {
  try {
    return JSON.parse(rawText) as unknown
  } catch {
    return rawText
  }
}

function buildHideTipQuery(shouldHideTip: boolean): string {
  return shouldHideTip ? HIDE_TIP_QUERY : ''
}

/** Options accepted by {@link QQTokenManager}. */
export interface QQTokenManagerOptions {
  readonly ctx: Context
  readonly config: QQConfig
  readonly fetchImpl?: QQFetchLike
  readonly secretLookup?: QQSecretLookupFn
  readonly now?: () => number
}

/**
 * Single-flight `AppAccessToken` cache with proactive background refresh
 * (`expires_in - 40s`) and clean timer disposal.
 */
export class QQTokenManager {
  private readonly ctx: Context
  private readonly config: QQConfig
  private readonly fetchImpl: QQFetchLike
  private readonly secretLookup: QQSecretLookupFn | undefined
  private readonly now: () => number
  private cachedToken: string | null = null
  private expiresAtMs = 0
  private inflight: Promise<string> | null = null
  private refreshTimer: ReturnType<typeof setTimeout> | null = null
  private isDisposed = false

  constructor(options: QQTokenManagerOptions) {
    this.ctx = options.ctx
    this.config = options.config
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch
    this.secretLookup = options.secretLookup
    this.now = options.now ?? Date.now
  }

  /** Latest cached token exposed solely for diagnostic secret scrubbing. */
  get cachedTokenForRedaction(): string | undefined {
    return this.cachedToken ?? undefined
  }

  /**
   * Return a valid cached `AppAccessToken` or fetch a fresh one in single-flight mode.
   */
  async getToken(options?: {
    readonly forceRefresh?: boolean
    readonly signal?: AbortSignal
  }): Promise<string> {
    if (!options?.forceRefresh && this.cachedToken !== null && this.now() < this.expiresAtMs) {
      return this.cachedToken
    }
    if (this.inflight !== null) {
      return this.inflight
    }
    const refreshPromise = this.fetchFreshToken(options?.signal).finally(() => {
      if (this.inflight === refreshPromise) this.inflight = null
    })
    this.inflight = refreshPromise
    return refreshPromise
  }

  /** Stop proactive refresh timers and drop cached credentials. */
  dispose(): void {
    this.isDisposed = true
    if (this.refreshTimer !== null) {
      clearTimeout(this.refreshTimer)
      this.refreshTimer = null
    }
    this.cachedToken = null
    this.expiresAtMs = 0
    this.inflight = null
  }

  private async fetchFreshToken(signal?: AbortSignal): Promise<string> {
    const clientSecret = resolveQQSecret(this.ctx, this.config.secret, this.secretLookup)
    const secrets = [clientSecret, this.cachedToken ?? undefined]
    const requestSignal = buildTimeoutRequestSignal(this.config.requestTimeoutMs, signal)
    let response: Response
    try {
      response = await this.fetchImpl(this.config.tokenEndpoint, {
        method: 'POST',
        headers: { [HEADER_CONTENT_TYPE]: CONTENT_TYPE_JSON },
        body: JSON.stringify({
          appId: this.config.appId,
          clientSecret,
        }),
        signal: requestSignal,
      })
    } catch (error: unknown) {
      throw new QQApiError(
        sanitizeQQErrorMessage(`QQ token request failed: ${formatErrorMessage(error)}`, secrets),
        {
          status: HTTP_STATUS_NETWORK_ERROR,
          cause: error,
        },
      )
    }

    const traceId = response.headers.get(TRACE_ID_HEADER) ?? undefined
    const body = (await response.json().catch(() => null)) as QQAccessTokenResponse | null
    if (!response.ok || typeof body?.access_token !== 'string' || body.access_token.length === 0) {
      const errCode = extractNumericErrorCode(body)
      const message = sanitizeQQErrorMessage(
        extractErrorMessage(body, `QQ token fetch failed (HTTP ${response.status})`),
        secrets,
      )
      throw new QQApiError(message, { status: response.status, errCode, traceId })
    }

    const parsedExpiresInSeconds = Number(body.expires_in)
    const effectiveSeconds =
      Number.isFinite(parsedExpiresInSeconds) && parsedExpiresInSeconds > 0
        ? parsedExpiresInSeconds
        : DEFAULT_TOKEN_EXPIRES_IN_SECONDS
    const refreshDelayMs = Math.max(
      MIN_TOKEN_REFRESH_DELAY_MS,
      (effectiveSeconds - TOKEN_REFRESH_LEAD_SECONDS) * MILLISECONDS_PER_SECOND,
    )

    this.cachedToken = body.access_token
    this.expiresAtMs = this.now() + refreshDelayMs
    this.scheduleRefresh(refreshDelayMs)
    return body.access_token
  }

  private scheduleRefresh(delayMs: number): void {
    if (this.isDisposed) return
    if (this.refreshTimer !== null) {
      clearTimeout(this.refreshTimer)
    }
    this.refreshTimer = setTimeout(() => {
      this.refreshTimer = null
      if (this.isDisposed) return
      void this.getToken({ forceRefresh: true }).catch(() => undefined)
    }, delayMs)
    this.refreshTimer.unref?.()
  }
}

/** Options accepted by {@link QQApiClient}. */
export interface QQApiClientOptions {
  readonly ctx: Context
  readonly config: QQConfig
  readonly tokenManager: QQTokenManager
  readonly fetchImpl?: QQFetchLike
  readonly secretLookup?: QQSecretLookupFn
}

/** Parameters for uploading media via v2 `/files`. */
export interface QQUploadFileParams {
  readonly fileType: QQMediaFileType
  readonly url?: string
  readonly fileDataBase64?: string
  readonly srvSendMsg?: boolean
}

/** Parameters for 3-phase COS chunked file upload. */
export interface QQChunkedUploadParams {
  readonly fileType: QQMediaFileType
  readonly fileName: string
  readonly bytes: Uint8Array
}

/**
 * Typed REST client covering QQ Open Platform v2 (Group/C2C/COS/MediaImage)
 * and v1 (Guild/DMS) endpoints.
 */
export class QQApiClient {
  readonly baseUrl: string
  private readonly ctx: Context
  private readonly config: QQConfig
  private readonly tokenManager: QQTokenManager
  private readonly fetchImpl: QQFetchLike
  private readonly secretLookup: QQSecretLookupFn | undefined
  private readonly mediaImagePool: string[] = []

  constructor(options: QQApiClientOptions) {
    this.ctx = options.ctx
    this.config = options.config
    this.tokenManager = options.tokenManager
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch
    this.secretLookup = options.secretLookup
    this.baseUrl = resolveQQApiBaseUrl(options.config.endpoint, options.config.isSandbox)
  }

  /** Fetch authenticated bot identity profile (`GET /users/@me`). */
  async getCurrentUser(signal?: AbortSignal): Promise<QQUserPayload> {
    return this.request<QQUserPayload>('GET', '/users/@me', undefined, signal)
  }

  /** Fetch WebSocket gateway URL (`GET /gateway`) adjusted for sandbox/custom endpoint. */
  async getGateway(signal?: AbortSignal): Promise<QQGatewayResponse> {
    const response = await this.request<QQGatewayResponse>('GET', '/gateway', undefined, signal)
    return {
      url: rewriteGatewayUrlForEndpoint(response.url, this.baseUrl, this.config.isSandbox),
    }
  }

  /** Send a v2 Group message (`POST /v2/groups/{groupOpenid}/messages`). */
  async sendGroupMessage(
    groupOpenid: string,
    payload: QQOutboundV2Message,
    signal?: AbortSignal,
  ): Promise<QQMessageSendResponse> {
    return this.request<QQMessageSendResponse>(
      'POST',
      `/v2/groups/${encodeURIComponent(groupOpenid)}/messages`,
      payload,
      signal,
    )
  }

  /** Send a v2 C2C private message (`POST /v2/users/{userOpenid}/messages`). */
  async sendC2CMessage(
    userOpenid: string,
    payload: QQOutboundV2Message,
    signal?: AbortSignal,
  ): Promise<QQMessageSendResponse> {
    return this.request<QQMessageSendResponse>(
      'POST',
      `/v2/users/${encodeURIComponent(userOpenid)}/messages`,
      payload,
      signal,
    )
  }

  /** Upload media via URL or Base64 to a Group (`POST /v2/groups/{groupOpenid}/files`). */
  async uploadGroupFile(
    groupOpenid: string,
    params: QQUploadFileParams,
    signal?: AbortSignal,
  ): Promise<QQUploadFileResponse> {
    return this.request<QQUploadFileResponse>(
      'POST',
      `/v2/groups/${encodeURIComponent(groupOpenid)}/files`,
      this.buildUploadFileBody(params),
      signal,
    )
  }

  /** Upload media via URL or Base64 to a C2C user (`POST /v2/users/{userOpenid}/files`). */
  async uploadC2CFile(
    userOpenid: string,
    params: QQUploadFileParams,
    signal?: AbortSignal,
  ): Promise<QQUploadFileResponse> {
    return this.request<QQUploadFileResponse>(
      'POST',
      `/v2/users/${encodeURIComponent(userOpenid)}/files`,
      this.buildUploadFileBody(params),
      signal,
    )
  }

  /** Execute 3-phase COS chunked upload for a Group target. */
  async uploadGroupFileChunked(
    groupOpenid: string,
    params: QQChunkedUploadParams,
    signal?: AbortSignal,
  ): Promise<QQUploadFileResponse> {
    return this.uploadChunkedFile(`/v2/groups/${encodeURIComponent(groupOpenid)}`, params, signal)
  }

  /** Execute 3-phase COS chunked upload for a C2C target. */
  async uploadC2CFileChunked(
    userOpenid: string,
    params: QQChunkedUploadParams,
    signal?: AbortSignal,
  ): Promise<QQUploadFileResponse> {
    return this.uploadChunkedFile(`/v2/users/${encodeURIComponent(userOpenid)}`, params, signal)
  }

  /**
   * Upload an inline Markdown image material via `/v2/media-images/prepare` -> presigned PUT
   * -> `/v2/media-images/complete`, automatically evicting oldest pooled materials on `40035007`.
   */
  async uploadMarkdownInlineImage(
    bytes: Uint8Array,
    filename?: string,
    signal?: AbortSignal,
  ): Promise<QQUploadedMediaImage> {
    const probed = probeImageMetadata(bytes)
    const contentType = probed?.mime ?? DEFAULT_IMAGE_MIME
    const extension = probed?.ext ?? DEFAULT_IMAGE_EXT
    const resolvedName =
      filename !== undefined && filename.length > 0
        ? filename
        : `${DEFAULT_IMAGE_BASENAME}.${extension}`
    const preparePayload = {
      file_name: resolvedName,
      file_size: bytes.byteLength,
      content_type: contentType,
      md5: computeHashHex(HASH_ALGORITHM_MD5, bytes),
    }

    const prepared = await this.prepareMediaImageWithEviction(preparePayload, signal)
    await this.putPresignedBinary(
      prepared.upload_url,
      bytes,
      {
        [HEADER_CONTENT_TYPE]: prepared.content_type ?? contentType,
        ...(prepared.headers ?? {}),
      },
      signal,
    )

    const completed = await this.request<QQMediaImageCompleteResponse>(
      'POST',
      MEDIA_IMAGES_COMPLETE_PATH,
      { image_id: prepared.image_id },
      signal,
    )

    const mediaUrl = completed.media_url ?? completed.uri ?? completed.url ?? ''
    if (!mediaUrl.startsWith(MEDIA_IMAGE_URI_PREFIX)) {
      throw new QQApiError(
        `QQ media-image complete returned unexpected URI: ${mediaUrl || '<empty>'}`,
        { status: HTTP_STATUS_BAD_GATEWAY },
      )
    }

    const imageId = completed.image_id ?? prepared.image_id
    this.recordPooledMediaImage(imageId)

    return {
      imageId,
      mediaUrl,
      width: completed.width ?? probed?.width ?? 0,
      height: completed.height ?? probed?.height ?? 0,
    }
  }

  /**
   * Delete an uploaded inline Markdown image material (`DELETE /v2/media-images/{id}/delete`).
   */
  async deleteMediaImage(imageId: string, signal?: AbortSignal): Promise<void> {
    this.removePooledMediaImage(imageId)
    await this.request<unknown>(
      'DELETE',
      `/v2/media-images/${encodeURIComponent(imageId)}/delete`,
      undefined,
      signal,
    )
  }

  /**
   * Best-effort recycle a temporary Markdown inline image material without throwing.
   */
  async recycleMarkdownInlineImage(imageId: string, signal?: AbortSignal): Promise<void> {
    try {
      await this.deleteMediaImage(imageId, signal)
    } catch {
      this.recordPooledMediaImage(imageId)
    }
  }

  /** Delete a v2 Group message (`DELETE /v2/groups/{groupOpenid}/messages/{messageId}`). */
  async deleteGroupMessage(
    groupOpenid: string,
    messageId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.request<unknown>(
      'DELETE',
      `/v2/groups/${encodeURIComponent(groupOpenid)}/messages/${encodeURIComponent(messageId)}`,
      undefined,
      signal,
    )
  }

  /** Delete a v2 C2C message (`DELETE /v2/users/{userOpenid}/messages/{messageId}`). */
  async deleteC2CMessage(
    userOpenid: string,
    messageId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.request<unknown>(
      'DELETE',
      `/v2/users/${encodeURIComponent(userOpenid)}/messages/${encodeURIComponent(messageId)}`,
      undefined,
      signal,
    )
  }

  /** Mute or unmute a Group member via `/v2/groups/{groupOpenid}/members/{memberOpenid}/mute`. */
  async muteGroupMember(
    groupOpenid: string,
    memberOpenid: string,
    durationSeconds: number,
    signal?: AbortSignal,
  ): Promise<void> {
    const muteSeconds = Math.max(0, Math.floor(durationSeconds))
    await this.request<unknown>(
      'PUT',
      `/v2/groups/${encodeURIComponent(groupOpenid)}/members/${encodeURIComponent(memberOpenid)}/mute`,
      { mute_seconds: String(muteSeconds) },
      signal,
    )
  }

  /** Approve or reject a Group join request. */
  async resolveGroupJoinRequest(
    groupOpenid: string,
    joinRequestId: string,
    shouldApprove: boolean,
    reason?: string,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.request<unknown>(
      'PUT',
      `/v2/groups/${encodeURIComponent(groupOpenid)}/join_requests/${encodeURIComponent(joinRequestId)}`,
      {
        approve: shouldApprove,
        ...(reason !== undefined && reason.length > 0 ? { reason } : {}),
      },
      signal,
    )
  }

  /** Acknowledge an `INTERACTION_CREATE` callback (`PUT /interactions/{id}` `{ code: 0 }`). */
  async acknowledgeInteraction(
    interactionId: string,
    code = DEFAULT_INTERACTION_ACK_CODE,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.request<unknown>(
      'PUT',
      `/interactions/${encodeURIComponent(interactionId)}`,
      { code },
      signal,
    )
  }

  /** Send a v1 Guild channel message (`POST /channels/{channelId}/messages`), supporting JSON or `FormData`. */
  async sendGuildChannelMessage(
    channelId: string,
    payload: QQOutboundV1Message | FormData,
    signal?: AbortSignal,
  ): Promise<QQMessageSendResponse> {
    return this.request<QQMessageSendResponse>(
      'POST',
      `/channels/${encodeURIComponent(channelId)}/messages`,
      payload,
      signal,
    )
  }

  /** Send a v1 Guild DMS message (`POST /dms/{guildId}/messages`), supporting JSON or `FormData`. */
  async sendGuildDmsMessage(
    dmGuildId: string,
    payload: QQOutboundV1Message | FormData,
    signal?: AbortSignal,
  ): Promise<QQMessageSendResponse> {
    return this.request<QQMessageSendResponse>(
      'POST',
      `/dms/${encodeURIComponent(dmGuildId)}/messages`,
      payload,
      signal,
    )
  }

  /** Create a v1 Guild DMS session (`POST /users/@me/dms`). */
  async createGuildDms(
    recipientId: string,
    sourceGuildId: string,
    signal?: AbortSignal,
  ): Promise<QQGuildDmsSession> {
    return this.request<QQGuildDmsSession>(
      'POST',
      '/users/@me/dms',
      { recipient_id: recipientId, source_guild_id: sourceGuildId },
      signal,
    )
  }

  /** Delete a v1 Guild channel message (`DELETE /channels/{channelId}/messages/{messageId}`). */
  async deleteGuildChannelMessage(
    channelId: string,
    messageId: string,
    shouldHideTip = false,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.request<unknown>(
      'DELETE',
      `/channels/${encodeURIComponent(channelId)}/messages/${encodeURIComponent(messageId)}${buildHideTipQuery(shouldHideTip)}`,
      undefined,
      signal,
    )
  }

  /** Delete a v1 Guild DMS message (`DELETE /dms/{guildId}/messages/{messageId}`). */
  async deleteGuildDmsMessage(
    dmGuildId: string,
    messageId: string,
    shouldHideTip = false,
    signal?: AbortSignal,
  ): Promise<void> {
    await this.request<unknown>(
      'DELETE',
      `/dms/${encodeURIComponent(dmGuildId)}/messages/${encodeURIComponent(messageId)}${buildHideTipQuery(shouldHideTip)}`,
      undefined,
      signal,
    )
  }

  /** Fetch v1 Guild metadata (`GET /guilds/{guildId}`). */
  async getGuild(guildId: string, signal?: AbortSignal): Promise<QQGuildInfo> {
    return this.request<QQGuildInfo>(
      'GET',
      `/guilds/${encodeURIComponent(guildId)}`,
      undefined,
      signal,
    )
  }

  /** Fetch v1 Guild Channel metadata (`GET /channels/{channelId}`). */
  async getGuildChannel(channelId: string, signal?: AbortSignal): Promise<QQGuildChannelInfo> {
    return this.request<QQGuildChannelInfo>(
      'GET',
      `/channels/${encodeURIComponent(channelId)}`,
      undefined,
      signal,
    )
  }

  private async prepareMediaImageWithEviction(
    preparePayload: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
  ): Promise<QQMediaImagePrepareResponse> {
    try {
      return await this.request<QQMediaImagePrepareResponse>(
        'POST',
        MEDIA_IMAGES_PREPARE_PATH,
        preparePayload,
        signal,
      )
    } catch (error: unknown) {
      if (!(error instanceof QQApiError) || error.errCode !== MEDIA_IMAGE_QUOTA_FULL_ERR_CODE) {
        throw error
      }
      const evictedId = this.mediaImagePool.shift()
      if (evictedId === undefined) throw error
      await this.deleteMediaImage(evictedId, signal).catch(() => undefined)
      return this.request<QQMediaImagePrepareResponse>(
        'POST',
        MEDIA_IMAGES_PREPARE_PATH,
        preparePayload,
        signal,
      )
    }
  }

  private buildUploadFileBody(params: QQUploadFileParams): Record<string, unknown> {
    return {
      file_type: params.fileType,
      srv_send_msg: params.srvSendMsg ?? false,
      ...(params.url !== undefined ? { url: params.url } : {}),
      ...(params.fileDataBase64 !== undefined ? { file_data: params.fileDataBase64 } : {}),
    }
  }

  private async uploadChunkedFile(
    targetPrefix: string,
    params: QQChunkedUploadParams,
    signal?: AbortSignal,
  ): Promise<QQUploadFileResponse> {
    const hashes = computeBufferHashes(params.bytes)
    const prepareBody: QQChunkedUploadPrepareRequest = {
      file_type: params.fileType,
      file_name: params.fileName,
      file_size: params.bytes.byteLength,
      md5: hashes.md5,
      sha1: hashes.sha1,
      md5_10m: hashes.md5_10m,
    }
    const prepared = await this.request<QQChunkedUploadPrepareResponse>(
      'POST',
      `${targetPrefix}/upload_prepare`,
      prepareBody,
      signal,
    )

    const blockSize =
      prepared.block_size !== undefined && prepared.block_size > 0
        ? prepared.block_size
        : DEFAULT_PART_BLOCK_SIZE

    for (const part of prepared.parts) {
      const partIndex = part.index >= 1 ? part.index - 1 : 0
      const start = partIndex * blockSize
      const end = Math.min(params.bytes.byteLength, start + blockSize)
      const chunkBytes = params.bytes.subarray(start, end)
      await this.putPresignedBinary(part.presigned_url, chunkBytes, {}, signal)
      await this.finishChunkedPart(targetPrefix, prepared.upload_id, part.index, chunkBytes, signal)
    }

    return this.request<QQUploadFileResponse>(
      'POST',
      `${targetPrefix}/files`,
      { upload_id: prepared.upload_id },
      signal,
    )
  }

  private async finishChunkedPart(
    targetPrefix: string,
    uploadId: string,
    index: number,
    chunkBytes: Uint8Array,
    signal?: AbortSignal,
  ): Promise<void> {
    const md5 = computeHashHex(HASH_ALGORITHM_MD5, chunkBytes)
    for (let attempt = 0; attempt <= CHUNK_FINISH_MAX_RETRIES; attempt += 1) {
      try {
        await this.request<unknown>(
          'POST',
          `${targetPrefix}/upload_part_finish`,
          { upload_id: uploadId, index, block_size: chunkBytes.byteLength, md5 },
          signal,
        )
        return
      } catch (error: unknown) {
        const shouldRetry =
          error instanceof QQApiError &&
          error.errCode === CHUNK_PART_RETRY_ERR_CODE &&
          attempt < CHUNK_FINISH_MAX_RETRIES
        if (!shouldRetry) throw error
      }
    }
  }

  private recordPooledMediaImage(imageId: string): void {
    this.removePooledMediaImage(imageId)
    while (this.mediaImagePool.length >= MEDIA_IMAGE_POOL_LIMIT) {
      this.mediaImagePool.shift()
    }
    this.mediaImagePool.push(imageId)
  }

  private removePooledMediaImage(imageId: string): void {
    const existingIndex = this.mediaImagePool.indexOf(imageId)
    if (existingIndex >= 0) this.mediaImagePool.splice(existingIndex, 1)
  }

  private async putPresignedBinary(
    url: string,
    bytes: Uint8Array,
    headers: Readonly<Record<string, string>>,
    signal?: AbortSignal,
  ): Promise<void> {
    const body = new Blob([Uint8Array.from(bytes)])
    const requestSignal = buildTimeoutRequestSignal(this.config.requestTimeoutMs, signal)
    const response = await this.fetchImpl(url, {
      method: 'PUT',
      headers,
      body,
      signal: requestSignal,
    })
    if (!response.ok) {
      throw new QQApiError(`QQ presigned upload failed (HTTP ${response.status})`, {
        status: response.status,
      })
    }
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    signal?: AbortSignal,
  ): Promise<T> {
    const token = await this.tokenManager.getToken({ signal })
    const isFormData = body instanceof FormData
    const headers: Record<string, string> = {
      [HEADER_AUTHORIZATION]: `${AUTH_SCHEME_QQBOT} ${token}`,
      [HEADER_UNION_APPID]: this.config.appId,
    }
    let requestBody: string | FormData | undefined
    if (isFormData) {
      requestBody = body
    } else if (body !== undefined) {
      headers[HEADER_CONTENT_TYPE] = CONTENT_TYPE_JSON
      requestBody = JSON.stringify(body)
    }

    const secrets = collectQQSecretsForScrubbing(this.ctx, this.config, [token], this.secretLookup)
    const url = `${this.baseUrl}${path}`
    const requestSignal = buildTimeoutRequestSignal(this.config.requestTimeoutMs, signal)

    let response: Response
    try {
      response = await this.fetchImpl(url, {
        method,
        headers,
        body: requestBody,
        signal: requestSignal,
      })
    } catch (error: unknown) {
      throw new QQApiError(
        sanitizeQQErrorMessage(
          `QQ API ${method} ${path} failed: ${formatErrorMessage(error)}`,
          secrets,
        ),
        {
          status: HTTP_STATUS_NETWORK_ERROR,
          cause: error,
        },
      )
    }

    const traceId = response.headers.get(TRACE_ID_HEADER) ?? undefined
    const rawText = await response.text()
    const responseBody = rawText.length > 0 ? parseJsonOrText(rawText) : {}

    if (!response.ok) {
      const errCode = extractNumericErrorCode(responseBody)
      const message = sanitizeQQErrorMessage(
        extractErrorMessage(
          responseBody,
          `QQ API ${method} ${path} failed (HTTP ${response.status})`,
        ),
        secrets,
      )
      throw new QQApiError(message, { status: response.status, errCode, traceId })
    }

    return responseBody as T
  }
}
