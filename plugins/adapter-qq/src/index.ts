/**
 * Public entrypoint for `@elysia-ai/plugin-adapter-qq`: official QQ Open Platform bot
 * adapter supporting Group, C2C, Guild, and Guild DMS over WebSocket or Ed25519 Webhook,
 * 3-phase COS chunked uploads, Markdown inline image materials, and native buttons.
 */

import { type Context, definePlugin, type PluginDefinition } from '@elysia-ai/kernel'
import { type QQConfig, QQConfigSchema } from './config.ts'
import { QQMode } from './types.ts'
import { QQWebhookAdapter, type QQWebhookAdapterOptions } from './webhook-adapter.ts'
import { QQWsAdapter, type QQWsAdapterOptions } from './ws-adapter.ts'

const QQ_PLUGIN_NAME = 'adapter-qq'
const LIFECYCLE_EFFECT_LABEL = `${QQ_PLUGIN_NAME}:abort-signal`

export {
  QQApiClient,
  type QQApiClientOptions,
  QQApiError,
  type QQChunkedUploadParams,
  QQTokenManager,
  type QQTokenManagerOptions,
  type QQUploadFileParams,
  resolveQQApiBaseUrl,
} from './api-client.ts'
export { QQBot, type QQBotOptions, type QQFetchAttachmentOptions } from './bot.ts'
export {
  encodeQQC2CTarget,
  encodeQQGroupTarget,
  encodeQQGuildChannelTarget,
  encodeQQGuildDmsTarget,
  type ParsedQQTarget,
  parseQQChannelId,
  QQ_DMS_CHANNEL_PREFIX,
  QQ_GUILD_CHANNEL_PREFIX,
  QQ_PRIVATE_CHANNEL_PREFIX,
  stripQQGuildPrefix,
} from './channel-codec.ts'
export {
  collectQQSecretsForScrubbing,
  createQQSecretLookup,
  DEFAULT_QQ_ALLOWED_MEDIA_HOSTS,
  DEFAULT_QQ_BASE64_IMAGE_MAX_MIB,
  DEFAULT_QQ_ENDPOINT,
  DEFAULT_QQ_EVENT_DEDUPE_CAPACITY,
  DEFAULT_QQ_EVENT_DEDUPE_TTL_MS,
  DEFAULT_QQ_HEARTBEAT_TIMEOUT_MS,
  DEFAULT_QQ_RECONNECT_BASE_DELAY_MS,
  DEFAULT_QQ_RECONNECT_MAX_DELAY_MS,
  DEFAULT_QQ_REQUEST_TIMEOUT_MS,
  DEFAULT_QQ_TOKEN_ENDPOINT,
  DEFAULT_QQ_WEBHOOK_HOST,
  DEFAULT_QQ_WEBHOOK_MAX_BODY_BYTES,
  DEFAULT_QQ_WEBHOOK_PATH,
  DEFAULT_QQ_WEBHOOK_PORT,
  isLoopbackBindHost,
  QQ_CAPABILITIES,
  QQ_PLATFORM,
  type QQConfig,
  type QQConfigInput,
  QQConfigSchema,
  type QQMessagingConfig,
  QQMessagingConfigSchema,
  type QQSecretLookupFn,
  type QQWebhookConfig,
  QQWebhookConfigSchema,
  type QQWsConfig,
  QQWsConfigSchema,
  resolveQQSecret,
  sanitizeQQError,
  sanitizeQQErrorMessage,
  scrubQQSecrets,
} from './config.ts'
export {
  deriveEd25519Seed,
  parseJsonObject,
  signQQWebhookChallenge,
  verifyQQWebhookSignature,
} from './crypto.ts'
export { type QQEncoderHost, QQMessageEncoder } from './encoder.ts'
export { type ProbedImageMetadata, probeImageMetadata } from './image-probe.ts'
export { dispatchQQEvent, parseQQTimestamp, type QQInboundHost } from './inbound.ts'
export {
  BoundedEventDeduplicator,
  DEFAULT_REF_CACHE_MAX_ENTRIES,
  DEFAULT_REF_CACHE_TTL_MS,
  type EventDeduplicatorOptions,
  extractQuotedReferenceFromExt,
  extractReferenceFromExt,
  MessageReferenceCache,
  PASSIVE_REPLY_TTL_MS,
  PassiveReplyTracker,
} from './state-caches.ts'
export {
  DEFAULT_QQ_INTENTS,
  type QQAccessTokenResponse,
  type QQAddressVerificationData,
  type QQAddressVerificationResponse,
  type QQArkBody,
  type QQAttachment,
  QQBotType,
  type QQCardBody,
  type QQChunkedUploadPart,
  type QQChunkedUploadPrepareRequest,
  type QQChunkedUploadPrepareResponse,
  type QQEmbedBody,
  type QQFetchLike,
  type QQGatewayPayload,
  type QQGatewayResponse,
  type QQGroupMemberEventPayload,
  type QQGroupOrC2CMessagePayload,
  type QQGuildChannelInfo,
  type QQGuildDmsSession,
  type QQGuildInfo,
  type QQGuildMemberEventPayload,
  type QQGuildMessagePayload,
  type QQHelloData,
  QQIntents,
  type QQInteractionPayload,
  type QQKeyboardBody,
  type QQKeyboardButton,
  type QQKeyboardButtonAction,
  type QQKeyboardRow,
  type QQMarkdownBody,
  QQMediaFileType,
  type QQMediaImageCompleteResponse,
  type QQMediaImagePrepareResponse,
  type QQMemberPayload,
  type QQMessageDeletePayload,
  type QQMessageElement,
  type QQMessageScene,
  type QQMessageSendResponse,
  QQMessageType,
  QQMode,
  QQOpcode,
  type QQOutboundV1Message,
  type QQOutboundV2Message,
  type QQPassiveReplyToken,
  type QQReadyData,
  type QQRequestEventPayload,
  type QQUploadedMediaImage,
  type QQUploadFileResponse,
  type QQUserPayload,
} from './types.ts'
export {
  QQWebhookAdapter,
  type QQWebhookAdapterOptions,
  type QQWebuiFetchApp,
  type QQWebuiHttpHostSeam,
  type QQWebuiPublicAppOptions,
} from './webhook-adapter.ts'
export { QQWsAdapter, type QQWsAdapterOptions } from './ws-adapter.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-adapter-qq`. */
export const QQ_ADAPTER_PACKAGE_NAME = '@elysia-ai/plugin-adapter-qq' as const

/** Union of concrete QQ inbound adapter implementations. */
export type QQAdapter = QQWebhookAdapter | QQWsAdapter

/** Unified optional runtime/test overrides accepted by {@link createQQAdapter}. */
export type QQAdapterOptions = QQWebhookAdapterOptions & QQWsAdapterOptions

/**
 * Instantiate the concrete QQ adapter (`websocket` or `webhook`) matching `config.mode`.
 */
export function createQQAdapter(
  ctx: Context,
  config: QQConfig,
  options: QQAdapterOptions = {},
): QQAdapter {
  if (config.mode === QQMode.WEBHOOK) {
    return new QQWebhookAdapter(ctx, config, options)
  }
  return new QQWsAdapter(ctx, config, options)
}

/**
 * Declarative Elysia-AI L6 plugin mounting `@elysia-ai/plugin-adapter-qq` onto `ctx.protocol`.
 */
export const qqAdapterPlugin: PluginDefinition<QQConfig> = definePlugin({
  name: QQ_PLUGIN_NAME,
  inject: ['protocol'] as const,
  Config: QQConfigSchema,
  reusable: true,
  async apply(ctx, config) {
    const adapter = createQQAdapter(ctx, config)
    const controller = new AbortController()
    ctx.protocol.registerAdapter(adapter)
    ctx.effect(() => {
      return () => {
        controller.abort()
      }
    }, LIFECYCLE_EFFECT_LABEL)
    await adapter.start(controller.signal)
  },
})

export default qqAdapterPlugin
