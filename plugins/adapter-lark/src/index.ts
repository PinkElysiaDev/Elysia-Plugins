/**
 * Public entrypoint for `@elysia-ai/plugin-adapter-lark`: official Lark/Feishu Open Platform
 * adapter plugin supporting single-flight `tenant_access_token` management, dual Webhook
 * (HMAC/SHA-256 signature, `verification_token`, AES-256-CBC decryption, `url_verification`,
 * bounded LRU `event_id` deduplication) and long-connection WS modes, Interactive Card v2
 * throttled streaming `PATCH` updates, interactive button callbacks, threads, and enterprise
 * group role normalization.
 */

import { type Context, definePlugin, type PluginDefinition } from '@elysia-ai/kernel'
import { type LarkConfig, LarkConfigSchema, LarkMode } from './config.ts'
import { LarkWebhookAdapter, type LarkWebhookAdapterOptions } from './webhook-adapter.ts'
import { LarkWsAdapter, type LarkWsAdapterOptions } from './ws-adapter.ts'

export {
  LarkApiClient,
  type LarkApiClientOptions,
  type LarkBotInfo,
  type LarkChatInfo,
  type LarkChatManagersData,
  type LarkMessageRecord,
  type LarkReplyMessageParams,
  type LarkSendMessageParams,
  type LarkSentMessageData,
  type LarkWsEndpointConfig,
} from './api-client.ts'
export {
  type FetchLike,
  type GetLarkTokenOptions,
  LarkTokenManager,
  type LarkTokenManagerOptions,
} from './auth.ts'
export {
  type EnterpriseChatRoleSnapshot,
  LarkBot,
  type LarkBotOptions,
  LarkMessageEncoder,
  type ReplyLarkInteractionOptions,
  resolveInitialLarkBotProfile,
  StreamingEditThrottler,
} from './bot.ts'
export {
  type BuildLarkCardActionResponseOptions,
  buildLarkCardActionResponse,
  buildLarkInteractiveCard,
  hasLarkInteractiveElements,
  type LarkCardActionCallbackResponse,
  type LarkCardBodyElement,
  type LarkCardButton,
  type LarkCardButtonStyle,
  type LarkCardHeader,
  type LarkInteractiveCard,
} from './card-builder.ts'
export {
  collectLarkSecretsForScrubbing,
  createLarkSecretLookup,
  DEFAULT_LARK_API_BASE_URL,
  DEFAULT_LARK_CARD_ACK_WAIT_MS,
  DEFAULT_LARK_CHAT_ROLE_CACHE_TTL_MS,
  DEFAULT_LARK_EVENT_DEDUPE_CAPACITY,
  DEFAULT_LARK_EVENT_DEDUPE_TTL_MS,
  DEFAULT_LARK_REQUEST_TIMEOUT_MS,
  DEFAULT_LARK_STREAMING_EDIT_INTERVAL_MS,
  DEFAULT_LARK_TOKEN_REFRESH_SKEW_MS,
  DEFAULT_LARK_WEBHOOK_HOST,
  DEFAULT_LARK_WEBHOOK_MAX_BODY_BYTES,
  DEFAULT_LARK_WEBHOOK_PATH,
  DEFAULT_LARK_WEBHOOK_PORT,
  DEFAULT_LARK_WS_HEARTBEAT_INTERVAL_MS,
  DEFAULT_LARK_WS_HEARTBEAT_TIMEOUT_MS,
  isSafeHttpUrl,
  LARK_CAPABILITIES,
  LARK_PLATFORM,
  type LarkConfig,
  type LarkConfigInput,
  LarkConfigSchema,
  type LarkEnterpriseConfig,
  LarkEnterpriseConfigSchema,
  LarkMode,
  type LarkSecretLookupFn,
  type LarkStreamingConfig,
  LarkStreamingConfigSchema,
  type LarkTokenConfig,
  LarkTokenConfigSchema,
  type LarkWebhookConfig,
  LarkWebhookConfigSchema,
  type LarkWsConfig,
  LarkWsConfigSchema,
  resolveLarkAppSecret,
  resolveLarkEncryptKey,
  resolveLarkVerificationToken,
  sanitizeLarkError,
  scrubLarkSecrets,
} from './config.ts'
export {
  escapeLarkAtDisplayName,
  isSafeLarkAtUserId,
  type LarkInboundMention,
  neutralizeLarkAtTags,
  parseLarkInboundMessageContent,
  renderElementsToLarkText,
  replaceLarkMentionPlaceholders,
} from './elements-codec.ts'
export {
  dispatchLarkInboundPayload,
  extractLarkEventId,
  extractLarkVerificationToken,
  type LarkDispatchResult,
  type LarkEnterpriseMetadata,
  type LarkUserIdBag,
  type RawLarkInboundPayload,
} from './inbound.ts'
export {
  BoundedEventDeduplicator,
  computeLarkSignature,
  decryptLarkPayload,
  type EventDeduplicatorOptions,
  encryptLarkPayload,
  isConstantTimeStringEqual,
  parseJsonObject,
  verifyLarkSignature,
  verifyLarkVerificationToken,
} from './security.ts'
export {
  LarkWebhookAdapter,
  type LarkWebhookAdapterOptions,
  type LarkWebuiFetchApp,
  type LarkWebuiHttpHostSeam,
  type LarkWebuiPublicAppOptions,
} from './webhook-adapter.ts'
export { LarkWsAdapter, type LarkWsAdapterOptions } from './ws-adapter.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-adapter-lark`. */
export const LARK_ADAPTER_PACKAGE_NAME = '@elysia-ai/plugin-adapter-lark' as const

/** Canonical platform key registered by `@elysia-ai/plugin-adapter-lark`. */
export const LARK_PLATFORM_KEY = 'lark' as const

/** Union of all concrete Lark inbound adapter implementations. */
export type LarkAdapter = LarkWebhookAdapter | LarkWsAdapter

/** Unified optional runtime/test overrides accepted by {@link createLarkAdapter}. */
export type LarkAdapterOptions = LarkWebhookAdapterOptions & LarkWsAdapterOptions

const LIFECYCLE_EFFECT_LABEL = 'adapter-lark:abort-signal'

/**
 * Instantiate the concrete Lark adapter (`webhook` or `ws`) matching `config.mode`.
 *
 * @param ctx - Owning plugin context with `protocol` injected.
 * @param config - Validated {@link LarkConfig}.
 * @param options - Optional `fetchFn`, `getSecret`, `reconnectPolicy`, and clock overrides.
 * @returns Concrete {@link LarkWebhookAdapter} or {@link LarkWsAdapter}.
 */
export function createLarkAdapter(
  ctx: Context,
  config: LarkConfig,
  options: LarkAdapterOptions = {},
): LarkAdapter {
  if (config.mode === LarkMode.WEBHOOK) {
    return new LarkWebhookAdapter(ctx, config, options)
  }
  return new LarkWsAdapter(ctx, config, options)
}

/**
 * Declarative Elysia-AI L6 plugin mounting `@elysia-ai/plugin-adapter-lark` onto `ctx.protocol`.
 */
export const larkAdapterPlugin: PluginDefinition<LarkConfig> = definePlugin({
  name: 'adapter-lark',
  inject: ['protocol'] as const,
  Config: LarkConfigSchema,
  reusable: true,
  async apply(ctx, config) {
    const adapter = createLarkAdapter(ctx, config)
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

export default larkAdapterPlugin
