/**
 * Public entrypoint for `@elysia-ai/plugin-adapter-onebot`: first-class OneBot 11 QQ adapter
 * plugin supporting Forward WS, Reverse WS, and HTTP modes, lossless CQ-code / Array
 * translation, card phishing sanitization, echo correlation, and per-guild rate limiting.
 */

import { definePlugin, type PluginDefinition } from '@elysia-ai/kernel'
import { createOneBotAdapter } from './adapter.ts'
import { type OneBotConfig, OneBotConfigSchema } from './config.ts'

export {
  createOneBotAdapter,
  normalizeAndEmitOneBotEvent,
  type OneBotAdapter,
  type OneBotAdapterOptions,
  OneBotForwardWsAdapter,
  OneBotHttpAdapter,
  OneBotReverseWsAdapter,
  type OneBotWebuiFetchApp,
  type OneBotWebuiPublicAppOptions,
  type OneBotWebuiUpgradeContext,
  type OneBotWebuiUpgradeRequestLike,
  type OneBotWebuiUpgradeSocketLike,
  verifyOneBotWebhookSignature,
  type WebuiWsHostSeam,
} from './adapter.ts'
export {
  type FetchLike,
  type OneBotActionTransport,
  OneBotBot,
  type OneBotBotOptions,
  OneBotMessageEncoder,
} from './bot.ts'
export {
  type OneBotCardKind,
  sanitizeCardField,
  sanitizeOneBotCard,
} from './card-sanitizer.ts'
export {
  CardSecurityMode,
  DEFAULT_ACTION_TIMEOUT_MS,
  DEFAULT_ALLOWED_MEDIA_HOSTS,
  DEFAULT_BURST,
  DEFAULT_EAGER_MEDIA_THRESHOLD_BYTES,
  DEFAULT_LISTEN_HOST,
  DEFAULT_LISTEN_PORT,
  DEFAULT_MAX_CARD_BYTES,
  DEFAULT_MAX_QUEUE_PER_GUILD,
  DEFAULT_MEDIA_FETCH_TIMEOUT_MS,
  DEFAULT_MEDIA_MAX_BYTES,
  DEFAULT_MEDIA_TTL_MS,
  DEFAULT_RATE_PER_SEC,
  DEFAULT_RISK_BACKOFF_BASE_MS,
  DEFAULT_RISK_BACKOFF_MAX_MS,
  DEFAULT_WS_REVERSE_PATH,
  MediaCachePolicy,
  ONEBOT_CAPABILITIES,
  ONEBOT_PLATFORM,
  type OneBotCardSecurityConfig,
  OneBotCardSecurityConfigSchema,
  type OneBotConfig,
  type OneBotConfigInput,
  OneBotConfigSchema,
  type OneBotListenConfig,
  OneBotListenConfigSchema,
  type OneBotMediaCacheConfig,
  OneBotMediaCacheConfigSchema,
  OneBotMode,
  type OneBotRateLimitConfig,
  OneBotRateLimitConfigSchema,
} from './config.ts'
export {
  elementToOneBotSegments,
  escapeCQParam,
  escapeCQText,
  isOneBotSegment,
  type OneBotMessagePayload,
  type OneBotSegment,
  oneBotMessageToElements,
  type ParseOneBotMessageOptions,
  parseCQCodeToSegments,
  stringifySegmentsToCQCode,
  unescapeCQ,
} from './cq-code.ts'
export {
  createOneBotActionError,
  isOneBotActionSuccess,
  isOneBotRiskControlResponse,
  ONEBOT_ASYNC_RETCODE,
  ONEBOT_OK_RETCODE,
  ONEBOT_RISK_RETCODE,
  type OneBotActionResponse,
  OneBotEchoBroker,
} from './echo-broker.ts'
export {
  type GuildRateLimiterOptions,
  OneBotGuildRateLimiter,
  resolveRateLimitBucketKey,
} from './rate-limiter.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-adapter-onebot`. */
export const ADAPTER_ONEBOT_PACKAGE_NAME = '@elysia-ai/plugin-adapter-onebot' as const

const LIFECYCLE_EFFECT_LABEL = 'adapter-onebot:abort-signal'

/**
 * Declarative Elysia-AI L6 plugin mounting `@elysia-ai/plugin-adapter-onebot` onto `ctx.protocol`.
 */
export const oneBotAdapterPlugin: PluginDefinition<OneBotConfig> = definePlugin({
  name: 'adapter-onebot',
  inject: ['protocol'] as const,
  Config: OneBotConfigSchema,
  reusable: true,
  async apply(ctx, config) {
    const adapter = createOneBotAdapter(ctx, config)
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

export default oneBotAdapterPlugin
