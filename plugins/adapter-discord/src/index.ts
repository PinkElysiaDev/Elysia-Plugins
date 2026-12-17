/**
 * Public entrypoint for `@elysia-ai/plugin-adapter-discord`: first-class Discord Gateway v10
 * and REST API v10 adapter plugin supporting Threads, ActionRow buttons, Embed cards,
 * Slash Commands, throttled streaming edits, and per-route rate-limit backoff.
 */

import { definePlugin, type PluginDefinition } from '@elysia-ai/kernel'
import { type DiscordConfig, DiscordConfigSchema } from './config.ts'
import { createDiscordAdapter } from './gateway.ts'

export {
  DiscordBot,
  type DiscordBotOptions,
  type DiscordCreateThreadOptions,
  type DiscordInteractionReplyOptions,
  type DiscordInteractionUpdateOptions,
  DiscordMessageEncoder,
  type DiscordSyncSlashCommandsOptions,
  resolveDiscordTargetChannelId,
} from './bot.ts'
export {
  type BuiltDiscordCard,
  buildDiscordActionRows,
  buildDiscordEditPayload,
  buildDiscordEmbedFromCard,
  createDiscordCustomIdToken,
  type DiscordCustomIdEncoder,
  type DiscordCustomIdResolver,
  DiscordCustomIdStore,
  extractDiscordQuoteRef,
  formatDiscordInlineElement,
  type ParseDiscordContentOptions,
  parseDiscordContentToElements,
  parseDiscordMessageToElements,
  projectDiscordSlashCommand,
  splitDiscordText,
} from './codec.ts'
export {
  buildDiscordCapabilities,
  createDiscordSecretLookup,
  DiscordComponentAckMode,
  type DiscordConfig,
  type DiscordConfigInput,
  DiscordConfigSchema,
  type DiscordGatewayConfig,
  DiscordGatewayConfigSchema,
  type DiscordPrivilegedIntentsConfig,
  DiscordPrivilegedIntentsConfigSchema,
  type DiscordRateLimitConfig,
  DiscordRateLimitConfigSchema,
  DiscordSlashCommandChoiceSchema,
  DiscordSlashCommandOptionSchema,
  DiscordSlashCommandSchema,
  type DiscordStreamingConfig,
  DiscordStreamingConfigSchema,
  resolveDiscordBotToken,
  resolveDiscordGatewayIntents,
  sanitizeDiscordError,
  scrubDiscordSecret,
} from './config.ts'
export {
  DISCORD_ADAPTER_PACKAGE_NAME,
  DISCORD_API_VERSION,
  DISCORD_CAPABILITIES,
  DISCORD_CUSTOM_ID_TOKEN_PREFIX,
  DISCORD_DEFAULT_API_BASE_URL,
  DISCORD_DEFAULT_GATEWAY_URL,
  DISCORD_DEFAULT_INTENTS,
  DISCORD_DEFAULT_INVALID_SESSION_MAX_MS,
  DISCORD_DEFAULT_INVALID_SESSION_MIN_MS,
  DISCORD_DEFAULT_MAX_RATE_LIMIT_RETRIES,
  DISCORD_DEFAULT_MAX_RETRY_AFTER_MS,
  DISCORD_DEFAULT_MIN_EDIT_INTERVAL_MS,
  DISCORD_DEFAULT_REQUEST_TIMEOUT_MS,
  DISCORD_DEFAULT_RETRY_AFTER_MS,
  DISCORD_FATAL_GATEWAY_CLOSE_CODES,
  DISCORD_MAX_ACTION_ROWS,
  DISCORD_MAX_BUTTON_LABEL_LENGTH,
  DISCORD_MAX_COMPONENTS_PER_ROW,
  DISCORD_MAX_CUSTOM_ID_LENGTH,
  DISCORD_MAX_EMBED_DESCRIPTION_LENGTH,
  DISCORD_MAX_TEXT_LENGTH,
  DISCORD_NON_RESUMABLE_CLOSE_CODES,
  DISCORD_PLATFORM_KEY,
  DISCORD_RECOMMENDED_RATE_PER_SEC,
  DISCORD_SAFE_CHUNK_LENGTH,
  DISCORD_USER_AGENT,
  DiscordApplicationCommandOptionType,
  DiscordButtonStyle,
  DiscordChannelType,
  DiscordComponentType,
  DiscordGatewayCloseCode,
  DiscordGatewayIntent,
  DiscordGatewayOpcode,
  DiscordInteractionCallbackType,
  DiscordInteractionType,
  DiscordMessageFlag,
  isDiscordThreadChannelType,
} from './constants.ts'
export {
  createDiscordAdapter,
  DiscordGatewayAdapter,
  type DiscordGatewayAdapterOptions,
  type DiscordGatewaySessionSnapshot,
} from './gateway.ts'
export {
  buildDiscordGuildMemberEvent,
  buildDiscordInboundMessageEvent,
  buildDiscordInteractionEvent,
  buildDiscordMessageAuthor,
  buildDiscordMessageDeletedEvent,
  buildDiscordMessageUpdatedEvent,
  type CachedDiscordChannel,
  DiscordChannelCache,
  flattenSlashCommandOptions,
  type NormalizedSlashCommand,
  normalizeDiscordChannel,
  normalizeDiscordMessage,
  normalizeDiscordUser,
} from './normalizer.ts'
export {
  DiscordRestClient,
  type DiscordRestClientOptions,
  type DiscordRestRequestOptions,
  normalizeDiscordRouteKey,
  sleepWithAbort,
} from './rest-client.ts'
export {
  buildDiscordMessageKey,
  DiscordStreamEditor,
  type DiscordStreamEditorOptions,
} from './stream-editor.ts'
export type {
  DiscordActionRowComponent,
  DiscordAttachmentWire,
  DiscordButtonComponent,
  DiscordChannelWire,
  DiscordCreateMessageBody,
  DiscordEditMessageBody,
  DiscordEmbed,
  DiscordGatewayPayload,
  DiscordGuildCreateWire,
  DiscordGuildMemberEventWire,
  DiscordGuildMemberWire,
  DiscordHelloPayload,
  DiscordInteractionDataWire,
  DiscordInteractionOptionWire,
  DiscordInteractionWire,
  DiscordMessageDeleteWire,
  DiscordMessageReferenceWire,
  DiscordMessageWire,
  DiscordReadyWire,
  DiscordRegisteredSlashCommand,
  DiscordSlashCommandDefinition,
  DiscordSlashCommandInput,
  DiscordSlashCommandOptionDefinition,
  DiscordThreadListSyncWire,
  DiscordUploadAttachment,
  DiscordUserWire,
  FetchLike,
  SecretLookupFn,
  SleepFn,
} from './types.ts'

const LIFECYCLE_EFFECT_LABEL = 'adapter-discord:abort-signal'

/**
 * Declarative Elysia-AI L6 plugin mounting `@elysia-ai/plugin-adapter-discord` onto `ctx.protocol`.
 */
export const discordAdapterPlugin: PluginDefinition<DiscordConfig> = definePlugin({
  name: 'adapter-discord',
  inject: ['protocol'] as const,
  Config: DiscordConfigSchema,
  reusable: true,
  async apply(ctx, config) {
    const adapter = createDiscordAdapter(ctx, config)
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

export default discordAdapterPlugin
