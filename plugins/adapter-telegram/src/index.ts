/**
 * Public entrypoint for `@elysia-ai/plugin-adapter-telegram`: official L6 Telegram Bot API
 * adapter plugin supporting long-polling and authenticated webhook modes, throttled
 * deduplicated `editMessageText` streaming, `inline_keyboard` approval interactions,
 * Forum Topic threads, HTML injection escaping, and `setMyCommands` slash sync.
 */

import { definePlugin, type PluginDefinition } from '@elysia-ai/kernel'
import { createTelegramAdapter } from './adapter.ts'
import { TELEGRAM_PLATFORM, type TelegramConfig, TelegramConfigSchema } from './config.ts'

export {
  createTelegramAdapter,
  TELEGRAM_PLUGIN_ID,
  TELEGRAM_WEBUI_PUBLIC_BASE_PATH,
  type TelegramAdapter,
  type TelegramAdapterOptions,
  TelegramPollingAdapter,
  TelegramWebhookAdapter,
  type TelegramWebuiHostSeam,
  type TelegramWebuiPublicApp,
  type TelegramWebuiPublicAppOptions,
  verifyTelegramWebhookSecret,
} from './adapter.ts'
export {
  TelegramBot,
  type TelegramBotOptions,
  TelegramMessageEncoder,
  type TelegramSlashCommandDescriptor,
} from './bot.ts'
export {
  isTelegramMessageNotModifiedError,
  sleepWithAbort,
  type TelegramApiCallOptions,
  TelegramApiClient,
  type TelegramApiClientOptions,
} from './client.ts'
export {
  createConfigSecretLookup,
  DEFAULT_ALLOWED_UPDATES,
  DEFAULT_CALLBACK_ANSWER_FALLBACK_DELAY_MS,
  DEFAULT_MAX_RETRIES,
  DEFAULT_MAX_RETRY_AFTER_MS,
  DEFAULT_POLLING_BACKOFF_BASE_MS,
  DEFAULT_POLLING_BACKOFF_MAX_MS,
  DEFAULT_POLLING_LIMIT,
  DEFAULT_POLLING_TIMEOUT_SEC,
  DEFAULT_REQUEST_TIMEOUT_MS,
  DEFAULT_TELEGRAM_API_BASE_URL,
  DEFAULT_WEBHOOK_HOST,
  DEFAULT_WEBHOOK_MAX_BYTES,
  DEFAULT_WEBHOOK_PATH,
  DEFAULT_WEBHOOK_PORT,
  redactTelegramText,
  redactTelegramUrl,
  resolveTelegramBotToken,
  resolveTelegramWebhookSecret,
  sanitizeTelegramError,
  TELEGRAM_CAPABILITIES,
  TELEGRAM_MAX_CAPTION_LENGTH,
  TELEGRAM_MAX_TEXT_LENGTH,
  TELEGRAM_MIN_EDIT_INTERVAL_MS,
  TELEGRAM_PLATFORM,
  TELEGRAM_RECOMMENDED_RATE_PER_SEC,
  TELEGRAM_SAFE_CHUNK_LENGTH,
  type TelegramConfig,
  type TelegramConfigInput,
  TelegramConfigSchema,
  TelegramMode,
  type TelegramPollingConfig,
  TelegramPollingConfigSchema,
  type TelegramWebhookConfig,
  TelegramWebhookConfigSchema,
} from './config.ts'
export {
  buildTelegramInlineKeyboard,
  escapeTelegramHtml,
  filterTelegramCommands,
  isSafeTelegramHref,
  isTelegramCommandNameValid,
  renderMarkdownToTelegramHtml,
  splitTelegramText,
  TELEGRAM_COMMAND_NAME_PATTERN,
  TELEGRAM_MAX_BUTTONS_PER_ROW,
  TELEGRAM_MAX_CALLBACK_DATA_BYTES,
  TELEGRAM_MAX_COMMAND_DESCRIPTION_LENGTH,
  TELEGRAM_MAX_COMMANDS,
  TELEGRAM_MIN_COMMAND_DESCRIPTION_LENGTH,
} from './formatter.ts'
export {
  buildTelegramAuthor,
  buildTelegramChannelTarget,
  buildTelegramUser,
  normalizeAndEmitTelegramUpdate,
  TELEGRAM_FILE_URI_PREFIX,
  type TelegramNormalizerBotSeam,
  telegramMessageToElements,
} from './normalizer.ts'
export {
  buildTelegramMessageKey,
  TelegramEditThrottler,
  type TelegramEditThrottlerOptions,
} from './stream-editor.ts'
export {
  type FetchLike,
  type SecretLookupFn,
  type SleepFn,
  type TelegramApiResponse,
  type TelegramAudio,
  type TelegramBotCommand,
  type TelegramCallbackQuery,
  type TelegramChat,
  type TelegramChatType,
  type TelegramCommandInput,
  TelegramCommandSkipReason,
  type TelegramDocument,
  type TelegramInlineKeyboardButton,
  type TelegramInlineKeyboardMarkup,
  type TelegramMessage,
  type TelegramMessageEntity,
  type TelegramPhotoSize,
  type TelegramReplyInteractionOptions,
  type TelegramSkippedCommand,
  type TelegramSyncCommandsOptions,
  type TelegramSyncCommandsResult,
  type TelegramUpdate,
  type TelegramUser,
  type TelegramVideo,
  type TelegramVoice,
} from './types.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-adapter-telegram`. */
export const TELEGRAM_ADAPTER_PACKAGE_NAME = '@elysia-ai/plugin-adapter-telegram' as const

/** Canonical platform key registered by `@elysia-ai/plugin-adapter-telegram`. */
export const TELEGRAM_PLATFORM_KEY = TELEGRAM_PLATFORM

const LIFECYCLE_EFFECT_LABEL = 'adapter-telegram:abort-signal'

/**
 * Declarative Elysia-AI L6 plugin mounting `@elysia-ai/plugin-adapter-telegram` onto `ctx.protocol`.
 */
export const telegramAdapterPlugin: PluginDefinition<TelegramConfig> = definePlugin({
  name: 'adapter-telegram',
  inject: ['protocol'] as const,
  Config: TelegramConfigSchema,
  reusable: true,
  async apply(ctx, config) {
    const adapter = createTelegramAdapter(ctx, config)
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

export default telegramAdapterPlugin
