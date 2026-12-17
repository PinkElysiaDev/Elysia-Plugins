/**
 * Telegram Bot API wire-format types, command synchronization descriptors, and
 * injectable transport signatures for `@elysia-ai/plugin-adapter-telegram`.
 */

import type { CancellableOptions } from '@elysia-ai/kernel'

/** Injectable Fetch API function enabling deterministic network-free tests. */
export type FetchLike = (input: URL | string, init?: RequestInit) => Promise<Response>

/** Injectable abort-aware sleep function for deterministic retry and backoff tests. */
export type SleepFn = (delayMs: number, signal?: AbortSignal) => Promise<void>

/** Dynamic secret lookup callback backed by `ctx.config.getSecret()`. */
export type SecretLookupFn = (secretKey: string) => string | undefined

/** Minimal Telegram User object from Bot API updates and `getMe`. */
export interface TelegramUser {
  readonly id: number
  readonly is_bot: boolean
  readonly first_name: string
  readonly last_name?: string
  readonly username?: string
}

/** Supported Telegram chat classifications. */
export type TelegramChatType = 'private' | 'group' | 'supergroup' | 'channel'

/** Minimal Telegram Chat object from Bot API updates. */
export interface TelegramChat {
  readonly id: number
  readonly type: TelegramChatType
  readonly title?: string
  readonly username?: string
  readonly first_name?: string
  readonly last_name?: string
  readonly is_forum?: boolean
}

/** Telegram text or caption entity metadata (`mention`, `text_mention`, etc.). */
export interface TelegramMessageEntity {
  readonly type: string
  readonly offset: number
  readonly length: number
  readonly url?: string
  readonly user?: TelegramUser
}

/** Telegram photo resolution variant metadata. */
export interface TelegramPhotoSize {
  readonly file_id: string
  readonly file_unique_id?: string
  readonly width: number
  readonly height: number
  readonly file_size?: number
}

/** Telegram audio attachment metadata. */
export interface TelegramAudio {
  readonly file_id: string
  readonly duration?: number
  readonly title?: string
  readonly mime_type?: string
  readonly file_size?: number
}

/** Telegram voice note attachment metadata. */
export interface TelegramVoice {
  readonly file_id: string
  readonly duration?: number
  readonly mime_type?: string
  readonly file_size?: number
}

/** Telegram video attachment metadata. */
export interface TelegramVideo {
  readonly file_id: string
  readonly width?: number
  readonly height?: number
  readonly duration?: number
  readonly mime_type?: string
  readonly file_size?: number
}

/** Telegram document attachment metadata. */
export interface TelegramDocument {
  readonly file_id: string
  readonly file_name?: string
  readonly mime_type?: string
  readonly file_size?: number
}

/** Telegram Message payload delivered via `getUpdates` or Webhook. */
export interface TelegramMessage {
  readonly message_id: number
  readonly message_thread_id?: number
  readonly is_topic_message?: boolean
  readonly from?: TelegramUser
  readonly chat: TelegramChat
  readonly date: number
  readonly edit_date?: number
  readonly text?: string
  readonly caption?: string
  readonly entities?: readonly TelegramMessageEntity[]
  readonly caption_entities?: readonly TelegramMessageEntity[]
  readonly reply_to_message?: TelegramMessage
  readonly photo?: readonly TelegramPhotoSize[]
  readonly audio?: TelegramAudio
  readonly voice?: TelegramVoice
  readonly video?: TelegramVideo
  readonly document?: TelegramDocument
}

/** Telegram CallbackQuery payload delivered when a user clicks an inline button. */
export interface TelegramCallbackQuery {
  readonly id: string
  readonly from: TelegramUser
  readonly message?: TelegramMessage
  readonly chat_instance?: string
  readonly data?: string
}

/** Top-level Telegram Update object returned by `getUpdates` or posted to Webhooks. */
export interface TelegramUpdate {
  readonly update_id: number
  readonly message?: TelegramMessage
  readonly edited_message?: TelegramMessage
  readonly callback_query?: TelegramCallbackQuery
}

/** Standard Telegram Bot API JSON envelope. */
export interface TelegramApiResponse<TResult = unknown> {
  readonly ok: boolean
  readonly result?: TResult
  readonly error_code?: number
  readonly description?: string
  readonly parameters?: {
    readonly retry_after?: number
    readonly migrate_to_chat_id?: number
  }
}

/** Single Telegram inline keyboard button descriptor. */
export interface TelegramInlineKeyboardButton {
  readonly text: string
  readonly callback_data?: string
  readonly url?: string
}

/** Telegram `InlineKeyboardMarkup` payload attached via `reply_markup`. */
export interface TelegramInlineKeyboardMarkup {
  readonly inline_keyboard: readonly (readonly TelegramInlineKeyboardButton[])[]
}

/** Validated Telegram Bot API `BotCommand` entry sent to `setMyCommands`. */
export interface TelegramBotCommand {
  readonly command: string
  readonly description: string
}

/**
 * Input command descriptor accepted by `syncCommands` (supports both Telegram's
 * `command` key and `@elysia-ai/runtime`'s `NativeSlashDescriptor` `name` key).
 */
export interface TelegramCommandInput {
  readonly command?: string
  readonly name?: string
  readonly description: string
}

/** Reason a candidate command was filtered out before calling `setMyCommands`. */
export const TelegramCommandSkipReason = {
  INVALID_NAME: 'invalid-command-name',
  INVALID_DESCRIPTION: 'invalid-description-length',
  DUPLICATE_NAME: 'duplicate-command',
  LIMIT_EXCEEDED: 'command-limit-exceeded',
} as const

/** Union of all canonical {@link TelegramCommandSkipReason} literals. */
export type TelegramCommandSkipReason =
  (typeof TelegramCommandSkipReason)[keyof typeof TelegramCommandSkipReason]

/** Record describing a command rejected during `setMyCommands` validation. */
export interface TelegramSkippedCommand {
  readonly rawName: string
  readonly reason: TelegramCommandSkipReason
}

/** Result returned by `filterTelegramCommands` and `TelegramBot.syncCommands`. */
export interface TelegramSyncCommandsResult {
  readonly synced: readonly TelegramBotCommand[]
  readonly skipped: readonly TelegramSkippedCommand[]
}

/** Optional scope and cancellation settings for `TelegramBot.syncCommands`. */
export interface TelegramSyncCommandsOptions extends CancellableOptions {
  /** Optional Telegram `BotCommandScope` object (e.g. `{ type: 'all_group_chats' }`). */
  readonly scope?: Readonly<Record<string, unknown>>
  /** Optional two-letter ISO 639-1 language code. */
  readonly languageCode?: string
}

/** Options accepted by `TelegramBot.replyInteraction`. */
export interface TelegramReplyInteractionOptions extends CancellableOptions {
  /** Optional interaction correlation token forwarded by `@elysia-ai/bot-agent`. */
  readonly interactionToken?: string
  /** When `true`, displays the reply as a modal alert instead of a transient toast. */
  readonly shouldShowAlert?: boolean
}
