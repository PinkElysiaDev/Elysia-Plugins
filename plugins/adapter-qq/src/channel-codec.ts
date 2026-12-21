/**
 * Lossless 4-surface QQ `ChannelTarget` codec ensuring strict compliance with
 * `@elysia-ai/protocol`'s `ChannelTargetSchema` (`guildId` MUST be `undefined` when `isDirect` is `true`).
 */

import type { ChannelTarget } from '@elysia-ai/protocol'
import { QQ_PLATFORM } from './config.ts'

/** Prefix identifying QQ v2 C2C direct-message channels. */
export const QQ_PRIVATE_CHANNEL_PREFIX = 'private:'

/** Prefix identifying QQ v1 Guild channels and guild IDs. */
export const QQ_GUILD_CHANNEL_PREFIX = 'guild:'

/** Prefix identifying QQ v1 Guild Direct Message (DMS) channels. */
export const QQ_DMS_CHANNEL_PREFIX = 'dms:'

const DMS_CHANNEL_SEPARATOR = ':'

/** Discriminated target surface parsed from a QQ `ChannelTarget.channelId`. */
export type ParsedQQTarget =
  | { readonly kind: 'group'; readonly groupOpenid: string }
  | { readonly kind: 'c2c'; readonly userOpenid: string }
  | { readonly kind: 'guild-channel'; readonly channelId: string; readonly guildId?: string }
  | {
      readonly kind: 'guild-dms'
      readonly dmGuildId: string
      readonly channelId?: string
    }

/**
 * Build a {@link ChannelTarget} for a QQ v2 Group conversation.
 */
export function encodeQQGroupTarget(botId: string, groupOpenid: string): ChannelTarget {
  return {
    platform: QQ_PLATFORM,
    botId,
    channelId: groupOpenid,
    guildId: groupOpenid,
    isDirect: false,
  }
}

/**
 * Build a {@link ChannelTarget} for a QQ v2 C2C private conversation.
 */
export function encodeQQC2CTarget(botId: string, userOpenid: string): ChannelTarget {
  return {
    platform: QQ_PLATFORM,
    botId,
    channelId: `${QQ_PRIVATE_CHANNEL_PREFIX}${userOpenid}`,
    isDirect: true,
  }
}

/**
 * Build a {@link ChannelTarget} for a QQ v1 Guild sub-channel.
 */
export function encodeQQGuildChannelTarget(
  botId: string,
  guildId: string,
  channelId: string,
): ChannelTarget {
  return {
    platform: QQ_PLATFORM,
    botId,
    channelId: `${QQ_GUILD_CHANNEL_PREFIX}${channelId}`,
    guildId: `${QQ_GUILD_CHANNEL_PREFIX}${guildId}`,
    isDirect: false,
  }
}

/**
 * Build a {@link ChannelTarget} for a QQ v1 Guild Direct Message (DMS) session.
 */
export function encodeQQGuildDmsTarget(
  botId: string,
  dmGuildId: string,
  channelId?: string,
): ChannelTarget {
  const encodedChannelId =
    channelId !== undefined && channelId.length > 0
      ? `${QQ_DMS_CHANNEL_PREFIX}${dmGuildId}${DMS_CHANNEL_SEPARATOR}${channelId}`
      : `${QQ_DMS_CHANNEL_PREFIX}${dmGuildId}`
  return {
    platform: QQ_PLATFORM,
    botId,
    channelId: encodedChannelId,
    isDirect: true,
  }
}

/**
 * Strip the `guild:` prefix from a QQ guild identifier when present.
 */
export function stripQQGuildPrefix(rawGuildId: string | undefined): string | undefined {
  if (rawGuildId === undefined || rawGuildId.length === 0) return undefined
  return rawGuildId.startsWith(QQ_GUILD_CHANNEL_PREFIX)
    ? rawGuildId.slice(QQ_GUILD_CHANNEL_PREFIX.length)
    : rawGuildId
}

/**
 * Decode a QQ `ChannelTarget.channelId` (with optional `guildId`) into its exact API surface.
 *
 * @param channelId - Encoded channel ID stored on {@link ChannelTarget}.
 * @param guildId - Optional encoded guild ID stored on {@link ChannelTarget}.
 * @returns Discriminated {@link ParsedQQTarget}.
 */
export function parseQQChannelId(channelId: string, guildId?: string): ParsedQQTarget {
  if (channelId.startsWith(QQ_PRIVATE_CHANNEL_PREFIX)) {
    return {
      kind: 'c2c',
      userOpenid: channelId.slice(QQ_PRIVATE_CHANNEL_PREFIX.length),
    }
  }
  if (channelId.startsWith(QQ_DMS_CHANNEL_PREFIX)) {
    const dmsBody = channelId.slice(QQ_DMS_CHANNEL_PREFIX.length)
    const separatorIndex = dmsBody.indexOf(DMS_CHANNEL_SEPARATOR)
    if (separatorIndex >= 0) {
      const subChannelId = dmsBody.slice(separatorIndex + 1)
      return {
        kind: 'guild-dms',
        dmGuildId: dmsBody.slice(0, separatorIndex),
        channelId: subChannelId.length > 0 ? subChannelId : undefined,
      }
    }
    return {
      kind: 'guild-dms',
      dmGuildId: dmsBody,
    }
  }
  if (channelId.startsWith(QQ_GUILD_CHANNEL_PREFIX)) {
    return {
      kind: 'guild-channel',
      channelId: channelId.slice(QQ_GUILD_CHANNEL_PREFIX.length),
      guildId: stripQQGuildPrefix(guildId),
    }
  }
  return {
    kind: 'group',
    groupOpenid: channelId,
  }
}
