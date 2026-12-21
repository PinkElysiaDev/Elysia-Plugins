/**
 * {@link QQBot} implementation managing protocol identity, 4-surface message deletion,
 * guild/channel lookups, Group moderation helpers, and SSRF-guarded inbound media downloads.
 */

import {
  type CancellableOptions,
  type Context,
  fetchWithPinnedSsrfGuard,
  type OutboundDnsLookupFn,
} from '@elysia-ai/kernel'
import {
  Bot,
  type Channel,
  type ChannelTarget,
  ChannelType,
  type Guild,
  type MessageEncoder,
  type SendOptions,
} from '@elysia-ai/protocol'
import type { QQApiClient } from './api-client.ts'
import { parseQQChannelId, QQ_GUILD_CHANNEL_PREFIX } from './channel-codec.ts'
import { QQ_CAPABILITIES, QQ_PLATFORM, type QQConfig } from './config.ts'
import { type QQEncoderHost, QQMessageEncoder } from './encoder.ts'
import { MessageReferenceCache, PassiveReplyTracker } from './state-caches.ts'

const DEFAULT_INBOUND_MEDIA_MAX_BYTES = 16 * 1024 * 1024
const DEFAULT_INBOUND_MEDIA_TIMEOUT_MS = 15_000
const MILLISECONDS_PER_SECOND = 1_000
const SHOULD_HIDE_DELETE_TIP = false

/** Construction options for {@link QQBot}. */
export interface QQBotOptions {
  readonly botId: string
  readonly config: QQConfig
  readonly apiClient: QQApiClient
  readonly now?: () => number
}

/** Options accepted by {@link QQBot.fetchInboundAttachment}. */
export interface QQFetchAttachmentOptions extends CancellableOptions {
  readonly maxBytes?: number
  readonly lookupFn?: OutboundDnsLookupFn
}

/**
 * Official QQ Open Platform bot instance implementing `@elysia-ai/protocol`'s {@link Bot}.
 */
export class QQBot extends Bot implements QQEncoderHost {
  readonly platform = QQ_PLATFORM
  readonly botId: string
  readonly capabilities = QQ_CAPABILITIES
  readonly config: QQConfig
  readonly apiClient: QQApiClient
  readonly passiveTracker: PassiveReplyTracker
  readonly refCache: MessageReferenceCache
  private currentSelfOpenid: string | null = null

  constructor(ctx: Context, options: QQBotOptions) {
    super(ctx)
    this.botId = options.botId
    this.config = options.config
    this.apiClient = options.apiClient
    this.passiveTracker = new PassiveReplyTracker({ now: options.now })
    this.refCache = new MessageReferenceCache({ now: options.now })
  }

  /** Bot's `union_openid` fetched from `GET /users/@me` for exact `author.isSelf` detection. */
  get selfOpenid(): string | null {
    return this.currentSelfOpenid
  }

  /** Store the bot's resolved `union_openid`. */
  setSelfOpenid(openid: string | null): void {
    this.currentSelfOpenid = openid && openid.length > 0 ? openid : null
  }

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new QQMessageEncoder(this, this, target, options)
  }

  override async deleteMessage(
    target: ChannelTarget,
    messageId: string,
    options?: CancellableOptions,
  ): Promise<void> {
    const parsedTarget = parseQQChannelId(target.channelId, target.guildId)
    switch (parsedTarget.kind) {
      case 'group':
        await this.apiClient.deleteGroupMessage(
          parsedTarget.groupOpenid,
          messageId,
          options?.signal,
        )
        return
      case 'c2c':
        await this.apiClient.deleteC2CMessage(parsedTarget.userOpenid, messageId, options?.signal)
        return
      case 'guild-channel':
        await this.apiClient.deleteGuildChannelMessage(
          parsedTarget.channelId,
          messageId,
          SHOULD_HIDE_DELETE_TIP,
          options?.signal,
        )
        return
      case 'guild-dms':
        await this.apiClient.deleteGuildDmsMessage(
          parsedTarget.dmGuildId,
          messageId,
          SHOULD_HIDE_DELETE_TIP,
          options?.signal,
        )
        return
    }
  }

  /** Fetch v1 Guild metadata (returns minimal descriptor for v2 Group IDs). */
  async getGuild(guildId: string, options?: CancellableOptions): Promise<Guild> {
    if (!guildId.startsWith(QQ_GUILD_CHANNEL_PREFIX)) {
      return { id: guildId }
    }
    const rawGuildId = guildId.slice(QQ_GUILD_CHANNEL_PREFIX.length)
    const guildInfo = await this.apiClient.getGuild(rawGuildId, options?.signal)
    return {
      id: guildId,
      name: guildInfo.name,
      avatar: guildInfo.icon,
      memberCount: guildInfo.member_count,
    }
  }

  /** Fetch v1 Guild Channel metadata (returns minimal descriptor for v2/DMS targets). */
  async getChannel(channelId: string, options?: CancellableOptions): Promise<Channel> {
    const parsedTarget = parseQQChannelId(channelId)
    if (parsedTarget.kind === 'c2c' || parsedTarget.kind === 'guild-dms') {
      return { id: channelId, type: ChannelType.DIRECT }
    }
    if (parsedTarget.kind === 'group') {
      return { id: channelId, type: ChannelType.TEXT, guildId: parsedTarget.groupOpenid }
    }
    const channelInfo = await this.apiClient.getGuildChannel(
      parsedTarget.channelId,
      options?.signal,
    )
    return {
      id: channelId,
      type: ChannelType.TEXT,
      name: channelInfo.name,
      parentId: channelInfo.parent_id
        ? `${QQ_GUILD_CHANNEL_PREFIX}${channelInfo.parent_id}`
        : undefined,
      guildId: channelInfo.guild_id
        ? `${QQ_GUILD_CHANNEL_PREFIX}${channelInfo.guild_id}`
        : undefined,
      topic: channelInfo.topic,
    }
  }

  /** Mute or unmute a Group member (`durationMs <= 0` lifts the mute). */
  async muteGroupMember(
    groupOpenid: string,
    memberOpenid: string,
    durationMs: number,
    options?: CancellableOptions,
  ): Promise<void> {
    const seconds = Math.max(0, Math.ceil(durationMs / MILLISECONDS_PER_SECOND))
    await this.apiClient.muteGroupMember(groupOpenid, memberOpenid, seconds, options?.signal)
  }

  /** Approve or reject an incoming Group join request. */
  async resolveJoinRequest(
    groupOpenid: string,
    joinRequestId: string,
    shouldApprove: boolean,
    reason?: string,
    options?: CancellableOptions,
  ): Promise<void> {
    await this.apiClient.resolveGroupJoinRequest(
      groupOpenid,
      joinRequestId,
      shouldApprove,
      reason,
      options?.signal,
    )
  }

  /**
   * Download an inbound QQ attachment URL protected by DNS-pinned SSRF validation
   * and the configured `messaging.allowedMediaHosts` suffix allowlist.
   */
  async fetchInboundAttachment(
    url: string,
    options?: QQFetchAttachmentOptions,
  ): Promise<Uint8Array> {
    const response = await fetchWithPinnedSsrfGuard(url, {
      allowedHostSuffixes: this.config.messaging.allowedMediaHosts,
      maxResponseBytes: options?.maxBytes ?? DEFAULT_INBOUND_MEDIA_MAX_BYTES,
      timeoutMs: options?.timeoutMs ?? DEFAULT_INBOUND_MEDIA_TIMEOUT_MS,
      lookupFn: options?.lookupFn,
      signal: options?.signal,
    })
    return response.body
  }

  /** Clear passive reply and `REFIDX_*` caches during adapter shutdown. */
  disposeResources(): void {
    this.passiveTracker.clear()
    this.refCache.clear()
  }
}
