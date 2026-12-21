import { createPrivateKey, createPublicKey, verify } from 'node:crypto'
import { Context } from '@elysia-ai/kernel'
import { ChannelTargetSchema } from '@elysia-ai/protocol'
import { describe, expect, it } from 'vitest'
import {
  BoundedEventDeduplicator,
  collectQQSecretsForScrubbing,
  DEFAULT_QQ_INTENTS,
  deriveEd25519Seed,
  encodeQQC2CTarget,
  encodeQQGroupTarget,
  encodeQQGuildChannelTarget,
  encodeQQGuildDmsTarget,
  extractQuotedReferenceFromExt,
  extractReferenceFromExt,
  MessageReferenceCache,
  PASSIVE_REPLY_TTL_MS,
  PassiveReplyTracker,
  parseQQChannelId,
  parseQQTimestamp,
  probeImageMetadata,
  QQConfigSchema,
  resolveQQApiBaseUrl,
  resolveQQSecret,
  sanitizeQQError,
  scrubQQSecrets,
  signQQWebhookChallenge,
  verifyQQWebhookSignature,
} from '../src/index.ts'

const TEST_APP_ID = '102030405'
const ED25519_PKCS8_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex')
const ED25519_SEED_BYTES = 32
const ED25519_HEX_SIGNATURE_PATTERN = /^[0-9a-f]{128}$/
const PNG_SIGNATURE_BYTES = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a] as const
const WEBP_FRAME_BYTES = 30

function buildMinimalPng(width: number, height: number): Uint8Array {
  const buffer = Buffer.alloc(24)
  Buffer.from(PNG_SIGNATURE_BYTES).copy(buffer, 0)
  buffer.writeUInt32BE(13, 8)
  buffer.write('IHDR', 12, 'ascii')
  buffer.writeUInt32BE(width, 16)
  buffer.writeUInt32BE(height, 20)
  return new Uint8Array(buffer)
}

function buildMinimalGif(width: number, height: number): Uint8Array {
  const buffer = Buffer.alloc(10)
  buffer.write('GIF89a', 0, 'ascii')
  buffer.writeUInt16LE(width, 6)
  buffer.writeUInt16LE(height, 8)
  return new Uint8Array(buffer)
}

function createWebpContainer(fourCc: string): Buffer {
  const buffer = Buffer.alloc(WEBP_FRAME_BYTES)
  buffer.write('RIFF', 0, 'ascii')
  buffer.write('WEBP', 8, 'ascii')
  buffer.write(fourCc, 12, 'ascii')
  return buffer
}

function buildMinimalWebpVp8x(width: number, height: number): Uint8Array {
  const buffer = createWebpContainer('VP8X')
  const encodedWidth = width - 1
  const encodedHeight = height - 1
  buffer[24] = encodedWidth & 0xff
  buffer[25] = (encodedWidth >> 8) & 0xff
  buffer[26] = (encodedWidth >> 16) & 0xff
  buffer[27] = encodedHeight & 0xff
  buffer[28] = (encodedHeight >> 8) & 0xff
  buffer[29] = (encodedHeight >> 16) & 0xff
  return new Uint8Array(buffer)
}

function buildMinimalWebpVp8l(width: number, height: number): Uint8Array {
  const buffer = createWebpContainer('VP8L')
  buffer[20] = 0x2f
  const bits = ((width - 1) & 0x3fff) | (((height - 1) & 0x3fff) << 14)
  buffer.writeUInt32LE(bits >>> 0, 21)
  return new Uint8Array(buffer)
}

function buildMinimalWebpVp8(width: number, height: number): Uint8Array {
  const buffer = createWebpContainer('VP8 ')
  buffer[23] = 0x9d
  buffer[24] = 0x01
  buffer[25] = 0x2a
  buffer.writeUInt16LE(width, 26)
  buffer.writeUInt16LE(height, 28)
  return new Uint8Array(buffer)
}

function buildMinimalJpeg(width: number, height: number, exifOrientation?: number): Uint8Array {
  const chunks: Buffer[] = [Buffer.from([0xff, 0xd8])]
  if (exifOrientation !== undefined) {
    const exif = Buffer.alloc(32)
    exif.write('Exif\0\0', 0, 'ascii')
    exif.writeUInt16BE(0x4d4d, 6) // Big-endian TIFF header
    exif.writeUInt16BE(0x002a, 8)
    exif.writeUInt32BE(8, 10)
    exif.writeUInt16BE(1, 14) // 1 IFD entry
    exif.writeUInt16BE(0x0112, 16) // Orientation tag
    exif.writeUInt16BE(3, 18) // SHORT
    exif.writeUInt32BE(1, 20)
    exif.writeUInt16BE(exifOrientation, 24)
    const app1Header = Buffer.alloc(4)
    app1Header.writeUInt16BE(0xffe1, 0)
    app1Header.writeUInt16BE(exif.byteLength + 2, 2)
    chunks.push(app1Header, exif)
  }
  const sof0 = Buffer.alloc(11)
  sof0.writeUInt16BE(0xffc0, 0)
  sof0.writeUInt16BE(9, 2)
  sof0[4] = 8
  sof0.writeUInt16BE(height, 5)
  sof0.writeUInt16BE(width, 7)
  sof0[9] = 3
  chunks.push(sof0, Buffer.from([0xff, 0xd9]))
  return new Uint8Array(Buffer.concat(chunks))
}

describe('QQConfigSchema & secret resolution', () => {
  it('parses minimal valid config with strict defaults and prefaulted nested objects', () => {
    const parsed = QQConfigSchema.parse({ appId: TEST_APP_ID, secret: 'super-secret' })
    expect(parsed.mode).toBe('websocket')
    expect(parsed.botType).toBe('private')
    expect(parsed.isSandbox).toBe(false)
    expect(parsed.ws.intents).toBe(DEFAULT_QQ_INTENTS)
    expect(parsed.webhook.host).toBe('127.0.0.1')
    expect(parsed.webhook.port).toBe(8080)
    expect(parsed.messaging.shouldUseMarkdownForAt).toBe(true)
    expect(parsed.messaging.allowedMediaHosts).toContain('myqcloud.com')
  })

  it('rejects unknown keys via .strict() and emits Chinese errors for invalid fields', () => {
    const unknownFieldResult = QQConfigSchema.safeParse({
      appId: TEST_APP_ID,
      secret: 'abc',
      extraField: true,
    })
    expect(unknownFieldResult.success).toBe(false)

    const emptyAppIdResult = QQConfigSchema.safeParse({ appId: '', secret: 'abc' })
    expect(emptyAppIdResult.success).toBe(false)
    expect(emptyAppIdResult.error?.issues[0]?.message).toContain('AppID')

    const badShardResult = QQConfigSchema.safeParse({
      appId: TEST_APP_ID,
      secret: 'abc',
      ws: { shardId: 2, shardCount: 2 },
    })
    expect(badShardResult.success).toBe(false)
    expect(badShardResult.error?.issues[0]?.message).toContain('shardId')
  })

  it('rejects allowInsecureLocalOnly on mountOnWebui or non-loopback host', () => {
    const webuiParseResult = QQConfigSchema.safeParse({
      appId: TEST_APP_ID,
      secret: 'abc',
      mode: 'webhook',
      webhook: { mountOnWebui: true, allowInsecureLocalOnly: true },
    })
    expect(webuiParseResult.success).toBe(false)
    expect(webuiParseResult.error?.issues[0]?.message).toContain('WebUI')

    const publicHostParseResult = QQConfigSchema.safeParse({
      appId: TEST_APP_ID,
      secret: 'abc',
      mode: 'webhook',
      webhook: { host: '0.0.0.0', allowInsecureLocalOnly: true },
    })
    expect(publicHostParseResult.success).toBe(false)
    expect(publicHostParseResult.error?.issues[0]?.message).toContain('回环地址')
  })

  it('rejects invalid ws.gatewayUrl protocol', () => {
    const parseResult = QQConfigSchema.safeParse({
      appId: TEST_APP_ID,
      secret: 'abc',
      ws: { gatewayUrl: 'https://example.com/gw' },
    })
    expect(parseResult.success).toBe(false)
    expect(parseResult.error?.issues[0]?.message).toContain('ws://')
  })

  it('resolves secret references and scrubs sensitive values from errors', () => {
    const ctx = new Context()
    const secretRef = `$${'{secret:qq_app_secret}'}`
    expect(
      resolveQQSecret(ctx, secretRef, (secretKey) =>
        secretKey === 'qq_app_secret' ? 'resolved-secret' : undefined,
      ),
    ).toBe('resolved-secret')
    expect(() => resolveQQSecret(ctx, secretRef, () => undefined)).toThrow(
      /CONFIG_SECRET_NOT_FOUND|not available/,
    )

    const envKey = 'ELYSIA_QQ_TEST_SECRET_ENV'
    process.env[envKey] = 'from-env-value'
    try {
      const envRef = `$${'{env:'}${envKey}}`
      expect(resolveQQSecret(ctx, envRef)).toBe('from-env-value')
    } finally {
      delete process.env[envKey]
    }

    const config = QQConfigSchema.parse({ appId: '123', secret: 'my-secret-xyz' })
    const secrets = collectQQSecretsForScrubbing(ctx, config, ['tok-999'])
    expect(
      scrubQQSecrets('Authorization: QQBot tok-999 secret=my-secret-xyz', secrets),
    ).not.toContain('my-secret-xyz')
    const sanitized = sanitizeQQError(new Error('leak my-secret-xyz'), secrets) as Error
    expect(sanitized.message).toBe('leak ***')
  })

  it('rewrites production hosts to sandbox without double prefixing', () => {
    expect(resolveQQApiBaseUrl('https://api.sgroup.qq.com', false)).toBe(
      'https://api.sgroup.qq.com',
    )
    expect(resolveQQApiBaseUrl('https://api.sgroup.qq.com/', true)).toBe(
      'https://sandbox.api.sgroup.qq.com',
    )
    expect(resolveQQApiBaseUrl('https://api.bot.qq.com', true)).toBe(
      'https://sandbox.api.bot.qq.com',
    )
    expect(resolveQQApiBaseUrl('https://sandbox.api.sgroup.qq.com', true)).toBe(
      'https://sandbox.api.sgroup.qq.com',
    )
  })
})

describe('Ed25519 crypto helpers', () => {
  it('derives deterministic 32-byte seed and signs Op 13 challenge verifiable by public key', () => {
    const shortSecret = 'qq-secret'
    const seed = deriveEd25519Seed(shortSecret)
    expect(seed.byteLength).toBe(ED25519_SEED_BYTES)
    expect(seed.subarray(0, shortSecret.length).toString('utf8')).toBe(shortSecret)

    const longSecret = '0123456789abcdef0123456789abcdef-extra'
    expect(deriveEd25519Seed(longSecret).toString('utf8')).toBe(
      longSecret.slice(0, ED25519_SEED_BYTES),
    )

    const signed = signQQWebhookChallenge(shortSecret, '1700000000', 'plain-token-abc')
    expect(signed.plain_token).toBe('plain-token-abc')
    expect(signed.signature).toMatch(ED25519_HEX_SIGNATURE_PATTERN)

    const privateKey = createPrivateKey({
      key: Buffer.concat([ED25519_PKCS8_PREFIX, seed]),
      format: 'der',
      type: 'pkcs8',
    })
    const publicKey = createPublicKey(privateKey)
    const isValid = verify(
      null,
      Buffer.from('1700000000plain-token-abc', 'utf8'),
      publicKey,
      Buffer.from(signed.signature, 'hex'),
    )
    expect(isValid).toBe(true)
  })

  it('verifies valid webhook signature and rejects tampered payload or malformed hex', () => {
    const secret = 'test-webhook-secret'
    const timestamp = '1700000001'
    const body = JSON.stringify({ op: 0, t: 'C2C_MESSAGE_CREATE', d: { id: 'm1' } })
    const signature = signQQWebhookChallenge(secret, timestamp, body).signature

    expect(verifyQQWebhookSignature(secret, timestamp, body, signature)).toBe(true)
    expect(verifyQQWebhookSignature(secret, timestamp, `${body} `, signature)).toBe(false)
    expect(verifyQQWebhookSignature(secret, '1700000002', body, signature)).toBe(false)
    expect(verifyQQWebhookSignature(secret, timestamp, body, 'not-hex')).toBe(false)
  })
})

describe('probeImageMetadata', () => {
  it('detects PNG, GIF, WebP (VP8X/VP8L/VP8 ), and JPEG with EXIF orientation swap', () => {
    expect(probeImageMetadata(buildMinimalPng(640, 480))).toEqual({
      mime: 'image/png',
      ext: 'png',
      width: 640,
      height: 480,
    })
    expect(probeImageMetadata(buildMinimalGif(320, 240))).toEqual({
      mime: 'image/gif',
      ext: 'gif',
      width: 320,
      height: 240,
    })
    expect(probeImageMetadata(buildMinimalWebpVp8x(800, 600))).toEqual({
      mime: 'image/webp',
      ext: 'webp',
      width: 800,
      height: 600,
    })
    expect(probeImageMetadata(buildMinimalWebpVp8l(512, 256))).toEqual({
      mime: 'image/webp',
      ext: 'webp',
      width: 512,
      height: 256,
    })
    expect(probeImageMetadata(buildMinimalWebpVp8(1024, 768))).toEqual({
      mime: 'image/webp',
      ext: 'webp',
      width: 1024,
      height: 768,
    })
    expect(probeImageMetadata(buildMinimalJpeg(1200, 800))).toEqual({
      mime: 'image/jpeg',
      ext: 'jpg',
      width: 1200,
      height: 800,
    })
    expect(probeImageMetadata(buildMinimalJpeg(1200, 800, 6))).toEqual({
      mime: 'image/jpeg',
      ext: 'jpg',
      width: 800,
      height: 1200,
    })
    expect(probeImageMetadata(new Uint8Array([1, 2, 3]))).toBeNull()
  })
})

describe('channel codec, state caches & timestamp parser', () => {
  it('encodes and decodes all 4 QQ surfaces respecting ChannelTargetSchema invariant', () => {
    const group = encodeQQGroupTarget('bot1', 'GRP_1')
    expect(() => ChannelTargetSchema.parse(group)).not.toThrow()
    expect(parseQQChannelId(group.channelId, group.guildId)).toEqual({
      kind: 'group',
      groupOpenid: 'GRP_1',
    })

    const c2c = encodeQQC2CTarget('bot1', 'USR_1')
    expect(() => ChannelTargetSchema.parse(c2c)).not.toThrow()
    expect(c2c.guildId).toBeUndefined()
    expect(parseQQChannelId(c2c.channelId, c2c.guildId)).toEqual({
      kind: 'c2c',
      userOpenid: 'USR_1',
    })

    const guildCh = encodeQQGuildChannelTarget('bot1', 'G_1', 'C_1')
    expect(() => ChannelTargetSchema.parse(guildCh)).not.toThrow()
    expect(parseQQChannelId(guildCh.channelId, guildCh.guildId)).toEqual({
      kind: 'guild-channel',
      channelId: 'C_1',
      guildId: 'G_1',
    })

    const dms = encodeQQGuildDmsTarget('bot1', 'DMG_1', 'DMC_1')
    expect(() => ChannelTargetSchema.parse(dms)).not.toThrow()
    expect(dms.guildId).toBeUndefined()
    expect(parseQQChannelId(dms.channelId, dms.guildId)).toEqual({
      kind: 'guild-dms',
      dmGuildId: 'DMG_1',
      channelId: 'DMC_1',
    })
  })

  it('tracks passive replies with monotonic msg_seq and expiration', () => {
    let clock = 1_000_000
    const tracker = new PassiveReplyTracker({ now: () => clock })
    tracker.recordMessage('qq:bot1:GRP_1', 'msg-1')
    expect(tracker.allocatePassiveReply('qq:bot1:GRP_1')).toEqual({ msgId: 'msg-1', msgSeq: 1 })
    expect(tracker.allocatePassiveReply('qq:bot1:GRP_1', 'msg-1')).toEqual({
      msgId: 'msg-1',
      msgSeq: 2,
    })
    expect(tracker.nextSequenceForMessage('msg-1', 2)).toBe(3)

    clock += PASSIVE_REPLY_TTL_MS + 1
    expect(tracker.allocatePassiveReply('qq:bot1:GRP_1')).toEqual({})
  })

  it('correlates REFIDX_* entries and deduplicates events with LRU + TTL', () => {
    const ext = ['msg_idx=REFIDX_OWN_1', 'ref_msg_idx=REFIDX_QUOTED_0']
    expect(extractReferenceFromExt(ext)).toBe('REFIDX_OWN_1')
    expect(extractQuotedReferenceFromExt(ext)).toBe('REFIDX_QUOTED_0')

    let clock = 500_000
    const refs = new MessageReferenceCache({ maxEntries: 2, ttlMs: 120_000, now: () => clock })
    refs.record('GRP_1', 'm1', 'REF_1')
    expect(refs.getRefIdx('GRP_1', 'm1')).toBe('REF_1')
    expect(refs.getMessageId('REF_1')).toBe('m1')
    clock += 120_001
    expect(refs.getRefIdx('GRP_1', 'm1')).toBeUndefined()

    const dedupe = new BoundedEventDeduplicator({ maxEntries: 2, ttlMs: 10_000, now: () => clock })
    expect(dedupe.tryReserve('e1')).toBe(true)
    expect(dedupe.tryReserve('e1')).toBe(false)
    dedupe.commit('e1')
    expect(dedupe.tryReserve('e1')).toBe(false)
    dedupe.release('e2')
    expect(dedupe.tryReserve('e2')).toBe(true)
    dedupe.commit('e2')
    expect(dedupe.tryReserve('e3')).toBe(true)
    dedupe.commit('e3')
    expect(dedupe.size).toBe(2)
  })

  it('parses ISO and Go monotonic clock timestamp strings', () => {
    const isoMs = parseQQTimestamp('2026-12-22T00:30:00+08:00')
    const goMs = parseQQTimestamp('2026-12-22 00:30:00 +0800 CST m=+123.456789')
    expect(goMs).toBe(isoMs)
    expect(parseQQTimestamp(undefined, 42)).toBe(42)
  })
})
