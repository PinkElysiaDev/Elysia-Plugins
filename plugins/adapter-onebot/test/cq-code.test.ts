import { ElysiaError } from '@elysia-ai/kernel'
import { type Element, ElementType, h, ProtocolErrorCode } from '@elysia-ai/protocol'
import { describe, expect, it } from 'vitest'
import {
  CardSecurityMode,
  escapeCQParam,
  escapeCQText,
  OneBotConfigSchema,
  OneBotMode,
  type OneBotSegment,
  oneBotMessageToElements,
  parseCQCodeToSegments,
  sanitizeCardField,
  sanitizeOneBotCard,
  stringifySegmentsToCQCode,
  unescapeCQ,
} from '../src/index.ts'

const OVERSIZED_CARD_LIMIT_BYTES = 128
const MALFORMED_XML_REPETITIONS = 2_000
const MAX_LINEAR_SANITIZE_MS = 50

describe('CQ code escaping, single-pass unescaping, and bidirectional translation', () => {
  it('prevents double-decoding CQ injection by decoding &amp; strictly once/last', () => {
    // Raw literal "&amp;#91;CQ:at,qq=10086&amp;#93;" must NEVER double-decode or become an `at` node.
    const doubleEncodedInput = '&amp;#91;CQ:at,qq=10086&amp;#93;'
    const parsedDoubleEncoded = oneBotMessageToElements(doubleEncodedInput)
    expect(parsedDoubleEncoded).toHaveLength(1)
    expect(parsedDoubleEncoded[0]?.type).toBe(ElementType.TEXT)
    expect((parsedDoubleEncoded[0] as Element<'text'>).attrs.content).toBe(
      '&#91;CQ:at,qq=10086&#93;',
    )

    // Escaped literal CQ text "&#91;CQ:at,qq=10086&#93;" decodes to plain text "[CQ:at,qq=10086]".
    const escapedLiteral = oneBotMessageToElements('&#91;CQ:at,qq=10086&#93;')
    expect(escapedLiteral).toHaveLength(1)
    expect(escapedLiteral[0]?.type).toBe(ElementType.TEXT)
    expect((escapedLiteral[0] as Element<'text'>).attrs.content).toBe('[CQ:at,qq=10086]')

    // Exact round-trip for text and parameter values containing special chars.
    const tricky = 'a & b [CQ:at,qq=1], c=&amp;#91;x'
    expect(unescapeCQ(escapeCQText(tricky))).toBe(tricky)
    expect(unescapeCQ(escapeCQParam(tricky))).toBe(tricky)
  })

  it('produces deep-equal Element[] from equivalent CQ-code string and Array segments', () => {
    const cqWire =
      '[CQ:reply,id=99][CQ:at,qq=10086] hello &#91;world&#93;[CQ:image,url=https://gchat.qpic.cn/a.png,file=a.png][CQ:at,qq=all]'
    const arrayWire: OneBotSegment[] = [
      { type: 'reply', data: { id: '99' } },
      { type: 'at', data: { qq: '10086' } },
      { type: 'text', data: { text: ' hello [world]' } },
      { type: 'image', data: { url: 'https://gchat.qpic.cn/a.png', file: 'a.png' } },
      { type: 'at', data: { qq: 'all' } },
    ]

    const fromCQ = oneBotMessageToElements(cqWire)
    const fromArray = oneBotMessageToElements(arrayWire)
    expect(fromCQ).toEqual(fromArray)
    expect(fromCQ).toEqual(
      h.normalize([
        h.quote('99'),
        h.at('10086'),
        ' hello [world]',
        h.image('https://gchat.qpic.cn/a.png'),
        h.atAll(),
      ]),
    )
  })

  it('round-trips segments with base64 "=" padding and handles unclosed CQ tags safely', () => {
    const segments: OneBotSegment[] = [
      { type: 'text', data: { text: 'pic: ' } },
      { type: 'image', data: { file: 'base64://SGVsbG8==' } },
      { type: 'face', data: { id: '14' } },
    ]
    const wire = stringifySegmentsToCQCode(segments)
    expect(parseCQCodeToSegments(wire)).toEqual(segments)

    const unclosed = parseCQCodeToSegments('prefix [CQ:image,file=broken')
    expect(unclosed).toEqual([{ type: 'text', data: { text: 'prefix [CQ:image,file=broken' } }])

    // Unclosed "[CQ:broken " before a valid "[CQ:at,qq=10086]" must not swallow the valid tag.
    const recovered = parseCQCodeToSegments('[CQ:broken [CQ:at,qq=10086]')
    expect(recovered).toEqual([
      { type: 'text', data: { text: '[CQ:broken ' } },
      { type: 'at', data: { qq: '10086' } },
    ])
  })
})

describe('JSON and XML card anti-phishing sanitization', () => {
  it('strips dangerous schemes and control chars from JSON Ark cards and omits raw by default', () => {
    const maliciousJsonCard = JSON.stringify({
      prompt: '[分享] 免费领取\u0000\n mqqapi://forward/url?url=evil',
      meta: {
        news: {
          tag: '官方公告',
          title: '点击查看 javascript:alert(1)',
          desc: '详情 http://phish.example/login https://safe.example/docs',
          jumpUrl: 'mqqapi://card/show_pslcard',
        },
      },
    })

    const sanitized = oneBotMessageToElements([{ type: 'json', data: { data: maliciousJsonCard } }])
    expect(sanitized).toHaveLength(1)
    expect(sanitized[0]?.type).toBe(ElementType.TEXT)
    const text = (sanitized[0] as Element<'text'>).attrs.content
    expect(text).toContain('[卡片摘要]')
    expect(text).toContain('官方公告')
    expect(text).toContain('https://safe.example/docs')
    expect(text).not.toContain('javascript:')
    expect(text).not.toContain('mqqapi://')
    expect(text).not.toContain('http://phish.example')
    expect(text).not.toContain('\u0000')
  })

  it('sanitizes XML cards linearly, enforces maxCardBytes, and honors drop/allowRawCards modes', () => {
    const xmlCard =
      '<msg brief="[链接] 点击"><item><title>更新通知</title><summary>点击 file:///etc/passwd 查看</summary></item><source name="GitHub"/></msg>'
    const summaryElements = sanitizeOneBotCard('xml', xmlCard)
    expect(summaryElements).toHaveLength(1)
    const summary = (summaryElements[0] as Element<'text'>).attrs.content
    expect(summary).toContain('[卡片摘要]')
    expect(summary).toContain('GitHub')
    expect(summary).toContain('更新通知')
    expect(summary).not.toContain('file:///')

    const withRaw = sanitizeOneBotCard('xml', xmlCard, { allowRawCards: true })
    expect(withRaw).toHaveLength(2)
    expect(withRaw[1]?.type).toBe(ElementType.RAW)

    expect(sanitizeOneBotCard('xml', xmlCard, { mode: CardSecurityMode.DROP })).toEqual([])

    const oversized = sanitizeOneBotCard('json', 'x'.repeat(OVERSIZED_CARD_LIMIT_BYTES + 1), {
      maxCardBytes: OVERSIZED_CARD_LIMIT_BYTES,
    })
    expect(oversized).toEqual([h.text('[已拦截超长卡片]')])

    expect(() => sanitizeOneBotCard('xml', xmlCard, { maxCardBytes: Number.NaN })).toThrowError(
      ElysiaError,
    )
    try {
      sanitizeOneBotCard('xml', xmlCard, { maxCardBytes: Number.NaN })
    } catch (error: unknown) {
      expect((error as ElysiaError).code).toBe(ProtocolErrorCode.INVALID_ELEMENT)
    }

    // Pathological malformed XML without closing brackets must stay linear-time.
    const startedAt = performance.now()
    const pathological = '<source '.repeat(MALFORMED_XML_REPETITIONS)
    const result = sanitizeOneBotCard('xml', pathological, {
      maxCardBytes: pathological.length + 1,
    })
    expect(result).toEqual([h.text('[卡片摘要]')])
    expect(performance.now() - startedAt).toBeLessThan(MAX_LINEAR_SANITIZE_MS)
  })

  it('strips all non-https schemes, BiDi spoof chars, Unicode case-expansion drift, and XML prefix collisions', () => {
    const cleaned = sanitizeCardField(
      '领奖 ftp://evil.com/a weixin://dl/x blob:https://x \u202egpj.exe https://safe.example/ok',
    )
    expect(cleaned).not.toContain('ftp://')
    expect(cleaned).not.toContain('weixin://')
    expect(cleaned).not.toContain('blob:')
    expect(cleaned).not.toContain('\u202e')
    expect(cleaned).toContain('https://safe.example/ok')

    const turkishXml = `<msg>${'İ'.repeat(15)}<title>RealTitle</title></msg>`
    const turkishSummary = sanitizeOneBotCard('xml', turkishXml)
    expect((turkishSummary[0] as Element<'text'>).attrs.content).toContain('RealTitle')

    const collisionXml =
      '<msg not_brief="EVIL_PAYLOAD" brief="REAL_BRIEF"><title_fake/><title>REAL_TITLE</title></msg>'
    const collisionSummary = sanitizeOneBotCard('xml', collisionXml)
    const summaryText = (collisionSummary[0] as Element<'text'>).attrs.content
    expect(summaryText).toContain('REAL_TITLE')
    expect(summaryText).toContain('REAL_BRIEF')
    expect(summaryText).not.toContain('EVIL_PAYLOAD')
  })
})

describe('OneBotConfigSchema Zod v4 defaults and secret metadata', () => {
  it('applies prefault({}) nested defaults and validates mode-specific endpoint protocols', () => {
    const parsedWs = OneBotConfigSchema.parse({
      mode: OneBotMode.WS,
      endpoint: 'ws://127.0.0.1:3001',
    })
    expect(parsedWs.rateLimit.ratePerSec).toBe(3)
    expect(parsedWs.rateLimit.burst).toBe(5)
    expect(parsedWs.cardSecurity.mode).toBe(CardSecurityMode.REDACT_SUMMARY)
    expect(parsedWs.cardSecurity.allowRawCards).toBe(false)
    expect(parsedWs.mediaCache.policy).toBe('on-demand')

    expect(OneBotConfigSchema.safeParse({ mode: OneBotMode.WS }).success).toBe(false)
    expect(
      OneBotConfigSchema.safeParse({ mode: OneBotMode.WS, endpoint: 'http://127.0.0.1:3001' })
        .success,
    ).toBe(false)
    expect(
      OneBotConfigSchema.safeParse({ mode: OneBotMode.HTTP, endpoint: 'ws://127.0.0.1:3001' })
        .success,
    ).toBe(false)
    expect(OneBotConfigSchema.safeParse({ mode: OneBotMode.WS_REVERSE }).success).toBe(false)
    expect(
      OneBotConfigSchema.safeParse({ mode: OneBotMode.WS_REVERSE, accessToken: 'reverse-tok' })
        .success,
    ).toBe(true)
    expect(
      OneBotConfigSchema.safeParse({
        mode: OneBotMode.WS_REVERSE,
        allowInsecureLocalOnly: true,
      }).success,
    ).toBe(true)

    expect(OneBotConfigSchema.shape.accessToken.meta()).toMatchObject({
      secret: true,
      secretKeyHint: 'onebot_access_token',
    })
    expect(OneBotConfigSchema.shape.webhookSecret.meta()).toMatchObject({
      secret: true,
      secretKeyHint: 'onebot_webhook_secret',
    })
  })
})
