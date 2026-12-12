import { ElysiaError } from '@elysia-ai/kernel'
import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  isOneBotActionSuccess,
  ONEBOT_ASYNC_RETCODE,
  ONEBOT_OK_RETCODE,
  ONEBOT_RISK_RETCODE,
  OneBotEchoBroker,
  OneBotGuildRateLimiter,
  resolveRateLimitBucketKey,
} from '../src/index.ts'

const BROKER_TIMEOUT_MS = 200
const RATE_PER_SEC = 3
const BURST_SIZE = 5
const TOTAL_BURST_TEST_MESSAGES = 10
const MIN_PACED_INTERVAL_MS = 333
const RISK_BASE_BACKOFF_MS = 10_000
const RISK_SECOND_BACKOFF_MS = 30_000
const RISK_MAX_BACKOFF_MS = 60_000
const SMALL_QUEUE_LIMIT = 2

describe('OneBotEchoBroker correlation, cancellation, and error mapping', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('correlates out-of-order action responses by echo UUID and cleans up pending entries', async () => {
    const broker = new OneBotEchoBroker(BROKER_TIMEOUT_MS)
    const sentFrames: Array<{ readonly action: string; readonly echo: string }> = []

    const sendFrame = (raw: string): void => {
      sentFrames.push(JSON.parse(raw) as { action: string; echo: string })
    }

    const firstPromise = broker.call<{ readonly id: number }>(sendFrame, 'send_group_msg', {
      group_id: 1,
    })
    const secondPromise = broker.call<{ readonly id: number }>(sendFrame, 'get_login_info', {})
    expect(broker.pendingCount).toBe(2)

    // Reply out of order: second frame resolves before first frame.
    expect(
      broker.handleResponse({
        status: 'ok',
        retcode: 0,
        data: { id: 2 },
        echo: sentFrames[1]?.echo,
      }),
    ).toBe(true)
    expect(
      broker.handleResponse({
        status: 'ok',
        retcode: 0,
        data: { id: 1 },
        echo: sentFrames[0]?.echo,
      }),
    ).toBe(true)
    expect(broker.handleResponse({ status: 'ok', retcode: 0, data: {}, echo: 'unknown' })).toBe(
      false,
    )

    await expect(firstPromise).resolves.toEqual({ id: 1 })
    await expect(secondPromise).resolves.toEqual({ id: 2 })
    expect(broker.pendingCount).toBe(0)
  })

  it('handles pre-aborted signals, mid-flight abort, timeouts, and NaN timeout validation', async () => {
    vi.useFakeTimers()
    const broker = new OneBotEchoBroker(BROKER_TIMEOUT_MS)
    let sendCount = 0
    const sendFrame = (): void => {
      sendCount += 1
    }

    const preAborted = new AbortController()
    preAborted.abort(new Error('pre-aborted'))
    await expect(
      broker.call(sendFrame, 'send_group_msg', {}, { signal: preAborted.signal }),
    ).rejects.toThrowError('pre-aborted')
    expect(sendCount).toBe(0)

    const liveController = new AbortController()
    const abortedPromise = broker.call(
      sendFrame,
      'send_group_msg',
      {},
      { signal: liveController.signal },
    )
    expect(broker.pendingCount).toBe(1)
    liveController.abort(new Error('cancelled-midflight'))
    await expect(abortedPromise).rejects.toThrowError('cancelled-midflight')
    expect(broker.pendingCount).toBe(0)

    const timedOutPromise = broker.call(sendFrame, 'send_group_msg', {})
    const timedOutAssertion = expect(timedOutPromise).rejects.toMatchObject({
      code: ProtocolErrorCode.UPSTREAM_FAILED,
      httpStatus: 504,
      retryable: true,
    })
    await vi.advanceTimersByTimeAsync(BROKER_TIMEOUT_MS)
    await timedOutAssertion
    expect(broker.pendingCount).toBe(0)

    expect(() =>
      broker.call(sendFrame, 'send_group_msg', {}, { timeoutMs: Number.NaN }),
    ).toThrowError(ElysiaError)
  })

  it('maps retcode 1200 to PROTO_RATE_LIMITED and fails fast on rejectAll or send throw', async () => {
    const broker = new OneBotEchoBroker(BROKER_TIMEOUT_MS)
    const sentEchoes: string[] = []
    const sendFrame = (raw: string): void => {
      sentEchoes.push((JSON.parse(raw) as { echo: string }).echo)
    }

    const riskPromise = broker.call(sendFrame, 'send_group_msg', {})
    broker.handleResponse({
      status: 'failed',
      retcode: ONEBOT_RISK_RETCODE,
      data: null,
      wording: '发送消息频繁，触发风控',
      echo: sentEchoes[0],
    })
    await expect(riskPromise).rejects.toMatchObject({
      code: ProtocolErrorCode.RATE_LIMITED,
      httpStatus: 429,
      retryable: true,
    })

    const sendErrorPromise = broker.call(
      () => {
        throw new Error('socket write failed')
      },
      'send_group_msg',
      {},
    )
    await expect(sendErrorPromise).rejects.toThrowError('socket write failed')
    expect(broker.pendingCount).toBe(0)

    const pendingA = broker.call(sendFrame, 'send_group_msg', {})
    const pendingB = broker.call(sendFrame, 'send_group_msg', {})
    expect(broker.pendingCount).toBe(2)

    broker.rejectAll(
      createProtocolError({
        code: ProtocolErrorCode.BOT_OFFLINE,
        message: 'disconnected',
        httpStatus: 503,
        retryable: true,
      }),
    )
    await expect(pendingA).rejects.toMatchObject({ code: ProtocolErrorCode.BOT_OFFLINE })
    await expect(pendingB).rejects.toMatchObject({ code: ProtocolErrorCode.BOT_OFFLINE })
    expect(broker.pendingCount).toBe(0)
  })

  it('accepts OneBot async action responses (status: "async" or retcode: 1) as success and rejects failed frames', async () => {
    expect(isOneBotActionSuccess({ status: 'ok', retcode: ONEBOT_OK_RETCODE })).toBe(true)
    expect(isOneBotActionSuccess({ status: 'async', retcode: ONEBOT_ASYNC_RETCODE })).toBe(true)
    expect(isOneBotActionSuccess({ status: 'async', retcode: ONEBOT_OK_RETCODE })).toBe(true)
    expect(isOneBotActionSuccess({ status: 'ok', retcode: ONEBOT_ASYNC_RETCODE })).toBe(true)
    expect(isOneBotActionSuccess({ status: 'failed', retcode: ONEBOT_OK_RETCODE })).toBe(false)
    expect(isOneBotActionSuccess({ status: 'failed', retcode: ONEBOT_ASYNC_RETCODE })).toBe(false)
    expect(isOneBotActionSuccess({ status: 'ok', retcode: 1400 })).toBe(false)

    const broker = new OneBotEchoBroker(BROKER_TIMEOUT_MS)
    const sentEchoes: string[] = []
    const sendFrame = (raw: string): void => {
      sentEchoes.push((JSON.parse(raw) as { echo: string }).echo)
    }

    const asyncNullPromise = broker.call<null>(sendFrame, 'send_group_msg', { group_id: 1 })
    const asyncRetcodeOnlyPromise = broker.call<{ readonly message_id: number }>(
      sendFrame,
      'send_private_msg',
      { user_id: 2 },
    )
    const failedAsyncRetcodePromise = broker.call(sendFrame, 'send_group_msg', { group_id: 3 })

    broker.handleResponse({
      status: 'async',
      retcode: ONEBOT_ASYNC_RETCODE,
      data: null,
      echo: sentEchoes[0],
    })
    broker.handleResponse({
      status: 'ok',
      retcode: ONEBOT_ASYNC_RETCODE,
      data: { message_id: 99 },
      echo: sentEchoes[1],
    })
    broker.handleResponse({
      status: 'failed',
      retcode: ONEBOT_ASYNC_RETCODE,
      data: null,
      wording: 'explicitly failed',
      echo: sentEchoes[2],
    })

    await expect(asyncNullPromise).resolves.toBeNull()
    await expect(asyncRetcodeOnlyPromise).resolves.toEqual({ message_id: 99 })
    await expect(failedAsyncRetcodePromise).rejects.toMatchObject({
      code: ProtocolErrorCode.UPSTREAM_FAILED,
      message: 'explicitly failed',
    })
    expect(broker.pendingCount).toBe(0)
  })
})

describe('OneBotGuildRateLimiter per-guild token bucket and risk backoff', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('allows immediate burst of 5, paces remaining at 3 msg/s, and isolates different guilds', async () => {
    vi.useFakeTimers()
    const limiter = new OneBotGuildRateLimiter({
      ratePerSec: RATE_PER_SEC,
      burst: BURST_SIZE,
      maxQueuePerGuild: 32,
      riskBackoffBaseMs: RISK_BASE_BACKOFF_MS,
      riskBackoffMaxMs: RISK_MAX_BACKOFF_MS,
      now: () => Date.now(),
    })

    const guildAKey = resolveRateLimitBucketKey({
      platform: 'onebot',
      botId: '1',
      channelId: 'g-a',
      guildId: 'g-a',
      isDirect: false,
    })
    const guildBKey = resolveRateLimitBucketKey({
      platform: 'onebot',
      botId: '1',
      channelId: 'g-b',
      guildId: 'g-b',
      isDirect: false,
    })

    const startTime = Date.now()
    const completedOffsets: number[] = []
    const groupAPermits = Array.from({ length: TOTAL_BURST_TEST_MESSAGES }, () =>
      limiter.acquire(guildAKey).then(() => {
        completedOffsets.push(Date.now() - startTime)
      }),
    )

    // Flush microtasks: first 5 burst permits resolve immediately at offset 0.
    await Promise.resolve()
    await Promise.resolve()
    expect(completedOffsets).toHaveLength(BURST_SIZE)
    expect(completedOffsets.every((offset) => offset === 0)).toBe(true)

    // Guild B must resolve immediately without waiting for Guild A's queue.
    let isGuildBResolved = false
    await limiter.acquire(guildBKey).then(() => {
      isGuildBResolved = true
    })
    expect(isGuildBResolved).toBe(true)

    // Advance fake clock to drain remaining 5 permits at >= 333ms intervals.
    for (let step = 0; step < TOTAL_BURST_TEST_MESSAGES - BURST_SIZE; step += 1) {
      await vi.advanceTimersByTimeAsync(MIN_PACED_INTERVAL_MS + 1)
    }
    await Promise.all(groupAPermits)

    expect(completedOffsets).toHaveLength(TOTAL_BURST_TEST_MESSAGES)
    for (let index = BURST_SIZE; index < TOTAL_BURST_TEST_MESSAGES; index += 1) {
      const currentOffset = completedOffsets[index] ?? 0
      const previousOffset = completedOffsets[index - 1] ?? 0
      expect(currentOffset - previousOffset).toBeGreaterThanOrEqual(MIN_PACED_INTERVAL_MS)
    }

    limiter.dispose()
  })

  it('enforces queue overflow, AbortSignal removal, and exponential 10s -> 30s -> 60s risk backoff', async () => {
    vi.useFakeTimers()
    const limiter = new OneBotGuildRateLimiter({
      ratePerSec: 1,
      burst: 1,
      maxQueuePerGuild: SMALL_QUEUE_LIMIT,
      riskBackoffBaseMs: RISK_BASE_BACKOFF_MS,
      riskBackoffMaxMs: RISK_MAX_BACKOFF_MS,
      now: () => Date.now(),
    })

    const key = 'guild:risk-room'
    await limiter.acquire(key) // Consumes burst token.

    const abortController = new AbortController()
    const queuedOne = limiter.acquire(key, abortController.signal)
    const queuedTwo = limiter.acquire(key)

    // Third queued waiter exceeds maxQueuePerGuild = 2 -> fast fail with PROTO_RATE_LIMITED.
    await expect(limiter.acquire(key)).rejects.toMatchObject({
      code: ProtocolErrorCode.RATE_LIMITED,
      httpStatus: 429,
    })

    abortController.abort(new Error('user cancelled'))
    await expect(queuedOne).rejects.toThrowError('user cancelled')

    // Risk control escalates 10s -> 30s -> 60s and rejects queued waiters immediately.
    const firstCooldown = limiter.recordRiskControl(key)
    expect(firstCooldown).toBe(RISK_BASE_BACKOFF_MS)
    await expect(queuedTwo).rejects.toMatchObject({
      code: ProtocolErrorCode.RATE_LIMITED,
      details: { retryAfterMs: RISK_BASE_BACKOFF_MS },
    })
    await expect(limiter.acquire(key)).rejects.toMatchObject({
      code: ProtocolErrorCode.RATE_LIMITED,
    })

    expect(limiter.recordRiskControl(key)).toBe(RISK_SECOND_BACKOFF_MS)
    expect(limiter.recordRiskControl(key)).toBe(RISK_MAX_BACKOFF_MS)
    expect(limiter.recordRiskControl(key)).toBe(RISK_MAX_BACKOFF_MS)

    // After cooldown expires and a healthy send succeeds, risk strike resets to base 10s.
    await vi.advanceTimersByTimeAsync(RISK_MAX_BACKOFF_MS + 1)
    await limiter.acquire(key)
    limiter.recordSuccess(key)
    expect(limiter.recordRiskControl(key)).toBe(RISK_BASE_BACKOFF_MS)

    limiter.dispose()
  })
})
