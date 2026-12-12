/**
 * Request/response correlation broker (`OneBotEchoBroker`) for out-of-order
 * OneBot 11 WebSocket action frames, with deterministic timeout, `AbortSignal`,
 * and disconnect fail-fast cleanup.
 */

import { randomUUID } from 'node:crypto'
import type { CancellableOptions, ElysiaError } from '@elysia-ai/kernel'
import { createProtocolError, ProtocolErrorCode } from '@elysia-ai/protocol'
import { DEFAULT_ACTION_TIMEOUT_MS } from './config.ts'

/** Canonical OneBot 11 retcode indicating synchronous success. */
export const ONEBOT_OK_RETCODE = 0

/** Canonical OneBot 11 retcode indicating accepted asynchronous execution. */
export const ONEBOT_ASYNC_RETCODE = 1

/** Canonical OneBot 11 retcode indicating platform risk-control / rate limiting. */
export const ONEBOT_RISK_RETCODE = 1200

const HTTP_STATUS_BAD_REQUEST = 400
const HTTP_STATUS_TOO_MANY_REQUESTS = 429
const HTTP_STATUS_BAD_GATEWAY = 502
const HTTP_STATUS_GATEWAY_TIMEOUT = 504
const ABORT_ERROR_NAME = 'AbortError'
const DEFAULT_ABORT_MESSAGE = 'OneBot action aborted'
const RISK_WORDING_PATTERNS: readonly string[] = [
  '风控',
  '频繁',
  '禁言',
  'rate limit',
  'too frequent',
]

/**
 * Wire response frame returned by a OneBot 11 implementation for an action call.
 */
export interface OneBotActionResponse<TData = unknown> {
  /** OneBot status string (`'ok'`, `'async'`, or `'failed'`). */
  readonly status: 'ok' | 'async' | 'failed'
  /** Numeric platform return code (`0` indicates success). */
  readonly retcode: number
  /** Action-specific payload returned by the OneBot implementation. */
  readonly data: TData
  /** Correlation identifier matching the outbound request's `echo`. */
  readonly echo?: string
  /** Optional human-readable error hint returned by NapCat / Lagrange / LLOneBot. */
  readonly wording?: string
  /** Optional secondary error message field returned by some OneBot implementations. */
  readonly message?: string
}

interface PendingEchoEntry {
  readonly resolve: (data: unknown) => void
  readonly reject: (error: unknown) => void
  readonly timer: ReturnType<typeof setTimeout>
  readonly detachAbort: () => void
}

/**
 * Determine whether a OneBot 11 action response frame represents a successful
 * synchronous (`status: 'ok'`, `retcode: 0`) or accepted asynchronous
 * (`status: 'async'` / `retcode: 1`) execution.
 *
 * @param frame - Parsed OneBot 11 action response frame.
 * @returns `true` when the action succeeded or was accepted asynchronously.
 */
export function isOneBotActionSuccess(
  frame: Pick<OneBotActionResponse, 'status' | 'retcode'>,
): boolean {
  if (frame.status === 'failed') return false
  return (
    frame.retcode === ONEBOT_OK_RETCODE ||
    frame.status === 'async' ||
    frame.retcode === ONEBOT_ASYNC_RETCODE
  )
}

/**
 * Determine whether a OneBot action failure represents rate-limiting or QQ risk control.
 *
 * @param retcode - Numeric OneBot return code.
 * @param wording - Optional error hint string from the OneBot response.
 * @returns `true` when the failure should trigger risk-control backoff.
 */
export function isOneBotRiskControlResponse(retcode: number, wording?: string): boolean {
  if (retcode === ONEBOT_RISK_RETCODE) return true
  if (wording === undefined || wording.length === 0) return false
  const lowerWording = wording.toLowerCase()
  return RISK_WORDING_PATTERNS.some((keyword) => lowerWording.includes(keyword))
}

/**
 * Translate a failed {@link OneBotActionResponse} into a structured protocol {@link ElysiaError}.
 *
 * Maps risk-control / `retcode: 1200` failures to `PROTO_RATE_LIMITED` (HTTP 429, retryable)
 * and all other failures to `PROTO_UPSTREAM_FAILED` (HTTP 502).
 *
 * @param action - OneBot action name (e.g. `'send_group_msg'`).
 * @param frame - Failed wire response frame.
 * @param retryAfterMs - Optional cooldown hint attached to `details.retryAfterMs`.
 * @returns Structured protocol {@link ElysiaError}.
 */
export function createOneBotActionError(
  action: string,
  frame: OneBotActionResponse,
  retryAfterMs?: number,
): ElysiaError {
  const hint = frame.wording ?? frame.message
  const isRiskControl = isOneBotRiskControlResponse(frame.retcode, hint)
  const message =
    hint && hint.length > 0
      ? hint
      : `OneBot action "${action}" failed with retcode ${frame.retcode}`

  if (isRiskControl) {
    return createProtocolError({
      code: ProtocolErrorCode.RATE_LIMITED,
      message,
      httpStatus: HTTP_STATUS_TOO_MANY_REQUESTS,
      retryable: true,
      details: {
        action,
        retcode: frame.retcode,
        status: frame.status,
        ...(retryAfterMs !== undefined ? { retryAfterMs } : {}),
      },
    })
  }

  return createProtocolError({
    code: ProtocolErrorCode.UPSTREAM_FAILED,
    message,
    httpStatus: HTTP_STATUS_BAD_GATEWAY,
    retryable: false,
    details: { action, retcode: frame.retcode, status: frame.status },
  })
}

function resolveAbortReason(signal?: AbortSignal): unknown {
  if (signal?.reason !== undefined) return signal.reason
  return new DOMException(DEFAULT_ABORT_MESSAGE, ABORT_ERROR_NAME)
}

function validateTimeoutMs(timeoutMs: number): number {
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    throw createProtocolError({
      code: ProtocolErrorCode.UPSTREAM_FAILED,
      message: `OneBot action timeoutMs must be a positive finite number (received ${String(timeoutMs)})`,
      httpStatus: HTTP_STATUS_BAD_REQUEST,
      retryable: false,
    })
  }
  return Math.round(timeoutMs)
}

/**
 * Correlates concurrent OneBot 11 WebSocket action requests and out-of-order responses
 * by UUID `echo`, guaranteeing deterministic timer and `AbortSignal` cleanup.
 */
export class OneBotEchoBroker {
  private readonly defaultTimeoutMs: number
  private readonly pending = new Map<string, PendingEchoEntry>()

  /**
   * Construct an {@link OneBotEchoBroker}.
   *
   * @param defaultTimeoutMs - Default action deadline in milliseconds (defaults to `15_000`).
   */
  constructor(defaultTimeoutMs = DEFAULT_ACTION_TIMEOUT_MS) {
    this.defaultTimeoutMs = validateTimeoutMs(defaultTimeoutMs)
  }

  /** Number of currently in-flight OneBot action calls awaiting responses. */
  get pendingCount(): number {
    return this.pending.size
  }

  /**
   * Send a OneBot action JSON frame over `sendFrame` and await its correlated `echo` response.
   *
   * @param sendFrame - Synchronous frame transmitter bound to the active socket.
   * @param action - OneBot 11 action name.
   * @param params - Action parameters object.
   * @param options - Optional cancellation signal and timeout override.
   * @returns Action response `data` payload.
   */
  call<TData = unknown>(
    sendFrame: (frame: string) => void,
    action: string,
    params: Readonly<Record<string, unknown>>,
    options: CancellableOptions = {},
  ): Promise<TData> {
    const timeoutMs = validateTimeoutMs(options.timeoutMs ?? this.defaultTimeoutMs)
    const signal = options.signal

    return new Promise<TData>((resolve, reject) => {
      if (signal?.aborted) {
        reject(resolveAbortReason(signal))
        return
      }

      const echo = randomUUID()
      const onAbort = (): void => {
        this.takeEntry(echo)
        reject(resolveAbortReason(signal))
      }

      const timer = setTimeout(() => {
        this.takeEntry(echo)
        reject(
          createProtocolError({
            code: ProtocolErrorCode.UPSTREAM_FAILED,
            message: `OneBot action "${action}" timed out after ${timeoutMs}ms`,
            httpStatus: HTTP_STATUS_GATEWAY_TIMEOUT,
            retryable: true,
            details: { action, timeoutMs },
          }),
        )
      }, timeoutMs)
      timer.unref?.()

      signal?.addEventListener('abort', onAbort, { once: true })
      this.pending.set(echo, {
        resolve: (data) => resolve(data as TData),
        reject,
        timer,
        detachAbort: () => {
          signal?.removeEventListener('abort', onAbort)
        },
      })

      this.transmitActionFrame(sendFrame, echo, action, params)
    })
  }

  /**
   * Match an inbound OneBot action response frame to its pending promise.
   *
   * @param frame - Parsed inbound response frame.
   * @returns `true` if `frame.echo` matched an active pending request; otherwise `false`.
   */
  handleResponse(frame: OneBotActionResponse): boolean {
    if (typeof frame.echo !== 'string' || frame.echo.length === 0) return false
    const entry = this.takeEntry(frame.echo)
    if (entry === undefined) return false

    if (!isOneBotActionSuccess(frame)) {
      entry.reject(createOneBotActionError('action', frame))
      return true
    }

    entry.resolve(frame.data)
    return true
  }

  /**
   * Immediately reject and clear all in-flight action calls (used on socket disconnect or unload).
   *
   * @param reason - Structured {@link ElysiaError} delivered to every waiting caller.
   */
  rejectAll(reason: ElysiaError): void {
    const snapshot = [...this.pending.keys()]
    for (const echo of snapshot) {
      const entry = this.takeEntry(echo)
      entry?.reject(reason)
    }
  }

  private transmitActionFrame(
    sendFrame: (frame: string) => void,
    echo: string,
    action: string,
    params: Readonly<Record<string, unknown>>,
  ): void {
    try {
      sendFrame(JSON.stringify({ action, params, echo }))
    } catch (error: unknown) {
      const entry = this.takeEntry(echo)
      entry?.reject(error)
    }
  }

  private takeEntry(echo: string): PendingEchoEntry | undefined {
    const entry = this.pending.get(echo)
    if (entry === undefined) return undefined
    this.pending.delete(echo)
    clearTimeout(entry.timer)
    entry.detachAbort()
    return entry
  }
}
