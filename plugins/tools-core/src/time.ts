import {
  ContentBlockType,
  ToolApprovalPolicy,
  type ToolEntry,
  ToolErrorCode,
  type ToolExecutionResult,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import { z } from 'zod'

/** Canonical registered tool name for the time query tool. */
export const GET_TIME_TOOL_NAME = 'core.get_time' as const

/** Permission capability key required to invoke `core.get_time`. */
export const GET_TIME_CAPABILITY = 'tool:core.get_time' as const

/** Maximum accepted length for an IANA time zone identifier. */
export const MAX_TIMEZONE_LENGTH = 100

/** Maximum accepted length for a BCP-47 locale tag. */
const MAX_LOCALE_LENGTH = 64

/** Minimum non-empty length for optional string parameters. */
const MIN_PARAM_LENGTH = 1

/** Default BCP-47 locale used for human-readable date/time formatting. */
const DEFAULT_DISPLAY_LOCALE = 'en-US'

/** Deterministic locale used with `Intl.DateTimeFormat.formatToParts` to assemble local ISO-8601 strings. */
const ISO_PARTS_LOCALE = 'en-CA'

/** Number of fractional second digits emitted in ISO-8601 timestamps. */
const ISO_FRACTIONAL_SECOND_DIGITS = 3

/** Milliseconds per second used to derive `unixSeconds`. */
const MILLISECONDS_PER_SECOND = 1_000

/** Prefix emitted by `Intl.DateTimeFormat` with `timeZoneName: 'longOffset'`. */
const GMT_OFFSET_PREFIX = 'GMT'

/** Zero UTC offset suffix emitted by `longOffset` for UTC/GMT zones. */
const ZERO_UTC_OFFSET = '+00:00'

/** Canonical ISO-8601 Zulu suffix representing zero UTC offset. */
const UTC_ZULU_SUFFIX = 'Z'

/** JSON indentation spaces for readable structured tool output. */
const OUTPUT_JSON_INDENT_SPACES = 2

/** Static categorization tags attached to `core.get_time`. */
const GET_TIME_TAGS: readonly string[] = Object.freeze(['core', 'time', 'clock'])

/**
 * Zod v4 input schema for {@link GET_TIME_TOOL_NAME}.
 */
export const GetTimeInputSchema = z.object({
  timeZone: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_TIMEZONE_LENGTH)
    .optional()
    .describe(
      'Optional IANA time zone identifier (e.g. "UTC", "Asia/Shanghai", "America/New_York"). Defaults to the host local time zone.',
    ),
  locale: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_LOCALE_LENGTH)
    .optional()
    .describe('Optional BCP-47 locale tag for human-readable formatting (e.g. "en-US", "zh-CN").'),
})

/** Validated raw input shape accepted by `core.get_time`. */
export type GetTimeInput = z.infer<typeof GetTimeInputSchema>

/**
 * Injectable configuration options for {@link createGetTimeTool}.
 */
export interface GetTimeToolOptions {
  /** Optional default IANA time zone applied when the caller omits `timeZone`. */
  readonly defaultTimezone?: string
  /** Optional injectable wall-clock function returning Unix epoch milliseconds. */
  readonly now?: () => number
}

/**
 * Structured time snapshot returned in both text output and metadata by `core.get_time`.
 */
export interface FormattedTimeSnapshot {
  /** Canonical resolved IANA time zone identifier. */
  readonly timeZone: string
  /** Effective BCP-47 locale used for `formatted`. */
  readonly locale: string
  /** ISO-8601 timestamp in UTC (`Z` suffix). */
  readonly utcIso: string
  /** ISO-8601 timestamp in `timeZone` with explicit offset (or `Z` for UTC). */
  readonly localIso: string
  /** Resolved UTC offset string (e.g. `+08:00`, `-05:00`, `+00:00`). */
  readonly utcOffset: string
  /** Localized human-readable full date and time string. */
  readonly formatted: string
  /** Exact Unix epoch timestamp in milliseconds. */
  readonly unixMs: number
  /** Floored Unix epoch timestamp in whole seconds. */
  readonly unixSeconds: number
}

function createInvalidInputResult(message: string): ToolExecutionResult {
  return Object.freeze({
    ok: false,
    errorCode: ToolErrorCode.INVALID_INPUT,
    isRetryable: true,
    content: Object.freeze([Object.freeze({ type: ContentBlockType.TEXT, text: message })]),
  })
}

function createIsoPartsFormatter(timeZone: string | undefined): Intl.DateTimeFormat | null {
  try {
    return new Intl.DateTimeFormat(ISO_PARTS_LOCALE, {
      timeZone,
      year: 'numeric',
      month: '2-digit',
      day: '2-digit',
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
      fractionalSecondDigits: ISO_FRACTIONAL_SECOND_DIGITS,
      hourCycle: 'h23',
      timeZoneName: 'longOffset',
    })
  } catch {
    return null
  }
}

function createDisplayFormatter(locale: string, timeZone: string): Intl.DateTimeFormat | null {
  try {
    return new Intl.DateTimeFormat(locale, {
      timeZone,
      dateStyle: 'full',
      timeStyle: 'long',
    })
  } catch {
    return null
  }
}

function readDatePart(
  partMap: ReadonlyMap<Intl.DateTimeFormatPartTypes, string>,
  partType: Intl.DateTimeFormatPartTypes,
): string {
  return partMap.get(partType) ?? ''
}

function extractIsoComponents(
  formatter: Intl.DateTimeFormat,
  instant: Date,
): { readonly localIso: string; readonly utcOffset: string } {
  const partMap = new Map<Intl.DateTimeFormatPartTypes, string>()
  for (const part of formatter.formatToParts(instant)) {
    partMap.set(part.type, part.value)
  }

  const year = readDatePart(partMap, 'year')
  const month = readDatePart(partMap, 'month')
  const day = readDatePart(partMap, 'day')
  const hour = readDatePart(partMap, 'hour')
  const minute = readDatePart(partMap, 'minute')
  const second = readDatePart(partMap, 'second')
  const fractionalSecond = readDatePart(partMap, 'fractionalSecond')
  const utcOffset = readDatePart(partMap, 'timeZoneName').slice(GMT_OFFSET_PREFIX.length)
  const isoSuffix = utcOffset === ZERO_UTC_OFFSET ? UTC_ZULU_SUFFIX : utcOffset

  return {
    localIso: `${year}-${month}-${day}T${hour}:${minute}:${second}.${fractionalSecond}${isoSuffix}`,
    utcOffset,
  }
}

/**
 * Validate whether a string is a recognized IANA time zone identifier accepted by `Intl.DateTimeFormat`.
 *
 * @param timeZone - Candidate time zone string to validate.
 * @returns `true` if the runtime recognizes `timeZone` without throwing.
 */
export function isValidTimeZone(timeZone: string): boolean {
  const trimmed = timeZone.trim()
  if (trimmed.length === 0 || trimmed.length > MAX_TIMEZONE_LENGTH) {
    return false
  }
  return createIsoPartsFormatter(trimmed) !== null
}

/**
 * Format an epoch millisecond instant into a structured {@link FormattedTimeSnapshot}
 * for a validated time zone and locale, or return an error description when invalid.
 *
 * @param timestampMs - Unix epoch timestamp in milliseconds.
 * @param timeZone - Optional target IANA time zone (defaults to runtime local zone).
 * @param locale - Optional BCP-47 locale tag (defaults to `en-US`).
 * @returns Discriminated validation outcome containing either the frozen snapshot or error reason.
 */
export function formatTimeSnapshot(
  timestampMs: number,
  timeZone?: string,
  locale?: string,
):
  | { readonly isOk: true; readonly snapshot: FormattedTimeSnapshot }
  | { readonly isOk: false; readonly reason: string } {
  if (!Number.isFinite(timestampMs)) {
    return {
      isOk: false,
      reason: `Invalid epoch timestamp "${String(timestampMs)}". Expected a finite number of milliseconds.`,
    }
  }

  const isoFormatter = createIsoPartsFormatter(timeZone)
  if (!isoFormatter) {
    return {
      isOk: false,
      reason: `Invalid IANA time zone "${timeZone}". Provide a valid identifier such as "UTC" or "Asia/Shanghai".`,
    }
  }

  const resolvedTimeZone = isoFormatter.resolvedOptions().timeZone
  const requestedLocale = locale ?? DEFAULT_DISPLAY_LOCALE
  const displayFormatter = createDisplayFormatter(requestedLocale, resolvedTimeZone)
  if (!displayFormatter) {
    return {
      isOk: false,
      reason: `Invalid BCP-47 locale "${requestedLocale}". Provide a valid locale tag such as "en-US" or "zh-CN".`,
    }
  }

  const instant = new Date(timestampMs)
  const { localIso, utcOffset } = extractIsoComponents(isoFormatter, instant)
  const snapshot: FormattedTimeSnapshot = Object.freeze({
    timeZone: resolvedTimeZone,
    locale: displayFormatter.resolvedOptions().locale,
    utcIso: instant.toISOString(),
    localIso,
    utcOffset,
    formatted: displayFormatter.format(instant),
    unixMs: timestampMs,
    unixSeconds: Math.floor(timestampMs / MILLISECONDS_PER_SECOND),
  })

  return { isOk: true, snapshot }
}

/**
 * Create the safe read-only `core.get_time` {@link ToolEntry} compliant with the
 * `@elysia-ai/agent` tool pipeline contract.
 *
 * @param options - Optional default time zone and injectable wall clock.
 * @returns Configured read-only {@link ToolEntry} for `core.get_time`.
 */
export function createGetTimeTool(options?: GetTimeToolOptions): ToolEntry<GetTimeInput> {
  const readClockMs = options?.now ?? Date.now
  const defaultTimezone = options?.defaultTimezone

  return {
    name: GET_TIME_TOOL_NAME,
    description:
      'Return the current date and time in UTC ISO-8601, localized ISO-8601, human-readable localized format, and Unix epoch milliseconds for an optional IANA time zone.',
    inputSchema: GetTimeInputSchema,
    readOnly: true,
    destructive: false,
    concurrencySafe: true,
    riskLevel: ToolRiskLevel.LOW,
    requiredCapabilities: Object.freeze([GET_TIME_CAPABILITY]),
    needsApproval: ToolApprovalPolicy.NEVER,
    tags: GET_TIME_TAGS,

    async execute(resolvedInput): Promise<ToolExecutionResult> {
      const targetTimeZone = resolvedInput.timeZone ?? defaultTimezone
      const outcome = formatTimeSnapshot(readClockMs(), targetTimeZone, resolvedInput.locale)
      if (!outcome.isOk) {
        return createInvalidInputResult(outcome.reason)
      }

      return Object.freeze({
        ok: true,
        content: Object.freeze([
          Object.freeze({
            type: ContentBlockType.TEXT,
            text: JSON.stringify(outcome.snapshot, null, OUTPUT_JSON_INDENT_SPACES),
          }),
        ]),
        metadata: outcome.snapshot as unknown as Readonly<Record<string, unknown>>,
      })
    },
  }
}
