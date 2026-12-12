import {
  ContentBlockType,
  DEFAULT_SPILL_READ_BYTES,
  MAX_SPILL_READ_BYTES,
  type SpillReadOptions,
  type SpillReadResult,
  type SpillReadTarget,
  ToolApprovalPolicy,
  type ToolEntry,
  ToolErrorCode,
  type ToolExecutionResult,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import { ElysiaError } from '@elysia-ai/kernel'
import { z } from 'zod'

/** Canonical registered tool name for the paginated spill reader tool. */
export const SPILL_READ_TOOL_NAME = 'core.spill_read' as const

/** Permission capability key required to invoke `core.spill_read`. */
export const SPILL_READ_CAPABILITY = 'tool:core.spill_read' as const

const MIN_PARAM_LENGTH = 1
const MAX_SPILL_PATH_LENGTH = 128
const MAX_SPILL_ID_LENGTH = 64
const OUTPUT_JSON_INDENT_SPACES = 2
const SHA256_HEX_PATTERN = /^[0-9a-f]{64}$/i
const ABORT_ERROR_NAME = 'AbortError'
const ABORT_ERROR_CODE = 'ABORT_ERR'

const SPILL_READ_TAGS: readonly string[] = Object.freeze(['core', 'spill', 'read'])

/**
 * Minimal spill store surface consumed by `core.spill_read` (satisfied directly by `ctx.agent.spills`).
 */
export interface SpillReadStoreFacade {
  readSlice(target: SpillReadTarget, options?: SpillReadOptions): Promise<SpillReadResult>
}

/**
 * Configuration and dependency options accepted by {@link createSpillReadTool}.
 */
export interface SpillReadToolOptions {
  /** Authoritative `SpillStore` facade enforcing path confinement and UTF-8 slicing. */
  readonly spillStore: SpillReadStoreFacade
  /** Default byte page size when callers omit `maxBytes` (defaults to `8_192`). */
  readonly defaultMaxBytes?: number
  /** Hard byte ceiling enforced per page (defaults to `65_536`). */
  readonly maxBytesLimit?: number
}

/**
 * Zod v4 input schema for {@link SPILL_READ_TOOL_NAME}.
 */
export const SpillReadInputSchema = z.object({
  path: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SPILL_PATH_LENGTH)
    .optional()
    .describe(
      'Relative POSIX spill path from a SpillLocator (e.g. "2026-12/<uuidv7>.txt"). Rejects traversal and absolute paths.',
    ),
  spillId: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SPILL_ID_LENGTH)
    .optional()
    .describe('Canonical UUIDv7 spill identifier from a SpillLocator (alternative to path).'),
  offsetBytes: z
    .number()
    .int()
    .min(0)
    .default(0)
    .describe('Starting UTF-8 byte offset within the immutable spill file (defaults to 0).'),
  maxBytes: z
    .number()
    .int()
    .min(1)
    .max(MAX_SPILL_READ_BYTES)
    .optional()
    .describe('Maximum UTF-8 byte budget for this page (defaults to 8192, capped at 65536).'),
  expectedSha256: z
    .string()
    .trim()
    .regex(SHA256_HEX_PATTERN, 'Expected a 64-character hexadecimal SHA-256 digest')
    .optional()
    .describe('Optional expected 64-char SHA-256 hex digest verified prior to returning bytes.'),
})

/** Validated raw input shape accepted by `core.spill_read`. */
export type SpillReadInput = z.infer<typeof SpillReadInputSchema>

function createSpillReadError(
  errorCode: string,
  message: string,
  isRetryable = false,
): ToolExecutionResult {
  return Object.freeze({
    ok: false,
    errorCode,
    isRetryable,
    content: Object.freeze([Object.freeze({ type: ContentBlockType.TEXT, text: message })]),
  })
}

function clampPageBudget(rawLimit: number | undefined, fallback: number, ceiling: number): number {
  const safeCeiling = Math.min(Math.max(1, Math.trunc(ceiling)), MAX_SPILL_READ_BYTES)
  const candidate = rawLimit !== undefined && Number.isFinite(rawLimit) ? rawLimit : fallback
  return Math.min(Math.max(1, Math.trunc(candidate)), safeCeiling)
}

function isAbortError(error: unknown): boolean {
  if (!(error instanceof Error)) return false
  return (
    error.name === ABORT_ERROR_NAME ||
    (error as { readonly code?: unknown }).code === ABORT_ERROR_CODE
  )
}

function mapSpillStoreError(error: unknown, signal: AbortSignal): ToolExecutionResult {
  if (signal.aborted || isAbortError(error)) {
    return createSpillReadError(ToolErrorCode.ABORTED, 'Spill read aborted.')
  }
  if (error instanceof ElysiaError) {
    return createSpillReadError(error.code, error.message, false)
  }
  const message = error instanceof Error ? error.message : String(error)
  return createSpillReadError(ToolErrorCode.EXECUTION_FAILED, message, false)
}

async function executeSpillRead(
  resolvedInput: Readonly<SpillReadInput>,
  signal: AbortSignal,
  spillStore: SpillReadStoreFacade,
  defaultMaxBytes: number,
  maxBytesLimit: number,
): Promise<ToolExecutionResult> {
  if (signal.aborted) {
    return createSpillReadError(ToolErrorCode.ABORTED, 'Spill read aborted before execution.')
  }
  if (resolvedInput.path === undefined && resolvedInput.spillId === undefined) {
    return createSpillReadError(
      ToolErrorCode.INVALID_INPUT,
      'Provide either "path" (e.g. "2026-12/<uuidv7>.txt") or "spillId" to read a spill file.',
      true,
    )
  }

  const effectiveMaxBytes = clampPageBudget(resolvedInput.maxBytes, defaultMaxBytes, maxBytesLimit)
  try {
    const page = await spillStore.readSlice(
      { path: resolvedInput.path, spillId: resolvedInput.spillId },
      {
        offsetBytes: resolvedInput.offsetBytes,
        maxBytes: effectiveMaxBytes,
        expectedSha256: resolvedInput.expectedSha256,
      },
    )
    if (signal.aborted) {
      return createSpillReadError(ToolErrorCode.ABORTED, 'Spill read aborted.')
    }
    return Object.freeze({
      ok: true,
      content: Object.freeze([
        Object.freeze({
          type: ContentBlockType.TEXT,
          text: JSON.stringify(page, null, OUTPUT_JSON_INDENT_SPACES),
        }),
      ]),
      metadata: page as unknown as Readonly<Record<string, unknown>>,
    })
  } catch (error: unknown) {
    return mapSpillStoreError(error, signal)
  }
}

/**
 * Create the safe read-only `core.spill_read` {@link ToolEntry} backed by `SpillStore`.
 *
 * Delegates all path-traversal confinement, symlink rejection, SHA-256 integrity checks,
 * and UTF-8 multi-byte boundary alignment directly to {@link SpillReadStoreFacade.readSlice}.
 *
 * @param options - Spill store facade and optional byte-page limits.
 * @returns Configured read-only {@link ToolEntry} for `core.spill_read`.
 */
export function createSpillReadTool(options: SpillReadToolOptions): ToolEntry<SpillReadInput> {
  const maxBytesLimit = clampPageBudget(
    options.maxBytesLimit,
    MAX_SPILL_READ_BYTES,
    MAX_SPILL_READ_BYTES,
  )
  const defaultMaxBytes = clampPageBudget(
    options.defaultMaxBytes,
    DEFAULT_SPILL_READ_BYTES,
    maxBytesLimit,
  )

  return {
    name: SPILL_READ_TOOL_NAME,
    description:
      'Read a UTF-8-safe paginated byte slice from an immutable spilled tool output file under data/spills/ by relative path or spillId. Enforces strict path-traversal and symlink confinement.',
    inputSchema: SpillReadInputSchema,
    readOnly: true,
    destructive: false,
    concurrencySafe: true,
    riskLevel: ToolRiskLevel.LOW,
    requiredCapabilities: Object.freeze([SPILL_READ_CAPABILITY]),
    needsApproval: ToolApprovalPolicy.NEVER,
    tags: SPILL_READ_TAGS,

    execute(resolvedInput, runCtx): Promise<ToolExecutionResult> {
      return executeSpillRead(
        resolvedInput,
        runCtx.signal,
        options.spillStore,
        defaultMaxBytes,
        maxBytesLimit,
      )
    },
  }
}
