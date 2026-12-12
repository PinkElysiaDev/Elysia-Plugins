import {
  ContentBlockType,
  ToolApprovalPolicy,
  type ToolEntry,
  type ToolEntryMetadata,
  type ToolExecutionResult,
  type ToolListFilter,
  ToolRiskLevel,
} from '@elysia-ai/agent'
import { z } from 'zod'

/** Canonical registered tool name for the read-only runtime status tool. */
export const RUNTIME_STATUS_TOOL_NAME = 'core.runtime_status' as const

/** Permission capability key required to invoke `core.runtime_status`. */
export const RUNTIME_STATUS_CAPABILITY = 'tool:core.runtime_status' as const

/** Bytes per mebibyte (1024 * 1024) used to report process memory in MiB. */
const BYTES_PER_MIB = 1_048_576

/** Rounding multiplier preserving two decimal places for uptime and memory metrics. */
const TWO_DECIMAL_ROUND_FACTOR = 100

/** JSON indentation spaces for readable structured status output. */
const OUTPUT_JSON_INDENT_SPACES = 2

/** Static categorization tags attached to `core.runtime_status`. */
const RUNTIME_STATUS_TAGS: readonly string[] = Object.freeze(['core', 'status', 'runtime'])

/**
 * Zod v4 input schema for {@link RUNTIME_STATUS_TOOL_NAME}.
 */
export const RuntimeStatusInputSchema = z.object({
  shouldIncludeToolNames: z
    .boolean()
    .default(false)
    .describe('When true, include the sorted names of currently registered eager tools.'),
})

/** Validated input shape accepted by `core.runtime_status`. */
export type RuntimeStatusInput = z.infer<typeof RuntimeStatusInputSchema>

/**
 * Safe process-level runtime metrics excluding all environment variables, secrets, and paths.
 */
export interface RuntimeProcessMetrics {
  /** Node.js runtime version string (e.g. `v24.18.0`). */
  readonly nodeVersion: string
  /** Operating system platform identifier (e.g. `linux`, `darwin`, `win32`). */
  readonly platform: NodeJS.Platform
  /** CPU architecture identifier (e.g. `x64`, `arm64`). */
  readonly arch: string
  /** Process uptime in seconds. */
  readonly uptimeSeconds: number
  /** Selected V8/process memory counters in bytes. */
  readonly memoryUsage: Readonly<
    Pick<NodeJS.MemoryUsage, 'rss' | 'heapTotal' | 'heapUsed' | 'external'>
  >
}

/**
 * Rounded process memory summary expressed in mebibytes (MiB).
 */
export interface RuntimeMemorySummaryMib {
  /** Resident Set Size in MiB. */
  readonly rssMib: number
  /** V8 total allocated heap in MiB. */
  readonly heapTotalMib: number
  /** V8 active used heap in MiB. */
  readonly heapUsedMib: number
  /** C++ objects bound to JavaScript in MiB. */
  readonly externalMib: number
}

/**
 * Sanitized read-only runtime status payload returned by `core.runtime_status`.
 */
export interface RuntimeStatusSnapshot {
  /** Node.js runtime version string. */
  readonly nodeVersion: string
  /** Operating system platform identifier. */
  readonly platform: NodeJS.Platform
  /** CPU architecture identifier. */
  readonly arch: string
  /** Process uptime in seconds rounded to two decimal places. */
  readonly uptimeSeconds: number
  /** Rounded memory footprint metrics in MiB. */
  readonly memory: RuntimeMemorySummaryMib
  /** Total number of registered Agent tools (including deferred tools). */
  readonly registeredToolCount: number
  /** Number of immediately active non-deferred Agent tools. */
  readonly eagerToolCount: number
  /** Optional sorted list of eager tool names when requested by caller. */
  readonly toolNames?: readonly string[]
}

/**
 * Dependency options accepted by {@link createRuntimeStatusTool}.
 */
export interface RuntimeStatusToolOptions {
  /** Callback listing registered tool metadata snapshots (typically `ctx.agent.listTools`). */
  readonly listTools: (filter?: ToolListFilter) => readonly ToolEntryMetadata[]
  /** Optional injectable metrics reader for deterministic tests. */
  readonly readProcessMetrics?: () => RuntimeProcessMetrics
}

function roundToTwoDecimals(value: number): number {
  return Math.round(value * TWO_DECIMAL_ROUND_FACTOR) / TWO_DECIMAL_ROUND_FACTOR
}

function bytesToMib(bytes: number): number {
  return roundToTwoDecimals(bytes / BYTES_PER_MIB)
}

/**
 * Read safe, non-sensitive process metrics directly from the Node.js runtime.
 *
 * Intentionally never reads `process.env`, `process.argv`, or filesystem paths.
 *
 * @returns Frozen {@link RuntimeProcessMetrics} snapshot.
 */
export function readDefaultProcessMetrics(): RuntimeProcessMetrics {
  const usage = process.memoryUsage()
  return Object.freeze({
    nodeVersion: process.version,
    platform: process.platform,
    arch: process.arch,
    uptimeSeconds: process.uptime(),
    memoryUsage: Object.freeze({
      rss: usage.rss,
      heapTotal: usage.heapTotal,
      heapUsed: usage.heapUsed,
      external: usage.external,
    }),
  })
}

/**
 * Assemble a frozen, secret-free {@link RuntimeStatusSnapshot} from process metrics
 * and currently registered tool metadata.
 *
 * @param metrics - Safe process metrics snapshot.
 * @param allTools - Complete registered tool metadata list (including deferred tools).
 * @param eagerTools - Non-deferred visible tool metadata list.
 * @param shouldIncludeToolNames - Whether to attach sorted eager tool names.
 * @returns Frozen {@link RuntimeStatusSnapshot}.
 */
export function buildRuntimeStatusSnapshot(
  metrics: RuntimeProcessMetrics,
  allTools: readonly ToolEntryMetadata[],
  eagerTools: readonly ToolEntryMetadata[],
  shouldIncludeToolNames: boolean,
): RuntimeStatusSnapshot {
  const memory: RuntimeMemorySummaryMib = Object.freeze({
    rssMib: bytesToMib(metrics.memoryUsage.rss),
    heapTotalMib: bytesToMib(metrics.memoryUsage.heapTotal),
    heapUsedMib: bytesToMib(metrics.memoryUsage.heapUsed),
    externalMib: bytesToMib(metrics.memoryUsage.external),
  })

  const baseSnapshot = {
    nodeVersion: metrics.nodeVersion,
    platform: metrics.platform,
    arch: metrics.arch,
    uptimeSeconds: roundToTwoDecimals(metrics.uptimeSeconds),
    memory,
    registeredToolCount: allTools.length,
    eagerToolCount: eagerTools.length,
  }

  if (!shouldIncludeToolNames) {
    return Object.freeze(baseSnapshot)
  }

  const sortedNames = Object.freeze(eagerTools.map((tool) => tool.name).sort())
  return Object.freeze({
    ...baseSnapshot,
    toolNames: sortedNames,
  })
}

/**
 * Create the safe read-only `core.runtime_status` {@link ToolEntry} exposing basic
 * Node.js runtime health and registered tool counts without ever exposing environment
 * variables or secrets.
 *
 * @param options - Tool registry reader and optional injectable process metrics provider.
 * @returns Configured read-only {@link ToolEntry} for `core.runtime_status`.
 */
export function createRuntimeStatusTool(
  options: RuntimeStatusToolOptions,
): ToolEntry<RuntimeStatusInput> {
  const readMetrics = options.readProcessMetrics ?? readDefaultProcessMetrics

  return {
    name: RUNTIME_STATUS_TOOL_NAME,
    description:
      'Return a read-only runtime health summary including Node.js version, process uptime, memory usage in MiB, and registered Agent tool counts. Never exposes environment variables or secrets.',
    inputSchema: RuntimeStatusInputSchema,
    readOnly: true,
    destructive: false,
    concurrencySafe: true,
    riskLevel: ToolRiskLevel.LOW,
    requiredCapabilities: Object.freeze([RUNTIME_STATUS_CAPABILITY]),
    needsApproval: ToolApprovalPolicy.NEVER,
    tags: RUNTIME_STATUS_TAGS,

    async execute(resolvedInput): Promise<ToolExecutionResult> {
      const allTools = options.listTools({ includeDeferred: true })
      const eagerTools = options.listTools({ includeDeferred: false })
      const snapshot = buildRuntimeStatusSnapshot(
        readMetrics(),
        allTools,
        eagerTools,
        resolvedInput.shouldIncludeToolNames,
      )

      return Object.freeze({
        ok: true,
        content: Object.freeze([
          Object.freeze({
            type: ContentBlockType.TEXT,
            text: JSON.stringify(snapshot, null, OUTPUT_JSON_INDENT_SPACES),
          }),
        ]),
        metadata: snapshot as unknown as Readonly<Record<string, unknown>>,
      })
    },
  }
}
