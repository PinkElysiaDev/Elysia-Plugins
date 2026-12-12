/**
 * Opt-in sandboxed command execution tool (`core.exec`) backed exclusively by `ctx.sandbox.exec()`.
 *
 * Security invariants:
 * - Disabled by default (`tools-core` config `exec.isEnabled: false`) and deferred from default prompts.
 * - Requires `admin` capability (`tool:core.exec`), `needsApproval: 'always'`, and `requiresSandbox: true`.
 * - Strictly `shell: false` pure `argv` execution (zero shell command-string interpolation).
 * - Fails closed with `TOOL_SANDBOX_UNAVAILABLE` whenever no active sandbox backend is available
 *   (unless a human explicitly approved a one-shot `escalationJustification`).
 */

import path from 'node:path'
import {
  ContentBlockType,
  SandboxBackendId,
  SandboxErrorCode,
  SandboxMode,
  ToolApprovalPolicy,
  type ToolEntry,
  type ToolExecutionResult,
  ToolRiskLevel,
  type ToolRunContext,
} from '@elysia-ai/agent'
import { ElysiaError } from '@elysia-ai/kernel'
import { z } from 'zod'

/** Canonical registered tool name for sandboxed process execution. */
export const EXEC_TOOL_NAME = 'core.exec' as const

/** Permission capability required to execute commands via `core.exec` (`admin` default tier). */
export const EXEC_CAPABILITY = 'tool:core.exec' as const

/** Default timeout in milliseconds for `core.exec` (30 seconds). */
export const DEFAULT_EXEC_TIMEOUT_MS = 30_000

/** Minimum configurable timeout in milliseconds for `core.exec`. */
export const MIN_EXEC_TIMEOUT_MS = 100

/** Maximum configurable timeout in milliseconds for `core.exec`. */
export const MAX_EXEC_TIMEOUT_MS = 120_000

/** Default per-stream UTF-8 byte cap for stdout/stderr capture (64 KiB). */
export const DEFAULT_EXEC_MAX_OUTPUT_BYTES = 65_536

/** Minimum configurable byte cap for stdout/stderr capture. */
export const MIN_EXEC_MAX_OUTPUT_BYTES = 1_024

/** Maximum configurable byte cap for stdout/stderr capture (1 MiB). */
export const MAX_EXEC_MAX_OUTPUT_BYTES = 1_048_576

const MIN_NON_EMPTY_LENGTH = 1
const MAX_COMMAND_LENGTH = 256
const MAX_ARGS_COUNT = 64
const MAX_ARG_LENGTH = 4_096
const MAX_CWD_LENGTH = 512
const MAX_JUSTIFICATION_LENGTH = 500
const CLEAN_EXIT_CODE = 0

/** Zod v4 input schema for `core.exec` (strict `argv` array, zero shell interpolation). */
export const ExecToolInputSchema = z
  .object({
    command: z
      .string()
      .trim()
      .min(MIN_NON_EMPTY_LENGTH)
      .max(MAX_COMMAND_LENGTH)
      .describe('Executable name or path invoked directly with shell=false (no shell pipeline).'),
    args: z
      .array(z.string().max(MAX_ARG_LENGTH))
      .max(MAX_ARGS_COUNT)
      .default([])
      .describe('Explicit argv array passed directly to the executable.'),
    cwd: z
      .string()
      .trim()
      .min(MIN_NON_EMPTY_LENGTH)
      .max(MAX_CWD_LENGTH)
      .optional()
      .describe('Optional working directory inside the configured sandbox workspace root.'),
    escalationJustification: z
      .string()
      .trim()
      .min(MIN_NON_EMPTY_LENGTH)
      .max(MAX_JUSTIFICATION_LENGTH)
      .optional()
      .describe('Optional human-audited rationale requesting a one-shot sandbox escalation.'),
  })
  .strict()

/** Validated input payload accepted by {@link createExecTool}. */
export type ExecToolInput = z.infer<typeof ExecToolInputSchema>

/** Configuration options accepted by {@link createExecTool}. */
export interface ExecToolOptions {
  /** Per-call G4 execution timeout in milliseconds (defaults to 30,000ms). */
  readonly timeoutMs?: number
  /** Per-stream stdout/stderr capture cap in UTF-8 bytes (defaults to 65,536). */
  readonly maxOutputBytes?: number
}

function buildExecUnavailableResult(message: string): ToolExecutionResult {
  return Object.freeze({
    ok: false,
    errorCode: SandboxErrorCode.UNAVAILABLE,
    isRetryable: false,
    content: Object.freeze([{ type: ContentBlockType.TEXT, text: message }]),
  })
}

function resolveExecCwd(requestedCwd: string | undefined, workspaceRoot: string): string {
  if (requestedCwd === undefined) return workspaceRoot
  return path.isAbsolute(requestedCwd) ? requestedCwd : path.resolve(workspaceRoot, requestedCwd)
}

function formatExecOutputText(
  command: string,
  result: {
    readonly exitCode: number
    readonly stdout: string
    readonly stderr: string
    readonly signalCode: NodeJS.Signals | null
    readonly isOutputTruncated: boolean
  },
): string {
  const lines: string[] = [`command: ${command}`, `exitCode: ${String(result.exitCode)}`]
  if (result.signalCode !== null) lines.push(`signal: ${result.signalCode}`)
  if (result.isOutputTruncated) lines.push('truncated: true')
  if (result.stdout.length > 0) lines.push(`--- stdout ---\n${result.stdout}`)
  if (result.stderr.length > 0) lines.push(`--- stderr ---\n${result.stderr}`)
  return lines.join('\n')
}

async function runSandboxedCommand(
  input: Readonly<ExecToolInput>,
  ctx: ToolRunContext,
  maxOutputBytes: number,
): Promise<ToolExecutionResult> {
  const sandbox = ctx.sandbox
  if (sandbox === undefined) {
    return buildExecUnavailableResult(
      'core.exec blocked fail-closed: no OS SandboxBackend is attached to the Agent pipeline.',
    )
  }
  const isUnisolatedMode =
    ctx.sandboxMode === SandboxMode.OFF || sandbox.id === SandboxBackendId.OFF
  if (isUnisolatedMode && !ctx.escalated) {
    return buildExecUnavailableResult(
      'core.exec blocked fail-closed: OS sandbox mode is "off" and no escalation was approved.',
    )
  }

  const workspaceRoot = ctx.workspaceRoot ?? process.cwd()
  const resolvedCwd = resolveExecCwd(input.cwd, workspaceRoot)
  const effectiveMode = ctx.escalated ? SandboxMode.OFF : ctx.sandboxMode

  try {
    const execResult = await sandbox.exec({
      command: input.command,
      args: input.args,
      cwd: resolvedCwd,
      workspaceRoot,
      mode: effectiveMode,
      signal: ctx.signal,
      maxOutputBytes,
    })
    return Object.freeze({
      ok: execResult.exitCode === CLEAN_EXIT_CODE && execResult.signalCode === null,
      ...(execResult.exitCode !== CLEAN_EXIT_CODE || execResult.signalCode !== null
        ? { errorCode: SandboxErrorCode.EXECUTION_FAILED }
        : {}),
      content: Object.freeze([
        { type: ContentBlockType.TEXT, text: formatExecOutputText(input.command, execResult) },
      ]),
      metadata: Object.freeze({
        exitCode: execResult.exitCode,
        signalCode: execResult.signalCode,
        isOutputTruncated: execResult.isOutputTruncated,
        sandboxBackendId: sandbox.id,
        sandboxMode: effectiveMode,
        escalated: ctx.escalated,
      }),
    })
  } catch (error: unknown) {
    ctx.signal.throwIfAborted()
    const errorCode = ElysiaError.is(error) ? error.code : SandboxErrorCode.EXECUTION_FAILED
    const message = error instanceof Error ? error.message : String(error)
    return Object.freeze({
      ok: false,
      errorCode,
      isRetryable: false,
      content: Object.freeze([{ type: ContentBlockType.TEXT, text: message }]),
    })
  }
}

/**
 * Create the opt-in `core.exec` {@link ToolEntry} backed strictly by the Agent pipeline's
 * {@link SandboxBackend} with `shell: false`, `requiresSandbox: true`, and `admin` capability.
 *
 * @param options - Optional timeout and stdout/stderr capture ceiling overrides.
 * @returns Configured {@link ToolEntry} for `core.exec`.
 */
export function createExecTool(options: ExecToolOptions = {}): ToolEntry<ExecToolInput> {
  const timeoutMs = options.timeoutMs ?? DEFAULT_EXEC_TIMEOUT_MS
  const maxOutputBytes = options.maxOutputBytes ?? DEFAULT_EXEC_MAX_OUTPUT_BYTES

  return {
    name: EXEC_TOOL_NAME,
    description:
      'Execute a single executable directly (shell=false, argv array) inside the configured OS sandbox workspace. Always requires admin capability and human approval.',
    inputSchema: ExecToolInputSchema,
    readOnly: false,
    destructive: true,
    concurrencySafe: false,
    riskLevel: ToolRiskLevel.HIGH,
    requiredCapabilities: Object.freeze([EXEC_CAPABILITY]),
    needsApproval: ToolApprovalPolicy.ALWAYS,
    requiresSandbox: true,
    deferred: true,
    tags: Object.freeze(['core', 'exec', 'sandbox']),
    timeoutMs,
    execute(input, ctx): Promise<ToolExecutionResult> {
      return runSandboxedCommand(input, ctx, maxOutputBytes)
    },
  }
}
