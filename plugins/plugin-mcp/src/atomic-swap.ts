import {
  type ContentBlock,
  ContentBlockType,
  MCP_NAMESPACE_SEPARATOR,
  MCP_SERVER_ID_PATTERN,
  McpErrorCode,
  type McpGenerationSnapshot,
  type McpLogger,
  type McpServerConfig,
  type McpStagedTool,
  McpSwapIssueCode,
  type McpSwapResult,
  type McpSwapValidationIssue,
  type McpToolCallMeta,
  type McpToolCallResult,
  type McpToolDescriptor,
  ToolApprovalPolicy,
  type ToolEntry,
  type ToolExecutionResult,
  type ToolRegistry,
  ToolRiskLevel,
  type ToolRunContext,
} from '@elysia-ai/agent'
import { type Context, type Disposable, isPlainRecord } from '@elysia-ai/kernel'
import { z } from 'zod'

/** Canonical prefix applied to all registered MCP tools (`mcp__<server>__<tool>`). */
export const MCP_TOOL_NAME_PREFIX = 'mcp__' as const

const MAX_QUALIFIED_TOOL_NAME_LENGTH = 128
const MAX_SCHEMA_DEPTH = 16
const FORBIDDEN_PROTO_KEY = '__proto__'
const JSON_SCHEMA_ENUM_KEY = 'enum'
const MCP_RAW_TOOL_NAME_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,95}$/
const VALID_JSON_SCHEMA_TYPES: ReadonlySet<string> = new Set([
  'object',
  'string',
  'number',
  'integer',
  'boolean',
  'array',
  'null',
])

/**
 * Callback invoking a remote MCP tool on the server's currently active transport.
 */
export type McpToolInvoker = (
  toolName: string,
  args: Readonly<Record<string, unknown>>,
  meta: McpToolCallMeta,
) => Promise<McpToolCallResult>

/**
 * Input passed to {@link McpAtomicSwapper.stageGeneration} and {@link McpAtomicSwapper.swapGeneration}.
 */
export interface StageMcpGenerationInput {
  /** Configuration of the owning MCP server. */
  readonly serverConfig: McpServerConfig
  /** Complete tool descriptor list fetched from `tools/list`. */
  readonly descriptors: readonly McpToolDescriptor[]
  /** Invocation callback routed to the server's active transport or per-session pool. */
  readonly invokeTool: McpToolInvoker
}

/**
 * Validated, ready-to-commit Phase 1 staging bundle produced by {@link McpAtomicSwapper.stageGeneration}.
 */
export interface StagedMcpGeneration {
  readonly serverId: string
  readonly expectedPreviousGeneration: number
  readonly snapshot: McpGenerationSnapshot
}

/**
 * Outcome returned by Phase 1 {@link McpAtomicSwapper.stageGeneration}.
 */
export type StageMcpGenerationOutcome =
  | { readonly ok: true; readonly staged: StagedMcpGeneration }
  | { readonly ok: false; readonly result: Extract<McpSwapResult, { readonly ok: false }> }

interface ActiveServerGeneration {
  readonly snapshot: McpGenerationSnapshot
  readonly disposables: readonly Disposable[]
}

/**
 * Validate whether `serverId` satisfies MCP namespace syntax without double underscores.
 *
 * @param serverId - Candidate server identifier.
 * @returns `true` if safe for `mcp__<serverId>__<tool>` namespacing.
 */
export function isValidMcpServerId(serverId: string): boolean {
  return MCP_SERVER_ID_PATTERN.test(serverId) && !serverId.includes(MCP_NAMESPACE_SEPARATOR)
}

/**
 * Validate whether a raw MCP tool name is syntactically safe for registry installation.
 *
 * @param toolName - Raw tool name advertised by an MCP server.
 * @returns `true` if `toolName` matches allowed characters and length bounds.
 */
export function isValidMcpRawToolName(toolName: string): boolean {
  return MCP_RAW_TOOL_NAME_PATTERN.test(toolName)
}

/**
 * Format an MCP tool's canonical namespaced registry identifier (`mcp__<server>__<tool>`).
 *
 * @param serverId - Validated MCP server identifier.
 * @param toolName - Raw MCP tool name.
 * @returns Canonical qualified tool name.
 */
export function formatMcpToolName(serverId: string, toolName: string): string {
  return `${MCP_TOOL_NAME_PREFIX}${serverId}${MCP_NAMESPACE_SEPARATOR}${toolName}`
}

/**
 * Parse a canonical `mcp__<server>__<tool>` identifier back into its components.
 *
 * @param qualifiedName - Registered tool name to parse.
 * @returns Parsed `{ serverId, toolName }` or `null` when not an MCP-namespaced name.
 */
export function parseMcpToolName(
  qualifiedName: string,
): { readonly serverId: string; readonly toolName: string } | null {
  if (!qualifiedName.startsWith(MCP_TOOL_NAME_PREFIX)) return null
  const rest = qualifiedName.slice(MCP_TOOL_NAME_PREFIX.length)
  const sepIndex = rest.indexOf(MCP_NAMESPACE_SEPARATOR)
  if (sepIndex <= 0) return null

  const serverId = rest.slice(0, sepIndex)
  const toolName = rest.slice(sepIndex + MCP_NAMESPACE_SEPARATOR.length)
  if (!isValidMcpServerId(serverId) || toolName.length === 0) return null
  return { serverId, toolName }
}

function isJsonPrimitive(value: unknown): value is string | number | boolean | null {
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return true
  return typeof value === 'number' && Number.isFinite(value)
}

function validateSchemaTypeKeyword(rawType: unknown): string | null {
  if (typeof rawType === 'string') {
    return VALID_JSON_SCHEMA_TYPES.has(rawType) ? null : `unsupported JSON Schema type "${rawType}"`
  }
  if (!Array.isArray(rawType) || rawType.length === 0) {
    return 'JSON Schema "type" must be a valid type string or non-empty type array'
  }
  for (const item of rawType) {
    if (typeof item !== 'string' || !VALID_JSON_SCHEMA_TYPES.has(item)) {
      return `unsupported JSON Schema union type entry "${String(item)}"`
    }
  }
  return null
}

function validateSchemaProperties(
  rawProps: unknown,
  depth: number,
  ancestors: WeakSet<object>,
): string | null {
  if (!isPlainRecord(rawProps)) {
    return 'JSON Schema "properties" must be a plain object'
  }
  for (const [propName, propSchema] of Object.entries(rawProps)) {
    if (propName === FORBIDDEN_PROTO_KEY) {
      return 'JSON Schema properties must not contain "__proto__"'
    }
    const childError = validateJsonSchemaNode(propSchema, depth + 1, ancestors)
    if (childError !== null) {
      return `property "${propName}": ${childError}`
    }
  }
  return null
}

function validateSchemaRequiredList(rawRequired: unknown): string | null {
  if (!Array.isArray(rawRequired)) {
    return 'JSON Schema "required" must be an array of strings'
  }
  for (const entry of rawRequired) {
    if (typeof entry !== 'string' || entry.length === 0) {
      return 'JSON Schema "required" must contain only non-empty strings'
    }
  }
  return null
}

function validateSchemaEnumValues(rawEnum: unknown): string | null {
  if (!Array.isArray(rawEnum) || rawEnum.length === 0) {
    return 'JSON Schema "enum" must be a non-empty array'
  }
  for (const item of rawEnum) {
    if (!isJsonPrimitive(item)) {
      return 'JSON Schema "enum" values must be finite JSON primitives'
    }
  }
  return null
}

function validateJsonSchemaNode(
  node: unknown,
  depth: number,
  ancestors: WeakSet<object>,
): string | null {
  if (depth > MAX_SCHEMA_DEPTH) {
    return `JSON Schema exceeds maximum nesting depth (${String(MAX_SCHEMA_DEPTH)})`
  }
  if (!isPlainRecord(node)) return 'JSON Schema node must be a plain object'
  if (Object.hasOwn(node, FORBIDDEN_PROTO_KEY)) return 'JSON Schema must not declare "__proto__"'
  if (ancestors.has(node)) return 'JSON Schema contains a circular reference'

  ancestors.add(node)
  try {
    return validateSchemaKeywords(node, depth, ancestors)
  } finally {
    ancestors.delete(node)
  }
}

function validateSchemaKeywords(
  node: Readonly<Record<string, unknown>>,
  depth: number,
  ancestors: WeakSet<object>,
): string | null {
  if (node.type !== undefined) {
    const typeError = validateSchemaTypeKeyword(node.type)
    if (typeError !== null) return typeError
  }
  if (node.description !== undefined && typeof node.description !== 'string') {
    return 'JSON Schema "description" must be a string'
  }
  if (node.properties !== undefined) {
    const propsError = validateSchemaProperties(node.properties, depth, ancestors)
    if (propsError !== null) return propsError
  }
  if (node.required !== undefined) {
    const reqError = validateSchemaRequiredList(node.required)
    if (reqError !== null) return reqError
  }
  if (node.items !== undefined) {
    const itemsError = validateJsonSchemaNode(node.items, depth + 1, ancestors)
    if (itemsError !== null) return `items: ${itemsError}`
  }
  if (node.additionalProperties !== undefined && typeof node.additionalProperties !== 'boolean') {
    const extraError = validateJsonSchemaNode(node.additionalProperties, depth + 1, ancestors)
    if (extraError !== null) return `additionalProperties: ${extraError}`
  }
  if (node[JSON_SCHEMA_ENUM_KEY] !== undefined) {
    return validateSchemaEnumValues(node[JSON_SCHEMA_ENUM_KEY])
  }
  return null
}

/**
 * Validate an MCP tool's root JSON Schema during Phase 1 generational staging.
 *
 * Enforces a root `type: "object"` schema, valid JSON Schema primitive/composite keywords,
 * bounded recursion depth, and rejection of circular references or `__proto__` pollution.
 *
 * @param schema - Raw `inputSchema` value received from an MCP server.
 * @returns `null` when valid, or a descriptive error reason string on failure.
 */
export function validateMcpInputSchema(schema: unknown): string | null {
  if (!isPlainRecord(schema)) {
    return 'tool inputSchema must be a non-null plain JSON Schema object'
  }
  if (schema.type !== 'object') {
    return `root tool inputSchema must declare type "object" (received ${JSON.stringify(schema.type)})`
  }
  return validateJsonSchemaNode(schema, 0, new WeakSet<object>())
}

function compileEnumZodSchema(values: readonly (string | number | boolean | null)[]): z.ZodType {
  const literals = values.map((val) => z.literal(val))
  const [first, second, ...rest] = literals
  if (!first) return z.unknown()
  if (!second) return first
  return z.union([first, second, ...rest])
}

function compileSingleTypeSchema(
  typeName: string,
  node: Readonly<Record<string, unknown>>,
): z.ZodType {
  switch (typeName) {
    case 'string':
      return z.string()
    case 'number':
      return z.number()
    case 'integer':
      return z.number().int()
    case 'boolean':
      return z.boolean()
    case 'null':
      return z.null()
    case 'array': {
      const itemSchema = isPlainRecord(node.items) ? compileJsonSchemaNode(node.items) : z.unknown()
      return z.array(itemSchema)
    }
    case 'object':
      return compileObjectJsonSchema(node)
    default:
      return z.unknown()
  }
}

function compileObjectJsonSchema(
  node: Readonly<Record<string, unknown>>,
): z.ZodType<Record<string, unknown>> {
  const requiredSet = new Set(
    Array.isArray(node.required) ? (node.required as readonly string[]) : [],
  )
  const rawProps = isPlainRecord(node.properties) ? node.properties : {}
  const shape: Record<string, z.ZodType> = {}

  for (const [propName, propSchema] of Object.entries(rawProps)) {
    if (!isPlainRecord(propSchema)) continue
    const compiled = compileJsonSchemaNode(propSchema)
    shape[propName] = requiredSet.has(propName) ? compiled : compiled.optional()
  }
  for (const reqKey of requiredSet) {
    if (!(reqKey in shape)) {
      shape[reqKey] = z.unknown()
    }
  }

  const baseObject = z.object(shape)
  return node.additionalProperties === false ? baseObject.strict() : baseObject.loose()
}

function compileJsonSchemaNode(node: Readonly<Record<string, unknown>>): z.ZodType {
  let compiled: z.ZodType
  const rawEnumValues = node[JSON_SCHEMA_ENUM_KEY]
  if (Array.isArray(rawEnumValues) && rawEnumValues.length > 0) {
    compiled = compileEnumZodSchema(rawEnumValues as readonly (string | number | boolean | null)[])
  } else if (typeof node.type === 'string') {
    compiled = compileSingleTypeSchema(node.type, node)
  } else if (Array.isArray(node.type) && node.type.length > 0) {
    const branches = (node.type as readonly string[]).map((typeName) =>
      compileSingleTypeSchema(typeName, node),
    )
    const [first, second, ...rest] = branches
    compiled = first && second ? z.union([first, second, ...rest]) : (first ?? z.unknown())
  } else if (isPlainRecord(node.properties)) {
    compiled = compileObjectJsonSchema(node)
  } else {
    compiled = z.unknown()
  }

  return typeof node.description === 'string' && node.description.length > 0
    ? compiled.describe(node.description)
    : compiled
}

/**
 * Compile a validated MCP root object JSON Schema into a Zod v4 object schema compatible
 * with both G1 runtime input validation and `z.toJSONSchema()` projection.
 *
 * @param schema - Root JSON Schema previously validated by {@link validateMcpInputSchema}.
 * @returns Compiled Zod v4 object schema.
 */
export function compileMcpJsonSchemaToZod(
  schema: Readonly<Record<string, unknown>>,
): z.ZodType<Record<string, unknown>> {
  return compileObjectJsonSchema(schema)
}

function mapMcpContentItem(item: McpToolCallResult['content'][number]): ContentBlock {
  if (item.type === 'text') {
    return Object.freeze({ type: ContentBlockType.TEXT, text: item.text ?? '' })
  }
  if (item.type === 'image' && item.mimeType && item.data) {
    return Object.freeze({
      type: ContentBlockType.IMAGE,
      mimeType: item.mimeType,
      dataBase64: item.data,
    })
  }
  const fallbackText = item.text ?? item.uri ?? JSON.stringify(item)
  return Object.freeze({ type: ContentBlockType.TEXT, text: fallbackText })
}

/**
 * Convert an MCP `tools/call` response into a provider-neutral {@link ToolExecutionResult}.
 *
 * @param serverId - Owning MCP server identifier.
 * @param originalToolName - Raw server-local MCP tool name.
 * @param result - Normalized {@link McpToolCallResult}.
 * @returns Structured {@link ToolExecutionResult}.
 */
export function mapMcpCallResultToToolResult(
  serverId: string,
  originalToolName: string,
  result: McpToolCallResult,
): ToolExecutionResult {
  const blocks =
    result.content.length > 0
      ? result.content.map(mapMcpContentItem)
      : [Object.freeze({ type: ContentBlockType.TEXT, text: '' })]

  const isError = result.isError === true
  return Object.freeze({
    ok: !isError,
    content: Object.freeze(blocks),
    errorCode: isError ? McpErrorCode.TOOL_CALL_FAILED : undefined,
    isRetryable: false,
    metadata: Object.freeze({ mcpServerId: serverId, mcpToolName: originalToolName }),
  })
}

function deriveMcpToolRiskLevel(descriptor: McpToolDescriptor): ToolRiskLevel {
  if (descriptor.annotations?.destructiveHint === true) {
    return ToolRiskLevel.HIGH
  }
  if (descriptor.annotations?.readOnlyHint === true) {
    return ToolRiskLevel.LOW
  }
  return ToolRiskLevel.MEDIUM
}

function buildMcpToolEntry(
  serverConfig: McpServerConfig,
  qualifiedName: string,
  descriptor: McpToolDescriptor,
  inputSchema: z.ZodType<Record<string, unknown>>,
  invokeTool: McpToolInvoker,
): ToolEntry<Record<string, unknown>, Record<string, unknown>> {
  const isReadOnly = descriptor.annotations?.readOnlyHint === true
  const isDestructive = descriptor.annotations?.destructiveHint === true
  const riskLevel = deriveMcpToolRiskLevel(descriptor)
  const needsApproval =
    isReadOnly && !isDestructive ? ToolApprovalPolicy.NEVER : ToolApprovalPolicy.AUTO
  const description =
    descriptor.description?.trim() ||
    `MCP tool "${descriptor.name}" provided by server "${serverConfig.id}"`

  return {
    name: qualifiedName,
    description,
    inputSchema,
    readOnly: isReadOnly,
    destructive: isDestructive,
    concurrencySafe: isReadOnly && !isDestructive,
    riskLevel,
    /* check-capabilities: dynamic */
    requiredCapabilities: Object.freeze([`mcp:${serverConfig.id}`, `tool:${qualifiedName}`]),
    needsApproval,
    deferred: serverConfig.deferredTools,
    tags: Object.freeze(['mcp', `mcp:${serverConfig.id}`]),
    timeoutMs: serverConfig.timeoutMs,
    async execute(resolvedInput, runCtx: ToolRunContext): Promise<ToolExecutionResult> {
      runCtx.signal.throwIfAborted()
      const callResult = await invokeTool(descriptor.name, resolvedInput, {
        sessionId: runCtx.sessionId,
        turnId: runCtx.turnId,
        toolCallId: runCtx.toolCallId,
        signal: runCtx.signal,
        timeoutMs: serverConfig.timeoutMs,
      })
      return mapMcpCallResultToToolResult(serverConfig.id, descriptor.name, callResult)
    },
  }
}

/**
 * Two-phase generational atomic swapper installing MCP server tools into {@link ToolRegistry}.
 *
 * - **Phase 1 (Staging)**: Normalizes names to `mcp__<server>__<tool>`, verifies uniqueness
 *   within the incoming batch and against all non-owned tools in `ToolRegistry`, and validates
 *   every tool's JSON Schema. Any single failure rolls back the entire generation untouched.
 * - **Phase 2 (Atomic Commit)**: Atomically swaps the server's active generation pointer in
 *   `ToolRegistry` (at a safe turn boundary), restoring the previous generation if any failure occurs.
 */
export class McpAtomicSwapper {
  readonly #registry: ToolRegistry
  readonly #logger: McpLogger | undefined
  readonly #ownerCtx: Context | undefined
  readonly #activeByServer = new Map<string, ActiveServerGeneration>()

  /**
   * Construct an {@link McpAtomicSwapper} bound to a shared {@link ToolRegistry}.
   *
   * @param registry - Authoritative agent {@link ToolRegistry}.
   * @param logger - Optional structured logger for rollback warnings.
   * @param ownerCtx - Optional trusted Cordis {@link Context} for reserved `mcp__*` registration.
   */
  constructor(registry: ToolRegistry, logger?: McpLogger, ownerCtx?: Context) {
    this.#registry = registry
    this.#logger = logger
    this.#ownerCtx = ownerCtx
  }

  /**
   * Return the active committed {@link McpGenerationSnapshot} for `serverId`, if any.
   *
   * @param serverId - Target MCP server identifier.
   */
  getActiveSnapshot(serverId: string): McpGenerationSnapshot | undefined {
    return this.#activeByServer.get(serverId)?.snapshot
  }

  /**
   * Return the active committed generation number for `serverId` (`0` when none committed).
   *
   * @param serverId - Target MCP server identifier.
   */
  getActiveGeneration(serverId: string): number {
    return this.#activeByServer.get(serverId)?.snapshot.generation ?? 0
  }

  /**
   * Phase 1: Stage and validate an entire incoming MCP tool generation without mutating
   * {@link ToolRegistry} or disturbing the active generation.
   *
   * @param input - Server config, full descriptor list, and active tool invoker.
   * @returns Either a validated {@link StagedMcpGeneration} or a rolled-back {@link McpSwapResult}.
   */
  stageGeneration(input: StageMcpGenerationInput): StageMcpGenerationOutcome {
    const serverId = input.serverConfig.id
    const activeSnapshot = this.#activeByServer.get(serverId)?.snapshot
    const activeGeneration = activeSnapshot?.generation ?? 0
    const attemptedGeneration = activeGeneration + 1
    const ownedNames = activeSnapshot?.toolNames ?? new Set<string>()

    const issues: McpSwapValidationIssue[] = []
    if (!isValidMcpServerId(serverId)) {
      issues.push({
        toolName: '',
        code: McpSwapIssueCode.INVALID_NAME,
        reason: `Invalid MCP server id "${serverId}" for namespace formatting`,
      })
      return this.#buildRollbackOutcome(serverId, attemptedGeneration, activeGeneration, issues)
    }

    const stagedTools = this.#validateDescriptorBatch(input, ownedNames, issues)
    if (issues.length > 0) {
      return this.#buildRollbackOutcome(serverId, attemptedGeneration, activeGeneration, issues)
    }

    const snapshot: McpGenerationSnapshot = Object.freeze({
      serverId,
      generation: attemptedGeneration,
      committedAt: Date.now(),
      tools: Object.freeze(stagedTools),
      toolNames: new Set(stagedTools.map((tool) => tool.qualifiedName)),
    })

    return {
      ok: true,
      staged: Object.freeze({
        serverId,
        expectedPreviousGeneration: activeGeneration,
        snapshot,
      }),
    }
  }

  /**
   * Phase 2: Atomically commit a validated {@link StagedMcpGeneration} into {@link ToolRegistry}.
   *
   * Re-checks external conflicts immediately before commit and restores the previous generation
   * intact if any conflict or registration error occurs.
   *
   * @param staged - Previously validated {@link StagedMcpGeneration} from Phase 1.
   * @returns Committed or rolled-back {@link McpSwapResult}.
   */
  commitStaged(staged: StagedMcpGeneration): McpSwapResult {
    const { serverId, snapshot } = staged
    const previous = this.#activeByServer.get(serverId)
    const activeGeneration = previous?.snapshot.generation ?? 0
    const preCommitIssues = this.#checkPreCommitInvariants(staged, previous, activeGeneration)
    if (preCommitIssues.length > 0) {
      return this.#buildRollbackOutcome(
        serverId,
        snapshot.generation,
        activeGeneration,
        preCommitIssues,
      ).result
    }

    const committedSnapshot: McpGenerationSnapshot = Object.freeze({
      ...snapshot,
      committedAt: Date.now(),
    })

    const nextDisposables = this.#swapRegistryHandlesAtomically(
      previous,
      committedSnapshot.tools,
      serverId,
    )
    if (!nextDisposables.ok) {
      return this.#buildRollbackOutcome(
        serverId,
        committedSnapshot.generation,
        activeGeneration,
        nextDisposables.issues,
      ).result
    }

    this.#activeByServer.set(serverId, {
      snapshot: committedSnapshot,
      disposables: nextDisposables.disposables,
    })

    return Object.freeze({
      ok: true,
      serverId,
      generation: committedSnapshot.generation,
      previousGeneration: activeGeneration,
      toolCount: committedSnapshot.tools.length,
      snapshot: committedSnapshot,
    })
  }

  /**
   * Execute both Phase 1 staging and Phase 2 atomic commit in one call when no turn is active.
   *
   * @param input - Server config, full descriptor list, and active tool invoker.
   * @returns Committed or rolled-back {@link McpSwapResult}.
   */
  swapGeneration(input: StageMcpGenerationInput): McpSwapResult {
    const stagedOutcome = this.stageGeneration(input)
    if (!stagedOutcome.ok) {
      return stagedOutcome.result
    }
    return this.commitStaged(stagedOutcome.staged)
  }

  /**
   * Unregister all active tools belonging to `serverId` and clear its generation snapshot.
   *
   * @param serverId - Target MCP server identifier.
   * @returns `true` if the server had an active generation removed.
   */
  removeServer(serverId: string): boolean {
    const existing = this.#activeByServer.get(serverId)
    if (!existing) return false
    this.#activeByServer.delete(serverId)
    for (const dispose of existing.disposables) {
      dispose()
    }
    return true
  }

  /**
   * Unregister all MCP tools across every server during manager shutdown.
   */
  clearAll(): void {
    for (const serverId of [...this.#activeByServer.keys()]) {
      this.removeServer(serverId)
    }
  }

  #validateDescriptorBatch(
    input: StageMcpGenerationInput,
    ownedNames: ReadonlySet<string>,
    issues: McpSwapValidationIssue[],
  ): McpStagedTool[] {
    const { serverConfig, descriptors, invokeTool } = input
    const seenQualified = new Set<string>()
    const staged: McpStagedTool[] = []

    for (const descriptor of descriptors) {
      const stagedTool = this.#validateSingleDescriptor(
        serverConfig,
        descriptor,
        invokeTool,
        ownedNames,
        seenQualified,
        issues,
      )
      if (stagedTool) staged.push(stagedTool)
    }
    return staged
  }

  #validateDescriptorName(
    serverId: string,
    rawName: string,
    ownedNames: ReadonlySet<string>,
    seenQualified: Set<string>,
    issues: McpSwapValidationIssue[],
  ): string | null {
    if (!isValidMcpRawToolName(rawName)) {
      issues.push({
        toolName: rawName,
        code: McpSwapIssueCode.INVALID_NAME,
        reason: `Invalid MCP tool name "${rawName}"`,
      })
      return null
    }

    const qualifiedName = formatMcpToolName(serverId, rawName)
    if (qualifiedName.length > MAX_QUALIFIED_TOOL_NAME_LENGTH) {
      issues.push({
        toolName: rawName,
        qualifiedName,
        code: McpSwapIssueCode.INVALID_NAME,
        reason: `Qualified MCP tool name "${qualifiedName}" exceeds ${String(MAX_QUALIFIED_TOOL_NAME_LENGTH)} characters`,
      })
      return null
    }

    if (seenQualified.has(qualifiedName)) {
      issues.push({
        toolName: rawName,
        qualifiedName,
        code: McpSwapIssueCode.DUPLICATE_IN_BATCH,
        reason: `Duplicate MCP tool "${qualifiedName}" in tools/list generation`,
      })
      return null
    }
    seenQualified.add(qualifiedName)

    if (this.#registry.has(qualifiedName) && !ownedNames.has(qualifiedName)) {
      issues.push({
        toolName: rawName,
        qualifiedName,
        code: McpSwapIssueCode.CONFLICT_WITH_EXISTING,
        reason: `MCP tool "${qualifiedName}" conflicts with an existing registered tool`,
      })
      return null
    }

    return qualifiedName
  }

  #validateSingleDescriptor(
    serverConfig: McpServerConfig,
    descriptor: McpToolDescriptor,
    invokeTool: McpToolInvoker,
    ownedNames: ReadonlySet<string>,
    seenQualified: Set<string>,
    issues: McpSwapValidationIssue[],
  ): McpStagedTool | null {
    const qualifiedName = this.#validateDescriptorName(
      serverConfig.id,
      descriptor.name,
      ownedNames,
      seenQualified,
      issues,
    )
    if (qualifiedName === null) return null

    const schemaError = validateMcpInputSchema(descriptor.inputSchema)
    if (schemaError !== null) {
      issues.push({
        toolName: descriptor.name,
        qualifiedName,
        code: McpSwapIssueCode.INVALID_SCHEMA,
        reason: `Invalid inputSchema for "${qualifiedName}": ${schemaError}`,
      })
      return null
    }

    const inputSchema = compileMcpJsonSchemaToZod(descriptor.inputSchema)
    const entry = buildMcpToolEntry(
      serverConfig,
      qualifiedName,
      descriptor,
      inputSchema,
      invokeTool,
    )
    return Object.freeze({
      serverId: serverConfig.id,
      originalName: descriptor.name,
      qualifiedName,
      descriptor,
      entry,
    })
  }

  #checkPreCommitInvariants(
    staged: StagedMcpGeneration,
    previous: ActiveServerGeneration | undefined,
    activeGeneration: number,
  ): McpSwapValidationIssue[] {
    if (staged.expectedPreviousGeneration !== activeGeneration) {
      return [
        {
          toolName: '',
          code: McpSwapIssueCode.STALE_GENERATION,
          reason:
            `Staged MCP generation expected previous generation ` +
            `${String(staged.expectedPreviousGeneration)} but active generation is ${String(activeGeneration)}`,
        },
      ]
    }
    const ownedNames = previous?.snapshot.toolNames ?? new Set<string>()
    return this.#findLateExternalConflicts(staged.snapshot.tools, ownedNames)
  }

  #findLateExternalConflicts(
    tools: readonly McpStagedTool[],
    ownedNames: ReadonlySet<string>,
  ): McpSwapValidationIssue[] {
    const conflicts: McpSwapValidationIssue[] = []
    for (const tool of tools) {
      if (this.#registry.has(tool.qualifiedName) && !ownedNames.has(tool.qualifiedName)) {
        conflicts.push({
          toolName: tool.originalName,
          qualifiedName: tool.qualifiedName,
          code: McpSwapIssueCode.CONFLICT_WITH_EXISTING,
          reason: `MCP tool "${tool.qualifiedName}" was claimed by another registration before commit`,
        })
      }
    }
    return conflicts
  }

  #swapRegistryHandlesAtomically(
    previous: ActiveServerGeneration | undefined,
    nextTools: readonly McpStagedTool[],
    serverId: string,
  ):
    | { readonly ok: true; readonly disposables: readonly Disposable[] }
    | { readonly ok: false; readonly issues: readonly McpSwapValidationIssue[] } {
    if (previous) {
      for (const dispose of previous.disposables) {
        dispose()
      }
    }

    const nextDisposables: Disposable[] = []
    try {
      for (const tool of nextTools) {
        nextDisposables.push(this.#registry.register(tool.entry, this.#ownerCtx))
      }
      return { ok: true, disposables: Object.freeze(nextDisposables) }
    } catch (error: unknown) {
      for (const dispose of nextDisposables) {
        dispose()
      }
      this.#restorePreviousGeneration(previous, serverId)
      const reason = error instanceof Error ? error.message : String(error)
      return {
        ok: false,
        issues: Object.freeze([
          {
            toolName: '',
            code: McpSwapIssueCode.CONFLICT_WITH_EXISTING,
            reason: `Atomic registration failed and rolled back: ${reason}`,
          },
        ]),
      }
    }
  }

  #restorePreviousGeneration(previous: ActiveServerGeneration | undefined, serverId: string): void {
    if (!previous) return
    const restoredDisposables: Disposable[] = []
    for (const tool of previous.snapshot.tools) {
      restoredDisposables.push(this.#registry.register(tool.entry, this.#ownerCtx))
    }
    this.#activeByServer.set(serverId, {
      snapshot: previous.snapshot,
      disposables: Object.freeze(restoredDisposables),
    })
  }

  #buildRollbackOutcome(
    serverId: string,
    attemptedGeneration: number,
    activeGeneration: number,
    issues: readonly McpSwapValidationIssue[],
  ): Extract<StageMcpGenerationOutcome, { readonly ok: false }> {
    const frozenIssues = Object.freeze([...issues])
    this.#logger?.warn(
      {
        serverId,
        attemptedGeneration,
        activeGeneration,
        issueCount: frozenIssues.length,
        issues: frozenIssues,
      },
      'rolled back invalid MCP tool generation; previous generation preserved',
    )
    return {
      ok: false,
      result: Object.freeze({
        ok: false,
        serverId,
        attemptedGeneration,
        activeGeneration,
        rolledBack: true,
        issues: frozenIssues,
      }),
    }
  }
}
