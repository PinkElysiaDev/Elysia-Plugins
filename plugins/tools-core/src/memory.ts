import {
  type AgentMemoryEntry,
  buildMemoryScopeQuery,
  ContentBlockType,
  DEFAULT_MEMORY_CONFIDENCE,
  DEFAULT_RECALL_MAX_ITEMS,
  DEFAULT_RECALL_TOKEN_BUDGET,
  formatScopedNamespaceId,
  GLOBAL_NAMESPACE_ID,
  MemoryCategory,
  type MemoryNamespaceSelector,
  MemoryScene,
  type MemoryScopeQuery,
  MemoryVisibility,
  ToolApprovalPolicy,
  type ToolEntry,
  ToolErrorCode,
  type ToolExecutionResult,
  ToolRiskLevel,
  type ToolRunContext,
  type UpsertMemoryInput,
} from '@elysia-ai/agent'
import { type Awaitable, ElysiaError } from '@elysia-ai/kernel'
import { z } from 'zod'

/** Canonical registered tool name for the read-only long-term memory recall tool. */
export const MEMORY_RECALL_TOOL_NAME = 'core.memory_recall' as const

/** Permission capability key required to invoke `core.memory_recall`. */
export const MEMORY_RECALL_CAPABILITY = 'tool:core.memory_recall' as const

/** Canonical registered tool name for the long-term memory write tool. */
export const MEMORY_SAVE_TOOL_NAME = 'core.memory_save' as const

/** Permission capability key required to invoke `core.memory_save`. */
export const MEMORY_SAVE_CAPABILITY = 'tool:core.memory_save' as const

/** Minimum recall items permitted by `core.memory_recall`. */
export const MIN_MEMORY_RECALL_ITEMS = 1

/** Maximum recall items permitted by `core.memory_recall`. */
export const MAX_MEMORY_RECALL_ITEMS = 50

/** Minimum token budget permitted by `core.memory_recall`. */
export const MIN_MEMORY_RECALL_TOKENS = 200

/** Maximum token budget permitted by `core.memory_recall`. */
export const MAX_MEMORY_RECALL_TOKENS = 8_000

const MIN_PARAM_LENGTH = 1
const MAX_RECALL_QUERY_LENGTH = 500
const MAX_SCOPE_SEGMENT_LENGTH = 128
const MAX_NAMESPACE_ID_LENGTH = 256
const MAX_MEMORY_TITLE_LENGTH = 160
const MAX_MEMORY_CONTENT_LENGTH = 4_000
const MAX_CATEGORY_FILTER_COUNT = 5
const MIN_MEMORY_CONFIDENCE = 0
const MAX_MEMORY_CONFIDENCE = 1
const OUTPUT_JSON_INDENT_SPACES = 2
const ABORT_ERROR_NAME = 'AbortError'
const ABORT_ERROR_CODE = 'ABORT_ERR'

const MEMORY_RECALL_TAGS: readonly string[] = Object.freeze(['core', 'memory', 'recall'])
const MEMORY_SAVE_TAGS: readonly string[] = Object.freeze(['core', 'memory', 'write'])

/**
 * Four-dimensional memory namespace dimensions aligned with `agent_memories.namespace_type`.
 */
export const ToolMemoryNamespace = {
  GLOBAL: 'global',
  GUILD: 'guild',
  CHANNEL: 'channel',
  USER: 'user',
} as const

/** Union of valid {@link ToolMemoryNamespace} string values. */
export type ToolMemoryNamespace = (typeof ToolMemoryNamespace)[keyof typeof ToolMemoryNamespace]

/**
 * Authoritative session boundary resolved server-side from `ctx.agent.getSession(sessionId)`
 * (never trusted from LLM tool arguments) to enforce privacy and tenant isolation.
 */
export interface MemoryToolSessionScope {
  readonly scene: MemoryScene
  readonly platform?: string
  readonly guildId?: string | null
  readonly channelId?: string | null
  readonly ownerUserId?: string | null
}

/**
 * Resolver translating a tool execution's `sessionId` into its authoritative
 * {@link MemoryToolSessionScope}, or `null` when unknown (enforcing Fail-Closed behavior).
 */
export type MemorySessionScopeResolver = (
  sessionId: string,
) => Awaitable<MemoryToolSessionScope | null>

/**
 * Minimal memory service surface consumed by `core.memory_recall` and `core.memory_save`
 * (satisfied directly by `ctx.agent.memory`).
 */
export interface MemoryToolServiceFacade {
  recall(query: MemoryScopeQuery): Promise<readonly AgentMemoryEntry[]>
  upsert(input: UpsertMemoryInput): Promise<AgentMemoryEntry>
}

/**
 * Dependency and default budget options for {@link createMemoryRecallTool}.
 */
export interface MemoryRecallToolOptions {
  /** Authoritative `MemoryService` facade (typically `ctx.agent.memory`). */
  readonly memoryService: MemoryToolServiceFacade
  /** Server-side session scope resolver preventing LLM scene/channel/guild spoofing. */
  readonly resolveSessionScope?: MemorySessionScopeResolver
  /** Optional default item cap when omitted by callers (defaults to `12`). */
  readonly defaultMaxItems?: number
  /** Optional default token budget when omitted by callers (defaults to `1500`). */
  readonly defaultMaxTokens?: number
}

/**
 * Dependency options for {@link createMemorySaveTool}.
 */
export interface MemorySaveToolOptions {
  /** Authoritative `MemoryService` facade (typically `ctx.agent.memory`). */
  readonly memoryService: MemoryToolServiceFacade
  /** Server-side session scope resolver preventing cross-channel/cross-guild writes. */
  readonly resolveSessionScope?: MemorySessionScopeResolver
}

/**
 * Structured payload returned by `core.memory_recall` in JSON text and metadata.
 */
export interface MemoryRecallToolOutput {
  readonly scene: MemoryScene
  readonly count: number
  readonly queriedNamespaces: readonly MemoryNamespaceSelector[]
  readonly entries: readonly AgentMemoryEntry[]
}

const MEMORY_CATEGORY_VALUES = [
  MemoryCategory.FACT,
  MemoryCategory.PREFERENCE,
  MemoryCategory.RULE,
  MemoryCategory.SUMMARY,
  MemoryCategory.EPISODE,
] as const

/**
 * Zod v4 input schema for {@link MEMORY_RECALL_TOOL_NAME}.
 */
export const MemoryRecallInputSchema = z.object({
  query: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_RECALL_QUERY_LENGTH)
    .describe('Natural-language search text used to rank relevant long-term memories.'),
  scene: z
    .enum([MemoryScene.DIRECT, MemoryScene.GROUP, MemoryScene.CHANNEL])
    .optional()
    .describe(
      'Optional scene ("direct", "group", or "channel"). "direct" is strictly rejected unless the active session is verified as a direct conversation; group/channel scenes always force allowPrivate=false.',
    ),
  platform: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SCOPE_SEGMENT_LENGTH)
    .optional()
    .describe(
      'Platform identifier for guild/channel recall (for non-admins, must match active session platform).',
    ),
  guildId: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SCOPE_SEGMENT_LENGTH)
    .optional()
    .describe(
      'Optional guild/server identifier (for non-admins, must match active session guildId).',
    ),
  channelId: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SCOPE_SEGMENT_LENGTH)
    .optional()
    .describe(
      'Optional channel/group identifier (for non-admins, must match active session channelId).',
    ),
  userId: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SCOPE_SEGMENT_LENGTH)
    .optional()
    .describe(
      'Optional unified internal user ID. Defaults to the authenticated caller principal.userId.',
    ),
  shouldIncludePublicUserMemories: z
    .boolean()
    .default(true)
    .describe(
      'Include explicitly public user memories in group/channel scenes; private memories are always blocked.',
    ),
  categories: z
    .array(z.enum(MEMORY_CATEGORY_VALUES))
    .min(1)
    .max(MAX_CATEGORY_FILTER_COUNT)
    .optional()
    .describe('Optional category allowlist filtering recalled entries.'),
  maxItems: z
    .number()
    .int()
    .min(MIN_MEMORY_RECALL_ITEMS)
    .max(MAX_MEMORY_RECALL_ITEMS)
    .optional()
    .describe('Optional maximum number of memory items to return (1..50).'),
  maxTokens: z
    .number()
    .int()
    .min(MIN_MEMORY_RECALL_TOKENS)
    .max(MAX_MEMORY_RECALL_TOKENS)
    .optional()
    .describe('Optional token budget ceiling for recalled entries (200..8000).'),
})

/** Validated raw input shape accepted by `core.memory_recall`. */
export type MemoryRecallInput = z.infer<typeof MemoryRecallInputSchema>

/**
 * Zod v4 input schema for {@link MEMORY_SAVE_TOOL_NAME}.
 */
export const MemorySaveInputSchema = z.object({
  namespaceType: z
    .enum([
      ToolMemoryNamespace.GLOBAL,
      ToolMemoryNamespace.GUILD,
      ToolMemoryNamespace.CHANNEL,
      ToolMemoryNamespace.USER,
    ])
    .describe('Target 4D memory namespace dimension ("global", "guild", "channel", or "user").'),
  namespaceId: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_NAMESPACE_ID_LENGTH)
    .optional()
    .describe(
      'Target namespace ID ("*" for global, "<platform>:<id>" for guild/channel, or internal userId for user).',
    ),
  platform: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SCOPE_SEGMENT_LENGTH)
    .optional()
    .describe('Optional platform name paired with scopeId for guild/channel namespaces.'),
  scopeId: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_SCOPE_SEGMENT_LENGTH)
    .optional()
    .describe('Optional raw guildId or channelId paired with platform for guild/channel writes.'),
  category: z
    .enum(MEMORY_CATEGORY_VALUES)
    .default(MemoryCategory.FACT)
    .describe('Memory category ("fact", "preference", "rule", "summary", or "episode").'),
  title: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_MEMORY_TITLE_LENGTH)
    .describe('Concise title summarizing the persisted memory (max 160 chars).'),
  content: z
    .string()
    .trim()
    .min(MIN_PARAM_LENGTH)
    .max(MAX_MEMORY_CONTENT_LENGTH)
    .describe('Durable memory body text to store (max 4000 chars).'),
  visibility: z
    .enum([MemoryVisibility.PRIVATE, MemoryVisibility.PUBLIC])
    .optional()
    .describe(
      'Optional visibility ("private" or "public"). Defaults fail-closed to "private" for user memories.',
    ),
  confidence: z
    .number()
    .min(MIN_MEMORY_CONFIDENCE)
    .max(MAX_MEMORY_CONFIDENCE)
    .default(DEFAULT_MEMORY_CONFIDENCE)
    .describe('Confidence score within [0, 1] (defaults to 0.8).'),
})

/** Validated raw input shape accepted by `core.memory_save`. */
export type MemorySaveInput = z.infer<typeof MemorySaveInputSchema>

type GuardResult<TValue> =
  | { readonly ok: true; readonly value: TValue }
  | { readonly ok: false; readonly failure: ToolExecutionResult }

function createToolFailure(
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

function createToolSuccess(payload: Readonly<Record<string, unknown>>): ToolExecutionResult {
  return Object.freeze({
    ok: true,
    content: Object.freeze([
      Object.freeze({
        type: ContentBlockType.TEXT,
        text: JSON.stringify(payload, null, OUTPUT_JSON_INDENT_SPACES),
      }),
    ]),
    metadata: payload,
  })
}

function isAbortError(error: unknown): boolean {
  if (!(error instanceof Error)) return false
  return (
    error.name === ABORT_ERROR_NAME ||
    (error as { readonly code?: unknown }).code === ABORT_ERROR_CODE
  )
}

function isGroupOrChannelScene(scene: MemoryScene): boolean {
  return scene === MemoryScene.GROUP || scene === MemoryScene.CHANNEL
}

function enforceStrictGroupPrivacy(scopeQuery: MemoryScopeQuery): MemoryScopeQuery {
  if (!isGroupOrChannelScene(scopeQuery.scene ?? MemoryScene.GROUP)) {
    return scopeQuery
  }
  const hardenedNamespaces = Object.freeze(
    scopeQuery.namespaces.map((selector) =>
      Object.freeze({
        type: selector.type,
        id: selector.id,
        allowPrivate: false,
      }),
    ),
  )
  return Object.freeze({
    ...scopeQuery,
    namespaces: hardenedNamespaces,
  })
}

function resolveAuthoritativeRecallScene(
  requestedScene: MemoryScene | undefined,
  sessionScope: MemoryToolSessionScope | null,
): GuardResult<MemoryScene> {
  if (requestedScene === MemoryScene.DIRECT) {
    if (sessionScope?.scene !== MemoryScene.DIRECT) {
      return {
        ok: false,
        failure: createToolFailure(
          ToolErrorCode.GUARD_DENIED,
          'Direct-message private memory recall is forbidden outside a verified direct session.',
        ),
      }
    }
    return { ok: true, value: MemoryScene.DIRECT }
  }
  if (requestedScene !== undefined) {
    return { ok: true, value: requestedScene }
  }
  return {
    ok: true,
    value: sessionScope?.scene === MemoryScene.DIRECT ? MemoryScene.DIRECT : MemoryScene.GROUP,
  }
}

function resolveRecallTargetUserId(
  input: MemoryRecallInput,
  effectiveScene: MemoryScene,
  runCtx: ToolRunContext,
  sessionScope: MemoryToolSessionScope | null,
): GuardResult<string | null> {
  const callerUserId = runCtx.principal.userId
  const requestedUserId = input.userId ?? callerUserId

  if (effectiveScene === MemoryScene.DIRECT && !runCtx.principal.isAdmin) {
    const isCrossUserTarget = requestedUserId !== null && requestedUserId !== callerUserId
    const isSessionOwnerMismatch =
      sessionScope?.ownerUserId !== undefined &&
      sessionScope.ownerUserId !== null &&
      callerUserId !== null &&
      sessionScope.ownerUserId !== callerUserId
    if (isCrossUserTarget || isSessionOwnerMismatch) {
      return {
        ok: false,
        failure: createToolFailure(
          ToolErrorCode.GUARD_DENIED,
          'Cannot recall private direct-message memories belonging to another user.',
        ),
      }
    }
  }
  return { ok: true, value: requestedUserId }
}

function resolveRecallGroupCoordinates(
  input: MemoryRecallInput,
  sessionScope: MemoryToolSessionScope | null,
  isAdmin: boolean,
): GuardResult<{
  readonly platform: string | undefined
  readonly guildId: string | undefined
  readonly channelId: string | undefined
}> {
  if (isAdmin) {
    const platform = input.platform ?? sessionScope?.platform
    if ((input.guildId !== undefined || input.channelId !== undefined) && platform === undefined) {
      return {
        ok: false,
        failure: createToolFailure(
          ToolErrorCode.INVALID_INPUT,
          'Parameter "platform" is required whenever "guildId" or "channelId" is provided.',
          true,
        ),
      }
    }
    return {
      ok: true,
      value: {
        platform,
        guildId: input.guildId ?? sessionScope?.guildId ?? undefined,
        channelId: input.channelId ?? sessionScope?.channelId ?? undefined,
      },
    }
  }

  return enforceMemberGroupRecallScope(input, sessionScope)
}

function guardDenied<TValue>(message: string): GuardResult<TValue> {
  return { ok: false, failure: createToolFailure(ToolErrorCode.GUARD_DENIED, message) }
}

function enforceMemberGroupRecallScope(
  input: MemoryRecallInput,
  sessionScope: MemoryToolSessionScope | null,
): GuardResult<{
  readonly platform: string | undefined
  readonly guildId: string | undefined
  readonly channelId: string | undefined
}> {
  const hasExplicitScope =
    input.platform !== undefined || input.guildId !== undefined || input.channelId !== undefined
  if (hasExplicitScope && sessionScope === null) {
    return guardDenied(
      'Cannot query guild or channel memories without a verified active session scope.',
    )
  }
  if (input.platform !== undefined && input.platform !== sessionScope?.platform) {
    return guardDenied(
      'Cannot recall memories from a different platform outside the active session.',
    )
  }
  if (input.guildId !== undefined && input.guildId !== (sessionScope?.guildId ?? null)) {
    return guardDenied(
      'Cannot recall memories belonging to another guild outside the active session.',
    )
  }
  if (input.channelId !== undefined && input.channelId !== (sessionScope?.channelId ?? null)) {
    return guardDenied(
      'Cannot recall memories belonging to another channel outside the active session.',
    )
  }
  return {
    ok: true,
    value: {
      platform: sessionScope?.platform,
      guildId: sessionScope?.guildId ?? undefined,
      channelId: sessionScope?.channelId ?? undefined,
    },
  }
}

function buildSafeRecallQuery(
  input: MemoryRecallInput,
  runCtx: ToolRunContext,
  sessionScope: MemoryToolSessionScope | null,
  defaultMaxItems: number,
  defaultMaxTokens: number,
): GuardResult<{ readonly scene: MemoryScene; readonly query: MemoryScopeQuery }> {
  const sceneResult = resolveAuthoritativeRecallScene(input.scene, sessionScope)
  if (!sceneResult.ok) return sceneResult
  const effectiveScene = sceneResult.value

  const userResolution = resolveRecallTargetUserId(input, effectiveScene, runCtx, sessionScope)
  if (!userResolution.ok) return userResolution

  const coordsResult = isGroupOrChannelScene(effectiveScene)
    ? resolveRecallGroupCoordinates(input, sessionScope, runCtx.principal.isAdmin)
    : {
        ok: true as const,
        value: { platform: undefined, guildId: undefined, channelId: undefined },
      }
  if (!coordsResult.ok) return coordsResult

  const rawQuery = buildMemoryScopeQuery({
    scene: effectiveScene,
    queryText: input.query,
    platform: coordsResult.value.platform,
    guildId: coordsResult.value.guildId,
    channelId: coordsResult.value.channelId,
    userId: userResolution.value,
    shouldIncludePublicUserMemories: input.shouldIncludePublicUserMemories,
    categories: input.categories,
    maxItems: input.maxItems ?? defaultMaxItems,
    maxTokens: input.maxTokens ?? defaultMaxTokens,
  })
  return {
    ok: true,
    value: { scene: effectiveScene, query: enforceStrictGroupPrivacy(rawQuery) },
  }
}

function resolveUserSaveNamespaceId(
  input: MemorySaveInput,
  runCtx: ToolRunContext,
): GuardResult<string> {
  const targetUserId = input.namespaceId ?? runCtx.principal.userId
  if (targetUserId === null || targetUserId.trim().length === 0) {
    return {
      ok: false,
      failure: createToolFailure(
        ToolErrorCode.INVALID_INPUT,
        'User memory writes require a bound principal userId or explicit namespaceId.',
        true,
      ),
    }
  }
  if (targetUserId !== runCtx.principal.userId && !runCtx.principal.isAdmin) {
    return {
      ok: false,
      failure: createToolFailure(
        ToolErrorCode.GUARD_DENIED,
        'Cannot save user memories for another user without administrator privileges.',
      ),
    }
  }
  return { ok: true, value: targetUserId }
}

function resolveExplicitScopedTarget(
  input: MemorySaveInput,
  sessionScope: MemoryToolSessionScope | null,
): GuardResult<string> {
  if (input.namespaceId !== undefined) {
    return { ok: true, value: input.namespaceId }
  }
  if (input.platform !== undefined && input.scopeId !== undefined) {
    return { ok: true, value: formatScopedNamespaceId(input.platform, input.scopeId) }
  }
  const fallbackScopeId =
    input.namespaceType === ToolMemoryNamespace.GUILD
      ? sessionScope?.guildId
      : sessionScope?.channelId
  if (sessionScope?.platform && fallbackScopeId) {
    return { ok: true, value: formatScopedNamespaceId(sessionScope.platform, fallbackScopeId) }
  }
  return {
    ok: false,
    failure: createToolFailure(
      ToolErrorCode.INVALID_INPUT,
      `Namespace "${input.namespaceType}" requires namespaceId ("<platform>:<id>") or both platform and scopeId.`,
      true,
    ),
  }
}

function resolveScopedSaveNamespaceId(
  input: MemorySaveInput,
  runCtx: ToolRunContext,
  sessionScope: MemoryToolSessionScope | null,
): GuardResult<string> {
  const targetResult = resolveExplicitScopedTarget(input, sessionScope)
  if (!targetResult.ok) return targetResult
  if (runCtx.principal.isAdmin) return targetResult

  const expectedScopeId =
    input.namespaceType === ToolMemoryNamespace.GUILD
      ? sessionScope?.guildId
      : sessionScope?.channelId
  if (
    sessionScope === null ||
    sessionScope.scene === MemoryScene.DIRECT ||
    !sessionScope.platform ||
    !expectedScopeId
  ) {
    return {
      ok: false,
      failure: createToolFailure(
        ToolErrorCode.GUARD_DENIED,
        `Cannot write "${input.namespaceType}" memories without a verified active ${input.namespaceType} session scope.`,
      ),
    }
  }

  const authoritativeId = formatScopedNamespaceId(sessionScope.platform, expectedScopeId)
  if (targetResult.value !== authoritativeId) {
    return {
      ok: false,
      failure: createToolFailure(
        ToolErrorCode.GUARD_DENIED,
        `Cannot write "${input.namespaceType}" memories outside the active session boundary.`,
      ),
    }
  }
  return targetResult
}

function resolveSaveNamespaceId(
  input: MemorySaveInput,
  runCtx: ToolRunContext,
  sessionScope: MemoryToolSessionScope | null,
): GuardResult<string> {
  if (input.namespaceType === ToolMemoryNamespace.GLOBAL) {
    if (!runCtx.principal.isAdmin) {
      return {
        ok: false,
        failure: createToolFailure(
          ToolErrorCode.GUARD_DENIED,
          'Only administrators may save memories into the global namespace.',
        ),
      }
    }
    if (input.namespaceId !== undefined && input.namespaceId !== GLOBAL_NAMESPACE_ID) {
      return {
        ok: false,
        failure: createToolFailure(
          ToolErrorCode.INVALID_INPUT,
          `Global memory namespace requires namespaceId="${GLOBAL_NAMESPACE_ID}".`,
          true,
        ),
      }
    }
    return { ok: true, value: GLOBAL_NAMESPACE_ID }
  }
  if (input.namespaceType === ToolMemoryNamespace.USER) {
    return resolveUserSaveNamespaceId(input, runCtx)
  }
  return resolveScopedSaveNamespaceId(input, runCtx, sessionScope)
}

function mapMemoryExecutionError(error: unknown, signal: AbortSignal): ToolExecutionResult {
  if (signal.aborted || isAbortError(error)) {
    return createToolFailure(ToolErrorCode.ABORTED, 'Memory operation aborted.')
  }
  if (error instanceof ElysiaError) {
    return createToolFailure(error.code, error.message, error.retryable)
  }
  const message = error instanceof Error ? error.message : String(error)
  return createToolFailure(ToolErrorCode.EXECUTION_FAILED, message, false)
}

async function executeMemoryRecall(
  resolvedInput: Readonly<MemoryRecallInput>,
  runCtx: ToolRunContext,
  options: MemoryRecallToolOptions,
  defaultMaxItems: number,
  defaultMaxTokens: number,
): Promise<ToolExecutionResult> {
  if (runCtx.signal.aborted) {
    return createToolFailure(ToolErrorCode.ABORTED, 'Memory recall aborted before execution.')
  }
  try {
    const sessionScope = options.resolveSessionScope
      ? await options.resolveSessionScope(runCtx.sessionId)
      : null
    if (runCtx.signal.aborted) {
      return createToolFailure(ToolErrorCode.ABORTED, 'Memory recall aborted.')
    }

    const built = buildSafeRecallQuery(
      resolvedInput,
      runCtx,
      sessionScope,
      defaultMaxItems,
      defaultMaxTokens,
    )
    if (!built.ok) return built.failure

    const entries = await options.memoryService.recall(built.value.query)
    if (runCtx.signal.aborted) {
      return createToolFailure(ToolErrorCode.ABORTED, 'Memory recall aborted.')
    }
    const payload: MemoryRecallToolOutput = Object.freeze({
      scene: built.value.scene,
      count: entries.length,
      queriedNamespaces: built.value.query.namespaces,
      entries,
    })
    return createToolSuccess(payload as unknown as Readonly<Record<string, unknown>>)
  } catch (error: unknown) {
    return mapMemoryExecutionError(error, runCtx.signal)
  }
}

async function executeMemorySave(
  resolvedInput: Readonly<MemorySaveInput>,
  runCtx: ToolRunContext,
  options: MemorySaveToolOptions,
): Promise<ToolExecutionResult> {
  if (runCtx.signal.aborted) {
    return createToolFailure(ToolErrorCode.ABORTED, 'Memory save aborted before execution.')
  }
  try {
    const sessionScope = options.resolveSessionScope
      ? await options.resolveSessionScope(runCtx.sessionId)
      : null
    if (runCtx.signal.aborted) {
      return createToolFailure(ToolErrorCode.ABORTED, 'Memory save aborted.')
    }

    const resolvedNamespace = resolveSaveNamespaceId(resolvedInput, runCtx, sessionScope)
    if (!resolvedNamespace.ok) return resolvedNamespace.failure

    const saved = await options.memoryService.upsert({
      namespaceType: resolvedInput.namespaceType,
      namespaceId: resolvedNamespace.value,
      category: resolvedInput.category,
      title: resolvedInput.title,
      content: resolvedInput.content,
      visibility: resolvedInput.visibility,
      confidence: resolvedInput.confidence,
      sourceSessionId: runCtx.sessionId,
    })
    if (runCtx.signal.aborted) {
      return createToolFailure(ToolErrorCode.ABORTED, 'Memory save aborted.')
    }
    return createToolSuccess({ saved } as unknown as Readonly<Record<string, unknown>>)
  } catch (error: unknown) {
    return mapMemoryExecutionError(error, runCtx.signal)
  }
}

/**
 * Create the read-only `core.memory_recall` {@link ToolEntry} backed by `ctx.agent.memory`.
 *
 * Strictly verifies the active session scope server-side (Fail-Closed), forbids `'direct'`
 * recall outside verified direct sessions, forces `allowPrivate: false` in group/channel
 * scenes, and prevents cross-guild/cross-channel/cross-user leakage.
 *
 * @param options - Memory service facade, authoritative session scope resolver, and budget defaults.
 * @returns Configured read-only {@link ToolEntry} for `core.memory_recall`.
 */
export function createMemoryRecallTool(
  options: MemoryRecallToolOptions,
): ToolEntry<MemoryRecallInput> {
  const defaultMaxItems = options.defaultMaxItems ?? DEFAULT_RECALL_MAX_ITEMS
  const defaultMaxTokens = options.defaultMaxTokens ?? DEFAULT_RECALL_TOKEN_BUDGET

  return {
    name: MEMORY_RECALL_TOOL_NAME,
    description:
      'Search and recall ranked long-term memories across allowed four-dimensional namespaces (global, guild, channel, user). Group and channel scenes strictly block private user memories.',
    inputSchema: MemoryRecallInputSchema,
    readOnly: true,
    destructive: false,
    concurrencySafe: true,
    riskLevel: ToolRiskLevel.LOW,
    requiredCapabilities: Object.freeze([MEMORY_RECALL_CAPABILITY]),
    needsApproval: ToolApprovalPolicy.NEVER,
    tags: MEMORY_RECALL_TAGS,

    execute(resolvedInput, runCtx): Promise<ToolExecutionResult> {
      return executeMemoryRecall(resolvedInput, runCtx, options, defaultMaxItems, defaultMaxTokens)
    },
  }
}

/**
 * Create the write `core.memory_save` {@link ToolEntry} backed by `ctx.agent.memory`.
 *
 * Persists structured entries into validated 4D namespaces while enforcing fail-closed
 * privacy defaults (`user` -> `'private'`), session provenance tracking, and authoritative
 * active-session boundary guards preventing cross-guild, cross-channel, cross-user, and
 * non-admin global writes.
 *
 * @param options - Memory service facade and authoritative session scope resolver.
 * @returns Configured write {@link ToolEntry} for `core.memory_save`.
 */
export function createMemorySaveTool(options: MemorySaveToolOptions): ToolEntry<MemorySaveInput> {
  return {
    name: MEMORY_SAVE_TOOL_NAME,
    description:
      'Persist or update a structured long-term memory entry in a four-dimensional namespace (global, guild, channel, or user). User memories default fail-closed to private visibility.',
    inputSchema: MemorySaveInputSchema,
    readOnly: false,
    destructive: false,
    concurrencySafe: false,
    riskLevel: ToolRiskLevel.LOW,
    requiredCapabilities: Object.freeze([MEMORY_SAVE_CAPABILITY]),
    needsApproval: ToolApprovalPolicy.NEVER,
    tags: MEMORY_SAVE_TAGS,

    execute(resolvedInput, runCtx): Promise<ToolExecutionResult> {
      return executeMemorySave(resolvedInput, runCtx, options)
    },
  }
}
