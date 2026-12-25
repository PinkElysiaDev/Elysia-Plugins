import {
  type AgentSessionRecord,
  DEFAULT_SPILL_READ_BYTES,
  MAX_SPILL_READ_BYTES,
  MemoryScene,
} from '@elysia-ai/agent'
import {
  type Context,
  type Disposable,
  definePlugin,
  orderedEffect,
  type PluginDefinition,
} from '@elysia-ai/kernel'
import { z } from 'zod'
import {
  createExecTool,
  DEFAULT_EXEC_MAX_OUTPUT_BYTES,
  DEFAULT_EXEC_TIMEOUT_MS,
  EXEC_CAPABILITY,
  MAX_EXEC_MAX_OUTPUT_BYTES,
  MAX_EXEC_TIMEOUT_MS,
  MIN_EXEC_MAX_OUTPUT_BYTES,
  MIN_EXEC_TIMEOUT_MS,
} from './exec.ts'
import {
  createMemoryRecallTool,
  createMemorySaveTool,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_SAVE_CAPABILITY,
  type MemorySessionScopeResolver,
  type MemoryToolServiceFacade,
  type MemoryToolSessionScope,
} from './memory.ts'
import {
  createSpillReadTool,
  SPILL_READ_CAPABILITY,
  type SpillReadStoreFacade,
} from './spill-read.ts'
import {
  createRuntimeStatusTool,
  RUNTIME_STATUS_CAPABILITY,
  type RuntimeProcessMetrics,
} from './status.ts'
import {
  createGetTimeTool,
  GET_TIME_CAPABILITY,
  isValidTimeZone,
  MAX_TIMEZONE_LENGTH,
} from './time.ts'
import {
  createWebFetchTool,
  DEFAULT_WEB_FETCH_MAX_BYTES,
  DEFAULT_WEB_FETCH_MAX_CHARS,
  DEFAULT_WEB_FETCH_MAX_REDIRECTS,
  DEFAULT_WEB_FETCH_TIMEOUT_MS,
  type DnsLookupFn,
  MAX_FETCH_TIMEOUT_MS,
  MAX_REDIRECT_HOPS_LIMIT,
  MAX_RESPONSE_BYTES_LIMIT,
  MAX_SUMMARY_CHARS_LIMIT,
  MAX_USER_AGENT_LENGTH,
  MIN_FETCH_TIMEOUT_MS,
  MIN_REDIRECT_HOPS,
  MIN_RESPONSE_BYTES,
  MIN_SUMMARY_CHARS,
  WEB_FETCH_CAPABILITY,
  type WebFetchFn,
} from './web-fetch.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-tools-core`. */
export const TOOLS_CORE_PACKAGE_NAME = '@elysia-ai/plugin-tools-core' as const

/** Canonical Cordis plugin name registered by `@elysia-ai/plugin-tools-core`. */
export const TOOLS_CORE_PLUGIN_NAME = 'tools-core' as const

const MIN_CONFIG_STRING_LENGTH = 1
const MIN_SPILL_READ_BYTES = 1
const INVALID_TIMEZONE_ERROR_MESSAGE = '无效的时区名称（例如 Asia/Shanghai）'
const DIRECT_CONVERSATION_KEY_PREFIX = 'dm:'
const AGENT_SERVICE_KEY = 'agent' as const
const MEMORY_SERVICE_KEY = 'memory' as const
const SPILLS_PROPERTY_KEY = 'spills' as const
const PERMISSIONS_SERVICE_KEY = 'permissions' as const
const TOOLS_CORE_MEMORY_ADDON_NAME = 'tools-core:memory-addon' as const
const TOOLS_CORE_MEMORY_TOOLS_EFFECT_LABEL = 'tools-core:memory-tools'
const TOOLS_CORE_PERMISSIONS_ADDON_NAME = 'tools-core:permissions' as const
const TOOLS_CORE_CAPABILITIES_EFFECT_LABEL = 'tools-core:capabilities'
const DEFAULT_TOOL_CAPABILITY_TIER: PermissionsCapabilityDefaultTier = 'member'
const ADMIN_TOOL_CAPABILITY_TIER: PermissionsCapabilityDefaultTier = 'admin'

/** Semantic default authorization tier accepted by {@link PermissionsCapabilitySpec}. */
export type PermissionsCapabilityDefaultTier =
  | 'guest'
  | 'member'
  | 'moderator'
  | 'admin'
  | 'owner'
  | 'deny'

/**
 * Lightweight structural capability registration descriptor aligned with
 * `ctx.permissions.registerCapability` without coupling `@elysia-ai/plugin-tools-core`
 * to `@elysia-ai/runtime`.
 */
export interface PermissionsCapabilitySpec {
  /** Stable capability identifier (e.g. `tool:core.get_time`). */
  readonly id: string
  /** Clear human-readable capability description displayed in permission views. */
  readonly description: string
  /** Semantic default role tier required when no explicit policy matches. */
  readonly defaultTier: PermissionsCapabilityDefaultTier
}

/**
 * Lightweight structural seam satisfied by the optional `ctx.permissions` service
 * for dynamic capability registration without adding an `@elysia-ai/runtime` dependency.
 */
export interface PermissionsCapabilityRegistrar {
  /** Register a capability point and return a {@link Disposable} to unregister it. */
  registerCapability(spec: PermissionsCapabilitySpec): Disposable
}

const GET_TIME_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: GET_TIME_CAPABILITY,
  description: 'Query current date and time in UTC or a specified IANA time zone via core.get_time',
  defaultTier: DEFAULT_TOOL_CAPABILITY_TIER,
})

const RUNTIME_STATUS_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: RUNTIME_STATUS_CAPABILITY,
  description:
    'Read sanitized Node.js runtime health and registered tool counts via core.runtime_status',
  defaultTier: DEFAULT_TOOL_CAPABILITY_TIER,
})

const WEB_FETCH_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: WEB_FETCH_CAPABILITY,
  description: 'Fetch read-only public web page summaries with SSRF protection via core.web_fetch',
  defaultTier: DEFAULT_TOOL_CAPABILITY_TIER,
})

const MEMORY_RECALL_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: MEMORY_RECALL_CAPABILITY,
  description: 'Search and recall scoped long-term memories via core.memory_recall',
  defaultTier: DEFAULT_TOOL_CAPABILITY_TIER,
})

const MEMORY_SAVE_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: MEMORY_SAVE_CAPABILITY,
  description: 'Persist scoped long-term memories via core.memory_save',
  defaultTier: DEFAULT_TOOL_CAPABILITY_TIER,
})

const SPILL_READ_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: SPILL_READ_CAPABILITY,
  description: 'Read paginated UTF-8 slices from spilled tool output files via core.spill_read',
  defaultTier: DEFAULT_TOOL_CAPABILITY_TIER,
})

const EXEC_CAPABILITY_SPEC: PermissionsCapabilitySpec = Object.freeze({
  id: EXEC_CAPABILITY,
  description: 'Execute sandboxed OS commands via opt-in core.exec (shell=false, admin approval)',
  defaultTier: ADMIN_TOOL_CAPABILITY_TIER,
})

const MEMORY_TOOL_CAPABILITY_SPECS: readonly PermissionsCapabilitySpec[] = Object.freeze([
  MEMORY_RECALL_CAPABILITY_SPEC,
  MEMORY_SAVE_CAPABILITY_SPEC,
])

/**
 * Zod v4 configuration schema for the `@elysia-ai/plugin-tools-core` plugin.
 */
export const ToolsCoreConfigSchema = z
  .object({
    /** Optional default IANA time zone used by `core.get_time` when omitted by callers. */
    defaultTimezone: z
      .string()
      .trim()
      .min(MIN_CONFIG_STRING_LENGTH)
      .max(MAX_TIMEZONE_LENGTH)
      .refine(isValidTimeZone, INVALID_TIMEZONE_ERROR_MESSAGE)
      .optional()
      .meta({
        title: '默认时区 (IANA)',
        description: '未指定时区时默认使用，例如 Asia/Shanghai',
        placeholder: 'Asia/Shanghai',
        group: 'general',
      }),
    /** Configuration governing the read-only `core.web_fetch` tool. */
    webFetch: z
      .object({
        /** Whether to register `core.web_fetch` on `ctx.agent` (defaults to `true`). */
        enabled: z.boolean().default(true).meta({
          title: '启用网页抓取工具 (core.web_fetch)',
          description: '允许读取公开网页并提取正文摘要，仅允许访问公网地址',
        }),
        /** Hard ceiling on bytes streamed per HTTP response (defaults to 256 KiB). */
        maxBytes: z
          .number()
          .int()
          .min(MIN_RESPONSE_BYTES)
          .max(MAX_RESPONSE_BYTES_LIMIT)
          .default(DEFAULT_WEB_FETCH_MAX_BYTES)
          .meta({
            title: '响应体最大字节数',
            unit: 'bytes',
            visibleWhen: { field: 'webFetch.enabled', op: 'eq', value: true },
          }),
        /** Maximum rendered summary characters returned to the model (defaults to 16,000). */
        maxChars: z
          .number()
          .int()
          .min(MIN_SUMMARY_CHARS)
          .max(MAX_SUMMARY_CHARS_LIMIT)
          .default(DEFAULT_WEB_FETCH_MAX_CHARS)
          .meta({
            title: '返回摘要最大字符数',
            visibleWhen: { field: 'webFetch.enabled', op: 'eq', value: true },
          }),
        /** Default per-request timeout in milliseconds (defaults to 15,000ms). */
        timeoutMs: z
          .number()
          .int()
          .min(MIN_FETCH_TIMEOUT_MS)
          .max(MAX_FETCH_TIMEOUT_MS)
          .default(DEFAULT_WEB_FETCH_TIMEOUT_MS)
          .meta({
            title: '抓取超时时长',
            unit: 'ms',
            visibleWhen: { field: 'webFetch.enabled', op: 'eq', value: true },
          }),
        /** Maximum redirect hops followed with per-hop SSRF re-validation (defaults to 5). */
        maxRedirects: z
          .number()
          .int()
          .min(MIN_REDIRECT_HOPS)
          .max(MAX_REDIRECT_HOPS_LIMIT)
          .default(DEFAULT_WEB_FETCH_MAX_REDIRECTS)
          .meta({
            title: '最大重定向跳数',
            description: '每次跳转都会重新检查目标是否为公网地址',
            advanced: true,
            visibleWhen: { field: 'webFetch.enabled', op: 'eq', value: true },
          }),
        /** Optional custom `User-Agent` header sent on outbound GET requests. */
        userAgent: z
          .string()
          .trim()
          .min(MIN_CONFIG_STRING_LENGTH)
          .max(MAX_USER_AGENT_LENGTH)
          .optional()
          .meta({
            title: '自定义 User-Agent',
            advanced: true,
            visibleWhen: { field: 'webFetch.enabled', op: 'eq', value: true },
          }),
      })
      .strict()
      .meta({
        title: '网页抓取 (webFetch)',
        group: 'webFetch',
      })
      .prefault({}),
    /** Configuration governing `core.memory_recall` and `core.memory_save` tools. */
    memory: z
      .object({
        /** Whether to register memory recall/save tools when `ctx.agent.memory` exists (defaults to `true`). */
        enabled: z.boolean().default(true).meta({
          title: '启用长期记忆工具',
          description: '已安装记忆插件时，允许 AI 主动读取和保存长期记忆',
        }),
      })
      .strict()
      .meta({
        title: '记忆读写工具',
        group: 'general',
      })
      .prefault({}),
    /** Configuration governing the read-only `core.spill_read` tool. */
    spillRead: z
      .object({
        /** Whether to register `core.spill_read` when `ctx.agent.spills` exists (defaults to `true`). */
        enabled: z.boolean().default(true).meta({
          title: '启用超长输出分页读取 (core.spill_read)',
          description: '当工具返回内容过长被保存到文件时，允许 AI 分页读取',
        }),
        /** Default byte page size per `core.spill_read` call (defaults to `8192`). */
        defaultMaxBytes: z
          .number()
          .int()
          .min(MIN_SPILL_READ_BYTES)
          .max(MAX_SPILL_READ_BYTES)
          .default(DEFAULT_SPILL_READ_BYTES)
          .meta({
            title: '默认分页字节数',
            unit: 'bytes',
            advanced: true,
            visibleWhen: { field: 'spillRead.enabled', op: 'eq', value: true },
          }),
        /** Hard maximum byte page size per `core.spill_read` call (defaults to `65536`). */
        maxBytesLimit: z
          .number()
          .int()
          .min(MIN_SPILL_READ_BYTES)
          .max(MAX_SPILL_READ_BYTES)
          .default(MAX_SPILL_READ_BYTES)
          .meta({
            title: '单页最大字节上限',
            unit: 'bytes',
            advanced: true,
            visibleWhen: { field: 'spillRead.enabled', op: 'eq', value: true },
          }),
      })
      .strict()
      .meta({
        title: '超长输出分页读取 (spillRead)',
        group: 'spillRead',
      })
      .prefault({}),
    /** Configuration governing the opt-in sandboxed `core.exec` tool (disabled by default). */
    exec: z
      .object({
        /** Whether to register `core.exec` on `ctx.agent` (defaults to `false`). */
        enabled: z.boolean().default(false).meta({
          title: '启用沙箱命令执行 (core.exec)',
          description:
            '高风险功能，默认关闭；开启后每次执行仍需管理员确认，且不通过 shell 解析命令',
          badge: 'experimental',
        }),
        /** Per-call execution timeout in milliseconds (defaults to 30,000ms). */
        timeoutMs: z
          .number()
          .int()
          .min(MIN_EXEC_TIMEOUT_MS)
          .max(MAX_EXEC_TIMEOUT_MS)
          .default(DEFAULT_EXEC_TIMEOUT_MS)
          .meta({
            title: '命令执行超时',
            unit: 'ms',
            visibleWhen: { field: 'exec.enabled', op: 'eq', value: true },
          }),
        /** Per-stream stdout/stderr capture ceiling in UTF-8 bytes (defaults to 65,536). */
        maxOutputBytes: z
          .number()
          .int()
          .min(MIN_EXEC_MAX_OUTPUT_BYTES)
          .max(MAX_EXEC_MAX_OUTPUT_BYTES)
          .default(DEFAULT_EXEC_MAX_OUTPUT_BYTES)
          .meta({
            title: '单流输出捕获上限',
            unit: 'bytes',
            visibleWhen: { field: 'exec.enabled', op: 'eq', value: true },
          }),
      })
      .strict()
      .meta({
        title: '沙箱命令执行 (exec)',
        group: 'exec',
      })
      .prefault({}),
  })
  .strict()
  .meta({
    title: '核心基础安全工具集配置',
    uiGroups: [
      { id: 'general', title: '通用与记忆工具' },
      {
        id: 'webFetch',
        title: '网页抓取',
        description: '只允许访问公网地址，可限制抓取大小与超时',
      },
      {
        id: 'spillRead',
        title: '超长输出分页',
        collapsed: true,
      },
      {
        id: 'exec',
        title: '命令沙箱执行（高危）',
        description: '默认关闭，仅在受控场景下开启',
        collapsed: true,
      },
    ],
  })
  .prefault({})

/** Validated configuration type inferred from {@link ToolsCoreConfigSchema}. */
export type ToolsCoreConfig = z.infer<typeof ToolsCoreConfigSchema>

/** Standard Cordis config schema export alias for loader introspection. */
export const Config = ToolsCoreConfigSchema

/**
 * Optional runtime dependency overrides accepted by {@link createToolsCorePlugin}
 * for deterministic integration testing or custom network/clock/storage wiring.
 */
export interface ToolsCoreRuntimeOptions {
  /** Injectable wall-clock function for `core.get_time`. */
  readonly now?: () => number
  /** Injectable HTTP fetch function for `core.web_fetch`. */
  readonly fetchFn?: WebFetchFn
  /** Injectable DNS resolver for `core.web_fetch` SSRF checks. */
  readonly dnsLookup?: DnsLookupFn
  /** Injectable anti-injection boundary nonce generator for `core.web_fetch`. */
  readonly createBoundaryNonce?: () => string
  /** Injectable runtime metrics reader for `core.runtime_status`. */
  readonly readProcessMetrics?: () => RuntimeProcessMetrics
  /** Injectable memory service facade overriding `ctx.agent.memory`. */
  readonly memoryService?: MemoryToolServiceFacade
  /** Injectable authoritative session scope resolver overriding `ctx.agent.getSession`. */
  readonly resolveSessionScope?: MemorySessionScopeResolver
  /** Injectable spill store facade overriding `ctx.agent.spills`. */
  readonly spillStore?: SpillReadStoreFacade
}

interface AgentSessionLookupFacade {
  getSession(sessionId: string): Promise<AgentSessionRecord | null>
}

function isNonNullObject(candidate: unknown): candidate is object {
  return typeof candidate === 'object' && candidate !== null
}

function createAgentSessionScopeResolver(agent: unknown): MemorySessionScopeResolver | undefined {
  if (
    !isNonNullObject(agent) ||
    typeof (agent as Partial<AgentSessionLookupFacade>).getSession !== 'function'
  ) {
    return undefined
  }
  const sessionLookup = agent as AgentSessionLookupFacade
  return async (sessionId: string): Promise<MemoryToolSessionScope | null> => {
    const session = await sessionLookup.getSession(sessionId)
    if (session === null) return null
    const isDirect = session.conversationKey.startsWith(DIRECT_CONVERSATION_KEY_PREFIX)
    return Object.freeze({
      scene: isDirect ? MemoryScene.DIRECT : MemoryScene.GROUP,
      platform: session.platform,
      guildId: null,
      channelId: session.channelId,
      ownerUserId: session.ownerUserId,
    })
  }
}

function isMemoryToolServiceFacade(candidate: unknown): candidate is MemoryToolServiceFacade {
  return (
    isNonNullObject(candidate) &&
    typeof (candidate as MemoryToolServiceFacade).recall === 'function' &&
    typeof (candidate as MemoryToolServiceFacade).upsert === 'function'
  )
}

function isSpillReadStoreFacade(candidate: unknown): candidate is SpillReadStoreFacade {
  return (
    isNonNullObject(candidate) &&
    typeof (candidate as SpillReadStoreFacade).readSlice === 'function'
  )
}

function isPermissionsCapabilityRegistrar(
  candidate: unknown,
): candidate is PermissionsCapabilityRegistrar {
  return (
    isNonNullObject(candidate) &&
    typeof (candidate as Partial<PermissionsCapabilityRegistrar>).registerCapability === 'function'
  )
}

function readAgentFacade<TFacade>(
  agent: unknown,
  propertyKey: string,
  isFacade: (candidate: unknown) => candidate is TFacade,
): TFacade | null {
  if (!isNonNullObject(agent) || !(propertyKey in agent)) {
    return null
  }
  try {
    const candidate = (agent as Record<string, unknown>)[propertyKey]
    return isFacade(candidate) ? candidate : null
  } catch {
    return null
  }
}

function* registerToolCapabilitiesGenerator(
  registrar: PermissionsCapabilityRegistrar,
  specs: readonly PermissionsCapabilitySpec[],
): Generator<Disposable, void, void> {
  for (const spec of specs) {
    yield registrar.registerCapability(spec)
  }
}

function applyPermissionsCapabilitiesAddon(
  permCtx: Context,
  specs: readonly PermissionsCapabilitySpec[],
): void {
  const candidate: unknown = permCtx.get(PERMISSIONS_SERVICE_KEY, true)
  if (!isPermissionsCapabilityRegistrar(candidate)) return
  orderedEffect(
    permCtx,
    () => registerToolCapabilitiesGenerator(candidate, specs),
    TOOLS_CORE_CAPABILITIES_EFFECT_LABEL,
  )
}

function createPermissionsCapabilitiesAddon(
  specs: readonly PermissionsCapabilitySpec[],
): PluginDefinition {
  return definePlugin({
    name: TOOLS_CORE_PERMISSIONS_ADDON_NAME,
    inject: [PERMISSIONS_SERVICE_KEY] as const,
    apply(permCtx: Context): void {
      applyPermissionsCapabilitiesAddon(permCtx, specs)
    },
  })
}

function registerMemoryToolsOnContext(
  ownerCtx: Context,
  memoryService: MemoryToolServiceFacade,
  runtimeOptions?: ToolsCoreRuntimeOptions,
): Disposable {
  const resolveSessionScope =
    runtimeOptions?.resolveSessionScope ?? createAgentSessionScopeResolver(ownerCtx.agent)
  const disposeRecall = ownerCtx.agent.registerTool(
    createMemoryRecallTool({
      memoryService,
      resolveSessionScope,
    }),
  )
  const disposeSave = ownerCtx.agent.registerTool(
    createMemorySaveTool({ memoryService, resolveSessionScope }),
  )
  return () => {
    disposeSave()
    disposeRecall()
  }
}

function createMemoryAddonPlugin(
  parentCtx: Context,
  runtimeOptions?: ToolsCoreRuntimeOptions,
): PluginDefinition {
  return definePlugin({
    name: TOOLS_CORE_MEMORY_ADDON_NAME,
    inject: [AGENT_SERVICE_KEY, MEMORY_SERVICE_KEY] as const,
    apply(subCtx: Context): void {
      const attachedMemory = readAgentFacade(
        subCtx.agent,
        MEMORY_SERVICE_KEY,
        isMemoryToolServiceFacade,
      )
      if (attachedMemory === null) return
      // Register through parent `tools-core` context so ToolRegistry's reserved `core.*` check
      // preserves Red Line 5, while binding disposal to `subCtx.effect` for plugin-memory unloads.
      subCtx.effect(
        () => registerMemoryToolsOnContext(parentCtx, attachedMemory, runtimeOptions),
        TOOLS_CORE_MEMORY_TOOLS_EFFECT_LABEL,
      )
      subCtx.plugin(createPermissionsCapabilitiesAddon(MEMORY_TOOL_CAPABILITY_SPECS))
    },
  })
}

function resolveDirectMemoryFacade(
  ctx: Context,
  runtimeOptions?: ToolsCoreRuntimeOptions,
): MemoryToolServiceFacade | null {
  if (runtimeOptions?.memoryService !== undefined) {
    return runtimeOptions.memoryService
  }
  // Only bypass the Cordis addon when no `memory` service is registered and a facade is
  // embedded directly on `ctx.agent` (e.g. isolated mock agents in unit tests).
  if (ctx.get(MEMORY_SERVICE_KEY, true) !== undefined) {
    return null
  }
  return readAgentFacade(ctx.agent, MEMORY_SERVICE_KEY, isMemoryToolServiceFacade)
}

function registerOptionalMemoryTools(
  ctx: Context,
  config: ToolsCoreConfig,
  runtimeOptions?: ToolsCoreRuntimeOptions,
): readonly PermissionsCapabilitySpec[] {
  if (!config.memory.enabled) return []
  const directMemory = resolveDirectMemoryFacade(ctx, runtimeOptions)
  if (directMemory !== null) {
    registerMemoryToolsOnContext(ctx, directMemory, runtimeOptions)
    return MEMORY_TOOL_CAPABILITY_SPECS
  }

  // Always bind Cordis-managed `memory` services via child addon so both mount orders
  // (`memory -> tools-core` and `tools-core -> memory`) cleanly unregister on unmount
  // and rebind to the fresh instance on remount.
  ctx.plugin(createMemoryAddonPlugin(ctx, runtimeOptions))
  return []
}

function registerOptionalSpillTool(
  ctx: Context,
  config: ToolsCoreConfig,
  runtimeOptions?: ToolsCoreRuntimeOptions,
): readonly PermissionsCapabilitySpec[] {
  if (!config.spillRead.enabled) return []
  const spillStore =
    runtimeOptions?.spillStore ??
    readAgentFacade(ctx.agent, SPILLS_PROPERTY_KEY, isSpillReadStoreFacade)
  if (spillStore === null) return []

  ctx.agent.registerTool(
    createSpillReadTool({
      spillStore,
      defaultMaxBytes: config.spillRead.defaultMaxBytes,
      maxBytesLimit: config.spillRead.maxBytesLimit,
    }),
  )
  return [SPILL_READ_CAPABILITY_SPEC]
}

function registerCoreTools(
  ctx: Context,
  config: ToolsCoreConfig,
  runtimeOptions?: ToolsCoreRuntimeOptions,
): readonly PermissionsCapabilitySpec[] {
  const capabilitySpecs: PermissionsCapabilitySpec[] = [GET_TIME_CAPABILITY_SPEC]
  ctx.agent.registerTool(
    createGetTimeTool({
      defaultTimezone: config.defaultTimezone,
      now: runtimeOptions?.now,
    }),
  )

  if (config.webFetch.enabled) {
    ctx.agent.registerTool(
      createWebFetchTool({
        maxBytes: config.webFetch.maxBytes,
        maxChars: config.webFetch.maxChars,
        timeoutMs: config.webFetch.timeoutMs,
        maxRedirects: config.webFetch.maxRedirects,
        userAgent: config.webFetch.userAgent,
        fetchFn: runtimeOptions?.fetchFn,
        dnsLookup: runtimeOptions?.dnsLookup,
        createBoundaryNonce: runtimeOptions?.createBoundaryNonce,
      }),
    )
    capabilitySpecs.push(WEB_FETCH_CAPABILITY_SPEC)
  }

  ctx.agent.registerTool(
    createRuntimeStatusTool({
      listTools: (filter) => ctx.agent.listTools(filter),
      readProcessMetrics: runtimeOptions?.readProcessMetrics,
    }),
  )
  capabilitySpecs.push(RUNTIME_STATUS_CAPABILITY_SPEC)

  capabilitySpecs.push(
    ...registerOptionalMemoryTools(ctx, config, runtimeOptions),
    ...registerOptionalSpillTool(ctx, config, runtimeOptions),
  )
  if (config.exec.enabled) {
    ctx.agent.registerTool(
      createExecTool({
        timeoutMs: config.exec.timeoutMs,
        maxOutputBytes: config.exec.maxOutputBytes,
      }),
    )
    capabilitySpecs.push(EXEC_CAPABILITY_SPEC)
  }
  return Object.freeze(capabilitySpecs)
}

/**
 * Build the `@elysia-ai/plugin-tools-core` Cordis plugin definition declaring `inject: ['agent']`
 * and registering `core.get_time`, `core.web_fetch`, `core.runtime_status`, plus
 * `core.memory_recall`, `core.memory_save`, and `core.spill_read` when backed by `ctx.agent`
 * (automatically scoped to the plugin's `ctx.effect` lifecycle).
 *
 * When the optional `permissions` service is active (mounted before, after, or remounted),
 * an isolated child plugin registers every enabled tool's capability point at `member` tier
 * and automatically unregisters all capabilities on plugin or service disposal.
 *
 * @param runtimeOptions - Optional injectable clock, DNS, fetch, metrics, memory, and spill hooks.
 * @returns Strongly typed {@link PluginDefinition} for `@elysia-ai/plugin-tools-core`.
 */
export function createToolsCorePlugin(
  runtimeOptions?: ToolsCoreRuntimeOptions,
): PluginDefinition<ToolsCoreConfig> {
  return definePlugin({
    name: TOOLS_CORE_PLUGIN_NAME,
    inject: [AGENT_SERVICE_KEY] as const,
    Config: ToolsCoreConfigSchema,

    apply(ctx: Context, config: ToolsCoreConfig): void {
      const capabilitySpecs = registerCoreTools(ctx, config, runtimeOptions)
      ctx.plugin(createPermissionsCapabilitiesAddon(capabilitySpecs))
    },
  })
}

/** Default production `@elysia-ai/plugin-tools-core` plugin instance. */
export const toolsCorePlugin: PluginDefinition<ToolsCoreConfig> = createToolsCorePlugin()

export default toolsCorePlugin

export {
  createExecTool,
  DEFAULT_EXEC_MAX_OUTPUT_BYTES,
  DEFAULT_EXEC_TIMEOUT_MS,
  EXEC_CAPABILITY,
  EXEC_TOOL_NAME,
  type ExecToolInput,
  ExecToolInputSchema,
  type ExecToolOptions,
  MAX_EXEC_MAX_OUTPUT_BYTES,
  MAX_EXEC_TIMEOUT_MS,
  MIN_EXEC_MAX_OUTPUT_BYTES,
  MIN_EXEC_TIMEOUT_MS,
} from './exec.ts'
export {
  createMemoryRecallTool,
  createMemorySaveTool,
  MAX_MEMORY_RECALL_ITEMS,
  MAX_MEMORY_RECALL_TOKENS,
  MEMORY_RECALL_CAPABILITY,
  MEMORY_RECALL_TOOL_NAME,
  MEMORY_SAVE_CAPABILITY,
  MEMORY_SAVE_TOOL_NAME,
  type MemoryRecallInput,
  MemoryRecallInputSchema,
  type MemoryRecallToolOptions,
  type MemoryRecallToolOutput,
  type MemorySaveInput,
  MemorySaveInputSchema,
  type MemorySaveToolOptions,
  type MemorySessionScopeResolver,
  type MemoryToolServiceFacade,
  type MemoryToolSessionScope,
  MIN_MEMORY_RECALL_ITEMS,
  MIN_MEMORY_RECALL_TOKENS,
  ToolMemoryNamespace,
} from './memory.ts'
export {
  createSpillReadTool,
  SPILL_READ_CAPABILITY,
  SPILL_READ_TOOL_NAME,
  type SpillReadInput,
  SpillReadInputSchema,
  type SpillReadStoreFacade,
  type SpillReadToolOptions,
} from './spill-read.ts'
export {
  buildRuntimeStatusSnapshot,
  createRuntimeStatusTool,
  RUNTIME_STATUS_CAPABILITY,
  RUNTIME_STATUS_TOOL_NAME,
  type RuntimeMemorySummaryMib,
  type RuntimeProcessMetrics,
  type RuntimeStatusInput,
  RuntimeStatusInputSchema,
  type RuntimeStatusSnapshot,
  type RuntimeStatusToolOptions,
  readDefaultProcessMetrics,
} from './status.ts'
export {
  createGetTimeTool,
  type FormattedTimeSnapshot,
  formatTimeSnapshot,
  GET_TIME_CAPABILITY,
  GET_TIME_TOOL_NAME,
  type GetTimeInput,
  GetTimeInputSchema,
  type GetTimeToolOptions,
  isValidTimeZone,
  MAX_TIMEZONE_LENGTH,
} from './time.ts'
export {
  createWebFetchTool,
  DEFAULT_WEB_FETCH_MAX_BYTES,
  DEFAULT_WEB_FETCH_MAX_CHARS,
  DEFAULT_WEB_FETCH_MAX_REDIRECTS,
  DEFAULT_WEB_FETCH_TIMEOUT_MS,
  type DnsLookupFn,
  isBlockedHostname,
  isPrivateOrReservedIp,
  MAX_FETCH_TIMEOUT_MS,
  MAX_REDIRECT_HOPS_LIMIT,
  MAX_RESPONSE_BYTES_LIMIT,
  MAX_SUMMARY_CHARS_LIMIT,
  MAX_USER_AGENT_LENGTH,
  MIN_FETCH_TIMEOUT_MS,
  MIN_REDIRECT_HOPS,
  MIN_RESPONSE_BYTES,
  MIN_SUMMARY_CHARS,
  type ResolvedAddress,
  type TargetValidationResult,
  type UntrustedWebContentParams,
  validateFetchTargetUrl,
  WEB_FETCH_CAPABILITY,
  WEB_FETCH_TOOL_NAME,
  WebFetchErrorCode,
  type WebFetchFn,
  type WebFetchInput,
  WebFetchInputSchema,
  type WebFetchToolOptions,
  wrapUntrustedWebContent,
} from './web-fetch.ts'
