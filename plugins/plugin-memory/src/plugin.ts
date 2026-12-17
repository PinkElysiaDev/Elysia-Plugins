/**
 * Official L6 Cordis service plugin (`MemoryPluginService` / `ctx.memory`) for `@elysia-ai/plugin-memory`.
 *
 * Strong dependency is strictly `['db']`. Runs `plugin:memory` migrations (`memory__entries` and
 * `memory__extraction_cursors`), attaches `MemoryService` / `MemoryExtractor` / `DreamConsolidator`
 * to optional `ctx.agent` via `attachMemoryProvider()`, listens to `agent/turn-end` &
 * `identity/users-merged`, runs periodic Dream sweeps, and registers read-only Data Explorer tables
 * on optional `ctx.webui`.
 */

import {
  AgentEventName,
  type AgentServiceApi,
  type AgentSessionRecord,
  type AgentTurnEndEvent,
  DreamConfigSchema,
  ExtractionConfigSchema,
  type ExtractionSessionContext,
  formatScopedNamespaceId,
  type LlmServiceApi,
  type MemoryCandidateExtractorFn,
  type MemoryNamespaceCoordinate,
  MemoryScene,
  MemoryServiceConfigSchema,
  TurnPhase,
} from '@elysia-ai/agent'
import { MemoryNamespaceType } from '@elysia-ai/database'
import {
  type Context,
  type Disposable,
  definePlugin,
  ElysiaError,
  ErrorDomain,
  type IdentityUsersMergedEvent,
  isPlainRecord,
  type PluginDefinition,
  Service,
} from '@elysia-ai/kernel'
import { z } from 'zod'
import { createDreamConsolidator, type DreamConsolidator } from './dream.ts'
import {
  createDbBackedCursorStore,
  createLlmMemoryExtractor,
  createMemoryExtractor,
  type MemoryExtractor,
} from './extraction.ts'
import {
  asMemoryDb,
  MEMORY_MIGRATIONS,
  MEMORY_PLUGIN_SHORT_NAME,
  MEMORY_TABLE_NAMES,
} from './migrations.ts'
import { createMemoryService, type MemoryService } from './service.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-memory`. */
export const MEMORY_PACKAGE_NAME = '@elysia-ai/plugin-memory' as const

/** Authoritative Cordis service key exposed on `ctx.memory`. */
export const MEMORY_SERVICE_KEY = 'memory' as const

const MEMORY_LOGGER_SCOPE = 'plugin-memory'
const MEMORY_EFFECT_LABEL = 'plugin-memory:service'
const AGENT_SERVICE_KEY = 'agent'
const IDENTITY_SERVICE_KEY = 'identity'
const LLM_SERVICE_KEY = 'llm'
const WEBUI_SERVICE_KEY = 'webui'
const DEFAULT_DREAM_SWEEP_INTERVAL_MS = 6 * 60 * 60 * 1_000
const MIN_MAINTENANCE_INTERVAL_MS = 10
const DEFAULT_SHUTDOWN_DRAIN_MS = 5_000
const DEFAULT_FALLBACK_MODEL_ID = 'anthropic/claude-sonnet-4-5'
const DIRECT_KEY_PREFIX = 'dm:'
const DIRECT_KEY_SEGMENT = ':dm:'
const GROUP_KEY_SEGMENT = ':group:'
const CLI_PLATFORM_NAME = 'cli'
const FUSION_TARGET_METADATA_KEY = 'fusionTarget'
const FUSION_SCOPE_METADATA_KEY = 'fusionScope'

/**
 * Synchronous Zod v4 configuration schema for `@elysia-ai/plugin-memory`.
 */
export const MemoryPluginConfigSchema = z
  .object({
    recall: MemoryServiceConfigSchema.prefault({}).meta({
      group: 'recall',
    }),
    extraction: ExtractionConfigSchema.prefault({}).meta({
      group: 'extraction',
    }),
    dream: DreamConfigSchema.prefault({}).meta({
      group: 'dream',
    }),
    dreamSweepIntervalMs: z
      .number()
      .int()
      .min(MIN_MAINTENANCE_INTERVAL_MS)
      .default(DEFAULT_DREAM_SWEEP_INTERVAL_MS)
      .meta({
        title: 'Dream 定时巡检周期',
        description: '后台定期扫描并归并重复长期记忆的时间间隔（默认 6 小时）',
        unit: 'ms',
        group: 'dream',
        advanced: true,
      }),
    shutdownDrainMs: z.number().int().min(0).default(DEFAULT_SHUTDOWN_DRAIN_MS).meta({
      title: '停机排空超时',
      description: '服务关闭时等待正在执行的记忆提取任务完成的最长毫秒数',
      unit: 'ms',
      group: 'dream',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: '四维长期记忆系统配置',
    description: '控制跨平台四维隔离记忆的召回预算、回合后提取与 Dream 定期归并策略',
    uiGroups: [
      { id: 'recall', title: '记忆召回', description: '单次对话召回条数与 Token 预算' },
      { id: 'extraction', title: '回合后自动提取', description: '防抖窗口与置信度信任边界' },
      {
        id: 'dream',
        title: 'Dream 归并剪枝',
        description: '周期性去重合并、容量封顶与冷清理',
        collapsed: true,
      },
    ],
  })
  .prefault({})

/** Resolved configuration inferred from {@link MemoryPluginConfigSchema}. */
export type MemoryPluginConfig = z.infer<typeof MemoryPluginConfigSchema>

/** Raw configuration input accepted by {@link MemoryPluginConfigSchema}. */
export type MemoryPluginConfigInput = z.input<typeof MemoryPluginConfigSchema>

/** Minimal structural WebUI seam softly probed for Data Explorer table & sidebar nav registration. */
export interface WebuiMemoryExplorerSeam {
  registerExplorerTable?(spec: {
    readonly table: string
    readonly defaultSortColumn: string
    readonly defaultSortDirection?: 'asc' | 'desc'
  }): Disposable
  registerNavPage?(spec: {
    readonly id: string
    readonly pluginId: string
    readonly title: string
    readonly icon?: string
    readonly order?: number
    readonly section?: 'workspace' | 'plugins' | 'system'
    readonly builtinRoute?: string
  }): Disposable
}

/** Optional runtime seams accepted by {@link MemoryPluginService} and {@link createMemoryPlugin}. */
export interface MemoryPluginRuntimeOptions {
  /** Custom candidate extractor callback overriding `ctx.llm.complete()`. */
  readonly memoryCandidateExtractor?: MemoryCandidateExtractorFn
  /** Optional periodic Dream sweep interval override in milliseconds. */
  readonly dreamSweepIntervalMs?: number
  /** Optional wall-clock override returning UTC epoch milliseconds. */
  readonly now?: () => number
}

declare module '@elysia-ai/kernel' {
  interface Context {
    /** Official four-dimensional long-term memory plugin service (`ctx.memory`). */
    memory: MemoryPluginService
  }
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : null
}

function extractGuildIdFromMetadata(
  metadata: Readonly<Record<string, unknown>> | undefined,
): string | null {
  if (!isPlainRecord(metadata)) return null
  const direct = readNonEmptyString(metadata.guildId)
  if (direct !== null) return direct
  const fusionTarget = metadata[FUSION_TARGET_METADATA_KEY]
  if (isPlainRecord(fusionTarget)) {
    const nested = readNonEmptyString(fusionTarget.guildId)
    if (nested !== null) return nested
  }
  const fusionScope = metadata[FUSION_SCOPE_METADATA_KEY]
  if (isPlainRecord(fusionScope)) {
    return readNonEmptyString(fusionScope.guildId)
  }
  return null
}

function resolveSessionMemoryScene(
  session: AgentSessionRecord,
  metadata: Readonly<Record<string, unknown>> | undefined,
  guildId: string | null,
): MemoryScene {
  if (isPlainRecord(metadata)) {
    const fusionTarget = metadata[FUSION_TARGET_METADATA_KEY]
    if (isPlainRecord(fusionTarget) && typeof fusionTarget.isDirect === 'boolean') {
      return fusionTarget.isDirect
        ? MemoryScene.DIRECT
        : guildId !== null
          ? MemoryScene.GROUP
          : MemoryScene.CHANNEL
    }
    if (metadata.scene === MemoryScene.DIRECT) return MemoryScene.DIRECT
    if (metadata.scene === MemoryScene.GROUP) return MemoryScene.GROUP
    if (metadata.scene === MemoryScene.CHANNEL) return MemoryScene.CHANNEL
  }
  if (
    session.conversationKey.startsWith(DIRECT_KEY_PREFIX) ||
    session.conversationKey.includes(DIRECT_KEY_SEGMENT) ||
    (session.platform === CLI_PLATFORM_NAME && session.ownerUserId !== null)
  ) {
    return MemoryScene.DIRECT
  }
  return session.conversationKey.includes(GROUP_KEY_SEGMENT) || guildId !== null
    ? MemoryScene.GROUP
    : MemoryScene.CHANNEL
}

function buildExtractionContextFromTurnEnd(
  session: AgentSessionRecord,
  event: AgentTurnEndEvent,
): ExtractionSessionContext {
  const guildId = extractGuildIdFromMetadata(event.metadata)
  const scene = resolveSessionMemoryScene(session, event.metadata, guildId)
  const userId =
    readNonEmptyString(event.principal?.userId) ?? readNonEmptyString(session.ownerUserId)
  return Object.freeze({
    sessionId: session.id,
    scene,
    platform: session.platform,
    guildId,
    channelId: session.channelId,
    userId,
    isAdminSession: event.principal?.isAdmin === true,
  })
}

function collectSessionNamespaces(
  context: ExtractionSessionContext,
): readonly MemoryNamespaceCoordinate[] {
  const namespaces: MemoryNamespaceCoordinate[] = []
  if (context.userId && context.userId.trim().length > 0) {
    namespaces.push({ type: MemoryNamespaceType.USER, id: context.userId.trim() })
  }
  if (context.scene === MemoryScene.DIRECT) return namespaces
  if (context.guildId && context.guildId.trim().length > 0) {
    namespaces.push({
      type: MemoryNamespaceType.GUILD,
      id: formatScopedNamespaceId(context.platform, context.guildId),
    })
  }
  if (context.channelId && context.channelId.trim().length > 0) {
    namespaces.push({
      type: MemoryNamespaceType.CHANNEL,
      id: formatScopedNamespaceId(context.platform, context.channelId),
    })
  }
  return namespaces
}

function isAgentAttachable(value: unknown): value is AgentServiceApi {
  return (
    value !== null &&
    typeof value === 'object' &&
    typeof (value as AgentServiceApi).attachMemoryProvider === 'function'
  )
}

function isWebuiExplorerSeam(value: unknown): value is WebuiMemoryExplorerSeam {
  return (
    value !== null &&
    typeof value === 'object' &&
    (typeof (value as WebuiMemoryExplorerSeam).registerExplorerTable === 'function' ||
      typeof (value as WebuiMemoryExplorerSeam).registerNavPage === 'function')
  )
}

/**
 * Authoritative L6 long-term memory service plugin mounted at `ctx.memory`.
 */
export class MemoryPluginService extends Service {
  /** Authoritative Cordis service key mounted at `ctx.memory`. */
  static readonly provide = MEMORY_SERVICE_KEY
  /** Strong Cordis dependency (`agent`, `llm`, and `webui` are soft-probed). */
  static readonly inject = ['db'] as const
  /** Synchronous Zod v4 plugin configuration schema. */
  static readonly Config = MemoryPluginConfigSchema

  private readonly serviceCtx: Context
  private readonly config: MemoryPluginConfig
  private readonly runtimeOptions: MemoryPluginRuntimeOptions
  private readonly now: () => number
  private readonly activeTasks = new Set<Promise<void>>()

  private memoryServiceInstance: MemoryService | null = null
  private extractorInstance: MemoryExtractor | null = null
  private dreamInstance: DreamConsolidator | null = null
  private detachFromAgent: Disposable | null = null
  private detachFromWebui: Disposable | null = null
  private isInitialized = false

  constructor(
    ctx: Context,
    rawConfig?: MemoryPluginConfigInput,
    runtimeOptions?: MemoryPluginRuntimeOptions,
  ) {
    super(ctx, MemoryPluginService.provide)
    this.serviceCtx = ctx
    this.config = MemoryPluginConfigSchema.parse(rawConfig ?? {})
    this.runtimeOptions = runtimeOptions ?? {}
    this.now = runtimeOptions?.now ?? Date.now
  }

  /** Four-dimensional `MemoryService` operating exclusively on `memory__entries`. */
  get service(): MemoryService {
    if (this.memoryServiceInstance === null) {
      throw new Error('MemoryPluginService has not been initialized yet')
    }
    return this.memoryServiceInstance
  }

  /** Background post-turn `MemoryExtractor` persisting cursors in `memory__extraction_cursors`. */
  get extractor(): MemoryExtractor {
    if (this.extractorInstance === null) {
      throw new Error('MemoryPluginService has not been initialized yet')
    }
    return this.extractorInstance
  }

  /** Periodic `DreamConsolidator` deduplicating and pruning `memory__entries`. */
  get dream(): DreamConsolidator {
    if (this.dreamInstance === null) {
      throw new Error('MemoryPluginService has not been initialized yet')
    }
    return this.dreamInstance
  }

  /**
   * Run `plugin:memory` migrations, instantiate subsystems, attach to optional `ctx.agent` and
   * `ctx.webui`, subscribe to `agent/turn-end` & `identity/users-merged`, and schedule Dream sweeps.
   */
  async [Service.init](): Promise<void> {
    await this.serviceCtx.effect(async () => {
      await this.serviceCtx.db.registerPluginMigrations(MEMORY_PLUGIN_SHORT_NAME, MEMORY_MIGRATIONS)
      const logger = this.serviceCtx.logger(MEMORY_LOGGER_SCOPE)

      const memoryService = createMemoryService({
        db: this.serviceCtx.db,
        config: this.config.recall,
        now: this.now,
      })
      const dreamConsolidator = createDreamConsolidator({
        db: this.serviceCtx.db,
        config: this.config.dream,
        now: this.now,
      })
      const extractor = this.createExtractorSubsystem(memoryService, logger)

      this.memoryServiceInstance = memoryService
      this.extractorInstance = extractor
      this.dreamInstance = dreamConsolidator
      this.isInitialized = true

      this.attachAgentIfAvailable()
      this.attachWebuiExplorerIfAvailable()

      const handledMergeEvents = new WeakSet<IdentityUsersMergedEvent>()
      const runDedupedMergeRebind = async (event: IdentityUsersMergedEvent): Promise<void> => {
        if (handledMergeEvents.has(event)) return
        handledMergeEvents.add(event)
        await this.handleIdentityUsersMerged(event, logger)
      }
      let detachDirectIdentityMerge: Disposable | null = null
      const bindDirectIdentityMerge = (identityCandidate: unknown): void => {
        detachDirectIdentityMerge?.()
        detachDirectIdentityMerge = null
        const seam = identityCandidate as
          | {
              onUsersMerged?(
                listener: (event: IdentityUsersMergedEvent) => Promise<void>,
                name?: string,
              ): Disposable
            }
          | undefined
        if (typeof seam?.onUsersMerged === 'function') {
          detachDirectIdentityMerge = seam.onUsersMerged(
            runDedupedMergeRebind,
            'plugin-memory:entries',
          )
        }
      }
      bindDirectIdentityMerge(this.serviceCtx.get(IDENTITY_SERVICE_KEY, true))

      const unsubscribeServiceEvents = this.serviceCtx.on(
        'internal/service',
        (serviceName, value) => {
          if (serviceName === AGENT_SERVICE_KEY) {
            this.handleAgentServiceChanged(value)
          } else if (serviceName === WEBUI_SERVICE_KEY) {
            this.handleWebuiServiceChanged(value)
          } else if (serviceName === IDENTITY_SERVICE_KEY) {
            bindDirectIdentityMerge(value)
          }
        },
      )

      const unsubscribeTurnEnd = this.serviceCtx.on(AgentEventName.TURN_END, (event) =>
        this.handleTurnEnd(event, logger),
      )
      const unsubscribeIdentityMerged = this.serviceCtx.on('identity/users-merged', (event) =>
        runDedupedMergeRebind(event),
      )

      const sweepIntervalMs = Math.max(
        MIN_MAINTENANCE_INTERVAL_MS,
        Math.trunc(this.runtimeOptions.dreamSweepIntervalMs ?? this.config.dreamSweepIntervalMs),
      )
      const stopDreamTimer = this.startDreamSweepTimer(sweepIntervalMs, dreamConsolidator, logger)

      logger.info({ tables: MEMORY_TABLE_NAMES }, 'memory plugin initialized')

      return async () => {
        this.isInitialized = false
        stopDreamTimer()
        detachDirectIdentityMerge?.()
        detachDirectIdentityMerge = null
        unsubscribeIdentityMerged()
        unsubscribeTurnEnd()
        unsubscribeServiceEvents()
        this.detachAgent()
        this.detachWebui()
        await extractor.abortAndDrain(this.config.shutdownDrainMs)
        await Promise.allSettled([...this.activeTasks])
        this.memoryServiceInstance = null
        this.extractorInstance = null
        this.dreamInstance = null
      }
    }, MEMORY_EFFECT_LABEL)
  }

  private createExtractorSubsystem(
    memoryService: MemoryService,
    logger: ReturnType<Context['logger']>,
  ): MemoryExtractor {
    const eventReader = {
      listEvents: async (
        sessionId: string,
        query?: { readonly afterSeq?: number; readonly limit?: number },
      ) => {
        const agent = this.serviceCtx.get(AGENT_SERVICE_KEY, true) as AgentServiceApi | undefined
        if (agent !== undefined && typeof agent.listEvents === 'function') {
          return agent.listEvents(sessionId, query)
        }
        return { items: [], nextCursor: null }
      },
    }

    const extractCandidates: MemoryCandidateExtractorFn =
      this.runtimeOptions.memoryCandidateExtractor ??
      ((input) => {
        const llm = this.serviceCtx.get(LLM_SERVICE_KEY, true) as LlmServiceApi | undefined
        if (llm === undefined || typeof llm.complete !== 'function') {
          return Promise.resolve([])
        }
        const agent = this.serviceCtx.get(AGENT_SERVICE_KEY, true) as AgentServiceApi | undefined
        const modelId = agent?.getDefaultModel?.() ?? DEFAULT_FALLBACK_MODEL_ID
        return createLlmMemoryExtractor(llm, modelId)(input)
      })

    return createMemoryExtractor({
      appender: eventReader,
      memoryService,
      extractCandidates,
      cursorStore: createDbBackedCursorStore(this.serviceCtx.db, { now: this.now }),
      config: this.config.extraction,
      logger,
    })
  }

  private attachAgentIfAvailable(): void {
    const agent = this.serviceCtx.get(AGENT_SERVICE_KEY, true)
    if (isAgentAttachable(agent)) {
      this.bindToAgent(agent)
    }
  }

  private handleAgentServiceChanged(value: unknown): void {
    if (!this.isInitialized) return
    if (isAgentAttachable(value)) {
      this.bindToAgent(value)
      return
    }
    this.detachAgent()
  }

  private bindToAgent(agent: AgentServiceApi): void {
    if (
      this.memoryServiceInstance === null ||
      this.extractorInstance === null ||
      this.dreamInstance === null ||
      typeof agent.attachMemoryProvider !== 'function'
    ) {
      return
    }
    this.detachAgent()
    this.detachFromAgent = agent.attachMemoryProvider({
      memory: this.memoryServiceInstance,
      extractor: this.extractorInstance,
      dream: this.dreamInstance,
    })
  }

  private detachAgent(): void {
    const detach = this.detachFromAgent
    this.detachFromAgent = null
    detach?.()
  }

  private attachWebuiExplorerIfAvailable(): void {
    const webui = this.serviceCtx.get(WEBUI_SERVICE_KEY, true)
    if (isWebuiExplorerSeam(webui)) {
      this.bindToWebui(webui)
    }
  }

  private handleWebuiServiceChanged(value: unknown): void {
    if (!this.isInitialized) return
    if (isWebuiExplorerSeam(value)) {
      this.bindToWebui(value)
      return
    }
    this.detachWebui()
  }

  private bindToWebui(webui: WebuiMemoryExplorerSeam): void {
    this.detachWebui()
    const disposables: Disposable[] = []
    if (typeof webui.registerExplorerTable === 'function') {
      disposables.push(
        webui.registerExplorerTable({
          table: 'memory__entries',
          defaultSortColumn: 'updated_at',
          defaultSortDirection: 'desc',
        }),
        webui.registerExplorerTable({
          table: 'memory__extraction_cursors',
          defaultSortColumn: 'updated_at',
          defaultSortDirection: 'desc',
        }),
      )
    }
    if (typeof webui.registerNavPage === 'function') {
      disposables.push(
        webui.registerNavPage({
          id: 'memory',
          pluginId: MEMORY_PACKAGE_NAME,
          title: '记忆浏览器',
          icon: 'brain',
          order: 40,
          section: 'workspace',
          builtinRoute: 'memory',
        }),
      )
    }
    this.detachFromWebui = () => {
      for (const dispose of disposables.splice(0).reverse()) {
        dispose()
      }
    }
  }

  private detachWebui(): void {
    const detach = this.detachFromWebui
    this.detachFromWebui = null
    detach?.()
  }

  private startDreamSweepTimer(
    intervalMs: number,
    dream: DreamConsolidator,
    logger: ReturnType<Context['logger']>,
  ): Disposable {
    let isStopped = false
    let isRunning = false
    const timer = setInterval(() => {
      if (isStopped || isRunning) return
      isRunning = true
      const task = dream
        .runDream()
        .then(() => undefined)
        .catch((error: unknown) => {
          logger.warn({ err: error }, 'scheduled dream consolidation sweep failed')
        })
        .finally(() => {
          isRunning = false
        })
      this.trackTask(task)
    }, intervalMs)
    timer.unref?.()
    return () => {
      if (isStopped) return
      isStopped = true
      clearInterval(timer)
    }
  }

  private trackTask(task: Promise<void>): void {
    const tracked = task.finally(() => {
      this.activeTasks.delete(tracked)
    })
    this.activeTasks.add(tracked)
  }

  private async handleTurnEnd(
    event: AgentTurnEndEvent,
    logger: ReturnType<Context['logger']>,
  ): Promise<void> {
    if (
      !this.isInitialized ||
      event.outcome.finalPhase !== TurnPhase.COMPLETED ||
      this.extractorInstance === null ||
      this.extractorInstance.isClosed ||
      this.dreamInstance === null
    ) {
      return
    }
    const agent = this.serviceCtx.get(AGENT_SERVICE_KEY, true) as AgentServiceApi | undefined
    if (agent === undefined || typeof agent.getSession !== 'function') return

    try {
      const session = await agent.getSession(event.sessionId)
      if (!session || session.parentSessionId !== null || this.extractorInstance.isClosed) {
        return
      }
      const extractionCtx = buildExtractionContextFromTurnEnd(session, event)
      this.extractorInstance.schedule(extractionCtx)
      for (const namespace of collectSessionNamespaces(extractionCtx)) {
        if (await this.dreamInstance.shouldTriggerForNamespace(namespace)) {
          await this.dreamInstance.runForNamespace(namespace)
        }
      }
    } catch (error: unknown) {
      logger.warn(
        { err: error, sessionId: event.sessionId, turnId: event.turnId },
        'post-turn memory extraction or dream trigger check failed',
      )
    }
  }

  private async handleIdentityUsersMerged(
    event: IdentityUsersMergedEvent,
    logger: ReturnType<Context['logger']>,
  ): Promise<void> {
    if (event.mergedPairs.length === 0) return
    if (!this.isInitialized) {
      throw new ElysiaError({
        code: 'MEMORY_NOT_INITIALIZED',
        domain: ErrorDomain.AGENT,
        message: 'MemoryPluginService is not initialized; cannot rebind merged user memories',
        httpStatus: 503,
        retryable: true,
      })
    }
    const nowMs = this.now()
    let migratedMemories = 0

    await this.serviceCtx.db.transaction(async (trx) => {
      const memoryTrx = asMemoryDb(trx)
      for (const pair of event.mergedPairs) {
        if (pair.fromUserId === pair.toUserId) continue
        const update = await memoryTrx
          .updateTable('memory__entries')
          .set({ namespace_id: pair.toUserId, updated_at: nowMs })
          .where('namespace_type', '=', MemoryNamespaceType.USER)
          .where('namespace_id', '=', pair.fromUserId)
          .executeTakeFirst()
        migratedMemories += Number(update.numUpdatedRows)
      }
    })

    if (migratedMemories > 0) {
      logger.info(
        {
          fromPlatform: event.fromPlatform,
          toPlatform: event.toPlatform,
          pairCount: event.mergedPairs.length,
          migratedMemories,
        },
        'rebound user memories after identity merge',
      )
    }
  }
}

/**
 * Factory creating a declarative Cordis {@link PluginDefinition} mounting {@link MemoryPluginService}
 * with optional runtime overrides (custom candidate extractor, sweep interval, clock).
 */
export function createMemoryPlugin(
  runtimeOptions?: MemoryPluginRuntimeOptions,
): PluginDefinition<MemoryPluginConfig> {
  return definePlugin({
    name: MEMORY_SERVICE_KEY,
    inject: MemoryPluginService.inject,
    Config: MemoryPluginConfigSchema,
    async apply(ctx: Context, config: MemoryPluginConfig): Promise<void> {
      class ConfiguredMemoryPluginService extends MemoryPluginService {
        constructor(serviceCtx: Context, serviceConfig: MemoryPluginConfig) {
          super(serviceCtx, serviceConfig, runtimeOptions)
        }
      }
      await ctx.plugin(ConfiguredMemoryPluginService, config)
    },
  })
}
