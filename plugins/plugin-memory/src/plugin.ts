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
const INTERNAL_SERVICE_EVENT = 'internal/service'
const IDENTITY_USERS_MERGED_EVENT = 'identity/users-merged'
const IDENTITY_MERGE_HOOK_NAME = 'plugin-memory:entries'
const MEMORY_ENTRIES_TABLE = 'memory__entries'
const MEMORY_EXTRACTION_CURSORS_TABLE = 'memory__extraction_cursors'
const EXPLORER_DEFAULT_SORT_COLUMN = 'updated_at'
const EXPLORER_DEFAULT_SORT_DIRECTION = 'desc' as const
const MEMORY_NAV_PAGE_ID = 'memory'
const MEMORY_NAV_PAGE_TITLE = '记忆浏览器'
const MEMORY_NAV_PAGE_ICON = 'brain'
const MEMORY_NAV_PAGE_ORDER = 40
const MEMORY_NAV_PAGE_SECTION = 'workspace' as const
const MEMORY_NAV_PAGE_ROUTE = 'memory'
const MEMORY_NOT_INITIALIZED_ERROR_CODE = 'MEMORY_NOT_INITIALIZED'
const MEMORY_NOT_INITIALIZED_ERROR_MESSAGE = 'MemoryPluginService has not been initialized yet'
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503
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
        title: '定期整理巡检间隔',
        description: '后台自动扫描并合并重复记忆的时间间隔，默认 6 小时',
        unit: 'ms',
        group: 'dream',
        advanced: true,
      }),
    shutdownDrainMs: z.number().int().min(0).default(DEFAULT_SHUTDOWN_DRAIN_MS).meta({
      title: '服务关闭等待超时',
      description: '服务关闭时等待正在进行的记忆提取完成的最长时间',
      unit: 'ms',
      group: 'dream',
      advanced: true,
    }),
  })
  .strict()
  .meta({
    title: '四维长期记忆系统配置',
    uiGroups: [
      { id: 'recall', title: '记忆召回' },
      { id: 'extraction', title: '回合后自动提取' },
      {
        id: 'dream',
        title: '定期整理与合并记忆',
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

interface IdentityMergeHookSeam {
  onUsersMerged(
    listener: (event: IdentityUsersMergedEvent) => Promise<void>,
    name?: string,
  ): Disposable
}

function readNonEmptyString(value: unknown): string | null {
  return typeof value === 'string' && value.trim().length > 0 ? value.trim() : null
}

function extractGuildIdFromMetadata(
  metadata: Readonly<Record<string, unknown>> | undefined,
): string | null {
  if (!isPlainRecord(metadata)) return null
  const directGuildId = readNonEmptyString(metadata.guildId)
  if (directGuildId !== null) return directGuildId
  const fusionTarget = metadata[FUSION_TARGET_METADATA_KEY]
  if (isPlainRecord(fusionTarget)) {
    const targetGuildId = readNonEmptyString(fusionTarget.guildId)
    if (targetGuildId !== null) return targetGuildId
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
      if (fusionTarget.isDirect) return MemoryScene.DIRECT
      return guildId !== null ? MemoryScene.GROUP : MemoryScene.CHANNEL
    }
    if (
      metadata.scene === MemoryScene.DIRECT ||
      metadata.scene === MemoryScene.GROUP ||
      metadata.scene === MemoryScene.CHANNEL
    ) {
      return metadata.scene
    }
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
    turnId: event.turnId,
    isAdminSession: event.principal?.isAdmin === true,
  })
}

function collectSessionNamespaces(
  context: ExtractionSessionContext,
): readonly MemoryNamespaceCoordinate[] {
  const namespaces: MemoryNamespaceCoordinate[] = []
  const userId = readNonEmptyString(context.userId)
  if (userId !== null) {
    namespaces.push({ type: MemoryNamespaceType.USER, id: userId })
  }
  if (context.scene === MemoryScene.DIRECT) return namespaces
  const guildId = readNonEmptyString(context.guildId)
  if (guildId !== null) {
    namespaces.push({
      type: MemoryNamespaceType.GUILD,
      id: formatScopedNamespaceId(context.platform, guildId),
    })
  }
  const channelId = readNonEmptyString(context.channelId)
  if (channelId !== null) {
    namespaces.push({
      type: MemoryNamespaceType.CHANNEL,
      id: formatScopedNamespaceId(context.platform, channelId),
    })
  }
  return namespaces
}

type AttachableAgentService = AgentServiceApi & {
  readonly attachMemoryProvider: NonNullable<AgentServiceApi['attachMemoryProvider']>
}

function isAgentAttachable(candidate: unknown): candidate is AttachableAgentService {
  return (
    candidate !== null &&
    typeof candidate === 'object' &&
    typeof (candidate as AgentServiceApi).attachMemoryProvider === 'function'
  )
}

function isWebuiExplorerSeam(candidate: unknown): candidate is WebuiMemoryExplorerSeam {
  return (
    candidate !== null &&
    typeof candidate === 'object' &&
    (typeof (candidate as WebuiMemoryExplorerSeam).registerExplorerTable === 'function' ||
      typeof (candidate as WebuiMemoryExplorerSeam).registerNavPage === 'function')
  )
}

function isIdentityMergeHookSeam(candidate: unknown): candidate is IdentityMergeHookSeam {
  return (
    candidate !== null &&
    typeof candidate === 'object' &&
    typeof (candidate as IdentityMergeHookSeam).onUsersMerged === 'function'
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
  private readonly inFlightDreamNamespaces = new Set<string>()
  private readonly handledMergeEvents = new WeakSet<IdentityUsersMergedEvent>()

  private memoryServiceInstance: MemoryService | null = null
  private extractorInstance: MemoryExtractor | null = null
  private dreamInstance: DreamConsolidator | null = null
  private detachFromAgent: Disposable | null = null
  private detachFromWebui: Disposable | null = null
  private detachFromIdentity: Disposable | null = null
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
    return this.requireInitializedSubsystem(this.memoryServiceInstance)
  }

  /** Background post-turn `MemoryExtractor` persisting cursors in `memory__extraction_cursors`. */
  get extractor(): MemoryExtractor {
    return this.requireInitializedSubsystem(this.extractorInstance)
  }

  /** Periodic `DreamConsolidator` deduplicating and pruning `memory__entries`. */
  get dream(): DreamConsolidator {
    return this.requireInitializedSubsystem(this.dreamInstance)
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
      this.bindIdentityMergeHook(this.serviceCtx.get(IDENTITY_SERVICE_KEY, true), logger)

      const unsubscribeServiceEvents = this.serviceCtx.on(
        INTERNAL_SERVICE_EVENT,
        (serviceName, serviceCandidate) => {
          if (serviceName === AGENT_SERVICE_KEY) {
            this.handleAgentServiceChanged(serviceCandidate)
          } else if (serviceName === WEBUI_SERVICE_KEY) {
            this.handleWebuiServiceChanged(serviceCandidate)
          } else if (serviceName === IDENTITY_SERVICE_KEY) {
            this.handleIdentityServiceChanged(serviceCandidate, logger)
          }
        },
      )

      const unsubscribeTurnEnd = this.serviceCtx.on(AgentEventName.TURN_END, (event) =>
        this.handleTurnEnd(event, logger),
      )
      const unsubscribeIdentityMerged = this.serviceCtx.on(IDENTITY_USERS_MERGED_EVENT, (event) =>
        this.runDedupedIdentityMerge(event, logger),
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
        this.detachIdentity()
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

  private requireInitializedSubsystem<TSubsystem>(instance: TSubsystem | null): TSubsystem {
    if (instance === null) {
      throw new Error(MEMORY_NOT_INITIALIZED_ERROR_MESSAGE)
    }
    return instance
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

  private handleAgentServiceChanged(serviceCandidate: unknown): void {
    if (!this.isInitialized) return
    if (isAgentAttachable(serviceCandidate)) {
      this.bindToAgent(serviceCandidate)
      return
    }
    this.detachAgent()
  }

  private bindToAgent(agent: AttachableAgentService): void {
    if (
      this.memoryServiceInstance === null ||
      this.extractorInstance === null ||
      this.dreamInstance === null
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

  private handleWebuiServiceChanged(serviceCandidate: unknown): void {
    if (!this.isInitialized) return
    if (isWebuiExplorerSeam(serviceCandidate)) {
      this.bindToWebui(serviceCandidate)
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
          table: MEMORY_ENTRIES_TABLE,
          defaultSortColumn: EXPLORER_DEFAULT_SORT_COLUMN,
          defaultSortDirection: EXPLORER_DEFAULT_SORT_DIRECTION,
        }),
        webui.registerExplorerTable({
          table: MEMORY_EXTRACTION_CURSORS_TABLE,
          defaultSortColumn: EXPLORER_DEFAULT_SORT_COLUMN,
          defaultSortDirection: EXPLORER_DEFAULT_SORT_DIRECTION,
        }),
      )
    }
    if (typeof webui.registerNavPage === 'function') {
      disposables.push(
        webui.registerNavPage({
          id: MEMORY_NAV_PAGE_ID,
          pluginId: MEMORY_PACKAGE_NAME,
          title: MEMORY_NAV_PAGE_TITLE,
          icon: MEMORY_NAV_PAGE_ICON,
          order: MEMORY_NAV_PAGE_ORDER,
          section: MEMORY_NAV_PAGE_SECTION,
          builtinRoute: MEMORY_NAV_PAGE_ROUTE,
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

  private handleIdentityServiceChanged(
    serviceCandidate: unknown,
    logger: ReturnType<Context['logger']>,
  ): void {
    if (!this.isInitialized) return
    this.bindIdentityMergeHook(serviceCandidate, logger)
  }

  private bindIdentityMergeHook(
    identityCandidate: unknown,
    logger: ReturnType<Context['logger']>,
  ): void {
    this.detachIdentity()
    if (!isIdentityMergeHookSeam(identityCandidate)) return
    this.detachFromIdentity = identityCandidate.onUsersMerged(
      (event) => this.runDedupedIdentityMerge(event, logger),
      IDENTITY_MERGE_HOOK_NAME,
    )
  }

  private detachIdentity(): void {
    const detach = this.detachFromIdentity
    this.detachFromIdentity = null
    detach?.()
  }

  private async runDedupedIdentityMerge(
    event: IdentityUsersMergedEvent,
    logger: ReturnType<Context['logger']>,
  ): Promise<void> {
    if (this.handledMergeEvents.has(event)) return
    this.handledMergeEvents.add(event)
    await this.handleIdentityUsersMerged(event, logger)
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
        .runDream(undefined, { force: true })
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

  private scheduleTurnEndDreamChecks(
    namespaces: readonly MemoryNamespaceCoordinate[],
    logger: ReturnType<Context['logger']>,
  ): void {
    const dream = this.dreamInstance
    if (dream === null) return
    for (const namespace of namespaces) {
      const namespaceKey = `${namespace.type}:${namespace.id}`
      if (this.inFlightDreamNamespaces.has(namespaceKey)) continue
      this.inFlightDreamNamespaces.add(namespaceKey)
      const task = (async () => {
        if (!this.isInitialized) return
        if (await dream.shouldTriggerForNamespace(namespace)) {
          await dream.runForNamespace(namespace)
        }
      })()
        .catch((error: unknown) => {
          logger.warn(
            { err: error, namespaceType: namespace.type, namespaceId: namespace.id },
            'post-turn dream consolidation check failed',
          )
        })
        .finally(() => {
          this.inFlightDreamNamespaces.delete(namespaceKey)
        })
      this.trackTask(task)
    }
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
      const extractionContext = buildExtractionContextFromTurnEnd(session, event)
      this.extractorInstance.schedule(extractionContext)
      this.scheduleTurnEndDreamChecks(collectSessionNamespaces(extractionContext), logger)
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
        code: MEMORY_NOT_INITIALIZED_ERROR_CODE,
        domain: ErrorDomain.AGENT,
        message: 'MemoryPluginService is not initialized; cannot rebind merged user memories',
        httpStatus: HTTP_STATUS_SERVICE_UNAVAILABLE,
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
          .updateTable(MEMORY_ENTRIES_TABLE)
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
