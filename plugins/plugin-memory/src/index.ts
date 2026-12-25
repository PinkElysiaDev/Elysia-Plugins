/**
 * Public entrypoint for `@elysia-ai/plugin-memory` (L6 four-dimensional long-term memory plugin).
 *
 * Exposes `MemoryPluginService` (`ctx.memory`), `createMemoryPlugin`, `MemoryService`,
 * `MemoryExtractor`, `DreamConsolidator`, `plugin:memory` migrations (`memory__entries` and
 * `memory__extraction_cursors`), and re-exports shared memory SPI types from `@elysia-ai/agent`.
 */

import { MemoryPluginConfigSchema, MemoryPluginService } from './plugin.ts'

export {
  createDreamConsolidator,
  DEFAULT_COLD_PRUNE_AGE_MS,
  DEFAULT_COLD_PRUNE_CONFIDENCE,
  DEFAULT_DEDUPE_SIMILARITY_THRESHOLD,
  DEFAULT_DREAM_TRIGGER_COUNT,
  DEFAULT_MAX_ENTRIES_PER_NAMESPACE,
  type DreamClusterResolverFn,
  type DreamConfig,
  DreamConfigSchema,
  type DreamConsolidationReport,
  DreamConsolidator,
  type DreamConsolidatorOptions,
  type DreamRunOptions,
  type NamespaceDreamReport,
  normalizeRelativeDates,
  type RelativeDateNormalizationResult,
} from './dream.ts'
export {
  createDbBackedCursorStore,
  createEventBackedCursorStore,
  createLlmMemoryExtractor,
  createMemoryExtractor,
  type DbBackedCursorStoreOptions,
  DEFAULT_EXTRACTION_COALESCE_MS,
  DEFAULT_EXTRACTION_DRAIN_TIMEOUT_MS,
  DEFAULT_EXTRACTION_MAX_OUTPUT_TOKENS,
  DEFAULT_EXTRACTION_MIN_CONFIDENCE,
  DEFAULT_MAX_CACHED_CURSOR_SESSIONS,
  DEFAULT_MAX_CANDIDATES_PER_BATCH,
  DEFAULT_MAX_GROUP_CHATTER_CONFIDENCE,
  type EventBackedCursorStoreOptions,
  EXTRACTOR_CLOSED_ERROR_CODE,
  type ExtractedMemoryCandidate,
  type ExtractionConfig,
  ExtractionConfigSchema,
  type ExtractionCursorStore,
  type ExtractionLogger,
  ExtractionRejectionReason,
  type ExtractionRunResult,
  type ExtractionSessionContext,
  MEMORY_EXTRACTION_CURSOR_EVENT_TYPE,
  type MemoryCandidateExtractorFn,
  type MemoryCandidateExtractorInput,
  MemoryExtractor,
  type MemoryExtractorOptions,
  type RejectedMemoryCandidate,
  routeExtractedCandidates,
  type SessionEventReader,
} from './extraction.ts'
export {
  asMemoryDb,
  buildMemoryDdlStatements,
  buildMemoryVisibilityBackfillStatements,
  MEMORY_INIT_MIGRATION,
  MEMORY_INIT_MIGRATION_VERSION,
  MEMORY_MIGRATION_SCOPE,
  MEMORY_MIGRATIONS,
  MEMORY_PLUGIN_SHORT_NAME,
  MEMORY_TABLE_NAMES,
  MEMORY_VISIBILITY_BACKFILL_MIGRATION,
  MEMORY_VISIBILITY_BACKFILL_MIGRATION_VERSION,
  type MemoryDatabaseSchema,
  type MemoryEntriesTable,
  type MemoryExtractionCursorsTable,
} from './migrations.ts'
export {
  createMemoryPlugin,
  MEMORY_PACKAGE_NAME,
  MEMORY_SERVICE_KEY,
  type MemoryPluginConfig,
  type MemoryPluginConfigInput,
  MemoryPluginConfigSchema,
  type MemoryPluginRuntimeOptions,
  MemoryPluginService,
  type WebuiMemoryExplorerSeam,
} from './plugin.ts'
export { createMemoryService, MemoryService, type MemoryServiceOptions } from './service.ts'

/** Standard Cordis config schema export alias for loader introspection. */
export const Config = MemoryPluginConfigSchema

export default MemoryPluginService
