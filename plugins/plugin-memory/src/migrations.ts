/**
 * Isolated Kysely schema and dual-dialect forward-only migrations (`scope = 'plugin:memory'`)
 * owning `memory__entries` and `memory__extraction_cursors` for `@elysia-ai/plugin-memory`.
 */

import {
  type DatabaseSchema,
  DbDialect,
  type MemoryNamespaceType,
  type PluginMigrationContext,
  type PluginMigrationDefinition,
} from '@elysia-ai/database'
import type { Kysely } from 'kysely'

/** Plugin short name forming `plugin:memory` migration scope and `memory__*` table prefix. */
export const MEMORY_PLUGIN_SHORT_NAME = 'memory' as const

/** Canonical plugin migration version creating `memory__entries` and `memory__extraction_cursors`. */
export const MEMORY_INIT_MIGRATION_VERSION = '0001_init_memory' as const

/** Canonical plugin migration scope recorded in `schema_migrations.scope`. */
export const MEMORY_MIGRATION_SCOPE = `plugin:${MEMORY_PLUGIN_SHORT_NAME}` as const

/** Canonical plugin table names owned exclusively by `@elysia-ai/plugin-memory`. */
export const MEMORY_TABLE_NAMES = Object.freeze([
  'memory__entries',
  'memory__extraction_cursors',
] as const)

const MEMORY_INIT_MIGRATION_NAME =
  'Initialize memory__entries and memory__extraction_cursors tables'

/** Strongly typed Kysely row definition for `memory__entries`. */
export interface MemoryEntriesTable {
  id: string
  namespace_type: MemoryNamespaceType
  namespace_id: string
  category: string
  title: string
  content: string
  confidence: number
  source_session_id: string | null
  last_recalled_at: number | null
  created_at: number
  updated_at: number
}

/** Strongly typed Kysely row definition for `memory__extraction_cursors`. */
export interface MemoryExtractionCursorsTable {
  session_id: string
  last_extracted_seq: number
  updated_at: number
}

/** Strongly typed Kysely schema covering the two tables owned by `@elysia-ai/plugin-memory`. */
export interface MemoryDatabaseSchema {
  memory__entries: MemoryEntriesTable
  memory__extraction_cursors: MemoryExtractionCursorsTable
}

interface DialectSqlTypes {
  readonly bigInt: string
  readonly double: string
}

const DIALECT_SQL_TYPES: Readonly<Record<DbDialect, DialectSqlTypes>> = {
  [DbDialect.SQLITE]: { bigInt: 'INTEGER', double: 'REAL' },
  [DbDialect.POSTGRES]: { bigInt: 'BIGINT', double: 'DOUBLE PRECISION' },
}

/**
 * Build ordered dual-dialect DDL statements creating `memory__entries`,
 * `memory__extraction_cursors`, and their indexes with zero cross-domain foreign keys.
 *
 * @param dialect - Target SQL storage dialect (`sqlite` or `postgres`).
 * @returns Ordered DDL statements ready for {@link PluginMigrationContext.executeSql}.
 */
export function buildMemoryDdlStatements(dialect: DbDialect): readonly string[] {
  const types = DIALECT_SQL_TYPES[dialect]
  return [
    `CREATE TABLE IF NOT EXISTS memory__entries (
      id                TEXT PRIMARY KEY,
      namespace_type    TEXT NOT NULL CHECK (namespace_type IN ('global', 'guild', 'channel', 'user')),
      namespace_id      TEXT NOT NULL,
      category          TEXT NOT NULL CHECK (category IN ('fact', 'preference', 'rule', 'summary', 'episode')),
      title             TEXT NOT NULL,
      content           TEXT NOT NULL,
      confidence        ${types.double} NOT NULL DEFAULT 0.8,
      source_session_id TEXT,
      last_recalled_at  ${types.bigInt},
      created_at        ${types.bigInt} NOT NULL,
      updated_at        ${types.bigInt} NOT NULL
    )`,
    `CREATE INDEX IF NOT EXISTS idx_memory__entries_ns
      ON memory__entries(namespace_type, namespace_id, category)`,
    `CREATE INDEX IF NOT EXISTS idx_memory__entries_updated
      ON memory__entries(namespace_type, namespace_id, updated_at DESC)`,
    `CREATE TABLE IF NOT EXISTS memory__extraction_cursors (
      session_id         TEXT PRIMARY KEY,
      last_extracted_seq ${types.bigInt} NOT NULL,
      updated_at         ${types.bigInt} NOT NULL
    )`,
  ]
}

const CANONICAL_MEMORY_CHECKSUM_SOURCE = buildMemoryDdlStatements(DbDialect.SQLITE).join(';\n')

/** Initial forward-only plugin migration (`0001_init_memory`) registered under `plugin:memory`. */
export const MEMORY_INIT_MIGRATION: PluginMigrationDefinition = {
  version: MEMORY_INIT_MIGRATION_VERSION,
  name: MEMORY_INIT_MIGRATION_NAME,
  checksumSource: CANONICAL_MEMORY_CHECKSUM_SOURCE,
  async up(context: PluginMigrationContext): Promise<void> {
    const statements = buildMemoryDdlStatements(context.dialect)
    for (const statement of statements) {
      await context.executeSql(statement)
    }
  },
}

/** Authoritative ordered migration list registered via `ctx.db.registerPluginMigrations('memory', ...)`. */
export const MEMORY_MIGRATIONS: readonly PluginMigrationDefinition[] = [MEMORY_INIT_MIGRATION]

/**
 * Narrow a core {@link Kysely} handle to the plugin-owned {@link MemoryDatabaseSchema}.
 *
 * @param db - Active Kysely handle from `ctx.db.kysely` or `ctx.db.transaction(...)`.
 * @returns Typed Kysely instance targeting `memory__entries` and `memory__extraction_cursors`.
 */
export function asMemoryDb(db: Kysely<DatabaseSchema>): Kysely<MemoryDatabaseSchema> {
  return db as unknown as Kysely<MemoryDatabaseSchema>
}
