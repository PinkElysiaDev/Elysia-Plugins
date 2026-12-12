/**
 * Isolated Kysely schema, dual-dialect forward-only migrations (`scope = 'plugin:tts'`),
 * and `tts__channels` CRUD repository helpers for `@elysia-ai/plugin-tts`.
 */

import {
  type DatabaseSchema,
  type DatabaseService,
  DbDialect,
  type PluginMigrationContext,
  type PluginMigrationDefinition,
} from '@elysia-ai/database'
import type { Kysely } from 'kysely'
import {
  TTS_PLUGIN_SHORT_NAME,
  type TtsAudioFormat,
  type TtsChannelKind,
  type TtsChannelRecord,
} from './config.ts'

/** Canonical plugin migration version creating the `tts__channels` table. */
export const TTS_INIT_MIGRATION_VERSION = '0001_init_tts' as const

/** Canonical plugin migration scope recorded in `schema_migrations.scope`. */
export const TTS_MIGRATION_SCOPE = `plugin:${TTS_PLUGIN_SHORT_NAME}` as const

/** Canonical plugin table names owned exclusively by `@elysia-ai/plugin-tts`. */
export const TTS_TABLE_NAMES = Object.freeze(['tts__channels'] as const)

const TTS_INIT_MIGRATION_NAME = 'Initialize tts__channels table'
const EMPTY_JSON_OBJECT = '{}'
const INITIAL_CHANNEL_REVISION = 1

/**
 * Strongly typed Kysely row definition for `tts__channels`.
 */
export interface TtsChannelsTable {
  id: string
  name: string
  kind: TtsChannelKind
  endpoint: string
  format: TtsAudioFormat
  enabled: number
  config_json: string
  revision: number
  created_at: number
  updated_at: number
}

/**
 * Strongly typed Kysely schema covering the single table owned by `@elysia-ai/plugin-tts`.
 */
export interface TtsDatabaseSchema {
  tts__channels: TtsChannelsTable
}

interface DialectSqlTypes {
  readonly bigInt: string
}

const DIALECT_SQL_TYPES: Readonly<Record<DbDialect, DialectSqlTypes>> = {
  [DbDialect.SQLITE]: { bigInt: 'INTEGER' },
  [DbDialect.POSTGRES]: { bigInt: 'BIGINT' },
}

/**
 * Build ordered DDL statements creating `tts__channels` and its lookup index
 * for the requested SQL dialect (`sqlite` or `postgres`) with zero cross-domain foreign keys.
 *
 * @param dialect - Target SQL storage dialect.
 * @returns Ordered DDL statements ready for execution through {@link PluginMigrationContext}.
 */
export function buildTtsDdlStatements(dialect: DbDialect): readonly string[] {
  const types = DIALECT_SQL_TYPES[dialect]
  return [
    `CREATE TABLE IF NOT EXISTS tts__channels (
      id          TEXT PRIMARY KEY,
      name        TEXT NOT NULL,
      kind        TEXT NOT NULL CHECK (kind IN ('openai-speech', 'gpt-sovits', 'http-template', 'edge-tts')),
      endpoint    TEXT NOT NULL DEFAULT '',
      format      TEXT NOT NULL DEFAULT 'wav' CHECK (format IN ('mp3', 'wav', 'ogg')),
      enabled     INTEGER NOT NULL DEFAULT 1,
      config_json TEXT NOT NULL DEFAULT '${EMPTY_JSON_OBJECT}',
      revision    INTEGER NOT NULL DEFAULT ${String(INITIAL_CHANNEL_REVISION)},
      created_at  ${types.bigInt} NOT NULL,
      updated_at  ${types.bigInt} NOT NULL
    )`,
    `CREATE INDEX IF NOT EXISTS idx_tts__channels_enabled
      ON tts__channels(enabled, updated_at DESC)`,
  ]
}

const CANONICAL_TTS_CHECKSUM_SOURCE = buildTtsDdlStatements(DbDialect.SQLITE).join(';\n')

/**
 * Initial forward-only plugin migration (`0001_init_tts`) registered under `plugin:tts`.
 */
export const TTS_INIT_MIGRATION: PluginMigrationDefinition = {
  version: TTS_INIT_MIGRATION_VERSION,
  name: TTS_INIT_MIGRATION_NAME,
  checksumSource: CANONICAL_TTS_CHECKSUM_SOURCE,
  async up(context: PluginMigrationContext): Promise<void> {
    const statements = buildTtsDdlStatements(context.dialect)
    for (const statement of statements) {
      await context.executeSql(statement)
    }
  },
}

/**
 * Authoritative ordered migration list registered via `ctx.db.registerPluginMigrations('tts', ...)`.
 */
export const TTS_MIGRATIONS: readonly PluginMigrationDefinition[] = [TTS_INIT_MIGRATION]

/**
 * Narrow a core {@link Kysely} handle to the plugin-owned {@link TtsDatabaseSchema}.
 *
 * @param db - Active Kysely handle from `ctx.db.kysely` or `ctx.db.transaction(...)`.
 * @returns Typed Kysely instance targeting `tts__channels`.
 */
export function asTtsDb(db: Kysely<DatabaseSchema>): Kysely<TtsDatabaseSchema> {
  return db as unknown as Kysely<TtsDatabaseSchema>
}

/**
 * Convert a raw `tts__channels` database row into an immutable {@link TtsChannelRecord}.
 *
 * @param row - Database row selected from `tts__channels`.
 * @returns Frozen {@link TtsChannelRecord}.
 */
export function mapChannelRowToRecord(row: TtsChannelsTable): TtsChannelRecord {
  return Object.freeze({
    id: row.id,
    name: row.name,
    kind: row.kind,
    endpoint: row.endpoint,
    format: row.format,
    enabled: row.enabled !== 0,
    configJson: row.config_json,
    revision: row.revision,
    updatedAt: row.updated_at,
  })
}

/**
 * Persisted row fields required to insert a new `tts__channels` entry.
 */
export interface InsertTtsChannelRowInput {
  readonly id: string
  readonly name: string
  readonly kind: TtsChannelKind
  readonly endpoint: string
  readonly format: TtsAudioFormat
  readonly isEnabled: boolean
  readonly configJson: string
  readonly timestampMs: number
}

/**
 * Persisted row fields required to update an existing `tts__channels` entry.
 */
export interface UpdateTtsChannelRowInput {
  readonly id: string
  readonly name: string
  readonly kind: TtsChannelKind
  readonly endpoint: string
  readonly format: TtsAudioFormat
  readonly isEnabled: boolean
  readonly configJson: string
  readonly nextRevision: number
  readonly updatedAt: number
}

/**
 * Query all TTS channels ordered by enabled status descending and update timestamp descending.
 *
 * @param dbService - Active `ctx.db` service.
 * @returns Frozen list of persisted {@link TtsChannelRecord} entries.
 */
export async function listTtsChannelRows(
  dbService: DatabaseService,
): Promise<readonly TtsChannelRecord[]> {
  const rows = await asTtsDb(dbService.kysely)
    .selectFrom('tts__channels')
    .selectAll()
    .orderBy('enabled', 'desc')
    .orderBy('updated_at', 'desc')
    .orderBy('id', 'asc')
    .execute()
  return Object.freeze(rows.map(mapChannelRowToRecord))
}

/**
 * Find a single `tts__channels` row by its primary key.
 *
 * @param dbService - Active `ctx.db` service.
 * @param channelId - Channel primary key.
 * @returns Matching {@link TtsChannelRecord}, or `null` when absent.
 */
export async function findTtsChannelRow(
  dbService: DatabaseService,
  channelId: string,
): Promise<TtsChannelRecord | null> {
  const row = await asTtsDb(dbService.kysely)
    .selectFrom('tts__channels')
    .selectAll()
    .where('id', '=', channelId)
    .executeTakeFirst()
  return row === undefined ? null : mapChannelRowToRecord(row)
}

/**
 * Insert a new channel row into `tts__channels` inside a serialized write transaction.
 *
 * @param dbService - Active `ctx.db` service.
 * @param input - Validated, secret-safe channel fields.
 * @returns Inserted {@link TtsChannelRecord}.
 */
export async function insertTtsChannelRow(
  dbService: DatabaseService,
  input: InsertTtsChannelRowInput,
): Promise<TtsChannelRecord> {
  return dbService.transaction(async (rawTrx) => {
    const trx = asTtsDb(rawTrx)
    const row: TtsChannelsTable = {
      id: input.id,
      name: input.name,
      kind: input.kind,
      endpoint: input.endpoint,
      format: input.format,
      enabled: input.isEnabled ? 1 : 0,
      config_json: input.configJson,
      revision: INITIAL_CHANNEL_REVISION,
      created_at: input.timestampMs,
      updated_at: input.timestampMs,
    }
    await trx.insertInto('tts__channels').values(row).execute()
    return mapChannelRowToRecord(row)
  })
}

/**
 * Update an existing `tts__channels` row atomically with an incremented revision counter.
 *
 * @param dbService - Active `ctx.db` service.
 * @param input - Validated, secret-safe channel fields and incremented revision.
 * @returns Updated {@link TtsChannelRecord}, or `null` if the channel no longer exists.
 */
export async function updateTtsChannelRow(
  dbService: DatabaseService,
  input: UpdateTtsChannelRowInput,
): Promise<TtsChannelRecord | null> {
  return dbService.transaction(async (rawTrx) => {
    const trx = asTtsDb(rawTrx)
    const result = await trx
      .updateTable('tts__channels')
      .set({
        name: input.name,
        kind: input.kind,
        endpoint: input.endpoint,
        format: input.format,
        enabled: input.isEnabled ? 1 : 0,
        config_json: input.configJson,
        revision: input.nextRevision,
        updated_at: input.updatedAt,
      })
      .where('id', '=', input.id)
      .executeTakeFirst()
    if (Number(result.numUpdatedRows) === 0) return null

    const updated = await trx
      .selectFrom('tts__channels')
      .selectAll()
      .where('id', '=', input.id)
      .executeTakeFirst()
    return updated === undefined ? null : mapChannelRowToRecord(updated)
  })
}

/**
 * Delete a channel row from `tts__channels` by ID.
 *
 * @param dbService - Active `ctx.db` service.
 * @param channelId - Channel primary key to delete.
 * @returns `true` if a row was deleted, or `false` if not found.
 */
export async function deleteTtsChannelRow(
  dbService: DatabaseService,
  channelId: string,
): Promise<boolean> {
  return dbService.transaction(async (rawTrx) => {
    const result = await asTtsDb(rawTrx)
      .deleteFrom('tts__channels')
      .where('id', '=', channelId)
      .executeTakeFirst()
    return Number(result.numDeletedRows) > 0
  })
}
