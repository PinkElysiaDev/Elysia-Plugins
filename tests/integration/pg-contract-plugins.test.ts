/**
 * Dual-database contract suite verifying all 3 official general-plugin tables
 * (`memory__entries`, `memory__extraction_cursors`, `tts__channels`) across
 * SQLite 3.45+ and live PostgreSQL 16+ (when `ELYSIA_TEST_PG_URL` is set).
 */

import { randomBytes } from 'node:crypto'
import {
  assertPostgresCompatibleSql,
  createPostgresConnection,
  createSqliteConnection,
  type DatabaseSchema,
  DbDialect,
  encodeJsonbParameter,
  MemoryNamespaceType,
  MigrationRunner,
  type PluginMigrationDefinition,
  type PostgresConnectionHandle,
  SQLITE_MEMORY_PATH,
  type SqliteConnectionHandle,
  stripSqlCommentsAndLiterals,
} from '@elysia-ai/database'
import {
  asMemoryDb,
  buildMemoryDdlStatements,
  buildMemoryVisibilityBackfillStatements,
  MEMORY_MIGRATIONS,
  MEMORY_PLUGIN_SHORT_NAME,
  MEMORY_TABLE_NAMES,
} from '@elysia-ai/plugin-memory'
import {
  asTtsDb,
  buildTtsDdlStatements,
  TTS_MIGRATIONS,
  TTS_PLUGIN_SHORT_NAME,
  TTS_TABLE_NAMES,
  TtsAudioFormat,
  TtsChannelKind,
} from '@elysia-ai/plugin-tts'
import type { Kysely } from 'kysely'
import { sql } from 'kysely'
import { afterEach, describe, expect, it } from 'vitest'

const EXPECTED_GENERAL_PLUGIN_TABLE_COUNT = 3
const FIXED_TIMESTAMP_MS = 1_765_173_600_123
const SCHEMA_RANDOM_BYTES = 6
const TTS_SECRET_PLACEHOLDER = `${'$'}{secret:tts.main}`
const REFERENCES_PATTERN = /\bREFERENCES\s+(?:"([^"]+)"|([a-zA-Z_][a-zA-Z0-9_]*))/gi

const GENERAL_PLUGIN_SUITES: ReadonlyArray<{
  readonly shortName: string
  readonly tableNames: readonly string[]
  readonly migrations: readonly PluginMigrationDefinition[]
  readonly buildDdl: (dialect: DbDialect) => readonly string[]
}> = [
  {
    shortName: MEMORY_PLUGIN_SHORT_NAME,
    tableNames: MEMORY_TABLE_NAMES,
    migrations: MEMORY_MIGRATIONS,
    buildDdl: (dialect) => [
      ...buildMemoryDdlStatements(dialect),
      ...buildMemoryVisibilityBackfillStatements(dialect),
    ],
  },
  {
    shortName: TTS_PLUGIN_SHORT_NAME,
    tableNames: TTS_TABLE_NAMES,
    migrations: TTS_MIGRATIONS,
    buildDdl: buildTtsDdlStatements,
  },
]

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  while (cleanups.length > 0) {
    const cleanup = cleanups.pop()
    await cleanup?.()
  }
})

async function exerciseGeneralPluginTables(db: Kysely<DatabaseSchema>): Promise<void> {
  const memDb = asMemoryDb(db)
  await memDb
    .insertInto('memory__entries')
    .values({
      id: 'mem-contract-1',
      namespace_type: MemoryNamespaceType.USER,
      namespace_id: 'u-contract-1',
      category: 'preference',
      title: 'Tea Preference',
      content: 'Prefers oolong tea',
      visibility: 'public',
      confidence: 0.9,
      source_session_id: 'sess-contract-1',
      last_recalled_at: FIXED_TIMESTAMP_MS,
      created_at: FIXED_TIMESTAMP_MS,
      updated_at: FIXED_TIMESTAMP_MS,
    })
    .execute()

  await memDb
    .insertInto('memory__extraction_cursors')
    .values({
      session_id: 'sess-contract-1',
      last_extracted_seq: 42,
      updated_at: FIXED_TIMESTAMP_MS,
    })
    .execute()

  const memRow = await memDb
    .selectFrom('memory__entries')
    .selectAll()
    .where('id', '=', 'mem-contract-1')
    .executeTakeFirstOrThrow()
  expect(memRow.title).toBe('Tea Preference')
  expect(memRow.visibility).toBe('public')
  expect(Number(memRow.created_at)).toBe(FIXED_TIMESTAMP_MS)

  const cursorRow = await memDb
    .selectFrom('memory__extraction_cursors')
    .selectAll()
    .where('session_id', '=', 'sess-contract-1')
    .executeTakeFirstOrThrow()
  expect(Number(cursorRow.last_extracted_seq)).toBe(42)

  const ttsDb = asTtsDb(db)
  await ttsDb
    .insertInto('tts__channels')
    .values({
      id: 'tts-contract-1',
      name: 'Main OpenAI Voice',
      kind: TtsChannelKind.OPENAI_SPEECH,
      endpoint: 'https://api.openai.com/v1/audio/speech',
      format: TtsAudioFormat.WAV,
      enabled: 1,
      config_json: encodeJsonbParameter({ apiKey: TTS_SECRET_PLACEHOLDER }),
      revision: 1,
      created_at: FIXED_TIMESTAMP_MS,
      updated_at: FIXED_TIMESTAMP_MS,
    })
    .execute()

  const ttsRow = await ttsDb
    .selectFrom('tts__channels')
    .selectAll()
    .where('id', '=', 'tts-contract-1')
    .executeTakeFirstOrThrow()
  expect(ttsRow.name).toBe('Main OpenAI Voice')
  expect(Number(ttsRow.revision)).toBe(1)
}

describe('Elysia-Plugins Dual-Database Contract (memory + tts)', () => {
  it('validates PG16 DDL compatibility and zero cross-domain foreign keys across all 3 plugin tables', () => {
    const allTables = GENERAL_PLUGIN_SUITES.flatMap((suite) => suite.tableNames)
    expect(allTables).toHaveLength(EXPECTED_GENERAL_PLUGIN_TABLE_COUNT)

    for (const suite of GENERAL_PLUGIN_SUITES) {
      const statements = suite.buildDdl(DbDialect.POSTGRES)
      expect(statements.length).toBeGreaterThan(0)
      for (const stmt of statements) {
        assertPostgresCompatibleSql(stmt)
        const stripped = stripSqlCommentsAndLiterals(stmt)
        const refs = [...stripped.matchAll(REFERENCES_PATTERN)]
        expect(refs).toHaveLength(0)
      }
    }
  })

  it('migrates and round-trips all 3 general-plugin tables cleanly on SQLite', async () => {
    const conn: SqliteConnectionHandle = createSqliteConnection({ filename: SQLITE_MEMORY_PATH })
    cleanups.push(async () => {
      await conn.close()
    })

    const runner = new MigrationRunner({
      db: conn.kysely,
      dialect: DbDialect.SQLITE,
      sqliteDb: conn.raw,
    })
    for (const suite of GENERAL_PLUGIN_SUITES) {
      runner.registerPluginMigrations(suite.shortName, suite.migrations)
    }
    const first = await runner.migrateToLatest()
    expect(first.reduce((sum, report) => sum + report.applied.length, 0)).toBeGreaterThanOrEqual(3)

    const second = await runner.migrateToLatest()
    expect(second.every((report) => report.applied.length === 0)).toBe(true)

    await exerciseGeneralPluginTables(conn.kysely)
  })

  const livePgUrl = process.env.ELYSIA_TEST_PG_URL
  const liveIt = livePgUrl ? it : it.skip

  liveIt(
    'executes full 3-table general-plugin migrations and CRUD on live PostgreSQL 16',
    async () => {
      const schemaName = `elysia_plugins_${randomBytes(SCHEMA_RANDOM_BYTES).toString('hex')}`
      const conn: PostgresConnectionHandle = createPostgresConnection({
        connectionString: livePgUrl as string,
        max: 2,
      })
      cleanups.push(async () => {
        await sql
          .raw(`DROP SCHEMA IF EXISTS "${schemaName}" CASCADE`)
          .execute(conn.kysely)
          .catch(() => {})
        await conn.destroy()
      })

      await sql.raw(`CREATE SCHEMA "${schemaName}"`).execute(conn.kysely)
      await sql.raw(`SET search_path TO "${schemaName}"`).execute(conn.kysely)

      const runner = new MigrationRunner({
        db: conn.kysely,
        dialect: DbDialect.POSTGRES,
      })
      for (const suite of GENERAL_PLUGIN_SUITES) {
        runner.registerPluginMigrations(suite.shortName, suite.migrations)
      }
      await runner.migrateToLatest()
      const rerun = await runner.migrateToLatest()
      expect(rerun.every((report) => report.applied.length === 0)).toBe(true)

      await exerciseGeneralPluginTables(conn.kysely)
    },
  )
})
