import fs from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { DatabaseService, MemoryNamespaceType, SQLITE_MEMORY_PATH } from '@elysia-ai/database'
import {
  type Context,
  createKernel,
  ElysiaRootConfigSchema,
  LogLevel,
  RootChildGroup,
  Service,
  ShutdownReason,
} from '@elysia-ai/kernel'
import { IdentityServiceImpl } from '@elysia-ai/runtime'
import { describe, expect, it } from 'vitest'
import { createMemoryPlugin, type MemoryPluginService } from '../src/index.ts'

describe('plugin-memory identity merge rebind failure surfacing and retry (R4-N12)', () => {
  it('rebinds user memories cleanly on merge and remains idempotent when replayed via identity.rebindMergedUsers()', async () => {
    class InlineConfigService extends Service {
      static readonly provide = 'config' as const
      private readonly snapshot = Object.freeze({
        rev: 1,
        path: 'inline',
        data: ElysiaRootConfigSchema.parse({
          database: { dialect: 'sqlite', url: SQLITE_MEMORY_PATH },
        }),
      })
      constructor(ownerCtx: Context) {
        super(ownerCtx, 'config')
      }
      getSnapshot() {
        return this.snapshot
      }
    }

    const kernel = await createKernel({
      rootDir: process.cwd(),
      logLevel: LogLevel.ERROR,
      logDestination: { write() {} },
    })
    try {
      await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, InlineConfigService)
      await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, IdentityServiceImpl)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, createMemoryPlugin(), {})

      const identity = kernel.root.identity
      const memoryPlugin = kernel.root.get('memory', true) as MemoryPluginService
      const memory = memoryPlugin.service

      const oldUser = await identity.resolveOrCreateAccount({
        platform: 'bililive',
        platformUid: 'u-42',
      })
      const newUser = await identity.resolveOrCreateAccount({
        platform: 'bililive-open',
        platformUid: 'u-42',
      })

      await memory.upsert({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: oldUser.id,
        category: 'preference',
        title: 'Favorite tea',
        content: 'Prefers jasmine tea',
      })

      const migration = await identity.migratePlatformDomain({
        fromPlatform: 'bililive',
        toPlatform: 'bililive-open',
        shouldMigrateUid: () => true,
      })
      expect(migration.rebindFailures).toEqual([])

      const afterFirst = await memory.list({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: newUser.id,
        allowPrivate: true,
      })
      expect(afterFirst).toHaveLength(1)
      expect(afterFirst[0]?.title).toBe('Favorite tea')

      // Simulate an orphaned memory left on oldUser and replay idempotently via rebindMergedUsers.
      await memory.upsert({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: oldUser.id,
        category: 'fact',
        title: 'Timezone',
        content: 'Asia/Shanghai',
      })
      const retryOutcome = await identity.rebindMergedUsers({
        mergedPairs: migration.mergedPairs,
        fromPlatform: 'bililive',
        toPlatform: 'bililive-open',
      })
      expect(retryOutcome.rebindFailures).toEqual([])

      const afterRetry = await memory.list({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: newUser.id,
        allowPrivate: true,
      })
      expect(afterRetry.map((item) => item.title).sort()).toEqual(['Favorite tea', 'Timezone'])
    } finally {
      await kernel.shutdown({ reason: ShutdownReason.MANUAL })
    }
  })

  it('surfaces error when plugin-memory is uninitialized during merge and converges after restart via retryPendingRebinds (PL5-N1 / R4-N12)', async () => {
    const tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'elysia-mem-rebind-fail-'))
    const dbUrl = `file:${path.join(tempDir, 'memory-rebind.db').replace(/\\/g, '/')}`

    const mountStack = async () => {
      class InlineConfigService extends Service {
        static readonly provide = 'config' as const
        private readonly snapshot = Object.freeze({
          rev: 1,
          path: 'inline',
          data: ElysiaRootConfigSchema.parse({
            database: { dialect: 'sqlite', url: dbUrl },
          }),
        })
        constructor(ownerCtx: Context) {
          super(ownerCtx, 'config')
        }
        getSnapshot() {
          return this.snapshot
        }
      }

      const kernel = createKernel({
        rootDir: tempDir,
        logLevel: LogLevel.ERROR,
        logDestination: { write() {} },
      })
      await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, InlineConfigService)
      await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService, { baseDir: tempDir })
      await kernel.mountRootChild(RootChildGroup.BUSINESS, IdentityServiceImpl)
      await kernel.mountRootChild(RootChildGroup.BUSINESS, createMemoryPlugin(), {})
      return kernel
    }

    let newUserId: string
    const firstKernel = await mountStack()
    try {
      const identity = firstKernel.root.identity
      const memoryPlugin = firstKernel.root.get('memory', true) as MemoryPluginService

      const oldUser = await identity.resolveOrCreateAccount({
        platform: 'bililive',
        platformUid: 'u-uninit-99',
      })
      const newUser = await identity.resolveOrCreateAccount({
        platform: 'bililive-open',
        platformUid: 'u-uninit-99',
      })
      newUserId = newUser.id

      await memoryPlugin.service.upsert({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: oldUser.id,
        category: 'preference',
        title: 'Uninit recovery memory',
        content: 'Must survive failure and migrate after restart retry',
      })

      // Simulate plugin-memory becoming uninitialized during the merge callback window.
      ;(memoryPlugin as unknown as { isInitialized: boolean }).isInitialized = false

      await expect(
        (
          memoryPlugin as unknown as {
            handleIdentityUsersMerged: (event: unknown, logger: unknown) => Promise<void>
          }
        ).handleIdentityUsersMerged(
          {
            fromPlatform: 'bililive',
            toPlatform: 'bililive-open',
            mergedPairs: [
              { fromUserId: oldUser.id, toUserId: newUser.id, platformUid: 'u-uninit-99' },
            ],
            timestamp: Date.now(),
          },
          firstKernel.root.logger('test'),
        ),
      ).rejects.toMatchObject({
        code: 'MEMORY_NOT_INITIALIZED',
        retryable: true,
      })

      const migration = await identity.migratePlatformDomain({
        fromPlatform: 'bililive',
        toPlatform: 'bililive-open',
        shouldMigrateUid: () => true,
      })
      expect(migration.rebindFailures.length).toBeGreaterThanOrEqual(1)
      expect(migration.rebindFailures[0]?.errorMessage).toContain('not initialized')

      const pendingBeforeRestart = await identity.listPendingRebindFailures()
      expect(pendingBeforeRestart).toHaveLength(1)
    } finally {
      await firstKernel.shutdown({ reason: ShutdownReason.MANUAL })
    }

    // Boot a fresh kernel against the same SQLite DB and verify persistence + idempotent convergence.
    const secondKernel = await mountStack()
    try {
      const identity = secondKernel.root.identity
      const memoryPlugin = secondKernel.root.get('memory', true) as MemoryPluginService

      const persisted = await identity.listPendingRebindFailures()
      expect(persisted).toHaveLength(1)

      const retryResult = await identity.retryPendingRebinds()
      expect(retryResult.attemptedCount).toBe(1)
      expect(retryResult.resolvedIds).toHaveLength(1)
      expect(retryResult.remainingFailures).toHaveLength(0)

      const migratedMemories = await memoryPlugin.service.list({
        namespaceType: MemoryNamespaceType.USER,
        namespaceId: newUserId,
        allowPrivate: true,
      })
      expect(migratedMemories.map((m) => m.title)).toEqual(['Uninit recovery memory'])
    } finally {
      await secondKernel.shutdown({ reason: ShutdownReason.MANUAL })
      await fs.rm(tempDir, { recursive: true, force: true })
    }
  })
})
