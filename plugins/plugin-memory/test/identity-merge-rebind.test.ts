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
})
