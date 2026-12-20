import { startWorkerBootstrap, type WorkerRuntimeHandle } from '@elysia-ai/cli'
import { LogLevel, RootChildGroup } from '@elysia-ai/kernel'
import { createMemoryPlugin } from '@elysia-ai/plugin-memory'
import { createTempWorkspace, type TempWorkspace } from '@elysia-ai/test-utils'
import { expect, type Page, test } from '@playwright/test'

const CONFIG_FILENAME = 'elysia.config.json'
const LOOPBACK_HOST = '127.0.0.1'
const DEFAULT_CONFIG_PORT = 5140
const EPHEMERAL_PORT = 0
const ZERO_GRACE_MS = 0
const JSON_INDENT_SPACES = 2
const E2E_ADMIN_TOKEN = 'elysia-plugins-pw-memory-token-2026'
const INITIAL_SQLITE_URL = 'file:./data/e2e-memory.db'
const E2E_MOCK_MODEL_ID = 'e2e/mock-memory-model'
const SILENT_LOG_DESTINATION = {
  write(): void {},
}

interface ManagedServer {
  readonly baseUrl: string
  readonly runtime: WorkerRuntimeHandle
  readonly workspace: TempWorkspace
  stop(): Promise<void>
}

function buildConfigJson(): string {
  const doc = {
    schemaVersion: 1,
    runtime: {
      prefixes: ['/'],
      nicknames: ['Elysia'],
      defaultLocale: 'zh-CN',
      strictSecrets: false,
      log: { level: 'info', file: { enabled: false } },
    },
    database: { dialect: 'sqlite', url: INITIAL_SQLITE_URL },
    webui: {
      enabled: true,
      host: LOOPBACK_HOST,
      port: DEFAULT_CONFIG_PORT,
      auth: { mode: 'both', adminToken: E2E_ADMIN_TOKEN },
    },
    agent: { defaultModel: E2E_MOCK_MODEL_ID },
    entries: [],
  }
  return `${JSON.stringify(doc, null, JSON_INDENT_SPACES)}\n`
}

async function startServerWithMemory(): Promise<ManagedServer> {
  const workspace = await createTempWorkspace({
    prefix: 'elysia-pw-memory-',
    files: { [CONFIG_FILENAME]: buildConfigJson() },
  })
  const runtime = await startWorkerBootstrap({
    configPath: workspace.resolvePath(CONFIG_FILENAME),
    webuiPort: EPHEMERAL_PORT,
    isWebuiEnabled: true,
    isSafeMode: false,
    auditGraceMs: ZERO_GRACE_MS,
    logLevel: LogLevel.INFO,
    logDestination: SILENT_LOG_DESTINATION,
  })
  await runtime.kernel.mountRootChild(RootChildGroup.BUSINESS, createMemoryPlugin())
  const baseUrl = runtime.webui?.baseUrl
  if (!baseUrl) {
    await runtime.shutdown()
    await workspace.cleanup()
    throw new Error('Expected live WebuiServiceImpl baseUrl')
  }
  return {
    baseUrl,
    runtime,
    workspace,
    async stop(): Promise<void> {
      try {
        if (!runtime.kernel.isShuttingDown()) {
          await runtime.shutdown()
        }
      } finally {
        await workspace.cleanup()
      }
    },
  }
}

async function signInWorkbench(page: Page, baseUrl: string): Promise<void> {
  await page.goto(baseUrl, { waitUntil: 'domcontentloaded' })
  await page.getByLabel('引导令牌或 API Token').fill(E2E_ADMIN_TOKEN)
  await page.getByRole('button', { name: '登录控制台' }).click()
  await expect(page.getByTestId('ws-status-indicator')).toHaveAttribute('data-status', 'connected')
}

test.describe('Elysia-Plugins MemoryPage Playwright E2E', () => {
  let server: ManagedServer | null = null

  test.afterEach(async () => {
    if (server !== null) {
      await server.stop()
      server = null
    }
  })

  test('E2E-05: performs full 4-dimension MemoryPage CRUD, privacy filtering, and reload persistence', async ({
    page,
  }) => {
    server = await startServerWithMemory()
    await signInWorkbench(page, server.baseUrl)
    await page.getByRole('button', { name: '记忆浏览器' }).click()

    await page.getByTestId('memory-create-button').click()
    const editorDialog = page.getByTestId('memory-editor-dialog')
    await expect(editorDialog).toBeVisible()
    await editorDialog.getByLabel('记忆维度', { exact: true }).selectOption('user')
    await editorDialog.getByLabel('记忆命名空间 ID', { exact: true }).fill('u-e2e-42')
    await editorDialog.getByLabel('记忆分类', { exact: true }).selectOption('preference')
    await editorDialog.getByLabel('记忆可见性', { exact: true }).selectOption('private')
    await editorDialog.getByLabel('记忆标题', { exact: true }).fill('喜欢抹茶拿铁')
    await editorDialog.getByLabel('记忆正文', { exact: true }).fill('用户偏好无糖冰抹茶拿铁')
    await editorDialog.getByTestId('memory-save-button').click()

    await expect(page.getByText('喜欢抹茶拿铁')).toBeVisible()
    await expect(page.getByText('用户 · u-e2e-42')).toBeVisible()

    await page.getByLabel('包含私密记忆').uncheck()
    await expect(page.getByText('喜欢抹茶拿铁')).toHaveCount(0)
    await page.getByLabel('包含私密记忆').check()
    await expect(page.getByText('喜欢抹茶拿铁')).toBeVisible()

    await page.getByLabel('编辑记忆 喜欢抹茶拿铁').click()
    await page.getByLabel('记忆标题').fill('喜欢宇治抹茶')
    await page.getByTestId('memory-save-button').click()
    await expect(page.getByText('喜欢宇治抹茶')).toBeVisible()

    await page.reload({ waitUntil: 'domcontentloaded' })
    await expect(page.getByTestId('ws-status-indicator')).toHaveAttribute(
      'data-status',
      'connected',
    )
    await page.getByRole('button', { name: '记忆浏览器' }).click()
    await page.getByRole('tab', { name: '用户', exact: true }).click()
    await expect(page.getByText('喜欢宇治抹茶')).toBeVisible()

    await page.getByLabel('删除记忆 喜欢宇治抹茶').click()
    await page.getByRole('button', { name: '确认删除' }).click()
    await expect(page.getByText('喜欢宇治抹茶')).toHaveCount(0)
  })
})
