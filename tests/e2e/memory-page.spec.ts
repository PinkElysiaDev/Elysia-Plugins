import { startWorkerBootstrap, type WorkerRuntimeHandle } from '@elysia-ai/cli'
import { LogLevel, RootChildGroup } from '@elysia-ai/kernel'
import { createMemoryPlugin } from '@elysia-ai/plugin-memory'
import { createTempWorkspace, type TempWorkspace } from '@elysia-ai/test-utils'
import { expect, type Locator, type Page, test } from '@playwright/test'

const CONFIG_FILENAME = 'elysia.config.json'
const CONFIG_SCHEMA_VERSION = 1
const LOOPBACK_HOST = '127.0.0.1'
const DEFAULT_CONFIG_PORT = 5140
const EPHEMERAL_PORT = 0
const ZERO_GRACE_MS = 0
const JSON_INDENT_SPACES = 2
const E2E_ADMIN_TOKEN = 'elysia-plugins-pw-memory-token-2026'
const INITIAL_SQLITE_URL = 'file:./data/e2e-memory.db'
const E2E_MOCK_MODEL_ID = 'e2e/mock-memory-model'
const STUDIO_SELECT_PORTAL_OPTION_SELECTOR = '[data-studio-select-portal] [role="option"]'
const WS_STATUS_INDICATOR_TEST_ID = 'ws-status-indicator'
const MEMORY_CREATE_BUTTON_TEST_ID = 'memory-create-button'
const MEMORY_EDITOR_DIALOG_TEST_ID = 'memory-editor-dialog'
const MEMORY_SAVE_BUTTON_TEST_ID = 'memory-save-button'
const MEMORY_NAV_BUTTON_LABEL = '记忆浏览器'
const PRIMARY_NAMESPACE_ID = 'u-e2e-42'
const SECONDARY_NAMESPACE_ID = 'u-e2e-99'
const PRIMARY_MEMORY_TITLE = '喜欢抹茶拿铁'
const UPDATED_MEMORY_TITLE = '喜欢宇治抹茶'
const SECONDARY_MEMORY_TITLE = '喜欢黑咖啡'
const SILENT_LOG_DESTINATION = {
  write(): void {},
}

interface ManagedServer {
  readonly baseUrl: string
  readonly runtime: WorkerRuntimeHandle
  readonly workspace: TempWorkspace
  stop(): Promise<void>
}

interface MemoryEditorFormInput {
  readonly namespaceType: string
  readonly namespaceId: string
  readonly category: string
  readonly visibility: string
  readonly title: string
  readonly content: string
}

function buildConfigJson(): string {
  const configDocument = {
    schemaVersion: CONFIG_SCHEMA_VERSION,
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
  return `${JSON.stringify(configDocument, null, JSON_INDENT_SPACES)}\n`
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

async function waitForConnectedWorkbench(page: Page): Promise<void> {
  await expect(page.getByTestId(WS_STATUS_INDICATOR_TEST_ID)).toHaveAttribute(
    'data-status',
    'connected',
  )
}

async function signInWorkbench(page: Page, baseUrl: string): Promise<void> {
  await page.goto(baseUrl, { waitUntil: 'domcontentloaded' })
  await page.getByLabel('引导令牌或 API Token').fill(E2E_ADMIN_TOKEN)
  await page.getByRole('button', { name: '登录控制台' }).click()
  await waitForConnectedWorkbench(page)
}

async function selectStudioOption(
  page: Page,
  scope: Locator,
  triggerAriaLabel: string,
  optionValue: string,
): Promise<void> {
  await scope.getByRole('combobox', { name: triggerAriaLabel, exact: true }).click()
  const portalOption = page
    .locator(`${STUDIO_SELECT_PORTAL_OPTION_SELECTOR}[data-value="${optionValue}"]`)
    .first()
  await portalOption.click()
}

async function createMemoryInEditor(page: Page, input: MemoryEditorFormInput): Promise<void> {
  await page.getByTestId(MEMORY_CREATE_BUTTON_TEST_ID).click()
  const editorDialog = page.getByTestId(MEMORY_EDITOR_DIALOG_TEST_ID)
  await expect(editorDialog).toBeVisible()
  await selectStudioOption(page, editorDialog, '记忆维度', input.namespaceType)
  await editorDialog.getByLabel('记忆命名空间 ID', { exact: true }).fill(input.namespaceId)
  await selectStudioOption(page, editorDialog, '记忆分类', input.category)
  await selectStudioOption(page, editorDialog, '记忆可见性', input.visibility)
  await editorDialog.getByLabel('记忆标题', { exact: true }).fill(input.title)
  await editorDialog.getByLabel('记忆正文', { exact: true }).fill(input.content)
  await editorDialog.getByTestId(MEMORY_SAVE_BUTTON_TEST_ID).click()
}

async function deleteMemoryByTitle(page: Page, title: string): Promise<void> {
  await page.getByLabel(`删除记忆 ${title}`).click()
  await page.getByRole('button', { name: '确认删除' }).click()
  await expect(page.getByText(title)).toHaveCount(0)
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
    await page.getByRole('button', { name: MEMORY_NAV_BUTTON_LABEL }).click()

    await createMemoryInEditor(page, {
      namespaceType: 'user',
      namespaceId: PRIMARY_NAMESPACE_ID,
      category: 'preference',
      visibility: 'private',
      title: PRIMARY_MEMORY_TITLE,
      content: '用户偏好无糖冰抹茶拿铁',
    })
    await expect(page.getByText(PRIMARY_MEMORY_TITLE)).toBeVisible()
    await expect(page.getByText(`用户 · ${PRIMARY_NAMESPACE_ID}`)).toBeVisible()

    await page.getByLabel('包含私密记忆').uncheck()
    await expect(page.getByText(PRIMARY_MEMORY_TITLE)).toHaveCount(0)
    await page.getByLabel('包含私密记忆').check()
    await expect(page.getByText(PRIMARY_MEMORY_TITLE)).toBeVisible()

    // Edit title and category (PL11: preference -> rule) and confirm persistence.
    await page.getByLabel(`编辑记忆 ${PRIMARY_MEMORY_TITLE}`).click()
    const editorDialog = page.getByTestId(MEMORY_EDITOR_DIALOG_TEST_ID)
    await expect(editorDialog).toBeVisible()
    await selectStudioOption(page, editorDialog, '记忆分类', 'rule')
    await editorDialog.getByLabel('记忆标题', { exact: true }).fill(UPDATED_MEMORY_TITLE)
    await editorDialog.getByTestId(MEMORY_SAVE_BUTTON_TEST_ID).click()
    const updatedCard = page.locator('article', { hasText: UPDATED_MEMORY_TITLE })
    await expect(updatedCard).toBeVisible()
    await expect(updatedCard.getByText('规则', { exact: true })).toBeVisible()

    // Create a second memory under a different namespaceId to verify standalone namespaceId filtering (PL12).
    await createMemoryInEditor(page, {
      namespaceType: 'user',
      namespaceId: SECONDARY_NAMESPACE_ID,
      category: 'fact',
      visibility: 'public',
      title: SECONDARY_MEMORY_TITLE,
      content: '用户早间饮用热美式咖啡',
    })
    await expect(page.getByText(SECONDARY_MEMORY_TITLE)).toBeVisible()

    await page.reload({ waitUntil: 'domcontentloaded' })
    await waitForConnectedWorkbench(page)
    await page.getByRole('button', { name: MEMORY_NAV_BUTTON_LABEL }).click()

    // PL11 persistence check across reload and category filter.
    await selectStudioOption(page, page.locator('body'), '按记忆分类筛选', 'rule')
    await expect(page.locator('article', { hasText: UPDATED_MEMORY_TITLE })).toBeVisible()
    await expect(page.getByText(SECONDARY_MEMORY_TITLE)).toHaveCount(0)
    await selectStudioOption(page, page.locator('body'), '按记忆分类筛选', 'all')

    // PL12 check: filter by namespaceId while keeping scope tab on "全部维度" (namespaceType omitted).
    await page.getByRole('tab', { name: '全部维度', exact: true }).click()
    await page.getByLabel('按命名空间 ID 筛选').fill(PRIMARY_NAMESPACE_ID)
    await expect(page.getByText(UPDATED_MEMORY_TITLE)).toBeVisible()
    await expect(page.getByText(SECONDARY_MEMORY_TITLE)).toHaveCount(0)
    await page.getByLabel('按命名空间 ID 筛选').fill('')

    await page.getByRole('tab', { name: '用户', exact: true }).click()
    await expect(page.getByText(UPDATED_MEMORY_TITLE)).toBeVisible()
    await expect(page.getByText(SECONDARY_MEMORY_TITLE)).toBeVisible()

    await deleteMemoryByTitle(page, UPDATED_MEMORY_TITLE)
    await deleteMemoryByTitle(page, SECONDARY_MEMORY_TITLE)
  })
})
