/**
 * Author-owned `inline-esm` hybrid configuration UI for `@elysia-ai/plugin-llm-openai`.
 *
 * Uses the host-provided `window.__ELYSIA_STUDIO_SDK__.React` runtime so this bundle
 * has zero external dependencies and runs directly inside `<PluginUiHost />` above the
 * auto-projected `<SchemaForm />`.
 */

const DISCOVER_MODELS_RPC_KEY = 'llm/discoverModels'
const DISCOVER_PROTOCOL_OPENAI = 'openai-compatible'
const DEFAULT_OPENAI_URL = 'https://api.openai.com/v1'
const MAX_VISIBLE_DISCOVERED_MODELS = 60

interface ReactLike {
  readonly createElement: (
    type: string | ((props: Record<string, unknown>) => unknown),
    props: Record<string, unknown> | null,
    ...children: unknown[]
  ) => unknown
  readonly useState: <T>(initial: T | (() => T)) => [T, (next: T | ((prev: T) => T)) => void]
}

interface StudioBrowserSdkBridge {
  readonly React: ReactLike
}

/** Shape of a masked secret descriptor returned by `config/getMaskedSnapshot`. */
export interface MaskedSecretLike {
  readonly masked: true
  readonly source: 'secret' | 'env' | 'plaintext'
  readonly ref?: string
  readonly value: string
}

/** Single discovered model item returned by `llm/discoverModels`. */
export interface DiscoveredModelItem {
  readonly id: string
  readonly displayName: string
  readonly ownedBy?: string
}

/** Preset descriptor applied by the one-click provider bar. */
export interface OpenAiCompatPreset {
  readonly id: string
  readonly label: string
  readonly summary: string
  readonly providerId: string
  readonly displayName: string
  readonly baseUrl: string
  readonly wireApi: 'responses' | 'chat_completions'
  readonly models: readonly string[]
  readonly needsApiKey: boolean
}

/** Props injected by WebUI 2.0 `<PluginUiHost />` for `inline-esm` config panels. */
export interface OpenAiHybridConfigProps {
  readonly value: Readonly<Record<string, unknown>>
  readonly onChange: (nextValue: Record<string, unknown>) => void
  readonly callRpc: (
    rpcKey: string,
    input?: Readonly<Record<string, unknown>>,
    signal?: AbortSignal,
  ) => Promise<unknown>
  readonly readOnly: boolean
  readonly notify: (level: 'info' | 'success' | 'warning' | 'error', message: string) => void
}

/** Built-in one-click presets for popular OpenAI & OpenAI-compatible gateways. */
export const OPENAI_COMPAT_PRESETS: readonly OpenAiCompatPreset[] = Object.freeze([
  Object.freeze({
    id: 'openai',
    label: 'OpenAI 官方',
    summary: 'Responses API · gpt-5 / gpt-4.1',
    providerId: 'openai',
    displayName: 'OpenAI',
    baseUrl: 'https://api.openai.com/v1',
    wireApi: 'responses',
    models: Object.freeze(['gpt-5', 'gpt-4.1', 'gpt-4.1-mini']),
    needsApiKey: true,
  }),
  Object.freeze({
    id: 'deepseek',
    label: 'DeepSeek',
    summary: 'Chat Completions · deepseek-chat / reasoner',
    providerId: 'deepseek',
    displayName: 'DeepSeek',
    baseUrl: 'https://api.deepseek.com/v1',
    wireApi: 'chat_completions',
    models: Object.freeze(['deepseek-chat', 'deepseek-reasoner']),
    needsApiKey: true,
  }),
  Object.freeze({
    id: 'openrouter',
    label: 'OpenRouter',
    summary: '多模型聚合网关 · Chat Completions',
    providerId: 'openrouter',
    displayName: 'OpenRouter',
    baseUrl: 'https://openrouter.ai/api/v1',
    wireApi: 'chat_completions',
    models: Object.freeze(['openai/gpt-5', 'anthropic/claude-sonnet-4-5']),
    needsApiKey: true,
  }),
  Object.freeze({
    id: 'siliconflow',
    label: 'SiliconFlow 硅基流动',
    summary: '国内高速兼容端点 · Qwen / DeepSeek',
    providerId: 'siliconflow',
    displayName: 'SiliconFlow',
    baseUrl: 'https://api.siliconflow.cn/v1',
    wireApi: 'chat_completions',
    models: Object.freeze(['Qwen/Qwen2.5-72B-Instruct', 'deepseek-ai/DeepSeek-V3']),
    needsApiKey: true,
  }),
  Object.freeze({
    id: 'ollama',
    label: '本地 Ollama',
    summary: '127.0.0.1:11434 · 无需 API Key',
    providerId: 'ollama',
    displayName: 'Ollama (本地)',
    baseUrl: 'http://127.0.0.1:11434/v1',
    wireApi: 'chat_completions',
    models: Object.freeze(['qwen2.5:14b', 'llama3.1:8b']),
    needsApiKey: false,
  }),
])

function isMaskedSecretLike(value: unknown): value is MaskedSecretLike {
  return (
    value !== null &&
    typeof value === 'object' &&
    !Array.isArray(value) &&
    (value as { masked?: unknown }).masked === true
  )
}

function readModelIdFromEntry(entry: unknown): string | null {
  if (typeof entry === 'string') {
    const trimmed = entry.trim()
    return trimmed.length > 0 ? trimmed : null
  }
  if (entry !== null && typeof entry === 'object' && !Array.isArray(entry)) {
    const rawId = (entry as { id?: unknown }).id
    if (typeof rawId === 'string' && rawId.trim().length > 0) {
      return rawId.trim()
    }
  }
  return null
}

/**
 * Convert the live `apiKey` form value (string or masked secret descriptor) into an
 * `llm/discoverModels`-compatible string (`${secret:...}`, `${env:...}`, or raw token).
 *
 * @param rawApiKey - Current `value.apiKey` held in the config form.
 * @returns String forwarded to `llm/discoverModels`, or `undefined` when unauthenticated/unavailable.
 */
export function extractApiKeyForDiscover(rawApiKey: unknown): string | undefined {
  if (typeof rawApiKey === 'string') {
    const trimmed = rawApiKey.trim()
    return trimmed.length > 0 ? trimmed : undefined
  }
  if (!isMaskedSecretLike(rawApiKey) || typeof rawApiKey.ref !== 'string') {
    return undefined
  }
  const refKey = rawApiKey.ref.trim()
  if (refKey.length === 0) return undefined
  if (rawApiKey.source === 'env') return `\${env:${refKey}}`
  if (rawApiKey.source === 'secret') return `\${secret:${refKey}}`
  return undefined
}

/**
 * Collect the deduplicated set of model identifiers currently configured in `value.models`.
 *
 * @param rawModels - Current `value.models` array from the config object.
 * @returns Set of configured model IDs.
 */
export function collectConfiguredModelIds(rawModels: unknown): ReadonlySet<string> {
  const ids = new Set<string>()
  if (!Array.isArray(rawModels)) return ids
  for (const entry of rawModels) {
    const id = readModelIdFromEntry(entry)
    if (id !== null) ids.add(id)
  }
  return ids
}

/**
 * Return a new config object after applying a built-in OpenAI-compatible gateway preset.
 *
 * @param current - Current config form object.
 * @param preset - Selected {@link OpenAiCompatPreset}.
 * @returns Updated shallow-cloned config object.
 */
export function applyOpenAiPreset(
  current: Readonly<Record<string, unknown>>,
  preset: OpenAiCompatPreset,
): Record<string, unknown> {
  const next: Record<string, unknown> = {
    ...current,
    providerId: preset.providerId,
    displayName: preset.displayName,
    baseUrl: preset.baseUrl,
    wireApi: preset.wireApi,
    models: [...preset.models],
  }
  if (!preset.needsApiKey && current.apiKey === undefined) {
    delete next.apiKey
  }
  return next
}

/**
 * Toggle a discovered model ID inside `current.models` while always preserving at least one model.
 *
 * @param current - Current config form object.
 * @param modelId - Model identifier to add or remove.
 * @returns Updated config object, or `null` if removal would leave `models` empty.
 */
export function toggleConfiguredModel(
  current: Readonly<Record<string, unknown>>,
  modelId: string,
): Record<string, unknown> | null {
  const trimmed = modelId.trim()
  if (trimmed.length === 0) return null
  const existing = Array.isArray(current.models) ? [...current.models] : []
  const matchIdx = existing.findIndex((entry) => readModelIdFromEntry(entry) === trimmed)
  if (matchIdx >= 0) {
    if (existing.length <= 1) return null
    existing.splice(matchIdx, 1)
  } else {
    existing.push(trimmed)
  }
  return { ...current, models: existing }
}

function parseDiscoveredModelsPayload(raw: unknown): readonly DiscoveredModelItem[] {
  if (raw === null || typeof raw !== 'object' || Array.isArray(raw)) return []
  const rawItems = (raw as { items?: unknown }).items
  if (!Array.isArray(rawItems)) return []
  const items: DiscoveredModelItem[] = []
  for (const item of rawItems) {
    if (item === null || typeof item !== 'object' || Array.isArray(item)) continue
    const record = item as Record<string, unknown>
    if (typeof record.id !== 'string' || record.id.trim().length === 0) continue
    items.push({
      id: record.id.trim(),
      displayName:
        typeof record.displayName === 'string' && record.displayName.trim().length > 0
          ? record.displayName.trim()
          : record.id.trim(),
      ownedBy: typeof record.ownedBy === 'string' ? record.ownedBy : undefined,
    })
  }
  return items
}

function readHostReact(): ReactLike {
  const sdk = (globalThis as unknown as { __ELYSIA_STUDIO_SDK__?: StudioBrowserSdkBridge })
    .__ELYSIA_STUDIO_SDK__
  if (!sdk || typeof sdk.React?.createElement !== 'function') {
    throw new Error('Elysia Studio browser SDK is unavailable in this environment')
  }
  return sdk.React
}

/**
 * Hybrid quick-setup and live model discovery panel mounted above `<SchemaForm />`
 * for `@elysia-ai/plugin-llm-openai`.
 */
export function OpenAiHybridConfigPanel(props: OpenAiHybridConfigProps): unknown {
  const React = readHostReact()
  const h = React.createElement

  const [isDiscovering, setIsDiscovering] = React.useState(false)
  const [discovered, setDiscovered] = React.useState<readonly DiscoveredModelItem[]>([])
  const [discoverError, setDiscoverError] = React.useState<string | null>(null)
  const [filterText, setFilterText] = React.useState('')

  const baseUrl =
    typeof props.value.baseUrl === 'string' && props.value.baseUrl.trim().length > 0
      ? props.value.baseUrl.trim()
      : DEFAULT_OPENAI_URL
  const organization =
    typeof props.value.organization === 'string' && props.value.organization.trim().length > 0
      ? props.value.organization.trim()
      : undefined
  const configuredIds = collectConfiguredModelIds(props.value.models)

  const handleApplyPreset = (preset: OpenAiCompatPreset): void => {
    if (props.readOnly) return
    props.onChange(applyOpenAiPreset(props.value, preset))
    props.notify('success', `已应用「${preset.label}」预设参数，请确认 API Key 后点击保存`)
  }

  const handleDiscoverModels = async (): Promise<void> => {
    if (props.readOnly || isDiscovering) return
    setIsDiscovering(true)
    setDiscoverError(null)
    try {
      const apiKey = extractApiKeyForDiscover(props.value.apiKey)
      const payload: Record<string, unknown> = {
        protocol: DISCOVER_PROTOCOL_OPENAI,
        baseUrl,
      }
      if (apiKey !== undefined) payload.apiKey = apiKey
      if (organization !== undefined) payload.organization = organization
      const response = await props.callRpc(DISCOVER_MODELS_RPC_KEY, payload)
      const items = parseDiscoveredModelsPayload(response)
      setDiscovered(items)
      if (items.length === 0) {
        props.notify('warning', '远端端点连接成功，但未返回任何模型条目')
      } else {
        props.notify('success', `已发现 ${String(items.length)} 个可用模型，勾选即可加入配置`)
      }
    } catch (error: unknown) {
      const message = error instanceof Error ? error.message : String(error)
      setDiscoverError(message)
      props.notify('error', `拉取远端模型失败：${message}`)
    } finally {
      setIsDiscovering(false)
    }
  }

  const handleToggleModel = (modelId: string): void => {
    if (props.readOnly) return
    const next = toggleConfiguredModel(props.value, modelId)
    if (next === null) {
      props.notify('warning', '至少需要保留 1 个已启用的模型')
      return
    }
    props.onChange(next)
  }

  const normalizedFilter = filterText.trim().toLowerCase()
  const visibleDiscovered = discovered
    .filter((item) =>
      normalizedFilter.length === 0
        ? true
        : item.id.toLowerCase().includes(normalizedFilter) ||
          item.displayName.toLowerCase().includes(normalizedFilter),
    )
    .slice(0, MAX_VISIBLE_DISCOVERED_MODELS)

  return h(
    'section',
    {
      'data-testid': 'llm-openai-hybrid-panel',
      style: {
        border: '1px solid var(--studio-border, #e2e8f0)',
        borderRadius: '12px',
        padding: '16px',
        background: 'var(--studio-surface, #ffffff)',
        display: 'flex',
        flexDirection: 'column',
        gap: '14px',
      },
    },
    h(
      'div',
      {
        style: {
          display: 'flex',
          flexWrap: 'wrap',
          alignItems: 'center',
          justifyContent: 'space-between',
          gap: '8px',
        },
      },
      h(
        'div',
        null,
        h(
          'div',
          { style: { fontSize: '14px', fontWeight: 600, color: 'var(--studio-text, #0f172a)' } },
          '快速服务商预设与模型探测助手',
        ),
        h(
          'div',
          { style: { fontSize: '12px', color: 'var(--studio-muted, #64748b)', marginTop: '2px' } },
          '一键套用主流 OpenAI 兼容网关配置，或实时探测远端 /v1/models 勾选启用模型；下方表单可继续精细微调。',
        ),
      ),
      h(
        'button',
        {
          type: 'button',
          'data-testid': 'llm-openai-discover-btn',
          disabled: props.readOnly || isDiscovering,
          onClick: () => {
            void handleDiscoverModels()
          },
          style: {
            borderRadius: '8px',
            border: '1px solid var(--studio-accent, #6366f1)',
            background: 'var(--studio-accent-soft, rgba(99,102,241,0.1))',
            color: 'var(--studio-accent, #4f46e5)',
            padding: '6px 12px',
            fontSize: '12px',
            fontWeight: 600,
            cursor: props.readOnly || isDiscovering ? 'not-allowed' : 'pointer',
            opacity: props.readOnly || isDiscovering ? 0.6 : 1,
          },
        },
        isDiscovering ? '正在探测远端模型…' : '拉取远端可用模型',
      ),
    ),
    h(
      'div',
      {
        style: {
          display: 'flex',
          flexWrap: 'wrap',
          gap: '8px',
        },
      },
      ...OPENAI_COMPAT_PRESETS.map((preset) => {
        const isActive = props.value.baseUrl === preset.baseUrl
        return h(
          'button',
          {
            key: preset.id,
            type: 'button',
            'data-testid': `llm-openai-preset-${preset.id}`,
            disabled: props.readOnly,
            onClick: () => handleApplyPreset(preset),
            style: {
              borderRadius: '8px',
              border: isActive
                ? '1px solid var(--studio-accent, #6366f1)'
                : '1px solid var(--studio-border, #cbd5e1)',
              background: isActive
                ? 'var(--studio-accent-soft, rgba(99,102,241,0.12))'
                : 'transparent',
              color: 'var(--studio-text, #0f172a)',
              padding: '6px 10px',
              fontSize: '12px',
              textAlign: 'left',
              cursor: props.readOnly ? 'not-allowed' : 'pointer',
            },
          },
          h('div', { style: { fontWeight: 600 } }, preset.label),
          h(
            'div',
            { style: { fontSize: '11px', color: 'var(--studio-muted, #64748b)' } },
            preset.summary,
          ),
        )
      }),
    ),
    discoverError !== null
      ? h(
          'div',
          {
            'data-testid': 'llm-openai-discover-error',
            style: {
              fontSize: '12px',
              color: 'var(--studio-danger, #dc2626)',
              borderRadius: '8px',
              padding: '8px 10px',
              border: '1px solid var(--studio-danger-border, #fecaca)',
              background: 'var(--studio-danger-soft, #fef2f2)',
            },
          },
          discoverError,
        )
      : null,
    discovered.length > 0
      ? h(
          'div',
          {
            'data-testid': 'llm-openai-discovered-list',
            style: {
              display: 'flex',
              flexDirection: 'column',
              gap: '8px',
              borderTop: '1px solid var(--studio-border, #e2e8f0)',
              paddingTop: '10px',
            },
          },
          h(
            'div',
            {
              style: {
                display: 'flex',
                flexWrap: 'wrap',
                alignItems: 'center',
                justifyContent: 'space-between',
                gap: '8px',
              },
            },
            h(
              'span',
              { style: { fontSize: '12px', fontWeight: 600 } },
              `远端模型列表（共 ${String(discovered.length)} 个，当前已选 ${String(configuredIds.size)} 个）`,
            ),
            h('input', {
              type: 'search',
              value: filterText,
              placeholder: '过滤模型 ID…',
              onChange: (event: { readonly target?: { readonly value?: string } }) => {
                setFilterText(event.target?.value ?? '')
              },
              style: {
                borderRadius: '6px',
                border: '1px solid var(--studio-border, #cbd5e1)',
                padding: '4px 8px',
                fontSize: '12px',
                minWidth: '180px',
                background: 'transparent',
                color: 'var(--studio-text, #0f172a)',
              },
            }),
          ),
          h(
            'div',
            {
              style: {
                display: 'flex',
                flexWrap: 'wrap',
                gap: '6px',
                maxHeight: '180px',
                overflowY: 'auto',
              },
            },
            ...visibleDiscovered.map((item) => {
              const isSelected = configuredIds.has(item.id)
              return h(
                'button',
                {
                  key: item.id,
                  type: 'button',
                  disabled: props.readOnly,
                  'aria-pressed': isSelected,
                  onClick: () => handleToggleModel(item.id),
                  style: {
                    borderRadius: '999px',
                    border: isSelected
                      ? '1px solid var(--studio-ok, #16a34a)'
                      : '1px solid var(--studio-border, #cbd5e1)',
                    background: isSelected
                      ? 'var(--studio-ok-soft, rgba(22,163,74,0.12))'
                      : 'transparent',
                    color: 'var(--studio-text, #0f172a)',
                    padding: '4px 10px',
                    fontSize: '12px',
                    cursor: props.readOnly ? 'not-allowed' : 'pointer',
                  },
                },
                `${isSelected ? '✓ ' : '+ '}${item.id}`,
              )
            }),
          ),
        )
      : null,
  )
}

export default OpenAiHybridConfigPanel
