import { afterEach, describe, expect, it, vi } from 'vitest'
import {
  applyOpenAiPreset,
  collectConfiguredModelIds,
  extractApiKeyForDiscover,
  OPENAI_COMPAT_PRESETS,
  OpenAiHybridConfigPanel,
  toggleConfiguredModel,
} from '../src/ui/config.ts'

interface FakeVNode {
  readonly type: unknown
  readonly props: Record<string, unknown> | null
  readonly children: readonly unknown[]
}

function triggerClick(node: FakeVNode | undefined): void {
  expect(node).toBeDefined()
  const onClick = node?.props?.onClick
  expect(typeof onClick).toBe('function')
  ;(onClick as () => void)()
}

function findNodes(node: unknown, predicate: (vnode: FakeVNode) => boolean): FakeVNode[] {
  if (!node || typeof node !== 'object') return []
  const vnode = node as FakeVNode
  const found: FakeVNode[] = predicate(vnode) ? [vnode] : []
  if (Array.isArray(vnode.children)) {
    for (const child of vnode.children) {
      found.push(...findNodes(child, predicate))
    }
  }
  return found
}

function createFakeReactRuntime() {
  const states: unknown[] = []
  let cursor = 0
  return {
    resetCursor() {
      cursor = 0
    },
    React: {
      createElement(type: unknown, props: Record<string, unknown> | null, ...children: unknown[]) {
        return { type, props, children }
      },
      useState<T>(initial: T | (() => T)): [T, (next: T | ((prev: T) => T)) => void] {
        const index = cursor
        cursor += 1
        if (index >= states.length) {
          states.push(typeof initial === 'function' ? (initial as () => T)() : initial)
        }
        const setter = (next: T | ((prev: T) => T)) => {
          states[index] =
            typeof next === 'function' ? (next as (prev: T) => T)(states[index] as T) : next
        }
        return [states[index] as T, setter]
      },
    },
  }
}

describe('@elysia-ai/plugin-llm-openai hybrid UI', () => {
  afterEach(() => {
    delete (globalThis as Record<string, unknown>).__ELYSIA_STUDIO_SDK__
  })

  it('extracts string, secret ref, and env ref values for llm/discoverModels', () => {
    expect(extractApiKeyForDiscover('  sk-live-123  ')).toBe('sk-live-123')
    expect(
      extractApiKeyForDiscover({
        masked: true,
        source: 'secret',
        ref: 'llm_openai_api_key',
        value: '***',
      }),
    ).toBe(`\${secret:llm_openai_api_key}`)
    expect(
      extractApiKeyForDiscover({
        masked: true,
        source: 'env',
        ref: 'OPENAI_API_KEY',
        value: '***',
      }),
    ).toBe(`\${env:OPENAI_API_KEY}`)
    expect(
      extractApiKeyForDiscover({
        masked: true,
        source: 'plaintext',
        value: '***',
      }),
    ).toBeUndefined()
    expect(extractApiKeyForDiscover(undefined)).toBeUndefined()
  })

  it('applies presets while preserving existing apiKey and toggles models safely', () => {
    const deepseekPreset = OPENAI_COMPAT_PRESETS.find((preset) => preset.id === 'deepseek')
    expect(deepseekPreset).toBeDefined()
    if (!deepseekPreset) return

    const secretRef = `\${secret:llm_deepseek_key}`
    const updated = applyOpenAiPreset(
      { apiKey: secretRef, requestTimeoutMs: 60_000 },
      deepseekPreset,
    )
    expect(updated.providerId).toBe('deepseek')
    expect(updated.baseUrl).toBe('https://api.deepseek.com/v1')
    expect(updated.wireApi).toBe('chat_completions')
    expect(updated.apiKey).toBe(secretRef)
    expect(updated.requestTimeoutMs).toBe(60_000)

    const added = toggleConfiguredModel(updated, 'deepseek-coder')
    expect(added).not.toBeNull()
    expect(collectConfiguredModelIds(added?.models).has('deepseek-coder')).toBe(true)

    const removed = toggleConfiguredModel(added ?? {}, 'deepseek-chat')
    expect(removed).not.toBeNull()
    expect(collectConfiguredModelIds(removed?.models).has('deepseek-chat')).toBe(false)

    expect(toggleConfiguredModel({ models: ['gpt-5'] }, 'gpt-5')).toBeNull()
  })

  it('renders presets, probes llm/discoverModels, and toggles discovered models via Studio SDK', async () => {
    const runtime = createFakeReactRuntime()
    ;(globalThis as Record<string, unknown>).__ELYSIA_STUDIO_SDK__ = { React: runtime.React }

    let currentValue: Record<string, unknown> = {
      providerId: 'openai',
      baseUrl: 'https://api.openai.com/v1',
      apiKey: { masked: true, source: 'secret', ref: 'llm_openai_api_key', value: '***' },
      models: ['gpt-5'],
    }
    const onChange = vi.fn((next: Record<string, unknown>) => {
      currentValue = next
    })
    const notify = vi.fn()
    const callRpc = vi.fn(async () => ({
      endpoint: 'https://api.openai.com/v1/models',
      items: [
        { id: 'gpt-5', displayName: 'gpt-5' },
        { id: 'gpt-4.1-mini', displayName: 'gpt-4.1-mini' },
      ],
    }))

    const renderPanel = () => {
      runtime.resetCursor()
      return OpenAiHybridConfigPanel({
        value: currentValue,
        onChange,
        callRpc,
        readOnly: false,
        notify,
      })
    }

    const initialTree = renderPanel()
    const deepseekBtn = findNodes(
      initialTree,
      (node) => node.props?.['data-testid'] === 'llm-openai-preset-deepseek',
    )[0]
    triggerClick(deepseekBtn)
    expect(currentValue.providerId).toBe('deepseek')
    expect(notify).toHaveBeenCalledWith('success', expect.stringContaining('DeepSeek'))

    const discoverBtn = findNodes(
      renderPanel(),
      (node) => node.props?.['data-testid'] === 'llm-openai-discover-btn',
    )[0]
    triggerClick(discoverBtn)
    await Promise.resolve()
    await Promise.resolve()

    expect(callRpc).toHaveBeenCalledWith('llm/discoverModels', {
      protocol: 'openai-compatible',
      baseUrl: 'https://api.deepseek.com/v1',
      apiKey: `\${secret:llm_openai_api_key}`,
    })

    const afterDiscoverTree = renderPanel()
    const modelButtons = findNodes(
      afterDiscoverTree,
      (node) => node.type === 'button' && node.props?.['aria-pressed'] !== undefined,
    )
    expect(modelButtons).toHaveLength(2)
    triggerClick(modelButtons[1])
    expect(collectConfiguredModelIds(currentValue.models).has('gpt-4.1-mini')).toBe(true)

    callRpc.mockRejectedValueOnce(new Error('network down'))
    const retryDiscoverBtn = findNodes(
      renderPanel(),
      (node) => node.props?.['data-testid'] === 'llm-openai-discover-btn',
    )[0]
    triggerClick(retryDiscoverBtn)
    await Promise.resolve()
    await Promise.resolve()

    const errorTree = renderPanel()
    const errorBanner = findNodes(
      errorTree,
      (node) => node.props?.['data-testid'] === 'llm-openai-discover-error',
    )
    expect(errorBanner).toHaveLength(1)
  })
})
