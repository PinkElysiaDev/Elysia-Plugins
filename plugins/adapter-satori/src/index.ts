/**
 * Public entrypoint for `@elysia-ai/plugin-adapter-satori`: official L6 Satori v1 bidirectional
 * federation plugin supporting `client`, `server`, and `both` modes with Zod v4 config,
 * dynamic secret lookup, zero plaintext logging, and automatic `ctx.effect` teardown.
 */

import {
  type ConfigService,
  type Context,
  definePlugin,
  type PluginDefinition,
  parseExactSecretReference,
} from '@elysia-ai/kernel'
import type { WsReconnectPolicy } from '@elysia-ai/protocol'
import { type SatoriAdapterConfig, SatoriAdapterConfigSchema, SatoriAdapterMode } from './config.ts'
import {
  SATORI_PROTOCOL_VERSION,
  SatoriClientAdapter,
  type SatoriDnsLookupFn,
  type SatoriFetchLike,
  SatoriServer,
} from './satori/index.ts'

export {
  type SatoriAdapterClientConfig,
  SatoriAdapterClientConfigSchema,
  type SatoriAdapterConfig,
  type SatoriAdapterConfigInput,
  SatoriAdapterConfigSchema,
  SatoriAdapterMode,
  type SatoriAdapterServerConfig,
  SatoriAdapterServerConfigSchema,
} from './config.ts'
export * from './satori/index.ts'

/** Canonical workspace package identifier for `@elysia-ai/plugin-adapter-satori`. */
export const SATORI_ADAPTER_PACKAGE_NAME = '@elysia-ai/plugin-adapter-satori' as const

/** Canonical Satori protocol version targeted by this adapter plugin. */
export const SATORI_ADAPTER_PROTOCOL_VERSION = SATORI_PROTOCOL_VERSION

const CONFIG_SERVICE_KEY = 'config'
const WEBUI_SERVICE_KEY = 'webui'
const ADAPTER_PLUGIN_ID = 'adapter-satori'
const WEBUI_PUBLIC_MOUNT_PATH = '/public/adapter-satori'
const LOGGER_SCOPE = 'adapter:satori'
const CLIENT_ABORT_EFFECT_LABEL = 'adapter-satori:client-abort'

interface SatoriWebuiUpgradeContext {
  readonly request: {
    readonly url?: string
    readonly method?: string
    readonly headers: Readonly<Record<string, string | readonly string[] | undefined>>
  }
  readonly socket: {
    write(chunk: string | Uint8Array): boolean
    end(chunk?: string | Uint8Array): unknown
    destroy(error?: Error): unknown
  }
  readonly head: Uint8Array
  readonly pathname: string
}

interface SatoriWebuiPublicAppHost {
  registerPublicApp(
    basePath: string,
    subApp: { fetch(request: Request): Promise<Response> | Response },
    options?: {
      readonly pluginId: string
      readonly onUpgrade?: (upgradeCtx: SatoriWebuiUpgradeContext) => void | Promise<void>
    },
  ): () => void
}

/**
 * Optional runtime seams accepted by {@link createSatoriAdapterRuntime} for deterministic testing.
 */
export interface SatoriAdapterRuntimeOptions {
  /** Optional reconnect backoff policy overrides for the Satori client adapter. */
  readonly reconnectPolicy?: Partial<WsReconnectPolicy>
  /** Optional injectable `fetch` implementation forwarded to server proxy and client API calls. */
  readonly fetchFn?: SatoriFetchLike
  /** Optional injectable DNS lookup forwarded to server proxy and client `proxyUrls` SSRF checks. */
  readonly dnsLookup?: SatoriDnsLookupFn
  /** Optional injectable clock forwarded to the Satori server replay ring buffer. */
  readonly now?: () => number
}

/**
 * Active handles owned by a mounted `@elysia-ai/plugin-adapter-satori` runtime instance.
 */
export interface SatoriAdapterRuntime {
  /** Active operating mode (`'client' | 'server' | 'both'`). */
  readonly mode: SatoriAdapterMode
  /** Mounted {@link SatoriServer} when `mode` includes `'server'`, otherwise `null`. */
  readonly server: SatoriServer | null
  /** Mounted {@link SatoriClientAdapter} when `mode` includes `'client'`, otherwise `null`. */
  readonly client: SatoriClientAdapter | null
  /** Whether the server is mounted onto `ctx.webui` via `registerPublicApp('/public/adapter-satori')`. */
  readonly mountedOnWebui: boolean
  /** Gracefully stop all mounted server/client handles owned by this runtime. */
  stop(): Promise<void>
}

/**
 * Dynamically resolve a configured secret token without persisting or logging plaintext.
 *
 * Supports `${secret:<key>}` (via `ctx.config.getSecret`), `${env:<VAR>}`, and direct
 * runtime tokens supplied in tests.
 *
 * @param ctx - Owning plugin context.
 * @param configuredValue - Raw configured token string or reference.
 * @returns Resolved non-empty secret string, or `undefined` when unavailable.
 */
export function resolveSatoriSecretToken(
  ctx: Context,
  configuredValue: string | undefined,
): string | undefined {
  if (configuredValue === undefined) return undefined
  const trimmed = configuredValue.trim()
  if (trimmed.length === 0) return undefined

  const secretRef = parseExactSecretReference(trimmed)
  if (secretRef === undefined) return trimmed
  if (secretRef.source === 'env') {
    const envValue = process.env[secretRef.key]?.trim()
    return envValue && envValue.length > 0 ? envValue : undefined
  }
  const configService = ctx.get(CONFIG_SERVICE_KEY as never, true) as ConfigService | undefined
  const secretValue = configService?.getSecret(secretRef.key)?.trim()
  return secretValue && secretValue.length > 0 ? secretValue : undefined
}

function createServerInstance(
  ctx: Context,
  config: SatoriAdapterConfig,
  getClient: () => SatoriClientAdapter | null,
  options: SatoriAdapterRuntimeOptions,
): SatoriServer {
  return new SatoriServer(ctx, {
    host: config.server.host,
    port: config.server.port,
    basePath: config.server.basePath,
    resolveToken: () => resolveSatoriSecretToken(ctx, config.server.token),
    replayWindowMs: config.server.replayWindowMs,
    maxBufferedEvents: config.server.maxBufferedEvents,
    maxJsonBodyBytes: config.server.maxJsonBodyBytes,
    maxMultipartBodyBytes: config.server.maxMultipartBodyBytes,
    proxyUrlAllowlist: config.server.proxyUrlAllowlist,
    maxProxyBytes: config.server.maxProxyBytes,
    proxyTimeoutMs: config.server.proxyTimeoutMs,
    botFilter: (platform, botId) => {
      const client = getClient()
      if (client === null) return true
      const bot = ctx.protocol.getBot(platform, botId)
      return bot === undefined || !client.isOwnedBot(bot)
    },
    dnsLookup: options.dnsLookup,
    fetchFn: options.fetchFn,
    now: options.now,
  })
}

function createClientInstance(
  ctx: Context,
  config: SatoriAdapterConfig,
  options: SatoriAdapterRuntimeOptions,
): SatoriClientAdapter {
  return new SatoriClientAdapter(ctx, {
    endpoint: config.client.endpoint as string,
    resolveToken: () => resolveSatoriSecretToken(ctx, config.client.token),
    platformPrefix: config.client.platformPrefix,
    heartbeatIntervalMs: config.client.heartbeatIntervalMs,
    heartbeatTimeoutMs: config.client.heartbeatTimeoutMs,
    requestTimeoutMs: config.client.requestTimeoutMs,
    reconnectPolicy: options.reconnectPolicy,
    fetchFn: options.fetchFn,
    dnsLookup: options.dnsLookup,
  })
}

async function startServerWithOptionalWebuiMount(
  ctx: Context,
  server: SatoriServer,
  mountOnWebui: boolean,
): Promise<{ readonly mountedOnWebui: boolean; readonly detachWebui: (() => void) | null }> {
  if (!mountOnWebui) {
    await server.start()
    return { mountedOnWebui: false, detachWebui: null }
  }
  const webui = ctx.get(WEBUI_SERVICE_KEY as never, true) as SatoriWebuiPublicAppHost | undefined
  if (webui === undefined || typeof webui.registerPublicApp !== 'function') {
    ctx
      .logger(LOGGER_SCOPE)
      .warn(
        { mountPath: WEBUI_PUBLIC_MOUNT_PATH },
        'webui service unavailable for satori mountOnWebui; falling back to standalone server',
      )
    await server.start()
    return { mountedOnWebui: false, detachWebui: null }
  }

  await server.startAttached()
  let rawDetach: () => void
  try {
    rawDetach = webui.registerPublicApp(
      WEBUI_PUBLIC_MOUNT_PATH,
      { fetch: (request) => server.handleWebRequest(request) },
      {
        pluginId: ADAPTER_PLUGIN_ID,
        onUpgrade: (upgradeCtx) => {
          server.handleExternalUpgrade(upgradeCtx, WEBUI_PUBLIC_MOUNT_PATH)
        },
      },
    )
  } catch (error: unknown) {
    await server.stop()
    throw error
  }
  let isDetached = false
  const detachOnce = (): void => {
    if (isDetached) return
    isDetached = true
    rawDetach()
  }
  ctx.effect(() => () => detachOnce(), 'adapter-satori:webui-mount')
  return { mountedOnWebui: true, detachWebui: detachOnce }
}

/**
 * Instantiate, register on `ctx.protocol`, bind to `ctx.effect`, and start Satori
 * server and/or client instances according to `config.mode`.
 *
 * @param ctx - Owning Cordis {@link Context} with `protocol` injected.
 * @param config - Validated {@link SatoriAdapterConfig}.
 * @param options - Optional test seams (`fetchFn`, `dnsLookup`, `reconnectPolicy`, `now`).
 * @returns Running {@link SatoriAdapterRuntime} handles.
 */
export async function createSatoriAdapterRuntime(
  ctx: Context,
  config: SatoriAdapterConfig,
  options: SatoriAdapterRuntimeOptions = {},
): Promise<SatoriAdapterRuntime> {
  const shouldStartServer =
    config.mode === SatoriAdapterMode.SERVER || config.mode === SatoriAdapterMode.BOTH
  const shouldStartClient =
    config.mode === SatoriAdapterMode.CLIENT || config.mode === SatoriAdapterMode.BOTH

  let server: SatoriServer | null = null
  let client: SatoriClientAdapter | null = null
  let mountedOnWebui = false
  let detachWebui: (() => void) | null = null

  if (shouldStartServer) {
    server = createServerInstance(ctx, config, () => client, options)
    const mounted = await startServerWithOptionalWebuiMount(ctx, server, config.server.mountOnWebui)
    mountedOnWebui = mounted.mountedOnWebui
    detachWebui = mounted.detachWebui
  }

  if (shouldStartClient) {
    client = createClientInstance(ctx, config, options)
    const clientAbort = new AbortController()
    ctx.protocol.registerAdapter(client)
    ctx.effect(() => () => clientAbort.abort(), CLIENT_ABORT_EFFECT_LABEL)
    await client.start(clientAbort.signal)
  }

  return Object.freeze({
    mode: config.mode,
    server,
    client,
    mountedOnWebui,
    async stop(): Promise<void> {
      if (client !== null) await client.stop()
      if (detachWebui !== null) {
        const detach = detachWebui
        detachWebui = null
        detach()
      }
      if (server !== null) await server.stop()
    },
  })
}

/**
 * Official Elysia-AI L6 plugin mounting `@elysia-ai/plugin-adapter-satori` onto `ctx.protocol`.
 */
export const satoriAdapterPlugin: PluginDefinition<SatoriAdapterConfig> = definePlugin({
  name: 'adapter-satori',
  inject: ['protocol'] as const,
  Config: SatoriAdapterConfigSchema,
  reusable: true,
  async apply(ctx, config) {
    await createSatoriAdapterRuntime(ctx, config)
  },
})

export default satoriAdapterPlugin
