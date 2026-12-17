import {
  type CancellableOptions,
  collectSchemaSecretPaths,
  createKernel,
  type KernelHandle,
  RootChildGroup,
} from '@elysia-ai/kernel'
import {
  Bot,
  type BotCapabilities,
  type ChannelTarget,
  type Element,
  type Guild,
  LoginStatus,
  MessageEncoder,
  ProtocolService,
  type SendOptions,
  type User,
} from '@elysia-ai/protocol'
import { afterEach, describe, expect, it } from 'vitest'
import satoriAdapterPlugin, {
  createSatoriAdapterRuntime,
  SatoriAdapterConfigSchema,
  SatoriAdapterMode,
  SatoriRemoteBot,
} from '../src/index.ts'

const TEST_SERVER_TOKEN = 'adapter-satori-super-secret-token-2026'
const TEST_ENV_KEY = 'ELYSIA_TEST_SATORI_ADAPTER_TOKEN'
const TEST_PLATFORM = 'demo'
const TEST_BOT_ID = 'demo-bot-1'
const POLL_INTERVAL_MS = 15
const WAIT_TIMEOUT_MS = 3_000
const HTTP_STATUS_SERVICE_UNAVAILABLE = 503

const TEST_CAPABILITIES: BotCapabilities = Object.freeze({
  streamingEdit: false,
  minEditIntervalMs: null,
  nativeQuote: true,
  nativeThread: false,
  nativeButtons: false,
  nativeMarkdown: false,
  maxTextLength: 4_000,
  safeChunkLength: 3_500,
  recommendedRatePerSec: 3,
})

class DemoEncoder extends MessageEncoder {
  private readonly sink: DemoBot
  private readonly items: Element[] = []

  constructor(bot: DemoBot, target: ChannelTarget, options?: SendOptions) {
    super(bot, target, options)
    this.sink = bot
  }

  protected override async visit(element: Element): Promise<void> {
    this.items.push(element)
  }

  protected override async flush(): Promise<void> {
    if (this.items.length === 0) return
    this.sink.receivedElements.push([...this.items])
    this.items.length = 0
    this.results.push(`demo-msg-${this.sink.receivedElements.length}`)
  }
}

class DemoBot extends Bot {
  readonly platform = TEST_PLATFORM
  readonly botId = TEST_BOT_ID
  readonly capabilities = TEST_CAPABILITIES
  readonly receivedElements: Array<readonly Element[]> = []
  readonly getGuildCalls: string[] = []
  readonly getUserCalls: string[] = []

  override createEncoder(target: ChannelTarget, options?: SendOptions): MessageEncoder {
    return new DemoEncoder(this, target, options)
  }

  async getGuild(guildId: string, _options?: CancellableOptions): Promise<Guild> {
    this.getGuildCalls.push(guildId)
    return { id: guildId, name: 'Demo Guild' }
  }

  async getUser(userId: string, _options?: CancellableOptions): Promise<User> {
    this.getUserCalls.push(userId)
    return { id: userId, name: `Demo-${userId}`, isBot: false }
  }
}

function waitForCondition(predicate: () => boolean, timeoutMs = WAIT_TIMEOUT_MS): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    const deadline = Date.now() + timeoutMs
    const poll = (): void => {
      if (predicate()) {
        resolve()
        return
      }
      if (Date.now() >= deadline) {
        reject(new Error(`Condition not met within ${timeoutMs}ms`))
        return
      }
      setTimeout(poll, POLL_INTERVAL_MS)
    }
    poll()
  })
}

async function createProtocolKernel(logLines: string[]): Promise<KernelHandle> {
  const kernel = createKernel({
    rootDir: process.cwd(),
    logDestination: {
      write: (line: string): void => {
        logLines.push(line)
      },
    },
  })
  await kernel.mountRootChild(RootChildGroup.BUSINESS, ProtocolService)
  return kernel
}

describe('@elysia-ai/plugin-adapter-satori configuration schema', () => {
  it('supports client, server, and both modes with Zod v4 .prefault({}) and secret metadata', () => {
    const serverConfig = SatoriAdapterConfigSchema.parse({
      mode: SatoriAdapterMode.SERVER,
      server: { port: 0, token: TEST_SERVER_TOKEN },
    })
    expect(serverConfig.mode).toBe('server')
    expect(serverConfig.server.port).toBe(0)
    expect(serverConfig.client.heartbeatIntervalMs).toBeGreaterThan(0)

    const clientConfig = SatoriAdapterConfigSchema.parse({
      mode: SatoriAdapterMode.CLIENT,
      client: { endpoint: 'http://127.0.0.1:5500', token: TEST_SERVER_TOKEN },
    })
    expect(clientConfig.mode).toBe('client')
    expect(clientConfig.server.host).toBe('127.0.0.1')

    expect(SatoriAdapterConfigSchema.safeParse({ mode: SatoriAdapterMode.SERVER }).success).toBe(
      false,
    )
    expect(SatoriAdapterConfigSchema.safeParse({ mode: SatoriAdapterMode.CLIENT }).success).toBe(
      false,
    )
    expect(
      SatoriAdapterConfigSchema.safeParse({
        mode: SatoriAdapterMode.BOTH,
        server: { token: TEST_SERVER_TOKEN },
      }).success,
    ).toBe(false)

    const secretPaths = collectSchemaSecretPaths(SatoriAdapterConfigSchema)
    expect(secretPaths.map((segments) => segments.join('.'))).toEqual(
      expect.arrayContaining(['server.token', 'client.token']),
    )
  })

  it('rejects tokens shorter than 16 characters in server and client schemas', () => {
    expect(
      SatoriAdapterConfigSchema.safeParse({
        mode: SatoriAdapterMode.SERVER,
        server: { token: 'too-short-15chr' },
      }).success,
    ).toBe(false)
    expect(
      SatoriAdapterConfigSchema.safeParse({
        mode: SatoriAdapterMode.CLIENT,
        client: { endpoint: 'http://127.0.0.1:5500', token: 'short-token' },
      }).success,
    ).toBe(false)
    expect(
      SatoriAdapterConfigSchema.safeParse({
        mode: SatoriAdapterMode.SERVER,
        server: { token: 'exact-16-char-tk' },
      }).success,
    ).toBe(true)
  })
})

describe('@elysia-ai/plugin-adapter-satori plugin lifecycle and zero-leak logging', () => {
  const kernelsToClean: KernelHandle[] = []

  afterEach(async () => {
    delete process.env[TEST_ENV_KEY]
    while (kernelsToClean.length > 0) {
      const kernel = kernelsToClean.pop()
      if (kernel !== undefined) await kernel.shutdown()
    }
  })

  it('connects server and client plugin modes, relays messages, cleans up, and never logs tokens', async () => {
    const logs: string[] = []
    const serverKernel = await createProtocolKernel(logs)
    const clientKernel = await createProtocolKernel(logs)
    kernelsToClean.push(serverKernel, clientKernel)

    const localBot = new DemoBot(serverKernel.root)
    serverKernel.root.protocol.registerBot(localBot)
    localBot.setStatus(LoginStatus.ONLINE)

    process.env[TEST_ENV_KEY] = TEST_SERVER_TOKEN
    const serverRuntime = await createSatoriAdapterRuntime(
      serverKernel.root,
      SatoriAdapterConfigSchema.parse({
        mode: SatoriAdapterMode.SERVER,
        server: { port: 0, token: `\${env:${TEST_ENV_KEY}}` },
      }),
    )
    expect(serverRuntime.server?.listeningPort).toBeGreaterThan(0)

    const clientFiber = clientKernel.root.plugin(
      satoriAdapterPlugin,
      SatoriAdapterConfigSchema.parse({
        mode: SatoriAdapterMode.CLIENT,
        client: {
          endpoint: serverRuntime.server?.endpointUrl as string,
          token: `\${env:${TEST_ENV_KEY}}`,
          platformPrefix: 'fed',
        },
      }),
    )

    await waitForCondition(
      () => clientKernel.root.protocol.getBot(`fed:${TEST_PLATFORM}`, TEST_BOT_ID) !== undefined,
    )
    expect(clientKernel.root.protocol.getBot(`fed:${TEST_PLATFORM}`, TEST_BOT_ID)).toBeInstanceOf(
      SatoriRemoteBot,
    )

    const res = await clientKernel.root.protocol.send(
      {
        platform: `fed:${TEST_PLATFORM}`,
        botId: TEST_BOT_ID,
        channelId: 'room-1',
        guildId: 'guild-1',
        isDirect: false,
      },
      'hello through adapter-satori plugin',
    )
    expect(res.messageIds).toEqual(['demo-msg-1'])

    await clientFiber.dispose()
    await waitForCondition(
      () => clientKernel.root.protocol.getBot(`fed:${TEST_PLATFORM}`, TEST_BOT_ID) === undefined,
    )
    expect(clientKernel.root.protocol.listAdapters()).toHaveLength(0)

    await serverRuntime.stop()
    expect(serverRuntime.server?.listeningPort).toBeNull()
    expect(logs.join('\n')).not.toContain(TEST_SERVER_TOKEN)
  })

  it('starts and tears down both mode without echoing its own remote bots back through server', async () => {
    const logs: string[] = []
    const upstreamKernel = await createProtocolKernel(logs)
    const dualKernel = await createProtocolKernel(logs)
    kernelsToClean.push(upstreamKernel, dualKernel)

    const upstreamBot = new DemoBot(upstreamKernel.root)
    upstreamKernel.root.protocol.registerBot(upstreamBot)
    upstreamBot.setStatus(LoginStatus.ONLINE)

    const upstream = await createSatoriAdapterRuntime(
      upstreamKernel.root,
      SatoriAdapterConfigSchema.parse({
        mode: SatoriAdapterMode.SERVER,
        server: { port: 0, token: TEST_SERVER_TOKEN },
      }),
    )
    const dual = await createSatoriAdapterRuntime(
      dualKernel.root,
      SatoriAdapterConfigSchema.parse({
        mode: SatoriAdapterMode.BOTH,
        server: { port: 0, token: TEST_SERVER_TOKEN },
        client: {
          endpoint: upstream.server?.endpointUrl as string,
          token: TEST_SERVER_TOKEN,
          platformPrefix: 'up',
        },
      }),
    )

    await waitForCondition(
      () => dualKernel.root.protocol.getBot(`up:${TEST_PLATFORM}`, TEST_BOT_ID) !== undefined,
    )
    const checkRes = await fetch(`${dual.server?.endpointUrl as string}/v1/login.get`, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${TEST_SERVER_TOKEN}`,
        'content-type': 'application/json',
        'x-platform': `up:${TEST_PLATFORM}`,
        'x-self-id': TEST_BOT_ID,
      },
      body: '{}',
    })
    expect(checkRes.status).toBe(HTTP_STATUS_SERVICE_UNAVAILABLE)

    await dual.stop()
    await upstream.stop()
    expect(dual.server?.listeningPort).toBeNull()
    expect(dualKernel.root.protocol.getBot(`up:${TEST_PLATFORM}`, TEST_BOT_ID)).toBeUndefined()
  })

  it('mounts onto ctx.webui.registerPublicApp when mountOnWebui is enabled and dispatches native positional Bot methods', async () => {
    const logs: string[] = []
    const kernel = await createProtocolKernel(logs)
    kernelsToClean.push(kernel)

    const localBot = new DemoBot(kernel.root)
    kernel.root.protocol.registerBot(localBot)
    localBot.setStatus(LoginStatus.ONLINE)

    const registeredApps: Array<{
      readonly basePath: string
      readonly pluginId: string
      readonly fetch: (request: Request) => Promise<Response> | Response
      readonly hasOnUpgrade: boolean
      detached: boolean
    }> = []

    kernel.root.provide('webui' as never)
    kernel.root.set(
      'webui' as never,
      {
        registerPublicApp(
          basePath: string,
          subApp: { fetch(request: Request): Promise<Response> | Response },
          options?: { readonly pluginId: string; readonly onUpgrade?: unknown },
        ) {
          const entry = {
            basePath,
            pluginId: options?.pluginId ?? '',
            fetch: subApp.fetch,
            hasOnUpgrade: typeof options?.onUpgrade === 'function',
            detached: false,
          }
          registeredApps.push(entry)
          return () => {
            entry.detached = true
          }
        },
      } as never,
    )

    const runtime = await createSatoriAdapterRuntime(
      kernel.root,
      SatoriAdapterConfigSchema.parse({
        mode: SatoriAdapterMode.SERVER,
        server: { mountOnWebui: true, token: TEST_SERVER_TOKEN },
      }),
    )

    expect(runtime.mountedOnWebui).toBe(true)
    expect(runtime.server?.listeningPort).toBeNull()
    expect(registeredApps).toHaveLength(1)
    expect(registeredApps[0]?.basePath).toBe('/public/adapter-satori')
    expect(registeredApps[0]?.pluginId).toBe('adapter-satori')
    expect(registeredApps[0]?.hasOnUpgrade).toBe(true)

    const guildResponse = await registeredApps[0]?.fetch(
      new Request('http://127.0.0.1:5140/v1/guild.get', {
        method: 'POST',
        headers: {
          'x-satori-token': TEST_SERVER_TOKEN,
          'content-type': 'application/json',
          'satori-platform': TEST_PLATFORM,
          'satori-user-id': TEST_BOT_ID,
        },
        body: JSON.stringify({ guild_id: 'g-webui-1' }),
      }),
    )
    expect(guildResponse?.status).toBe(200)
    expect(await guildResponse?.json()).toEqual({ id: 'g-webui-1', name: 'Demo Guild' })
    expect(localBot.getGuildCalls).toEqual(['g-webui-1'])

    const userResponse = await registeredApps[0]?.fetch(
      new Request('http://127.0.0.1:5140/v1/user.get', {
        method: 'POST',
        headers: {
          authorization: `Bearer ${TEST_SERVER_TOKEN}`,
          'content-type': 'application/json',
          'satori-platform': TEST_PLATFORM,
          'satori-user-id': TEST_BOT_ID,
        },
        body: JSON.stringify({ user_id: 'u-webui-2' }),
      }),
    )
    expect(userResponse?.status).toBe(200)
    expect(await userResponse?.json()).toEqual({
      id: 'u-webui-2',
      name: 'Demo-u-webui-2',
      is_bot: false,
    })
    expect(localBot.getUserCalls).toEqual(['u-webui-2'])

    await runtime.stop()
    expect(registeredApps[0]?.detached).toBe(true)
  })
})
