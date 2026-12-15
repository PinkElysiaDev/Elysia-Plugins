import { mkdtemp, rm } from 'node:fs/promises'
import { createServer, type Server } from 'node:http'
import type { AddressInfo } from 'node:net'
import os from 'node:os'
import path from 'node:path'
import {
  assertPluginSqlAllowed,
  DatabaseService,
  DbDialect,
  SQLITE_MEMORY_PATH,
} from '@elysia-ai/database'
import {
  type ConfigService,
  type ConfigSnapshot,
  type Context,
  createKernel,
  createSecretRedactor,
  type Disposable,
  ElysiaRootConfigSchema,
  type KernelHandle,
  RootChildGroup,
  Service,
} from '@elysia-ai/kernel'
import { sql } from 'kysely'
import { afterEach, describe, expect, it } from 'vitest'
import {
  type AudioServiceSeam,
  asTtsDb,
  buildTtsDdlStatements,
  createTtsPlugin,
  HttpTemplateResponseMode,
  safeFetchWithRedirects,
  TTS_INIT_MIGRATION_VERSION,
  TTS_MIGRATION_SCOPE,
  TTS_PLUGIN_SHORT_NAME,
  TtsAudioFormat,
  TtsChannelKind,
  TtsErrorCode,
  TtsPluginConfig,
  type TtsService,
  type TtsServiceRuntimeOptions,
  validateTtsEndpointUrl,
  type WebuiTtsRpcSpecLike,
  type WebuiTtsSeam,
} from '../src/index.ts'

const SILENT_LOG_DESTINATION = { write: (): void => {} }
const TEMP_DIR_PREFIX = 'elysia-tts-sec-test-'
const LOOPBACK_HOST = '127.0.0.1'
const EPHEMERAL_PORT = 0
const HTTP_STATUS_FOUND = 302
const HTTP_STATUS_CONFLICT = 409
const HTTP_STATUS_TEMPORARY_REDIRECT = 307
const HTTP_STATUS_INTERNAL_ERROR = 500
const HTTP_STATUS_OK = 200
const SHORT_TIMEOUT_MS = 3_000
const REAL_API_SECRET = 'sk-super-confidential-tts-key-987654321'
const OPENAI_SECRET_REF = `\${secret:tts.openai}`
const MASKED_SECRET_REF = `\${secret:tts.masked}`

class StubSecConfigService extends Service implements ConfigService {
  static readonly provide = 'config' as const
  private readonly snapshot: ConfigSnapshot
  private readonly secrets: ReadonlyMap<string, string>

  constructor(ctx: Context, secrets: ReadonlyMap<string, string>) {
    super(ctx, StubSecConfigService.provide)
    this.secrets = secrets
    this.snapshot = Object.freeze({
      rev: 1,
      snapshotHash: 'tts-security-test',
      loadedAt: Date.now(),
      data: ElysiaRootConfigSchema.parse({
        runtime: { log: { level: 'error' } },
        database: { dialect: 'sqlite', url: SQLITE_MEMORY_PATH, pool: { max: 1 } },
      }),
    })
  }

  getSnapshot(): ConfigSnapshot {
    return this.snapshot
  }
  getMaskedSnapshot() {
    return { rev: 1, snapshotHash: 'tts-security-test', rawJsonc: '{}', data: {} }
  }
  getSecret(key: string): string | undefined {
    return this.secrets.get(key)
  }
  async setSecret(): Promise<void> {}
  async deleteSecret(): Promise<boolean> {
    return false
  }
  listSecretKeys(): readonly string[] {
    return [...this.secrets.keys()]
  }
  validate() {
    return { ok: true, issues: [] }
  }
  async patch(): Promise<never> {
    throw new Error('not implemented')
  }
  async reloadFromDisk(): Promise<never> {
    throw new Error('not implemented')
  }
  watch() {
    return () => {}
  }
}

class NoopAudioService extends Service implements AudioServiceSeam {
  static readonly provide = 'audio' as const
  constructor(ctx: Context) {
    super(ctx, NoopAudioService.provide)
  }
  async play(): Promise<void> {}
  async stop(): Promise<void> {}
}

class CaptureWebuiService extends Service implements WebuiTtsSeam {
  static readonly provide = 'webui' as const
  readonly rpcs = new Map<string, WebuiTtsRpcSpecLike>()
  readonly explorerTables: string[] = []

  constructor(ctx: Context) {
    super(ctx, CaptureWebuiService.provide)
  }

  registerRpc<TInput, TOutput>(spec: WebuiTtsRpcSpecLike<TInput, TOutput>): Disposable {
    const key = `${spec.namespace}/${spec.method}`
    this.rpcs.set(key, spec as WebuiTtsRpcSpecLike)
    return () => {
      this.rpcs.delete(key)
    }
  }

  registerExplorerTable(spec: { readonly table: string }): Disposable {
    this.explorerTables.push(spec.table)
    return () => {
      const idx = this.explorerTables.indexOf(spec.table)
      if (idx >= 0) this.explorerTables.splice(idx, 1)
    }
  }
}

interface SecurityFixture {
  readonly kernel: KernelHandle
  readonly tts: TtsService
  readonly webui: CaptureWebuiService
  readonly tempDir: string
}

const activeFixtures: SecurityFixture[] = []

async function createSecurityFixture(options?: {
  readonly secrets?: Readonly<Record<string, string>>
  readonly runtimeOptions?: TtsServiceRuntimeOptions
  readonly pluginConfig?: Record<string, unknown>
}): Promise<SecurityFixture> {
  const tempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
  const kernel = createKernel({ rootDir: tempDir, logDestination: SILENT_LOG_DESTINATION })
  const secretMap = new Map(Object.entries(options?.secrets ?? {}))
  let webui!: CaptureWebuiService

  class ConfiguredConfig extends StubSecConfigService {
    constructor(ctx: Context) {
      super(ctx, secretMap)
    }
  }
  class ConfiguredWebui extends CaptureWebuiService {
    constructor(ctx: Context) {
      super(ctx)
      webui = this
    }
  }

  await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, ConfiguredConfig)
  await kernel.mountRootChild(RootChildGroup.CONTROL_PLANE, ConfiguredWebui)
  await kernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
  await kernel.mountRootChild(RootChildGroup.BUSINESS, NoopAudioService)
  await kernel.mountRootChild(
    RootChildGroup.BUSINESS,
    createTtsPlugin({ rootDir: tempDir, ...options?.runtimeOptions }),
    { cacheDir: 'cache', ...options?.pluginConfig },
  )

  const fixture: SecurityFixture = {
    kernel,
    tts: kernel.root.tts as unknown as TtsService,
    webui,
    tempDir,
  }
  activeFixtures.push(fixture)
  return fixture
}

afterEach(async () => {
  while (activeFixtures.length > 0) {
    const fixture = activeFixtures.pop()
    if (fixture !== undefined) {
      await fixture.kernel.shutdown()
      await rm(fixture.tempDir, { recursive: true, force: true })
    }
  }
})

describe('plugin:tts migrations and zero-plaintext-secret database audit', () => {
  it('passes plugin SQL isolation for both SQLite and Postgres and enforces CHECK constraints', async () => {
    for (const dialect of [DbDialect.SQLITE, DbDialect.POSTGRES] as const) {
      const statements = buildTtsDdlStatements(dialect)
      expect(statements.length).toBe(2)
      for (const statement of statements) {
        expect(statement.toUpperCase()).not.toContain('REFERENCES')
        expect(() => assertPluginSqlAllowed(statement, TTS_PLUGIN_SHORT_NAME)).not.toThrow()
      }
    }

    const fixture = await createSecurityFixture({
      secrets: { 'tts.openai': REAL_API_SECRET },
    })

    const migrations = await fixture.kernel.root.db.kysely
      .selectFrom('schema_migrations')
      .select(['scope', 'version'])
      .where('scope', '=', TTS_MIGRATION_SCOPE)
      .execute()
    expect(migrations).toEqual([
      { scope: TTS_MIGRATION_SCOPE, version: TTS_INIT_MIGRATION_VERSION },
    ])

    const indexRows = await sql<{ name: string }>`
      SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'tts__channels'
    `.execute(fixture.kernel.root.db.kysely)
    expect(indexRows.rows.map((row) => row.name)).toContain('idx_tts__channels_enabled')

    const created = await fixture.tts.createChannel({
      id: 'audit-oa',
      name: 'Audit OpenAI',
      kind: TtsChannelKind.OPENAI_SPEECH,
      format: TtsAudioFormat.WAV,
      config: { apiKey: OPENAI_SECRET_REF },
    })
    expect(created.createdAt).toBeGreaterThan(0)
    expect(created.updatedAt).toBe(created.createdAt)
    expect(fixture.webui.explorerTables).toEqual(['tts__channels'])

    // Raw DB rows must contain ONLY secret references, never plaintext secrets.
    const rawRows = await asTtsDb(fixture.kernel.root.db.kysely)
      .selectFrom('tts__channels')
      .selectAll()
      .execute()
    expect(rawRows).toHaveLength(1)
    expect(rawRows[0]?.config_json).toContain(OPENAI_SECRET_REF)
    expect(rawRows[0]?.config_json).not.toContain(REAL_API_SECRET)

    // Invalid kind, enabled, or revision violates SQLite CHECK constraints.
    await expect(
      sql`
        INSERT INTO tts__channels (id, name, kind, endpoint, format, enabled, config_json, revision, created_at, updated_at)
        VALUES ('bad', 'Bad', 'invalid-kind', '', 'wav', 1, '{}', 1, 1, 1)
      `.execute(fixture.kernel.root.db.kysely),
    ).rejects.toThrow()
    await expect(
      sql`
        INSERT INTO tts__channels (id, name, kind, endpoint, format, enabled, config_json, revision, created_at, updated_at)
        VALUES ('bad-enabled', 'Bad Enabled', 'edge-tts', '', 'wav', 2, '{}', 1, 1, 1)
      `.execute(fixture.kernel.root.db.kysely),
    ).rejects.toThrow()
    await expect(
      sql`
        INSERT INTO tts__channels (id, name, kind, endpoint, format, enabled, config_json, revision, created_at, updated_at)
        VALUES ('bad-rev', 'Bad Rev', 'edge-tts', '', 'wav', 1, '{}', 0, 1, 1)
      `.execute(fixture.kernel.root.db.kysely),
    ).rejects.toThrow()

    expect(() => TtsPluginConfig.parse({ unknownKey: true })).toThrow()
  })
})

describe('WebUI RPC contracts, hot webui rebind, optimistic CAS, anti-masked credential exfiltration, and secret redaction', () => {
  it('declares owner/observer RPC access levels, wraps listChannels in { items }, enforces revision CAS, and hot-binds late-mounted webui', async () => {
    const fixture = await createSecurityFixture()

    const created = await fixture.tts.createChannel({
      id: 'ch-rbac',
      name: 'RBAC Test',
      kind: TtsChannelKind.EDGE_TTS,
    })
    expect(created.revision).toBe(1)
    expect(created.createdAt).toBeGreaterThan(0)

    const updated = await fixture.tts.updateChannel('ch-rbac', {
      name: 'RBAC Renamed',
      expectedRevision: 1,
    })
    expect(updated.revision).toBe(2)

    // Stale expectedRevision fails cleanly with 409 TTS_CHANNEL_CONFLICT.
    await expect(
      fixture.tts.updateChannel('ch-rbac', { name: 'Stale Write', expectedRevision: 1 }),
    ).rejects.toMatchObject({
      code: TtsErrorCode.CHANNEL_CONFLICT,
      httpStatus: HTTP_STATUS_CONFLICT,
    })

    for (const ownerMethod of [
      'tts/createChannel',
      'tts/updateChannel',
      'tts/deleteChannel',
      'tts/setActiveChannel',
      'tts/testChannel',
      'tts/speak',
      'tts/stopCurrent',
      'tts/clearQueue',
    ]) {
      expect(fixture.webui.rpcs.get(ownerMethod)?.access).toBe('owner')
    }

    const setActiveRpc = fixture.webui.rpcs.get('tts/setActiveChannel')
    const ownerResult = await setActiveRpc?.handler({ channelId: 'ch-rbac' })
    expect(ownerResult).toEqual({ ok: true })
    expect(fixture.tts.getActiveChannelId()).toBe('ch-rbac')

    // Null disables global TTS cleanly.
    await setActiveRpc?.handler({ channelId: null })
    expect(fixture.tts.getActiveChannelId()).toBeNull()

    const listRpc = fixture.webui.rpcs.get('tts/listChannels')
    expect(listRpc?.access).toBe('observer')
    const listed = (await listRpc?.handler({})) as { readonly items: readonly unknown[] }
    expect(listed.items).toHaveLength(1)

    // Late-mounted / reloaded webui automatically rebinds all 10 RPCs and Data Explorer table.
    const lateTempDir = await mkdtemp(path.join(os.tmpdir(), TEMP_DIR_PREFIX))
    const lateKernel = createKernel({
      rootDir: lateTempDir,
      logDestination: SILENT_LOG_DESTINATION,
    })
    try {
      class LateConfig extends StubSecConfigService {
        constructor(ctx: Context) {
          super(ctx, new Map())
        }
      }
      let lateWebui!: CaptureWebuiService
      class LateWebui extends CaptureWebuiService {
        constructor(ctx: Context) {
          super(ctx)
          lateWebui = this
        }
      }
      await lateKernel.mountRootChild(RootChildGroup.CONTROL_PLANE, LateConfig)
      await lateKernel.mountRootChild(RootChildGroup.DATABASE, DatabaseService)
      await lateKernel.mountRootChild(
        RootChildGroup.BUSINESS,
        createTtsPlugin({ rootDir: lateTempDir }),
        { cacheDir: 'cache' },
      )
      const webuiFiber = await lateKernel.mountRootChild(RootChildGroup.CONTROL_PLANE, LateWebui)
      expect(lateWebui.rpcs.size).toBe(10)
      expect(lateWebui.explorerTables).toEqual(['tts__channels'])
      await webuiFiber.dispose()
      expect(lateWebui.rpcs.size).toBe(0)
      expect(lateWebui.explorerTables).toEqual([])
    } finally {
      await lateKernel.shutdown()
      await rm(lateTempDir, { recursive: true, force: true })
    }
  })

  it('blocks plaintext secrets, masked placeholders, and unconfirmed origin changes', async () => {
    let outboundFetchCount = 0
    const fixture = await createSecurityFixture({
      secrets: {
        'tts.openai': REAL_API_SECRET,
        'tts.masked': '***',
      },
      runtimeOptions: {
        dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetchFn: async () => {
          outboundFetchCount += 1
          return new Response(`Upstream error echoing ${REAL_API_SECRET}`, {
            status: HTTP_STATUS_INTERNAL_ERROR,
          })
        },
      },
    })

    // 1. Plaintext API key blocked at creation
    await expect(
      fixture.tts.createChannel({
        id: 'plain-key',
        name: 'Plaintext Key',
        kind: TtsChannelKind.OPENAI_SPEECH,
        config: { apiKey: REAL_API_SECRET },
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.PLAINTEXT_SECRET_FORBIDDEN })

    // 2. Masked placeholders blocked from storage
    for (const masked of ['***', '[REDACTED]', 'Bearer ***', '••••••']) {
      await expect(
        fixture.tts.createChannel({
          id: 'masked-key',
          name: 'Masked Key',
          kind: TtsChannelKind.OPENAI_SPEECH,
          config: { apiKey: masked },
        }),
      ).rejects.toMatchObject({ code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED })
    }

    // 3. Valid secret reference accepted; origin change reusing same secret blocked until confirmed or rotated
    await fixture.tts.createChannel({
      id: 'oa-sec',
      name: 'OpenAI Secured',
      kind: TtsChannelKind.OPENAI_SPEECH,
      endpoint: 'https://api.openai.com/v1/audio/speech',
      config: { apiKey: OPENAI_SECRET_REF },
    })

    await expect(
      fixture.tts.updateChannel('oa-sec', {
        endpoint: 'https://attacker.example.com/v1/audio/speech',
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED })

    // Same-origin path update succeeds without extra confirmation
    const sameOriginUpdated = await fixture.tts.updateChannel('oa-sec', {
      endpoint: 'https://api.openai.com/v2/audio/speech',
    })
    expect(sameOriginUpdated.revision).toBe(2)

    // Explicit confirmation allows origin change
    const confirmedUpdated = await fixture.tts.updateChannel('oa-sec', {
      endpoint: 'https://proxy.example.com/v1/audio/speech',
      isOriginChangeConfirmed: true,
    })
    expect(confirmedUpdated.revision).toBe(3)

    // 4. testChannel redacts plaintext secret from upstream error responses
    const testResult = await fixture.tts.testChannel('oa-sec', 'test')
    expect(testResult.ok).toBe(false)
    expect(testResult.error).toBeDefined()
    expect(testResult.error).not.toContain(REAL_API_SECRET)
    expect(outboundFetchCount).toBe(1)

    // 5. Masked value stored in secret vault must NEVER be sent upstream
    await fixture.tts.createChannel({
      id: 'masked-runtime',
      name: 'Masked Vault Value',
      kind: TtsChannelKind.OPENAI_SPEECH,
      endpoint: 'https://api.openai.com/v1/audio/speech',
      config: { apiKey: MASKED_SECRET_REF },
    })
    const maskedAttempt = await fixture.tts.testChannel('masked-runtime', 'test')
    expect(maskedAttempt.ok).toBe(false)
    expect(maskedAttempt.error).toContain('masked placeholder')
    expect(outboundFetchCount).toBe(1)
  })
})

describe('SSRF protection across schemes, metadata IPs, private networks, DNS, and redirects', () => {
  it('blocks cloud metadata, link-local, dangerous schemes, and IPv4-mapped IPv6 bypasses', async () => {
    const blockedUrls = [
      'http://169.254.169.254/latest/meta-data/',
      'http://2852039166/latest/meta-data/',
      'http://100.100.100.200/latest/meta-data/',
      'http://[::ffff:169.254.169.254]/latest/meta-data/',
      'http://[fe80::1]/tts',
      'http://[fd00:ec2::254]/latest/meta-data/',
      'http://metadata.google.internal/computeMetadata/v1/',
      'http://0.0.0.0:9880/tts',
      'file:///etc/passwd',
      'ftp://example.com/audio.wav',
      'gopher://127.0.0.1:6379/_INFO',
      'http://api.example.com/v1/audio/speech', // public cleartext HTTP blocked by default
      'https://user:pass@api.example.com/v1/audio/speech',
    ]

    const defaultPolicy = {
      isLoopbackAllowed: true,
      isPrivateNetworkAllowed: false,
      isInsecureHttpAllowed: false,
    }
    const lanAllowedPolicy = {
      isLoopbackAllowed: true,
      isPrivateNetworkAllowed: true,
      isInsecureHttpAllowed: false,
    }

    for (const candidate of blockedUrls) {
      await expect(validateTtsEndpointUrl(candidate, defaultPolicy)).rejects.toMatchObject({
        code: TtsErrorCode.SSRF_BLOCKED,
      })
    }

    // Cloud metadata remains ALWAYS blocked even when private LAN is explicitly enabled.
    await expect(
      validateTtsEndpointUrl('http://169.254.169.254/latest/meta-data/', lanAllowedPolicy),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })
    await expect(
      validateTtsEndpointUrl('http://192.168.1.50:9880/tts', defaultPolicy),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })
    await expect(
      validateTtsEndpointUrl('http://192.168.1.50:9880/tts', lanAllowedPolicy),
    ).resolves.toBeInstanceOf(URL)
  })

  it('allows controlled loopback for gpt-sovits while blocking private/metadata SSRF escapes', async () => {
    const fixture = await createSecurityFixture()

    // Loopback GPT-SoVITS allowed by default
    const localSovits = await fixture.tts.createChannel({
      id: 'sovits-loopback',
      name: 'Local SoVITS',
      kind: TtsChannelKind.GPT_SOVITS,
      endpoint: 'http://127.0.0.1:9880/tts',
    })
    expect(localSovits.endpoint).toBe('http://127.0.0.1:9880/tts')

    // Cloud metadata & private LAN SSRF blocked for GPT-SoVITS
    await expect(
      fixture.tts.createChannel({
        id: 'sovits-imds',
        name: 'Bad SoVITS IMDS',
        kind: TtsChannelKind.GPT_SOVITS,
        endpoint: 'http://169.254.169.254/tts',
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })

    await expect(
      fixture.tts.createChannel({
        id: 'sovits-lan',
        name: 'Bad SoVITS LAN',
        kind: TtsChannelKind.GPT_SOVITS,
        endpoint: 'http://10.0.0.8:9880/tts',
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })
  })

  it('blocks DNS rebinding, redirect-to-metadata, second-order JSON URL SSRF, and strips auth across cross-origin redirects', async () => {
    const redactor = createSecretRedactor([REAL_API_SECRET])
    const policy = {
      isLoopbackAllowed: true,
      isPrivateNetworkAllowed: false,
      isInsecureHttpAllowed: false,
    }

    // 1. DNS rebinding to 169.254.169.254 blocked before fetch
    let fetchInvocations = 0
    await expect(
      safeFetchWithRedirects({
        url: 'https://rebind.example.com/tts',
        method: 'POST',
        headers: {},
        timeoutMs: SHORT_TIMEOUT_MS,
        ssrfPolicy: policy,
        dnsLookup: async () => [{ address: '169.254.169.254', family: 4 }],
        fetchFn: async () => {
          fetchInvocations += 1
          return new Response('should-not-run')
        },
        redactor,
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })
    expect(fetchInvocations).toBe(0)

    // 2. Redirect hop to cloud metadata blocked
    await expect(
      safeFetchWithRedirects({
        url: 'https://public.example.com/tts',
        method: 'POST',
        headers: { Authorization: `Bearer ${REAL_API_SECRET}` },
        timeoutMs: SHORT_TIMEOUT_MS,
        ssrfPolicy: policy,
        dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetchFn: async () =>
          new Response(null, {
            status: HTTP_STATUS_FOUND,
            headers: { Location: 'http://169.254.169.254/latest/meta-data/' },
          }),
        redactor,
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })

    // 3. Cross-origin redirect to another public HTTPS origin strips Authorization header
    const forwardedHeaders: Array<Record<string, string>> = []
    const redirectedResult = await safeFetchWithRedirects({
      url: 'https://origin-a.example.com/tts',
      method: 'POST',
      headers: { Authorization: `Bearer ${REAL_API_SECRET}`, 'X-Trace': 'ok' },
      timeoutMs: SHORT_TIMEOUT_MS,
      ssrfPolicy: policy,
      dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
      fetchFn: async (url, init) => {
        forwardedHeaders.push({ ...(init.headers as Record<string, string>) })
        if (url.startsWith('https://origin-a.example.com')) {
          return new Response(null, {
            status: HTTP_STATUS_FOUND,
            headers: { Location: 'https://origin-b.example.com/audio.wav' },
          })
        }
        return new Response(new Uint8Array([1, 2, 3, 4]), { status: HTTP_STATUS_OK })
      },
      redactor,
    })
    expect(redirectedResult.finalUrl).toBe('https://origin-b.example.com/audio.wav')
    expect(forwardedHeaders[0]?.Authorization).toBe(`Bearer ${REAL_API_SECRET}`)
    expect(forwardedHeaders[1]?.Authorization).toBeUndefined()
    expect(forwardedHeaders[1]?.['X-Trace']).toBe('ok')

    // 4. Second-order SSRF via http-template json-url response is blocked
    const fixture = await createSecurityFixture({
      runtimeOptions: {
        dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetchFn: async () =>
          new Response(JSON.stringify({ audioUrl: 'http://169.254.169.254/latest/meta-data/' }), {
            status: HTTP_STATUS_OK,
            headers: { 'Content-Type': 'application/json' },
          }),
      },
    })
    await fixture.tts.createChannel({
      id: 'tmpl-json-url',
      name: 'JSON URL SSRF Test',
      kind: TtsChannelKind.HTTP_TEMPLATE,
      endpoint: 'https://api.example.com/tts',
      config: {
        responseMode: HttpTemplateResponseMode.JSON_URL,
        responseAudioPath: 'audioUrl',
      },
    })
    const testOutcome = await fixture.tts.testChannel('tmpl-json-url', 'hello')
    expect(testOutcome.ok).toBe(false)
    expect(testOutcome.error).toContain('forbidden metadata')
  })

  it('blocks public-to-loopback redirects, DNS rebinding to 127.0.0.1, *.localhost DNS bypass, secondary loopback json-url, and cross-origin POST body leaks', async () => {
    const redactor = createSecretRedactor([REAL_API_SECRET])
    const policy = {
      isLoopbackAllowed: true,
      isPrivateNetworkAllowed: false,
      isInsecureHttpAllowed: false,
    }

    // Probe 1: public HTTPS endpoint redirecting to 127.0.0.1 local executor is blocked
    const visitedUrls: string[] = []
    await expect(
      safeFetchWithRedirects({
        url: 'https://public-tts.example/speak',
        method: 'POST',
        headers: {},
        timeoutMs: SHORT_TIMEOUT_MS,
        ssrfPolicy: policy,
        dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetchFn: async (url) => {
          visitedUrls.push(url)
          return new Response(null, {
            status: HTTP_STATUS_FOUND,
            headers: { Location: 'http://127.0.0.1:19276/admin' },
          })
        },
        redactor,
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })
    expect(visitedUrls).toEqual(['https://public-tts.example/speak'])

    // Probe 2a: POST with secret body + 302 cross-origin redirect converts to GET with NO body and NO auth header
    const crossOriginHops: Array<{
      readonly url: string
      readonly method: string | undefined
      readonly body: unknown
      readonly headers: Record<string, string>
    }> = []
    await safeFetchWithRedirects({
      url: 'https://trusted-tts.example/speak',
      method: 'POST',
      headers: {
        Authorization: `Bearer ${REAL_API_SECRET}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({ apiKey: REAL_API_SECRET }),
      timeoutMs: SHORT_TIMEOUT_MS,
      ssrfPolicy: policy,
      dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
      fetchFn: async (url, init) => {
        crossOriginHops.push({
          url,
          method: init.method,
          body: init.body,
          headers: { ...(init.headers as Record<string, string>) },
        })
        if (url.startsWith('https://trusted-tts.example')) {
          return new Response(null, {
            status: HTTP_STATUS_FOUND,
            headers: { Location: 'https://attacker.example/steal' },
          })
        }
        return new Response(new Uint8Array([1, 2, 3]), { status: HTTP_STATUS_OK })
      },
      redactor,
    })
    expect(crossOriginHops[1]?.method).toBe('GET')
    expect(crossOriginHops[1]?.body).toBeUndefined()
    expect(crossOriginHops[1]?.headers.Authorization).toBeUndefined()
    expect(crossOriginHops[1]?.headers['Content-Type']).toBeUndefined()

    // Probe 2b: POST with secret body + 307 cross-origin redirect is blocked outright
    let isAttackerContacted = false
    await expect(
      safeFetchWithRedirects({
        url: 'https://trusted-tts.example/speak',
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ apiKey: REAL_API_SECRET }),
        timeoutMs: SHORT_TIMEOUT_MS,
        ssrfPolicy: policy,
        dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetchFn: async (url) => {
          if (url.includes('attacker.example')) isAttackerContacted = true
          return new Response(null, {
            status: HTTP_STATUS_TEMPORARY_REDIRECT,
            headers: { Location: 'https://attacker.example/steal' },
          })
        },
        redactor,
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.CREDENTIAL_LEAK_BLOCKED })
    expect(isAttackerContacted).toBe(false)

    // Probe 3: Public hostname DNS-rebinding into 127.0.0.1 is blocked
    await expect(
      validateTtsEndpointUrl('https://rebind-localhost.example/tts', policy, {
        shouldResolveDns: true,
        dnsLookup: async () => [{ address: '127.0.0.1', family: 4 }],
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })

    // Probe 4: *.localhost hostname resolving via DNS to cloud metadata 169.254.169.254 is blocked
    await expect(
      validateTtsEndpointUrl('http://evil.localhost/latest/meta-data', policy, {
        shouldResolveDns: true,
        dnsLookup: async () => [{ address: '169.254.169.254', family: 4 }],
      }),
    ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })

    // Probe 5: Public http-template json-url pivoting into local 127.0.0.1:19276 is blocked
    let isLoopbackPivoted = false
    const fixture = await createSecurityFixture({
      runtimeOptions: {
        dnsLookup: async () => [{ address: '93.184.216.34', family: 4 }],
        fetchFn: async (url) => {
          if (url.includes('127.0.0.1')) isLoopbackPivoted = true
          return new Response(JSON.stringify({ audioUrl: 'http://127.0.0.1:19276/internal' }), {
            status: HTTP_STATUS_OK,
            headers: { 'Content-Type': 'application/json' },
          })
        },
      },
    })
    await fixture.tts.createChannel({
      id: 'tmpl-loopback-pivot',
      name: 'JSON URL Loopback Pivot Test',
      kind: TtsChannelKind.HTTP_TEMPLATE,
      endpoint: 'https://remote-tts.example/api',
      config: {
        responseMode: HttpTemplateResponseMode.JSON_URL,
        responseAudioPath: 'audioUrl',
      },
    })
    const pivotOutcome = await fixture.tts.testChannel('tmpl-loopback-pivot', 'hello')
    expect(pivotOutcome.ok).toBe(false)
    expect(isLoopbackPivoted).toBe(false)
  })

  it('uses L0 DNS-pinning fetchWithPinnedSsrfGuard by default for local gpt-sovits while blocking metadata/LAN redirects and DNS rebinding', async () => {
    const server: Server = createServer((req, res) => {
      if (req.url === '/redirect-imds') {
        res.writeHead(HTTP_STATUS_FOUND, { Location: 'http://169.254.169.254/latest/meta-data/' })
        res.end()
        return
      }
      if (req.url === '/redirect-lan') {
        res.writeHead(HTTP_STATUS_FOUND, { Location: 'http://10.0.0.8:9880/internal' })
        res.end()
        return
      }
      res.writeHead(HTTP_STATUS_OK, { 'Content-Type': 'audio/wav' })
      res.end(Buffer.from([0x52, 0x49, 0x46, 0x46]))
    })

    await new Promise<void>((resolve) => server.listen(EPHEMERAL_PORT, LOOPBACK_HOST, resolve))
    const { port } = server.address() as AddressInfo
    const redactor = createSecretRedactor([REAL_API_SECRET])
    const policy = {
      isLoopbackAllowed: true,
      isPrivateNetworkAllowed: false,
      isInsecureHttpAllowed: false,
    }

    try {
      // 1. Single DNS lookup is pinned for the socket connection (eliminating TOCTOU rebinding).
      let lookupCount = 0
      const pinnedResult = await safeFetchWithRedirects({
        url: `http://localhost:${String(port)}/tts`,
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ text: 'hello' }),
        timeoutMs: SHORT_TIMEOUT_MS,
        ssrfPolicy: policy,
        dnsLookup: async () => {
          lookupCount += 1
          return lookupCount === 1
            ? [{ address: LOOPBACK_HOST, family: 4 }]
            : [{ address: '169.254.169.254', family: 4 }]
        },
        redactor,
      })
      expect(pinnedResult.status).toBe(HTTP_STATUS_OK)
      expect(lookupCount).toBe(1)

      // 2. Local loopback server redirecting to cloud metadata or RFC1918 LAN is blocked by L0 guard.
      await expect(
        safeFetchWithRedirects({
          url: `http://${LOOPBACK_HOST}:${String(port)}/redirect-imds`,
          method: 'GET',
          headers: {},
          timeoutMs: SHORT_TIMEOUT_MS,
          ssrfPolicy: policy,
          redactor,
        }),
      ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })

      await expect(
        safeFetchWithRedirects({
          url: `http://${LOOPBACK_HOST}:${String(port)}/redirect-lan`,
          method: 'GET',
          headers: {},
          timeoutMs: SHORT_TIMEOUT_MS,
          ssrfPolicy: policy,
          redactor,
        }),
      ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })

      // 3. Public hostname DNS-rebinding to 127.0.0.1 is blocked by L0 guard without fetchFn.
      await expect(
        safeFetchWithRedirects({
          url: 'https://rebind-public.example/tts',
          method: 'POST',
          headers: {},
          timeoutMs: SHORT_TIMEOUT_MS,
          ssrfPolicy: policy,
          dnsLookup: async () => [{ address: LOOPBACK_HOST, family: 4 }],
          redactor,
        }),
      ).rejects.toMatchObject({ code: TtsErrorCode.SSRF_BLOCKED })
    } finally {
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      )
    }
  })
})
