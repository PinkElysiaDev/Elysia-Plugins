# 65 · 多通道语音合成插件（`@elysia-ai/plugin-tts`）

> **所属层**：L6 官方通用能力插件（`Elysia-Plugins`）｜**npm 包**：`@elysia-ai/plugin-tts`（`plugins/plugin-tts/`）｜**暴露服务键**：`ctx.tts`

---

## 一、一句话职责与通俗类比

**一句话职责**：将各类主流及自托管语音合成服务（GPT-SoVITS、Fish Speech、CosyVoice、OpenAI Audio Speech、Azure、Edge-TTS 以及任意自定义 HTTP JSON/Form 模板通道）统一抽象为 `ctx.tts` 服务，支持**无头纯音频文件合成（`synthesize()`）**供任意 IM 机器人发送语音消息，同时在挂载 `@elysia-ai/plugin-audio` 时通过**句级并行预合成队列**、**本地 LRU 音频缓存**、**严格密钥脱敏与出站内容审查**把音频平滑送入 `ctx.audio` 的 `voice` 总线（自动触发音乐闪避与 Live2D 口型同步）。

**通俗类比**：把它想象成**既能导出语音文件、又能直连播音台的配音室**：
- 配音室里备着多张声卡预设（`tts__channels`）——平时用温柔声线（GPT-SoVITS），切换人设或活动时一键换成活力声线（Fish Speech）；
- 普通聊天机器人无需本地声卡或 C++ 音频执行器，直接调用 `ctx.tts.synthesize()` 产出音频文件发往 QQ / Telegram / Discord；
- 在直播工作站场景（挂载 `Elysia-Vtuber` 的 `ctx.audio`）下，AI 一口气说出 4 句话时流水线一边播第 1 句、后台已提前把第 2、3 句合成落盘，**句间零冷场卡顿**；若触发打断（Barge-in），队列瞬间清空并中止在途合成。

---

## 二、包归属、服务键与依赖边界

| 维度 | 规范定义 |
|---|---|
| **npm 包与路径** | `@elysia-ai/plugin-tts`（`Elysia-Plugins/plugins/plugin-tts/`，L6） |
| **对外服务键** | `ctx.tts`（`TtsService`） |
| **强依赖（`inject`）** | `['db'] as const`（**无头优先**：不强依赖 `ctx.audio`，普通 Bot 零原生依赖即可运行 `synthesize()`） |
| **可选软探测与热重绑** | `ctx.get('audio', true)`（接入双总线 `voice` 播放队列，监听 `internal/service` 热重绑）、`ctx.get('config', true)`（通过 `ctx.config.getSecret()` 动态解析 `${secret:...}`）、`ctx.get('runtime', true)`（调用 `moderateOutboundText()` 执行 `speak()` / `synthesize()` 文本出站内容审查与密钥脱敏）、`ctx.get('permissions', true)`（经子插件 `plugin-tts:permissions` 自动注册冒号能力位 `tts:speak`（`member`）与 `tts:command.speak`（`admin`））、`ctx.get('commands', true)`（`/tts speak` / `/朗读` **`admin`** 级指令，要求 `tts:command.speak`）、`ctx.get('agent', true)`（注册 `tts.speak` **`member`** 级 AI 语音播报工具，要求 `tts:speak`）、`ctx.get('webui', true)`（监听 `internal/service` 热重绑，注册 10 个 `tts/*` RPC 与只读 Data Explorer 表 `tts__channels`） |
| **写入属主表（1 张）** | `tts__channels`（迁移 Scope：`plugin:tts`） |
| **安全铁律** | `tts__channels` 中**严禁落盘明文 API Key**——所有鉴权 Header/字段只保存 `${secret:tts.<id>}` 引用；鉴权在控制面边界（WebUI RPC `access: 'owner'`）与运行时权限边界（`ctx.permissions` 的 `tts:speak` / `tts:command.speak`）清晰收口，不再在服务方法签名中透传手工 `actor` 参数；所有待朗读/合成文本必须经密钥脱敏与 `ctx.runtime.moderateOutboundText()` 出站审查后方可进入上游合成驱动。 |

---

## 三、核心机制：多通道模板、无头合成、句级流水线与安全边界

### 3.1 通道驱动类型与模板插值

`tts__channels.kind` 支持 4 种标准化驱动，涵盖 99% 本地与云端 TTS：

| `kind` | 说明 | 典型后端 |
|---|---|---|
| `openai-speech` | OpenAI `/v1/audio/speech` 标准 JSON 协议 | OpenAI TTS、One-API、Fish Audio OpenAI 兼容端点 |
| `gpt-sovits` | GPT-SoVITS v2/v3 HTTP 接口（支持参考音频/文本/情绪切换） | 本地或局域网自建 GPT-SoVITS |
| `http-template` | 声明式 HTTP 模板（`method`、`url`、`headers`、`bodyTemplate` 支持 `{{text}}`、`{{voice}}`、`{{speed}}`、`{{emotion}}` 占位符，以及 JSON 响应音频字段提取） | CosyVoice、VITS-Simple-API、Azure、任意自研 HTTP TTS |
| `edge-tts` | 内置微软 Edge 免费神经语音驱动（支持 DNS-Pinning SSRF 防护与时钟偏差 `Sec-MS-GEC` 自动重试，零配置开箱体验） | 开箱默认/降级兜底通道 |

### 3.2 句级流水线与文本预处理

```mermaid
flowchart LR
  IN["输入文本 / 流式文本块\n(支持优先级与可打断标记)"] --> MOD["密钥脱敏 + ctx.runtime 出站审查\n(命中 block 立即拦截)"]
  MOD --> CLEAN["文本净化\n剥离 Markdown/代码块/URL/颜文字\n按中英文标点切分为短句"]
  CLEAN --> CACHE{"命中磁盘 LRU 缓存?\nSHA-256(ver+channelId+rev+voice+fmt+speed+emotion+text)"}
  CACHE -->|"命中"| READY["直接产出本地音频文件路径"]
  CACHE -->|"未命中"| SYNTH["并发预合成池 (默认并发=2)\n按通道超时/重试策略请求合成\n落盘 data/cache/tts/"]
  SYNTH --> READY
  READY --> HEADLESS["synthesize(): 直接返回音频路径/字节"]
  READY --> PLAYQ["speak() + 可选 ctx.audio:\n按原句序送入 voice 总线"]
  PLAYQ -->|"audio/ended(voice)"| NEXT["无缝衔接下一句"]
```

- **在途去重与播放期缓存钉固（Pinning）**：相同缓存键的并发预合成请求自动复用同一在途 Promise（避免高并发重复请求上游计费）；句子落盘入队或播放期间自动通过 `TtsDiskCache.pin()` 钉固对应音频文件，禁止 LRU 淘汰正在排播的音频，播放结束或中止后立即解钉释放；
- **即时打断（Barge-in）**：传入 `interrupt: true` 时，立即中止当前所有在途预合成 `AbortController`、清空等待播报队列并调用 `ctx.audio.stop('voice')`，随后优先播报新语段，避免旧语音滞后串台；
- **单通道激活路由设计**：切换当前默认激活通道使用独立 RPC `tts/setActiveChannel`（传 `{ channelId: string | null }`，避免 REST 空路径段歧义），允许传入 `null` 临时静音停用全局 TTS。

### 3.3 严苛安全护栏、并发控制与 WebUI 控制面

1. **清晰的边界鉴权（移除手工 `actor` 参数）**：`TtsServiceApi` 的通道管理与试听方法（`setActiveChannel`、`createChannel`、`updateChannel`、`deleteChannel`、`testChannel`）不再接收手工 `actor` 参数；WebUI 控制面由各 RPC 的 `access: 'owner'` / `'observer'` 守卫，聊天指令与 Agent 工具由 `ctx.permissions` 的冒号能力位 **`tts:speak`**（`member`）与 **`tts:command.speak`**（`admin`）守卫；
2. **乐观锁 CAS 并发更新**：`updateChannel` 支持可选 `expectedRevision`（缺省为读取到的当前 `revision`），落库执行原子条件更新 `WHERE id = ? AND revision = ?`；若期间通道已被并发修改（`numUpdatedRows === 0` 且行仍存在），抛出 `409 TTS_CHANNEL_CONFLICT`（携带 `expectedRevision` 与 `actualRevision`），严禁静默覆盖；
3. **反掩码密钥外泄校验**：若通道编辑请求携带原密钥引用 `${secret:...}` 且修改了 `endpoint` 的 `origin`（协议 + 主机 + 端口），除非显式传 `isOriginChangeConfirmed: true`，否则拒绝更新（`TTS_CREDENTIAL_LEAK_BLOCKED`），防止攻击者篡改 URL 将原 Bearer Token 骗发至第三方服务器；
4. **可配置出站 SSRF 策略**：通过 `isLoopbackAllowed`（默认 `true`，便于本地 GPT-SoVITS / CosyVoice）、`isPrivateNetworkAllowed`（默认 `false`）与 `isInsecureHttpAllowed`（默认 `false`，公网强制 HTTPS）精细控管，永久禁止 `file://`、云厂商元数据地址 `169.254.169.254` 及链路本地网段；
5. **合成前出站内容审查（`R4-N9`）**：`speak()` 与 `synthesize()` 在发送文本给上游 TTS API 前统一执行密钥脱敏与 `ctx.runtime.moderateOutboundText()` 审查（`redact` 脱敏/替换敏感词、`block` 阻断合成），避免向外部语音云接口或直播间扬声器播报敏感内容；
6. **WebUI 热重绑与 RPC / Data Explorer 清单**：`TtsService` 监听 `internal/service`（`'webui'`）在 `ctx.webui` 延迟挂载或重载时自动重绑只读 Data Explorer 表 `tts__channels`（默认按 `updated_at DESC` 排序）与 10 个 `tts/*` RPC（全部声明 `requiresServices: ['tts']`）：
   - `observer` 只读：`tts/listChannels`（返回 `{ items: TtsChannelRecord[] }`）、`tts/getActiveChannel`（返回 `{ channelId: string | null }`）；
   - `owner` 读写与播控：`tts/createChannel`、`tts/updateChannel`、`tts/deleteChannel`（返回 `{ isDeleted: boolean }`）、`tts/setActiveChannel`（返回 `{ ok: true }`）、`tts/testChannel`、`tts/speak`、`tts/stopCurrent`（返回 `{ ok: true }`）、`tts/clearQueue`（返回 `{ ok: true }`）。

---

## 四、核心 API 与配置 Schema

```ts
import { z } from 'zod'
import { Context, Service } from '@elysia-ai/kernel'

export const TtsChannelKind = {
  OPENAI_SPEECH: 'openai-speech',
  GPT_SOVITS: 'gpt-sovits',
  HTTP_TEMPLATE: 'http-template',
  EDGE_TTS: 'edge-tts',
} as const

export type TtsChannelKind = (typeof TtsChannelKind)[keyof typeof TtsChannelKind]

export type TtsAudioFormat = 'mp3' | 'wav' | 'ogg'

export const TtsPluginConfig = z
  .object({
    activeChannelId: z.string().nullable().default(null),
    cacheDir: z.string().min(1).default('data/cache/tts'),
    maxCacheMb: z.number().int().min(10).max(4_096).default(512),
    maxCacheEntries: z.number().int().min(1).max(50_000).default(2_000),
    prefetchConcurrency: z.number().int().min(1).max(4).default(2),
    maxTextLength: z.number().int().min(50).max(2_000).default(400),
    maxQueueItems: z.number().int().min(1).max(100).default(20),
    requestTimeoutMs: z.number().int().min(1_000).max(60_000).default(15_000),
    maxSegmentPlaybackMs: z.number().int().min(5_000).max(300_000).optional(),
    maxSynthesisRetries: z.number().int().min(0).max(5).default(2),
    isLoopbackAllowed: z.boolean().default(true),
    isPrivateNetworkAllowed: z.boolean().default(false),
    isInsecureHttpAllowed: z.boolean().default(false),
  })
  .strict()

export type TtsPluginConfig = z.infer<typeof TtsPluginConfig>

export interface TtsSpeakOptions {
  readonly text: string
  readonly channelId?: string
  readonly emotion?: string
  readonly speed?: number
  readonly interrupt?: boolean
  readonly priority?: number
  readonly signal?: AbortSignal
}

export interface TtsSynthesizeOptions {
  readonly text: string
  readonly channelId?: string
  readonly emotion?: string
  readonly speed?: number
  readonly signal?: AbortSignal
}

export interface TtsSpeakResult {
  readonly utteranceId: string
  readonly queuedSentences: number
}

export interface TtsChannelCreateInput {
  readonly id: string
  readonly name: string
  readonly kind: TtsChannelKind
  readonly endpoint?: string
  readonly format?: TtsAudioFormat
  readonly enabled?: boolean
  readonly config?: Readonly<Record<string, unknown>>
}

export interface TtsChannelUpdateInput {
  readonly name?: string
  readonly kind?: TtsChannelKind
  readonly endpoint?: string
  readonly format?: TtsAudioFormat
  readonly enabled?: boolean
  readonly config?: Readonly<Record<string, unknown>>
  readonly expectedRevision?: number
  readonly isOriginChangeConfirmed?: boolean
}

export interface TtsChannelRecord {
  readonly id: string
  readonly name: string
  readonly kind: TtsChannelKind
  readonly endpoint: string
  readonly format: TtsAudioFormat
  readonly enabled: boolean
  readonly configJson: string
  readonly revision: number
  readonly createdAt: number
  readonly updatedAt: number
}

export interface TtsSynthesizeResult {
  readonly audioBuffer: Buffer
  readonly filePath: string
  readonly format: TtsAudioFormat
  readonly channelId: string
  readonly text: string
  readonly cacheHit: boolean
}

export interface TtsTestChannelResult {
  readonly ok: boolean
  readonly latencyMs: number
  readonly error?: string
}

export interface TtsServiceApi {
  synthesize(options: TtsSynthesizeOptions): Promise<TtsSynthesizeResult>
  hasLocalAudioPlayback(): boolean
  speak(options: TtsSpeakOptions): Promise<TtsSpeakResult>
  stopCurrent(): Promise<void>
  clearQueue(): Promise<void>
  listChannels(): Promise<readonly TtsChannelRecord[]>
  getChannel(channelId: string): Promise<TtsChannelRecord | null>
  getActiveChannelId(): string | null
  setActiveChannel(channelId: string | null): Promise<void>
  createChannel(input: TtsChannelCreateInput): Promise<TtsChannelRecord>
  updateChannel(channelId: string, patch: TtsChannelUpdateInput): Promise<TtsChannelRecord>
  deleteChannel(channelId: string): Promise<boolean>
  testChannel(channelId: string, sampleText?: string): Promise<TtsTestChannelResult>
}

declare module '@elysia-ai/kernel' {
  interface Context {
    tts: TtsServiceApi
  }
  interface Events {
    'tts/utterance-started'(event: { readonly utteranceId: string; readonly text: string; readonly channelId: string }): void
    'tts/utterance-ended'(event: { readonly utteranceId: string; readonly reason: 'completed' | 'interrupted' | 'error' }): void
  }
}

export class TtsService extends Service implements TtsServiceApi {
  static readonly provide = 'tts' as const
  static readonly inject = ['db'] as const
  static readonly Config = TtsPluginConfig

  private readonly pluginConfig: TtsPluginConfig

  constructor(ctx: Context, config: TtsPluginConfig) {
    super(ctx, TtsService.provide)
    this.pluginConfig = config
  }

  async [Service.init](): Promise<void> {
    this.ctx.logger('plugin-tts').info('tts plugin initialized (cache=%s)', this.pluginConfig.cacheDir)
  }

  async synthesize(_options: TtsSynthesizeOptions): Promise<TtsSynthesizeResult> {
    return {
      audioBuffer: Buffer.alloc(0),
      filePath: '',
      format: 'wav',
      channelId: '',
      text: '',
      cacheHit: false,
    }
  }

  hasLocalAudioPlayback(): boolean {
    return false
  }

  async speak(_options: TtsSpeakOptions): Promise<TtsSpeakResult> {
    return { utteranceId: '', queuedSentences: 0 }
  }

  async stopCurrent(): Promise<void> {}
  async clearQueue(): Promise<void> {}
  async listChannels(): Promise<readonly TtsChannelRecord[]> {
    return []
  }
  async getChannel(_channelId: string): Promise<TtsChannelRecord | null> {
    return null
  }
  getActiveChannelId(): string | null {
    return this.pluginConfig.activeChannelId
  }
  async setActiveChannel(_channelId: string | null): Promise<void> {}
  async createChannel(input: TtsChannelCreateInput): Promise<TtsChannelRecord> {
    const now = Date.now()
    return {
      id: input.id,
      name: input.name,
      kind: input.kind,
      endpoint: input.endpoint ?? '',
      format: input.format ?? 'wav',
      enabled: input.enabled ?? true,
      configJson: JSON.stringify(input.config ?? {}),
      revision: 1,
      createdAt: now,
      updatedAt: now,
    }
  }
  async updateChannel(channelId: string, _patch: TtsChannelUpdateInput): Promise<TtsChannelRecord> {
    const now = Date.now()
    return {
      id: channelId,
      name: channelId,
      kind: TtsChannelKind.EDGE_TTS,
      endpoint: '',
      format: 'wav',
      enabled: true,
      configJson: '{}',
      revision: 2,
      createdAt: now,
      updatedAt: now,
    }
  }
  async deleteChannel(_channelId: string): Promise<boolean> {
    return false
  }
  async testChannel(_channelId: string, _sampleText?: string): Promise<TtsTestChannelResult> {
    return { ok: false, latencyMs: 0, error: 'not-configured' }
  }
}
```

---

## 五、插件专属 Kysely 表结构（Migration Scope: `plugin:tts`）

通过 `@elysia-ai/database` 的 `getDialectColumnTypes(dialect)` 统一生成 SQLite 与 PostgreSQL 16 建表语句：SQLite 下 `enabled` 为 `INTEGER`、`config_json` 为 `TEXT`、时间戳为 `INTEGER`；PostgreSQL 16 下 `enabled` 为 `SMALLINT`、`config_json` 为 `JSONB`（默认 `'{}'::jsonb`）、时间戳为 `BIGINT`。行映射 `mapChannelRowToRecord` 完整透出 `createdAt`（`created_at`），且写入通过 `WHERE id = ? AND revision = ?` 执行乐观锁 CAS 更新，同时通过 `ctx.webui.registerExplorerTable` 向 Data Explorer 注册只读表 `tts__channels`。

```sql
-- 0001_init_tts（SQLite 视图；PostgreSQL 16 下 enabled 为 SMALLINT、config_json 为 JSONB DEFAULT '{}'::jsonb、时间戳为 BIGINT）
CREATE TABLE IF NOT EXISTS tts__channels (
  id          TEXT PRIMARY KEY,
  name        TEXT NOT NULL,
  kind        TEXT NOT NULL CHECK (kind IN ('openai-speech', 'gpt-sovits', 'http-template', 'edge-tts')),
  endpoint    TEXT NOT NULL DEFAULT '',
  format      TEXT NOT NULL DEFAULT 'wav' CHECK (format IN ('mp3', 'wav', 'ogg')),
  enabled     INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
  -- 仅存非敏感参数与 ${secret:...} 引用占位符，严禁明文密钥落库
  config_json TEXT NOT NULL DEFAULT '{}',
  revision    INTEGER NOT NULL DEFAULT 1 CHECK (revision >= 1),
  created_at  INTEGER NOT NULL,
  updated_at  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tts__channels_enabled
  ON tts__channels(enabled, updated_at DESC);
```

---

## 六、关键验收场景

1. **无头合成零音频依赖**：不挂载 `ctx.audio` 时 `hasLocalAudioPlayback()` 返回 `false`，调用 `ctx.tts.synthesize()` 正常生成并缓存音频文件，而 `speak()` 诚实报错（`TTS_AUDIO_UNAVAILABLE`）提示未挂载音频播放插件；
2. **流式无卡顿朗读**：挂载 `ctx.audio` 后传入 3 句长回复，第 1 句开始播放的同时第 2 句完成预合成，句间停顿 `< 80ms`，且播放期间 `ctx.audio` 自动闪避背景音乐、`ctx.live2d` 嘴型同步自然开合；
3. **打断零残留与乐观锁防覆盖**：播报第 1 句中途调用 `speak({ text: '紧急通知', interrupt: true })`，旧队列未播句子与在途 HTTP 请求立即 `Abort`；并发更新同一通道时传入过期的 `expectedRevision` 返回 `409 TTS_CHANNEL_CONFLICT`，不会覆盖最新配置；
4. **密钥、出站审查与控制面热重绑**：通道列表（`tts/listChannels` 返回 `{ items }`）、删除（`tts/deleteChannel` 返回 `{ isDeleted }`）、Data Explorer（`tts__channels`）在 `ctx.webui` 晚挂载或热重载时自动重绑；所有通道响应与错误日志均经 Secret Redactor 扫描，且 `speak()` / `synthesize()` 触发敏感词阻断规则时不会发出上游合成请求。
