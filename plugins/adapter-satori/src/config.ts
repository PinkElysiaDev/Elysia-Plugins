/**
 * Synchronous Zod v4 tri-mode configuration schema (`client` / `server` / `both`)
 * for `@elysia-ai/plugin-adapter-satori`.
 */

import { z } from 'zod'
import {
  DEFAULT_SATORI_BASE_PATH,
  DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS,
  DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS,
  DEFAULT_SATORI_HOST,
  DEFAULT_SATORI_MAX_BUFFERED_EVENTS,
  DEFAULT_SATORI_MAX_JSON_BODY_BYTES,
  DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES,
  DEFAULT_SATORI_MAX_PROXY_BYTES,
  DEFAULT_SATORI_PORT,
  DEFAULT_SATORI_PROXY_TIMEOUT_MS,
  DEFAULT_SATORI_REPLAY_WINDOW_MS,
  DEFAULT_SATORI_REQUEST_TIMEOUT_MS,
} from './satori/index.ts'

const KIBIBYTE = 1024
const MIN_PORT = 0
const MAX_PORT = 65_535
const MIN_REPLAY_WINDOW_MS = 1_000
const MAX_REPLAY_WINDOW_MS = 1_800_000
const MIN_BUFFERED_EVENTS = 1
const MAX_BUFFERED_EVENTS = 50_000
const MIN_BYTES = KIBIBYTE
const MIN_TIMEOUT_MS = 500
const MIN_HEARTBEAT_INTERVAL_MS = 1_000
const MAX_PLATFORM_PREFIX_LENGTH = 32
const MIN_TOKEN_LENGTH = 16
const ALLOWED_ENDPOINT_PROTOCOLS: ReadonlySet<string> = new Set(['http:', 'https:', 'ws:', 'wss:'])
const SERVER_TOKEN_REQUIRED_ERROR = 'Satori 服务端模式需要填写访问令牌'
const CLIENT_ENDPOINT_REQUIRED_ERROR = 'Satori 客户端模式需要填写 http(s):// 或 ws(s):// 连接地址'
const CLIENT_TOKEN_REQUIRED_ERROR = 'Satori 客户端模式需要填写访问令牌'

/**
 * Supported operating modes for `@elysia-ai/plugin-adapter-satori` (`as const` union).
 */
export const SatoriAdapterMode = {
  CLIENT: 'client',
  SERVER: 'server',
  BOTH: 'both',
} as const

/** Union of all valid {@link SatoriAdapterMode} string literals. */
export type SatoriAdapterMode = (typeof SatoriAdapterMode)[keyof typeof SatoriAdapterMode]

/**
 * Nested server configuration schema for `@elysia-ai/plugin-adapter-satori`.
 *
 * Supports dynamic port `0` and marks `token` with `.meta({ secret: true })`.
 */
export const SatoriAdapterServerConfigSchema = z
  .object({
    host: z.string().min(1).default(DEFAULT_SATORI_HOST).meta({ title: '监听地址' }),
    port: z
      .number()
      .int()
      .min(MIN_PORT)
      .max(MAX_PORT)
      .default(DEFAULT_SATORI_PORT)
      .meta({ title: '监听端口' }),
    basePath: z.string().default(DEFAULT_SATORI_BASE_PATH).meta({ title: '基础路径' }),
    mountOnWebui: z.boolean().default(false).meta({ title: '复用 WebUI 端口挂载' }),
    token: z.string().trim().min(MIN_TOKEN_LENGTH).optional().meta({
      title: '服务端鉴权令牌',
      secret: true,
      secretKeyHint: 'satori_server_token',
    }),
    replayWindowMs: z
      .number()
      .int()
      .min(MIN_REPLAY_WINDOW_MS)
      .max(MAX_REPLAY_WINDOW_MS)
      .default(DEFAULT_SATORI_REPLAY_WINDOW_MS)
      .meta({ title: '事件回放窗口', unit: 'ms' }),
    maxBufferedEvents: z
      .number()
      .int()
      .min(MIN_BUFFERED_EVENTS)
      .max(MAX_BUFFERED_EVENTS)
      .default(DEFAULT_SATORI_MAX_BUFFERED_EVENTS)
      .meta({ title: '最大缓冲事件数' }),
    maxJsonBodyBytes: z
      .number()
      .int()
      .min(MIN_BYTES)
      .default(DEFAULT_SATORI_MAX_JSON_BODY_BYTES)
      .meta({ title: 'JSON 请求体上限', unit: 'bytes' }),
    maxMultipartBodyBytes: z
      .number()
      .int()
      .min(MIN_BYTES)
      .default(DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES)
      .meta({ title: '文件上传请求体上限', unit: 'bytes' }),
    proxyUrlAllowlist: z.array(z.url()).default([]).meta({ title: '媒体代理允许的 URL 白名单' }),
    maxProxyBytes: z
      .number()
      .int()
      .min(MIN_BYTES)
      .default(DEFAULT_SATORI_MAX_PROXY_BYTES)
      .meta({ title: '媒体代理大小上限', unit: 'bytes' }),
    proxyTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .default(DEFAULT_SATORI_PROXY_TIMEOUT_MS)
      .meta({ title: '媒体代理超时', unit: 'ms' }),
  })
  .strict()

/**
 * Nested client configuration schema for `@elysia-ai/plugin-adapter-satori`.
 *
 * Marks `token` with `.meta({ secret: true })`.
 */
export const SatoriAdapterClientConfigSchema = z
  .object({
    endpoint: z.url().optional().meta({
      title: 'Satori 服务端端点 URL',
      placeholder: 'http://127.0.0.1:5500/v1',
    }),
    token: z.string().trim().min(MIN_TOKEN_LENGTH).optional().meta({
      title: '客户端鉴权令牌',
      secret: true,
      secretKeyHint: 'satori_client_token',
    }),
    platformPrefix: z
      .string()
      .min(1)
      .max(MAX_PLATFORM_PREFIX_LENGTH)
      .optional()
      .meta({ title: '平台标识前缀' }),
    heartbeatIntervalMs: z
      .number()
      .int()
      .min(MIN_HEARTBEAT_INTERVAL_MS)
      .default(DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS)
      .meta({ title: '心跳发送间隔', unit: 'ms' }),
    heartbeatTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .default(DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS)
      .meta({ title: '心跳响应超时', unit: 'ms' }),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .default(DEFAULT_SATORI_REQUEST_TIMEOUT_MS)
      .meta({ title: '接口请求超时', unit: 'ms' }),
  })
  .strict()

function hasAllowedEndpointScheme(rawUrl: string): boolean {
  try {
    return ALLOWED_ENDPOINT_PROTOCOLS.has(new URL(rawUrl).protocol)
  } catch {
    return false
  }
}

/**
 * Complete synchronous Zod v4 configuration schema for `@elysia-ai/plugin-adapter-satori`.
 *
 * Uses `.prefault({})` on both nested `server` and `client` sub-objects per Zod v4
 * conventions and validates required credentials/endpoints for the selected `mode`.
 */
export const SatoriAdapterConfigSchema = z
  .object({
    mode: z
      .enum([SatoriAdapterMode.CLIENT, SatoriAdapterMode.SERVER, SatoriAdapterMode.BOTH])
      .default(SatoriAdapterMode.CLIENT)
      .meta({
        title: 'Satori 运行角色',
        description: 'client 连接外部服务端；server 对外提供服务；both 同时启用',
        widget: 'segmented',
        group: 'general',
      }),
    server: SatoriAdapterServerConfigSchema.prefault({}).meta({
      title: 'Satori 服务端配置',
      group: 'server',
      visibleWhen: {
        field: 'mode',
        op: 'in',
        value: [SatoriAdapterMode.SERVER, SatoriAdapterMode.BOTH],
      },
    }),
    client: SatoriAdapterClientConfigSchema.prefault({}).meta({
      title: 'Satori 客户端配置',
      description: '连接到外部 Satori 服务端（如 Koishi / Chronocat）',
      group: 'client',
      visibleWhen: {
        field: 'mode',
        op: 'in',
        value: [SatoriAdapterMode.CLIENT, SatoriAdapterMode.BOTH],
      },
    }),
  })
  .strict()
  .meta({
    title: 'Satori v1 适配器配置',
    uiGroups: [
      { id: 'general', title: '运行模式' },
      { id: 'client', title: '客户端连接' },
      { id: 'server', title: '服务端暴露' },
    ],
  })
  .superRefine((value, issueCtx) => {
    const isServerEnabled =
      value.mode === SatoriAdapterMode.SERVER || value.mode === SatoriAdapterMode.BOTH
    const isClientEnabled =
      value.mode === SatoriAdapterMode.CLIENT || value.mode === SatoriAdapterMode.BOTH

    if (isServerEnabled && value.server.token === undefined) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['server', 'token'],
        message: SERVER_TOKEN_REQUIRED_ERROR,
      })
    }
    if (!isClientEnabled) return
    if (value.client.endpoint === undefined || !hasAllowedEndpointScheme(value.client.endpoint)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['client', 'endpoint'],
        message: CLIENT_ENDPOINT_REQUIRED_ERROR,
      })
    }
    if (value.client.token === undefined) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['client', 'token'],
        message: CLIENT_TOKEN_REQUIRED_ERROR,
      })
    }
  })

/** Resolved server sub-config type for `@elysia-ai/plugin-adapter-satori`. */
export type SatoriAdapterServerConfig = z.infer<typeof SatoriAdapterServerConfigSchema>

/** Resolved client sub-config type for `@elysia-ai/plugin-adapter-satori`. */
export type SatoriAdapterClientConfig = z.infer<typeof SatoriAdapterClientConfigSchema>

/** Resolved tri-mode configuration type for `@elysia-ai/plugin-adapter-satori`. */
export type SatoriAdapterConfig = z.infer<typeof SatoriAdapterConfigSchema>

/** Raw input configuration type accepted by {@link SatoriAdapterConfigSchema}. */
export type SatoriAdapterConfigInput = z.input<typeof SatoriAdapterConfigSchema>
