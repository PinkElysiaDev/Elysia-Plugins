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
    host: z.string().min(1).default(DEFAULT_SATORI_HOST),
    port: z.number().int().min(MIN_PORT).max(MAX_PORT).default(DEFAULT_SATORI_PORT),
    basePath: z.string().default(DEFAULT_SATORI_BASE_PATH),
    mountOnWebui: z.boolean().default(false),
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
      .default(DEFAULT_SATORI_REPLAY_WINDOW_MS),
    maxBufferedEvents: z
      .number()
      .int()
      .min(MIN_BUFFERED_EVENTS)
      .max(MAX_BUFFERED_EVENTS)
      .default(DEFAULT_SATORI_MAX_BUFFERED_EVENTS),
    maxJsonBodyBytes: z.number().int().min(MIN_BYTES).default(DEFAULT_SATORI_MAX_JSON_BODY_BYTES),
    maxMultipartBodyBytes: z
      .number()
      .int()
      .min(MIN_BYTES)
      .default(DEFAULT_SATORI_MAX_MULTIPART_BODY_BYTES),
    proxyUrlAllowlist: z.array(z.url()).default([]),
    maxProxyBytes: z.number().int().min(MIN_BYTES).default(DEFAULT_SATORI_MAX_PROXY_BYTES),
    proxyTimeoutMs: z.number().int().min(MIN_TIMEOUT_MS).default(DEFAULT_SATORI_PROXY_TIMEOUT_MS),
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
    platformPrefix: z.string().min(1).max(MAX_PLATFORM_PREFIX_LENGTH).optional(),
    heartbeatIntervalMs: z
      .number()
      .int()
      .min(MIN_HEARTBEAT_INTERVAL_MS)
      .default(DEFAULT_SATORI_HEARTBEAT_INTERVAL_MS),
    heartbeatTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .default(DEFAULT_SATORI_HEARTBEAT_TIMEOUT_MS),
    requestTimeoutMs: z
      .number()
      .int()
      .min(MIN_TIMEOUT_MS)
      .default(DEFAULT_SATORI_REQUEST_TIMEOUT_MS),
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
        description: 'client 接入外部 Satori 服务端；server 对外暴露 Satori 服务；both 同时启用',
        widget: 'segmented',
        group: 'general',
      }),
    server: SatoriAdapterServerConfigSchema.prefault({}).meta({
      title: 'Satori 服务端配置',
      description: '对外暴露 Satori v1 HTTP/WS 协议的监听地址与鉴权令牌',
      group: 'server',
      visibleWhen: {
        field: 'mode',
        op: 'in',
        value: [SatoriAdapterMode.SERVER, SatoriAdapterMode.BOTH],
      },
    }),
    client: SatoriAdapterClientConfigSchema.prefault({}).meta({
      title: 'Satori 客户端配置',
      description: '连接到外部 Satori v1 服务端（如 Koishi / Chronocat）的端点与令牌',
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
    title: 'Satori v1 双向联邦适配器配置',
    description: '支持作为客户端接入外部 Satori 生态，或作为服务端向外联邦暴露本地平台能力',
    uiGroups: [
      { id: 'general', title: '运行模式', description: '选择 Client、Server 或双向模式' },
      { id: 'client', title: '客户端连接', description: '远端 Satori 端点地址、令牌与心跳参数' },
      { id: 'server', title: '服务端暴露', description: '监听端口、WebUI 挂载与事件重放缓冲' },
    ],
  })
  .superRefine((value, issueCtx) => {
    const needsServer =
      value.mode === SatoriAdapterMode.SERVER || value.mode === SatoriAdapterMode.BOTH
    const needsClient =
      value.mode === SatoriAdapterMode.CLIENT || value.mode === SatoriAdapterMode.BOTH

    if (needsServer && value.server.token === undefined) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['server', 'token'],
        message: 'Satori server mode requires a non-empty server.token',
      })
    }
    if (!needsClient) return
    if (value.client.endpoint === undefined || !hasAllowedEndpointScheme(value.client.endpoint)) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['client', 'endpoint'],
        message: 'Satori client mode requires an http(s):// or ws(s):// client.endpoint URL',
      })
    }
    if (value.client.token === undefined) {
      issueCtx.addIssue({
        code: 'custom',
        path: ['client', 'token'],
        message: 'Satori client mode requires a non-empty client.token',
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
