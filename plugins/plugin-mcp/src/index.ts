/**
 * Public entrypoint for `@elysia-ai/plugin-mcp` (L6 Model Context Protocol client plugin).
 *
 * Exposes `McpPluginService` (`ctx.mcp`), `createMcpPlugin`, `McpManager`, `McpAtomicSwapper`,
 * `StdioMcpTransport`, `HttpMcpTransport`, and JSON Schema / SSRF helpers.
 */

import { McpConfigSchema } from '@elysia-ai/agent'
import { McpPluginService } from './plugin.ts'

export {
  compileMcpJsonSchemaToZod,
  formatMcpToolName,
  isValidMcpRawToolName,
  isValidMcpServerId,
  MCP_TOOL_NAME_PREFIX,
  McpAtomicSwapper,
  type McpToolInvoker,
  mapMcpCallResultToToolResult,
  parseMcpToolName,
  type StagedMcpGeneration,
  type StageMcpGenerationInput,
  type StageMcpGenerationOutcome,
  validateMcpInputSchema,
} from './atomic-swap.ts'
export {
  HttpMcpTransport,
  type HttpMcpTransportOptions,
  isBlockedMcpHostname,
  isPrivateOrReservedIp,
  type McpDnsLookupFn,
  type McpFetchFn,
  type McpHeaderResolver,
  type McpResolvedAddress,
  validateMcpHttpUrl,
} from './http-transport.ts'
export {
  computeMcpReconnectDelayMs,
  createMcpManager,
  DEFAULT_MCP_INITIAL_RECONNECT_DELAY_MS,
  DEFAULT_MCP_MAX_RECONNECT_DELAY_MS,
  DEFAULT_MCP_PER_SESSION_IDLE_TTL_MS,
  type McpInspectedServer,
  type McpInspectedTool,
  type McpInspectedToolParam,
  McpManager,
  type McpManagerConfigInput,
  type McpManagerOptions,
  type McpReconnectBackoffOptions,
  type McpTransportFactory,
} from './manager.ts'
export {
  type ConfigMcpPatchSeam,
  createMcpPlugin,
  MCP_PACKAGE_NAME,
  MCP_SERVICE_KEY,
  type McpPluginRuntimeOptions,
  McpPluginService,
  type PermissionsMcpSeam,
  type WebuiMcpRpcSeam,
} from './plugin.ts'
export {
  buildSafeStdioEnv,
  DEFAULT_STDIO_ENV_ALLOWLIST,
  StdioMcpTransport,
  type StdioMcpTransportOptions,
  type StdioSpawnFn,
} from './stdio-transport.ts'

/** Standard Cordis config schema export alias for loader introspection. */
export const Config = McpConfigSchema

export default McpPluginService
