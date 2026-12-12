# Elysia-Plugins

Official general-purpose capabilities, IM platform adapters, LLM providers, and zero-code starter workspace for [Elysia-AI](../Elysia-AI/README.md).

## Packages

### Core General Capabilities
- `@elysia-ai/plugin-memory` (`plugins/plugin-memory`) — Four-dimensional long-term memory (`global`/`guild`/`channel`/`user`), post-turn extraction, and Dream consolidation (`memory__entries`, `memory__extraction_cursors`)
- `@elysia-ai/plugin-mcp` (`plugins/plugin-mcp`) — MCP client lifecycle (`stdio` & Streamable HTTP) with two-phase generational atomic tool swaps
- `@elysia-ai/plugin-tts` (`plugins/plugin-tts`) — Multi-channel TTS synthesis (OpenAI Speech, GPT-SoVITS, Edge-TTS, HTTP templates) with headless `synthesize()` and optional local audio playback (`tts__channels`)
- `@elysia-ai/tools-core` (`plugins/tools-core`) — Official built-in Agent tools (`core.get_time`, `core.web_fetch`, `core.runtime_status`, `core.spill_read`, `core.exec`, plus late-mounted `core.memory_recall` / `core.memory_save`)

### IM Platform Adapters
- `@elysia-ai/adapter-onebot` (`plugins/adapter-onebot`) — OneBot v11 (Forward & Reverse WebSocket)
- `@elysia-ai/adapter-telegram` (`plugins/adapter-telegram`) — Telegram Bot API
- `@elysia-ai/adapter-discord` (`plugins/adapter-discord`) — Discord Gateway v10 & REST
- `@elysia-ai/adapter-lark` (`plugins/adapter-lark`) — Feishu / Lark Open Platform
- `@elysia-ai/adapter-satori` (`plugins/adapter-satori`) — Satori v1 adapter & cross-process federation server/client

### LLM Providers & Starter
- `@elysia-ai/llm-openai` (`plugins/llm-openai`) — OpenAI Responses / Chat Completions streaming provider
- `@elysia-ai/llm-anthropic` (`plugins/llm-anthropic`) — Anthropic Messages streaming & prompt caching provider
- `@elysia-ai/starter` (`apps/starter`) — Minimal zero-code bot starter workspace

## Local Multi-Repository Development

This repository links against sibling `../Elysia-AI` via relative `file:` dependencies by default:

```bash
# 1. Build sibling core framework first
cd ../Elysia-AI && pnpm install --frozen-lockfile && pnpm run build && pnpm run check:capabilities

# 2. Install, build, and verify Elysia-Plugins
cd ../Elysia-Plugins
pnpm install --frozen-lockfile
pnpm run build
pnpm run check
```

To switch between local `file:` sibling links and npm semver ranges (`^0.1.0`) for publishing:

```bash
node scripts/switch-dep-mode.mjs --mode=semver --dry-run
node scripts/switch-dep-mode.mjs --mode=file
```
