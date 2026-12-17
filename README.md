# Elysia-Plugins

Official general-purpose capabilities, IM platform adapters, LLM providers, and zero-code starter workspace for [Elysia-AI](../Elysia-AI/README.md).

## Packages

### Core General Capabilities
- `@elysia-ai/plugin-memory` (`plugins/plugin-memory`) — Four-dimensional long-term memory (`global`/`guild`/`channel`/`user`), post-turn extraction, and Dream consolidation (`memory__entries`, `memory__extraction_cursors`)
- `@elysia-ai/plugin-mcp` (`plugins/plugin-mcp`) — MCP client lifecycle (`stdio` & Streamable HTTP) with two-phase generational atomic tool swaps
- `@elysia-ai/plugin-tts` (`plugins/plugin-tts`) — Multi-channel TTS synthesis (OpenAI Speech, GPT-SoVITS, Edge-TTS, HTTP templates) with headless `synthesize()` and optional local audio playback (`tts__channels`)
- `@elysia-ai/plugin-tools-core` (`plugins/tools-core`) — Official built-in Agent tools (`core.get_time`, `core.web_fetch`, `core.runtime_status`, `core.spill_read`, `core.exec`, plus late-mounted `core.memory_recall` / `core.memory_save`)

### IM Platform Adapters
- `@elysia-ai/plugin-adapter-onebot` (`plugins/adapter-onebot`) — OneBot v11 (Forward & Reverse WebSocket)
- `@elysia-ai/plugin-adapter-telegram` (`plugins/adapter-telegram`) — Telegram Bot API
- `@elysia-ai/plugin-adapter-discord` (`plugins/adapter-discord`) — Discord Gateway v10 & REST
- `@elysia-ai/plugin-adapter-lark` (`plugins/adapter-lark`) — Feishu / Lark Open Platform
- `@elysia-ai/plugin-adapter-satori` (`plugins/adapter-satori`) — Satori v1 adapter & cross-process federation server/client

### LLM Providers & Starter
- `@elysia-ai/plugin-llm-openai` (`plugins/llm-openai`) — OpenAI Responses / Chat Completions streaming provider (ships an author-owned `hybrid` `inline-esm` WebUI panel with one-click OpenAI/DeepSeek/OpenRouter/SiliconFlow/Ollama presets and live `llm/discoverModels` picker)
- `@elysia-ai/plugin-llm-anthropic` (`plugins/llm-anthropic`) — Anthropic Messages streaming & prompt caching provider
- `@elysia-ai/starter` (`apps/starter`) — Minimal zero-code bot starter workspace using `schemaVersion: 2` all-plugin config

### Design Docs (`docs/`)
- [Plugins Documentation Index](docs/README.md)
- [61 · Four-Dimensional Memory (`@elysia-ai/plugin-memory`)](docs/61-plugin-memory.md)
- [62 · MCP Client & Atomic Swap (`@elysia-ai/plugin-mcp`)](docs/62-plugin-mcp.md)
- [65 · Multi-Channel TTS (`@elysia-ai/plugin-tts`)](docs/65-plugin-tts.md)

## Local Multi-Repository Development

This repository links against sibling `../Elysia-AI` via live `link:` symlinks by default (`scripts/ensure-built.mjs` automatically verifies sibling build freshness and catches stale `dist/` artifacts before typecheck/test):

```bash
# 1. Build sibling core framework first
cd ../Elysia-AI && pnpm install --frozen-lockfile && pnpm run build && pnpm run build:capabilities-manifest

# 2. Install, build, and verify Elysia-Plugins
cd ../Elysia-Plugins
pnpm install --frozen-lockfile
pnpm run build
pnpm run build:capabilities-manifest
pnpm run check
```

To switch between local `link:` sibling links and npm semver ranges (`^0.1.0`) for publishing:

```bash
pnpm run switch:semver -- --dry-run
pnpm run switch:link
```

## License

Licensed under the [Apache License 2.0](LICENSE).
