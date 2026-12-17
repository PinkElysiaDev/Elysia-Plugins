# Elysia-AI Starter（零代码开箱部署模板）

本目录是 Elysia-AI 的零代码部署样板，内置带中文注释的 JSONC 配置、SQLite 默认存储、常驻 WebUI 控制平面与示例 Agent Skill。无需编写任何 TypeScript 代码即可完成校验、启动、配置热更新与在线排障。

## 快速开始

> **环境要求**：Node.js `>= 24.9.0`、pnpm。

### 1. 离线校验配置

```bash
pnpm run validate
# 或直接执行：elysia config validate
```

校验器会在不启动数据库与网络服务的前提下，完成 JSONC 语法解析、Zod v4 严格 Schema 检查与密钥引用校验（`strictSecrets: true` 默认严禁明文密钥）。

### 2. 启动服务与常驻 WebUI 控制平面

```bash
pnpm run start
# 或显式指定 WebUI 监听地址与端口：
elysia web --host 127.0.0.1 --port 5140
```

启动完成后：

- **控制平面地址**：默认监听 `http://127.0.0.1:5140`（托管前端 SPA、强类型 `/api/rpc/*` 与单端口 `/api/ws` 增量推送）；
- **首次引导认证**：若 `elysia.config.json` 未绑定静态 `adminToken`，控制平面会在 `data/webui-auth.json`（POSIX `0600`）自动初始化引导令牌，用于创建首位管理员账号或登录控制台；
- **无数据库降级排障**：若数据库文件异常，可使用 `elysia start --safe-mode` 或 `elysia web --safe-mode` 启动——WebUI 控制平面仍保持 `ACTIVE`，支持直接在浏览器内查看诊断日志并在线修改 `database.url` 自愈。

### 3. 配置模型与适配器

- 所有敏感凭据统一存储在 `data/secrets.json`（或在 WebUI「配置中心 → 密钥管理」录入），并在 `elysia.config.json` 中使用 `${secret:*}` / `${env:*}` 引用；
- 在 `elysia.config.json` 的 `entries` 数组中按稳定 `id` 声明要启用的适配器（如 `@elysia-ai/plugin-adapter-onebot`）、模型提供方（`@elysia-ai/plugin-llm-anthropic` / `@elysia-ai/plugin-llm-openai`）与内置工具（`@elysia-ai/plugin-tools-core`）；
- 修改 `runtime.*`、`entries` 或同方言 `database.url` 均支持零重启热生效，浏览器 WebSocket 连接零中断。

### 4. 自定义 Agent Skills

将技能目录放置在 [`skills/`](./skills/) 下，每个子目录包含一份带 YAML Frontmatter（`name`、`description`）的 `SKILL.md` 文档。参考内置示例：[`skills/greeting/SKILL.md`](./skills/greeting/SKILL.md)。
