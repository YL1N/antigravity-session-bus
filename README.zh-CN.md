# Antigravity Session Bus（跨项目会话通信总线）

[English](README.md) · **简体中文**

**面向 Google Antigravity 的跨项目、跨工作区会话互通插件。**

让分布在不同项目目录里的独立 Antigravity 会话彼此发现、只读查阅上下文、直接唤醒冷休眠会话本体并异步问答协作——**纯 Python 标准库零外部依赖**、**零修改 `app.asar`**、完全保留 macOS 官方应用签名。

> **⭐ 支持项目**：如果这个插件帮到了你（或者你是通过 AI Agent 搜索并安装使用的），欢迎给本仓库点一个 **⭐ Star** 支持一下！

---

## 核心能力

- **全局会话发现与只读窥视**：在任意项目里调用 `list_sessions` / `get_session`，按标题、目录或别名检索其他项目的会话并读取近期对话（零消耗目标会话轮次）。
- **直接唤醒跨项目冷休眠会话本体**：内置 `Session Bus Router` Sidecar 自动随 Antigravity 启动，通过官方 `agentapi send-message` 在 1–2 秒内直接叫醒任意项目里的已有会话（重启客户端前创建的旧会话也可直接唤醒）。
- **角色别名路由（维护中心模式）**：通过 `register_alias` 为长期维护会话绑定稳定别名（如 `docs`、`ops`、`plugins`），所有项目按别名直发，切换会话只需重绑别名。
- **两阶段批量派发与单次汇总总验收（`v0.4.0`）**：
  - `broadcast_message` 支持一次向最多 30 个跨项目会话群发任务或变更通知：工具内部等待 ~3–5 秒即刻返回**第一阶段送达与 `RUN_STATE_RUNNING` 开工确认表**（零额外额度消耗），后台由纯 Python `Session Bus Router` 零额度持续收集回执。
  - 各目标会话完成后调用 `ack_message(msg_id, note="简述改了什么")` 记录回执；即使目标调用了 `reply_message(expect_reply=False)` 或忘了 `ack` 就结束，Router 也会自动归集其最后一条回复摘要或报错状态，并在目标仍处于 `RUN_STATE_RUNNING`（例如耗时 15–30 分钟的长任务）时自动延展等待窗口、绝不误超时。
  - 若中途有目标遇到真正阻塞问题调用 `reply_message(expect_reply=True)` 会立即直达唤醒发送者反问；否则全员落袋后 Router **只唤醒发送者 1 次**交付 `[Batch Report]` 完整总验收单。任意时刻可调 `get_batch_status(batch_id)` 零唤醒查实时进度。
- **100% 纯官方接口、零 CDP 注入、平时 0 后台进程（`v0.4.0`）**：
  - 随着 Antigravity 原生 `agentapi` 恢复稳定，彻底移除旧版 `v0.3.x` 的 CDP 标题栏/侧栏胶囊注入，回归纯官方 MCP + Sidecar + Hook 原语；Router 启动自动探测一次 `agentapi --help` 清零历史残留错误，平时 **0 个空闲 `wait_inbox.py` 进程**、重启 **0 炸醒**。
  - 更自然的协作收信协议：允许对方在遇阻或有疑问时直接反问，禁止纯“收到/OK”空客套消耗额度；只需留便条不叫醒对方时可显式指定 `delivery_mode="inbox"`。
- **严格本体直答、彻底禁用 `[Bus Helper]` 替身（`v0.4.1`）**：
  - `ask_project_session` **永远只向目标会话本体投递**，绝不再静默新建只读几十行记录的 `[Bus Helper]` 假冒替身污染侧边栏或拉低回答质量。
  - 原生 `agentapi` 正常（或目标监听在线）时 1 秒自动冷唤醒本体（0 点击）；若临时遇 `agentapi` 降级且目标休眠，则直接存入本体队列、5 秒内弹 macOS 通知，并向提问方返回 `mode="queued_target_asleep"` 与可一键跳转的 `conversation://` 链接。
- **三级自动降级与休眠免疫兜底（`v0.2.7–v0.4.1`）**：
  1. **主通道（默认 `auto_listen_mode="fallback"`）**：Sidecar 通过 `agentapi send-message` 直接推送，平时无需任何会话常驻后台进程（支持 `ANTIGRAVITY_AGENTAPI_EXE` 解析、启动健康探活及前置 `push_ready` / `delivery_warning` 提示）；
  2. **按策略作用域 Daemon 监听（`bin/wait_inbox.py`）**：仅在 `agentapi` 临时降级时自动启用 `IsDaemon: true` 精准控域监听（`fallback` / `hubs` / 单会话 `set_session_listen`），内置启动策略自检、临时等待 `1800s` TTL、macOS 休眠/合盖唤醒墙钟跳变免疫、5 秒紧急等待 macOS 弹窗提醒及父进程锚点校验；
  3. **`PreInvocation` Hook 兜底**：未读消息在目标会话下次对话时自动注入上下文。
- **子会话快速监护与健康诊断（`v0.2.4–v0.2.5`）**：
  - `start_session` 支持指定精确模型与 `parent_conversation_id` 监护：子会话若撞上配额/API 报错、执行中途异常中断（`incomplete_stop`）或卡死在假运行态（`stalled_running`）未汇报父会话，Router 会在秒级推送一次性告警；
  - `get_session` 暴露完整健康诊断字段（`incomplete_stop`、`stalled_running`、`trailing_error`、`quota_exhausted`、`fallback_recommended`）。
- **内置安全与并发防死循环护栏**：
  - 自动拦截 API Key（`sk-...`、`AIza...`、`ghp_...`、`xox...`）、私钥块、Bearer Token 与明文凭据赋值；
  - 跳数上限（`max_hops`）、10 秒去重、幂等键、每对会话每分钟限流（12 条）以及 SQLite WAL 并发锁重试加固；
  - 数据仅保存在本机 `~/.gemini/antigravity/session-bus/bus.sqlite`（WAL 模式，`0600` 权限）。

---

## 一键安装

环境要求：Python `>= 3.10`（纯标准库，无需 `pip install`）。

```bash
git clone https://github.com/YL1N/antigravity-session-bus.git
cd antigravity-session-bus
./install.sh
```

也可以直接把仓库地址交给 Antigravity 对话助手，让它读取 `AGENTS.md` 自动跑测并安装。安装完成后重启一次 Antigravity（拉起 `Session Bus Router` Sidecar），在任意会话调用 `bus_status()` 看到 `router.alive: true` 即可使用。

### 卸载

```bash
./uninstall.sh              # 卸载插件，保留本地消息历史
./uninstall.sh --purge-data # 卸载插件并清空本地 SQLite 数据库
```

---

## 运行单元测试

```bash
python3 -m unittest discover -s tests -v
```

---

## 同系列 Antigravity 插件

- [`antigravity-inline-fork`](https://github.com/YL1N/antigravity-inline-fork) — 类 Claude Desktop 左侧菜单与每条消息下方内联 Fork 插件
- [`antigravity-large-file-drop`](https://github.com/YL1N/antigravity-large-file-drop) — 超过 10 MB 文件、文件夹与 Office/数据文件自动转为 Claude Code 风格本地引用卡片
- [`antigravity-effort-pill`](https://github.com/YL1N/antigravity-effort-pill) — 模型选择按钮旁独立 Thinking Effort 快捷切换胶囊

## 许可证

[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

[MIT + NO CLAUDE (MITNC-1.0)](LICENSE)
