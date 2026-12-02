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
- **四级自动降级与零空闲刷屏（`v0.2.7`）**：
  1. **主通道（默认 `auto_listen_mode="fallback"`）**：Sidecar 通过 `agentapi send-message` 直接推送，无需每个会话常驻后台进程（支持 `ANTIGRAVITY_AGENTAPI_EXE` 解析并在不可用时前置返回 `push_ready` / `delivery_warning`）；
  2. **按需 Daemon 零 Token 监听（`bin/wait_inbox.py`）**：若 `agentapi` 临时不可用，自动以 `IsDaemon: true` 挂起监听（避免每 30 分钟空闲非 daemon 看门狗刷屏），且在 `fallback` 模式下仅对维护中心别名与正在等回信/监护子会话的对话按需启用，内置父进程锚点校验（`ppid` + `SIGHUP` + 同会话覆盖），杜绝孤儿进程抢占消息；
  3. **跨项目临时助手（`ask_project_session`）**：无直推且无监听时，自动在目标项目生成轻量只读助手查上下文并回信；
  4. **`PreInvocation` Hook 兜底**：未读消息在目标会话下次对话时自动注入上下文。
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

[MIT](LICENSE)
