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
- **四级自动降级保障**：
  1. **主通道（默认 `auto_listen_mode="fallback"`）**：Sidecar 通过 `agentapi send-message` 直接推送，无需每个会话常驻后台进程；
  2. **零 Token 监听降级（`bin/wait_inbox.py`）**：若 `agentapi` 临时不可用，自动切换为后台零 Token 监听，内置父进程锚点存活校验（`ppid` 跟踪 + `SIGHUP` + 同会话覆盖），杜绝重启孤儿进程抢占消息；
  3. **跨项目临时助手（`ask_project_session`）**：无直推且无监听时，自动在目标项目生成轻量只读助手查上下文并回信；
  4. **`PreInvocation` Hook 兜底**：未读消息在目标会话下次对话时自动注入上下文。
- **内置安全与防死循环护栏**：
  - 自动拦截 API Key（`sk-...`、`AIza...`、`ghp_...`、`xox...`）、私钥块、Bearer Token 与明文凭据赋值；
  - 跳数上限（`max_hops`）、10 秒去重、幂等键与每对会话每分钟限流（12 条）；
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

## 许可证

[MIT](LICENSE)
