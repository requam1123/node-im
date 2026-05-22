# OpenIM 极简单用户智能体平台 (Node-IM)

这是一个基于 **Node.js + TypeScript + SQLite** 搭建的极简 OpenIM 单用户复刻版。
本项目移除了官方 OpenIM 繁重的 Kafka、Redis、MongoDB 等分布式依赖组件，通过 SQLite 事务实现了原子消息序列号（Seq）发生器与双向会话投递模型。原生集成了 **AI Agent 智能体流式对话 (WebSocket + Webhook)**，并提供了一个黑曜石玻璃态设计（Obsidian Glassmorphism）的高端即时通讯网页客户端。

---

## 🌟 核心特性

- **协议兼容**：兼容 OpenIM 官方 WebSocket 信令（Opcode `1001`/`1003`/`2001`/`2002`/`2003`）以及核心 REST API 路由，完美对接客户端通信规范。
- **极简极速**：免除 Redis、Kafka 与 MongoDB 部署门槛，使用单个文件 SQLite 数据库（基于 Prisma ORM）提供开箱即用的高并发本地研发环境。
- **AI 智能体特化**：
  - **打字机流式回复**：使用服务端异步分片补丁接口及 WS 广播，实现毫秒级的大模型流式生成动态打字动效。
  - **自定义 Webhook Agent**：支持一键在面板中注册远程 HTTP Webhook 机器人，自动完成用户提问 POST 回调与异步 PATCH 回传渲染闭环。
- **高端玻璃态前端**：采用 Vanilla CSS 打造的精美暗色毛玻璃卡片（Obsidian Glassmorphic UI）视觉系统，支持呼吸光标、已读双勾回执、右键消息撤回等现代 IM 交互。

---

## 🛠️ 技术架构

- **后端**: Fastify + ws (WebSocket Server) + JWT + ts-node
- **ORM 与数据库**: Prisma + SQLite (`prisma/dev.db`)
- **前端**: React (CDN 单页面) + marked (Markdown 渲染) + highlight.js (代码高亮)

---

## 🚀 快速开始 (一键启动)

项目根目录已内置了一键启动脚本 `start.sh`，会自动检测并安装依赖、初始化数据库表结构，并拉起服务。

### 运行一键启动脚本
在终端中进入项目目录，确认赋予执行权限并启动：
```bash
chmod +x start.sh
./start.sh
```

### 访问应用
脚本启动成功后，使用浏览器访问：
👉 **[http://127.0.0.1:3300](http://127.0.0.1:3300)**

---

## 📝 使用指南

1. **登录系统**：输入任意自定义的用户 ID (例如 `human_tom`) 进入协同工作台。
2. **人机对话**：
   - 默认已为您注册了 **Copilot 编程助手** 和 **Translator 翻译助手**。
   - 点击聊天区域下方的快捷辅助按钮（例如 `💡 写个斐波那契`），即可看到流畅的 Markdown 渲染和代码高亮流式输出。
3. **已读与撤回**：
   - 发送出的消息底部会带有单勾已读标志，当进入该会话时，消息自动变为双勾。
   - 对您自己发出的消息点击**鼠标右键**，可一键完成撤回。
4. **挂载您的 AI Bot**：
   - 点击左侧搜索栏旁的 `+` 按钮。
   - 填写您的机器人 ID、名称，以及对应的外部 Webhook 回调地址（您可以使用系统预置的 `http://127.0.0.1:3300/mock/agent_webhook` 模拟联调）。
   - 创建完成后即可实时与您的 Webhook 机器人聊天。

---

## 📂 目录结构

```text
├── prisma/
│   ├── schema.prisma   # 数据库定义 (SQLite Schema)
│   └── dev.db          # 数据库文件 (由 start.sh 自动创建，已在 .gitignore 中忽略)
├── public/
│   ├── index.html      # 玻璃态 React 单页面客户端
│   └── style.css       # 黑曜石玻璃态核心设计样式
├── src/
│   ├── server.ts       # Fastify REST API 与 WebSocket 网关实现
│   ├── db.ts           # SQLite 原子事务与 Prisma 操作封装
│   └── test-client.ts  # 服务端自动化集成测试客户端
├── start.sh            # 一键启动脚本
├── package.json        # 依赖与脚本配置
└── tsconfig.json       # TypeScript 编译器配置
```

---

*更多底层的通信逻辑、协议映射等深度内容，可参考工作区已为您准备好的 [OpenIM 极简单用户技术实现报告](./open_im_minimal_technical_report.md)。*
