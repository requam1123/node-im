# OpenIM 极简单用户智能体平台 · 技术实现报告

本报告旨在详述 **Node-IM-Server 极简重构版** 的系统架构、核心技术实现，以及与官方 **OpenIM** 规范/协议的对照关系。本系统在保留 OpenIM 核心通信协议和信令模型的前提下，完成了轻量化重构，移除了 Redis、Kafka、MongoDB 等重型分布式依赖，改用 SQLite 并原生构建了原子序列号（Seq）发生器，提供了一套面向 AI Agent 场景的高性能、高可扩展的即时通讯工作台。

---

## 一、 系统架构对比：官方 OpenIM vs 极简重构版

| 维度 | 官方 OpenIM 架构 | 极简重构版 (Node-IM-Server) | 重构设计考量 |
| :--- | :--- | :--- | :--- |
| **数据库** | MongoDB (消息历史) + Mysql (关系数据) | SQLite (`prisma/dev.db`) | 消除多库同步，利用单文件 SQLite 降低本地运行开销。 |
| **缓存与高并发** | Redis (Seq 递增、在线状态、分布式锁) | 内存 Map (`onlineConnections`) + SQLite 事务 | 移除了分布式缓存锁，在单实例内存中直接维护连接。 |
| **消息队列** | Kafka (解耦消息写入与投递流) | 直连异步逻辑 (Promise / SetTimeout) | 消除吞吐瓶弱项，在单机上以高协程并发直接投递。 |
| **用户关系** | 复杂的好友关系链、群组、黑名单 | 单用户架构 (仅限用户与 Agent 对话) | 聚焦人机协同与扩展性展示，净化无用社交关系处理逻辑。 |
| **AI 对接** | 需要自行开发 Bot 桥接或集成服务 | 原生集成 Webhook 触发与打字机流式推送 | 将 AI Agent 提升为一等公民 (First-Class Citizen) 节点。 |

---

## 二、 OpenIM 协议兼容性与接口映射

本系统严格对照 OpenIM 的通讯信令与数据包格式，实现了以下核心接口与操作码（Opcode）：

### 1. REST API 对照表

| 功能模块 | OpenIM 官方接口路径 | 本系统实现路径 | 接口描述 |
| :--- | :--- | :--- | :--- |
| **身份鉴权** | `/auth/user_token` | `/auth/get_user_token` | 传入 `userID` 与 `platformID`，利用 JWT 签发接入 Token 并返回过期时间。 |
| **用户注册** | `/user/user_register` | `/user/user_register` | 注册/同步用户基础信息，为智能体与人类用户写入基本表。 |
| **会话拉取** | `/conversation/get_all_conversations` | `/conversation/get_all_conversations` | 获取当前用户的所有单聊会话，返回最新的 peerProfile 状态及最后一条消息。 |
| **置顶设置** | `/conversation/set_conversation` | `/conversation/set_pin` | 针对指定会话的 `isPinned` 置顶开关进行 Upsert 变更。 |
| **免打扰** | `/conversation/set_conversation` | `/conversation/set_mute` | 针对指定会话的 `isMuted` 免打扰开关进行 Upsert 变更。 |
| **已读上报** | `/msg/mark_read` | `/msg/mark_read` | 标记某会话所有消息为已读，本地清空未读数，并通过 WS 向对端广播已读。 |
| **历史拉取** | `/msg/pull_msg_by_seq` | `/msg/pull_msg_by_seq` | 客户端根据本地最大 Seq，拉取缺失的 Seq 消息列表。 |
| **消息撤回** | `/msg/revoke_msg` | `/msg/revoke_msg` | 撤回指定消息，置空内容并向通信双方广播 `WSKickOnlineMsg` 补丁。 |
| **Agent 扩展** | N/A (官方无此特化路由) | `/agent/register` | 动态向系统注册一个新的第三方 Webhook 智能体。 |
| **Agent 广场** | N/A (官方无此特化路由) | `/agent/list` | 列出系统中所有已注册的 AI 智能体账户。 |
| **流式写入** | N/A (官方无此特化路由) | `/msg/patch_update` | Webhook 端向服务端推送流式打字输出内容差量包的核心接口。 |

### 2. WebSocket 信令操作码 (Opcode) 对照

本系统兼容 OpenIM 客户端 WS 协议数据结构，在握手成功后使用相同的操作码（`reqIdentifier`）进行全双工通信：

```
Client <---> WebSocket Gateway (3300/ws)
  | 
  |-- (1001: WSGetNewestSeq) ----> 获取各会话最新 Seq
  |<- (1001: Seq Response) ------- 返回各会话最大 Seq 数
  |
  |-- (1003: WSSendMsg) ---------> 发送聊天消息 (Payload: clientMsgID, recvID...)
  |<- (1003: Send Ack) ----------- 服务端确认接收 (返回 serverMsgID 与发信时间)
  |
  |<-- (2001: WSPushMsg) --------- 实时推送新消息给对端
  |
  |<-- (2002: WSKickOnlineMsg) --- 本地消息就地补丁 (流式打字追加、已读双勾、撤回)
  |
  |<-- (2003: WSNotification) ---- 广播用户状态变化 (online / offline)
```

---

## 三、 核心技术设计与实现细节

### 1. SQLite 原子 Seq 发生器 (事务一致性)

在 OpenIM 中，消息同步的核心在于每个会话的递增序列号（Seq）。为了在轻量 SQLite 下实现多客户端并发发信时 Seq 的绝对递增与唯一性约束（防止 `(conversation_id, seq)` 主键冲突），我们在 [src/db.ts](file:///Users/quam1123/im/node-im-server/src/db.ts) 中实现了一个原生的 Prisma 交互事务：

```typescript
export async function saveMessageAndIncrementSeq(params: {
  conversationId: string;
  sendId: string;
  recvId: string;
  clientMsgId: string;
  senderPlatformId: number;
  senderNickname: string;
  senderFaceUrl: string;
  sessionType: number;
  contentType: number;
  content: string;
}) {
  const serverMsgId = 'srv_' + Math.random().toString(36).substring(2, 9);
  
  return prisma.$transaction(async (tx) => {
    // 1. 原子获取当前会话的最大 Seq 并递增
    const maxMsg = await tx.message.findFirst({
      where: { conversationId: params.conversationId },
      orderBy: { seq: 'desc' },
      select: { seq: true },
    });
    const nextSeq = (maxMsg?.seq || 0) + 1;

    // 2. 写入消息主体，共享该全局唯一的递增 seq
    const msg = await tx.message.create({
      data: {
        serverMsgId,
        clientMsgId: params.clientMsgId,
        conversationId: params.conversationId,
        sendId: params.sendId,
        recvId: params.recvId,
        senderPlatformId: params.senderPlatformId,
        senderNickname: params.senderNickname,
        senderFaceUrl: params.senderFaceUrl,
        sessionType: params.sessionType,
        contentType: params.contentType,
        content: params.content,
        seq: nextSeq,
        sendTime: BigInt(Date.now()),
      },
    });

    // 3. 分别为发送方和接收方 upsert 更新会话，锁定最新的 maxSeq
    // 针对发送方：未读数清零 (因为是自己发的)
    await tx.conversation.upsert({
      where: { ownerUserId_conversationId: { ownerUserId: params.sendId, conversationId: params.conversationId } },
      update: { maxSeq: nextSeq, createdAt: new Date() },
      create: {
        ownerUserId: params.sendId,
        conversationId: params.conversationId,
        userId: params.recvId,
        maxSeq: nextSeq,
        unreadCount: 0,
      },
    });

    // 针对接收方：未读数原子加一
    await tx.conversation.upsert({
      where: { ownerUserId_conversationId: { ownerUserId: params.recvId, conversationId: params.conversationId } },
      update: { maxSeq: nextSeq, unreadCount: { increment: 1 }, createdAt: new Date() },
      create: {
        ownerUserId: params.recvId,
        conversationId: params.conversationId,
        userId: params.sendId,
        maxSeq: nextSeq,
        unreadCount: 1,
      },
    });

    return {
      serverMsgId,
      sendTime: msg.sendTime,
      message: msg,
    };
  });
}
```

### 2. 双通道打字机流式回复机制

AI 智能体的打字机流式输出是本系统的一大特色，由 **`/msg/patch_update`** + **`WSKickOnlineMsg (2002)`** 共同实现：

1. **会话触发**：用户发送消息后，服务器通过 `isAgent` 属性判断接收方为智能体。
2. **骨架生成**：服务器首先在数据库中写入一条内容为空、具有唯一 `serverMsgId` 的回复占位符（骨架屏），并立即用 `WSPushMsg (2001)` 推送给客户端。
3. **分片输出**：智能体任务被激活后，无论是本地模拟器还是远程 Webhook，都会起定时器（如每 100ms 产生新分片），调用服务端的 `PATCH /msg/patch_update` 更新消息，同时服务端通过 `WSKickOnlineMsg (2002)` 将更新的数据推送给人类用户。
4. **前端动画**：前端渲染层比对 `msg.isFinished === false` 状态，对尚未结束的消息尾部挂载 CSS 闪烁的打字光标 (`typing-cursor`)。

### 3. 可扩展的 Webhook 智能体联动

为了体现平台的极佳可扩展性，系统支持用户直接注册自定义 Webhook Agent。流式联动生命周期图如下：

```mermaid
sequenceDiagram
    autonumber
    actor Human as 人类用户 (Browser)
    participant Server as IM 服务端 (Node)
    participant Agent as 第三方 Webhook Agent (Python/Go)

    Human->>Server: 通过 WebSocket 发送消息: "写个斐波那契"
    Server->>Server: 创建占位消息 (serverMsgId: "srv_abc123")
    Server-->>Human: WS 推送占位符 (2001)
    
    par 异步触发 Webhook
        Server->>Agent: HTTP POST 回调 (包含用户消息、replyUrl、serverMsgId)
    end

    loop 异步打字机流式推进
        Agent->>Server: HTTP PATCH /msg/patch_update (补丁内容, serverMsgId, isFinished)
        Server-->>Human: WS 广播更新 (2002) - 前端渲染追加文本
    end
```

---

## 四、 页面前端设计亮点与交互特性

前端基于极简但极具视觉冲击力的黑曜石玻璃态设计系统，代码全部封装在单页面 React (`public/index.html`) 中。

### 1. 黑曜石玻璃态设计系统 (Obsidian Glassmorphism)
- **配色**：以深色黑曜石（`#0a0b0d` 到 `#13161c`）为画布，纯白与半透明作为前景，使用温和而现代的青/蓝渐变（`linear-gradient(135deg, #3b82f6 0%, #10b981 100%)`）作为激活态及主按钮色。
- **毛玻璃效果**：在侧边栏、对话框及输入栏应用 `backdrop-filter: blur(20px)`，边缘以 `rgba(255, 255, 255, 0.08)` 细边线描边，体现极致的立体感。
- **自定义滚动条**：对聊天内容列表，重写了 `::-webkit-scrollbar` 样式，在保留滚动功能的同时实现了极细半透明滚动条，完美融入暗色系。

### 2. 双状态已读回执
- 消息气泡右下角设计了仿 Telegram 的双勾已读回执：
  - **单勾 (`IconCheck`)**：表示消息已发送至服务器（即数据库落库成功）。
  - **双勾 (`IconDoubleCheck`)**：表示对方已读。当用户选择对应会话时，前端自动发送已读上报 `/msg/mark_read`，服务端更新已读状态并同步广播，用户界面瞬间从单勾变为渐变色双勾，体验极为平滑。

### 3. 仿原生右键撤回菜单
- 针对用户自己发送的消息，前端拦截了原生 `contextmenu` 右键事件，在光标处精确计算定位弹出自定义菜单项（`撤回消息`）。
- 触发后，后端数据库消息标志置为 `isRevoked = true`，并通过 WS 强行将双方视图中的气泡内容替换为斜体置灰的 *[消息已撤回]*，并销毁右键事件监听。

---

## 五、 本次热重构与 Debug 过程总结

在项目演进与调试过程中，我们遇到并彻底解决了以下几个里程碑式的问题：

1. **SQLite 唯一约束冲突**：
   - *现象*：多端发送消息时报错 `Unique constraint failed`。
   - *定位*：早期设计对同一个会话的双方重复独立生发消息序列，导致底层 `Message` 表索引冲突。
   - *解决*：重构事务为单会话单 Seq 分配模型，两方会话实体映射同一条全局 Sequence Message。

2. **Fastify 路由匹配与 SPA 路由冲突**：
   - *现象*：部分静态资产因通配符 `/*` 匹配规则导致被抢先拦截。
   - *解决*：细化了静态托管路由，增加 SPA 路由降级检测（当文件不存在时自动降级 fallback 到 `index.html`）。

3. **前端 JS 运行时 ReferenceError (拼写错误)**：
   - *现象*：输入框发送消息、回车、点击预设指令 “写个斐波那契” 全都无响应，输入框不清除，且无任何消息气泡产生。
   - *定位*：在前端 `handleSendMessage` 中，局部变量声明为 `clientMsgID`（大写的 `ID`），但在本地构建伪装消息（`fakeMessage`）时，错误地引用了 `clientMsgId`（小写的 `d`），导致抛出 `ReferenceError: clientMsgId is not defined` 运行时异常，打断了整个 React Hook 状态更新流。
   - *解决*：我们将所有变量名和对象属性进行严格统一拼写映射，将 WS payload 发送键值定为 OpenIM 官方标准的 `clientMsgID`，本地 React 状态则使用小写的 `clientMsgId` 以契合 SQLite/Prisma 数据库映射，彻底根治了崩溃。

4. **双向容错解析（WS payload 变动）**：
   - *现象*：WS 传输由于 `ws` 库返回 `Buffer`，在转为 string 转换前常发生 parse 异常。
   - *解决*：在服务端与客户端两端对接收的数据进行了防御性嵌套 try-catch，并同时支持 `Buffer`、字符串化 JSON 以及原生 Base64 编码，确保在握手信令、心跳包、常规消息之间建立健壮的解析防线。

---

通过这套精心设计的轻量 IM 重构方案，系统具备了极低的本地部署门槛与极强的 Agent 流式扩展演示能力，完美验证了即时通讯协议下的人机协同智能体平台构想。
