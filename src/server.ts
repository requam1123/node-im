import Fastify from 'fastify';
import { WebSocketServer, WebSocket } from 'ws';
import jwt from 'jsonwebtoken';
import { prisma, saveMessageAndIncrementSeq, markMessagesAsRead, revokeMessage } from './db';
import * as url from 'url';
import * as http from 'http';
import * as path from 'path';
import * as fs from 'fs';

const JWT_SECRET = process.env.JWT_SECRET || 'node_im_server_secret_key_123!';
const PORT = parseInt(process.env.PORT || '3300', 10);

// OpenIM 协议操作码
const WSGetNewestSeq = 1001;
const WSPullMsgBySeqList = 1002;
const WSSendMsg = 1003;
const WSPullMsg = 1005;
const WSPushMsg = 2001;
const WSKickOnlineMsg = 2002; // 用于推送就地更新（如流式打字、撤回、已读）
const WSNotification = 2003;  // 系统状态变更通知

// 内存中记录在线连接 Map<userID, Set<WebSocket>>
const onlineConnections = new Map<string, Set<WebSocket>>();

const fastify = Fastify({ logger: { level: 'info' } });

// 辅助方法：Base64 编码与解码
function encodeBase64(str: string): string {
  return Buffer.from(str).toString('base64');
}

function decodeBase64(b64: string): string {
  return Buffer.from(b64, 'base64').toString('utf-8');
}

// 广播消息给指定在线用户的所有客户端连接
function pushMessageToUser(userID: string, reqIdentifier: number, data: any) {
  const conns = onlineConnections.get(userID);
  if (!conns) return;

  const payload = JSON.stringify({
    reqIdentifier,
    msgIncr: 'push_' + Date.now(),
    operationID: 'push_op_' + Math.random().toString(36).substring(2, 9),
    errCode: 0,
    errMsg: '',
    data: encodeBase64(JSON.stringify(data)),
  });

  for (const ws of conns) {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(payload);
    }
  }
}

// ----------------------------------------------------
// 1. REST API 接口定义
// ----------------------------------------------------

// 用户/Agent 注册接口
fastify.post('/user/user_register', async (request, reply) => {
  const body = request.body as { users: Array<{ userID: string; nickname: string; faceURL: string; isAgent?: boolean; agentEndpoint?: string; agentPrompt?: string }> };
  if (!body || !body.users) {
    return { errCode: 400, errMsg: 'Missing users payload' };
  }

  for (const u of body.users) {
    await prisma.user.upsert({
      where: { userId: u.userID },
      update: {
        nickname: u.nickname,
        faceUrl: u.faceURL,
        isAgent: !!u.isAgent,
        agentEndpoint: u.agentEndpoint || null,
        agentPrompt: u.agentPrompt || null,
      },
      create: {
        userId: u.userID,
        nickname: u.nickname,
        faceUrl: u.faceURL,
        isAgent: !!u.isAgent,
        agentEndpoint: u.agentEndpoint || null,
        agentPrompt: u.agentPrompt || null,
      },
    });
  }

  return { errCode: 0, errMsg: '' };
});

// 获取 JWT 鉴权 Token
fastify.post('/auth/get_user_token', async (request, reply) => {
  const body = request.body as { userID: string; platformID: number };
  if (!body || !body.userID) {
    return { errCode: 400, errMsg: 'userID is required' };
  }

  let user = await prisma.user.findUnique({ where: { userId: body.userID } });
  if (!user) {
    user = await prisma.user.create({
      data: {
        userId: body.userID,
        nickname: body.userID,
        faceUrl: 'https://api.dicebear.com/7.x/adventurer/svg?seed=' + body.userID,
      },
    });
  }

  const token = jwt.sign({ userID: body.userID, platformID: body.platformID }, JWT_SECRET, { expiresIn: '7d' });
  const expireTimeSeconds = Math.floor(Date.now() / 1000) + 7 * 24 * 3600;

  return {
    errCode: 0,
    errMsg: '',
    data: {
      token,
      expireTimeSeconds,
    },
  };
});

// 获取所有的会话列表
fastify.post('/conversation/get_all_conversations', async (request, reply) => {
  const body = request.body as { ownerUserID: string };
  if (!body || !body.ownerUserID) {
    return { errCode: 400, errMsg: 'ownerUserID is required' };
  }

  const conversations = await prisma.conversation.findMany({
    where: { ownerUserId: body.ownerUserID },
    orderBy: [{ isPinned: 'desc' }, { createdAt: 'desc' }],
  });

  // 获取会话中对方的最新 User Profile 信息和最后一条消息
  const conversationsWithDetails = await Promise.all(
    conversations.map(async conv => {
      const peerUser = await prisma.user.findUnique({
        where: { userId: conv.userId },
        select: { userId: true, nickname: true, faceUrl: true, isAgent: true, status: true },
      });

      const lastMsg = await prisma.message.findFirst({
        where: { conversationId: conv.conversationId },
        orderBy: { seq: 'desc' },
      });

      return {
        ...conv,
        peerUser,
        latestMsg: lastMsg ? {
          ...lastMsg,
          sendTime: Number(lastMsg.sendTime),
        } : null,
      };
    })
  );

  return {
    errCode: 0,
    errMsg: '',
    data: {
      conversations: conversationsWithDetails,
    },
  };
});

// 置顶会话
fastify.post('/conversation/set_pin', async (request, reply) => {
  const body = request.body as { ownerUserID: string; conversationID: string; isPinned: boolean };
  if (!body || !body.ownerUserID || !body.conversationID) {
    return { errCode: 400, errMsg: 'Missing fields' };
  }

  const peerUserId = body.conversationID.replace('si_', '').split('_').find(id => id !== body.ownerUserID) || '';

  await prisma.conversation.upsert({
    where: {
      ownerUserId_conversationId: {
        ownerUserId: body.ownerUserID,
        conversationId: body.conversationID,
      },
    },
    update: {
      isPinned: body.isPinned,
    },
    create: {
      ownerUserId: body.ownerUserID,
      conversationId: body.conversationID,
      userId: peerUserId,
      isPinned: body.isPinned,
      unreadCount: 0,
      maxSeq: 0,
    },
  });

  return { errCode: 0, errMsg: '' };
});

// 免打扰会话
fastify.post('/conversation/set_mute', async (request, reply) => {
  const body = request.body as { ownerUserID: string; conversationID: string; isMuted: boolean };
  if (!body || !body.ownerUserID || !body.conversationID) {
    return { errCode: 400, errMsg: 'Missing fields' };
  }

  const peerUserId = body.conversationID.replace('si_', '').split('_').find(id => id !== body.ownerUserID) || '';

  await prisma.conversation.upsert({
    where: {
      ownerUserId_conversationId: {
        ownerUserId: body.ownerUserID,
        conversationId: body.conversationID,
      },
    },
    update: {
      isMuted: body.isMuted,
    },
    create: {
      ownerUserId: body.ownerUserID,
      conversationId: body.conversationID,
      userId: peerUserId,
      isMuted: body.isMuted,
      unreadCount: 0,
      maxSeq: 0,
    },
  });

  return { errCode: 0, errMsg: '' };
});

// 拉取最新 Seq
fastify.post('/msg/newest_seq', async (request, reply) => {
  const body = request.body as { userID: string };
  if (!body || !body.userID) {
    return { errCode: 400, errMsg: 'userID is required' };
  }

  const conversations = await prisma.conversation.findMany({
    where: { ownerUserId: body.userID },
  });

  const maxSeqs: Record<string, number> = {};
  for (const conv of conversations) {
    maxSeqs[conv.conversationId] = conv.maxSeq;
  }

  return {
    errCode: 0,
    errMsg: '',
    data: {
      maxSeqs,
    },
  };
});

// 按 Seq 区间批量拉取历史消息
fastify.post('/msg/pull_msg_by_seq', async (request, reply) => {
  const body = request.body as {
    userID: string;
    conversations: Array<{ conversationID: string; seqs: number[] }>;
  };

  if (!body || !body.conversations) {
    return { errCode: 400, errMsg: 'conversations array is required' };
  }

  const msgsResp: Record<string, { msgs: any[]; isEnd: boolean }> = {};

  for (const target of body.conversations) {
    const dbMsgs = await prisma.message.findMany({
      where: {
        conversationId: target.conversationID,
        seq: { in: target.seqs },
      },
      orderBy: { seq: 'asc' },
    });

    const formattedMsgs = dbMsgs.map(m => ({
      ...m,
      sendTime: Number(m.sendTime),
    }));

    msgsResp[target.conversationID] = {
      msgs: formattedMsgs,
      isEnd: true,
    };
  }

  return {
    errCode: 0,
    errMsg: '',
    data: {
      msgs: msgsResp,
    },
  };
});

// 标记会话消息为已读
fastify.post('/msg/mark_read', async (request, reply) => {
  const body = request.body as { ownerUserID: string; conversationID: string };
  if (!body || !body.ownerUserID || !body.conversationID) {
    return { errCode: 400, errMsg: 'Missing fields' };
  }

  await markMessagesAsRead(body.ownerUserID, body.conversationID);

  // 获取会话的对方 ID 并广播已读更新
  const conv = await prisma.conversation.findFirst({
    where: { ownerUserId: body.ownerUserID, conversationId: body.conversationID },
  });

  if (conv) {
    const readEvent = {
      conversationId: body.conversationID,
      readerUserId: body.ownerUserID,
      hasRead: true,
    };
    // 通知对方这批消息被读了
    pushMessageToUser(conv.userId, WSKickOnlineMsg, readEvent);
    // 多端同步自己
    pushMessageToUser(body.ownerUserID, WSKickOnlineMsg, readEvent);
  }

  return { errCode: 0, errMsg: '' };
});

// 撤回消息
fastify.post('/msg/revoke_msg', async (request, reply) => {
  const body = request.body as { sendID: string; serverMsgID: string };
  if (!body || !body.sendID || !body.serverMsgID) {
    return { errCode: 400, errMsg: 'Missing fields' };
  }

  try {
    const revoked = await revokeMessage(body.serverMsgID, body.sendID);
    const updateEvent = {
      ...revoked,
      sendTime: Number(revoked.sendTime),
    };

    // 广播撤回给双方
    pushMessageToUser(revoked.recvId, WSKickOnlineMsg, updateEvent);
    pushMessageToUser(revoked.sendId, WSKickOnlineMsg, updateEvent);

    return { errCode: 0, errMsg: '' };
  } catch (err: any) {
    return { errCode: 500, errMsg: err.message };
  }
});

// 用户手动注册 Agent
fastify.post('/agent/register', async (request, reply) => {
  const body = request.body as { userID: string; nickname: string; faceURL: string; agentEndpoint?: string; agentPrompt?: string };
  if (!body || !body.userID || !body.nickname) {
    return { errCode: 400, errMsg: 'userID and nickname required' };
  }

  const agent = await prisma.user.upsert({
    where: { userId: body.userID },
    update: {
      nickname: body.nickname,
      faceUrl: body.faceURL,
      isAgent: true,
      agentEndpoint: body.agentEndpoint || null,
      agentPrompt: body.agentPrompt || null,
    },
    create: {
      userId: body.userID,
      nickname: body.nickname,
      faceUrl: body.faceURL,
      isAgent: true,
      agentEndpoint: body.agentEndpoint || null,
      agentPrompt: body.agentPrompt || null,
    },
  });

  return { errCode: 0, errMsg: '', data: agent };
});

// 获取所有 AI 机器人列表
fastify.get('/agent/list', async (request, reply) => {
  const agents = await prisma.user.findMany({
    where: { isAgent: true },
  });
  return { errCode: 0, errMsg: '', data: agents };
});

// 核心流式更新接口
fastify.patch('/msg/patch_update', async (request, reply) => {
  const body = request.body as {
    serverMsgId: string;
    contentPatch: string;
    isFinished?: boolean;
  };

  if (!body || !body.serverMsgId || body.contentPatch === undefined) {
    return { errCode: 400, errMsg: 'serverMsgId and contentPatch are required' };
  }

  const dbMsg = await prisma.message.findFirst({
    where: { serverMsgId: body.serverMsgId },
  });

  if (!dbMsg) {
    return { errCode: 404, errMsg: 'Message not found' };
  }

  const updatedMsg = await prisma.message.update({
    where: { id: dbMsg.id },
    data: { content: body.contentPatch },
  });

  const pushPayload = {
    ...updatedMsg,
    sendTime: Number(updatedMsg.sendTime),
    isFinished: !!body.isFinished,
  };

  pushMessageToUser(updatedMsg.recvId, WSKickOnlineMsg, pushPayload);
  pushMessageToUser(updatedMsg.sendId, WSKickOnlineMsg, pushPayload);

  return { errCode: 0, errMsg: '' };
});

// ----------------------------------------------------
// 2. 自定义 Agent 远程 Webhook 演示接口 (/mock/agent_webhook)
// ----------------------------------------------------
fastify.post('/mock/agent_webhook', async (request, reply) => {
  const body = request.body as {
    message: string;
    sender: string;
    conversationId: string;
    replyUrl: string;
    serverMsgId: string;
  };

  fastify.log.info(`[Webhook 收到回调]: ${JSON.stringify(body)}`);

  // 异步流式回复数据
  setTimeout(() => {
    let text = `[Webhook 自定义机器人回复] 你好，我是通过 Webhook 远程对接的 Agent！我收到了你的消息："${body.message}"。\n\n这展示了服务端的高可扩展性：你可以用 Python / Go / Java 写任何 Webhook Agent 并一键挂载到我们平台上进行流式聊天！`;
    let current = 0;
    const interval = setInterval(async () => {
      current += 3;
      if (current >= text.length) {
        current = text.length;
        clearInterval(interval);
      }
      
      const chunk = text.substring(0, current);
      const isFinished = current === text.length;

      // 回调服务端的 patch 接口
      await fetch(body.replyUrl, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          serverMsgId: body.serverMsgId,
          contentPatch: chunk,
          isFinished: isFinished
        })
      }).catch(err => {
        fastify.log.error(err, 'Failed to stream patch from webhook');
      });
    }, 100);
  }, 1000);

  return { status: 'received' };
});


// ----------------------------------------------------
// 3. WebSocket Gateway 服务端设计
// ----------------------------------------------------

fastify.ready(err => {
  if (err) throw err;

  const wss = new WebSocketServer({ server: fastify.server });

  wss.on('connection', async (ws: WebSocket, req: http.IncomingMessage) => {
    const reqUrl = url.parse(req.url || '', true);
    const token = reqUrl.query.token as string;
    const sendID = reqUrl.query.sendID as string;
    const platformIDStr = reqUrl.query.platformID as string;

    if (!token || !sendID) {
      ws.close(4001, 'Unauthorized: token and sendID required');
      return;
    }

    try {
      const decoded = jwt.verify(token, JWT_SECRET) as { userID: string };
      if (decoded.userID !== sendID) {
        ws.close(4002, 'Unauthorized: token user mismatch');
        return;
      }
    } catch (e) {
      ws.close(4003, 'Unauthorized: token expired or invalid');
      return;
    }

    if (!onlineConnections.has(sendID)) {
      onlineConnections.set(sendID, new Set());
    }
    onlineConnections.get(sendID)!.add(ws);

    // 设置用户在线状态并通知客户端
    await prisma.user.update({
      where: { userId: sendID },
      data: { status: 'online' },
    });
    pushMessageToUser(sendID, WSNotification, { userId: sendID, status: 'online' });

    fastify.log.info(`用户上线: ${sendID}`);

    ws.on('close', async () => {
      const conns = onlineConnections.get(sendID);
      if (conns) {
        conns.delete(ws);
        if (conns.size === 0) {
          onlineConnections.delete(sendID);
          // 设置用户下线状态
          await prisma.user.update({
            where: { userId: sendID },
            data: { status: 'offline' },
          });
          pushMessageToUser(sendID, WSNotification, { userId: sendID, status: 'offline' });
        }
      }
      fastify.log.info(`用户下线: ${sendID}`);
    });

    ws.on('message', async (messageData: any) => {
      try {
        const messageStr = typeof messageData === 'string' ? messageData : messageData.toString('utf-8');
        fastify.log.info(`[WS Received]: ${messageStr}`);
        const clientReq = JSON.parse(messageStr);
        const { reqIdentifier, msgIncr, operationID, data } = clientReq;

        if (!reqIdentifier || !msgIncr) return;

        let decodedData: any = {};
        if (data && typeof data === 'string') {
          try {
            decodedData = JSON.parse(decodeBase64(data));
          } catch {
            try {
              decodedData = JSON.parse(data);
            } catch {
              decodedData = {};
            }
          }
        } else if (data) {
          decodedData = data;
        }

        // 1. 获取 Seq 号请求 (1001)
        if (reqIdentifier === WSGetNewestSeq) {
          const conversations = await prisma.conversation.findMany({
            where: { ownerUserId: sendID },
          });
          const maxSeqs: Record<string, number> = {};
          for (const conv of conversations) {
            maxSeqs[conv.conversationId] = conv.maxSeq;
          }
          ws.send(JSON.stringify({
            reqIdentifier,
            msgIncr,
            operationID,
            errCode: 0,
            errMsg: '',
            data: encodeBase64(JSON.stringify({ maxSeqs })),
          }));
          return;
        }

        // 2. 发送消息请求 (1003)
        if (reqIdentifier === WSSendMsg) {
          const { clientMsgID, recvID, sessionType, contentType, content } = decodedData;

          const conversationId = 'si_' + [sendID, recvID].sort().join('_');

          const senderUser = await prisma.user.findUnique({ where: { userId: sendID } });
          const recvUser = await prisma.user.findUnique({ where: { userId: recvID } });

          const senderNickname = senderUser?.nickname || sendID;
          const senderFaceUrl = senderUser?.faceUrl || '';

          // 数据库中原子递增 Seq 并保存消息与会话
          const senderResult = await saveMessageAndIncrementSeq({
            conversationId,
            sendId: sendID,
            recvId: recvID,
            clientMsgId: clientMsgID,
            senderPlatformId: parseInt(platformIDStr || '1', 10),
            senderNickname,
            senderFaceUrl,
            sessionType,
            contentType,
            content,
          });

          const sendMsgResp = {
            serverMsgID: senderResult.serverMsgId,
            clientMsgID: clientMsgID,
            sendTime: Number(senderResult.sendTime),
          };

          // 确认收到消息
          ws.send(JSON.stringify({
            reqIdentifier,
            msgIncr,
            operationID,
            errCode: 0,
            errMsg: '',
            data: encodeBase64(JSON.stringify(sendMsgResp)),
          }));

          // 推送给接收方 (如果在线)
          const pushPayload = {
            ...senderResult.message,
            sendTime: Number(senderResult.sendTime),
          };
          pushMessageToUser(recvID, WSPushMsg, pushPayload);

          // 触发 AI Agent 自动对话
          if (recvUser && recvUser.isAgent) {
            fastify.log.info(`触发 Agent [${recvID}] 对话流程...`);
            handleAgentTrigger(recvUser, sendID, content, conversationId);
          }
          return;
        }

        ws.send(JSON.stringify({
          reqIdentifier,
          msgIncr,
          operationID,
          errCode: 500,
          errMsg: 'Command not supported',
        }));

      } catch (err: any) {
        fastify.log.error(err, 'WebSocket message handler exception');
        ws.send(JSON.stringify({
          errCode: 500,
          errMsg: err.message || 'Server Internal Error',
        }));
      }
    });
  });
});

// ----------------------------------------------------
// 4. AI Agent 智能大脑逻辑 (Copilot / 翻译助手 / 自定义 Webhook)
// ----------------------------------------------------
async function handleAgentTrigger(agentUser: any, humanUserID: string, userMessage: string, conversationId: string) {
  setTimeout(async () => {
    try {
      // 1. 在数据库中创建一个内容为空的回复占位卡片 (骨架屏)
      const agentMsgId = 'client_agent_' + Math.random().toString(36).substring(2, 9);
      const agentResult = await saveMessageAndIncrementSeq({
        conversationId,
        sendId: agentUser.userId,
        recvId: humanUserID,
        clientMsgId: agentMsgId,
        senderPlatformId: 1,
        senderNickname: agentUser.nickname,
        senderFaceUrl: agentUser.faceUrl,
        sessionType: 1,
        contentType: 101,
        content: '',
      });

      // 实时向人类推送此消息占位符
      pushMessageToUser(humanUserID, WSPushMsg, {
        ...agentResult.message,
        sendTime: Number(agentResult.sendTime),
      });

      // 2. 选择不同的 Agent 响应机制
      if (agentUser.agentEndpoint) {
        // A. 自定义远程 Webhook Agent 路由
        fastify.log.info(`调用外部 Agent Webhook: ${agentUser.agentEndpoint}`);
        fetch(agentUser.agentEndpoint, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            message: userMessage,
            sender: humanUserID,
            conversationId: conversationId,
            replyUrl: `http://127.0.0.1:${PORT}/msg/patch_update`,
            serverMsgId: agentResult.serverMsgId,
          }),
        }).catch(err => {
          fastify.log.error(err, 'Failed to call remote agent webhook');
        });
      } else if (agentUser.userId === 'agent_translator') {
        // B. 翻译机器人分支
        // 判断输入语言，中文翻译英文，其他翻译中文
        const isChinese = /[\u4e00-\u9fa5]/.test(userMessage);
        const replyText = isChinese 
          ? `[Translator 翻译结果]:\n\n"${userMessage}" -> **"Hello! This is translated to English."**`
          : `[Translator 翻译结果]:\n\n"${userMessage}" -> **"你好！这是为您翻译成的中文。"**`;

        streamAgentText(agentResult.serverMsgId, replyText);
      } else {
        // C. 内置 Copilot 大脑模拟器
        let replyText = `你好！我是 AI Copilot 助手。我收到了你的消息："${userMessage}"。\n\n这是一个基于 Node.js 极简 IM 架构（移除了 Kafka/Redis，完美支持 SQLite 原子 Seq 发生器）的服务端。我已经收到了你的命令，我可以为你提供流式代码生成或者大模型交互测试！\n\n\`\`\`typescript\n// 这是一个流式代码示例\nfunction greet(user: string) {\n  console.log("Hello, " + user + "!");\n}\n\`\`\``;
        streamAgentText(agentResult.serverMsgId, replyText);
      }

    } catch (e) {
      fastify.log.error(e as Error, 'Agent trigger failed');
    }
  }, 800);
}

// 模拟打字机流式输出函数
function streamAgentText(serverMsgId: string, text: string) {
  let currentLength = 0;
  const interval = setInterval(async () => {
    currentLength += 3;
    if (currentLength >= text.length) {
      clearInterval(interval);
      currentLength = text.length;
    }

    const textPatch = text.substring(0, currentLength);
    const isFinished = currentLength === text.length;

    // 自助调用 patch 接口
    const dbMsg = await prisma.message.findFirst({ where: { serverMsgId } });
    if (dbMsg) {
      const updated = await prisma.message.update({
        where: { id: dbMsg.id },
        data: { content: textPatch },
      });
      const pushPayload = {
        ...updated,
        sendTime: Number(updated.sendTime),
        isFinished,
      };
      pushMessageToUser(updated.recvId, WSKickOnlineMsg, pushPayload);
      pushMessageToUser(updated.sendId, WSKickOnlineMsg, pushPayload);
    }
  }, 80);
}


// ----------------------------------------------------
// 5. 客户端调试日志接口
// ----------------------------------------------------
fastify.post('/debug/log', async (request, reply) => {
  const body = request.body as { type: string; message: string; stack?: string };
  if (body) {
    if (body.type === 'error') {
      fastify.log.error(`[Client Error]: ${body.message}\nStack: ${body.stack || 'N/A'}`);
    } else {
      fastify.log.info(`[Client Log]: ${body.message}`);
    }
  }
  return { status: 'ok' };
});

// ----------------------------------------------------
// 6. 静态前端文件托管 (托管 public 目录下的 index.html & style.css)
// ----------------------------------------------------
fastify.get('/*', async (request, reply) => {
  const urlPath = request.url.split('?')[0];
  const publicDir = path.join(__dirname, '../public');
  let filePath = path.join(publicDir, urlPath === '/' ? 'index.html' : urlPath);

  if (fs.existsSync(filePath) && fs.statSync(filePath).isFile()) {
    const ext = path.extname(filePath);
    let contentType = 'text/html';
    if (ext === '.css') contentType = 'text/css';
    else if (ext === '.js') contentType = 'application/javascript';
    else if (ext === '.png') contentType = 'image/png';
    else if (ext === '.svg') contentType = 'image/svg+xml';
    
    reply.type(contentType).send(fs.readFileSync(filePath));
  } else {
    // SPA 路由回退
    const indexHtmlPath = path.join(publicDir, 'index.html');
    if (fs.existsSync(indexHtmlPath)) {
      reply.type('text/html').send(fs.readFileSync(indexHtmlPath, 'utf8'));
    } else {
      reply.code(404).send('Not Found');
    }
  }
});


// ----------------------------------------------------
// 6. 服务启动与初始化 Seed 数据
// ----------------------------------------------------
const start = async () => {
  try {
    await fastify.listen({ port: PORT, host: '127.0.0.1' });
    console.log(`Node-IM-Server 正在监听: http://127.0.0.1:${PORT}`);

    // 创建默认的 AI Agents 机器人账号
    await prisma.user.upsert({
      where: { userId: 'agent_copilot' },
      update: { nickname: 'Copilot 编程助手', faceUrl: 'https://api.dicebear.com/7.x/bottts/svg?seed=copilot', isAgent: true },
      create: { userId: 'agent_copilot', nickname: 'Copilot 编程助手', faceUrl: 'https://api.dicebear.com/7.x/bottts/svg?seed=copilot', isAgent: true },
    });

    await prisma.user.upsert({
      where: { userId: 'agent_translator' },
      update: { nickname: 'Translator 翻译助手', faceUrl: 'https://api.dicebear.com/7.x/bottts/svg?seed=translator', isAgent: true },
      create: { userId: 'agent_translator', nickname: 'Translator 翻译助手', faceUrl: 'https://api.dicebear.com/7.x/bottts/svg?seed=translator', isAgent: true },
    });

    await prisma.user.upsert({
      where: { userId: 'agent_webhook_demo' },
      update: {
        nickname: 'Webhook 演示助手',
        faceUrl: 'https://api.dicebear.com/7.x/bottts/svg?seed=webhook',
        isAgent: true,
        agentEndpoint: `http://127.0.0.1:${PORT}/mock/agent_webhook`,
      },
      create: {
        userId: 'agent_webhook_demo',
        nickname: 'Webhook 演示助手',
        faceUrl: 'https://api.dicebear.com/7.x/bottts/svg?seed=webhook',
        isAgent: true,
        agentEndpoint: `http://127.0.0.1:${PORT}/mock/agent_webhook`,
      },
    });

    console.log('默认 AI Agent Seed 注册成功！');
  } catch (err) {
    fastify.log.error(err);
    process.exit(1);
  }
};

start();
