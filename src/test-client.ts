import WebSocket from 'ws';

const HTTP_URL = 'http://127.0.0.1:3300';
const WS_URL = 'ws://127.0.0.1:3300';

function encodeBase64(str: string): string {
  return Buffer.from(str).toString('base64');
}

function decodeBase64(b64: string): string {
  return Buffer.from(b64, 'base64').toString('utf-8');
}

async function runTest() {
  console.log('--- 开始 IM Server 并发流式测试 ---');

  // 1. 注册 AI Agent
  console.log('1. 正在注册 AI Agent (agent_copilot)...');
  const regResp = await fetch(`${HTTP_URL}/user/user_register`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      users: [
        {
          userID: 'agent_copilot',
          nickname: 'Copilot 助手',
          faceURL: 'https://api.dicebear.com/7.x/bottts/svg?seed=copilot',
          isAgent: true
        }
      ]
    })
  });
  console.log('Agent 注册状态:', await regResp.json());

  // 2. 获取人类用户 (human_tom) 的登录 Token
  console.log('\n2. 正在获取用户 human_tom 的 Token...');
  const tokenResp = await fetch(`${HTTP_URL}/auth/get_user_token`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      userID: 'human_tom',
      platformID: 1
    })
  });
  const tokenData = await tokenResp.json() as any;
  const token = tokenData.data.token;
  console.log('Token 获取成功:', token.substring(0, 30) + '...');

  // 3. 建立 WebSocket 连接
  console.log('\n3. 正在建立 WebSocket 连接...');
  const wsUrl = `${WS_URL}/?token=${token}&sendID=human_tom&platformID=1&operationID=op_${Date.now()}`;
  const ws = new WebSocket(wsUrl);

  ws.on('open', () => {
    console.log('WebSocket 连接成功！正在向 agent_copilot 发送测试消息...');

    // 4. 发送消息（WSSendMsg, 1003）
    const msgData = {
      clientMsgID: 'client_uuid_' + Math.random().toString(36).substring(2, 9),
      recvID: 'agent_copilot',
      sessionType: 1, // 单聊
      contentType: 101, // 文本
      content: '你好，Copilot！请给我介绍一下极简重构。'
    };

    const payload = {
      reqIdentifier: 1003,
      token: token,
      sendID: 'human_tom',
      operationID: 'op_send_' + Date.now(),
      msgIncr: 'req_1',
      data: encodeBase64(JSON.stringify(msgData))
    };

    ws.send(JSON.stringify(payload));
  });

  ws.on('message', (rawData: string) => {
    try {
      const resp = JSON.parse(rawData);
      const { reqIdentifier, errCode, errMsg, data } = resp;

      if (errCode !== 0) {
        console.error('收到服务端错误应答:', errMsg);
        return;
      }

      const decodedString = decodeBase64(data || '');
      const parsedData = decodedString ? JSON.parse(decodedString) : null;

      // 发送消息成功应答 (1003)
      if (reqIdentifier === 1003) {
        console.log(`\n消息发送成功！服务端分配 MsgID: ${parsedData.serverMsgID}`);
        console.log('正在等待 Agent 思考与流式输出...\n');
        return;
      }

      // 收到新消息推送 (2001) —— 比如 Agent 创建的骨架回复
      if (reqIdentifier === 2001) {
        if (parsedData.sendID === 'agent_copilot') {
          console.log(`[推送] 收到 Agent 初始回复骨架 (MsgID: ${parsedData.serverMsgId})`);
        }
        return;
      }

      // 收到消息状态/内容更新推送 (2002) —— AI 流式吐字
      if (reqIdentifier === 2002) {
        // 清除终端当前行并输出增量进度
        process.stdout.write(`\r[Agent 正在回复中]: ${parsedData.content}`);
        
        if (parsedData.isFinished) {
          process.stdout.write('\n\n--- Agent 回复生成完成！--- \n');
          console.log('关闭 WebSocket，测试结束。');
          ws.close();
          process.exit(0);
        }
      }

    } catch (e: any) {
      console.error('解析 WebSocket 数据出错:', e.message);
    }
  });

  ws.on('error', (err) => {
    console.error('WebSocket 连接发生错误:', err);
  });

  ws.on('close', (code, reason) => {
    console.log(`WebSocket 连接断开 (Code: ${code}, Reason: ${reason})`);
  });
}

runTest().catch(console.error);
