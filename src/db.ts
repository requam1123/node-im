import { PrismaClient } from '@prisma/client';

export const prisma = new PrismaClient();

export interface SendMessageDto {
  conversationId: string;
  sendId: string;
  recvId: string;
  groupId?: string;
  clientMsgId: string;
  senderPlatformId: number;
  senderNickname: string;
  senderFaceUrl: string;
  sessionType: number;
  contentType: number;
  content: string;
}

/**
 * 保存消息并在事务中递增会话的序列号 (Seq)。
 * 自动处理发送方会话和接收方会话的 maxSeq 与 unreadCount。
 */
export async function saveMessageAndIncrementSeq(msg: SendMessageDto) {
  const serverMsgId = `srv_${Math.random().toString(36).substring(2, 11)}`;
  const sendTime = BigInt(Date.now());
  const groupId = msg.groupId || '';

  return await prisma.$transaction(async (tx) => {
    // 1. 查询当前 conversationId 下最大的 seq 号
    const lastMsg = await tx.message.findFirst({
      where: { conversationId: msg.conversationId },
      orderBy: { seq: 'desc' },
      select: { seq: true },
    });

    const nextSeq = lastMsg ? lastMsg.seq + 1 : 1;

    // 2. 创建单条消息记录
    const createdMsg = await tx.message.create({
      data: {
        conversationId: msg.conversationId,
        seq: nextSeq,
        sendId: msg.sendId,
        recvId: msg.recvId,
        groupId: groupId,
        clientMsgId: msg.clientMsgId,
        serverMsgId: serverMsgId,
        senderPlatformId: msg.senderPlatformId,
        senderNickname: msg.senderNickname,
        senderFaceUrl: msg.senderFaceUrl,
        sessionType: msg.sessionType,
        contentType: msg.contentType,
        content: msg.content,
        sendTime: sendTime,
        isRevoked: false,
        hasRead: false,
      },
    });

    // 3. 更新或创建发送方的会话 (自己发的消息，未读数不增加)
    await tx.conversation.upsert({
      where: {
        ownerUserId_conversationId: {
          ownerUserId: msg.sendId,
          conversationId: msg.conversationId,
        },
      },
      update: {
        maxSeq: nextSeq,
      },
      create: {
        ownerUserId: msg.sendId,
        conversationId: msg.conversationId,
        conversationType: msg.sessionType,
        userId: msg.recvId,
        groupId: groupId,
        maxSeq: nextSeq,
        unreadCount: 0,
      },
    });

    // 4. 更新或创建接收方的会话 (对方未读数加 1)
    await tx.conversation.upsert({
      where: {
        ownerUserId_conversationId: {
          ownerUserId: msg.recvId,
          conversationId: msg.conversationId,
        },
      },
      update: {
        maxSeq: nextSeq,
        unreadCount: { increment: 1 },
      },
      create: {
        ownerUserId: msg.recvId,
        conversationId: msg.conversationId,
        conversationType: msg.sessionType,
        userId: msg.sendId,
        groupId: groupId,
        maxSeq: nextSeq,
        unreadCount: 1,
      },
    });

    return {
      message: createdMsg,
      seq: nextSeq,
      serverMsgId,
      sendTime,
    };
  });
}

/**
 * 标记消息为已读并清空会话未读数
 */
export async function markMessagesAsRead(ownerUserId: string, conversationId: string) {
  return await prisma.$transaction(async (tx) => {
    // 1. 将该会话中所有接收者为当前用户的未读消息标为已读
    await tx.message.updateMany({
      where: {
        conversationId: conversationId,
        recvId: ownerUserId,
        hasRead: false,
      },
      data: {
        hasRead: true,
      },
    });

    // 2. 清零会话未读数
    await tx.conversation.updateMany({
      where: {
        ownerUserId: ownerUserId,
        conversationId: conversationId,
      },
      data: {
        unreadCount: 0,
      },
    });

    return { success: true };
  });
}

/**
 * 撤回消息
 */
export async function revokeMessage(serverMsgId: string, sendId: string) {
  const dbMsg = await prisma.message.findFirst({
    where: { serverMsgId: serverMsgId },
  });

  if (!dbMsg) {
    throw new Error('消息未找到');
  }

  if (dbMsg.sendId !== sendId) {
    throw new Error('无权撤回他人的消息');
  }

  const updatedMsg = await prisma.message.update({
    where: { id: dbMsg.id },
    data: {
      isRevoked: true,
      content: '你撤回了一条消息',
    },
  });

  return updatedMsg;
}
