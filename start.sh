#!/bin/bash

# Clear terminal and print banner
clear
echo -e "\033[1;36m====================================================\033[0m"
echo -e "\033[1;36m      OpenIM 极简单用户智能体平台 一键启动脚本       \033[0m"
echo -e "\033[1;36m====================================================\033[0m"
echo ""

# Get the script directory
DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" >/dev/null 2>&1 && pwd )"
cd "$DIR"

# 1. Check Node.js version
if ! command -v node &> /dev/null; then
    echo -e "\033[0;31m[错误] 未检测到 Node.js，请先安装 Node.js (建议 v18+)。\033[0m"
    exit 1
fi
echo -e "\033[0;32m[检测] Node.js 已安装: $(node -v)\033[0m"

# 2. Install dependencies if node_modules doesn't exist
if [ ! -d "node_modules" ]; then
    echo -e "\033[0;33m[配置] 检测到未安装依赖，正在安装 node_modules...\033[0m"
    npm install
    if [ $? -ne 0 ]; then
        echo -e "\033[0;31m[错误] 依赖安装失败，请检查网络或配置。\033[0m"
        exit 1
    fi
    echo -e "\033[0;32m[成功] 依赖安装完成！\033[0m"
else
    echo -e "\033[0;32m[检测] node_modules 已存在，跳过安装。\033[0m"
fi

# 3. Check SQLite DB and push schema if missing
if [ ! -f "prisma/dev.db" ]; then
    echo -e "\033[0;33m[配置] 检测到数据库未初始化，正在配置 SQLite 数据库表...\033[0m"
    npx prisma db push
    if [ $? -ne 0 ]; then
        echo -e "\033[0;31m[错误] 数据库初始化失败，请检查 prisma/schema.prisma。\033[0m"
        exit 1
    fi
    echo -e "\033[0;32m[成功] 数据库初始化成功！\033[0m"
else
    echo -e "\033[0;32m[检测] SQLite 数据库已存在，跳过初始化。\033[0m"
fi

# 4. Start the server
echo ""
echo -e "\033[1;32m[启动] 正在启动 Fastify + WebSocket 极简 IM 服务...\033[0m"
echo -e "\033[1;36m----------------------------------------------------\033[0m"
echo -e " 🚀 访问地址: \033[1;35mhttp://127.0.0.1:3300\033[0m"
echo -e " 💡 开发者控制台日志已开始记录..."
echo -e "\033[1;36m----------------------------------------------------\033[0m"
echo ""

npm run dev
