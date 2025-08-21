#!/bin/bash

# 停止加密货币数据收集器后台进程

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PID_FILE="./crypto-collector.pid"

if [ ! -f "$PID_FILE" ]; then
    echo "❌ 未找到PID文件，程序可能未运行"
    exit 1
fi

PID=$(cat "$PID_FILE")

if ! ps -p "$PID" > /dev/null 2>&1; then
    echo "❌ 进程 $PID 不存在，清理PID文件"
    rm -f "$PID_FILE"
    exit 1
fi

echo "🛑 停止加密货币数据收集器 (PID: $PID)..."

# 发送SIGTERM信号进行优雅关闭
kill -TERM "$PID"

# 等待进程结束
for i in {1..30}; do
    if ! ps -p "$PID" > /dev/null 2>&1; then
        echo "✅ 程序已优雅关闭"
        rm -f "$PID_FILE"
        exit 0
    fi
    echo -n "."
    sleep 1
done

echo ""
echo "⚠️  程序未在30秒内关闭，强制终止..."
kill -KILL "$PID" 2>/dev/null || true

# 再次检查
if ps -p "$PID" > /dev/null 2>&1; then
    echo "❌ 无法终止进程 $PID"
    exit 1
else
    echo "✅ 程序已强制终止"
    rm -f "$PID_FILE"
fi