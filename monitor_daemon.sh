#!/bin/bash

# 监控加密货币数据收集器状态

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

PID_FILE="./crypto-collector.pid"
LOG_FILE="./crypto-collector.log"
ERROR_LOG_FILE="./crypto-collector-error.log"

check_status() {
    if [ ! -f "$PID_FILE" ]; then
        echo "❌ 程序未运行 (无PID文件)"
        return 1
    fi

    PID=$(cat "$PID_FILE")
    if ! ps -p "$PID" > /dev/null 2>&1; then
        echo "❌ 程序未运行 (PID $PID 不存在)"
        rm -f "$PID_FILE"
        return 1
    fi

    # 获取进程运行时间
    START_TIME=$(ps -o lstart= -p "$PID" | xargs)
    CPU_USAGE=$(ps -o %cpu= -p "$PID" | xargs)
    MEM_USAGE=$(ps -o %mem= -p "$PID" | xargs)
    
    echo "✅ 程序正在运行"
    echo "   PID: $PID"
    echo "   启动时间: $START_TIME"
    echo "   CPU使用率: ${CPU_USAGE}%"
    echo "   内存使用率: ${MEM_USAGE}%"
    return 0
}

show_file_stats() {
    echo ""
    echo "📁 输出文件统计:"
    
    if [ -d "./production_output" ]; then
        RESAMPLED_FILES=$(find ./production_output -name "production_resampled_250ms_*.jsonl" 2>/dev/null | wc -l)
        RAW_FILES=$(find ./production_output -name "production_raw_data_*.jsonl" 2>/dev/null | wc -l)
        
        echo "   - 重采样数据文件: $RESAMPLED_FILES 个"
        echo "   - 原始数据文件: $RAW_FILES 个"
        
        # 显示最新文件的行数
        LATEST_RESAMPLED=$(find ./production_output -name "production_resampled_250ms_*.jsonl" 2>/dev/null | sort | tail -1)
        if [ -n "$LATEST_RESAMPLED" ]; then
            RESAMPLED_LINES=$(wc -l < "$LATEST_RESAMPLED" 2>/dev/null || echo "0")
            echo "   - 最新重采样文件: $(basename "$LATEST_RESAMPLED") ($RESAMPLED_LINES 行)"
        fi
        
        LATEST_RAW=$(find ./production_output -name "production_raw_data_*.jsonl" 2>/dev/null | sort | tail -1)
        if [ -n "$LATEST_RAW" ]; then
            RAW_LINES=$(wc -l < "$LATEST_RAW" 2>/dev/null || echo "0")
            echo "   - 最新原始文件: $(basename "$LATEST_RAW") ($RAW_LINES 行)"
        fi
    else
        echo "   - 输出目录不存在"
    fi
}

show_recent_logs() {
    echo ""
    echo "📝 最近日志 (最后10行):"
    if [ -f "$LOG_FILE" ]; then
        echo "--- 程序日志 ---"
        tail -5 "$LOG_FILE" 2>/dev/null || echo "无法读取日志文件"
    fi
    
    if [ -f "$ERROR_LOG_FILE" ] && [ -s "$ERROR_LOG_FILE" ]; then
        echo "--- 错误日志 ---"
        tail -5 "$ERROR_LOG_FILE" 2>/dev/null || echo "无法读取错误日志文件"
    fi
}

# 主程序
echo "🔍 加密货币数据收集器状态检查"
echo "========================================"

if check_status; then
    show_file_stats
    show_recent_logs
    
    echo ""
    echo "📊 监控命令:"
    echo "   tail -f $LOG_FILE         # 实时查看程序日志"
    echo "   tail -f $ERROR_LOG_FILE   # 实时查看错误日志"
    echo "   watch -n 5 ./monitor_daemon.sh # 每5秒自动刷新状态"
    echo "   ./stop_daemon.sh          # 停止程序"
else
    echo ""
    echo "🚀 启动命令:"
    echo "   ./start_daemon.sh                    # 启动 (启用原始数据)"
    echo "   DISABLE_RAW_DATA=1 ./start_daemon.sh # 启动 (禁用原始数据)"
fi