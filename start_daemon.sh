#!/bin/bash

# 🚀 加密货币数据收集器交互式启动程序
# Interactive Crypto Collector Launcher

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# 配置
PID_FILE="./crypto-collector.pid"
LOG_FILE="./crypto-collector.log"
ERROR_LOG_FILE="./crypto-collector-error.log"

# 颜色定义
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# 打印彩色文本
print_color() {
    echo -e "${1}${2}${NC}"
}

# 显示标题
show_header() {
    clear
    print_color $CYAN "=================================================================="
    print_color $CYAN "🚀 加密货币数据收集器 - 交互式启动程序"
    print_color $CYAN "   Crypto Collector Interactive Launcher"
    print_color $CYAN "=================================================================="
    echo ""
}

# 检查当前运行状态
check_running_status() {
    if [ -f "$PID_FILE" ]; then
        PID=$(cat "$PID_FILE")
        if ps -p "$PID" > /dev/null 2>&1; then
            print_color $GREEN "✅ 发现正在运行的实例 (PID: $PID)"
            echo "   日志文件: $LOG_FILE"
            echo "   错误日志: $ERROR_LOG_FILE"
            echo ""
            return 0
        else
            print_color $YELLOW "🧹 清理过时的PID文件"
            rm -f "$PID_FILE"
            echo ""
            return 1
        fi
    else
        return 1
    fi
}

# 显示可用程序列表
show_program_menu() {
    print_color $BLUE "📋 可用的生产环境程序："
    echo ""
    echo "   1️⃣  生产级数据收集器"
    echo "       - 多种配置模式可选"
    echo ""
    echo "   2️⃣  Upbit KRW-USDT 专项测试"
    echo "       - 专门测试KRW-USDT交易对"
    echo "       - 30秒测试，验证数据质量"
    echo ""
    echo "   3️⃣  Hyperliquid 连接测试"
    echo "       - 测试Hyperliquid WebSocket连接"
    echo "       - BTC/ETH 永续合约数据"
    echo ""
    echo "   4️⃣  调试模式数据收集器"
    echo "       - 详细调试日志"
    echo "       - 适用于故障排查"
    echo ""
    echo "   5️⃣  查看运行状态"
    echo "       - 查看当前程序状态"
    echo "       - 实时日志监控"
    echo ""
    echo "   6️⃣  停止当前程序"
    echo "       - 安全停止正在运行的程序"
    echo ""
    echo "   0️⃣  退出"
    echo ""
}

# 显示生产级数据收集器子菜单
show_production_submenu() {
    clear
    print_color $CYAN "=================================================================="
    print_color $CYAN "🚀 生产级数据收集器 - 配置选择"
    print_color $CYAN "   Production Data Collector Configuration"
    print_color $CYAN "=================================================================="
    echo ""
    
    print_color $BLUE "📋 选择生产环境配置："
    echo ""
    echo "   1️⃣  标准模式 (推荐)"
    echo "       - Upbit: KRW-BTC, KRW-USDT"
    echo "       - Binance: BTCUSDT"
    echo "       - Hyperliquid: BTCUSD, ETHUSD"
    echo "       - 250ms重采样窗口"
    echo ""
    echo "   2️⃣  韩元专属模式"
    echo "       - 只收集Upbit KRW交易对"
    echo "       - KRW-BTC, KRW-USDT"
    echo "       - 适合韩元市场分析"
    echo ""
    echo "   3️⃣  USDT专属模式"
    echo "       - 只收集USDT交易对"
    echo "       - Binance: BTCUSDT"
    echo "       - Upbit: KRW-USDT (对比)"
    echo ""
    echo "   4️⃣  衍生品模式"
    echo "       - 专注Hyperliquid永续合约"
    echo "       - BTCUSD, ETHUSD等"
    echo "       - 适合衍生品套利"
    echo ""
    echo "   5️⃣  全市场模式"
    echo "       - 所有交易所全覆盖"
    echo "       - 最大数据量收集"
    echo "       - 高性能要求"
    echo ""
    echo "   0️⃣  返回主菜单"
    echo ""
}

# 启动生产级数据收集器 (通用函数)
start_production_collector_with_mode() {
    local mode_name="$1"
    local config_override="$2"
    
    print_color $YELLOW "🚀 启动生产级数据收集器 - $mode_name..."
    echo ""
    
    # 检查配置文件
    if [ ! -f "config.toml" ]; then
        print_color $RED "❌ 配置文件 config.toml 不存在"
        echo "正在创建默认配置..."
        cargo run --bin crypto-collector -- --generate-config > /dev/null 2>&1 || true
    fi
    
    # 创建输出目录
    mkdir -p ./production_output
    
    print_color $BLUE "📦 构建程序..."
    cargo build --release --example production_multi_exchange_collector
    
    print_color $BLUE "🔧 使用配置: $mode_name 模式"
    
    # 根据配置选择启动方式
    if [ -n "$config_override" ]; then
        # 使用环境变量或特殊配置
        print_color $BLUE "   配置覆盖: $config_override"
        eval "RUST_LOG=info $config_override nohup ./target/release/examples/production_multi_exchange_collector" \
            "> \"$LOG_FILE\" 2> \"$ERROR_LOG_FILE\" &"
    else
        # 使用默认配置
        RUST_LOG=info nohup ./target/release/examples/production_multi_exchange_collector \
            > "$LOG_FILE" \
            2> "$ERROR_LOG_FILE" &
    fi
    
    PID=$!
    echo $PID > "$PID_FILE"
    
    # 等待程序启动
    sleep 3
    
    if ps -p "$PID" > /dev/null 2>&1; then
        print_color $GREEN "✅ 生产级数据收集器启动成功!"
        echo "   PID: $PID"
        echo "   模式: $mode_name"
        echo "   日志文件: $LOG_FILE"
        echo "   输出目录: ./production_output/"
        return 0
    else
        print_color $RED "❌ 启动失败!"
        echo "   检查错误日志: cat $ERROR_LOG_FILE"
        rm -f "$PID_FILE"
        return 1
    fi
}

# 启动标准模式
start_standard_mode() {
    start_production_collector_with_mode "标准模式 (全市场)" ""
}

# 启动韩元专属模式
start_krw_only_mode() {
    # 创建临时配置，只包含Upbit KRW交易对
    start_production_collector_with_mode "韩元专属模式" "PRODUCTION_MODE=krw_only"
}

# 启动USDT专属模式
start_usdt_mode() {
    start_production_collector_with_mode "USDT专属模式" "PRODUCTION_MODE=usdt_only"
}

# 启动衍生品模式
start_derivatives_mode() {
    start_production_collector_with_mode "衍生品模式 (Hyperliquid)" "PRODUCTION_MODE=derivatives"
}

# 启动全市场模式
start_full_market_mode() {
    start_production_collector_with_mode "全市场模式 (最大覆盖)" "PRODUCTION_MODE=full_market"
}

# 原有的启动生产级数据收集器函数 (保持兼容性)
start_production_collector() {
    start_standard_mode
}

# 启动KRW-USDT测试程序
start_krw_usdt_test() {
    print_color $YELLOW "🧪 启动Upbit KRW-USDT专项测试..."
    echo ""
    
    print_color $BLUE "📦 构建测试程序..."
    cargo build --example test_upbit_krw_usdt
    
    print_color $BLUE "🔬 运行KRW-USDT连接测试..."
    RUST_LOG=info ./target/debug/examples/test_upbit_krw_usdt
}

# 启动Hyperliquid连接测试
start_hyperliquid_test() {
    print_color $YELLOW "🧪 启动Hyperliquid连接测试..."
    echo ""
    
    print_color $BLUE "📦 构建测试程序..."
    cargo build --example test_hyperliquid_connection
    
    print_color $BLUE "🔬 运行Hyperliquid WebSocket连接测试..."
    RUST_LOG=info ./target/debug/examples/test_hyperliquid_connection
}

# 启动调试模式
start_debug_mode() {
    print_color $YELLOW "🐛 启动调试模式数据收集器..."
    echo ""
    
    # 创建输出目录
    mkdir -p ./production_output
    
    print_color $BLUE "📦 构建程序..."
    cargo build --release --example production_multi_exchange_collector
    
    print_color $BLUE "🔧 启动调试模式 (详细日志)..."
    
    # 启动后台进程（调试模式）
    RUST_LOG=debug nohup ./target/release/examples/production_multi_exchange_collector \
        > "$LOG_FILE" \
        2> "$ERROR_LOG_FILE" &
    
    PID=$!
    echo $PID > "$PID_FILE"
    
    # 等待程序启动
    sleep 3
    
    if ps -p "$PID" > /dev/null 2>&1; then
        print_color $GREEN "✅ 调试模式启动成功!"
        echo "   PID: $PID"
        echo "   模式: 调试模式 (详细日志)"
        echo "   日志文件: $LOG_FILE"
        echo "   输出目录: ./production_output/"
        return 0
    else
        print_color $RED "❌ 启动失败!"
        echo "   检查错误日志: cat $ERROR_LOG_FILE"
        rm -f "$PID_FILE"
        return 1
    fi
}

# 查看运行状态
show_status() {
    print_color $BLUE "📊 系统状态检查..."
    echo ""
    
    if check_running_status; then
        PID=$(cat "$PID_FILE")
        
        # 显示进程信息
        print_color $GREEN "🔄 进程信息:"
        ps -p "$PID" -o pid,ppid,cmd,etime,pcpu,pmem
        echo ""
        
        # 显示最近日志
        if [ -f "$LOG_FILE" ]; then
            print_color $BLUE "📄 最近日志 (最后10行):"
            tail -n 10 "$LOG_FILE"
            echo ""
        fi
        
        # 显示监控选项
        print_color $CYAN "📊 监控选项:"
        echo "   tail -f $LOG_FILE         # 实时查看日志"
        echo "   tail -f $ERROR_LOG_FILE   # 实时查看错误日志"
        echo "   kill $PID                 # 手动停止进程"
    else
        print_color $YELLOW "⚠️  没有检测到正在运行的程序"
    fi
}

# 停止当前程序
stop_current_program() {
    if [ -f "$PID_FILE" ]; then
        PID=$(cat "$PID_FILE")
        if ps -p "$PID" > /dev/null 2>&1; then
            print_color $YELLOW "🛑 正在停止程序 (PID: $PID)..."
            kill "$PID"
            
            # 等待程序结束
            for i in {1..10}; do
                if ! ps -p "$PID" > /dev/null 2>&1; then
                    break
                fi
                sleep 1
            done
            
            if ps -p "$PID" > /dev/null 2>&1; then
                print_color $RED "⚠️  强制终止程序..."
                kill -9 "$PID"
            fi
            
            rm -f "$PID_FILE"
            print_color $GREEN "✅ 程序已停止"
        else
            print_color $YELLOW "⚠️  程序未运行，清理PID文件"
            rm -f "$PID_FILE"
        fi
    else
        print_color $YELLOW "⚠️  没有检测到正在运行的程序"
    fi
}

# 等待用户按键
wait_for_key() {
    echo ""
    print_color $CYAN "按任意键继续..."
    read -n 1 -s -r
}

# 读取单个字符（无需回车）
read_single_key() {
    read -n 1 -s -r key
    echo "$key"
}

# 生产级数据收集器子菜单处理
production_submenu() {
    while true; do
        show_production_submenu
        
        print_color $PURPLE "请选择配置模式 (1-5, 0返回): "
        choice=$(read_single_key)
        echo ""
        
        case $choice in
            1)
                echo ""
                print_color $BLUE "选择: 标准模式 (推荐)"
                if check_running_status; then
                    print_color $YELLOW "⚠️  程序已在运行，是否要重启？(y/N): "
                    restart=$(read_single_key)
                    echo ""
                    if [[ $restart =~ ^[Yy]$ ]]; then
                        stop_current_program
                        echo ""
                        start_standard_mode
                    fi
                else
                    start_standard_mode
                fi
                wait_for_key
                ;;
            2)
                echo ""
                print_color $BLUE "选择: 韩元专属模式"
                if check_running_status; then
                    print_color $YELLOW "⚠️  程序已在运行，是否要重启？(y/N): "
                    restart=$(read_single_key)
                    echo ""
                    if [[ $restart =~ ^[Yy]$ ]]; then
                        stop_current_program
                        echo ""
                        start_krw_only_mode
                    fi
                else
                    start_krw_only_mode
                fi
                wait_for_key
                ;;
            3)
                echo ""
                print_color $BLUE "选择: USDT专属模式"
                if check_running_status; then
                    print_color $YELLOW "⚠️  程序已在运行，是否要重启？(y/N): "
                    restart=$(read_single_key)
                    echo ""
                    if [[ $restart =~ ^[Yy]$ ]]; then
                        stop_current_program
                        echo ""
                        start_usdt_mode
                    fi
                else
                    start_usdt_mode
                fi
                wait_for_key
                ;;
            4)
                echo ""
                print_color $BLUE "选择: 衍生品模式"
                if check_running_status; then
                    print_color $YELLOW "⚠️  程序已在运行，是否要重启？(y/N): "
                    restart=$(read_single_key)
                    echo ""
                    if [[ $restart =~ ^[Yy]$ ]]; then
                        stop_current_program
                        echo ""
                        start_derivatives_mode
                    fi
                else
                    start_derivatives_mode
                fi
                wait_for_key
                ;;
            5)
                echo ""
                print_color $BLUE "选择: 全市场模式"
                if check_running_status; then
                    print_color $YELLOW "⚠️  程序已在运行，是否要重启？(y/N): "
                    restart=$(read_single_key)
                    echo ""
                    if [[ $restart =~ ^[Yy]$ ]]; then
                        stop_current_program
                        echo ""
                        start_full_market_mode
                    fi
                else
                    start_full_market_mode
                fi
                wait_for_key
                ;;
            0)
                print_color $GREEN "📤 返回主菜单"
                return
                ;;
            *)
                print_color $RED "❌ 无效选择，请输入 0-5"
                sleep 1
                ;;
        esac
    done
}

# 主菜单循环
main_menu() {
    while true; do
        show_header
        
        # 检查运行状态
        if check_running_status; then
            print_color $YELLOW "⚠️  检测到正在运行的程序，某些操作可能会冲突"
            echo ""
        fi
        
        show_program_menu
        
        print_color $PURPLE "请选择操作 (1-6, 0退出): "
        choice=$(read_single_key)
        echo ""
        
        case $choice in
            1)
                echo ""
                print_color $BLUE "进入生产级数据收集器配置..."
                production_submenu
                ;;
            2)
                echo ""
                start_krw_usdt_test
                wait_for_key
                ;;
            3)
                echo ""
                start_hyperliquid_test
                wait_for_key
                ;;
            4)
                echo ""
                if check_running_status; then
                    print_color $YELLOW "⚠️  程序已在运行，是否要重启为调试模式？(y/N): "
                    restart=$(read_single_key)
                    echo ""
                    if [[ $restart =~ ^[Yy]$ ]]; then
                        stop_current_program
                        echo ""
                        start_debug_mode
                    fi
                else
                    start_debug_mode
                fi
                wait_for_key
                ;;
            5)
                echo ""
                show_status
                wait_for_key
                ;;
            6)
                echo ""
                stop_current_program
                wait_for_key
                ;;
            0)
                print_color $GREEN "👋 退出程序"
                exit 0
                ;;
            *)
                print_color $RED "❌ 无效选择，请输入 0-6"
                sleep 1
                ;;
        esac
    done
}

# 如果有命令行参数，使用旧的非交互模式
if [ $# -gt 0 ]; then
    print_color $BLUE "🔧 使用命令行参数，启动传统模式..."
    CONFIG_FILE="${1:-config.toml}"
    
    if [ ! -f "$CONFIG_FILE" ]; then
        print_color $RED "❌ 配置文件不存在: $CONFIG_FILE"
        exit 1
    fi
    
    if check_running_status; then
        exit 0
    fi
    
    start_production_collector
    exit $?
fi

# 启动交互模式
main_menu