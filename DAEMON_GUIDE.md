# 生产级加密货币数据收集器 - 后台运行指南

## 🚀 快速启动

### 启动后台服务
```bash
# 使用默认配置启动
./start_daemon.sh

# 使用生产级配置启动 (推荐)
./start_daemon.sh production_config.toml

# 使用自定义配置文件
./start_daemon.sh my_config.toml

# 通过环境变量指定配置文件
CONFIG_FILE=production_config.toml ./start_daemon.sh
```

### 监控服务状态
```bash
# 检查程序状态
./monitor_daemon.sh

# 实时监控 (每5秒刷新)
watch -n 5 ./monitor_daemon.sh

# 查看实时日志
tail -f crypto-collector.log
```

### 停止服务
```bash
./stop_daemon.sh
```

## ⚙️ 配置文件说明

### 📁 配置文件位置
- **默认配置**: `config.toml` - 基础配置，适合开发和测试
- **生产级配置**: `production_config.toml` - 优化的生产环境配置

### 🎯 生产级配置特性
- **可配置的交易所和交易对**: 不再硬编码，完全可配置
- **灵活的重采样间隔**: 支持任意毫秒级重采样窗口
- **智能日志控制**: 可配置统计输出频率和重采样日志频率
- **存储优化**: 可选择是否保存原始数据文件

## 📊 配置详解

### 核心生产级配置
```toml
[production]
resample_interval_ms = 250                 # 重采样窗口（毫秒）

# 配置要收集的交易所和交易对
[[production.exchange_symbols]]
exchange = "upbit"
symbols = ["BTCUSDT", "ETHUSDT"]          # 映射到 KRW-BTC, KRW-ETH

[[production.exchange_symbols]]
exchange = "binance"
symbols = ["BTCUSDT"]
```

### 存储配置
```toml
[storage]
raw_data_enabled = false                   # 禁用原始数据，节省磁盘空间
output_dir = "./production_output"         # 输出目录
file_flush_interval_secs = 5              # 文件刷新间隔
expected_data_interval_ms = 100           # 期望数据更新间隔
```

### 监控配置
```toml
[monitoring]
stats_output_interval_secs = 120          # 统计输出间隔（推荐120-300秒）
log_resample_every_n = 10                 # 每N个重采样数据显示详细日志
```

## 🎛️ 配置调优建议

### 生产环境推荐配置
```bash
# 使用生产级配置，禁用原始数据写入
./start_daemon.sh production_config.toml
```

### 开发/调试环境
```bash
# 使用默认配置，启用详细日志
RUST_LOG=debug ./start_daemon.sh
```

### 自定义交易所组合
编辑 `production_config.toml`:
```toml
[[production.exchange_symbols]]
exchange = "upbit"
symbols = ["BTCUSDT", "ETHUSDT", "ADAUSDT"]

[[production.exchange_symbols]]
exchange = "binance" 
symbols = ["BTCUSDT", "ETHUSDT"]

[[production.exchange_symbols]]
exchange = "bithumb"
symbols = ["BTCUSDT"]
```

## 📁 文件说明

### 配置文件
- `config.toml` - 默认配置文件
- `production_config.toml` - 生产级配置文件
- 可以创建自定义配置文件

### 运行时文件
- `crypto-collector.pid` - 进程ID文件
- `crypto-collector.log` - 程序输出日志
- `crypto-collector-error.log` - 错误日志

### 数据文件
输出目录由配置文件的 `storage.output_dir` 决定：
- `production_resampled_250ms_*.jsonl` - 重采样数据
- `production_raw_data_*.jsonl` - 原始数据 (可选)

## 🔧 故障排除

### 检查程序状态
```bash
./monitor_daemon.sh
```

### 查看配置加载情况
```bash
# 查看程序启动日志
head -20 crypto-collector.log
```

### 验证配置文件格式
```bash
# 测试配置文件是否正确
cargo run --example production_multi_exchange_collector --
```

### 常见问题
1. **配置文件格式错误**: 检查TOML语法，确保所有字符串用引号
2. **交易所连接失败**: 检查网络连接和交易所API状态
3. **权限问题**: 确保脚本有执行权限和输出目录写权限

## 🎯 生产环境建议

```bash
# 推荐的生产环境启动命令
./start_daemon.sh production_config.toml

# 定时监控脚本 (添加到crontab)
# */5 * * * * /path/to/crypto-collector/monitor_daemon.sh >> /var/log/crypto-monitor.log 2>&1
```

## 📈 性能优化建议

### 磁盘空间优化
```toml
[storage]
raw_data_enabled = false  # 禁用原始数据，节省90%+磁盘空间
```

### 网络优化
```toml
[production]
resample_interval_ms = 500  # 增大重采样间隔减少计算负载

[monitoring]
stats_output_interval_secs = 300  # 减少日志输出频率
log_resample_every_n = 50         # 减少重采样日志频率
```