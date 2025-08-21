# TesGol - Professional Cryptocurrency Data Collector

[![Rust](https://img.shields.io/badge/language-Rust-orange.svg)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Build Status](https://img.shields.io/badge/build-passing-brightgreen.svg)](https://github.com/your-username/TesGol)

TesGol是一个高性能的加密货币数据收集器，专为生产环境设计，支持多交易所实时数据采集和价格对齐分析。

## ✨ 核心特性

- 🚀 **多交易所支持**: Upbit、Binance、Bithumb
- 💱 **价格对齐**: KRW-USDT支持，实现韩元与美元市场价格对比
- ⚡ **高频采样**: 250ms重采样窗口，确保数据时效性
- 📊 **实时监控**: 完整的数据质量监控和统计报告
- 🛡️ **生产就绪**: 后台运行、日志管理、故障恢复
- 🎯 **交互式管理**: 用户友好的启动和管理界面

## 🎯 主要用途

- **套利分析**: 跨交易所价格差异监控
- **市场研究**: 韩元(KRW)与美元(USDT)市场价格对比
- **风险管理**: 实时价格监控和预警
- **数据科学**: 高质量的金融数据源

## 🚀 快速开始

### 前置要求

- Rust 1.70+ 
- 稳定的网络连接
- Linux/macOS/Windows

### 安装

```bash
git clone https://github.com/your-username/TesGol.git
cd TesGol
cargo build --release
```

### 交互式启动

```bash
./start_daemon.sh
```

选择以下选项之一：
- **1️⃣ 生产级数据收集器** - 完整的多交易所数据采集
- **2️⃣ KRW-USDT专项测试** - 快速验证连接和数据质量
- **3️⃣ 调试模式** - 详细日志用于故障排查
- **4️⃣ 查看运行状态** - 监控当前运行状态
- **5️⃣ 停止当前程序** - 安全停止服务

### 命令行启动

```bash
# 使用默认配置
./start_daemon.sh config.toml

# 直接运行生产级收集器
./target/release/examples/production_multi_exchange_collector
```

## 📊 支持的交易对

### Upbit (韩国)
- **KRW-BTC**: 韩元计价的比特币
- **KRW-USDT**: 韩元计价的USDT (价格对齐关键)

### Binance (全球)
- **BTCUSDT**: 美元计价的比特币

### 价格对齐分析
通过同时采集KRW-BTC、KRW-USDT和BTCUSDT，可以：
- 计算隐含汇率: `KRW-BTC / BTCUSDT / KRW-USDT`
- 发现套利机会
- 监控市场效率

## 📁 输出数据

### 原始数据
```
./production_output/production_raw_data_YYYYMMDD_HHMMSS.jsonl
```

### 重采样数据 (250ms窗口)
```
./production_output/production_resampled_250ms_YYYYMMDD_HHMMSS.jsonl
```

### 数据格式
```json
{
  "exchange": "upbit",
  "symbol": "USDTUSDT", 
  "original_symbol": "KRW-USDT",
  "bid_price_0": 1394.0,
  "ask_price_0": 1395.0,
  "bid_volume_0": 151652.52,
  "ask_volume_0": 22366.80,
  "local_timestamp": 1645123456789
}
```

## 🔧 配置

### 主配置文件 (`config.toml`)
```toml
[production]
resample_interval_ms = 250

[[production.exchange_symbols]]
exchange = "upbit"
symbols = ["BTCUSDT", "USDTUSDT"]  # KRW-BTC + KRW-USDT

[[production.exchange_symbols]]
exchange = "binance" 
symbols = ["BTCUSDT"]
```

### 高级配置
- **重采样间隔**: 可调整250ms窗口
- **数据输出**: 支持原始数据和重采样数据选择
- **日志级别**: INFO/DEBUG/TRACE
- **监控频率**: 统计输出间隔可配置

## 📈 监控和管理

### 实时监控
```bash
# 查看实时日志
tail -f crypto-collector.log

# 查看错误日志  
tail -f crypto-collector-error.log

# 查看进程状态
./start_daemon.sh  # 选择选项4
```

### 数据质量指标
- **数据完整度**: 窗口内数据覆盖率
- **价格波动率**: 标准差计算
- **延迟监控**: 数据接收延迟统计
- **连接状态**: 实时连接监控

## 🛠️ 开发和测试

### 运行测试
```bash
cargo test
```

### KRW-USDT连接测试
```bash
cargo run --example test_upbit_krw_usdt
```

### 调试模式
```bash
RUST_LOG=debug ./target/release/examples/production_multi_exchange_collector
```

## 📋 项目结构

```
TesGol/
├── src/
│   ├── exchanges/          # 交易所连接器
│   │   ├── upbit.rs       # Upbit WebSocket
│   │   ├── binance.rs     # Binance WebSocket  
│   │   └── bithumb.rs     # Bithumb WebSocket
│   ├── config.rs          # 配置管理
│   ├── error.rs           # 错误处理
│   └── lib.rs            # 主库文件
├── examples/
│   ├── production_multi_exchange_collector.rs  # 生产级收集器
│   └── test_upbit_krw_usdt.rs                  # KRW-USDT测试
├── start_daemon.sh        # 交互式启动脚本
├── stop_daemon.sh         # 停止脚本
└── config.toml           # 配置文件
```

## 🔒 安全和隐私

- ✅ 只读访问：仅获取公开市场数据
- ✅ 无API密钥：不需要交易所账户
- ✅ 本地存储：数据保存在本地
- ✅ 开源透明：所有代码公开可审计

## 🤝 贡献指南

1. Fork 项目
2. 创建功能分支 (`git checkout -b feature/AmazingFeature`)
3. 提交更改 (`git commit -m 'Add some AmazingFeature'`)
4. 推送到分支 (`git push origin feature/AmazingFeature`)
5. 创建 Pull Request

## 📄 许可证

本项目基于 MIT 许可证开源 - 查看 [LICENSE](LICENSE) 文件了解详情。

## 🆘 支持

- 📧 Email: support@tesgol.com
- 🐛 Bug报告: [GitHub Issues](https://github.com/your-username/TesGol/issues)
- 💬 讨论: [GitHub Discussions](https://github.com/your-username/TesGol/discussions)

## 📊 统计

- **数据精度**: 毫秒级时间戳
- **支持交易所**: 3个主要交易所
- **数据格式**: JSON Lines (.jsonl)
- **语言**: Rust (高性能、内存安全)

---

*TesGol - 专业的加密货币数据基础设施* 🚀