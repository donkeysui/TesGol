# 快速开始指南

## 运行三分钟数据收集和重采样测试

### 1. 运行程序
```bash
cargo run --example three_minute_resample_test
```

### 2. 期望输出
程序将会：
- 连接到三个交易所（Binance、Upbit、Bithumb）
- 收集BTC实时数据3分钟
- 每500ms生成重采样数据
- 显示实时统计信息
- 输出最终统计报告

### 3. 测试重采样功能
```bash
cargo test --example three_minute_resample_test
```

### 4. 查看详细文档
参考 `examples/THREE_MINUTE_RESAMPLE_README.md` 获取完整说明。

## 特性简介

✅ **统一数据格式**: 所有交易所数据包含 `original_timestamp`, `local_timestamp`, `ask_price_0`, `ask_volume_0`, `bid_price_0`, `bid_volume_0`

✅ **500ms重采样**: 自动聚合数据到500毫秒窗口，包含OHLC、成交量、价差等统计

✅ **多交易所同步**: 同时从Binance、Upbit、Bithumb收集数据

✅ **实时监控**: 提供详细的统计信息和进度报告