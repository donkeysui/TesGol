# 程序输出文件位置说明

## 📁 输出文件位置

### 当前状态
1. **原版测试程序** (`three_minute_resample_test.rs`)
   - **输出位置**: 仅控制台输出，无文件保存
   - **用途**: 实时监控和调试

2. **文件输出版本** (`three_minute_resample_with_files.rs`) 
   - **输出目录**: `./output/`
   - **文件格式**: 时间戳命名的JSONL文件

## 🗂️ 文件输出详情

### 运行文件输出版本
```bash
cargo run --example three_minute_resample_with_files
```

### 输出文件类型
运行后会在 `./output/` 目录下生成两个文件：

1. **原始数据文件**: `raw_data_YYYYMMDD_HHMMSS.jsonl`
   - 包含所有交易所的原始 `StandardizedMarketData`
   - 每行一个JSON对象
   - 实时写入，包含所有接收到的数据

2. **重采样数据文件**: `resampled_data_YYYYMMDD_HHMMSS.jsonl`
   - 包含500ms窗口聚合后的 `ResampledData`
   - 每行一个JSON对象
   - 包含OHLC、成交量、价差等统计信息

### 文件名示例
```
./output/
├── raw_data_20250819_143052.jsonl          # 原始数据
└── resampled_data_20250819_143052.jsonl    # 重采样数据
```

## 📊 数据格式说明

### 原始数据格式 (StandardizedMarketData)
```json
{
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "original_symbol": "BTCUSDT",
  "original_timestamp": 1692453025000,
  "local_timestamp": 1692453025123,
  "ask_price_0": 42350.26,
  "ask_volume_0": 0.5,
  "bid_price_0": 42350.25,
  "bid_volume_0": 1.2,
  "raw_data": "{\"stream\":\"btcusdt@bookTicker\",\"data\":{...}}"
}
```

### 重采样数据格式 (ResampledData)
```json
{
  "exchange": "binance",
  "symbol": "BTCUSDT",
  "timestamp": 1692453025000,
  "window_start": "2023-08-19T14:30:25.000Z",
  "window_end": "2023-08-19T14:30:25.500Z",
  "first_bid_price": 42350.20,
  "last_bid_price": 42350.28,
  "max_bid_price": 42350.30,
  "min_bid_price": 42350.18,
  "first_ask_price": 42350.21,
  "last_ask_price": 42350.29,
  "max_ask_price": 42350.31,
  "min_ask_price": 42350.19,
  "avg_bid_volume": 1.15,
  "avg_ask_volume": 0.85,
  "total_updates": 8,
  "spread_avg": 0.025,
  "spread_min": 0.01,
  "spread_max": 0.05
}
```

## 💾 文件特性

### 实时写入
- 数据接收后立即写入文件
- 每10秒自动刷新缓冲区
- 程序结束时确保所有数据写入

### 文件安全
- 使用缓冲写入提高性能
- 自动创建输出目录
- 时间戳命名避免文件冲突

### 数据完整性
- JSONL格式，每行独立JSON
- 易于后续处理和分析
- 包含完整的时间戳信息

## 🔧 如何分析输出文件

### 使用jq查看文件
```bash
# 查看原始数据总数
wc -l output/raw_data_*.jsonl

# 查看重采样数据总数  
wc -l output/resampled_data_*.jsonl

# 查看特定交易所的数据
grep '"exchange":"binance"' output/raw_data_*.jsonl | head -5

# 查看重采样数据的价格范围
jq '.max_bid_price' output/resampled_data_*.jsonl | sort -n
```

### 导入到数据分析工具
- **Python pandas**: `pd.read_json('file.jsonl', lines=True)`
- **R**: 使用 `jsonlite` 包
- **Excel**: 转换为CSV格式导入

## 🎯 总结

**回答你的问题**: 程序的输出文件在 `./output/` 目录下，运行带文件输出的版本会自动创建两个JSONL格式文件，分别存储原始数据和重采样数据。

运行命令：
```bash
cargo run --example three_minute_resample_with_files
```