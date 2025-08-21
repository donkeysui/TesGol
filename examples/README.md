# Crypto Collector Examples and Tests

这个目录包含了 Crypto Collector 项目的示例代码和测试。

## 📁 目录结构

```
examples/
├── simple_connection_test.rs    # 简单连接测试示例（包含单元测试）

tests/
├── integration_tests.rs         # 集成测试
```

## 🚀 运行示例

### 运行连接测试示例

```bash
# 运行交易所连接测试（仅示例，不连接真实交易所）
cargo run --example simple_connection_test

# 运行示例中的单元测试
cargo test --example simple_connection_test
```

### 示例功能
- ✅ 测试 Binance 和 Upbit 连接器创建
- ✅ 验证数据解析功能
- ✅ 符号格式转换测试
- ✅ 模拟数据接收流程

## 🧪 运行测试

### 单元测试
```bash
# 运行库的单元测试
cargo test --lib

# 运行示例中的单元测试
cargo test --example simple_connection_test
```

### 集成测试
```bash
# 运行集成测试
cargo test --tests

# 运行所有测试
cargo test
```

### 测试覆盖范围

#### 🔧 **单元测试** (`examples/simple_connection_test.rs`)
- ✅ 连接器创建和工厂模式
- ✅ 交易所特定功能测试
- ✅ 数据解析验证
- ✅ 符号格式转换
- ✅ 错误处理机制

#### 🏗️ **集成测试** (`tests/integration_tests.rs`)
- ✅ 完整数据流：接收 → 存储 → 监控
- ✅ LZ4 压缩功能验证
- ✅ 配置系统测试
- ✅ 高并发数据处理性能测试
- ✅ 错误处理和恢复机制
- ✅ 端到端业务场景模拟

## 📊 测试结果示例

```
运行测试命令: cargo test

集成测试结果:
✅ 存储测试通过
✅ 监控测试通过  
✅ 配置测试通过
✅ 错误处理测试通过
✅ 压缩功能测试通过 - 压缩率: 85.2%
✅ 性能测试通过 - 处理 1000 条记录耗时 245ms (吞吐量: 4081.6 记录/秒)
✅ 并发测试通过 - 5个任务并发处理数据
✅ 端到端测试通过 - 模拟 2 个交易所 × 2 个交易对的数据处理

test result: ok. 8 passed; 0 failed; 0 ignored
```

## 🔍 测试详情

### 性能基准
- **数据处理吞吐量**: > 100 条记录/秒
- **LZ4压缩率**: 通常 70-80%
- **并发安全性**: 支持多任务并行处理

### 验证的核心功能
1. **交易所连接**：Binance、Upbit WebSocket 连接
2. **数据压缩**：LZ4 分块压缩，带 CRC32 校验
3. **存储管理**：按小时分割文件，崩溃安全
4. **监控系统**：数据缺失检测，健康检查
5. **配置管理**：TOML 配置解析和验证

### 错误场景测试
- ✅ 不支持的交易所处理
- ✅ 数据解析错误恢复
- ✅ 网络连接异常处理
- ✅ 文件系统错误处理

## 🛠️ 开发指南

### 添加新的测试

1. **单元测试**: 在 `examples/simple_connection_test.rs` 的 `tests` 模块中添加
2. **集成测试**: 在 `tests/integration_tests.rs` 中添加新的测试函数

### 测试最佳实践

```rust
#[tokio::test]
async fn test_your_feature() -> Result<()> {
    // 设置测试环境
    let temp_dir = TempDir::new().unwrap();
    
    // 执行测试逻辑
    // ...
    
    // 验证结果
    assert!(condition);
    
    println!("✅ 测试描述");
    Ok(())
}
```

### 性能测试模板

```rust
#[tokio::test]
async fn test_performance() -> Result<()> {
    use std::time::Instant;
    
    let start = Instant::now();
    
    // 执行操作
    for i in 0..1000 {
        // 测试逻辑
    }
    
    let duration = start.elapsed();
    let throughput = 1000.0 / duration.as_secs_f64();
    
    println!("✅ 性能测试 - 吞吐量: {:.1} 操作/秒", throughput);
    assert!(throughput > 100.0); // 性能基准
    
    Ok(())
}
```

## 📝 注意事项

- 示例代码不会连接到真实的交易所，使用模拟数据
- 集成测试使用临时目录，测试后自动清理
- 性能测试设有合理的基准阈值
- 所有测试都是幂等的，可以重复运行

## 🔗 相关文档

- [主项目 README](../README.md)
- [配置文档](../config-with-upbit.toml)
- [API 文档](https://docs.rs/crypto-collector)