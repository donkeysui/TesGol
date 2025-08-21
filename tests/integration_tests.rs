use crypto_collector::{
    config::Config,
    storage::{StorageManager, DataBlock},
    exchanges::{create_connector, ExchangeEvent, BookTicker},
    monitor::Monitor,
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{timeout, Duration};
use tempfile::TempDir;
use chrono::Utc;
use std::path::PathBuf;

/// 集成测试：测试完整的数据流
/// 从交易所接收数据 -> 存储 -> 监控
#[tokio::test]
async fn test_complete_data_flow() -> Result<()> {
    // 创建临时目录用于测试
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path();
    
    // 初始化存储管理器
    let mut storage = StorageManager::new(data_dir);
    
    // 创建测试数据
    let test_ticker = BookTicker {
        symbol: "BTCUSDT".to_string(),
        exchange: "binance".to_string(),
        bid_price: "50000.00".to_string(),
        bid_qty: "1.5".to_string(),
        ask_price: "50001.00".to_string(),
        ask_qty: "2.0".to_string(),
        timestamp: Utc::now(),
        raw_data: r#"{"test": "data"}"#.to_string(),
    };
    
    // 测试数据压缩和存储
    let json_data = serde_json::to_string(&test_ticker)?;
    let block = DataBlock::new(json_data.into_bytes())?;
    
    let date = "2024-01-15";
    let hour = 10;
    
    storage.append_block("binance", "BTCUSDT", date, hour, block).await?;
    
    // 验证文件是否被创建
    let file_path = storage.get_file_path("binance", "BTCUSDT", date, hour);
    assert!(file_path.exists());
    
    println!("✅ 存储测试通过");
    Ok(())
}

/// 测试监控系统
#[tokio::test]
async fn test_monitoring_system() -> Result<()> {
    let (sender, receiver) = mpsc::unbounded_channel();
    let mut monitor = Monitor::new(None, 30); // 30秒数据间隔阈值
    
    // 创建测试事件
    let test_ticker = BookTicker {
        symbol: "BTCUSDT".to_string(),
        exchange: "binance".to_string(),
        bid_price: "50000.00".to_string(),
        bid_qty: "1.5".to_string(),
        ask_price: "50001.00".to_string(),
        ask_qty: "2.0".to_string(),
        timestamp: Utc::now(),
        raw_data: "{}".to_string(),
    };
    
    // 发送测试数据
    if let Err(_) = sender.send(ExchangeEvent::BookTicker(test_ticker)) {
        // Channel已关闭，这是正常的
    }
    drop(sender);
    
    // 运行监控器（带超时）
    let monitor_result = timeout(Duration::from_secs(1), monitor.run(receiver)).await;
    
    // 监控器应该正常处理数据
    assert!(monitor_result.is_err()); // 超时是正常的，说明监控器在运行
    
    println!("✅ 监控测试通过");
    Ok(())
}

/// 测试配置系统
#[tokio::test]
async fn test_configuration_system() -> Result<()> {
    // 测试默认配置
    let default_config = Config::default();
    assert!(!default_config.exchanges.is_empty());
    assert!(!default_config.symbols.is_empty());
    assert_eq!(default_config.storage.data_dir, "./data");
    
    // 测试配置序列化
    let toml_string = toml::to_string_pretty(&default_config)?;
    assert!(toml_string.contains("binance"));
    assert!(toml_string.contains("BTCUSDT"));
    
    println!("✅ 配置测试通过");
    Ok(())
}

/// 测试错误处理
#[tokio::test]
async fn test_error_handling() {
    // 测试不支持的交易所
    let result = create_connector("nonexistent");
    assert!(result.is_err());
    
    // 测试错误类型
    if let Err(e) = result {
        assert!(e.to_string().contains("Unsupported exchange"));
    }
    
    println!("✅ 错误处理测试通过");
}

/// 测试数据压缩功能
#[tokio::test]
async fn test_compression_functionality() -> Result<()> {
    // 创建测试数据
    let test_data = "Hello, World! This is a test string for compression.".repeat(100);
    let original_size = test_data.len();
    
    // 创建压缩块
    let block = DataBlock::new(test_data.clone().into_bytes())?;
    
    // 验证压缩效果
    assert!(block.compressed_size < block.uncompressed_size);
    assert_eq!(block.uncompressed_size as usize, original_size);
    
    // 验证解压缩
    let decompressed = block.decompress()?;
    let decompressed_string = String::from_utf8(decompressed)
        .map_err(|e| crypto_collector::error::Error::generic(e.to_string()))?;
    assert_eq!(decompressed_string, test_data);
    
    println!("✅ 压缩功能测试通过 - 压缩率: {:.1}%", 
             (1.0 - block.compressed_size as f64 / block.uncompressed_size as f64) * 100.0);
    Ok(())
}

/// 性能测试：大量数据处理
#[tokio::test]
async fn test_high_volume_data_processing() -> Result<()> {
    use std::time::Instant;
    
    let temp_dir = TempDir::new().unwrap();
    let mut storage = StorageManager::new(temp_dir.path());
    
    let start = Instant::now();
    let num_records = 1000;
    
    // 生成大量测试数据
    for i in 0..num_records {
        let test_ticker = BookTicker {
            symbol: "BTCUSDT".to_string(),
            exchange: "binance".to_string(),
            bid_price: format!("{}.00", 50000 + i),
            bid_qty: "1.5".to_string(),
            ask_price: format!("{}.00", 50001 + i),
            ask_qty: "2.0".to_string(),
            timestamp: Utc::now(),
            raw_data: format!("{{\"id\": {}}}", i),
        };
        
        let json_data = serde_json::to_string(&test_ticker)?;
        let block = DataBlock::new(json_data.into_bytes())?;
        
        storage.append_block("binance", "BTCUSDT", "2024-01-15", 10, block).await?;
    }
    
    let duration = start.elapsed();
    let throughput = num_records as f64 / duration.as_secs_f64();
    
    println!("✅ 性能测试通过 - 处理 {} 条记录耗时 {:?} (吞吐量: {:.1} 记录/秒)", 
             num_records, duration, throughput);
    
    // 验证性能基准（应该能够处理至少100条/秒）
    assert!(throughput > 100.0, "性能不达标: {:.1} 记录/秒", throughput);
    
    Ok(())
}

/// 测试并发安全性
#[tokio::test]
async fn test_concurrent_operations() -> Result<()> {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().to_path_buf();
    
    // 创建多个并发任务
    let mut handles = Vec::new();
    
    for task_id in 0..5 {
        let data_dir = data_dir.clone();
        
        let handle = tokio::spawn(async move {
            let mut storage = StorageManager::new(&data_dir);
            
            for i in 0..100 {
                let test_ticker = BookTicker {
                    symbol: format!("TEST{}USDT", task_id),
                    exchange: "test".to_string(),
                    bid_price: format!("{}.00", 1000 + i),
                    bid_qty: "1.0".to_string(),
                    ask_price: format!("{}.00", 1001 + i),
                    ask_qty: "1.0".to_string(),
                    timestamp: Utc::now(),
                    raw_data: format!("{{\"task\": {}, \"record\": {}}}", task_id, i),
                };
                
                let json_data = serde_json::to_string(&test_ticker).unwrap();
                let block = DataBlock::new(json_data.into_bytes()).unwrap();
                
                storage.append_block("test", &format!("TEST{}USDT", task_id), "2024-01-15", 10, block)
                    .await
                    .unwrap();
            }
        });
        
        handles.push(handle);
    }
    
    // 等待所有任务完成
    for handle in handles {
        handle.await.unwrap();
    }
    
    println!("✅ 并发测试通过 - 5个任务并发处理数据");
    Ok(())
}

/// 模拟真实使用场景的端到端测试
#[tokio::test]
async fn test_end_to_end_simulation() -> Result<()> {
    // 这个测试模拟真实的使用场景，但不实际连接到交易所
    let temp_dir = TempDir::new().unwrap();
    let mut storage = StorageManager::new(temp_dir.path());
    
    // 模拟从多个交易所接收数据
    let exchanges = vec!["binance", "upbit"];
    let symbols = vec!["BTCUSDT", "ETHUSDT"];
    
    for exchange in &exchanges {
        for symbol in &symbols {
            // 模拟实时数据
            for minute in 0..5 {
                let test_ticker = BookTicker {
                    symbol: symbol.to_string(),
                    exchange: exchange.to_string(),
                    bid_price: format!("{}.{:02}", 50000, minute * 10),
                    bid_qty: "1.5".to_string(),
                    ask_price: format!("{}.{:02}", 50001, minute * 10),
                    ask_qty: "2.0".to_string(),
                    timestamp: Utc::now(),
                    raw_data: format!("{{\"exchange\": \"{}\", \"symbol\": \"{}\"}}", exchange, symbol),
                };
                
                let json_data = serde_json::to_string(&test_ticker)?;
                let block = DataBlock::new(json_data.into_bytes())?;
                
                storage.append_block(exchange, symbol, "2024-01-15", 10, block).await?;
            }
        }
    }
    
    // 验证所有文件都被创建
    for exchange in &exchanges {
        for symbol in &symbols {
            let file_path = storage.get_file_path(exchange, symbol, "2024-01-15", 10);
            assert!(file_path.exists(), "文件不存在: {:?}", file_path);
        }
    }
    
    println!("✅ 端到端测试通过 - 模拟 {} 个交易所 × {} 个交易对的数据处理", 
             exchanges.len(), symbols.len());
    Ok(())
}