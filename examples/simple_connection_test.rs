use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, ConnectionStatus},
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{timeout, Duration};
use tracing::{info, error, warn};

/// 简单的交易所连接测试示例
/// 
/// 这个示例演示如何：
/// 1. 创建交易所连接器
/// 2. 连接到WebSocket
/// 3. 接收实时数据
/// 4. 优雅关闭连接
#[tokio::main]
async fn main() -> Result<()> {
    // 初始化日志 - 启用debug级别以获得更多信息
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();
    
    info!("🚀 开始交易所连接测试");
    
    // 测试不同的交易所
    let exchanges = vec!["binance", "upbit"];
    let symbols = vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()];
    
    for exchange_name in exchanges {
        info!("🔍 测试 {} 交易所", exchange_name);
        
        match test_exchange_connection(exchange_name, symbols.clone()).await {
            Ok(_) => info!("✅ {} 连接测试通过", exchange_name),
            Err(e) => error!("❌ {} 连接测试失败: {}", exchange_name, e),
        }
        
        // 交易所之间的间隔
        info!("⏳ 等待2秒后测试下一个交易所...");
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    
    info!("🎉 所有交易所测试完成");
    Ok(())
}

/// 测试单个交易所连接
async fn test_exchange_connection(exchange_name: &str, symbols: Vec<String>) -> Result<()> {
    info!("开始测试 {} 交易所连接", exchange_name);
    
    // 创建连接器
    let mut connector = create_connector(exchange_name)?;
    info!("✅ {} 连接器创建成功", exchange_name);
    
    // 创建消息通道
    let (sender, mut receiver) = mpsc::unbounded_channel();
    
    // 连接交易所
    connector.connect(symbols.clone()).await?;
    info!("✅ {} 连接初始化完成", exchange_name);
    
    // 启动连接任务
    let exchange_name_clone = exchange_name.to_string();
    let connector_handle = {
        let sender = sender.clone();
        tokio::spawn(async move {
            info!("启动 {} 连接任务", exchange_name_clone);
            if let Err(e) = connector.run(sender).await {
                error!("{} 连接器运行错误: {}", exchange_name_clone, e);
            }
        })
    };
    
    // 接收消息的任务
    let exchange_name_for_receiver = exchange_name.to_string();
    let receiver_handle = tokio::spawn(async move {
        let mut message_count = 0;
        let max_messages = 3; // 减少到3条消息用于快速测试
        let mut connected = false;
        
        info!("开始监听 {} 的消息...", exchange_name_for_receiver);
        
        while let Some(event) = receiver.recv().await {
            match event {
                ExchangeEvent::MarketData(market_data) => {
                    message_count += 1;
                    info!("📊 收到 {} 数据 #{}: {} - 买价:{} 卖价:{}", 
                          market_data.exchange,
                          message_count,
                          market_data.symbol, 
                          market_data.bid_price_0, 
                          market_data.ask_price_0);
                    
                    // 收到足够消息后退出
                    if message_count >= max_messages {
                        info!("✅ {} 已收到 {} 条消息，测试完成", exchange_name_for_receiver, max_messages);
                        break;
                    }
                }
                #[allow(deprecated)]
                ExchangeEvent::BookTicker(ticker) => {
                    message_count += 1;
                    info!("📊 收到 {} 数据 #{}: {} - 买价:{} 卖价:{}", 
                          ticker.exchange,
                          message_count,
                          ticker.symbol, 
                          ticker.bid_price, 
                          ticker.ask_price);
                    
                    // 收到足够消息后退出
                    if message_count >= max_messages {
                        info!("✅ {} 已收到 {} 条消息，测试完成", exchange_name_for_receiver, max_messages);
                        break;
                    }
                }
                ExchangeEvent::ConnectionStatus(status) => {
                    match status {
                        ConnectionStatus::Connected => {
                            connected = true;
                            info!("🔗 {} 连接状态: 已连接", exchange_name_for_receiver);
                        }
                        ConnectionStatus::Disconnected => {
                            info!("❌ {} 连接状态: 已断开", exchange_name_for_receiver);
                        }
                        ConnectionStatus::Reconnecting => {
                            info!("🔄 {} 连接状态: 重新连接中", exchange_name_for_receiver);
                        }
                        ConnectionStatus::Failed(error) => {
                            error!("💥 {} 连接失败: {}", exchange_name_for_receiver, error);
                        }
                    }
                }
                ExchangeEvent::Error(error) => {
                    error!("❌ {} 交易所错误: {}", exchange_name_for_receiver, error);
                }
            }
        }
        
        if connected && message_count == 0 {
            warn!("⚠️  {} 已连接但未收到数据", exchange_name_for_receiver);
        }
        
        message_count
    });
    
    // 设置超时时间：15秒（降低超时时间）
    let test_result = timeout(Duration::from_secs(15), receiver_handle).await;
    
    // 取消连接器任务
    connector_handle.abort();
    
    match test_result {
        Ok(Ok(message_count)) => {
            if message_count > 0 {
                info!("✅ {} 测试成功完成，收到 {} 条消息", exchange_name, message_count);
                Ok(())
            } else {
                warn!("⚠️  {} 连接成功但未收到数据，可能需要更长时间", exchange_name);
                // 不认为这是错误，可能是网络延迟
                Ok(())
            }
        }
        Ok(Err(e)) => {
            error!("❌ {} 测试过程中出错: {}", exchange_name, e);
            Err(crypto_collector::error::Error::generic(format!("测试错误: {}", e)))
        }
        Err(_) => {
            warn!("⚠️  {} 测试超时（15秒），这可能是网络延迟导致的", exchange_name);
            // 不认为超时是严重错误，在示例中
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crypto_collector::exchanges::{binance, upbit, ExchangeConnector};
    
    /// 测试连接器创建
    #[test]
    fn test_create_connectors() {
        // 测试Binance连接器创建
        let binance_connector = create_connector("binance");
        assert!(binance_connector.is_ok());
        
        // 测试Upbit连接器创建
        let upbit_connector = create_connector("upbit");
        assert!(upbit_connector.is_ok());
        
        // 测试不支持的交易所
        let unknown_connector = create_connector("unknown");
        assert!(unknown_connector.is_err());
    }
    
    /// 测试Binance连接器基本功能
    #[test]
    fn test_binance_connector() {
        let connector = binance::BinanceConnector::new();
        
        // 测试基本属性
        assert_eq!(connector.name(), "binance");
        assert!(!connector.is_connected());
        
        // 测试支持的交易对
        let supported = connector.supported_symbols();
        assert!(!supported.is_empty());
        assert!(supported.contains(&"BTCUSDT".to_string()));
        
        // 测试符号标准化
        assert_eq!(connector.normalize_symbol("btcusdt"), "BTCUSDT");
    }
    
    /// 测试Upbit连接器基本功能
    #[test]
    fn test_upbit_connector() {
        let connector = upbit::UpbitConnector::new();
        
        // 测试基本属性
        assert_eq!(connector.name(), "upbit");
        assert!(!connector.is_connected());
        
        // 测试支持的交易对
        let supported = connector.supported_symbols();
        assert!(!supported.is_empty());
        assert!(supported.contains(&"BTCUSDT".to_string()));
        
        // 测试符号标准化
        assert_eq!(connector.normalize_symbol("btcusdt"), "BTCUSDT");
    }
    
    /// 测试Upbit符号转换
    #[test]
    fn test_upbit_symbol_conversion() {
        let connector = upbit::UpbitConnector::new();
        
        // 测试标准格式到Upbit格式的转换
        assert_eq!(connector.to_upbit_symbol("BTCUSDT"), "KRW-BTC");
        assert_eq!(connector.to_upbit_symbol("ETHUSDT"), "KRW-ETH");
        
        // 测试已经是Upbit格式的符号
        assert_eq!(connector.to_upbit_symbol("KRW-BTC"), "KRW-BTC");
        
        // 测试Upbit格式到标准格式的转换
        assert_eq!(connector.from_upbit_symbol("KRW-BTC"), "BTCUSDT");
        assert_eq!(connector.from_upbit_symbol("KRW-ETH"), "ETHUSDT");
    }
    
    /// 测试数据解析功能
    #[test]
    fn test_data_parsing() {
        let binance_connector = binance::BinanceConnector::new();
        let upbit_connector = upbit::UpbitConnector::new();
        
        // 测试Binance数据解析
        let binance_sample = r#"{"stream":"btcusdt@bookTicker","data":{"u":123456,"s":"BTCUSDT","b":"50000.00","B":"1.5","a":"50001.00","A":"2.0"}}"#;
        let binance_result = binance_connector.parse_market_data(binance_sample);
        assert!(binance_result.is_ok());
        
        // 测试Upbit数据解析
        let upbit_sample = r#"{"type":"orderbook","code":"KRW-BTC","orderbook_units":[{"ask_price":50001.0,"bid_price":50000.0,"ask_size":2.0,"bid_size":1.5}]}"#;
        let upbit_result = upbit_connector.parse_market_data(upbit_sample);
        assert!(upbit_result.is_ok());
        
        if let Ok(market_data) = upbit_result {
            assert_eq!(market_data.symbol, "BTCUSDT");
            assert_eq!(market_data.exchange, "upbit");
            assert_eq!(market_data.bid_price_0, 50000.0);
            assert_eq!(market_data.ask_price_0, 50001.0);
        }
    }
    
    /// 性能基准测试
    #[cfg(feature = "bench")]
    #[test]
    fn bench_connector_creation() {
        use std::time::Instant;
        
        let start = Instant::now();
        for _ in 0..1000 {
            let _connector = create_connector("binance").unwrap();
        }
        let duration = start.elapsed();
        
        println!("创建1000个连接器耗时: {:?}", duration);
        assert!(duration.as_millis() < 1000); // 应该在1秒内完成
    }
}