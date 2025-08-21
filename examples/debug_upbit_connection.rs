use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, ConnectionStatus},
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{timeout, Duration};
use tracing::{info, error, warn};

/// 专门用于调试Upbit连接和数据格式的示例
/// 
/// 这个示例会：
/// 1. 连接到Upbit WebSocket
/// 2. 详细记录所有收到的消息
/// 3. 分析二进制数据格式
/// 4. 测试不同的解压缩方法
#[tokio::main]
async fn main() -> Result<()> {
    // 启用详细日志记录
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();
    
    info!("🔍 开始Upbit连接调试");
    info!("📋 调试目标:");
    info!("   - 连接Upbit WebSocket");
    info!("   - 分析数据格式");
    info!("   - 测试解压缩方法");
    info!("   - 解析KRW-BTC订单簿数据");
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 创建Upbit连接器
    let connector_handle = {
        let exchange_tx = exchange_tx.clone();
        tokio::spawn(async move {
            let mut connector = create_connector("upbit")?;
            
            // 连接并订阅KRW-BTC
            connector.connect(vec!["BTCUSDT".to_string()]).await?;
            info!("🔗 Upbit连接器已启动，订阅BTCUSDT (will be converted to KRW-BTC)");
            
            // 运行连接器
            connector.run(exchange_tx).await
        })
    };
    
    // 数据处理和调试
    let debug_handle = tokio::spawn(async move {
        let mut message_count = 0u32;
        let mut connected = false;
        let max_messages = 10; // 只收集10条消息用于调试
        
        info!("📡 开始监听Upbit消息...");
        
        while let Some(event) = exchange_rx.recv().await {
            match event {
                ExchangeEvent::MarketData(market_data) => {
                    message_count += 1;
                    info!("🎯 成功解析Upbit数据 #{}: {} - 买价:{} 卖价:{}", 
                          message_count,
                          market_data.symbol, 
                          market_data.bid_price_0, 
                          market_data.ask_price_0);
                    
                    info!("📄 原始数据: {}", market_data.raw_data);
                    
                    if message_count >= max_messages {
                        info!("✅ 已收集 {} 条消息，调试完成", max_messages);
                        break;
                    }
                }
                ExchangeEvent::BookTicker(ticker) => {
                    message_count += 1;
                    info!("🎯 成功解析Upbit数据 #{}: {} - 买价:{} 卖价:{}", 
                          message_count,
                          ticker.symbol, 
                          ticker.bid_price, 
                          ticker.ask_price);
                    
                    info!("📄 原始数据: {}", ticker.raw_data);
                    
                    if message_count >= max_messages {
                        info!("✅ 已收集 {} 条消息，调试完成", max_messages);
                        break;
                    }
                }
                ExchangeEvent::ConnectionStatus(status) => {
                    match status {
                        ConnectionStatus::Connected => {
                            connected = true;
                            info!("🟢 Upbit连接成功");
                        }
                        ConnectionStatus::Disconnected => {
                            info!("🔴 Upbit连接断开");
                        }
                        ConnectionStatus::Reconnecting => {
                            info!("🔄 Upbit重新连接中");
                        }
                        ConnectionStatus::Failed(error) => {
                            error!("💥 Upbit连接失败: {}", error);
                        }
                    }
                }
                ExchangeEvent::Error(error) => {
                    error!("❌ Upbit错误: {}", error);
                }
            }
        }
        
        if connected && message_count == 0 {
            warn!("⚠️  已连接但未收到有效数据");
        }
        
        info!("📊 调试统计:");
        info!("   - 连接状态: {}", if connected { "成功" } else { "失败" });
        info!("   - 收到消息: {} 条", message_count);
        
        Ok::<(), crypto_collector::error::Error>(())
    });
    
    // 设置总超时时间：30秒
    let result = timeout(Duration::from_secs(30), debug_handle).await;
    
    // 清理连接器任务
    connector_handle.abort();
    
    match result {
        Ok(Ok(_)) => {
            info!("🎉 Upbit调试完成!");
        }
        Ok(Err(e)) => {
            error!("❌ 调试过程中出错: {}", e);
        }
        Err(_) => {
            warn!("⏰ 调试超时");
        }
    }
    
    info!("👋 Upbit调试结束");
    Ok(())
}