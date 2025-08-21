use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, ConnectionStatus},
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{timeout, Duration};
use tracing::{info, error, warn, debug};

/// Bithumb连接测试示例
/// 
/// 这个示例专门用于测试Bithumb连接器的基本功能
#[tokio::main]
async fn main() -> Result<()> {
    // 启用详细日志记录
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .init();
    
    info!("🔍 开始Bithumb连接测试");
    info!("📋 测试目标:");
    info!("   - 连接Bithumb WebSocket");
    info!("   - 订阅BTC_KRW");
    info!("   - 测试数据解析");
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 创建Bithumb连接器
    let connector_handle = {
        let exchange_tx = exchange_tx.clone();
        tokio::spawn(async move {
            let mut connector = create_connector("bithumb")?;
            
            // 连接并订阅BTC_KRW
            connector.connect(vec!["BTC_KRW".to_string()]).await?;
            info!("🔗 Bithumb连接器已启动，订阅BTC_KRW");
            
            // 运行连接器
            connector.run(exchange_tx).await
        })
    };
    
    // 数据处理和调试
    let debug_handle = tokio::spawn(async move {
        let mut message_count = 0u32;
        let mut connected = false;
        let max_messages = 5; // 只收集5条消息用于测试
        
        info!("📡 开始监听Bithumb消息...");
        
        while let Some(event) = exchange_rx.recv().await {
            match event {
                ExchangeEvent::BookTicker(ticker) => {
                    message_count += 1;
                    info!("🎯 Bithumb数据 #{}: {} - 买价:{} 卖价:{}", 
                          message_count,
                          ticker.symbol, 
                          ticker.bid_price, 
                          ticker.ask_price);
                    
                    info!("📄 原始数据: {}", &ticker.raw_data[..200.min(ticker.raw_data.len())]);
                    
                    if message_count >= max_messages {
                        info!("✅ 已收集 {} 条消息，测试完成", max_messages);
                        break;
                    }
                }
                ExchangeEvent::ConnectionStatus(status) => {
                    match status {
                        ConnectionStatus::Connected => {
                            connected = true;
                            info!("🟢 Bithumb连接成功");
                        }
                        ConnectionStatus::Disconnected => {
                            info!("🔴 Bithumb连接断开");
                        }
                        ConnectionStatus::Reconnecting => {
                            info!("🔄 Bithumb重新连接中");
                        }
                        ConnectionStatus::Failed(error) => {
                            error!("💥 Bithumb连接失败: {}", error);
                        }
                    }
                }
                ExchangeEvent::Error(error) => {
                    error!("❌ Bithumb错误: {}", error);
                }
            }
        }
        
        info!("📊 Bithumb测试统计:");
        info!("   - 连接状态: {}", if connected { "成功" } else { "失败" });
        info!("   - 收到消息: {} 条", message_count);
        
        Ok::<(), crypto_collector::error::Error>(())
    });
    
    // 设置总超时时间：45秒
    let result = timeout(Duration::from_secs(45), debug_handle).await;
    
    // 清理连接器任务
    connector_handle.abort();
    
    match result {
        Ok(Ok(_)) => {
            info!("🎉 Bithumb测试完成!");
        }
        Ok(Err(e)) => {
            error!("❌ 测试过程中出错: {}", e);
        }
        Err(_) => {
            warn!("⏰ 测试超时 - 这可能是由于Bithumb WebSocket URL不正确");
            warn!("💡 提示: Bithumb可能使用不同的WebSocket端点或需要特殊认证");
        }
    }
    
    info!("👋 Bithumb测试结束");
    Ok(())
}