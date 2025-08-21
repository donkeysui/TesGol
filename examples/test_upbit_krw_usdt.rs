use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, StandardizedMarketData, ConnectionStatus, ExchangeConnector},
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};
use tracing::{info, error, warn, debug};
use std::collections::HashMap;

/// 专门测试Upbit KRW-USDT交易对的测试程序
#[tokio::main]
async fn main() -> Result<()> {
    // 设置详细日志以便调试
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_target(false)
        .with_thread_ids(true)
        .with_line_number(true)
        .init();
    
    info!("🧪 开始测试Upbit KRW-USDT交易对");
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 专门测试KRW-USDT符号
    let test_symbols = vec!["USDTUSDT".to_string()]; // 映射到KRW-USDT
    
    info!("📋 测试配置:");
    info!("   - 交易所: Upbit");
    info!("   - 测试符号: {:?} (映射到KRW-USDT)", test_symbols);
    info!("   - 超时时间: 30秒");
    
    // 创建Upbit连接器
    let exchange_tx_clone = exchange_tx.clone();
    let handle = tokio::spawn(async move {
        info!("🔗 创建Upbit连接器");
        
        match create_connector("upbit") {
            Ok(mut connector) => {
                info!("✅ Upbit连接器创建成功");
                
                info!("🔌 尝试连接到Upbit WebSocket...");
                if let Err(e) = connector.connect(test_symbols.clone()).await {
                    error!("❌ Upbit连接失败: {}", e);
                    return;
                }
                info!("✅ Upbit WebSocket连接成功");
                
                info!("📡 开始运行连接器...");
                if let Err(e) = connector.run(exchange_tx_clone).await {
                    error!("❌ Upbit运行错误: {}", e);
                }
            }
            Err(e) => {
                error!("❌ Upbit连接器创建失败: {}", e);
            }
        }
    });
    
    // 数据统计
    let mut krw_usdt_count = 0;
    let mut other_symbols = HashMap::new();
    let mut start_time = std::time::Instant::now();
    let mut last_krw_usdt_data: Option<StandardizedMarketData> = None;
    
    info!("⏰ 开始30秒测试，专门寻找KRW-USDT数据...");
    
    // 主测试循环 - 30秒超时
    let test_result = timeout(Duration::from_secs(30), async {
        while let Some(event) = exchange_rx.recv().await {
            match event {
                ExchangeEvent::MarketData(market_data) => {
                    debug!("📊 收到数据: {} {} -> {}", 
                           market_data.exchange, 
                           market_data.symbol,
                           market_data.original_symbol);
                    
                    // 检查是否是KRW-USDT数据
                    if market_data.original_symbol == "KRW-USDT" {
                        krw_usdt_count += 1;
                        last_krw_usdt_data = Some(market_data.clone());
                        
                        info!("🎯 找到KRW-USDT数据 #{}: 买价={:.4} 卖价={:.4} 买量={:.2} 卖量={:.2}", 
                             krw_usdt_count,
                             market_data.bid_price_0,
                             market_data.ask_price_0,
                             market_data.bid_volume_0,
                             market_data.ask_volume_0);
                        
                        // 检查数据质量
                        if market_data.bid_price_0 > 0.0 && market_data.ask_price_0 > 0.0 {
                            let spread = market_data.ask_price_0 - market_data.bid_price_0;
                            let spread_pct = (spread / market_data.bid_price_0) * 100.0;
                            info!("   💰 价差: {:.4} ({:.3}%)", spread, spread_pct);
                            
                            if spread_pct > 5.0 {
                                warn!("   ⚠️  价差过大: {:.3}%", spread_pct);
                            }
                        }
                        
                        // 如果收到了5个KRW-USDT数据点，认为测试成功
                        if krw_usdt_count >= 5 {
                            info!("✅ 成功收到{}个KRW-USDT数据点，测试通过!", krw_usdt_count);
                            break;
                        }
                    } else {
                        // 记录其他符号
                        let count = other_symbols.entry(market_data.original_symbol.clone()).or_insert(0);
                        *count += 1;
                        
                        if *count <= 3 { // 只显示前3次
                            info!("📈 其他符号: {} ({})", market_data.original_symbol, market_data.symbol);
                        }
                    }
                }
                ExchangeEvent::ConnectionStatus(status) => {
                    match status {
                        ConnectionStatus::Connected => {
                            info!("🟢 Upbit连接状态: 已连接");
                        }
                        ConnectionStatus::Disconnected => {
                            warn!("🔴 Upbit连接状态: 已断开");
                        }
                        ConnectionStatus::Reconnecting => {
                            info!("🔄 Upbit连接状态: 重连中");
                        }
                        ConnectionStatus::Failed(error) => {
                            error!("💥 Upbit连接失败: {}", error);
                        }
                    }
                }
                ExchangeEvent::Error(error) => {
                    error!("❌ Upbit错误: {}", error);
                }
                #[allow(deprecated)]
                ExchangeEvent::BookTicker(_) => {
                    debug!("📖 收到BookTicker事件 (已弃用)");
                }
            }
        }
    }).await;
    
    let elapsed = start_time.elapsed();
    
    // 关闭连接器
    handle.abort();
    
    // 输出测试结果
    info!("📊 测试结果汇总 (运行时间: {:.1}秒):", elapsed.as_secs_f64());
    info!("   🎯 KRW-USDT数据点: {}", krw_usdt_count);
    
    if let Some(last_data) = &last_krw_usdt_data {
        info!("   💰 最后KRW-USDT价格: 买价={:.4} 卖价={:.4}", 
             last_data.bid_price_0, last_data.ask_price_0);
    }
    
    info!("   📈 其他符号统计:");
    for (symbol, count) in &other_symbols {
        info!("     - {}: {} 条数据", symbol, count);
    }
    
    // 测试评估
    match test_result {
        Ok(_) => {
            if krw_usdt_count >= 5 {
                info!("🎉 测试成功! KRW-USDT数据接收正常");
                Ok(())
            } else if krw_usdt_count > 0 {
                warn!("⚠️  测试部分成功: 收到{}个KRW-USDT数据点，但少于预期的5个", krw_usdt_count);
                if other_symbols.is_empty() {
                    error!("🔍 调试信息: 没有收到任何数据，可能是连接问题");
                } else {
                    info!("🔍 调试信息: 收到了其他符号的数据，KRW-USDT映射可能有问题");
                }
                Ok(())
            } else {
                error!("❌ 测试失败: 未收到任何KRW-USDT数据");
                if other_symbols.is_empty() {
                    error!("🔍 调试信息: 完全没有数据，检查网络连接和API端点");
                } else {
                    error!("🔍 调试信息: 收到了其他符号数据，但KRW-USDT符号映射不正确");
                    error!("   建议检查src/exchanges/upbit.rs中的符号映射逻辑");
                }
                Err(crypto_collector::error::Error::generic("KRW-USDT测试失败"))
            }
        }
        Err(_) => {
            warn!("⏰ 测试超时 (30秒)");
            if krw_usdt_count > 0 {
                info!("✅ 但收到了{}个KRW-USDT数据点，连接基本正常", krw_usdt_count);
                Ok(())
            } else {
                error!("❌ 超时且未收到KRW-USDT数据");
                Err(crypto_collector::error::Error::generic("测试超时且无KRW-USDT数据"))
            }
        }
    }
}