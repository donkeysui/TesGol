use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, StandardizedMarketData, ConnectionStatus, ExchangeConnector},
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{Duration, timeout};
use tracing::{info, error, warn, debug};
use std::collections::HashMap;

/// 专门测试Hyperliquid连接的程序
#[tokio::main]
async fn main() -> Result<()> {
    // 设置详细日志
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_target(false)
        .with_thread_ids(true)
        .with_line_number(true)
        .init();
    
    info!("🧪 开始测试Hyperliquid连接");
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 测试符号
    let test_symbols = vec!["BTCUSD".to_string(), "ETHUSD".to_string()];
    
    info!("📋 测试配置:");
    info!("   - 交易所: Hyperliquid");
    info!("   - 测试符号: {:?}", test_symbols);
    info!("   - 超时时间: 30秒");
    
    // 创建Hyperliquid连接器
    let exchange_tx_clone = exchange_tx.clone();
    let handle = tokio::spawn(async move {
        info!("🔗 创建Hyperliquid连接器");
        
        match create_connector("hyperliquid") {
            Ok(mut connector) => {
                info!("✅ Hyperliquid连接器创建成功");
                
                info!("🔌 尝试连接到Hyperliquid WebSocket...");
                if let Err(e) = connector.connect(test_symbols.clone()).await {
                    error!("❌ Hyperliquid连接失败: {}", e);
                    return;
                }
                info!("✅ Hyperliquid WebSocket连接成功");
                
                info!("📡 开始运行连接器...");
                if let Err(e) = connector.run(exchange_tx_clone).await {
                    error!("❌ Hyperliquid运行错误: {}", e);
                }
            }
            Err(e) => {
                error!("❌ Hyperliquid连接器创建失败: {}", e);
            }
        }
    });
    
    // 数据统计
    let mut btc_count = 0;
    let mut eth_count = 0;
    let mut other_symbols = HashMap::new();
    let mut last_btc_data: Option<StandardizedMarketData> = None;
    let mut last_eth_data: Option<StandardizedMarketData> = None;
    
    info!("⏰ 开始30秒测试，收集Hyperliquid数据...");
    
    // 主测试循环 - 30秒超时
    let test_result = timeout(Duration::from_secs(30), async {
        while let Some(event) = exchange_rx.recv().await {
            match event {
                ExchangeEvent::MarketData(market_data) => {
                    debug!("📊 收到数据: {} {} -> {}", 
                           market_data.exchange, 
                           market_data.symbol,
                           market_data.original_symbol);
                    
                    // 统计不同符号的数据
                    match market_data.symbol.as_str() {
                        "BTCUSD" => {
                            btc_count += 1;
                            last_btc_data = Some(market_data.clone());
                            
                            if btc_count <= 3 || btc_count % 5 == 0 {
                                info!("🟠 BTC数据 #{}: 买价={:.2} 卖价={:.2} 买量={:.4} 卖量={:.4}", 
                                     btc_count,
                                     market_data.bid_price_0,
                                     market_data.ask_price_0,
                                     market_data.bid_volume_0,
                                     market_data.ask_volume_0);
                            }
                        }
                        "ETHUSD" => {
                            eth_count += 1;
                            last_eth_data = Some(market_data.clone());
                            
                            if eth_count <= 3 || eth_count % 5 == 0 {
                                info!("🔵 ETH数据 #{}: 买价={:.2} 卖价={:.2} 买量={:.4} 卖量={:.4}", 
                                     eth_count,
                                     market_data.bid_price_0,
                                     market_data.ask_price_0,
                                     market_data.bid_volume_0,
                                     market_data.ask_volume_0);
                            }
                        }
                        _ => {
                            let count = other_symbols.entry(market_data.symbol.clone()).or_insert(0);
                            *count += 1;
                            
                            if *count <= 2 {
                                info!("📈 其他符号: {} ({}) - 买价:{:.4} 卖价:{:.4}", 
                                     market_data.symbol, 
                                     market_data.original_symbol,
                                     market_data.bid_price_0,
                                     market_data.ask_price_0);
                            }
                        }
                    }
                    
                    // 检查数据质量
                    if market_data.bid_price_0 > 0.0 && market_data.ask_price_0 > 0.0 {
                        let spread = market_data.ask_price_0 - market_data.bid_price_0;
                        let spread_pct = (spread / market_data.bid_price_0) * 100.0;
                        
                        if spread_pct > 1.0 {  // 价差超过1%时警告
                            warn!("   ⚠️  {}价差过大: {:.2} ({:.3}%)", 
                                 market_data.symbol, spread, spread_pct);
                        }
                    }
                    
                    // 如果两个符号都有数据且数量足够，可以提前结束
                    if btc_count >= 3 && eth_count >= 3 {
                        info!("✅ 已收到足够数据，测试成功完成!");
                        break;
                    }
                }
                ExchangeEvent::ConnectionStatus(status) => {
                    match status {
                        ConnectionStatus::Connected => {
                            info!("🟢 Hyperliquid连接状态: 已连接");
                        }
                        ConnectionStatus::Disconnected => {
                            warn!("🔴 Hyperliquid连接状态: 已断开");
                        }
                        ConnectionStatus::Reconnecting => {
                            info!("🔄 Hyperliquid连接状态: 重连中");
                        }
                        ConnectionStatus::Failed(error) => {
                            error!("💥 Hyperliquid连接失败: {}", error);
                        }
                    }
                }
                ExchangeEvent::Error(error) => {
                    error!("❌ Hyperliquid错误: {}", error);
                }
                #[allow(deprecated)]
                ExchangeEvent::BookTicker(_) => {
                    debug!("📖 收到BookTicker事件 (已弃用)");
                }
            }
        }
    }).await;
    
    // 关闭连接器
    handle.abort();
    
    // 输出测试结果
    let elapsed = 30.0; // 固定30秒测试时间
    info!("📊 Hyperliquid测试结果汇总:");
    info!("   🟠 BTC数据点: {}", btc_count);
    info!("   🔵 ETH数据点: {}", eth_count);
    
    if let Some(last_btc) = &last_btc_data {
        info!("   💰 最后BTC价格: 买价={:.2} 卖价={:.2}", 
             last_btc.bid_price_0, last_btc.ask_price_0);
    }
    
    if let Some(last_eth) = &last_eth_data {
        info!("   💎 最后ETH价格: 买价={:.2} 卖价={:.2}", 
             last_eth.bid_price_0, last_eth.ask_price_0);
    }
    
    if !other_symbols.is_empty() {
        info!("   📈 其他符号统计:");
        for (symbol, count) in &other_symbols {
            info!("     - {}: {} 条数据", symbol, count);
        }
    }
    
    // 测试评估
    match test_result {
        Ok(_) => {
            if btc_count >= 3 && eth_count >= 3 {
                info!("🎉 测试成功! Hyperliquid连接和数据接收正常");
                Ok(())
            } else if btc_count > 0 || eth_count > 0 {
                warn!("⚠️  测试部分成功: 收到BTC={}个, ETH={}个数据点", btc_count, eth_count);
                if btc_count == 0 && eth_count == 0 {
                    error!("🔍 调试信息: 没有收到预期符号的数据");
                } else {
                    info!("🔍 调试信息: Hyperliquid连接基本正常");
                }
                Ok(())
            } else {
                error!("❌ 测试失败: 未收到任何Hyperliquid数据");
                if other_symbols.is_empty() {
                    error!("🔍 调试信息: 完全没有数据，检查网络连接和API端点");
                } else {
                    error!("🔍 调试信息: 收到了数据但符号不匹配");
                    error!("   建议检查src/exchanges/hyperliquid.rs中的符号映射");
                }
                Err(crypto_collector::error::Error::generic("Hyperliquid测试失败"))
            }
        }
        Err(_) => {
            warn!("⏰ 测试超时 (30秒)");
            if btc_count > 0 || eth_count > 0 {
                info!("✅ 但收到了{}个BTC + {}个ETH数据点，连接基本正常", btc_count, eth_count);
                Ok(())
            } else {
                error!("❌ 超时且未收到Hyperliquid数据");
                Err(crypto_collector::error::Error::generic("测试超时且无Hyperliquid数据"))
            }
        }
    }
}