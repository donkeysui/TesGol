use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, ConnectionStatus},
    error::Result,
    storage::StorageManager,
};
use tokio::sync::mpsc;
use tokio::time::{timeout, Duration, Instant};
use tracing::{info, error, warn, debug};
use serde::{Serialize, Deserialize};
use std::collections::HashMap;
use chrono::{DateTime, Utc};

/// 多交易所数据收集和对比示例
/// 
/// 这个示例演示：
/// 1. 同时连接 Binance (BTCUSDT) 和 Upbit (KRW-BTC)
/// 2. 实时收集和存储数据
/// 3. 进行价格对比和套利机会分析
/// 4. 数据持久化到LZ4压缩文件

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PriceData {
    exchange: String,
    symbol: String,
    original_symbol: String, // 原始交易所符号
    bid_price: f64,
    ask_price: f64,
    spread: f64,
    timestamp: DateTime<Utc>,
}

#[derive(Debug)]
struct ArbitrageOpportunity {
    buy_exchange: String,
    sell_exchange: String,
    buy_price: f64,
    sell_price: f64,
    profit_percentage: f64,
    timestamp: DateTime<Utc>,
}

struct DataCollector {
    storage: StorageManager,
    latest_prices: HashMap<String, PriceData>,
    total_messages: u64,
    start_time: Instant,
}

impl DataCollector {
    fn new() -> Self {
        Self {
            storage: StorageManager::new("./dual_exchange_data"),
            latest_prices: HashMap::new(),
            total_messages: 0,
            start_time: Instant::now(),
        }
    }

    async fn process_book_ticker(&mut self, ticker: &crypto_collector::exchanges::BookTicker) -> Result<()> {
        self.total_messages += 1;

        // 解析价格数据
        let bid_price = ticker.bid_price.parse::<f64>().unwrap_or(0.0);
        let ask_price = ticker.ask_price.parse::<f64>().unwrap_or(0.0);
        let spread = ((ask_price - bid_price) / bid_price * 100.0 * 100.0).round() / 100.0; // 保留2位小数

        let price_data = PriceData {
            exchange: ticker.exchange.clone(),
            symbol: ticker.symbol.clone(),
            original_symbol: self.get_original_symbol(&ticker.exchange, &ticker.symbol),
            bid_price,
            ask_price,
            spread,
            timestamp: ticker.timestamp,
        };

        // 存储最新价格
        let key = format!("{}:{}", ticker.exchange, ticker.symbol);
        self.latest_prices.insert(key, price_data.clone());

        // 打印实时数据
        info!("💰 [{:>7}] {} - 买: ${:>10.2} | 卖: ${:>10.2} | 点差: {:>5.2}%", 
              price_data.exchange.to_uppercase(),
              price_data.original_symbol,
              bid_price, 
              ask_price,
              spread);

        // 检查套利机会
        self.check_arbitrage_opportunities().await;

        // 数据持久化 (简化版本，实际项目中会使用压缩存储)
        self.save_to_storage(&price_data).await?;

        Ok(())
    }

    fn get_original_symbol(&self, exchange: &str, symbol: &str) -> String {
        match exchange {
            "binance" => symbol.to_string(), // BTCUSDT
            "upbit" => "KRW-BTC".to_string(), // 显示原始符号
            _ => symbol.to_string(),
        }
    }

    async fn check_arbitrage_opportunities(&self) {
        if self.latest_prices.len() < 2 {
            return;
        }

        let binance_key = "binance:BTCUSDT";
        let upbit_key = "upbit:BTCUSDT";

        if let (Some(binance_data), Some(upbit_data)) = (
            self.latest_prices.get(binance_key),
            self.latest_prices.get(upbit_key)
        ) {
            // 简化套利分析 (实际需要考虑汇率转换 KRW -> USD)
            // 这里假设 1 USD = 1300 KRW (示例汇率)
            let usd_to_krw_rate = 1300.0;
            
            // 将Upbit的KRW价格转换为USD (注意：实际上upbit返回的可能已经是KRW价格)
            let upbit_usd_bid = upbit_data.bid_price / usd_to_krw_rate;
            let upbit_usd_ask = upbit_data.ask_price / usd_to_krw_rate;

            // 检查套利机会
            // 机会1: Binance买 -> Upbit卖
            if binance_data.ask_price < upbit_usd_bid {
                let profit_pct = ((upbit_usd_bid - binance_data.ask_price) / binance_data.ask_price * 100.0 * 100.0).round() / 100.0;
                if profit_pct > 0.1 { // 0.1%以上才显示
                    warn!("🚀 套利机会发现!");
                    warn!("   买入: Binance ${:.2} -> 卖出: Upbit ${:.2}", binance_data.ask_price, upbit_usd_bid);
                    warn!("   预期利润: {:.2}%", profit_pct);
                }
            }

            // 机会2: Upbit买 -> Binance卖  
            if upbit_usd_ask < binance_data.bid_price {
                let profit_pct = ((binance_data.bid_price - upbit_usd_ask) / upbit_usd_ask * 100.0 * 100.0).round() / 100.0;
                if profit_pct > 0.1 {
                    warn!("🚀 套利机会发现!");
                    warn!("   买入: Upbit ${:.2} -> 卖出: Binance ${:.2}", upbit_usd_ask, binance_data.bid_price);
                    warn!("   预期利润: {:.2}%", profit_pct);
                }
            }

            // 价格差异分析
            let price_diff_pct = ((binance_data.bid_price - upbit_usd_bid) / upbit_usd_bid * 100.0 * 100.0).round() / 100.0;
            if price_diff_pct.abs() > 1.0 { // 差异超过1%
                debug!("📊 价格差异: Binance vs Upbit = {:.2}%", price_diff_pct);
            }
        }
    }

    async fn save_to_storage(&mut self, price_data: &PriceData) -> Result<()> {
        // 这里可以实现实际的LZ4压缩存储
        // 为了演示，我们只记录统计信息
        if self.total_messages % 100 == 0 {
            let elapsed = self.start_time.elapsed();
            let rate = self.total_messages as f64 / elapsed.as_secs_f64();
            info!("📈 统计: 已处理 {} 条消息，速率: {:.1} 消息/秒", 
                  self.total_messages, rate);
        }
        Ok(())
    }

    fn print_summary(&self) {
        info!("📊 === 数据收集总结 ===");
        info!("总消息数: {}", self.total_messages);
        info!("运行时间: {:.1}秒", self.start_time.elapsed().as_secs_f64());
        info!("当前价格:");
        
        for (key, data) in &self.latest_prices {
            info!("  {}: ${:.2} - ${:.2} (点差: {:.2}%)", 
                  key, data.bid_price, data.ask_price, data.spread);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // 初始化日志 - 启用info级别
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();
    
    info!("🌟 启动多交易所BTC数据收集器");
    info!("📋 收集目标:");
    info!("   - Binance: BTC/USDT");
    info!("   - Upbit:   KRW/BTC");
    info!("   - 实时套利机会分析");
    info!("   - 数据持久化存储");
    
    // 创建数据收集器
    let mut data_collector = DataCollector::new();
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 启动交易所连接任务
    let mut handles = Vec::new();
    
    // Binance连接器
    {
        let exchange_tx = exchange_tx.clone();
        handles.push(tokio::spawn(async move {
            let mut connector = create_connector("binance")?;
            connector.connect(vec!["BTCUSDT".to_string()]).await?;
            info!("🔗 Binance连接器已启动");
            connector.run(exchange_tx).await
        }));
    }
    
    // Upbit连接器 - 订阅KRW-BTC
    {
        let exchange_tx = exchange_tx.clone();
        handles.push(tokio::spawn(async move {
            let mut connector = create_connector("upbit")?;
            // 注意：Upbit需要订阅原始符号格式
            connector.connect(vec!["KRW-BTC".to_string()]).await?;
            info!("🔗 Upbit连接器已启动 (KRW-BTC)");
            connector.run(exchange_tx).await
        }));
    }
    
    // 数据处理主循环
    let processing_handle = tokio::spawn(async move {
        let mut connected_exchanges = 0u32;
        let target_messages = 50; // 收集50条消息后退出
        
        while let Some(event) = exchange_rx.recv().await {
            match event {
                ExchangeEvent::BookTicker(ticker) => {
                    if let Err(e) = data_collector.process_book_ticker(&ticker).await {
                        error!("处理数据时出错: {}", e);
                    }
                    
                    // 收集足够消息后退出
                    if data_collector.total_messages >= target_messages {
                        info!("✅ 已收集 {} 条消息，准备退出", target_messages);
                        break;
                    }
                }
                ExchangeEvent::ConnectionStatus(status) => {
                    match status {
                        ConnectionStatus::Connected => {
                            connected_exchanges += 1;
                            info!("🟢 交易所连接成功 ({}/2)", connected_exchanges);
                            
                            if connected_exchanges >= 2 {
                                info!("🎯 所有交易所已连接，开始数据收集...");
                            }
                        }
                        ConnectionStatus::Disconnected => {
                            warn!("🔴 交易所连接断开");
                        }
                        ConnectionStatus::Failed(error) => {
                            error!("💥 交易所连接失败: {}", error);
                        }
                        _ => {}
                    }
                }
                ExchangeEvent::Error(error) => {
                    error!("❌ 交易所错误: {}", error);
                }
            }
        }
        
        data_collector.print_summary();
        Ok::<(), crypto_collector::error::Error>(())
    });
    
    // 设置总超时时间：60秒
    let result = timeout(Duration::from_secs(60), processing_handle).await;
    
    // 清理连接器任务
    for handle in handles {
        handle.abort();
    }
    
    match result {
        Ok(Ok(_)) => {
            info!("🎉 数据收集完成!");
        }
        Ok(Err(e)) => {
            error!("❌ 数据处理错误: {}", e);
        }
        Err(_) => {
            warn!("⏰ 收集超时，正常退出");
        }
    }
    
    info!("👋 多交易所数据收集器已停止");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_price_data_creation() {
        let price_data = PriceData {
            exchange: "binance".to_string(),
            symbol: "BTCUSDT".to_string(),
            original_symbol: "BTCUSDT".to_string(),
            bid_price: 50000.0,
            ask_price: 50001.0,
            spread: 0.002,
            timestamp: Utc::now(),
        };
        
        assert_eq!(price_data.exchange, "binance");
        assert_eq!(price_data.bid_price, 50000.0);
        assert_eq!(price_data.ask_price, 50001.0);
    }
    
    #[test]
    fn test_spread_calculation() {
        let bid = 50000.0;
        let ask = 50050.0;
        let spread = ((ask - bid) / bid * 100.0 * 100.0).round() / 100.0;
        
        assert_eq!(spread, 0.1); // 0.1%
    }
    
    #[test] 
    fn test_arbitrage_calculation() {
        let binance_ask = 50000.0;
        let upbit_bid = 50500.0;
        let profit_pct = ((upbit_bid - binance_ask) / binance_ask * 100.0 * 100.0).round() / 100.0;
        
        assert_eq!(profit_pct, 1.0); // 1%套利机会
    }
    
    #[tokio::test]
    async fn test_data_collector_creation() {
        let collector = DataCollector::new();
        assert_eq!(collector.total_messages, 0);
        assert!(collector.latest_prices.is_empty());
    }
}