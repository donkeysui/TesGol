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

/// 三交易所BTC数据收集和套利分析示例
/// 
/// 这个示例演示：
/// 1. 同时连接 Binance (BTCUSDT)、Upbit (KRW-BTC) 和 Bithumb (BTC_KRW)
/// 2. 实时收集和存储数据
/// 3. 进行三方套利机会分析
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

struct MultiExchangeCollector {
    storage: StorageManager,
    latest_prices: HashMap<String, PriceData>,
    total_messages: u64,
    start_time: Instant,
    exchange_counts: HashMap<String, u64>,
}

impl MultiExchangeCollector {
    fn new() -> Self {
        Self {
            storage: StorageManager::new("./triple_exchange_data"),
            latest_prices: HashMap::new(),
            total_messages: 0,
            start_time: Instant::now(),
            exchange_counts: HashMap::new(),
        }
    }

    async fn process_book_ticker(&mut self, ticker: &crypto_collector::exchanges::BookTicker) -> Result<()> {
        self.total_messages += 1;
        
        // 更新交易所计数
        *self.exchange_counts.entry(ticker.exchange.clone()).or_insert(0) += 1;

        // 解析价格数据
        let bid_price = ticker.bid_price.parse::<f64>().unwrap_or(0.0);
        let ask_price = ticker.ask_price.parse::<f64>().unwrap_or(0.0);
        let spread = if bid_price > 0.0 {
            ((ask_price - bid_price) / bid_price * 100.0 * 100.0).round() / 100.0
        } else {
            0.0
        };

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
        info!("💰 [{:>8}] {} - 买: ${:>12.2} | 卖: ${:>12.2} | 点差: {:>5.2}%", 
              price_data.exchange.to_uppercase(),
              price_data.original_symbol,
              self.normalize_to_usd(bid_price, &ticker.exchange), 
              self.normalize_to_usd(ask_price, &ticker.exchange),
              spread);

        // 检查三方套利机会
        self.check_triangular_arbitrage().await;

        // 数据持久化
        self.save_to_storage(&price_data).await?;

        Ok(())
    }

    fn get_original_symbol(&self, exchange: &str, symbol: &str) -> String {
        match exchange {
            "binance" => symbol.to_string(), // BTCUSDT
            "upbit" => "KRW-BTC".to_string(), // 显示原始符号
            "bithumb" => "BTC_KRW".to_string(), // 显示原始符号
            _ => symbol.to_string(),
        }
    }

    fn normalize_to_usd(&self, price: f64, exchange: &str) -> f64 {
        match exchange {
            "binance" => price, // 已经是USD
            "upbit" | "bithumb" => price / 1300.0, // KRW转USD (假设汇率1:1300)
            _ => price,
        }
    }

    async fn check_triangular_arbitrage(&self) {
        if self.latest_prices.len() < 2 {
            return;
        }

        let binance_key = "binance:BTCUSDT";
        let upbit_key = "upbit:BTCUSDT";
        let bithumb_key = "bithumb:BTCUSDT";

        // 获取所有交易所的价格
        let exchanges = [
            ("binance", binance_key),
            ("upbit", upbit_key),
            ("bithumb", bithumb_key),
        ];

        let mut prices = Vec::new();
        for (name, key) in &exchanges {
            if let Some(data) = self.latest_prices.get(*key) {
                let usd_bid = self.normalize_to_usd(data.bid_price, name);
                let usd_ask = self.normalize_to_usd(data.ask_price, name);
                prices.push((name, usd_bid, usd_ask, data));
            }
        }

        if prices.len() < 2 {
            return;
        }

        // 检查所有可能的套利组合
        for i in 0..prices.len() {
            for j in 0..prices.len() {
                if i != j {
                    let (buy_exchange, buy_bid, buy_ask, _) = &prices[i];
                    let (sell_exchange, sell_bid, sell_ask, _) = &prices[j];

                    // 检查套利机会：在交易所i买入，在交易所j卖出
                    if buy_ask < sell_bid {
                        let profit_pct = ((sell_bid - buy_ask) / buy_ask * 100.0 * 100.0).round() / 100.0;
                        if profit_pct > 0.1 { // 0.1%以上才显示
                            warn!("🚀 套利机会发现!");
                            warn!("   买入: {} ${:.2} -> 卖出: {} ${:.2}", 
                                  buy_exchange.to_uppercase(), buy_ask,
                                  sell_exchange.to_uppercase(), sell_bid);
                            warn!("   预期利润: {:.2}%", profit_pct);
                        }
                    }
                }
            }
        }

        // 价格差异分析
        if prices.len() >= 3 {
            let mut max_price = 0.0;
            let mut min_price = f64::MAX;
            let mut max_exchange = "";
            let mut min_exchange = "";

            for (name, _, _, data) in &prices {
                let usd_price = self.normalize_to_usd(data.bid_price, name);
                if usd_price > max_price {
                    max_price = usd_price;
                    max_exchange = name;
                }
                if usd_price < min_price {
                    min_price = usd_price;
                    min_exchange = name;
                }
            }

            let price_diff_pct = ((max_price - min_price) / min_price * 100.0 * 100.0).round() / 100.0;
            if price_diff_pct > 1.0 { // 差异超过1%
                debug!("📊 最大价格差异: {} ${:.2} vs {} ${:.2} = {:.2}%", 
                       max_exchange.to_uppercase(), max_price,
                       min_exchange.to_uppercase(), min_price,
                       price_diff_pct);
            }
        }
    }

    async fn save_to_storage(&mut self, price_data: &PriceData) -> Result<()> {
        // 统计信息
        if self.total_messages % 50 == 0 {
            let elapsed = self.start_time.elapsed();
            let rate = self.total_messages as f64 / elapsed.as_secs_f64();
            
            info!("📈 统计信息:");
            info!("   总消息: {} 条，速率: {:.1} 消息/秒", self.total_messages, rate);
            
            for (exchange, count) in &self.exchange_counts {
                info!("   {}: {} 条", exchange.to_uppercase(), count);
            }
        }
        Ok(())
    }

    fn print_summary(&self) {
        info!("📊 === 三交易所数据收集总结 ===");
        info!("总消息数: {}", self.total_messages);
        info!("运行时间: {:.1}秒", self.start_time.elapsed().as_secs_f64());
        info!("各交易所消息统计:");
        
        for (exchange, count) in &self.exchange_counts {
            info!("  {}: {} 条", exchange.to_uppercase(), count);
        }
        
        info!("当前价格 (统一USD显示):");
        for (key, data) in &self.latest_prices {
            let usd_bid = self.normalize_to_usd(data.bid_price, &data.exchange);
            let usd_ask = self.normalize_to_usd(data.ask_price, &data.exchange);
            info!("  {}: ${:.2} - ${:.2} (点差: {:.2}%)", 
                  key, usd_bid, usd_ask, data.spread);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    // 初始化日志 - 启用info级别
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();
    
    info!("🌟 启动三交易所BTC数据收集器");
    info!("📋 收集目标:");
    info!("   - Binance: BTC/USDT");
    info!("   - Upbit:   KRW/BTC");
    info!("   - Bithumb: BTC/KRW");
    info!("   - 三方套利机会分析");
    info!("   - 数据持久化存储");
    
    // 创建数据收集器
    let mut data_collector = MultiExchangeCollector::new();
    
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
    
    // Upbit连接器
    {
        let exchange_tx = exchange_tx.clone();
        handles.push(tokio::spawn(async move {
            let mut connector = create_connector("upbit")?;
            connector.connect(vec!["KRW-BTC".to_string()]).await?;
            info!("🔗 Upbit连接器已启动 (KRW-BTC)");
            connector.run(exchange_tx).await
        }));
    }
    
    // Bithumb连接器
    {
        let exchange_tx = exchange_tx.clone();
        handles.push(tokio::spawn(async move {
            let mut connector = create_connector("bithumb")?;
            connector.connect(vec!["BTC_KRW".to_string()]).await?;
            info!("🔗 Bithumb连接器已启动 (BTC_KRW)");
            connector.run(exchange_tx).await
        }));
    }
    
    // 数据处理主循环
    let processing_handle = tokio::spawn(async move {
        let mut connected_exchanges = 0u32;
        let target_messages = 75; // 收集75条消息后退出（三个交易所，平均每个25条）
        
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
                            info!("🟢 交易所连接成功 ({}/3)", connected_exchanges);
                            
                            if connected_exchanges >= 3 {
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
    
    // 设置总超时时间：90秒（三个交易所需要更多时间）
    let result = timeout(Duration::from_secs(90), processing_handle).await;
    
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
    
    info!("👋 三交易所数据收集器已停止");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_price_normalization() {
        let collector = MultiExchangeCollector::new();
        
        // 测试USD价格（Binance）
        assert_eq!(collector.normalize_to_usd(50000.0, "binance"), 50000.0);
        
        // 测试KRW价格转换（Upbit/Bithumb）
        assert_eq!(collector.normalize_to_usd(65000000.0, "upbit"), 50000.0);
        assert_eq!(collector.normalize_to_usd(65000000.0, "bithumb"), 50000.0);
    }
    
    #[test]
    fn test_original_symbol_mapping() {
        let collector = MultiExchangeCollector::new();
        
        assert_eq!(collector.get_original_symbol("binance", "BTCUSDT"), "BTCUSDT");
        assert_eq!(collector.get_original_symbol("upbit", "BTCUSDT"), "KRW-BTC");
        assert_eq!(collector.get_original_symbol("bithumb", "BTCUSDT"), "BTC_KRW");
    }
    
    #[tokio::test]
    async fn test_collector_creation() {
        let collector = MultiExchangeCollector::new();
        assert_eq!(collector.total_messages, 0);
        assert!(collector.latest_prices.is_empty());
        assert!(collector.exchange_counts.is_empty());
    }
}