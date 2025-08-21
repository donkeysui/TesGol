use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, StandardizedMarketData, ConnectionStatus},
    error::Result,
};
use tokio::sync::mpsc;
use tokio::time::{interval, Duration, Instant};
use tracing::{info, error, warn, debug};
use std::collections::HashMap;
use serde::{Serialize, Deserialize};
use chrono::{DateTime, Utc};

/// 重采样数据结构
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResampledData {
    pub exchange: String,
    pub symbol: String,
    pub timestamp: i64,           // 500ms窗口的开始时间戳
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    pub first_bid_price: f64,     // 窗口内第一个买价
    pub last_bid_price: f64,      // 窗口内最后一个买价
    pub max_bid_price: f64,       // 窗口内最高买价
    pub min_bid_price: f64,       // 窗口内最低买价
    pub first_ask_price: f64,     // 窗口内第一个卖价
    pub last_ask_price: f64,      // 窗口内最后一个卖价
    pub max_ask_price: f64,       // 窗口内最高卖价
    pub min_ask_price: f64,       // 窗口内最低卖价
    pub avg_bid_volume: f64,      // 窗口内平均买量
    pub avg_ask_volume: f64,      // 窗口内平均卖量
    pub total_updates: u32,       // 窗口内更新次数
    pub spread_avg: f64,          // 窗口内平均价差
    pub spread_min: f64,          // 窗口内最小价差
    pub spread_max: f64,          // 窗口内最大价差
}

/// 数据窗口聚合器
#[derive(Debug)]
struct DataWindow {
    pub start_time: i64,
    pub end_time: i64,
    pub data_points: Vec<StandardizedMarketData>,
}

impl DataWindow {
    fn new(start_time: i64, window_ms: i64) -> Self {
        Self {
            start_time,
            end_time: start_time + window_ms,
            data_points: Vec::new(),
        }
    }

    fn add_data(&mut self, data: StandardizedMarketData) {
        self.data_points.push(data);
    }

    fn is_in_window(&self, timestamp: i64) -> bool {
        timestamp >= self.start_time && timestamp < self.end_time
    }

    fn to_resampled_data(&self, exchange: &str, symbol: &str) -> Option<ResampledData> {
        if self.data_points.is_empty() {
            return None;
        }

        let first = &self.data_points[0];
        let last = &self.data_points[self.data_points.len() - 1];

        let mut max_bid = f64::MIN;
        let mut min_bid = f64::MAX;
        let mut max_ask = f64::MIN;
        let mut min_ask = f64::MAX;
        let mut total_bid_volume = 0.0;
        let mut total_ask_volume = 0.0;
        let mut spreads = Vec::new();

        for data in &self.data_points {
            if data.bid_price_0 > 0.0 {
                max_bid = max_bid.max(data.bid_price_0);
                min_bid = min_bid.min(data.bid_price_0);
            }
            if data.ask_price_0 > 0.0 {
                max_ask = max_ask.max(data.ask_price_0);
                min_ask = min_ask.min(data.ask_price_0);
            }
            total_bid_volume += data.bid_volume_0;
            total_ask_volume += data.ask_volume_0;
            
            if data.bid_price_0 > 0.0 && data.ask_price_0 > 0.0 {
                spreads.push(data.ask_price_0 - data.bid_price_0);
            }
        }

        let count = self.data_points.len() as f64;
        let spread_avg = if !spreads.is_empty() {
            spreads.iter().sum::<f64>() / spreads.len() as f64
        } else { 0.0 };
        
        let spread_min = spreads.iter().copied().fold(f64::INFINITY, f64::min);
        let spread_max = spreads.iter().copied().fold(f64::NEG_INFINITY, f64::max);

        Some(ResampledData {
            exchange: exchange.to_string(),
            symbol: symbol.to_string(),
            timestamp: self.start_time,
            window_start: DateTime::from_timestamp_millis(self.start_time).unwrap_or_else(Utc::now),
            window_end: DateTime::from_timestamp_millis(self.end_time).unwrap_or_else(Utc::now),
            first_bid_price: first.bid_price_0,
            last_bid_price: last.bid_price_0,
            max_bid_price: if max_bid == f64::MIN { 0.0 } else { max_bid },
            min_bid_price: if min_bid == f64::MAX { 0.0 } else { min_bid },
            first_ask_price: first.ask_price_0,
            last_ask_price: last.ask_price_0,
            max_ask_price: if max_ask == f64::MIN { 0.0 } else { max_ask },
            min_ask_price: if min_ask == f64::MAX { 0.0 } else { min_ask },
            avg_bid_volume: total_bid_volume / count,
            avg_ask_volume: total_ask_volume / count,
            total_updates: self.data_points.len() as u32,
            spread_avg,
            spread_min: if spread_min.is_infinite() { 0.0 } else { spread_min },
            spread_max: if spread_max.is_infinite() { 0.0 } else { spread_max },
        })
    }
}

/// 重采样器
#[derive(Debug)]
struct Resampler {
    window_ms: i64,
    windows: HashMap<String, DataWindow>, // key: "exchange:symbol"
}

impl Resampler {
    fn new(window_ms: i64) -> Self {
        Self {
            window_ms,
            windows: HashMap::new(),
        }
    }

    fn add_data(&mut self, data: StandardizedMarketData) -> Option<ResampledData> {
        let key = format!("{}:{}", data.exchange, data.symbol);
        let timestamp = data.local_timestamp;
        
        // 计算窗口开始时间（向下对齐到500ms边界）
        let window_start = (timestamp / self.window_ms) * self.window_ms;
        
        // 检查是否需要创建新窗口
        let mut completed_window = None;
        
        if let Some(current_window) = self.windows.get_mut(&key) {
            if !current_window.is_in_window(timestamp) {
                // 当前数据不在窗口内，完成当前窗口并创建新窗口
                if !current_window.data_points.is_empty() {
                    completed_window = current_window.to_resampled_data(&data.exchange, &data.symbol);
                }
                *current_window = DataWindow::new(window_start, self.window_ms);
                current_window.add_data(data);
            } else {
                // 数据在当前窗口内
                current_window.add_data(data);
            }
        } else {
            // 创建新窗口
            let mut new_window = DataWindow::new(window_start, self.window_ms);
            new_window.add_data(data);
            self.windows.insert(key, new_window);
        }
        
        completed_window
    }

    fn flush_all(&mut self) -> Vec<ResampledData> {
        let mut results = Vec::new();
        
        for (key, window) in self.windows.drain() {
            if !window.data_points.is_empty() {
                let parts: Vec<&str> = key.split(':').collect();
                if parts.len() == 2 {
                    if let Some(resampled) = window.to_resampled_data(parts[0], parts[1]) {
                        results.push(resampled);
                    }
                }
            }
        }
        
        results
    }
}

/// 三分钟数据收集和重采样测试
#[tokio::main]
async fn main() -> Result<()> {
    // 启用详细日志记录
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .init();
    
    info!("🚀 开始三分钟数据收集和500ms重采样测试");
    info!("📋 测试配置:");
    info!("   - 数据收集时间: 3分钟");
    info!("   - 重采样窗口: 500ms");
    info!("   - 交易所: Binance, Upbit, Bithumb");
    info!("   - 交易对: BTC");
    
    let test_duration = Duration::from_secs(3 * 60); // 3分钟
    let resample_interval = 500; // 500ms
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 启动三个交易所连接器
    let exchanges = vec!["binance", "upbit", "bithumb"];
    let symbols = vec!["BTCUSDT".to_string()];
    
    let mut connector_handles = Vec::new();
    
    for exchange_name in &exchanges {
        let exchange_tx_clone = exchange_tx.clone();
        let symbols_clone = symbols.clone();
        let exchange_name_clone = exchange_name.to_string();
        
        let handle = tokio::spawn(async move {
            info!("🔗 启动 {} 连接器", exchange_name_clone);
            
            match create_connector(&exchange_name_clone) {
                Ok(mut connector) => {
                    if let Err(e) = connector.connect(symbols_clone).await {
                        error!("❌ {} 连接失败: {}", exchange_name_clone, e);
                        return;
                    }
                    
                    if let Err(e) = connector.run(exchange_tx_clone).await {
                        error!("❌ {} 运行错误: {}", exchange_name_clone, e);
                    }
                }
                Err(e) => {
                    error!("❌ {} 连接器创建失败: {}", exchange_name_clone, e);
                }
            }
        });
        
        connector_handles.push(handle);
    }
    
    // 数据处理和重采样
    let start_time = Instant::now();
    let mut resampler = Resampler::new(resample_interval);
    let mut total_data_points = 0u32;
    let mut exchange_stats: HashMap<String, u32> = HashMap::new();
    let mut resampled_count = 0u32;
    
    info!("📡 开始数据收集...");
    
    // 创建定时输出统计信息的任务
    let mut stats_interval = interval(Duration::from_secs(30));
    let mut final_flush_interval = interval(Duration::from_millis(resample_interval as u64));
    
    loop {
        tokio::select! {
            // 处理交易所数据
            event = exchange_rx.recv() => {
                if let Some(event) = event {
                    match event {
                        ExchangeEvent::MarketData(market_data) => {
                            total_data_points += 1;
                            *exchange_stats.entry(market_data.exchange.clone()).or_insert(0) += 1;
                            
                            debug!("📊 收到 {} 数据: {} - 买价:{:.2} 卖价:{:.2}", 
                                   market_data.exchange, market_data.symbol,
                                   market_data.bid_price_0, market_data.ask_price_0);
                            
                            // 添加到重采样器
                            if let Some(resampled) = resampler.add_data(market_data) {
                                resampled_count += 1;
                                info!("📈 重采样数据 #{}: {} {} 窗口 [{} - {}] 更新次数:{} 平均价差:{:.4}",
                                     resampled_count,
                                     resampled.exchange,
                                     resampled.symbol,
                                     resampled.window_start.format("%H:%M:%S%.3f"),
                                     resampled.window_end.format("%H:%M:%S%.3f"),
                                     resampled.total_updates,
                                     resampled.spread_avg);
                            }
                        }
                        #[allow(deprecated)]
                        ExchangeEvent::BookTicker(ticker) => {
                            // 向后兼容处理
                            total_data_points += 1;
                            *exchange_stats.entry(ticker.exchange.clone()).or_insert(0) += 1;
                            
                            debug!("📊 收到 {} 数据(旧格式): {} - 买价:{} 卖价:{}", 
                                   ticker.exchange, ticker.symbol, ticker.bid_price, ticker.ask_price);
                        }
                        ExchangeEvent::ConnectionStatus(status) => {
                            match status {
                                ConnectionStatus::Connected => {
                                    info!("🟢 交易所连接成功");
                                }
                                ConnectionStatus::Disconnected => {
                                    warn!("🔴 交易所连接断开");
                                }
                                ConnectionStatus::Reconnecting => {
                                    info!("🔄 交易所重新连接中");
                                }
                                ConnectionStatus::Failed(error) => {
                                    error!("💥 交易所连接失败: {}", error);
                                }
                            }
                        }
                        ExchangeEvent::Error(error) => {
                            error!("❌ 交易所错误: {}", error);
                        }
                    }
                }
            }
            
            // 定期输出统计信息
            _ = stats_interval.tick() => {
                let elapsed = start_time.elapsed();
                info!("📊 统计信息 (已运行 {:.1}s):", elapsed.as_secs_f32());
                info!("   - 总数据点: {}", total_data_points);
                info!("   - 重采样数据: {}", resampled_count);
                for (exchange, count) in &exchange_stats {
                    info!("   - {}: {} 数据点", exchange, count);
                }
                
                if elapsed >= test_duration {
                    break;
                }
            }
            
            // 定期刷新可能积累的窗口
            _ = final_flush_interval.tick() => {
                // 这里可以添加定期检查和刷新逻辑
            }
        }
        
        // 检查是否达到测试时间
        if start_time.elapsed() >= test_duration {
            break;
        }
    }
    
    info!("⏰ 三分钟测试时间到，正在完成最后的数据处理...");
    
    // 清理剩余的连接器任务
    for handle in connector_handles {
        handle.abort();
    }
    
    // 刷新所有剩余的窗口
    let final_resampled = resampler.flush_all();
    for resampled in final_resampled {
        resampled_count += 1;
        info!("📈 最终重采样数据 #{}: {} {} 窗口 [{} - {}] 更新次数:{} 平均价差:{:.4}",
             resampled_count,
             resampled.exchange,
             resampled.symbol,
             resampled.window_start.format("%H:%M:%S%.3f"),
             resampled.window_end.format("%H:%M:%S%.3f"),
             resampled.total_updates,
             resampled.spread_avg);
    }
    
    // 最终统计报告
    let total_elapsed = start_time.elapsed();
    info!("🎉 测试完成！");
    info!("📊 最终统计报告:");
    info!("   - 总运行时间: {:.2}秒", total_elapsed.as_secs_f32());
    info!("   - 总数据点: {}", total_data_points);
    info!("   - 重采样数据: {}", resampled_count);
    info!("   - 平均数据频率: {:.2} 数据点/秒", total_data_points as f32 / total_elapsed.as_secs_f32());
    
    for (exchange, count) in &exchange_stats {
        let rate = *count as f32 / total_elapsed.as_secs_f32();
        info!("   - {}: {} 数据点 ({:.2} 数据点/秒)", exchange, count, rate);
    }
    
    if resampled_count > 0 {
        let expected_windows = (total_elapsed.as_millis() / resample_interval as u128) * exchanges.len() as u128;
        let coverage = (resampled_count as f32 / expected_windows as f32) * 100.0;
        info!("   - 重采样覆盖率: {:.1}% ({}/{})", coverage, resampled_count, expected_windows);
    }
    
    info!("👋 测试结束");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    
    /// 测试重采样器基本功能
    #[test]
    fn test_resampler_basic() {
        let mut resampler = Resampler::new(500);
        
        // 创建测试数据
        let test_data = StandardizedMarketData {
            exchange: "test".to_string(),
            symbol: "BTCUSDT".to_string(),
            original_symbol: "BTCUSDT".to_string(),
            original_timestamp: 1000,
            local_timestamp: 1000,
            ask_price_0: 50001.0,
            ask_volume_0: 2.0,
            bid_price_0: 50000.0,
            bid_volume_0: 1.5,
            raw_data: "{}".to_string(),
        };
        
        // 第一个数据点，应该创建新窗口
        let result = resampler.add_data(test_data.clone());
        assert!(result.is_none()); // 窗口还没有完成
        
        // 添加同一窗口内的数据
        let mut test_data2 = test_data.clone();
        test_data2.local_timestamp = 1200; // 仍在1000-1500窗口内
        test_data2.bid_price_0 = 50100.0;
        
        let result = resampler.add_data(test_data2);
        assert!(result.is_none()); // 窗口还没有完成
        
        // 添加新窗口的数据，应该完成前一个窗口
        let mut test_data3 = test_data.clone();
        test_data3.local_timestamp = 1500; // 新窗口开始
        
        let result = resampler.add_data(test_data3);
        assert!(result.is_some());
        
        let resampled = result.unwrap();
        assert_eq!(resampled.exchange, "test");
        assert_eq!(resampled.symbol, "BTCUSDT");
        assert_eq!(resampled.total_updates, 2);
        assert_eq!(resampled.first_bid_price, 50000.0);
        assert_eq!(resampled.last_bid_price, 50100.0);
    }
    
    /// 测试数据窗口功能
    #[test]
    fn test_data_window() {
        let mut window = DataWindow::new(1000, 500);
        
        let test_data = StandardizedMarketData {
            exchange: "test".to_string(),
            symbol: "BTCUSDT".to_string(),
            original_symbol: "BTCUSDT".to_string(),
            original_timestamp: 1100,
            local_timestamp: 1100,
            ask_price_0: 50001.0,
            ask_volume_0: 2.0,
            bid_price_0: 50000.0,
            bid_volume_0: 1.5,
            raw_data: "{}".to_string(),
        };
        
        // 测试窗口范围检查
        assert!(window.is_in_window(1000));
        assert!(window.is_in_window(1200));
        assert!(window.is_in_window(1499));
        assert!(!window.is_in_window(1500));
        assert!(!window.is_in_window(999));
        
        // 添加数据
        window.add_data(test_data);
        
        // 转换为重采样数据
        let resampled = window.to_resampled_data("test", "BTCUSDT");
        assert!(resampled.is_some());
        
        let resampled = resampled.unwrap();
        assert_eq!(resampled.timestamp, 1000);
        assert_eq!(resampled.total_updates, 1);
    }
}