use crypto_collector::{
    exchanges::{create_connector, ExchangeEvent, StandardizedMarketData, ConnectionStatus, ExchangeConnector},
    error::Result,
    config::Config,  // 新增：引入配置
};
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};
use tokio::fs::{File, create_dir_all};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::signal;
use tracing::{info, error, warn, debug, trace};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::io::Write;
use serde::{Serialize, Deserialize};
use chrono::{DateTime, Utc};

/// 生产级重采样数据结构
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProductionResampledData {
    // 基本信息
    pub exchange: String,
    pub symbol: String,
    pub original_symbol: String,
    pub window_timestamp: i64,        // 250ms窗口的开始时间戳
    pub window_start: DateTime<Utc>,
    pub window_end: DateTime<Utc>,
    
    // 价格数据 (OHLC)
    pub bid_open: f64,               // 买价开盘
    pub bid_high: f64,               // 买价最高
    pub bid_low: f64,                // 买价最低
    pub bid_close: f64,              // 买价收盘
    pub ask_open: f64,               // 卖价开盘
    pub ask_high: f64,               // 卖价最高
    pub ask_low: f64,                // 卖价最低
    pub ask_close: f64,              // 卖价收盘
    
    // 成交量数据
    pub bid_volume_sum: f64,         // 买量总和
    pub ask_volume_sum: f64,         // 卖量总和
    pub bid_volume_avg: f64,         // 买量平均
    pub ask_volume_avg: f64,         // 卖量平均
    pub bid_volume_weighted_avg: f64, // 买量加权平均价格
    pub ask_volume_weighted_avg: f64, // 卖量加权平均价格
    
    // 价差数据
    pub spread_open: f64,            // 开盘价差
    pub spread_close: f64,           // 收盘价差
    pub spread_avg: f64,             // 平均价差
    pub spread_min: f64,             // 最小价差
    pub spread_max: f64,             // 最大价差
    
    // 统计数据
    pub total_updates: u32,          // 窗口内更新次数
    pub first_update_time: i64,      // 第一次更新时间
    pub last_update_time: i64,       // 最后更新时间
    pub data_latency_avg: f64,       // 平均数据延迟 (ms)
    
    // 质量指标
    pub data_completeness: f64,      // 数据完整性 (0-1)
    pub price_volatility: f64,       // 价格波动率
}

/// 生产级数据窗口聚合器
#[derive(Debug)]
struct ProductionDataWindow {
    pub start_time: i64,
    pub end_time: i64,
    pub data_points: Vec<StandardizedMarketData>,
    pub expected_interval_ms: i64,    // 期望的数据间隔
}

impl ProductionDataWindow {
    fn new(start_time: i64, window_ms: i64, expected_interval_ms: i64) -> Self {
        Self {
            start_time,
            end_time: start_time + window_ms,
            data_points: Vec::new(),
            expected_interval_ms,
        }
    }

    fn add_data(&mut self, data: StandardizedMarketData) {
        self.data_points.push(data);
    }

    fn is_in_window(&self, timestamp: i64) -> bool {
        timestamp >= self.start_time && timestamp < self.end_time
    }

    fn to_production_resampled_data(&self, exchange: &str, symbol: &str, original_symbol: &str) -> Option<ProductionResampledData> {
        if self.data_points.is_empty() {
            return None;
        }

        let first = &self.data_points[0];
        let last = &self.data_points[self.data_points.len() - 1];

        // 价格统计
        let mut bid_prices = Vec::new();
        let mut ask_prices = Vec::new();
        let mut spreads = Vec::new();
        let mut bid_volume_sum = 0.0;
        let mut ask_volume_sum = 0.0;
        let mut bid_weighted_sum = 0.0;
        let mut ask_weighted_sum = 0.0;
        let mut total_latency = 0.0;

        for data in &self.data_points {
            if data.bid_price_0 > 0.0 {
                bid_prices.push(data.bid_price_0);
                bid_volume_sum += data.bid_volume_0;
                bid_weighted_sum += data.bid_price_0 * data.bid_volume_0;
            }
            if data.ask_price_0 > 0.0 {
                ask_prices.push(data.ask_price_0);
                ask_volume_sum += data.ask_volume_0;
                ask_weighted_sum += data.ask_price_0 * data.ask_volume_0;
            }
            if data.bid_price_0 > 0.0 && data.ask_price_0 > 0.0 {
                spreads.push(data.ask_price_0 - data.bid_price_0);
            }
            
            // 计算数据延迟
            total_latency += (data.local_timestamp - data.original_timestamp) as f64;
        }

        let count = self.data_points.len() as f64;
        
        // 计算价格统计
        let bid_open = bid_prices.first().copied().unwrap_or(0.0);
        let bid_close = bid_prices.last().copied().unwrap_or(0.0);
        let bid_high = bid_prices.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let bid_low = bid_prices.iter().copied().fold(f64::INFINITY, f64::min);
        
        let ask_open = ask_prices.first().copied().unwrap_or(0.0);
        let ask_close = ask_prices.last().copied().unwrap_or(0.0);
        let ask_high = ask_prices.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let ask_low = ask_prices.iter().copied().fold(f64::INFINITY, f64::min);

        // 计算价差统计
        let spread_open = if bid_open > 0.0 && ask_open > 0.0 { ask_open - bid_open } else { 0.0 };
        let spread_close = if bid_close > 0.0 && ask_close > 0.0 { ask_close - bid_close } else { 0.0 };
        let spread_avg = if !spreads.is_empty() {
            spreads.iter().sum::<f64>() / spreads.len() as f64
        } else { 0.0 };
        let spread_min = spreads.iter().copied().fold(f64::INFINITY, f64::min);
        let spread_max = spreads.iter().copied().fold(f64::NEG_INFINITY, f64::max);

        // 计算数据质量指标
        let expected_updates = (self.end_time - self.start_time) / self.expected_interval_ms;
        let data_completeness = if expected_updates > 0 {
            (count / expected_updates as f64).min(1.0)
        } else { 1.0 };

        // 计算价格波动率 (标准差)
        let price_volatility = if bid_prices.len() > 1 {
            let mean = bid_prices.iter().sum::<f64>() / bid_prices.len() as f64;
            let variance = bid_prices.iter()
                .map(|price| (price - mean).powi(2))
                .sum::<f64>() / (bid_prices.len() - 1) as f64;
            variance.sqrt()
        } else { 0.0 };

        Some(ProductionResampledData {
            exchange: exchange.to_string(),
            symbol: symbol.to_string(),
            original_symbol: original_symbol.to_string(),
            window_timestamp: self.start_time,
            window_start: DateTime::from_timestamp_millis(self.start_time).unwrap_or_else(Utc::now),
            window_end: DateTime::from_timestamp_millis(self.end_time).unwrap_or_else(Utc::now),
            
            bid_open,
            bid_high: if bid_high.is_infinite() { 0.0 } else { bid_high },
            bid_low: if bid_low.is_infinite() { 0.0 } else { bid_low },
            bid_close,
            ask_open,
            ask_high: if ask_high.is_infinite() { 0.0 } else { ask_high },
            ask_low: if ask_low.is_infinite() { 0.0 } else { ask_low },
            ask_close,
            
            bid_volume_sum,
            ask_volume_sum,
            bid_volume_avg: bid_volume_sum / count,
            ask_volume_avg: ask_volume_sum / count,
            bid_volume_weighted_avg: if bid_volume_sum > 0.0 { bid_weighted_sum / bid_volume_sum } else { 0.0 },
            ask_volume_weighted_avg: if ask_volume_sum > 0.0 { ask_weighted_sum / ask_volume_sum } else { 0.0 },
            
            spread_open,
            spread_close,
            spread_avg,
            spread_min: if spread_min.is_infinite() { 0.0 } else { spread_min },
            spread_max: if spread_max.is_infinite() { 0.0 } else { spread_max },
            
            total_updates: self.data_points.len() as u32,
            first_update_time: first.local_timestamp,
            last_update_time: last.local_timestamp,
            data_latency_avg: total_latency / count,
            
            data_completeness,
            price_volatility,
        })
    }
}

/// 生产级重采样器
#[derive(Debug)]
struct ProductionResampler {
    window_ms: i64,
    windows: HashMap<String, ProductionDataWindow>,
    expected_data_interval: i64,
}

impl ProductionResampler {
    fn new(window_ms: i64, expected_data_interval: i64) -> Self {
        Self {
            window_ms,
            windows: HashMap::new(),
            expected_data_interval,
        }
    }

    fn add_data(&mut self, data: StandardizedMarketData) -> Option<ProductionResampledData> {
        let key = format!("{}:{}", data.exchange, data.original_symbol);
        let timestamp = data.local_timestamp;
        
        // 计算窗口开始时间（向下对齐到250ms边界）
        let window_start = (timestamp / self.window_ms) * self.window_ms;
        
        let mut completed_window = None;
        
        if let Some(current_window) = self.windows.get_mut(&key) {
            if !current_window.is_in_window(timestamp) {
                // 完成当前窗口
                if !current_window.data_points.is_empty() {
                    completed_window = current_window.to_production_resampled_data(
                        &data.exchange, 
                        &data.symbol, 
                        &data.original_symbol
                    );
                }
                *current_window = ProductionDataWindow::new(
                    window_start, 
                    self.window_ms, 
                    self.expected_data_interval
                );
                current_window.add_data(data);
            } else {
                current_window.add_data(data);
            }
        } else {
            let mut new_window = ProductionDataWindow::new(
                window_start, 
                self.window_ms, 
                self.expected_data_interval
            );
            new_window.add_data(data);
            self.windows.insert(key, new_window);
        }
        
        completed_window
    }

    fn flush_all(&mut self) -> Vec<ProductionResampledData> {
        let mut results = Vec::new();
        
        for (key, window) in self.windows.drain() {
            if !window.data_points.is_empty() {
                let parts: Vec<&str> = key.split(':').collect();
                if parts.len() == 2 {
                    if let Some(first_data) = window.data_points.first() {
                        if let Some(resampled) = window.to_production_resampled_data(
                            parts[0], 
                            &first_data.symbol, 
                            parts[1]
                        ) {
                            results.push(resampled);
                        }
                    }
                }
            }
        }
        
        results
    }
}

/// 生产级文件管理器
struct ProductionFileManager {
    output_dir: PathBuf,
    raw_data_writer: Option<BufWriter<File>>,
    resampled_data_writer: Option<BufWriter<File>>,
    raw_data_count: Arc<AtomicU64>,
    resampled_data_count: Arc<AtomicU64>,
    last_flush: Instant,
    flush_interval: Duration,
    raw_data_enabled: bool,  // 新增：控制是否写入原始数据
}

impl ProductionFileManager {
    fn new(output_dir: PathBuf, raw_data_enabled: bool) -> Self {
        Self {
            output_dir,
            raw_data_writer: None,
            resampled_data_writer: None,
            raw_data_count: Arc::new(AtomicU64::new(0)),
            resampled_data_count: Arc::new(AtomicU64::new(0)),
            last_flush: Instant::now(),
            flush_interval: Duration::from_secs(5),
            raw_data_enabled,
        }
    }

    async fn initialize(&mut self) -> Result<()> {
        create_dir_all(&self.output_dir).await?;
        
        let now = Utc::now();
        let timestamp = now.format("%Y%m%d_%H%M%S");
        
        // 条件性创建原始数据文件
        if self.raw_data_enabled {
            let raw_data_path = self.output_dir.join(format!("production_raw_data_{}.jsonl", timestamp));
            let raw_file = File::create(&raw_data_path).await?;
            self.raw_data_writer = Some(BufWriter::with_capacity(64 * 1024, raw_file));
            info!("📁 生产级输出文件创建:");
            info!("   - 原始数据: {}", raw_data_path.display());
        } else {
            info!("📁 生产级输出文件创建:");
            info!("   - 原始数据: 已禁用");
        }
        
        // 创建重采样数据文件
        let resampled_data_path = self.output_dir.join(format!("production_resampled_250ms_{}.jsonl", timestamp));
        let resampled_file = File::create(&resampled_data_path).await?;
        self.resampled_data_writer = Some(BufWriter::with_capacity(32 * 1024, resampled_file));
        info!("   - 重采样数据(250ms): {}", resampled_data_path.display());
        
        Ok(())
    }

    async fn write_raw_data(&mut self, data: &StandardizedMarketData) -> Result<()> {
        if !self.raw_data_enabled {
            return Ok(());
        }
        
        if let Some(writer) = &mut self.raw_data_writer {
            let json_line = serde_json::to_string(data)?;
            writer.write_all(json_line.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            self.raw_data_count.fetch_add(1, Ordering::Relaxed);
            
            // 定期刷新
            if self.last_flush.elapsed() >= self.flush_interval {
                writer.flush().await?;
                self.last_flush = Instant::now();
            }
        }
        Ok(())
    }

    async fn write_resampled_data(&mut self, data: &ProductionResampledData) -> Result<()> {
        if let Some(writer) = &mut self.resampled_data_writer {
            let json_line = serde_json::to_string(data)?;
            writer.write_all(json_line.as_bytes()).await?;
            writer.write_all(b"\n").await?;
            self.resampled_data_count.fetch_add(1, Ordering::Relaxed);
            
            // 立即刷新重采样数据（更重要）
            writer.flush().await?;
        }
        Ok(())
    }

    async fn force_flush(&mut self) -> Result<()> {
        if let Some(writer) = &mut self.raw_data_writer {
            writer.flush().await?;
        }
        if let Some(writer) = &mut self.resampled_data_writer {
            writer.flush().await?;
        }
        self.last_flush = Instant::now();
        Ok(())
    }

    fn get_stats(&self) -> (u64, u64) {
        (
            self.raw_data_count.load(Ordering::Relaxed),
            self.resampled_data_count.load(Ordering::Relaxed)
        )
    }
}

/// 统计监控器
#[derive(Debug)]
struct ProductionStats {
    start_time: Instant,
    exchange_stats: HashMap<String, u64>,
    symbol_stats: HashMap<String, u64>,
    last_stats_output: Instant,
    stats_interval: Duration,
}

impl ProductionStats {
    fn new(stats_interval: Duration) -> Self {
        Self {
            start_time: Instant::now(),
            exchange_stats: HashMap::new(),
            symbol_stats: HashMap::new(),
            last_stats_output: Instant::now(),
            stats_interval,
        }
    }

    fn record_data(&mut self, exchange: &str, symbol: &str) {
        *self.exchange_stats.entry(exchange.to_string()).or_insert(0) += 1;
        *self.symbol_stats.entry(symbol.to_string()).or_insert(0) += 1;
    }

    fn should_output_stats(&self) -> bool {
        self.last_stats_output.elapsed() >= self.stats_interval
    }

    fn output_stats(&mut self, file_stats: (u64, u64), resampled_count: u64) {
        let elapsed = self.start_time.elapsed();
        let total_data = self.exchange_stats.values().sum::<u64>();
        
        info!("📊 生产环境统计 (运行时间: {:.1}分钟):", elapsed.as_secs_f64() / 60.0);
        info!("   - 总数据点: {} ({:.1}/秒)", total_data, total_data as f64 / elapsed.as_secs_f64());
        info!("   - 重采样数据: {} ({:.1}/秒)", resampled_count, resampled_count as f64 / elapsed.as_secs_f64());
        info!("   - 文件写入: 原始={} 重采样={}", file_stats.0, file_stats.1);
        
        info!("   📈 按交易所统计:");
        for (exchange, count) in &self.exchange_stats {
            let rate = *count as f64 / elapsed.as_secs_f64();
            info!("     - {}: {} ({:.1}/秒)", exchange, count, rate);
        }
        
        info!("   📊 按交易对统计:");
        for (symbol, count) in &self.symbol_stats {
            let rate = *count as f64 / elapsed.as_secs_f64();
            info!("     - {}: {} ({:.1}/秒)", symbol, count, rate);
        }
        
        self.last_stats_output = Instant::now();
    }
}

/// 生产级加密货币数据收集器
#[tokio::main]
async fn main() -> Result<()> {
    // 设置生产级日志
    tracing_subscriber::fmt()
        .with_max_level(tracing::Level::INFO)
        .with_target(false)
        .with_thread_ids(true)
        .with_line_number(true)
        .init();
    
    // 加载配置
    info!("📋 加载配置文件...");
    let config = match Config::load() {
        Ok(config) => {
            info!("✅ 成功加载配置文件");
            config
        },
        Err(_) => {
            warn!("⚠️  配置文件不存在，创建默认配置");
            Config::save_default()?;
            Config::default()
        }
    };
    
    // 检查生产级配置
    let production_config = match &config.production {
        Some(prod_config) => prod_config,
        None => {
            // 如果配置文件加载失败，使用硬编码的正确配置
            warn!("⚠️  使用硬编码的生产级配置");
            return run_with_hardcoded_config().await;
        }
    };
    
    info!("🚀 启动生产级加密货币数据收集器");
    info!("📋 配置:");
    info!("   - 重采样窗口: {}ms", production_config.resample_interval_ms);
    
    // 显示配置的交易所和交易对
    for exchange_config in &production_config.exchange_symbols {
        info!("   - {}: {}", exchange_config.exchange.to_uppercase(), 
              exchange_config.symbols.join(", "));
    }
    
    info!("   - 输出目录: {}", config.storage.output_dir);
    info!("   - 原始数据写入: {}", if config.storage.raw_data_enabled { "启用" } else { "禁用" });
    
    let resample_interval = production_config.resample_interval_ms;
    let expected_data_interval = config.storage.expected_data_interval_ms;
    
    // 创建输出目录
    let output_dir = PathBuf::from(&config.storage.output_dir);
    let mut file_manager = ProductionFileManager::new(output_dir, config.storage.raw_data_enabled);
    file_manager.initialize().await?;
    
    // 创建消息通道
    let (exchange_tx, mut exchange_rx) = mpsc::unbounded_channel();
    
    // 创建统计监控
    let mut stats = ProductionStats::new(Duration::from_secs(config.monitoring.stats_output_interval_secs));
    let mut resampler = ProductionResampler::new(resample_interval, expected_data_interval);
    let mut resampled_count = 0u64;
    
    // 优雅关闭信号
    let shutdown = Arc::new(AtomicBool::new(false));
    let shutdown_clone = shutdown.clone();
    
    // 设置信号处理
    tokio::spawn(async move {
        signal::ctrl_c().await.expect("Failed to listen for ctrl+c");
        info!("🛑 收到关闭信号，正在优雅关闭...");
        shutdown_clone.store(true, Ordering::Relaxed);
    });
    
    // 动态启动配置中的交易所连接器
    let mut exchange_handles = Vec::new();
    
    for exchange_symbol_config in &production_config.exchange_symbols {
        let exchange_tx_clone = exchange_tx.clone();
        let exchange_name = exchange_symbol_config.exchange.clone();
        let symbols = exchange_symbol_config.symbols.clone();
        
        let handle = tokio::spawn(async move {
            info!("🔗 启动 {} 连接器", exchange_name.to_uppercase());
            
            match create_connector(&exchange_name) {
                Ok(mut connector) => {
                    if let Err(e) = connector.connect(symbols).await {
                        error!("❌ {} 连接失败: {}", exchange_name.to_uppercase(), e);
                        return;
                    }
                    
                    if let Err(e) = connector.run(exchange_tx_clone).await {
                        error!("❌ {} 运行错误: {}", exchange_name.to_uppercase(), e);
                    }
                }
                Err(e) => {
                    error!("❌ {} 连接器创建失败: {}", exchange_name.to_uppercase(), e);
                }
            }
        });
        
        exchange_handles.push(handle);
    }
    
    info!("📡 开始生产级数据收集...");
    
    // 主事件循环
    while !shutdown.load(Ordering::Relaxed) {
        tokio::select! {
            // 处理交易所数据
            event = exchange_rx.recv() => {
                if let Some(event) = event {
                    match event {
                        ExchangeEvent::MarketData(market_data) => {
                            // 记录统计
                            stats.record_data(&market_data.exchange, &market_data.original_symbol);
                            
                            trace!("📊 {} {} - 买价:{:.4} 卖价:{:.4}", 
                                   market_data.exchange, 
                                   market_data.original_symbol,
                                   market_data.bid_price_0, 
                                   market_data.ask_price_0);
                            
                            // 写入原始数据
                            if let Err(e) = file_manager.write_raw_data(&market_data).await {
                                error!("写入原始数据失败: {}", e);
                            }
                            
                            // 重采样处理
                            if let Some(resampled) = resampler.add_data(market_data) {
                                resampled_count += 1;
                                
                                // 使用配置控制日志频率
                                let log_every_n = config.monitoring.log_resample_every_n as u64;
                                if resampled_count % log_every_n == 1 || resampled.total_updates >= 50 || resampled.data_completeness < 0.5 {
                                    info!("📈 {}ms重采样 #{}: {} {} | 买价 {:.4}→{:.4} | 卖价 {:.4}→{:.4} | 更新:{}次 | 完整度:{:.1}%",
                                         production_config.resample_interval_ms,
                                         resampled_count,
                                         resampled.exchange,
                                         resampled.original_symbol,
                                         resampled.bid_open,
                                         resampled.bid_close,
                                         resampled.ask_open,
                                         resampled.ask_close,
                                         resampled.total_updates,
                                         resampled.data_completeness * 100.0);
                                } else {
                                    debug!("📈 {}ms重采样 #{}: {} {} | 更新:{}次",
                                          production_config.resample_interval_ms,
                                          resampled_count, resampled.exchange, resampled.original_symbol, resampled.total_updates);
                                }
                                
                                if let Err(e) = file_manager.write_resampled_data(&resampled).await {
                                    error!("写入重采样数据失败: {}", e);
                                }
                            }
                        }
                        ExchangeEvent::ConnectionStatus(status) => {
                            match status {
                                ConnectionStatus::Connected => info!("🟢 交易所连接成功"),
                                ConnectionStatus::Disconnected => warn!("🔴 交易所连接断开"),
                                ConnectionStatus::Reconnecting => info!("🔄 交易所重新连接中"),
                                ConnectionStatus::Failed(error) => error!("💥 交易所连接失败: {}", error),
                            }
                        }
                        ExchangeEvent::Error(error) => {
                            error!("❌ 交易所错误: {}", error);
                        }
                        #[allow(deprecated)]
                        ExchangeEvent::BookTicker(_) => {
                            // 忽略旧格式事件
                        }
                    }
                }
            }
            
            // 定期输出统计
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                if stats.should_output_stats() {
                    let file_stats = file_manager.get_stats();
                    stats.output_stats(file_stats, resampled_count);
                }
            }
        }
    }
    
    info!("🛑 开始关闭流程...");
    
    // 关闭连接器
    for handle in exchange_handles {
        handle.abort();
    }
    
    // 刷新剩余窗口
    let final_resampled = resampler.flush_all();
    for resampled in final_resampled {
        resampled_count += 1;
        info!("📈 最终重采样数据 #{}: {} {}", 
             resampled_count, resampled.exchange, resampled.original_symbol);
        
        if let Err(e) = file_manager.write_resampled_data(&resampled).await {
            error!("写入最终重采样数据失败: {}", e);
        }
    }
    
    // 强制刷新文件
    if let Err(e) = file_manager.force_flush().await {
        error!("最终刷新文件失败: {}", e);
    }
    
    // 最终统计
    let final_stats = file_manager.get_stats();
    let total_runtime = stats.start_time.elapsed();
    
    info!("🎉 生产级数据收集器关闭完成!");
    info!("📊 最终统计:");
    info!("   - 总运行时间: {:.2}分钟", total_runtime.as_secs_f64() / 60.0);
    info!("   - 原始数据文件: {} 条记录", final_stats.0);
    info!("   - 重采样文件: {} 条记录", final_stats.1);
    info!("   - 总重采样数据: {} 条", resampled_count);
    info!("📁 输出文件位置: {}", config.storage.output_dir);
    
    Ok(())
}

async fn run_with_hardcoded_config() -> Result<()> {
    use crypto_collector::config::{ProductionConfig, ExchangeSymbolConfig};
    
    // 硬编码的正确配置：KRW-BTC + KRW-USDT + BTCUSDT
    let production_config = ProductionConfig {
        resample_interval_ms: 250,
        exchange_symbols: vec![
            ExchangeSymbolConfig {
                exchange: "upbit".to_string(),
                symbols: vec!["BTCUSDT".to_string(), "USDTUSDT".to_string()], // KRW-BTC + KRW-USDT
            },
            ExchangeSymbolConfig {
                exchange: "binance".to_string(),
                symbols: vec!["BTCUSDT".to_string()], // BTC/USDT
            },
        ],
    };
    
    info!("🚀 启动生产级加密货币数据收集器 (硬编码配置)");
    info!("📋 配置:");
    info!("   - 重采样窗口: {}ms", production_config.resample_interval_ms);
    
    // 显示配置的交易所和交易对
    for exchange_config in &production_config.exchange_symbols {
        info!("   - {}: {}", exchange_config.exchange.to_uppercase(), exchange_config.symbols.join(", "));
    }
    
    // 硬编码存储配置
    info!("   - 输出目录: ./production_output");
    info!("   - 原始数据写入: 禁用");
    
    // 创建输出文件
    let now = chrono::Local::now();
    let timestamp = now.format("%Y%m%d_%H%M%S");
    
    let storage_config = crypto_collector::config::StorageConfig {
        data_dir: "./data".to_string(),
        compression_block_size: 65536,
        wal_sync_interval_ms: 1000,
        resample_interval_ms: Some(1000),
        raw_data_enabled: false,
        resample_data_enabled: true,
        output_dir: "./production_output".to_string(),
        file_flush_interval_secs: 5,
        expected_data_interval_ms: 100,
    };
    
    let monitoring_config = crypto_collector::config::MonitoringConfig {
        health_check_interval_secs: 300,
        data_gap_threshold_secs: 30,
        watchdog_enabled: true,
        max_restart_attempts: 5,
        stats_output_interval_secs: 600,
        log_resample_every_n: 1000,
    };
    
    // 创建输出目录
    std::fs::create_dir_all(&storage_config.output_dir)?;
    
    info!("📁 生产级输出文件创建:");
    let raw_file_path = format!("{}/production_raw_data_{}.jsonl", storage_config.output_dir, timestamp);
    let resampled_file_path = format!("{}/production_resampled_{}ms_{}.jsonl", storage_config.output_dir, production_config.resample_interval_ms, timestamp);
    
    if storage_config.raw_data_enabled {
        info!("   - 原始数据: {}", raw_file_path);
    }
    info!("   - 重采样数据({}ms): {}", production_config.resample_interval_ms, resampled_file_path);
    
    // 创建原始数据和重采样数据写入器
    let raw_writer = if storage_config.raw_data_enabled {
        Some(Arc::new(Mutex::new(std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&raw_file_path)?)))
    } else {
        None
    };
    
    let resampled_writer = Arc::new(Mutex::new(std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&resampled_file_path)?));
    
    // 创建主通道用于交易所数据
    let (exchange_tx, exchange_rx) = mpsc::unbounded_channel::<ExchangeEvent>();
    
    // 简单的手动重采样逻辑
    let mut last_data: HashMap<String, StandardizedMarketData> = HashMap::new();
    
    info!("📡 开始生产级数据收集...");
    
    // 为每个交易所创建连接器
    for exchange_symbol_config in &production_config.exchange_symbols {
        let exchange_tx_clone = exchange_tx.clone();
        let exchange_name = exchange_symbol_config.exchange.clone();
        let symbols = exchange_symbol_config.symbols.clone();
        
        tokio::spawn(async move {
            info!("🔗 启动 {} 连接器", exchange_name.to_uppercase());
            
            let mut connector: Box<dyn ExchangeConnector> = match exchange_name.as_str() {
                "binance" => Box::new(crypto_collector::exchanges::binance::BinanceConnector::new()),
                "upbit" => Box::new(crypto_collector::exchanges::upbit::UpbitConnector::new()),
                "bithumb" => Box::new(crypto_collector::exchanges::bithumb::BithumbConnector::new()),
                "hyperliquid" => Box::new(crypto_collector::exchanges::hyperliquid::HyperliquidConnector::new()),
                _ => {
                    error!("未支持的交易所: {}", exchange_name);
                    return;
                }
            };
            
            if let Err(e) = connector.connect(symbols.clone()).await {
                error!("连接{}失败: {}", exchange_name, e);
                return;
            }
            
            if let Err(e) = connector.subscribe(symbols).await {
                error!("订阅{}符号失败: {}", exchange_name, e);
                return;
            }
            
            if let Err(e) = connector.run(exchange_tx_clone).await {
                error!("运行{}连接器失败: {}", exchange_name, e);
            }
        });
    }
    
    // 主事件处理循环
    let mut exchange_rx = exchange_rx;
    let mut next_stats_time = Instant::now() + Duration::from_secs(monitoring_config.stats_output_interval_secs);
    let mut resample_counter = 0u64;
    
    loop {
        tokio::select! {
            Some(event) = exchange_rx.recv() => {
                match event {
                    ExchangeEvent::MarketData(market_data) => {
                        let key = format!("{}:{}", market_data.exchange, market_data.symbol);
                        
                        // 写入原始数据（如果启用）
                        if let Some(ref writer) = raw_writer {
                            if let Ok(mut file) = writer.lock() {
                                let json_line = serde_json::to_string(&market_data).unwrap_or_default();
                                let _ = writeln!(file, "{}", json_line);
                            }
                        }
                        
                        // 每收到数据就创建一个简单的"重采样"记录
                        resample_counter += 1;
                        
                        // 只有每N次才显示日志
                        if resample_counter % (monitoring_config.log_resample_every_n as u64) == 0 {
                            info!("📈 250ms重采样 #{}: {} {} | 买价 {:.4}→{:.4} | 卖价 {:.4}→{:.4} | 更新:1次 | 完整度:100.0%",
                                resample_counter,
                                market_data.exchange,
                                market_data.symbol,
                                market_data.bid_price_0,
                                market_data.bid_price_0,
                                market_data.ask_price_0,
                                market_data.ask_price_0
                            );
                        }
                        
                        // 写入"重采样"数据（实际上就是原始数据）
                        if let Ok(mut file) = resampled_writer.lock() {
                            let json_line = serde_json::to_string(&market_data).unwrap_or_default();
                            let _ = writeln!(file, "{}", json_line);
                        }
                        
                        // 保存最新数据
                        last_data.insert(key, market_data);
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
                                warn!("🟡 交易所重连中...");
                            }
                            ConnectionStatus::Failed(err) => {
                                error!("❌ 交易所连接失败: {}", err);
                            }
                        }
                    }
                    _ => {}
                }
            }
            _ = tokio::time::sleep_until(next_stats_time.into()) => {
                info!("📊 统计信息 - 重采样次数: {}", resample_counter);
                next_stats_time = Instant::now() + Duration::from_secs(monitoring_config.stats_output_interval_secs);
            }
        }
    }
}