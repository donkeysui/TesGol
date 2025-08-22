use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use chrono::{DateTime, Utc};
use tokio::sync::mpsc;
use crate::error::Result;

pub mod binance;
pub mod upbit;
pub mod bithumb;
pub mod hyperliquid;

/// 统一标准化的市场数据结构
/// 所有交易所的数据都必须转换为这个统一格式
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StandardizedMarketData {
    /// 交易所名称
    pub exchange: String,
    /// 交易对符号（标准化格式，如BTCUSDT）
    pub symbol: String,
    /// 交易所原始符号（如KRW-BTC, BTC_KRW等）
    pub original_symbol: String,
    /// 原始时间戳（来自交易所的时间戳，毫秒）
    pub original_timestamp: i64,
    /// 本地接收时间戳（本地系统时间，毫秒）
    pub local_timestamp: i64,
    /// 最佳卖价（ask price level 0）
    pub ask_price_0: f64,
    /// 最佳卖量（ask volume level 0）
    pub ask_volume_0: f64,
    /// 最佳买价（bid price level 0）
    pub bid_price_0: f64,
    /// 最佳买量（bid volume level 0）
    pub bid_volume_0: f64,
    /// 原始JSON数据（用于调试和审计）
    pub raw_data: String,
}

/// 已废弃的BookTicker结构体，保留用于兼容性
#[derive(Debug, Clone, Serialize, Deserialize)]
#[deprecated(note = "Use StandardizedMarketData instead")]
pub struct BookTicker {
    pub symbol: String,
    pub exchange: String,
    pub bid_price: String,
    pub bid_qty: String,
    pub ask_price: String,
    pub ask_qty: String,
    pub timestamp: DateTime<Utc>,
    pub raw_data: String, // 原始JSON数据
}

#[derive(Debug, Clone)]
pub enum ExchangeEvent {
    /// 标准化市场数据事件
    MarketData(StandardizedMarketData),
    /// 已废弃的BookTicker事件，保留用于兼容性
    #[deprecated(note = "Use MarketData instead")]
    BookTicker(BookTicker),
    /// 连接状态事件
    ConnectionStatus(ConnectionStatus),
    /// 错误事件
    Error(String),
}

#[derive(Debug, Clone)]
pub enum ConnectionStatus {
    Connected,
    Disconnected,
    Reconnecting,
    Failed(String),
}

#[async_trait]
pub trait ExchangeConnector: Send + Sync {
    fn name(&self) -> &str;
    
    async fn connect(&mut self, symbols: Vec<String>) -> Result<()>;
    
    async fn subscribe(&mut self, symbols: Vec<String>) -> Result<()>;
    
    async fn run(&mut self, sender: mpsc::UnboundedSender<ExchangeEvent>) -> Result<()>;
    
    async fn disconnect(&mut self) -> Result<()>;
    
    fn is_connected(&self) -> bool;
    
    fn supported_symbols(&self) -> Vec<String>;
    
    fn normalize_symbol(&self, symbol: &str) -> String;
    
    /// 解析原始数据为统一的标准化市场数据格式
    fn parse_market_data(&self, raw_data: &str) -> Result<StandardizedMarketData>;
    
    /// 已废弃的方法，保留用于兼容性
    #[deprecated(note = "Use parse_market_data instead")]
    fn parse_book_ticker(&self, raw_data: &str) -> Result<BookTicker> {
        // 默认实现：将新格式转换为旧格式
        let market_data = self.parse_market_data(raw_data)?;
        Ok(BookTicker {
            symbol: market_data.symbol,
            exchange: market_data.exchange,
            bid_price: market_data.bid_price_0.to_string(),
            bid_qty: market_data.bid_volume_0.to_string(),
            ask_price: market_data.ask_price_0.to_string(),
            ask_qty: market_data.ask_volume_0.to_string(),
            timestamp: DateTime::from_timestamp_millis(market_data.local_timestamp).unwrap_or_else(Utc::now),
            raw_data: market_data.raw_data,
        })
    }
}

/// 辅助函数：获取当前时间戳（毫秒）
pub fn current_timestamp_ms() -> i64 {
    Utc::now().timestamp_millis()
}

/// 辅助函数：提取交易所原始时间戳
pub fn extract_original_timestamp(raw_data: &str, exchange: &str) -> i64 {
    match serde_json::from_str::<serde_json::Value>(raw_data) {
        Ok(data) => {
            match exchange {
                "binance" => {
                    // Binance没有提供时间戳，使用当前时间
                    current_timestamp_ms()
                }
                "upbit" => {
                    // Upbit格式：timestamp字段（毫秒）
                    data.get("timestamp")
                        .and_then(|v| v.as_i64())
                        .unwrap_or_else(current_timestamp_ms)
                }
                "bithumb" => {
                    // Bithumb格式：content.datetime字段（微秒，需要转换为毫秒）
                    data.get("content")
                        .and_then(|c| c.get("datetime"))
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<i64>().ok())
                        .map(|us| us / 1000) // 微秒转毫秒
                        .unwrap_or_else(current_timestamp_ms)
                }
                _ => current_timestamp_ms()
            }
        }
        Err(_) => current_timestamp_ms()
    }
}

pub fn create_connector(exchange_name: &str) -> Result<Box<dyn ExchangeConnector>> {
    match exchange_name.to_lowercase().as_str() {
        "binance" => Ok(Box::new(binance::BinanceConnector::new())),
        "upbit" => Ok(Box::new(upbit::UpbitConnector::new())),
        "bithumb" => Ok(Box::new(bithumb::BithumbConnector::new())),
        "hyperliquid" => Ok(Box::new(hyperliquid::HyperliquidConnector::new())),
        _ => Err(crate::error::Error::generic(format!(
            "Unsupported exchange: {}", 
            exchange_name
        ))),
    }
}