use async_trait::async_trait;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tracing::{info, error, warn, debug, trace};

use super::{ExchangeConnector, ExchangeEvent, StandardizedMarketData, ConnectionStatus, current_timestamp_ms};

/// Hyperliquid WebSocket连接器
pub struct HyperliquidConnector {
    name: String,
    websocket_url: String,
}

/// Hyperliquid WebSocket订阅消息格式
#[derive(Debug, Serialize)]
struct HyperliquidSubscription {
    method: String,
    subscription: HyperliquidSubscriptionData,
}

#[derive(Debug, Serialize)]
struct HyperliquidSubscriptionData {
    #[serde(rename = "type")]
    sub_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    coin: Option<String>,
}

/// Hyperliquid L2 Book数据结构
#[derive(Debug, Deserialize)]
struct HyperliquidL2Book {
    pub coin: String,
    pub levels: Vec<Vec<HyperliquidLevel>>,
    pub time: u64,
}

#[derive(Debug, Deserialize)]
struct HyperliquidLevel {
    pub px: String,    // 价格
    pub sz: String,    // 数量
    pub n: i32,        // 订单数量
}

/// Hyperliquid WebSocket响应消息
#[derive(Debug, Deserialize)]
struct HyperliquidResponse {
    pub channel: String,
    pub data: Value,
}

impl HyperliquidConnector {
    pub fn new() -> Self {
        Self {
            name: "hyperliquid".to_string(),
            websocket_url: "wss://api.hyperliquid.xyz/ws".to_string(),
        }
    }

    /// 将Hyperliquid符号转换为标准符号
    fn to_standard_symbol(&self, hyperliquid_symbol: &str) -> String {
        // Hyperliquid使用单一代币符号，我们需要构造交易对
        // 大多数都是USD结算的永续合约
        match hyperliquid_symbol {
            "BTC" => "BTCUSD".to_string(),
            "ETH" => "ETHUSD".to_string(),
            "SOL" => "SOLUSD".to_string(),
            "AVAX" => "AVAXUSD".to_string(),
            "MATIC" => "MATICUSD".to_string(),
            "ARB" => "ARBUSD".to_string(),
            "OP" => "OPUSD".to_string(),
            "APT" => "APTUSD".to_string(),
            "SUI" => "SUIUSD".to_string(),
            "DOGE" => "DOGEUSD".to_string(),
            _ => format!("{}USD", hyperliquid_symbol), // 默认为USD结算
        }
    }

    /// 将标准符号转换回Hyperliquid符号
    fn from_standard_symbol(&self, standard_symbol: &str) -> String {
        // 移除USD后缀获取基础代币
        if standard_symbol.ends_with("USD") {
            let base = standard_symbol.trim_end_matches("USD");
            base.to_string()
        } else {
            // 如果不是USD结算，尝试其他常见模式
            standard_symbol.replace("USDT", "").replace("USDC", "")
        }
    }

    /// 解析L2 Book数据
    fn parse_l2_book(&self, raw_data: &str) -> Result<StandardizedMarketData, crate::error::Error> {
        let response: HyperliquidResponse = serde_json::from_str(raw_data)?;
        
        if response.channel != "l2Book" {
            return Err(crate::error::Error::generic("Not an l2Book message"));
        }

        let book_data: HyperliquidL2Book = serde_json::from_value(response.data)?;
        
        let standard_symbol = self.to_standard_symbol(&book_data.coin);
        
        // 解析levels数据
        // levels[0] = bids (买单), levels[1] = asks (卖单)
        let mut best_bid_price = 0.0;
        let mut best_bid_volume = 0.0;
        let mut best_ask_price = 0.0;
        let mut best_ask_volume = 0.0;

        if book_data.levels.len() >= 2 {
            // 买单 (bids) - 价格从高到低排序
            if let Some(best_bid) = book_data.levels[0].first() {
                best_bid_price = best_bid.px.parse().unwrap_or(0.0);
                best_bid_volume = best_bid.sz.parse().unwrap_or(0.0);
            }
            
            // 卖单 (asks) - 价格从低到高排序
            if let Some(best_ask) = book_data.levels[1].first() {
                best_ask_price = best_ask.px.parse().unwrap_or(0.0);
                best_ask_volume = best_ask.sz.parse().unwrap_or(0.0);
            }
        }

        let now = current_timestamp_ms();
        let original_timestamp = book_data.time as i64;

        Ok(StandardizedMarketData {
            exchange: self.name.clone(),
            symbol: standard_symbol,
            original_symbol: book_data.coin,
            original_timestamp,
            local_timestamp: now,
            ask_price_0: best_ask_price,
            ask_volume_0: best_ask_volume,
            bid_price_0: best_bid_price,
            bid_volume_0: best_bid_volume,
            raw_data: raw_data.to_string(),
        })
    }
}

#[async_trait]
impl ExchangeConnector for HyperliquidConnector {
    fn name(&self) -> &str {
        &self.name
    }

    async fn connect(&mut self, _symbols: Vec<String>) -> Result<(), crate::error::Error> {
        info!("Connecting to Hyperliquid WebSocket");
        // 连接逻辑在run方法中实现
        info!("Connected to Hyperliquid");
        Ok(())
    }

    async fn subscribe(&mut self, _symbols: Vec<String>) -> Result<(), crate::error::Error> {
        // 订阅逻辑在run方法中实现
        Ok(())
    }

    async fn run(&mut self, sender: mpsc::UnboundedSender<ExchangeEvent>) -> Result<(), crate::error::Error> {
        let symbols = vec!["BTC".to_string(), "ETH".to_string()]; // 默认订阅BTC和ETH
        
        loop {
            match self.run_connection(&sender, &symbols).await {
                Ok(_) => {
                    warn!("Hyperliquid WebSocket connection ended, reconnecting in 5 seconds");
                }
                Err(e) => {
                    error!("Hyperliquid WebSocket error: {}, reconnecting in 5 seconds", e);
                    let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Failed(e.to_string())));
                }
            }
            
            let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Reconnecting));
            sleep(Duration::from_secs(5)).await;
        }
    }

    async fn disconnect(&mut self) -> Result<(), crate::error::Error> {
        info!("Disconnecting from Hyperliquid");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        // 简化实现，假设总是尝试连接
        true
    }

    fn supported_symbols(&self) -> Vec<String> {
        vec![
            "BTCUSD".to_string(),
            "ETHUSD".to_string(),
            "SOLUSD".to_string(),
            "AVAXUSD".to_string(),
            "MATICUSD".to_string(),
            "ARBUSD".to_string(),
            "OPUSD".to_string(),
            "APTUSD".to_string(),
            "SUIUSD".to_string(),
            "DOGEUSD".to_string(),
        ]
    }

    fn normalize_symbol(&self, symbol: &str) -> String {
        self.to_standard_symbol(symbol)
    }

    fn parse_market_data(&self, raw_data: &str) -> Result<StandardizedMarketData, crate::error::Error> {
        self.parse_l2_book(raw_data)
    }
}

impl HyperliquidConnector {
    async fn run_connection(&mut self, sender: &mpsc::UnboundedSender<ExchangeEvent>, symbols: &[String]) -> Result<(), crate::error::Error> {
        debug!("Connecting to Hyperliquid WebSocket at {}", self.websocket_url);
        
        let (ws_stream, _) = connect_async(&self.websocket_url).await?;
        let (mut ws_sender, mut ws_receiver) = ws_stream.split();

        // 发送连接状态
        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Connected));
        
        // 为每个符号订阅L2 Book数据
        for symbol in symbols {
            let subscription = HyperliquidSubscription {
                method: "subscribe".to_string(),
                subscription: HyperliquidSubscriptionData {
                    sub_type: "l2Book".to_string(),
                    coin: Some(symbol.clone()),
                },
            };

            let subscription_msg = serde_json::to_string(&subscription)?;
            debug!("Sending Hyperliquid subscription: {}", subscription_msg);
            
            ws_sender.send(Message::Text(subscription_msg)).await?;
            
            // 短暂延迟避免过快发送
            sleep(Duration::from_millis(100)).await;
        }

        info!("Sent Hyperliquid subscription for {} symbols", symbols.len());

        // 处理WebSocket消息
        while let Some(msg) = ws_receiver.next().await {
            match msg? {
                Message::Text(text) => {
                    trace!("Received Hyperliquid message: {}", text);
                    
                    // 解析并转换为标准化数据
                    if let Ok(market_data) = self.parse_l2_book(&text) {
                        debug!("Hyperliquid {} {} - 买价:{:.4} 卖价:{:.4}", 
                               market_data.original_symbol, 
                               market_data.symbol,
                               market_data.bid_price_0, 
                               market_data.ask_price_0);
                        
                        let _ = sender.send(ExchangeEvent::MarketData(market_data));
                    } else {
                        // 可能是其他类型的消息（确认、错误等）
                        debug!("Non-market data message from Hyperliquid: {}", text);
                    }
                }
                Message::Binary(_) => {
                    debug!("Received binary message from Hyperliquid (ignored)");
                }
                Message::Close(_) => {
                    warn!("Hyperliquid WebSocket connection closed");
                    let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Disconnected));
                    break;
                }
                Message::Ping(payload) => {
                    debug!("Received ping from Hyperliquid, sending pong");
                    ws_sender.send(Message::Pong(payload)).await?;
                }
                Message::Pong(_) => {
                    debug!("Received pong from Hyperliquid");
                }
                Message::Frame(_) => {
                    debug!("Received frame message from Hyperliquid (ignored)");
                }
            }
        }

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Disconnected));
        Ok(())
    }
}