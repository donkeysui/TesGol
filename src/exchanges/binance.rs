use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio::sync::mpsc;
use url::Url;
use serde_json::Value;
use chrono::Utc;
use tracing::{info, warn, error, debug, trace};

use crate::error::Result;
use super::{ExchangeConnector, ExchangeEvent, StandardizedMarketData, BookTicker, ConnectionStatus, current_timestamp_ms, extract_original_timestamp};

pub struct BinanceConnector {
    name: String,
    ws_url: String,
    connected: bool,
    subscribed_symbols: Vec<String>,
}

impl BinanceConnector {
    pub fn new() -> Self {
        Self {
            name: "binance".to_string(),
            ws_url: "wss://stream.binance.com:9443/ws".to_string(),
            connected: false,
            subscribed_symbols: Vec::new(),
        }
    }

    fn create_subscribe_message(&self, symbols: &[String]) -> String {
        let streams: Vec<String> = symbols
            .iter()
            .map(|symbol| format!("{}@bookTicker", symbol.to_lowercase()))
            .collect();
        
        serde_json::json!({
            "method": "SUBSCRIBE",
            "params": streams,
            "id": 1
        }).to_string()
    }
}

#[async_trait]
impl ExchangeConnector for BinanceConnector {
    fn name(&self) -> &str {
        &self.name
    }

    async fn connect(&mut self, symbols: Vec<String>) -> Result<()> {
        info!("Connecting to Binance WebSocket");
        self.subscribed_symbols = symbols;
        self.connected = true;
        info!("Connected to Binance");
        Ok(())
    }

    async fn subscribe(&mut self, symbols: Vec<String>) -> Result<()> {
        self.subscribed_symbols = symbols;
        info!("Subscribed to {} symbols on Binance", self.subscribed_symbols.len());
        Ok(())
    }

    async fn run(&mut self, sender: mpsc::UnboundedSender<ExchangeEvent>) -> Result<()> {
        loop {
            match self.run_connection(&sender).await {
                Ok(_) => {
                    warn!("Binance connection ended normally, reconnecting...");
                }
                Err(e) => {
                    error!("Binance connection error: {}, reconnecting...", e);
                    let _ = sender.send(ExchangeEvent::ConnectionStatus(
                        ConnectionStatus::Failed(e.to_string())
                    ));
                }
            }

            let _ = sender.send(ExchangeEvent::ConnectionStatus(
                ConnectionStatus::Reconnecting
            ));

            tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
        }
    }

    async fn disconnect(&mut self) -> Result<()> {
        self.connected = false;
        info!("Disconnected from Binance");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn supported_symbols(&self) -> Vec<String> {
        vec![
            "BTCUSDT".to_string(),
            "ETHUSDT".to_string(),
            "ADAUSDT".to_string(),
            "BNBUSDT".to_string(),
        ]
    }

    fn normalize_symbol(&self, symbol: &str) -> String {
        symbol.to_uppercase()
    }

    fn parse_market_data(&self, raw_data: &str) -> Result<StandardizedMarketData> {
        let data: Value = serde_json::from_str(raw_data)?;
        let local_ts = current_timestamp_ms();
        let original_ts = extract_original_timestamp(raw_data, &self.name);
        
        // 处理不同的Binance WebSocket消息格式
        if let Some(stream_data) = data.get("data") {
            // 格式1: {"stream":"btcusdt@bookTicker","data":{...}}
            let symbol = stream_data["s"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing symbol in data"))?;
            
            let bid_price = stream_data["b"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing bid price"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid bid price format"))?;
            
            let ask_price = stream_data["a"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing ask price"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid ask price format"))?;
            
            let bid_volume = stream_data["B"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing bid volume"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid bid volume format"))?;
            
            let ask_volume = stream_data["A"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing ask volume"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid ask volume format"))?;

            Ok(StandardizedMarketData {
                exchange: self.name.clone(),
                symbol: symbol.to_string(),
                original_symbol: symbol.to_string(), // Binance使用标准符号
                original_timestamp: original_ts,
                local_timestamp: local_ts,
                ask_price_0: ask_price,
                ask_volume_0: ask_volume,
                bid_price_0: bid_price,
                bid_volume_0: bid_volume,
                raw_data: raw_data.to_string(),
            })
        } else if data.get("s").is_some() {
            // 格式2: 直接的book ticker数据 {"s":"BTCUSDT","b":"50000",...}
            let symbol = data["s"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing symbol"))?;
            
            let bid_price = data["b"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing bid price"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid bid price format"))?;
            
            let ask_price = data["a"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing ask price"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid ask price format"))?;
            
            let bid_volume = data["B"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing bid volume"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid bid volume format"))?;
            
            let ask_volume = data["A"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing ask volume"))?
                .parse::<f64>()
                .map_err(|_| crate::error::Error::generic("Invalid ask volume format"))?;

            Ok(StandardizedMarketData {
                exchange: self.name.clone(),
                symbol: symbol.to_string(),
                original_symbol: symbol.to_string(),
                original_timestamp: original_ts,
                local_timestamp: local_ts,
                ask_price_0: ask_price,
                ask_volume_0: ask_volume,
                bid_price_0: bid_price,
                bid_volume_0: bid_volume,
                raw_data: raw_data.to_string(),
            })
        } else {
            Err(crate::error::Error::generic("Invalid book ticker data format"))
        }
    }
}

impl BinanceConnector {
    async fn run_connection(&mut self, sender: &mpsc::UnboundedSender<ExchangeEvent>) -> Result<()> {
        let url = Url::parse(&self.ws_url)?;
        let (ws_stream, _) = connect_async(url).await?;
        let (mut write, mut read) = ws_stream.split();

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Connected));

        // 订阅交易对
        if !self.subscribed_symbols.is_empty() {
            let subscribe_msg = self.create_subscribe_message(&self.subscribed_symbols);
            write.send(Message::Text(subscribe_msg)).await?;
            info!("Sent subscription for {} symbols", self.subscribed_symbols.len());
        }

        while let Some(msg) = read.next().await {
            match msg? {
                Message::Text(text) => {
                    debug!("Received from Binance: {}", text);
                    
                    // 尝试解析为统一市场数据格式
                    if let Ok(market_data) = self.parse_market_data(&text) {
                        trace!("Parsed Binance market data: {} - {}@{}", 
                              market_data.symbol, market_data.bid_price_0, market_data.ask_price_0);
                        let _ = sender.send(ExchangeEvent::MarketData(market_data));
                    } else {
                        // 检查是否是订阅确认消息
                        if let Ok(data) = serde_json::from_str::<Value>(&text) {
                            if data.get("result").is_some() {
                                info!("Binance subscription confirmation: {}", text);
                            } else if data.get("error").is_some() {
                                error!("Binance subscription error: {}", text);
                            } else {
                                debug!("Unknown Binance message: {}", text);
                            }
                        } else {
                            debug!("Non-JSON message from Binance: {}", text);
                        }
                    }
                }
                Message::Ping(ping) => {
                    write.send(Message::Pong(ping)).await?;
                    debug!("Responded to ping");
                }
                Message::Close(_) => {
                    info!("WebSocket closed by server");
                    break;
                }
                _ => {}
            }
        }

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Disconnected));
        Ok(())
    }
}