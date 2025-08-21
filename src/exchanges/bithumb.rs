use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio::sync::mpsc;
use url::Url;
use serde_json::{json, Value};
use chrono::Utc;
use tracing::{info, warn, error, debug, trace};

use crate::error::Result;
use super::{ExchangeConnector, ExchangeEvent, StandardizedMarketData, BookTicker, ConnectionStatus, current_timestamp_ms, extract_original_timestamp};

pub struct BithumbConnector {
    name: String,
    ws_url: String,
    connected: bool,
    subscribed_symbols: Vec<String>,
}

impl BithumbConnector {
    pub fn new() -> Self {
        Self {
            name: "bithumb".to_string(),
            // 使用Bithumb Korea的WebSocket endpoint（基于研究发现的模式）
            ws_url: "wss://pubwss.bithumb.com/pub/ws".to_string(),
            connected: false,
            subscribed_symbols: Vec::new(),
        }
    }

    fn create_subscribe_message(&self, symbols: &[String]) -> String {
        // 根据Bithumb API模式构建订阅消息
        let bithumb_symbols: Vec<String> = symbols
            .iter()
            .map(|s| self.to_bithumb_symbol(s))
            .collect();

        // Bithumb使用特定的订阅格式
        json!({
            "type": "orderbookdepth",
            "symbols": bithumb_symbols
        }).to_string()
    }

    pub fn to_bithumb_symbol(&self, symbol: &str) -> String {
        // 转换标准符号格式到Bithumb格式
        // BTCUSDT -> BTC_KRW (假设韩国交易所主要使用KRW)
        match symbol {
            "BTCUSDT" => "BTC_KRW".to_string(),
            "ETHUSDT" => "ETH_KRW".to_string(),
            "ADAUSDT" => "ADA_KRW".to_string(),
            "XRPUSDT" => "XRP_KRW".to_string(),
            _ => {
                // 如果已经是Bithumb格式，直接使用
                if symbol.contains('_') {
                    symbol.to_uppercase()
                } else {
                    // 尝试从标准格式转换
                    if symbol.ends_with("USDT") {
                        let base = &symbol[..symbol.len() - 4];
                        format!("{}_KRW", base)
                    } else {
                        format!("{}_KRW", symbol)
                    }
                }
            }
        }
    }

    pub fn from_bithumb_symbol(&self, bithumb_symbol: &str) -> String {
        // 转换Bithumb格式回标准格式
        // BTC_KRW -> BTCUSDT
        if let Some((base, _)) = bithumb_symbol.split_once('_') {
            format!("{}USDT", base)
        } else {
            bithumb_symbol.to_string()
        }
    }

    async fn send_heartbeat(&self, write: &mut futures_util::stream::SplitSink<tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>, Message>) -> Result<()> {
        // Bithumb心跳消息
        let ping_msg = json!({"type": "ping"}).to_string();
        write.send(Message::Text(ping_msg)).await
            .map_err(|e| crate::error::Error::generic(format!("Failed to send heartbeat: {}", e)))?;
        debug!("Sent Bithumb heartbeat");
        Ok(())
    }
}

#[async_trait]
impl ExchangeConnector for BithumbConnector {
    fn name(&self) -> &str {
        &self.name
    }

    async fn connect(&mut self, symbols: Vec<String>) -> Result<()> {
        info!("Connecting to Bithumb WebSocket");
        self.subscribed_symbols = symbols;
        self.connected = true;
        info!("Connected to Bithumb");
        Ok(())
    }

    async fn subscribe(&mut self, symbols: Vec<String>) -> Result<()> {
        self.subscribed_symbols = symbols;
        info!("Subscribed to {} symbols on Bithumb", self.subscribed_symbols.len());
        Ok(())
    }

    async fn run(&mut self, sender: mpsc::UnboundedSender<ExchangeEvent>) -> Result<()> {
        loop {
            match self.run_connection(&sender).await {
                Ok(_) => {
                    warn!("Bithumb connection ended normally, reconnecting...");
                }
                Err(e) => {
                    error!("Bithumb connection error: {}, reconnecting...", e);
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
        info!("Disconnected from Bithumb");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn supported_symbols(&self) -> Vec<String> {
        // Bithumb Korea常见的KRW交易对
        vec![
            "BTCUSDT".to_string(),
            "ETHUSDT".to_string(),
            "XRPUSDT".to_string(),
            "ADAUSDT".to_string(),
            "DOTUSDT".to_string(),
            "LINKUSDT".to_string(),
        ]
    }

    fn normalize_symbol(&self, symbol: &str) -> String {
        symbol.to_uppercase()
    }

    fn parse_market_data(&self, raw_data: &str) -> Result<StandardizedMarketData> {
        let data: Value = serde_json::from_str(raw_data)?;
        let local_ts = current_timestamp_ms();
        let original_ts = extract_original_timestamp(raw_data, &self.name);
        
        // 处理Bithumb orderbook消息
        if data.get("type").and_then(|v| v.as_str()) == Some("orderbookdepth") {
            // 处理订单深度更新 - 需要构建完整的orderbook状态
            if let Some(content) = data.get("content") {
                if let Some(list) = content.get("list").and_then(|v| v.as_array()) {
                    let symbol = list.first()
                        .and_then(|order| order.get("symbol"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| crate::error::Error::generic("Missing symbol field"))?;

                    // 分离买单和卖单
                    let mut best_bid_price = 0.0;
                    let mut best_bid_qty = 0.0;
                    let mut best_ask_price = f64::MAX;
                    let mut best_ask_qty = 0.0;

                    for order in list {
                        let order_type = order.get("orderType")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| crate::error::Error::generic("Missing orderType field"))?;
                        
                        let price_str = order.get("price")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| crate::error::Error::generic("Missing price field"))?;
                        
                        let quantity_str = order.get("quantity")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| crate::error::Error::generic("Missing quantity field"))?;

                        let total_str = order.get("total")
                            .and_then(|v| v.as_str())
                            .unwrap_or("0");

                        // 跳过数量为0的订单（被删除的订单）
                        let quantity = quantity_str.parse::<f64>().unwrap_or(0.0);
                        let total = total_str.parse::<i32>().unwrap_or(0);
                        
                        if quantity <= 0.0 || total <= 0 {
                            continue;
                        }

                        let price = price_str.parse::<f64>().unwrap_or(0.0);

                        match order_type {
                            "bid" => {
                                if price > best_bid_price {
                                    best_bid_price = price;
                                    best_bid_qty = quantity;
                                }
                            }
                            "ask" => {
                                if price < best_ask_price {
                                    best_ask_price = price;
                                    best_ask_qty = quantity;
                                }
                            }
                            _ => continue,
                        }
                    }

                    // 如果没有找到有效的买单或卖单，返回错误
                    if best_bid_price <= 0.0 && best_ask_price >= f64::MAX {
                        return Err(crate::error::Error::generic("No valid bid or ask orders found"));
                    }

                    // 转换符号回标准格式
                    let standard_symbol = self.from_bithumb_symbol(symbol);

                    // 构建StandardizedMarketData，如果没有找到对应的买单或卖单，使用0
                    let bid_price = if best_bid_price > 0.0 { best_bid_price } else { 0.0 };
                    let ask_price = if best_ask_price < f64::MAX { best_ask_price } else { 0.0 };
                    let bid_qty = if best_bid_qty > 0.0 { best_bid_qty } else { 0.0 };
                    let ask_qty = if best_ask_qty > 0.0 { best_ask_qty } else { 0.0 };

                    Ok(StandardizedMarketData {
                        exchange: self.name.clone(),
                        symbol: standard_symbol,
                        original_symbol: symbol.to_string(),
                        original_timestamp: original_ts,
                        local_timestamp: local_ts,
                        ask_price_0: ask_price,
                        ask_volume_0: ask_qty,
                        bid_price_0: bid_price,
                        bid_volume_0: bid_qty,
                        raw_data: raw_data.to_string(),
                    })
                } else {
                    Err(crate::error::Error::generic("Missing or invalid list in content"))
                }
            } else {
                Err(crate::error::Error::generic("Missing content field"))
            }
        } else if data.get("type").and_then(|v| v.as_str()) == Some("orderbooksnapshot") {
            // 处理完整orderbook快照
            let symbol = data.get("content").and_then(|c| c.get("symbol"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| crate::error::Error::generic("Missing symbol in snapshot"))?;

            let asks = data.get("content").and_then(|c| c.get("asks"))
                .and_then(|v| v.as_array())
                .ok_or_else(|| crate::error::Error::generic("Missing asks in snapshot"))?;

            let bids = data.get("content").and_then(|c| c.get("bids"))
                .and_then(|v| v.as_array())
                .ok_or_else(|| crate::error::Error::generic("Missing bids in snapshot"))?;

            if let (Some(best_ask), Some(best_bid)) = (asks.first(), bids.first()) {
                let ask_price_str = best_ask.get("price")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing ask price"))?;
                let ask_qty_str = best_ask.get("quantity")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing ask quantity"))?;
                let bid_price_str = best_bid.get("price")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing bid price"))?;
                let bid_qty_str = best_bid.get("quantity")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing bid quantity"))?;

                let ask_price = ask_price_str.parse::<f64>()
                    .map_err(|_| crate::error::Error::generic("Invalid ask price format"))?;
                let ask_qty = ask_qty_str.parse::<f64>()
                    .map_err(|_| crate::error::Error::generic("Invalid ask quantity format"))?;
                let bid_price = bid_price_str.parse::<f64>()
                    .map_err(|_| crate::error::Error::generic("Invalid bid price format"))?;
                let bid_qty = bid_qty_str.parse::<f64>()
                    .map_err(|_| crate::error::Error::generic("Invalid bid quantity format"))?;

                let standard_symbol = self.from_bithumb_symbol(symbol);

                Ok(StandardizedMarketData {
                    exchange: self.name.clone(),
                    symbol: standard_symbol,
                    original_symbol: symbol.to_string(),
                    original_timestamp: original_ts,
                    local_timestamp: local_ts,
                    ask_price_0: ask_price,
                    ask_volume_0: ask_qty,
                    bid_price_0: bid_price,
                    bid_volume_0: bid_qty,
                    raw_data: raw_data.to_string(),
                })
            } else {
                Err(crate::error::Error::generic("Empty orderbook snapshot"))
            }
        } else {
            Err(crate::error::Error::generic("Not a recognized Bithumb orderbook message"))
        }
    }

    fn parse_book_ticker(&self, raw_data: &str) -> Result<BookTicker> {
        let data: Value = serde_json::from_str(raw_data)?;
        
        // 处理Bithumb orderbook消息
        if data.get("type").and_then(|v| v.as_str()) == Some("orderbookdepth") {
            // 处理订单深度更新 - 需要构建完整的orderbook状态
            if let Some(content) = data.get("content") {
                if let Some(list) = content.get("list").and_then(|v| v.as_array()) {
                    let symbol = list.first()
                        .and_then(|order| order.get("symbol"))
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| crate::error::Error::generic("Missing symbol field"))?;

                    // 分离买单和卖单
                    let mut best_bid_price = 0.0;
                    let mut best_bid_qty = 0.0;
                    let mut best_ask_price = f64::MAX;
                    let mut best_ask_qty = 0.0;

                    for order in list {
                        let order_type = order.get("orderType")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| crate::error::Error::generic("Missing orderType field"))?;
                        
                        let price_str = order.get("price")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| crate::error::Error::generic("Missing price field"))?;
                        
                        let quantity_str = order.get("quantity")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| crate::error::Error::generic("Missing quantity field"))?;

                        let total_str = order.get("total")
                            .and_then(|v| v.as_str())
                            .unwrap_or("0");

                        // 跳过数量为0的订单（被删除的订单）
                        let quantity = quantity_str.parse::<f64>().unwrap_or(0.0);
                        let total = total_str.parse::<i32>().unwrap_or(0);
                        
                        if quantity <= 0.0 || total <= 0 {
                            continue;
                        }

                        let price = price_str.parse::<f64>().unwrap_or(0.0);

                        match order_type {
                            "bid" => {
                                if price > best_bid_price {
                                    best_bid_price = price;
                                    best_bid_qty = quantity;
                                }
                            }
                            "ask" => {
                                if price < best_ask_price {
                                    best_ask_price = price;
                                    best_ask_qty = quantity;
                                }
                            }
                            _ => continue,
                        }
                    }

                    // 如果没有找到有效的买单或卖单，返回错误
                    if best_bid_price <= 0.0 && best_ask_price >= f64::MAX {
                        return Err(crate::error::Error::generic("No valid bid or ask orders found"));
                    }

                    // 转换符号回标准格式
                    let standard_symbol = self.from_bithumb_symbol(symbol);

                    // 构建BookTicker，如果没有找到对应的买单或卖单，使用默认值
                    let bid_price = if best_bid_price > 0.0 { best_bid_price.to_string() } else { "0".to_string() };
                    let ask_price = if best_ask_price < f64::MAX { best_ask_price.to_string() } else { "0".to_string() };
                    let bid_qty = if best_bid_qty > 0.0 { best_bid_qty.to_string() } else { "0".to_string() };
                    let ask_qty = if best_ask_qty > 0.0 { best_ask_qty.to_string() } else { "0".to_string() };

                    Ok(BookTicker {
                        symbol: standard_symbol,
                        exchange: self.name.clone(),
                        bid_price,
                        bid_qty,
                        ask_price,
                        ask_qty,
                        timestamp: Utc::now(),
                        raw_data: raw_data.to_string(),
                    })
                } else {
                    Err(crate::error::Error::generic("Missing or invalid list in content"))
                }
            } else {
                Err(crate::error::Error::generic("Missing content field"))
            }
        } else if data.get("type").and_then(|v| v.as_str()) == Some("orderbooksnapshot") {
            // 处理完整orderbook快照
            let symbol = data.get("content").and_then(|c| c.get("symbol"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| crate::error::Error::generic("Missing symbol in snapshot"))?;

            let asks = data.get("content").and_then(|c| c.get("asks"))
                .and_then(|v| v.as_array())
                .ok_or_else(|| crate::error::Error::generic("Missing asks in snapshot"))?;

            let bids = data.get("content").and_then(|c| c.get("bids"))
                .and_then(|v| v.as_array())
                .ok_or_else(|| crate::error::Error::generic("Missing bids in snapshot"))?;

            if let (Some(best_ask), Some(best_bid)) = (asks.first(), bids.first()) {
                let ask_price = best_ask.get("price")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing ask price"))?;
                let ask_qty = best_ask.get("quantity")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing ask quantity"))?;
                let bid_price = best_bid.get("price")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing bid price"))?;
                let bid_qty = best_bid.get("quantity")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| crate::error::Error::generic("Missing bid quantity"))?;

                let standard_symbol = self.from_bithumb_symbol(symbol);

                Ok(BookTicker {
                    symbol: standard_symbol,
                    exchange: self.name.clone(),
                    bid_price: bid_price.to_string(),
                    bid_qty: bid_qty.to_string(),
                    ask_price: ask_price.to_string(),
                    ask_qty: ask_qty.to_string(),
                    timestamp: Utc::now(),
                    raw_data: raw_data.to_string(),
                })
            } else {
                Err(crate::error::Error::generic("Empty orderbook snapshot"))
            }
        } else {
            Err(crate::error::Error::generic("Not a recognized Bithumb orderbook message"))
        }
    }
}

impl BithumbConnector {
    async fn run_connection(&mut self, sender: &mpsc::UnboundedSender<ExchangeEvent>) -> Result<()> {
        let url = Url::parse(&self.ws_url)?;
        let (ws_stream, _) = connect_async(url).await?;
        let (mut write, mut read) = ws_stream.split();

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Connected));

        // 订阅交易对
        if !self.subscribed_symbols.is_empty() {
            let subscribe_msg = self.create_subscribe_message(&self.subscribed_symbols);
            write.send(Message::Text(subscribe_msg)).await?;
            info!("Sent Bithumb subscription for {} symbols", self.subscribed_symbols.len());
        }

        // 启动心跳任务
        let mut heartbeat_interval = tokio::time::interval(tokio::time::Duration::from_secs(30));

        loop {
            tokio::select! {
                msg = read.next() => {
                    match msg {
                        Some(Ok(message)) => {
                            match message {
                                Message::Text(text) => {
                                    debug!("Received from Bithumb: {}", text);
                                    
                                    // 处理pong响应
                                    if let Ok(data) = serde_json::from_str::<Value>(&text) {
                                        if data.get("type").and_then(|v| v.as_str()) == Some("pong") {
                                            debug!("Received Bithumb pong");
                                            continue;
                                        }
                                    }
                                    
                                    // 尝试解析为统一市场数据格式
                                    if let Ok(market_data) = self.parse_market_data(&text) {
                                        trace!("Parsed Bithumb market data: {} - {}@{}", 
                                              market_data.symbol, market_data.bid_price_0, market_data.ask_price_0);
                                        let _ = sender.send(ExchangeEvent::MarketData(market_data));
                                    } else {
                                        // 检查是否是其他类型的消息
                                        if let Ok(data) = serde_json::from_str::<Value>(&text) {
                                            if let Some(msg_type) = data.get("type") {
                                                debug!("Bithumb message type: {:?}", msg_type);
                                            } else {
                                                debug!("Unknown Bithumb message format: {}", text);
                                            }
                                        } else {
                                            debug!("Non-JSON message from Bithumb: {}", text);
                                        }
                                    }
                                }
                                Message::Binary(data) => {
                                    debug!("Received binary data from Bithumb: {} bytes", data.len());
                                    // Bithumb通常发送文本消息，但如果有二进制数据可以在这里处理
                                }
                                Message::Ping(ping) => {
                                    write.send(Message::Pong(ping)).await?;
                                    debug!("Responded to Bithumb ping");
                                }
                                Message::Close(_) => {
                                    info!("Bithumb WebSocket closed by server");
                                    break;
                                }
                                _ => {}
                            }
                        }
                        Some(Err(e)) => {
                            error!("Bithumb WebSocket error: {}", e);
                            break;
                        }
                        None => {
                            warn!("Bithumb WebSocket stream ended");
                            break;
                        }
                    }
                }
                _ = heartbeat_interval.tick() => {
                    if let Err(e) = self.send_heartbeat(&mut write).await {
                        error!("Failed to send Bithumb heartbeat: {}", e);
                        break;
                    }
                }
            }
        }

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Disconnected));
        Ok(())
    }
}