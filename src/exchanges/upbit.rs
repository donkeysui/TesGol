use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio::sync::mpsc;
use url::Url;
use serde_json::{json, Value};
use chrono::Utc;
use tracing::{info, warn, error, debug, trace};
use uuid::Uuid;

use crate::error::Result;
use super::{ExchangeConnector, ExchangeEvent, StandardizedMarketData, BookTicker, ConnectionStatus, current_timestamp_ms, extract_original_timestamp};

pub struct UpbitConnector {
    name: String,
    ws_url: String,
    connected: bool,
    subscribed_symbols: Vec<String>,
    ticket: String,
}

impl UpbitConnector {
    pub fn new() -> Self {
        Self {
            name: "upbit".to_string(),
            ws_url: "wss://api.upbit.com/websocket/v1".to_string(),
            connected: false,
            subscribed_symbols: Vec::new(),
            ticket: Uuid::new_v4().to_string(),
        }
    }

    fn decompress_data(data: &[u8]) -> Result<String> {
        use std::io::Read;
        
        // 首先检查数据是否已经是UTF-8文本
        if let Ok(text) = String::from_utf8(data.to_vec()) {
            debug!("Binary data is already UTF-8 text: {}", text);
            return Ok(text);
        }
        
        // 打印原始数据的前几个字节用于调试
        let preview = if data.len() > 16 {
            format!("{:02x?}...", &data[..16])
        } else {
            format!("{:02x?}", data)
        };
        debug!("Raw binary data preview: {}", preview);
        
        // 尝试多种解压缩方法
        
        // 1. 尝试gzip解压缩
        if let Ok(result) = Self::try_gzip_decompress(data) {
            debug!("Successfully decompressed with gzip");
            return Ok(result);
        }
        
        // 2. 尝试zlib解压缩
        if let Ok(result) = Self::try_zlib_decompress(data) {
            debug!("Successfully decompressed with zlib");
            return Ok(result);
        }
        
        // 3. 尝试deflate解压缩
        if let Ok(result) = Self::try_deflate_decompress(data) {
            debug!("Successfully decompressed with deflate");
            return Ok(result);
        }
        
        // 4. 如果都失败了，返回错误并包含调试信息
        Err(crate::error::Error::generic(format!(
            "Failed to decompress data with any method. Data length: {}, preview: {}", 
            data.len(), preview
        )))
    }
    
    fn try_gzip_decompress(data: &[u8]) -> Result<String> {
        use std::io::Read;
        let mut decoder = flate2::read::GzDecoder::new(data);
        let mut decompressed = String::new();
        decoder.read_to_string(&mut decompressed)
            .map_err(|e| crate::error::Error::generic(format!("Gzip decompression failed: {}", e)))?;
        Ok(decompressed)
    }
    
    fn try_zlib_decompress(data: &[u8]) -> Result<String> {
        use std::io::Read;
        let mut decoder = flate2::read::ZlibDecoder::new(data);
        let mut decompressed = String::new();
        decoder.read_to_string(&mut decompressed)
            .map_err(|e| crate::error::Error::generic(format!("Zlib decompression failed: {}", e)))?;
        Ok(decompressed)
    }
    
    fn try_deflate_decompress(data: &[u8]) -> Result<String> {
        use std::io::Read;
        let mut decoder = flate2::read::DeflateDecoder::new(data);
        let mut decompressed = String::new();
        decoder.read_to_string(&mut decompressed)
            .map_err(|e| crate::error::Error::generic(format!("Deflate decompression failed: {}", e)))?;
        Ok(decompressed)
    }

    fn create_subscribe_message(&self, symbols: &[String]) -> String {
        // Upbit uses a specific message format: [ticket, type, format]
        let ticket_obj = json!({"ticket": self.ticket});
        
        // Convert symbols to Upbit format (uppercase, ensure proper format)
        let upbit_symbols: Vec<String> = symbols
            .iter()
            .map(|s| self.to_upbit_symbol(s))
            .collect();
        
        let type_obj = json!({
            "type": "orderbook",
            "codes": upbit_symbols,
            "is_only_snapshot": false,
            "is_only_realtime": true
        });
        
        let format_obj = json!({"format": "DEFAULT"});
        
        json!([ticket_obj, type_obj, format_obj]).to_string()
    }

    pub fn to_upbit_symbol(&self, symbol: &str) -> String {
        // Convert standard symbol format to Upbit format
        // BTCUSDT -> KRW-BTC (assuming KRW base for Korean exchange)
        // For now, we'll assume KRW pairs, but this can be extended
        match symbol {
            "BTCUSDT" => "KRW-BTC".to_string(),
            "ETHUSDT" => "KRW-ETH".to_string(),
            "ADAUSDT" => "KRW-ADA".to_string(),
            "XRPUSDT" => "KRW-XRP".to_string(),
            "USDTUSDT" => "KRW-USDT".to_string(), // KRW-USDT 用于价格对齐
            _ => {
                // If it's already in Upbit format, use as-is
                if symbol.contains('-') {
                    symbol.to_uppercase()
                } else {
                    // Try to convert from standard format
                    if symbol.ends_with("USDT") {
                        let base = &symbol[..symbol.len() - 4];
                        format!("KRW-{}", base)
                    } else {
                        format!("KRW-{}", symbol)
                    }
                }
            }
        }
    }

    pub fn from_upbit_symbol(&self, upbit_symbol: &str) -> String {
        // Convert Upbit format back to standard format
        // KRW-BTC -> BTCUSDT
        // KRW-USDT -> USDTUSDT (特殊处理用于价格对齐)
        if let Some((base, crypto)) = upbit_symbol.split_once('-') {
            if base == "KRW" {
                match crypto {
                    "USDT" => "USDTUSDT".to_string(), // KRW-USDT -> USDTUSDT
                    _ => format!("{}USDT", crypto),    // KRW-BTC -> BTCUSDT
                }
            } else {
                upbit_symbol.to_string()
            }
        } else {
            upbit_symbol.to_string()
        }
    }
}

#[async_trait]
impl ExchangeConnector for UpbitConnector {
    fn name(&self) -> &str {
        &self.name
    }

    async fn connect(&mut self, symbols: Vec<String>) -> Result<()> {
        info!("Connecting to Upbit WebSocket");
        self.subscribed_symbols = symbols;
        self.connected = true;
        info!("Connected to Upbit");
        Ok(())
    }

    async fn subscribe(&mut self, symbols: Vec<String>) -> Result<()> {
        self.subscribed_symbols = symbols;
        info!("Subscribed to {} symbols on Upbit", self.subscribed_symbols.len());
        Ok(())
    }

    async fn run(&mut self, sender: mpsc::UnboundedSender<ExchangeEvent>) -> Result<()> {
        loop {
            match self.run_connection(&sender).await {
                Ok(_) => {
                    warn!("Upbit connection ended normally, reconnecting...");
                }
                Err(e) => {
                    error!("Upbit connection error: {}, reconnecting...", e);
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
        info!("Disconnected from Upbit");
        Ok(())
    }

    fn is_connected(&self) -> bool {
        self.connected
    }

    fn supported_symbols(&self) -> Vec<String> {
        // Common KRW pairs on Upbit
        vec![
            "BTCUSDT".to_string(),   // KRW-BTC
            "ETHUSDT".to_string(),   // KRW-ETH
            "XRPUSDT".to_string(),   // KRW-XRP
            "ADAUSDT".to_string(),   // KRW-ADA
            "DOTUSDT".to_string(),   // KRW-DOT
            "LINKUSDT".to_string(),  // KRW-LINK
            "USDTUSDT".to_string(),  // KRW-USDT (用于价格对齐)
        ]
    }

    fn normalize_symbol(&self, symbol: &str) -> String {
        symbol.to_uppercase()
    }

    fn parse_market_data(&self, raw_data: &str) -> Result<StandardizedMarketData> {
        let data: Value = serde_json::from_str(raw_data)?;
        let local_ts = current_timestamp_ms();
        let original_ts = extract_original_timestamp(raw_data, &self.name);
        
        // Upbit orderbook format
        if data.get("type").and_then(|v| v.as_str()) == Some("orderbook") {
            let code = data["code"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing code field"))?;
            
            // Get orderbook units (price levels)
            let orderbook_units = data["orderbook_units"].as_array()
                .ok_or_else(|| crate::error::Error::generic("Missing orderbook_units"))?;
            
            if let Some(best_level) = orderbook_units.first() {
                // Best bid and ask from first level
                let bid_price = best_level["bid_price"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing bid_price"))?;
                let ask_price = best_level["ask_price"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing ask_price"))?;
                let bid_size = best_level["bid_size"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing bid_size"))?;
                let ask_size = best_level["ask_size"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing ask_size"))?;

                // Convert symbol back to standard format
                let standard_symbol = self.from_upbit_symbol(code);

                Ok(StandardizedMarketData {
                    exchange: self.name.clone(),
                    symbol: standard_symbol,
                    original_symbol: code.to_string(),
                    original_timestamp: original_ts,
                    local_timestamp: local_ts,
                    ask_price_0: ask_price,
                    ask_volume_0: ask_size,
                    bid_price_0: bid_price,
                    bid_volume_0: bid_size,
                    raw_data: raw_data.to_string(),
                })
            } else {
                Err(crate::error::Error::generic("Empty orderbook"))
            }
        } else {
            Err(crate::error::Error::generic("Not an orderbook message"))
        }
    }

    fn parse_book_ticker(&self, raw_data: &str) -> Result<BookTicker> {
        let data: Value = serde_json::from_str(raw_data)?;
        
        // Upbit orderbook format
        if data.get("type").and_then(|v| v.as_str()) == Some("orderbook") {
            let code = data["code"].as_str()
                .ok_or_else(|| crate::error::Error::generic("Missing code field"))?;
            
            // Get orderbook units (price levels)
            let orderbook_units = data["orderbook_units"].as_array()
                .ok_or_else(|| crate::error::Error::generic("Missing orderbook_units"))?;
            
            if let Some(best_level) = orderbook_units.first() {
                // Best bid and ask from first level
                let bid_price = best_level["bid_price"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing bid_price"))?;
                let ask_price = best_level["ask_price"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing ask_price"))?;
                let bid_size = best_level["bid_size"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing bid_size"))?;
                let ask_size = best_level["ask_size"].as_f64()
                    .ok_or_else(|| crate::error::Error::generic("Missing ask_size"))?;

                // Convert symbol back to standard format
                let standard_symbol = self.from_upbit_symbol(code);

                Ok(BookTicker {
                    symbol: standard_symbol,
                    exchange: self.name.clone(),
                    bid_price: bid_price.to_string(),
                    bid_qty: bid_size.to_string(),
                    ask_price: ask_price.to_string(),
                    ask_qty: ask_size.to_string(),
                    timestamp: Utc::now(),
                    raw_data: raw_data.to_string(),
                })
            } else {
                Err(crate::error::Error::generic("Empty orderbook"))
            }
        } else {
            Err(crate::error::Error::generic("Not an orderbook message"))
        }
    }
}

impl UpbitConnector {
    async fn run_connection(&mut self, sender: &mpsc::UnboundedSender<ExchangeEvent>) -> Result<()> {
        let url = Url::parse(&self.ws_url)?;
        let (ws_stream, _) = connect_async(url).await?;
        let (mut write, mut read) = ws_stream.split();

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Connected));

        // Subscribe to symbols
        if !self.subscribed_symbols.is_empty() {
            let subscribe_msg = self.create_subscribe_message(&self.subscribed_symbols);
            write.send(Message::Text(subscribe_msg)).await?;
            info!("Sent Upbit subscription for {} symbols", self.subscribed_symbols.len());
        }

        while let Some(msg) = read.next().await {
            match msg? {
                Message::Text(text) => {
                    debug!("Received from Upbit: {}", text);
                    
                    // 尝试解析为统一市场数据格式
                    if let Ok(market_data) = self.parse_market_data(&text) {
                        trace!("Parsed Upbit market data: {} - {}@{}", 
                              market_data.symbol, market_data.bid_price_0, market_data.ask_price_0);
                        let _ = sender.send(ExchangeEvent::MarketData(market_data));
                    } else {
                        // 详细记录解析失败的消息类型
                        if let Ok(data) = serde_json::from_str::<Value>(&text) {
                            if let Some(msg_type) = data.get("type") {
                                debug!("Upbit received unsupported message type: {}, sample: {}", msg_type, 
                                      if text.len() > 200 { &text[..200] } else { &text });
                            } else {
                                debug!("Upbit received message without type field: {}", 
                                      if text.len() > 200 { &text[..200] } else { &text });
                            }
                        } else {
                            debug!("Upbit received non-JSON message: {}", 
                                  if text.len() > 200 { &text[..200] } else { &text });
                        }
                        
                        // 检查是否是错误消息
                        if let Ok(error_data) = serde_json::from_str::<Value>(&text) {
                            if let Some(error_name) = error_data.get("name") {
                                error!("Upbit error: {:?}", error_data);
                                let _ = sender.send(ExchangeEvent::Error(
                                    format!("Upbit error: {}", error_name)
                                ));
                            } else if error_data.get("type").is_some() {
                                // 其他类型的消息（可能是ping, 连接确认等）
                                debug!("Upbit message type: {:?}", error_data.get("type"));
                            } else {
                                debug!("Unknown Upbit message format: {}", text);
                            }
                        } else {
                            debug!("Non-JSON message from Upbit: {}", text);
                        }
                    }
                }
                Message::Binary(data) => {
                    // Upbit 发送二进制数据，可能是压缩的或者是纯文本
                    debug!("收到来自Upbit的二进制数据: {} 字节", data.len());
                    
                    // 尝试解压缩/解析数据
                    match Self::decompress_data(&data) {
                        Ok(text) => {
                            debug!("成功解析Upbit数据: {}", text);
                            
                            // 尝试解析为market data
                            if let Ok(market_data) = self.parse_market_data(&text) {
                                trace!("Successfully parsed Upbit market data: {} - {}@{}", 
                                      market_data.symbol, market_data.bid_price_0, market_data.ask_price_0);
                                let _ = sender.send(ExchangeEvent::MarketData(market_data));
                            } else {
                                // 尝试解析为book ticker (deprecated but might still be used)
                                if let Ok(book_ticker) = self.parse_book_ticker(&text) {
                                    debug!("解析成功 - Upbit ticker: {} - {}@{}", 
                                          book_ticker.symbol, book_ticker.bid_price, book_ticker.ask_price);
                                    let _ = sender.send(ExchangeEvent::BookTicker(book_ticker));
                                } else {
                                    debug!("Upbit message is not orderbook data: {}", text);
                                    
                                    // 检查是否是其他类型的消息
                                    if let Ok(data) = serde_json::from_str::<Value>(&text) {
                                        if let Some(msg_type) = data.get("type") {
                                            debug!("Upbit message type: {}", msg_type);
                                        }
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            warn!("无法解析Upbit二进制数据: {}", e);
                            
                            // 尝试将原始二进制数据转换为字符串（可能不需要解压缩）
                            if let Ok(raw_text) = String::from_utf8(data.clone()) {
                                debug!("二进制数据实际上是原始文本: {}", raw_text);
                                
                                if let Ok(market_data) = self.parse_market_data(&raw_text) {
                                    trace!("Successfully parsed Upbit market data from raw binary: {} - {}@{}", 
                                          market_data.symbol, market_data.bid_price_0, market_data.ask_price_0);
                                    let _ = sender.send(ExchangeEvent::MarketData(market_data));
                                } else if let Ok(book_ticker) = self.parse_book_ticker(&raw_text) {
                                    debug!("解析成功 - Upbit ticker (原始): {} - {}@{}", 
                                          book_ticker.symbol, book_ticker.bid_price, book_ticker.ask_price);
                                    let _ = sender.send(ExchangeEvent::BookTicker(book_ticker));
                                }
                            }
                        }
                    }
                }
                Message::Ping(ping) => {
                    write.send(Message::Pong(ping)).await?;
                    debug!("Responded to Upbit ping");
                }
                Message::Close(_) => {
                    info!("Upbit WebSocket closed by server");
                    break;
                }
                _ => {}
            }
        }

        let _ = sender.send(ExchangeEvent::ConnectionStatus(ConnectionStatus::Disconnected));
        Ok(())
    }
}