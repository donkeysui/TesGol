use tokio::time::{interval, Duration};
use tokio::sync::mpsc;
use std::collections::HashMap;
use chrono::{DateTime, Utc};
use tracing::{info, warn, error};

use crate::error::Result;
use crate::exchanges::{self, ExchangeEvent, BookTicker, ConnectionStatus};
use crate::config::LarkConfig;

#[derive(Debug, Clone)]
pub struct SymbolStatus {
    pub last_update: DateTime<Utc>,
    pub message_count: u64,
    pub connected: bool,
}

pub struct Monitor {
    symbol_status: HashMap<String, SymbolStatus>,
    lark_config: Option<LarkConfig>,
    data_gap_threshold: Duration,
    last_health_check: DateTime<Utc>,
    data_forwarder: Option<mpsc::UnboundedSender<ExchangeEvent>>,
}

impl Monitor {
    pub fn new(lark_config: Option<LarkConfig>, data_gap_threshold_secs: u64) -> Self {
        Self {
            symbol_status: HashMap::new(),
            lark_config,
            data_gap_threshold: Duration::from_secs(data_gap_threshold_secs),
            last_health_check: Utc::now(),
            data_forwarder: None,
        }
    }

    pub fn with_data_forwarder(mut self, data_forwarder: mpsc::UnboundedSender<ExchangeEvent>) -> Self {
        self.data_forwarder = Some(data_forwarder);
        self
    }

    pub async fn run(&mut self, mut receiver: mpsc::UnboundedReceiver<ExchangeEvent>) -> Result<()> {
        let mut health_check_interval = interval(Duration::from_secs(300)); // 5分钟

        loop {
            tokio::select! {
                Some(event) = receiver.recv() => {
                    self.handle_event(event).await;
                }
                _ = health_check_interval.tick() => {
                    self.perform_health_check().await;
                }
            }
        }
    }

    async fn handle_event(&mut self, event: ExchangeEvent) {
        // Forward data to data processor if configured
        if let Some(ref forwarder) = self.data_forwarder {
            if let Err(e) = forwarder.send(event.clone()) {
                error!("Failed to forward event to data processor: {}", e);
            }
        }

        match event {
            ExchangeEvent::MarketData(market_data) => {
                // 将StandardizedMarketData转换为BookTicker用于向后兼容
                #[allow(deprecated)]
                let book_ticker = exchanges::BookTicker {
                    symbol: market_data.symbol,
                    exchange: market_data.exchange,
                    bid_price: market_data.bid_price_0.to_string(),
                    bid_qty: market_data.bid_volume_0.to_string(),
                    ask_price: market_data.ask_price_0.to_string(),
                    ask_qty: market_data.ask_volume_0.to_string(),
                    timestamp: chrono::DateTime::from_timestamp_millis(market_data.local_timestamp)
                        .unwrap_or_else(chrono::Utc::now),
                    raw_data: market_data.raw_data,
                };
                self.update_symbol_status(&book_ticker);
            }
            #[allow(deprecated)]
            ExchangeEvent::BookTicker(book_ticker) => {
                self.update_symbol_status(&book_ticker);
            }
            ExchangeEvent::ConnectionStatus(status) => {
                self.handle_connection_status(status).await;
            }
            ExchangeEvent::Error(error) => {
                error!("Exchange error: {}", error);
                self.send_alert(&format!("Exchange error: {}", error)).await;
            }
        }
    }

    fn update_symbol_status(&mut self, book_ticker: &BookTicker) {
        let key = format!("{}:{}", book_ticker.exchange, book_ticker.symbol);
        
        let status = self.symbol_status.entry(key).or_insert(SymbolStatus {
            last_update: Utc::now(),
            message_count: 0,
            connected: true,
        });

        status.last_update = Utc::now();
        status.message_count += 1;
        status.connected = true;
    }

    async fn handle_connection_status(&mut self, status: ConnectionStatus) {
        match status {
            ConnectionStatus::Connected => {
                info!("Exchange connected");
            }
            ConnectionStatus::Disconnected => {
                warn!("Exchange disconnected");
                self.send_alert("Exchange disconnected").await;
            }
            ConnectionStatus::Reconnecting => {
                warn!("Exchange reconnecting");
            }
            ConnectionStatus::Failed(error) => {
                error!("Exchange connection failed: {}", error);
                self.send_alert(&format!("Exchange connection failed: {}", error)).await;
            }
        }
    }

    async fn perform_health_check(&mut self) {
        let now = Utc::now();
        let mut alerts = Vec::new();

        for (symbol_key, status) in &mut self.symbol_status {
            let time_since_last_update = now - status.last_update;
            
            if time_since_last_update.num_seconds() > self.data_gap_threshold.as_secs() as i64 {
                let alert = format!(
                    "Data gap detected for {}: {} seconds since last update",
                    symbol_key,
                    time_since_last_update.num_seconds()
                );
                alerts.push(alert);
                status.connected = false;
            }
        }

        for alert in alerts {
            warn!("{}", alert);
            self.send_alert(&alert).await;
        }

        info!("Health check completed. {} symbols monitored", self.symbol_status.len());
        self.last_health_check = now;
    }

    async fn send_alert(&self, message: &str) {
        if let Some(lark_config) = &self.lark_config {
            if let Err(e) = self.send_lark_message(lark_config, message).await {
                error!("Failed to send Lark alert: {}", e);
            }
        }
    }

    async fn send_lark_message(&self, config: &LarkConfig, message: &str) -> Result<()> {
        let client = reqwest::Client::new();
        
        let mentions = if config.mention_users.is_empty() {
            String::new()
        } else {
            format!(" <at user_id=\"{}\">{}</at>", 
                   config.mention_users.join("\"></at> <at user_id=\""), 
                   config.mention_users.join(" "))
        };

        let payload = serde_json::json!({
            "msg_type": "text",
            "content": {
                "text": format!("🚨 Crypto Collector Alert\n{}{}", message, mentions)
            }
        });

        let response = client
            .post(&config.webhook_url)
            .json(&payload)
            .send()
            .await?;

        if !response.status().is_success() {
            error!("Lark webhook returned error: {}", response.status());
        }

        Ok(())
    }

    pub fn get_status_summary(&self) -> HashMap<String, SymbolStatus> {
        self.symbol_status.clone()
    }
}