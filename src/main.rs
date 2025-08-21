use tracing::{info, error, warn};
use tokio::sync::mpsc;
use std::collections::HashMap;

mod storage;
mod exchanges;
mod config;
mod monitor;
mod error;

use config::Config;
use error::Result;
use exchanges::{ExchangeEvent, BookTicker, create_connector};
use storage::{StorageManager, compressor::CompressionWorker, wal::WalManager};
use monitor::Monitor;

#[tokio::main]
async fn main() -> Result<()> {
    // 初始化日志
    tracing_subscriber::fmt::init();
    
    info!("Starting crypto-collector");
    
    // 加载配置
    let config = match Config::load() {
        Ok(config) => config,
        Err(_) => {
            warn!("Config file not found, creating default config");
            Config::save_default()?;
            Config::default()
        }
    };

    info!("Loaded configuration: {} exchanges, {} symbols", 
          config.exchanges.len(), 
          config.symbols.len());

    // 创建数据目录
    tokio::fs::create_dir_all(&config.storage.data_dir).await?;

    // 初始化存储管理器
    let storage_manager = StorageManager::new(&config.storage.data_dir);
    
    // 初始化WAL管理器
    let mut wal_manager = WalManager::new(
        &config.storage.data_dir, 
        config.storage.wal_sync_interval_ms
    );

    // 创建通道
    let (exchange_tx, exchange_rx) = mpsc::unbounded_channel();
    let (storage_tx, storage_rx) = mpsc::unbounded_channel();
    
    // 创建数据处理通道 - 将exchange事件转换为存储数据
    let (data_processor_tx, data_processor_rx) = mpsc::unbounded_channel();
    
    // 启动监控器
    let monitor = Monitor::new(
        config.lark.clone(), 
        config.monitoring.data_gap_threshold_secs
    );

    // 启动压缩工作器
    let compression_worker = CompressionWorker::new(
        config.storage.compression_block_size,
        storage_manager,
        storage_rx,
    );

    // 启动所有组件
    let mut handles = Vec::new();

    // 启动监控器 - 配置数据转发
    let monitor_tx = exchange_tx.clone();
    let monitor = monitor.with_data_forwarder(data_processor_tx.clone());
    handles.push(tokio::spawn(async move {
        let mut monitor = monitor;
        if let Err(e) = monitor.run(exchange_rx).await {
            error!("Monitor error: {}", e);
        }
    }));

    // 启动数据处理器 - 处理来自监控器的数据并转发到存储
    let data_storage_tx = storage_tx.clone();
    let wal_manager_clone = WalManager::new(
        &config.storage.data_dir, 
        config.storage.wal_sync_interval_ms
    );
    handles.push(tokio::spawn(async move {
        if let Err(e) = create_data_processor(data_processor_rx, data_storage_tx, wal_manager_clone).await {
            error!("Data processor error: {}", e);
        }
    }));

    // 启动压缩工作器
    handles.push(tokio::spawn(async move {
        let mut worker = compression_worker;
        if let Err(e) = worker.run().await {
            error!("Compression worker error: {}", e);
        }
    }));

    // 启动每个交易所连接器
    for exchange_config in config.exchanges {
        if !exchange_config.enabled {
            continue;
        }

        let symbols = config.symbols.clone();
        let tx = exchange_tx.clone();
        let exchange_name = exchange_config.name.clone();

        handles.push(tokio::spawn(async move {
            let mut connector = match create_connector(&exchange_name) {
                Ok(connector) => connector,
                Err(e) => {
                    error!("Failed to create connector for {}: {}", exchange_name, e);
                    return;
                }
            };

            // 连接并运行
            if let Err(e) = connector.connect(symbols).await {
                error!("Failed to connect to {}: {}", exchange_name, e);
                return;
            }

            if let Err(e) = connector.run(tx).await {
                error!("Exchange {} run error: {}", exchange_name, e);
            }
        }));
    }

    // WAL恢复和同步任务
    handles.push(tokio::spawn(async move {
        let mut interval = tokio::time::interval(
            tokio::time::Duration::from_millis(config.storage.wal_sync_interval_ms)
        );
        
        loop {
            interval.tick().await;
            if let Err(e) = wal_manager.sync_all().await {
                error!("WAL sync error: {}", e);
            }
        }
    }));

    // 等待所有任务
    info!("Crypto collector started successfully");
    
    // 处理优雅关闭
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Received Ctrl+C, shutting down...");
        }
        result = futures_util::future::try_join_all(handles) => {
            match result {
                Ok(_) => info!("All tasks completed"),
                Err(e) => error!("Task error: {}", e),
            }
        }
    }

    info!("Crypto collector stopped");
    Ok(())
}

// 辅助函数：创建数据处理器
async fn create_data_processor(
    mut exchange_rx: mpsc::UnboundedReceiver<ExchangeEvent>,
    storage_tx: mpsc::UnboundedSender<BookTicker>,
    mut wal_manager: WalManager,
) -> Result<()> {
    while let Some(event) = exchange_rx.recv().await {
        match event {
            ExchangeEvent::MarketData(market_data) => {
                // 将StandardizedMarketData转换为BookTicker用于向后兼容
                #[allow(deprecated)]
                let book_ticker = BookTicker {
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

                // 写入WAL
                if let Err(e) = wal_manager.write_entry(&book_ticker).await {
                    error!("Failed to write to WAL: {}", e);
                    continue;
                }

                // 发送到压缩器
                if let Err(e) = storage_tx.send(book_ticker) {
                    error!("Failed to send to storage: {}", e);
                }
            }
            #[allow(deprecated)]
            ExchangeEvent::BookTicker(book_ticker) => {
                // 向后兼容：直接处理BookTicker
                // 写入WAL
                if let Err(e) = wal_manager.write_entry(&book_ticker).await {
                    error!("Failed to write to WAL: {}", e);
                    continue;
                }

                // 发送到压缩器
                if let Err(e) = storage_tx.send(book_ticker) {
                    error!("Failed to send to storage: {}", e);
                }
            }
            _ => {
                // 其他事件类型由监控器处理
            }
        }
    }
    
    Ok(())
}