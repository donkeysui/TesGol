use std::collections::VecDeque;
use tokio::sync::mpsc;
use chrono::{Utc, Timelike};
use serde_json;

use crate::error::Result;
use crate::exchanges::BookTicker;
use super::{DataBlock, StorageManager};

pub struct LZ4Compressor {
    buffer: VecDeque<String>,
    buffer_size: usize,
    max_buffer_size: usize,
    storage: StorageManager,
}

impl LZ4Compressor {
    pub fn new(max_buffer_size: usize, storage: StorageManager) -> Self {
        Self {
            buffer: VecDeque::new(),
            buffer_size: 0,
            max_buffer_size,
            storage,
        }
    }

    pub async fn add_data(&mut self, book_ticker: &BookTicker) -> Result<()> {
        let json_line = format!("{}\n", serde_json::to_string(book_ticker)?);
        self.buffer_size += json_line.len();
        self.buffer.push_back(json_line);

        // 如果缓冲区大小超过阈值，压缩并写入
        if self.buffer_size >= self.max_buffer_size {
            self.flush(&book_ticker.exchange, &book_ticker.symbol).await?;
        }

        Ok(())
    }

    pub async fn flush(&mut self, exchange: &str, symbol: &str) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        // 合并所有数据
        let combined_data: String = self.buffer.iter().cloned().collect();
        let data_bytes = combined_data.into_bytes();

        // 创建压缩块
        let block = DataBlock::new(data_bytes)?;

        // 获取当前时间信息
        let now = Utc::now();
        let date = now.format("%Y-%m-%d").to_string();
        let hour = now.hour();

        // 写入存储
        self.storage.append_block(exchange, symbol, &date, hour, block).await?;

        // 清空缓冲区
        self.buffer.clear();
        self.buffer_size = 0;

        Ok(())
    }

    pub async fn force_flush_all(&mut self) -> Result<()> {
        // 这里需要跟踪当前所有的 exchange/symbol 组合
        // 为简化起见，我们先实现基础版本
        Ok(())
    }
}

pub struct CompressionWorker {
    compressor: LZ4Compressor,
    receiver: mpsc::UnboundedReceiver<BookTicker>,
}

impl CompressionWorker {
    pub fn new(
        max_buffer_size: usize,
        storage: StorageManager,
        receiver: mpsc::UnboundedReceiver<BookTicker>,
    ) -> Self {
        Self {
            compressor: LZ4Compressor::new(max_buffer_size, storage),
            receiver,
        }
    }

    pub async fn run(&mut self) -> Result<()> {
        let mut flush_interval = tokio::time::interval(tokio::time::Duration::from_secs(10));

        loop {
            tokio::select! {
                Some(book_ticker) = self.receiver.recv() => {
                    if let Err(e) = self.compressor.add_data(&book_ticker).await {
                        tracing::error!("Failed to add data to compressor: {}", e);
                    }
                }
                _ = flush_interval.tick() => {
                    if let Err(e) = self.compressor.force_flush_all().await {
                        tracing::error!("Failed to flush compressor: {}", e);
                    }
                }
            }
        }
    }
}