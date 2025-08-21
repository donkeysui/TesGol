use std::path::{Path, PathBuf};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, AsyncReadExt, AsyncSeekExt, SeekFrom};
use serde::{Serialize, Deserialize};
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::error::Result;
use crate::exchanges::BookTicker;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalEntry {
    pub id: String,
    pub timestamp: DateTime<Utc>,
    pub exchange: String,
    pub symbol: String,
    pub data: BookTicker,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalHeader {
    pub version: u32,
    pub created_at: DateTime<Utc>,
    pub entry_count: u32,
}

pub struct WalWriter {
    file: File,
    file_path: PathBuf,
    entry_count: u32,
    last_sync: DateTime<Utc>,
    sync_interval: tokio::time::Duration,
}

impl WalWriter {
    pub async fn new<P: AsRef<Path>>(
        file_path: P, 
        sync_interval_ms: u64
    ) -> Result<Self> {
        let file_path = file_path.as_ref().to_path_buf();
        
        // 确保目录存在
        if let Some(parent) = file_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        let mut file = if file_path.exists() {
            // 现有文件，追加模式
            OpenOptions::new()
                .write(true)
                .append(true)
                .read(true)
                .open(&file_path)
                .await?
        } else {
            // 新文件，创建并写入头部
            let mut file = OpenOptions::new()
                .write(true)
                .create(true)
                .read(true)
                .open(&file_path)
                .await?;
            
            let header = WalHeader {
                version: 1,
                created_at: Utc::now(),
                entry_count: 0,
            };
            
            let header_json = serde_json::to_string(&header)?;
            let header_bytes = header_json.as_bytes();
            let header_len = header_bytes.len() as u32;
            
            // 写入长度前缀和头部
            file.write_all(&header_len.to_le_bytes()).await?;
            file.write_all(header_bytes).await?;
            file.sync_all().await?;
            
            file
        };

        // 读取现有的条目数量
        let entry_count = Self::read_entry_count(&mut file).await?;

        Ok(Self {
            file,
            file_path,
            entry_count,
            last_sync: Utc::now(),
            sync_interval: tokio::time::Duration::from_millis(sync_interval_ms),
        })
    }

    async fn read_entry_count(file: &mut File) -> Result<u32> {
        file.seek(SeekFrom::Start(0)).await?;
        
        // 读取头部长度
        let mut len_bytes = [0u8; 4];
        if file.read_exact(&mut len_bytes).await.is_err() {
            return Ok(0); // 空文件
        }
        
        let header_len = u32::from_le_bytes(len_bytes) as usize;
        
        // 读取头部
        let mut header_bytes = vec![0u8; header_len];
        file.read_exact(&mut header_bytes).await?;
        
        let header: WalHeader = serde_json::from_slice(&header_bytes)
            .map_err(|e| crate::error::Error::generic(format!("Failed to parse WAL header: {}", e)))?;
        Ok(header.entry_count)
    }

    pub async fn write_entry(&mut self, book_ticker: &BookTicker) -> Result<()> {
        let entry = WalEntry {
            id: Uuid::new_v4().to_string(),
            timestamp: Utc::now(),
            exchange: book_ticker.exchange.clone(),
            symbol: book_ticker.symbol.clone(),
            data: book_ticker.clone(),
        };

        // 序列化条目
        let entry_json = serde_json::to_string(&entry)?;
        let entry_bytes = entry_json.as_bytes();
        let entry_len = entry_bytes.len() as u32;

        // 写入长度前缀和条目数据
        self.file.write_all(&entry_len.to_le_bytes()).await?;
        self.file.write_all(entry_bytes).await?;
        
        self.entry_count += 1;

        // 检查是否需要同步
        let now = Utc::now();
        if (now - self.last_sync).num_milliseconds() as u64 >= self.sync_interval.as_millis() as u64 {
            self.sync().await?;
        }

        Ok(())
    }

    pub async fn sync(&mut self) -> Result<()> {
        self.file.sync_all().await?;
        self.last_sync = Utc::now();
        Ok(())
    }

    pub async fn read_all_entries(&mut self) -> Result<Vec<WalEntry>> {
        self.file.seek(SeekFrom::Start(0)).await?;
        
        // 跳过头部
        let mut len_bytes = [0u8; 4];
        self.file.read_exact(&mut len_bytes).await?;
        let header_len = u32::from_le_bytes(len_bytes) as u64;
        self.file.seek(SeekFrom::Current(header_len as i64)).await?;

        let mut entries = Vec::new();
        
        // 读取所有条目
        loop {
            // 尝试读取条目长度
            let mut entry_len_bytes = [0u8; 4];
            match self.file.read_exact(&mut entry_len_bytes).await {
                Ok(_) => {
                    let entry_len = u32::from_le_bytes(entry_len_bytes) as usize;
                    
                    // 读取条目数据
                    let mut entry_bytes = vec![0u8; entry_len];
                    self.file.read_exact(&mut entry_bytes).await?;
                    
                    let entry: WalEntry = serde_json::from_slice(&entry_bytes)
                        .map_err(|e| crate::error::Error::generic(format!("Failed to parse WAL entry: {}", e)))?;
                    entries.push(entry);
                }
                Err(_) => break, // EOF
            }
        }

        Ok(entries)
    }

    pub async fn clear(&mut self) -> Result<()> {
        // 截断文件并重写头部
        self.file.set_len(0).await?;
        self.file.seek(SeekFrom::Start(0)).await?;
        
        let header = WalHeader {
            version: 1,
            created_at: Utc::now(),
            entry_count: 0,
        };
        
        let header_json = serde_json::to_string(&header)?;
        let header_bytes = header_json.as_bytes();
        let header_len = header_bytes.len() as u32;
        
        self.file.write_all(&header_len.to_le_bytes()).await?;
        self.file.write_all(header_bytes).await?;
        self.file.sync_all().await?;
        
        self.entry_count = 0;
        Ok(())
    }

    pub fn entry_count(&self) -> u32 {
        self.entry_count
    }

    pub fn file_path(&self) -> &Path {
        &self.file_path
    }
}

pub struct WalManager {
    data_dir: PathBuf,
    writers: std::collections::HashMap<String, WalWriter>,
    sync_interval_ms: u64,
}

impl WalManager {
    pub fn new<P: AsRef<Path>>(data_dir: P, sync_interval_ms: u64) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            writers: std::collections::HashMap::new(),
            sync_interval_ms,
        }
    }

    pub async fn get_writer(&mut self, exchange: &str, symbol: &str) -> Result<&mut WalWriter> {
        let key = format!("{}:{}", exchange, symbol);
        
        if !self.writers.contains_key(&key) {
            let wal_path = self.data_dir
                .join(exchange)
                .join(symbol)
                .join("current.wal");
            
            let writer = WalWriter::new(wal_path, self.sync_interval_ms).await?;
            self.writers.insert(key.clone(), writer);
        }

        Ok(self.writers.get_mut(&key).unwrap())
    }

    pub async fn write_entry(&mut self, book_ticker: &BookTicker) -> Result<()> {
        let writer = self.get_writer(&book_ticker.exchange, &book_ticker.symbol).await?;
        writer.write_entry(book_ticker).await
    }

    pub async fn sync_all(&mut self) -> Result<()> {
        for writer in self.writers.values_mut() {
            writer.sync().await?;
        }
        Ok(())
    }

    pub async fn recover_from_wal(&mut self, exchange: &str, symbol: &str) -> Result<Vec<WalEntry>> {
        let writer = self.get_writer(exchange, symbol).await?;
        writer.read_all_entries().await
    }

    pub async fn clear_wal(&mut self, exchange: &str, symbol: &str) -> Result<()> {
        let writer = self.get_writer(exchange, symbol).await?;
        writer.clear().await
    }
}