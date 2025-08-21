use std::path::{Path, PathBuf};
use tokio::fs::{File, OpenOptions};
use tokio::io::AsyncWriteExt;
use lz4_flex::{compress_prepend_size, decompress_size_prepended};
use crc32fast::Hasher;
use serde::{Serialize, Deserialize};
use chrono::{DateTime, Utc};

use crate::error::{Result, Error};

pub mod wal;
pub mod compressor;

pub use wal::WalWriter;
pub use compressor::LZ4Compressor;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DataBlock {
    pub uncompressed_size: u32,
    pub compressed_size: u32,
    pub crc32: u32,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileHeader {
    pub version: u32,
    pub created_at: DateTime<Utc>,
    pub block_count: u32,
    pub exchange: String,
    pub symbol: String,
}

impl FileHeader {
    pub fn new(exchange: String, symbol: String) -> Self {
        Self {
            version: 1,
            created_at: Utc::now(),
            block_count: 0,
            exchange,
            symbol,
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        let json = serde_json::to_string(self)?;
        let mut bytes = json.into_bytes();
        
        // 添加8字节的长度前缀
        let len = bytes.len() as u64;
        let mut result = len.to_le_bytes().to_vec();
        result.append(&mut bytes);
        
        Ok(result)
    }

    pub fn from_bytes(data: &[u8]) -> Result<(Self, usize)> {
        if data.len() < 8 {
            return Err(Error::data_corruption("Header too short"));
        }

        let len = u64::from_le_bytes([
            data[0], data[1], data[2], data[3],
            data[4], data[5], data[6], data[7],
        ]) as usize;

        if data.len() < 8 + len {
            return Err(Error::data_corruption("Header length mismatch"));
        }

        let json_data = &data[8..8 + len];
        let header: FileHeader = serde_json::from_slice(json_data)?;
        
        Ok((header, 8 + len))
    }
}

impl DataBlock {
    pub fn new(data: Vec<u8>) -> Result<Self> {
        let uncompressed_size = data.len() as u32;
        
        // 压缩数据
        let compressed_data = compress_prepend_size(&data);
        let compressed_size = compressed_data.len() as u32;
        
        // 计算CRC32
        let mut hasher = Hasher::new();
        hasher.update(&data);
        let crc32 = hasher.finalize();
        
        Ok(Self {
            uncompressed_size,
            compressed_size,
            crc32,
            data: compressed_data,
        })
    }

    pub fn decompress(&self) -> Result<Vec<u8>> {
        let decompressed = decompress_size_prepended(&self.data)
            .map_err(|e| Error::compression(format!("Decompression failed: {}", e)))?;
        
        // 验证CRC32
        let mut hasher = Hasher::new();
        hasher.update(&decompressed);
        let calculated_crc = hasher.finalize();
        
        if calculated_crc != self.crc32 {
            return Err(Error::data_corruption(
                format!("CRC32 mismatch: expected {}, got {}", self.crc32, calculated_crc)
            ));
        }
        
        Ok(decompressed)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&self.uncompressed_size.to_le_bytes());
        bytes.extend_from_slice(&self.compressed_size.to_le_bytes());
        bytes.extend_from_slice(&self.crc32.to_le_bytes());
        bytes.extend_from_slice(&self.data);
        bytes
    }

    pub fn from_bytes(data: &[u8]) -> Result<(Self, usize)> {
        if data.len() < 12 {
            return Err(Error::data_corruption("Block header too short"));
        }

        let uncompressed_size = u32::from_le_bytes([data[0], data[1], data[2], data[3]]);
        let compressed_size = u32::from_le_bytes([data[4], data[5], data[6], data[7]]);
        let crc32 = u32::from_le_bytes([data[8], data[9], data[10], data[11]]);

        let data_start = 12;
        let data_end = data_start + compressed_size as usize;

        if data.len() < data_end {
            return Err(Error::data_corruption("Block data incomplete"));
        }

        let block_data = data[data_start..data_end].to_vec();

        let block = Self {
            uncompressed_size,
            compressed_size,
            crc32,
            data: block_data,
        };

        Ok((block, data_end))
    }
}

pub struct StorageManager {
    data_dir: PathBuf,
    current_files: std::collections::HashMap<String, File>,
}

impl StorageManager {
    pub fn new<P: AsRef<Path>>(data_dir: P) -> Self {
        Self {
            data_dir: data_dir.as_ref().to_path_buf(),
            current_files: std::collections::HashMap::new(),
        }
    }

    pub async fn ensure_directory(&self, exchange: &str, symbol: &str, date: &str) -> Result<PathBuf> {
        let dir_path = self.data_dir
            .join(date)
            .join(exchange)
            .join(symbol);
        
        tokio::fs::create_dir_all(&dir_path).await?;
        Ok(dir_path)
    }

    pub fn get_file_path(&self, exchange: &str, symbol: &str, date: &str, hour: u32) -> PathBuf {
        self.data_dir
            .join(date)
            .join(exchange)
            .join(symbol)
            .join(format!("{:02}.lz4", hour))
    }

    pub async fn append_block(&mut self, 
                             exchange: &str, 
                             symbol: &str, 
                             date: &str, 
                             hour: u32, 
                             block: DataBlock) -> Result<()> {
        let file_path = self.get_file_path(exchange, symbol, date, hour);
        let file_key = format!("{}:{}:{}:{}", exchange, symbol, date, hour);

        // 确保目录存在
        if let Some(parent) = file_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }

        // 获取或创建文件句柄
        if !self.current_files.contains_key(&file_key) {
            let file = if file_path.exists() {
                OpenOptions::new()
                    .write(true)
                    .append(true)
                    .open(&file_path)
                    .await?
            } else {
                // 新文件，先写入文件头
                let mut file = OpenOptions::new()
                    .write(true)
                    .create(true)
                    .open(&file_path)
                    .await?;
                
                let header = FileHeader::new(exchange.to_string(), symbol.to_string());
                let header_bytes = header.to_bytes()?;
                file.write_all(&header_bytes).await?;
                
                file
            };
            
            self.current_files.insert(file_key.clone(), file);
        }

        // 写入数据块
        if let Some(file) = self.current_files.get_mut(&file_key) {
            let block_bytes = block.to_bytes();
            file.write_all(&block_bytes).await?;
            file.sync_all().await?;
        }

        Ok(())
    }
}