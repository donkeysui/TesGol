use serde::{Deserialize, Serialize};
use crate::error::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub exchanges: Vec<ExchangeConfig>,
    pub symbols: Vec<String>,
    pub storage: StorageConfig,
    pub monitoring: MonitoringConfig,
    pub lark: Option<LarkConfig>,
    pub production: Option<ProductionConfig>,  // 新增生产级配置
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeConfig {
    pub name: String,
    pub enabled: bool,
    pub websocket_url: String,
    pub reconnect_interval_secs: u64,
    pub max_reconnect_attempts: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StorageConfig {
    pub data_dir: String,
    pub compression_block_size: usize,
    pub wal_sync_interval_ms: u64,
    pub resample_interval_ms: Option<u64>,
    pub raw_data_enabled: bool,
    pub resample_data_enabled: bool,
    // 新增生产级配置
    pub output_dir: String,                    // 输出目录
    pub file_flush_interval_secs: u64,         // 文件刷新间隔
    pub expected_data_interval_ms: i64,        // 期望数据间隔
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonitoringConfig {
    pub health_check_interval_secs: u64,
    pub data_gap_threshold_secs: u64,
    pub watchdog_enabled: bool,
    pub max_restart_attempts: u32,
    // 新增生产级监控配置
    pub stats_output_interval_secs: u64,       // 统计输出间隔
    pub log_resample_every_n: u32,             // 每N个重采样数据显示日志
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProductionConfig {
    pub resample_interval_ms: i64,             // 重采样间隔
    pub exchange_symbols: Vec<ExchangeSymbolConfig>,  // 每个交易所的交易对配置
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeSymbolConfig {
    pub exchange: String,
    pub symbols: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LarkConfig {
    pub webhook_url: String,
    pub mention_users: Vec<String>,
}

impl Config {
    pub fn load() -> Result<Self> {
        // 支持通过环境变量指定配置文件
        let config_file = std::env::var("CRYPTO_COLLECTOR_CONFIG_FILE")
            .unwrap_or_else(|_| "config.toml".to_string());
            
        // 如果配置文件不存在，返回错误
        if !std::path::Path::new(&config_file).exists() {
            return Err(crate::error::Error::generic(
                format!("Configuration file not found: {}", config_file)
            ));
        }
            
        let settings = config::Config::builder()
            .add_source(config::File::with_name(&config_file.replace(".toml", "")))
            .add_source(config::Environment::with_prefix("CRYPTO_COLLECTOR"))
            .build()?;

        let config: Config = settings.try_deserialize()?;
        Ok(config)
    }

    pub fn default() -> Self {
        Self {
            exchanges: vec![
                ExchangeConfig {
                    name: "binance".to_string(),
                    enabled: true,
                    websocket_url: "wss://stream.binance.com:9443/ws".to_string(),
                    reconnect_interval_secs: 5,
                    max_reconnect_attempts: 10,
                },
            ],
            symbols: vec![
                "BTCUSDT".to_string(),
                "ETHUSDT".to_string(),
            ],
            storage: StorageConfig {
                data_dir: "./data".to_string(),
                compression_block_size: 64 * 1024, // 64KB
                wal_sync_interval_ms: 1000,
                resample_interval_ms: Some(1000), // 1 second
                raw_data_enabled: true,
                resample_data_enabled: true,
                // 生产级默认配置
                output_dir: "./production_output".to_string(),
                file_flush_interval_secs: 5,
                expected_data_interval_ms: 100,
            },
            monitoring: MonitoringConfig {
                health_check_interval_secs: 300, // 5 minutes
                data_gap_threshold_secs: 30,
                watchdog_enabled: true,
                max_restart_attempts: 5,
                // 生产级监控默认配置
                stats_output_interval_secs: 120,  // 2分钟
                log_resample_every_n: 10,         // 每10个重采样显示日志
            },
            lark: None,
            production: Some(ProductionConfig {
                resample_interval_ms: 250,  // 250ms重采样
                exchange_symbols: vec![
                    ExchangeSymbolConfig {
                        exchange: "upbit".to_string(),
                        symbols: vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()],
                    },
                    ExchangeSymbolConfig {
                        exchange: "binance".to_string(),
                        symbols: vec!["BTCUSDT".to_string()],
                    },
                ],
            }),
        }
    }

    pub fn save_default() -> Result<()> {
        let config = Self::default();
        let toml_string = toml::to_string_pretty(&config)?;
        std::fs::write("config.toml", toml_string)?;
        Ok(())
    }
}