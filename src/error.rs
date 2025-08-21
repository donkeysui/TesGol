use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Error, Debug)]
pub enum Error {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("WebSocket error: {0}")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),

    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),

    #[error("Configuration error: {0}")]
    Config(#[from] config::ConfigError),

    #[error("URL parse error: {0}")]
    UrlParse(#[from] url::ParseError),

    #[error("TOML serialization error: {0}")]
    TomlSer(#[from] toml::ser::Error),

    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("Compression error: {message}")]
    Compression { message: String },

    #[error("Data corruption detected: {message}")]
    DataCorruption { message: String },

    #[error("Exchange connection error: {exchange} - {message}")]
    ExchangeConnection { exchange: String, message: String },

    #[error("WAL error: {message}")]
    WalError { message: String },

    #[error("Symbol not supported: {symbol}")]
    UnsupportedSymbol { symbol: String },

    #[error("Generic error: {message}")]
    Generic { message: String },
}

impl Error {
    pub fn compression(message: impl Into<String>) -> Self {
        Self::Compression {
            message: message.into(),
        }
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::DataCorruption {
            message: message.into(),
        }
    }

    pub fn exchange_connection(exchange: impl Into<String>, message: impl Into<String>) -> Self {
        Self::ExchangeConnection {
            exchange: exchange.into(),
            message: message.into(),
        }
    }

    pub fn wal_error(message: impl Into<String>) -> Self {
        Self::WalError {
            message: message.into(),
        }
    }

    pub fn unsupported_symbol(symbol: impl Into<String>) -> Self {
        Self::UnsupportedSymbol {
            symbol: symbol.into(),
        }
    }

    pub fn generic(message: impl Into<String>) -> Self {
        Self::Generic {
            message: message.into(),
        }
    }
}