pub mod account;
pub mod execution;
pub mod market;
pub mod metadata;

pub use account::BinanceAccountClient;
pub use execution::{
    binance_execution_gateway, calibrate_binance_clock, BinanceOrderCodec, BinanceRestTransport,
};
pub use market::{
    BinanceBookSync, BinanceMarketDataConnector, BinanceSyncError, BinanceSyncOutcome,
};
pub use metadata::{fetch_binance_instrument_filters, parse_binance_exchange_info};

use perp_transport::TcpTuning;
use serde::{Deserialize, Serialize};

use crate::common::{AdapterError, ExecutionMode, VenueCredentials};

pub fn binance_credentials_from_env() -> Result<VenueCredentials, AdapterError> {
    VenueCredentials::from_env("BINANCE_API_KEY", "BINANCE_API_SECRET")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct BinanceAdapterConfig {
    pub rest_endpoint: String,
    pub public_ws_endpoint: String,
    pub market_ws_endpoint: String,
    pub depth_update_speed: String,
    pub snapshot_limit: u16,
    /// Smoke/recovery-only mode: subscribe the partial-book stream, where every
    /// websocket frame is a complete top-N snapshot. Production default remains
    /// the REST-synchronized incremental depth stream required for full depth.
    pub use_partial_book_snapshots: bool,
    pub partial_book_depth: u16,
    pub recv_window_ms: u64,
    pub reconnect_delay_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub execution_mode: ExecutionMode,
    pub tcp: TcpTuning,
}

impl Default for BinanceAdapterConfig {
    fn default() -> Self {
        Self {
            rest_endpoint: "https://fapi.binance.com".into(),
            public_ws_endpoint: "wss://fstream.binance.com/public/ws".into(),
            market_ws_endpoint: "wss://fstream.binance.com/market/ws".into(),
            depth_update_speed: "100ms".into(),
            snapshot_limit: 1000,
            use_partial_book_snapshots: false,
            partial_book_depth: 20,
            recv_window_ms: 5_000,
            reconnect_delay_ms: 250,
            heartbeat_timeout_ms: 1_000,
            execution_mode: ExecutionMode::DryRun,
            tcp: TcpTuning::default(),
        }
    }
}

pub const BINANCE_VENUE: &str = "binance-usdm";
