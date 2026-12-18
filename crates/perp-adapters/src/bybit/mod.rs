pub mod account;
pub mod execution;
pub mod market;
pub mod metadata;

pub use account::BybitAccountClient;
pub use execution::{
    bybit_execution_gateway, calibrate_bybit_clock, sign_bybit_payload, BybitOrderCodec,
    BybitRestTransport,
};
pub use market::{
    decode_bybit_orderbook_simd, BybitBookSync, BybitMarketDataConnector, BybitOrderBookMessage,
};
pub use metadata::{fetch_bybit_instrument_filters, parse_bybit_instruments_info};

use perp_transport::TcpTuning;
use serde::{Deserialize, Serialize};

use crate::common::{AdapterError, ExecutionMode, VenueCredentials};

pub fn bybit_credentials_from_env() -> Result<VenueCredentials, AdapterError> {
    VenueCredentials::from_env("BYBIT_API_KEY", "BYBIT_API_SECRET")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct BybitAdapterConfig {
    pub rest_endpoint: String,
    pub public_ws_endpoint: String,
    pub category: String,
    pub orderbook_depth: u16,
    pub recv_window_ms: u64,
    pub reconnect_delay_ms: u64,
    pub heartbeat_timeout_ms: u64,
    pub execution_mode: ExecutionMode,
    pub tcp: TcpTuning,
}

impl Default for BybitAdapterConfig {
    fn default() -> Self {
        Self {
            rest_endpoint: "https://api.bybit.com".into(),
            public_ws_endpoint: "wss://stream.bybit.com/v5/public/linear".into(),
            category: "linear".into(),
            orderbook_depth: 50,
            recv_window_ms: 5_000,
            reconnect_delay_ms: 250,
            heartbeat_timeout_ms: 1_000,
            execution_mode: ExecutionMode::DryRun,
            tcp: TcpTuning::default(),
        }
    }
}

pub const BYBIT_VENUE: &str = "bybit-linear";
