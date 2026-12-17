use perp_adapters::binance::{BinanceAdapterConfig, BinanceMarketDataConnector, BINANCE_VENUE};
use perp_adapters::bybit::{BybitAdapterConfig, BybitMarketDataConnector, BYBIT_VENUE};
use perp_adapters::{build_execution_clients, ExecutionClients, ExecutionMode};
use perp_core::Instrument;
use perp_execution::AtomicExecutionConfig;
use perp_market_data::{FrameArena, MarketDataConnector, MarketDataEvent, OrderBookAssembler};
use perp_risk::MarginGuardConfig;
use perp_runtime::{CoreAffinityManager, RuntimeAffinityConfig};
use perp_transport::TcpTuning;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct EngineConfig {
    pub execution: AtomicExecutionConfig,
    pub margin_guard: MarginGuardConfig,
    pub affinity: RuntimeAffinityConfig,
    pub tcp: TcpTuning,
    pub binance: BinanceAdapterConfig,
    pub bybit: BybitAdapterConfig,
    pub binance_symbols: Vec<String>,
    pub bybit_symbols: Vec<String>,
    pub market_data_channel_capacity: usize,
    pub ingress_frame_count: usize,
    pub ingress_frame_len: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            execution: AtomicExecutionConfig::default(),
            margin_guard: MarginGuardConfig::default(),
            affinity: RuntimeAffinityConfig::default(),
            tcp: TcpTuning::default(),
            binance: BinanceAdapterConfig::default(),
            bybit: BybitAdapterConfig::default(),
            binance_symbols: Vec::new(),
            bybit_symbols: Vec::new(),
            market_data_channel_capacity: 4096,
            ingress_frame_count: 128,
            ingress_frame_len: 64 * 1024,
        }
    }
}

impl EngineConfig {
    pub fn from_toml_str(input: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(input)
    }

    pub fn load(path: &std::path::Path) -> Result<Self, EngineConfigError> {
        let input = std::fs::read_to_string(path).map_err(EngineConfigError::Io)?;
        Self::from_toml_str(&input).map_err(EngineConfigError::Toml)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum EngineConfigError {
    #[error("failed to read engine config: {0}")]
    Io(std::io::Error),
    #[error("failed to parse engine config: {0}")]
    Toml(toml::de::Error),
}

pub struct Engine {
    books: OrderBookAssembler,
    market_data_tx: mpsc::Sender<MarketDataEvent>,
    ingress_frames: FrameArena,
    execution_clients: Option<ExecutionClients>,
}

impl Engine {
    pub fn new(config: EngineConfig) -> (Self, mpsc::Receiver<MarketDataEvent>) {
        let (market_data_tx, market_data_rx) = mpsc::channel(config.market_data_channel_capacity);
        (
            Self {
                books: OrderBookAssembler::new(),
                market_data_tx,
                ingress_frames: FrameArena::new(
                    config.ingress_frame_count,
                    config.ingress_frame_len,
                ),
                execution_clients: None,
            },
            market_data_rx,
        )
    }

    pub fn ingress_frames(&mut self) -> &mut FrameArena {
        &mut self.ingress_frames
    }

    pub fn market_data_sender(&self) -> mpsc::Sender<MarketDataEvent> {
        self.market_data_tx.clone()
    }

    pub fn set_execution_clients(&mut self, clients: ExecutionClients) {
        self.execution_clients = Some(clients);
    }

    pub fn execution_clients(&self) -> Option<&ExecutionClients> {
        self.execution_clients.as_ref()
    }

    pub fn apply_market_data(&mut self, event: &MarketDataEvent) {
        if let MarketDataEvent::Disconnected {
            venue,
            reason,
            timestamp_ms,
        } = event
        {
            tracing::warn!(venue = %venue, reason = %reason, timestamp_ms, "venue market data disconnected; adapter is resynchronizing");
        }
        if let Err(err) = self.books.apply(event) {
            tracing::warn!(error = %err, "market data event rejected");
        }
    }
}

fn forward_market_data(
    mut adapter_rx: mpsc::Receiver<MarketDataEvent>,
    engine_tx: mpsc::Sender<MarketDataEvent>,
) {
    tokio::spawn(async move {
        while let Some(event) = adapter_rx.recv().await {
            if engine_tx.send(event).await.is_err() {
                break;
            }
        }
    });
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let config = match std::env::var("PERP_ENGINE_CONFIG") {
        Ok(path) => EngineConfig::load(std::path::Path::new(&path)).expect("invalid engine config"),
        Err(_) => EngineConfig::default(),
    };
    CoreAffinityManager::new(config.affinity).expect("invalid CPU affinity configuration");

    let binance_config = config.binance.clone();
    let bybit_config = config.bybit.clone();
    let binance_symbols = config.binance_symbols.clone();
    let bybit_symbols = config.bybit_symbols.clone();
    let live_execution_enabled = config.binance.execution_mode == ExecutionMode::Live
        || config.bybit.execution_mode == ExecutionMode::Live;
    let (mut engine, mut market_data_rx) = Engine::new(config);

    match build_execution_clients(&binance_config, &bybit_config).await {
        Ok(clients) => engine.set_execution_clients(clients),
        Err(err) if live_execution_enabled => {
            panic!("live execution requested but client initialization failed: {err}")
        }
        Err(err) => tracing::warn!(error = %err, "execution clients disabled"),
    }

    if !binance_symbols.is_empty() {
        let connector = BinanceMarketDataConnector::new(binance_config);
        let instruments = binance_symbols
            .iter()
            .map(|symbol| Instrument::new(BINANCE_VENUE, symbol.clone()))
            .collect();
        match connector.subscribe_l2(instruments).await {
            Ok(rx) => forward_market_data(rx, engine.market_data_sender()),
            Err(err) => tracing::warn!(error = %err, "failed to start Binance market data"),
        }
    }
    if !bybit_symbols.is_empty() {
        let connector = BybitMarketDataConnector::new(bybit_config);
        let instruments = bybit_symbols
            .iter()
            .map(|symbol| Instrument::new(BYBIT_VENUE, symbol.clone()))
            .collect();
        match connector.subscribe_l2(instruments).await {
            Ok(rx) => forward_market_data(rx, engine.market_data_sender()),
            Err(err) => tracing::warn!(error = %err, "failed to start Bybit market data"),
        }
    }

    println!("perp-carry-engine started; venue adapters active");
    while let Some(event) = market_data_rx.recv().await {
        engine.apply_market_data(&event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_low_latency_startup_config() {
        let config = EngineConfig::from_toml_str(
            r#"
            market_data_channel_capacity = 8192
            ingress_frame_count = 64
            ingress_frame_len = 32768

            [execution]
            leg_timeout_ms = 50
            chase_slippage_bps = 10
            max_flatten_attempts = 2

            [margin_guard]
            warn_liquidation_buffer = "0.15"
            critical_liquidation_buffer = "0.08"
            adl_circuit_breaker_percentile = "0.90"

            [affinity]
            market_data_ingress_core = 2
            orderbook_builder_core = 3
            execution_core = 5

            [tcp]
            connect_timeout_ms = 1000
            tcp_nodelay = true
            recv_buffer_bytes = 4194304
            send_buffer_bytes = 1048576
            busy_poll_micros = 50
            "#,
        )
        .unwrap();

        assert_eq!(config.market_data_channel_capacity, 8192);
        assert_eq!(config.affinity.market_data_ingress_core, Some(2));
        assert_eq!(config.tcp.busy_poll_micros, Some(50));
        assert_eq!(config.execution.leg_timeout_ms, 50);
    }

    #[test]
    fn checked_in_example_config_is_valid() {
        let config =
            EngineConfig::from_toml_str(include_str!("../../../config/engine.example.toml"))
                .unwrap();
        assert_eq!(config.affinity.execution_core, Some(5));
        assert!(config.tcp.tcp_nodelay);
        assert_eq!(config.binance.execution_mode, ExecutionMode::DryRun);
        assert_eq!(config.bybit.execution_mode, ExecutionMode::DryRun);
        assert_eq!(config.binance_symbols, vec!["BTCUSDT"]);
        assert_eq!(config.bybit_symbols, vec!["BTCUSDT"]);
    }
}
