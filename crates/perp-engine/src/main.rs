use perp_execution::AtomicExecutionConfig;
use perp_market_data::{FrameArena, MarketDataEvent, OrderBookAssembler};
use perp_risk::MarginGuardConfig;
use perp_runtime::{CoreAffinityManager, RuntimeAffinityConfig};
use perp_transport::TcpTuning;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct EngineConfig {
    pub execution: AtomicExecutionConfig,
    pub margin_guard: MarginGuardConfig,
    pub affinity: RuntimeAffinityConfig,
    pub tcp: TcpTuning,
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

    pub fn apply_market_data(&mut self, event: &MarketDataEvent) {
        if let Err(err) = self.books.apply(event) {
            tracing::warn!(error = %err, "market data event rejected");
        }
    }
}

#[tokio::main]
async fn main() {
    let config = match std::env::var("PERP_ENGINE_CONFIG") {
        Ok(path) => EngineConfig::load(std::path::Path::new(&path)).expect("invalid engine config"),
        Err(_) => EngineConfig::default(),
    };
    CoreAffinityManager::new(config.affinity).expect("invalid CPU affinity configuration");
    let (mut engine, mut market_data_rx) = Engine::new(config);
    println!("perp-carry-engine skeleton started; waiting for venue adapters");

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
    }
}
