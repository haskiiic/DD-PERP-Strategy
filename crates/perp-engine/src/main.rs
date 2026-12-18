mod runner;

use perp_adapters::binance::BinanceAdapterConfig;
use perp_adapters::bybit::BybitAdapterConfig;
use perp_core::{Instrument, InstrumentFilters, Price, TimestampMs};
use perp_execution::AtomicExecutionConfig;
use perp_ledger::LedgerConfig;
use perp_market_data::{FrameArena, MarketDataEvent, OrderBookAssembler};
use perp_risk::MarginGuardConfig;
use perp_runtime::RuntimeAffinityConfig;
use perp_transport::TcpTuning;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::sync::mpsc;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DryRunScenario {
    #[default]
    FillAll,
    PartialLongLegAndTimeout,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct StrategyConfig {
    pub target_notional: Decimal,
    pub binance_taker_fee_rate: Decimal,
    pub bybit_taker_fee_rate: Decimal,
    pub slippage_buffer: Decimal,
    pub min_net_spread: Decimal,
    pub quote_log_interval_ms: u64,
    pub market_data_max_age_ms: u64,
    pub orderbook_max_age_ms: u64,
    pub execution_cooldown_ms: u64,
    pub max_concurrent_pairs: usize,
    /// 0 means unlimited. Smoke configurations use a small nonzero cap so a
    /// permissive demonstration threshold cannot flood the venue or terminal.
    pub max_executions: u64,
    pub dry_run_scenario: DryRunScenario,
}

impl Default for StrategyConfig {
    fn default() -> Self {
        Self {
            target_notional: Decimal::from(100u32),
            binance_taker_fee_rate: Decimal::new(5, 4),
            bybit_taker_fee_rate: Decimal::new(55, 5),
            slippage_buffer: Decimal::new(2, 2),
            min_net_spread: Decimal::ZERO,
            quote_log_interval_ms: 1_000,
            market_data_max_age_ms: 5_000,
            orderbook_max_age_ms: 500,
            execution_cooldown_ms: 5_000,
            max_concurrent_pairs: 1,
            max_executions: 0,
            dry_run_scenario: DryRunScenario::FillAll,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct EngineConfig {
    pub execution: AtomicExecutionConfig,
    pub strategy: StrategyConfig,
    pub ledger: LedgerConfig,
    pub margin_guard: MarginGuardConfig,
    pub affinity: RuntimeAffinityConfig,
    pub tcp: TcpTuning,
    pub binance: BinanceAdapterConfig,
    pub bybit: BybitAdapterConfig,
    pub binance_symbols: Vec<String>,
    pub bybit_symbols: Vec<String>,
    /// Dry-run disaster-recovery/static smoke overrides keyed as `venue:symbol`.
    /// Live mode ignores these and requires freshly fetched exchange metadata.
    pub instrument_filters: HashMap<String, InstrumentFilters>,
    pub market_data_channel_capacity: usize,
    pub ingress_frame_count: usize,
    pub ingress_frame_len: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            execution: AtomicExecutionConfig::default(),
            strategy: StrategyConfig::default(),
            ledger: LedgerConfig::default(),
            margin_guard: MarginGuardConfig::default(),
            affinity: RuntimeAffinityConfig::default(),
            tcp: TcpTuning::default(),
            binance: BinanceAdapterConfig::default(),
            bybit: BybitAdapterConfig::default(),
            binance_symbols: Vec::new(),
            bybit_symbols: Vec::new(),
            instrument_filters: HashMap::new(),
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

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct InstrumentMarkState {
    pub mark_price: Option<Price>,
    pub funding_rate: Option<Decimal>,
    pub next_funding_time_ms: Option<TimestampMs>,
    pub updated_at_ms: Option<TimestampMs>,
}

pub struct Engine {
    books: OrderBookAssembler,
    marks: HashMap<String, HashMap<String, InstrumentMarkState>>,
    market_data_tx: mpsc::Sender<MarketDataEvent>,
    ingress_frames: FrameArena,
}

impl Engine {
    pub fn new(config: EngineConfig) -> (Self, mpsc::Receiver<MarketDataEvent>) {
        let (market_data_tx, market_data_rx) = mpsc::channel(config.market_data_channel_capacity);
        (
            Self {
                books: OrderBookAssembler::new(),
                marks: HashMap::new(),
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

    pub fn book(&self, instrument: &Instrument) -> Option<&perp_core::LocalOrderBook> {
        self.books.book(instrument)
    }

    pub fn mark_state(&self, instrument: &Instrument) -> Option<InstrumentMarkState> {
        self.marks
            .get(instrument.venue.0.as_str())
            .and_then(|symbols| symbols.get(instrument.symbol.as_str()))
            .copied()
    }

    pub fn clear_state(&mut self) {
        self.books = OrderBookAssembler::new();
        self.marks.clear();
    }

    pub fn apply_market_data(&mut self, event: &MarketDataEvent) {
        if let MarketDataEvent::MarkPrice {
            instrument,
            mark_price,
            funding_rate,
            next_funding_time_ms,
            timestamp_ms,
        } = event
        {
            let state = self
                .marks
                .entry(instrument.venue.0.clone())
                .or_default()
                .entry(instrument.symbol.clone())
                .or_default();
            state.mark_price = Some(*mark_price);
            if funding_rate.is_some() {
                state.funding_rate = *funding_rate;
            }
            if next_funding_time_ms.is_some() {
                state.next_funding_time_ms = *next_funding_time_ms;
            }
            state.updated_at_ms = Some(*timestamp_ms);
        }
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

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .compact()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();
    let config = match std::env::var("PERP_ENGINE_CONFIG") {
        Ok(path) => EngineConfig::load(std::path::Path::new(&path)).expect("invalid engine config"),
        Err(_) => EngineConfig::default(),
    };
    if let Err(err) = runner::run_end_to_end(config).await {
        eprintln!("perp-carry-engine failed: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_adapters::ExecutionMode;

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

    #[test]
    fn checked_in_smoke_config_is_bounded_and_valid() {
        let config =
            EngineConfig::from_toml_str(include_str!("../../../config/engine.smoke.example.toml"))
                .unwrap();
        assert_eq!(config.strategy.max_executions, 1);
        assert_eq!(
            config.strategy.dry_run_scenario,
            DryRunScenario::PartialLongLegAndTimeout
        );
        assert_eq!(config.binance.execution_mode, ExecutionMode::DryRun);
        assert_eq!(config.bybit.execution_mode, ExecutionMode::DryRun);
        let filters = config.instrument_filters["binance-usdm:BTCUSDT"];
        assert_eq!(filters.tick_size, Decimal::new(1, 1));
        assert_eq!(filters.step_size, Decimal::new(1, 3));
        assert_eq!(filters.min_notional, Decimal::from(50u32));
    }
}
