use perp_core::{InstrumentCatalog, InstrumentFilters};
use perp_execution::{ExecutionGateway, NormalizingExecutionGateway};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, Duration};

use crate::account::AccountSnapshotFetcher;
use crate::binance::{
    binance_credentials_from_env, binance_execution_gateway, calibrate_binance_clock,
    fetch_binance_instrument_filters, BinanceAccountClient, BinanceAdapterConfig, BINANCE_VENUE,
};
use crate::bybit::{
    bybit_credentials_from_env, bybit_execution_gateway, calibrate_bybit_clock,
    fetch_bybit_instrument_filters, BybitAccountClient, BybitAdapterConfig, BYBIT_VENUE,
};
use crate::common::{AdapterError, ExecutionMode, LatencyRecorder, ServerClock, VenueCredentials};

/// Live/dry-run execution bundle shared by the engine and strategy runner.
/// Live mode performs repeated minimum-RTT server-clock calibration before the
/// first signed order and keeps recalibrating in the background so long-running
/// local clock drift cannot invalidate `recvWindow`; dry-run mode never needs
/// credentials and never emits network order traffic.
pub struct AccountSnapshotSource {
    pub venue: String,
    pub fetcher: Arc<dyn AccountSnapshotFetcher>,
}

pub struct ExecutionClients {
    pub binance_gateway: Arc<dyn ExecutionGateway>,
    pub bybit_gateway: Arc<dyn ExecutionGateway>,
    pub instrument_catalog: InstrumentCatalog,
    pub account_fetchers: Vec<AccountSnapshotSource>,
    pub latency_recorder: Arc<LatencyRecorder>,
    clock_tasks: Vec<JoinHandle<()>>,
}

impl Drop for ExecutionClients {
    fn drop(&mut self) {
        for task in &self.clock_tasks {
            task.abort();
        }
    }
}

impl ExecutionClients {
    pub fn gateway(&self, venue: &str) -> Option<Arc<dyn ExecutionGateway>> {
        match venue {
            BINANCE_VENUE => Some(self.binance_gateway.clone()),
            BYBIT_VENUE => Some(self.bybit_gateway.clone()),
            _ => None,
        }
    }
}

/// Builds the startup instrument-filter cache from authoritative public venue
/// metadata. Explicit `venue:symbol` overrides are accepted only in dry-run as
/// a disaster-recovery/geo-blocked smoke fallback; live mode must always start
/// from freshly fetched exchange metadata.
pub async fn build_instrument_catalog(
    binance_config: &BinanceAdapterConfig,
    bybit_config: &BybitAdapterConfig,
    binance_symbols: &[String],
    bybit_symbols: &[String],
    overrides: &HashMap<String, InstrumentFilters>,
) -> Result<InstrumentCatalog, AdapterError> {
    let metadata_timeout_ms = binance_config
        .tcp
        .connect_timeout_ms
        .max(bybit_config.tcp.connect_timeout_ms);
    let http = reqwest::Client::builder()
        .timeout(Duration::from_millis(metadata_timeout_ms))
        .build()?;
    let mut catalog = InstrumentCatalog::default();

    if !binance_symbols.is_empty() {
        match fetch_binance_instrument_filters(
            &http,
            &binance_config.rest_endpoint,
            binance_symbols,
        )
        .await
        {
            Ok(instruments) => {
                for (symbol, filters) in instruments {
                    catalog.insert(BINANCE_VENUE, symbol, filters);
                }
            }
            Err(err) => {
                if binance_config.execution_mode == ExecutionMode::Live {
                    return Err(err);
                }
                let mut missing = Vec::new();
                for symbol in binance_symbols {
                    if let Some(filters) = override_filters(overrides, BINANCE_VENUE, symbol) {
                        catalog.insert(BINANCE_VENUE, symbol.clone(), filters);
                    } else {
                        missing.push(symbol.clone());
                    }
                }
                if !missing.is_empty() {
                    return Err(AdapterError::InvalidConfig(format!(
                        "Binance instrument metadata fetch failed ({err}); missing dry-run overrides for {missing:?}"
                    )));
                }
                tracing::warn!(error = %err, "using configured Binance instrument-filter overrides in dry-run");
            }
        }
    }

    for symbol in bybit_symbols {
        match fetch_bybit_instrument_filters(
            &http,
            &bybit_config.rest_endpoint,
            &bybit_config.category,
            symbol,
        )
        .await
        {
            Ok((symbol, filters)) => catalog.insert(BYBIT_VENUE, symbol, filters),
            Err(err) => {
                if bybit_config.execution_mode == ExecutionMode::Live {
                    return Err(err);
                }
                let Some(filters) = override_filters(overrides, BYBIT_VENUE, symbol) else {
                    return Err(AdapterError::InvalidConfig(format!(
                        "Bybit instrument metadata fetch failed for {symbol} ({err}); missing dry-run override"
                    )));
                };
                tracing::warn!(error = %err, symbol = %symbol, "using configured Bybit instrument-filter override in dry-run");
                catalog.insert(BYBIT_VENUE, symbol.clone(), filters);
            }
        }
    }

    Ok(catalog)
}

fn override_filters(
    overrides: &HashMap<String, InstrumentFilters>,
    venue: &str,
    symbol: &str,
) -> Option<InstrumentFilters> {
    overrides
        .get(&format!("{venue}:{symbol}"))
        .copied()
        .filter(InstrumentFilters::valid)
}

pub async fn build_execution_clients(
    binance_config: &BinanceAdapterConfig,
    bybit_config: &BybitAdapterConfig,
    instrument_catalog: &InstrumentCatalog,
) -> Result<ExecutionClients, AdapterError> {
    let latency_recorder = Arc::new(LatencyRecorder::default());
    let mut clock_tasks = Vec::new();

    let binance_clock = Arc::new(ServerClock::default());
    let mut account_fetchers = Vec::new();
    let binance_credentials = if binance_config.execution_mode == ExecutionMode::Live {
        let credentials = binance_credentials_from_env()?;
        let http = reqwest::Client::new();
        calibrate_binance_clock_repeated(&http, &binance_config.rest_endpoint, &binance_clock)
            .await?;
        clock_tasks.push(spawn_binance_clock_maintenance(
            binance_config.rest_endpoint.clone(),
            binance_clock.clone(),
        ));
        account_fetchers.push(AccountSnapshotSource {
            venue: BINANCE_VENUE.into(),
            fetcher: Arc::new(BinanceAccountClient::new(
                http,
                binance_config.rest_endpoint.clone(),
                credentials.clone(),
                binance_config.recv_window_ms,
                binance_clock.clone(),
            )),
        });
        credentials
    } else {
        VenueCredentials::new("", "")
    };
    let binance_gateway = Arc::new(NormalizingExecutionGateway::new(
        binance_execution_gateway(
            binance_config,
            binance_credentials,
            binance_clock,
            latency_recorder.clone(),
        ),
        instrument_catalog.clone(),
    )) as Arc<dyn ExecutionGateway>;

    let bybit_clock = Arc::new(ServerClock::default());
    let bybit_credentials = if bybit_config.execution_mode == ExecutionMode::Live {
        let credentials = bybit_credentials_from_env()?;
        let http = reqwest::Client::new();
        calibrate_bybit_clock_repeated(&http, &bybit_config.rest_endpoint, &bybit_clock).await?;
        clock_tasks.push(spawn_bybit_clock_maintenance(
            bybit_config.rest_endpoint.clone(),
            bybit_clock.clone(),
        ));
        account_fetchers.push(AccountSnapshotSource {
            venue: BYBIT_VENUE.into(),
            fetcher: Arc::new(BybitAccountClient::new(
                http,
                bybit_config.rest_endpoint.clone(),
                bybit_config.category.clone(),
                credentials.clone(),
                bybit_config.recv_window_ms,
                bybit_clock.clone(),
            )),
        });
        credentials
    } else {
        VenueCredentials::new("", "")
    };
    let bybit_gateway = Arc::new(NormalizingExecutionGateway::new(
        bybit_execution_gateway(
            bybit_config,
            bybit_credentials,
            bybit_clock,
            latency_recorder.clone(),
        ),
        instrument_catalog.clone(),
    )) as Arc<dyn ExecutionGateway>;

    Ok(ExecutionClients {
        binance_gateway,
        bybit_gateway,
        instrument_catalog: instrument_catalog.clone(),
        account_fetchers,
        latency_recorder,
        clock_tasks,
    })
}

async fn calibrate_binance_clock_repeated(
    http: &reqwest::Client,
    endpoint: &str,
    clock: &Arc<ServerClock>,
) -> Result<(), AdapterError> {
    let mut last_error = None;
    let mut successes = 0usize;
    for attempt in 0..3 {
        match calibrate_binance_clock(http, endpoint, clock).await {
            Ok(_) => successes += 1,
            Err(err) => last_error = Some(err),
        }
        if attempt + 1 < 3 {
            sleep(Duration::from_millis(25)).await;
        }
    }
    if successes > 0 {
        Ok(())
    } else {
        Err(last_error.expect("at least one calibration attempt ran"))
    }
}

async fn calibrate_bybit_clock_repeated(
    http: &reqwest::Client,
    endpoint: &str,
    clock: &Arc<ServerClock>,
) -> Result<(), AdapterError> {
    let mut last_error = None;
    let mut successes = 0usize;
    for attempt in 0..3 {
        match calibrate_bybit_clock(http, endpoint, clock).await {
            Ok(_) => successes += 1,
            Err(err) => last_error = Some(err),
        }
        if attempt + 1 < 3 {
            sleep(Duration::from_millis(25)).await;
        }
    }
    if successes > 0 {
        Ok(())
    } else {
        Err(last_error.expect("at least one calibration attempt ran"))
    }
}

fn spawn_binance_clock_maintenance(endpoint: String, clock: Arc<ServerClock>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let http = reqwest::Client::new();
        loop {
            sleep(Duration::from_secs(60)).await;
            if let Err(err) = calibrate_binance_clock(&http, &endpoint, &clock).await {
                tracing::warn!(error = %err, "Binance server-clock recalibration failed");
            }
        }
    })
}

fn spawn_bybit_clock_maintenance(endpoint: String, clock: Arc<ServerClock>) -> JoinHandle<()> {
    tokio::spawn(async move {
        let http = reqwest::Client::new();
        loop {
            sleep(Duration::from_secs(60)).await;
            if let Err(err) = calibrate_bybit_clock(&http, &endpoint, &clock).await {
                tracing::warn!(error = %err, "Bybit server-clock recalibration failed");
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::{Instrument, OrderRequest, OrderType, Side, TimeInForce};
    use rust_decimal_macros::dec;

    #[tokio::test]
    async fn dry_run_execution_clients_build_without_credentials_or_network() {
        let mut catalog = InstrumentCatalog::default();
        let filters = InstrumentFilters {
            tick_size: rust_decimal_macros::dec!(0.1),
            step_size: rust_decimal_macros::dec!(0.001),
            min_qty: rust_decimal_macros::dec!(0.001),
            min_notional: rust_decimal_macros::dec!(50),
        };
        catalog.insert(BINANCE_VENUE, "BTCUSDT", filters);
        catalog.insert(BYBIT_VENUE, "BTCUSDT", filters);
        let clients = build_execution_clients(
            &BinanceAdapterConfig::default(),
            &BybitAdapterConfig::default(),
            &catalog,
        )
        .await
        .unwrap();
        let report = clients
            .gateway(BINANCE_VENUE)
            .unwrap()
            .place_order(OrderRequest {
                client_order_id: "factory-dry".into(),
                instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
                side: Side::Buy,
                order_type: OrderType::Market,
                time_in_force: TimeInForce::ImmediateOrCancel,
                quantity: dec!(0.0019),
                limit_price: None,
                reference_price: Some(dec!(70000.0)),
                reduce_only: false,
                created_at_ms: 1,
            })
            .await
            .unwrap();
        assert!(report.is_complete());
        assert_eq!(report.ordered_quantity, dec!(0.001));
        assert_eq!(clients.latency_recorder.distribution().unwrap().count, 1);
    }
    #[tokio::test]
    async fn dry_run_catalog_uses_explicit_overrides_only_when_metadata_fetch_fails() {
        let endpoint = "http://127.0.0.1:9";
        let binance = BinanceAdapterConfig {
            rest_endpoint: endpoint.into(),
            ..BinanceAdapterConfig::default()
        };
        let bybit = BybitAdapterConfig {
            rest_endpoint: endpoint.into(),
            ..BybitAdapterConfig::default()
        };
        let filters = InstrumentFilters {
            tick_size: dec!(0.1),
            step_size: dec!(0.001),
            min_qty: dec!(0.001),
            min_notional: dec!(50),
        };
        let overrides = HashMap::from([
            ("binance-usdm:BTCUSDT".to_owned(), filters),
            ("bybit-linear:BTCUSDT".to_owned(), filters),
        ]);
        let catalog = build_instrument_catalog(
            &binance,
            &bybit,
            &["BTCUSDT".into()],
            &["BTCUSDT".into()],
            &overrides,
        )
        .await
        .unwrap();
        assert_eq!(catalog.len(), 2);
    }

    #[tokio::test]
    async fn live_catalog_rejects_fallback_even_when_override_exists() {
        let endpoint = "http://127.0.0.1:9";
        let binance = BinanceAdapterConfig {
            rest_endpoint: endpoint.into(),
            execution_mode: ExecutionMode::Live,
            ..BinanceAdapterConfig::default()
        };
        let filters = InstrumentFilters {
            tick_size: dec!(0.1),
            step_size: dec!(0.001),
            min_qty: dec!(0.001),
            min_notional: dec!(50),
        };
        let overrides = HashMap::from([("binance-usdm:BTCUSDT".to_owned(), filters)]);
        let err = build_instrument_catalog(
            &binance,
            &BybitAdapterConfig::default(),
            &["BTCUSDT".into()],
            &[],
            &overrides,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, AdapterError::Http(_)));
    }
}
