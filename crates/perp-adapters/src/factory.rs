use perp_execution::ExecutionGateway;
use std::sync::Arc;
use tokio::task::JoinHandle;
use tokio::time::{sleep, Duration};

use crate::binance::{
    binance_credentials_from_env, binance_execution_gateway, calibrate_binance_clock,
    BinanceAdapterConfig, BINANCE_VENUE,
};
use crate::bybit::{
    bybit_credentials_from_env, bybit_execution_gateway, calibrate_bybit_clock, BybitAdapterConfig,
    BYBIT_VENUE,
};
use crate::common::{AdapterError, ExecutionMode, LatencyRecorder, ServerClock, VenueCredentials};

/// Live/dry-run execution bundle shared by the engine and strategy runner.
/// Live mode performs repeated minimum-RTT server-clock calibration before the
/// first signed order and keeps recalibrating in the background so long-running
/// local clock drift cannot invalidate `recvWindow`; dry-run mode never needs
/// credentials and never emits network order traffic.
pub struct ExecutionClients {
    pub binance_gateway: Arc<dyn ExecutionGateway>,
    pub bybit_gateway: Arc<dyn ExecutionGateway>,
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

pub async fn build_execution_clients(
    binance_config: &BinanceAdapterConfig,
    bybit_config: &BybitAdapterConfig,
) -> Result<ExecutionClients, AdapterError> {
    let latency_recorder = Arc::new(LatencyRecorder::default());
    let mut clock_tasks = Vec::new();

    let binance_clock = Arc::new(ServerClock::default());
    let binance_credentials = if binance_config.execution_mode == ExecutionMode::Live {
        let credentials = binance_credentials_from_env()?;
        let http = reqwest::Client::new();
        calibrate_binance_clock_repeated(&http, &binance_config.rest_endpoint, &binance_clock)
            .await?;
        clock_tasks.push(spawn_binance_clock_maintenance(
            binance_config.rest_endpoint.clone(),
            binance_clock.clone(),
        ));
        credentials
    } else {
        VenueCredentials::new("", "")
    };
    let binance_gateway = binance_execution_gateway(
        binance_config,
        binance_credentials,
        binance_clock,
        latency_recorder.clone(),
    );

    let bybit_clock = Arc::new(ServerClock::default());
    let bybit_credentials = if bybit_config.execution_mode == ExecutionMode::Live {
        let credentials = bybit_credentials_from_env()?;
        let http = reqwest::Client::new();
        calibrate_bybit_clock_repeated(&http, &bybit_config.rest_endpoint, &bybit_clock).await?;
        clock_tasks.push(spawn_bybit_clock_maintenance(
            bybit_config.rest_endpoint.clone(),
            bybit_clock.clone(),
        ));
        credentials
    } else {
        VenueCredentials::new("", "")
    };
    let bybit_gateway = bybit_execution_gateway(
        bybit_config,
        bybit_credentials,
        bybit_clock,
        latency_recorder.clone(),
    );

    Ok(ExecutionClients {
        binance_gateway,
        bybit_gateway,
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
        let clients = build_execution_clients(
            &BinanceAdapterConfig::default(),
            &BybitAdapterConfig::default(),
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
                quantity: dec!(0.001),
                limit_price: None,
                reduce_only: false,
                created_at_ms: 1,
            })
            .await
            .unwrap();
        assert!(report.is_complete());
        assert_eq!(clients.latency_recorder.distribution().unwrap().count, 1);
    }
}
