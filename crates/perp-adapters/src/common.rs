use arrayvec::ArrayVec;
use async_trait::async_trait;
use hmac::{Hmac, Mac};
use perp_core::{ExecutionReport, OrderRequest, OrderStatus};
use perp_execution::{ExecutionError, ExecutionGateway};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

pub fn hmac_sha256_hex(secret: &str, payload: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .expect("HMAC-SHA256 accepts arbitrary key lengths");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

#[derive(Clone)]
pub struct VenueCredentials {
    pub api_key: String,
    pub api_secret: String,
}

impl VenueCredentials {
    pub fn new(api_key: impl Into<String>, api_secret: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            api_secret: api_secret.into(),
        }
    }

    pub fn from_env(key_env: &str, secret_env: &str) -> Result<Self, AdapterError> {
        let api_key = std::env::var(key_env)
            .map_err(|_| AdapterError::MissingCredentials(key_env.to_owned()))?;
        let api_secret = std::env::var(secret_env)
            .map_err(|_| AdapterError::MissingCredentials(secret_env.to_owned()))?;
        Ok(Self::new(api_key, api_secret))
    }
}

impl std::fmt::Debug for VenueCredentials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("VenueCredentials")
            .field("api_key", &"<redacted>")
            .field("api_secret", &"<redacted>")
            .finish()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    Live,
    #[default]
    DryRun,
}

#[derive(Debug)]
pub struct ServerClock {
    offset_ms: AtomicI64,
    best_rtt_ms: AtomicU64,
}

impl Default for ServerClock {
    fn default() -> Self {
        Self {
            offset_ms: AtomicI64::new(0),
            best_rtt_ms: AtomicU64::new(u64::MAX),
        }
    }
}

impl ServerClock {
    /// Estimates server time at the network round-trip midpoint. Repeating this
    /// measurement and keeping the minimum-RTT sample is preferable in
    /// production; the atomic offset keeps order signing lock-free.
    pub fn observe_server_time(&self, server_time_ms: u64, local_start_ms: u64, local_end_ms: u64) {
        let rtt_ms = local_end_ms.saturating_sub(local_start_ms);
        // Clock samples taken during a network jitter spike would poison every
        // signed order. Only the minimum-RTT sample is accepted; repeated
        // calibration then compensates long-running clock drift without a lock.
        if rtt_ms <= self.best_rtt_ms.load(Ordering::Relaxed) {
            let midpoint_ms = local_start_ms + rtt_ms / 2;
            self.offset_ms.store(
                server_time_ms as i64 - midpoint_ms as i64,
                Ordering::Relaxed,
            );
            self.best_rtt_ms.store(rtt_ms, Ordering::Relaxed);
        }
    }

    pub fn best_rtt_ms(&self) -> u64 {
        self.best_rtt_ms.load(Ordering::Relaxed)
    }

    pub fn set_offset_ms(&self, offset_ms: i64) {
        self.offset_ms.store(offset_ms, Ordering::Relaxed);
    }

    pub fn offset_ms(&self) -> i64 {
        self.offset_ms.load(Ordering::Relaxed)
    }

    pub fn now_ms(&self) -> u64 {
        (unix_time_ms() as i64 + self.offset_ms()).max(0) as u64
    }
}

#[derive(Debug)]
pub struct LatencyRecorder {
    samples: Mutex<ArrayVec<u64, 4096>>,
    cursor: Mutex<usize>,
}

impl Default for LatencyRecorder {
    fn default() -> Self {
        Self {
            samples: Mutex::new(ArrayVec::new_const()),
            cursor: Mutex::new(0),
        }
    }
}

impl LatencyRecorder {
    pub fn record(&self, latency: Duration) {
        let micros = latency.as_micros().min(u128::from(u64::MAX)) as u64;
        let mut samples = self.samples.lock().unwrap();
        if samples.len() < samples.capacity() {
            samples.push(micros);
        } else {
            let mut cursor = self.cursor.lock().unwrap();
            samples[*cursor] = micros;
            *cursor = (*cursor + 1) % samples.capacity();
        }
    }

    pub fn distribution(&self) -> Option<LatencyDistribution> {
        let samples = self.samples.lock().unwrap();
        if samples.is_empty() {
            return None;
        }
        let mut ordered = samples.iter().copied().collect::<Vec<_>>();
        ordered.sort_unstable();
        let percentile = |p: usize| ordered[(ordered.len() - 1) * p / 100];
        Some(LatencyDistribution {
            count: ordered.len(),
            min_micros: ordered[0],
            p50_micros: percentile(50),
            p95_micros: percentile(95),
            p99_micros: percentile(99),
            max_micros: ordered[ordered.len() - 1],
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LatencyDistribution {
    pub count: usize,
    pub min_micros: u64,
    pub p50_micros: u64,
    pub p95_micros: u64,
    pub p99_micros: u64,
    pub max_micros: u64,
}

pub struct DryRunExecutionGateway {
    venue: String,
    latency_recorder: std::sync::Arc<LatencyRecorder>,
}

impl DryRunExecutionGateway {
    pub fn new(
        venue: impl Into<String>,
        latency_recorder: std::sync::Arc<LatencyRecorder>,
    ) -> Self {
        Self {
            venue: venue.into(),
            latency_recorder,
        }
    }
}

#[async_trait]
impl ExecutionGateway for DryRunExecutionGateway {
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError> {
        let started = Instant::now();
        let now = unix_time_ms();
        let symbol = request.instrument.symbol.clone();
        let side = request.side;
        let order_type = request.order_type;
        let time_in_force = request.time_in_force;
        let quantity = request.quantity;
        let reduce_only = request.reduce_only;
        let report = ExecutionReport {
            client_order_id: request.client_order_id,
            exchange_order_id: None,
            instrument: request.instrument,
            side,
            status: OrderStatus::Filled,
            ordered_quantity: quantity,
            filled_quantity: quantity,
            average_fill_price: request.limit_price,
            total_fee: Decimal::ZERO,
            fills: vec![],
            reject_reason: None,
            exchange_timestamp_ms: now,
            received_timestamp_ms: now,
        };
        let elapsed = started.elapsed();
        self.latency_recorder.record(elapsed);
        tracing::debug!(
            venue = %self.venue,
            symbol = %symbol,
            side = ?side,
            order_type = ?order_type,
            time_in_force = ?time_in_force,
            quantity = %quantity,
            reduce_only = reduce_only,
            elapsed_us = elapsed.as_micros(),
            "dry-run simulated order fill"
        );
        if let Some(distribution) = self.latency_recorder.distribution() {
            tracing::debug!(
                venue = %self.venue,
                count = distribution.count,
                min_us = distribution.min_micros,
                p50_us = distribution.p50_micros,
                p95_us = distribution.p95_micros,
                p99_us = distribution.p99_micros,
                max_us = distribution.max_micros,
                "dry-run execution latency distribution"
            );
        }

        Ok(report)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AdapterError {
    #[error("missing credential environment variable {0}")]
    MissingCredentials(String),
    #[error("invalid adapter configuration: {0}")]
    InvalidConfig(String),
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("transport error: {0}")]
    Transport(#[from] perp_transport::TransportError),
    #[error("json decode error: {0}")]
    Json(String),
    #[error("exchange rejected request: {0}")]
    Exchange(String),
    #[error("orderbook synchronization required: {0}")]
    ResyncRequired(String),
}

#[cfg(test)]
pub mod test_utils {
    use std::collections::HashMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    pub struct CapturedHttpRequest {
        pub request_line: String,
        pub headers: HashMap<String, String>,
        pub body: Vec<u8>,
    }

    pub async fn read_http_request(stream: &mut TcpStream) -> CapturedHttpRequest {
        let mut raw = Vec::new();
        let header_end = loop {
            if let Some(pos) = raw
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .map(|pos| pos + 4)
            {
                break pos;
            }
            let mut chunk = [0u8; 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "connection closed before HTTP headers completed");
            raw.extend_from_slice(&chunk[..read]);
        };
        let header_text = String::from_utf8(raw[..header_end].to_vec()).unwrap();
        let mut lines = header_text.split("\r\n");
        let request_line = lines.next().unwrap().to_owned();
        let mut headers = HashMap::new();
        let mut content_length = 0usize;
        for line in lines {
            if line.is_empty() {
                continue;
            }
            let (name, value) = line.split_once(':').unwrap();
            let name = name.trim().to_ascii_lowercase();
            let value = value.trim().to_owned();
            if name == "content-length" {
                content_length = value.parse().unwrap();
            }
            headers.insert(name, value);
        }
        while raw.len() < header_end + content_length {
            let mut chunk = [0u8; 1024];
            let read = stream.read(&mut chunk).await.unwrap();
            assert!(read > 0, "connection closed before HTTP body completed");
            raw.extend_from_slice(&chunk[..read]);
        }
        CapturedHttpRequest {
            request_line,
            headers,
            body: raw[header_end..header_end + content_length].to_vec(),
        }
    }

    pub async fn write_json_response(stream: &mut TcpStream, body: &str) {
        let response = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn official_binance_hmac_vector_matches() {
        let signature = hmac_sha256_hex(
            "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j",
            "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559",
        );
        assert_eq!(
            signature,
            "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    #[test]
    fn clock_estimates_server_time_at_round_trip_midpoint() {
        let clock = ServerClock::default();
        clock.observe_server_time(1_000, 100, 200);
        assert_eq!(clock.offset_ms(), 850);
    }

    #[test]
    fn clock_rejects_noisy_samples_with_worse_rtt() {
        let clock = ServerClock::default();
        clock.observe_server_time(1_000, 100, 200);
        clock.observe_server_time(2_000, 1_000, 1_400);
        assert_eq!(clock.offset_ms(), 850);
        assert_eq!(clock.best_rtt_ms(), 100);
        clock.observe_server_time(3_000, 2_000, 2_050);
        assert_eq!(clock.offset_ms(), 975);
        assert_eq!(clock.best_rtt_ms(), 50);
    }

    #[test]
    fn latency_recorder_reports_microsecond_distribution() {
        let recorder = LatencyRecorder::default();
        recorder.record(Duration::from_micros(10));
        recorder.record(Duration::from_micros(20));
        recorder.record(Duration::from_micros(30));
        let distribution = recorder.distribution().unwrap();
        assert_eq!(distribution.count, 3);
        assert_eq!(distribution.min_micros, 10);
        assert_eq!(distribution.max_micros, 30);
    }

    #[tokio::test]
    async fn dry_run_pair_execution_simulates_atomic_hedge_and_records_both_latencies() {
        use perp_core::{Instrument, OrderType, Side, TimeInForce};
        use perp_execution::{AtomicExecutionConfig, AtomicSpreadExecutor};
        use rust_decimal_macros::dec;
        use std::sync::Arc;

        let recorder = Arc::new(LatencyRecorder::default());
        let leg1_gateway = Arc::new(DryRunExecutionGateway::new(
            "binance-usdm",
            recorder.clone(),
        ));
        let leg2_gateway = Arc::new(DryRunExecutionGateway::new(
            "bybit-linear",
            recorder.clone(),
        ));
        let executor =
            AtomicSpreadExecutor::new(leg1_gateway, leg2_gateway, AtomicExecutionConfig::default());
        let order = |venue: &str, side: Side| OrderRequest {
            client_order_id: format!("dry-{venue}"),
            instrument: Instrument::new(venue, "BTCUSDT"),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity: dec!(0.001),
            limit_price: Some(dec!(70000.0)),
            reference_price: Some(dec!(70000.0)),
            reduce_only: false,
            created_at_ms: 1,
        };
        let outcome = executor
            .execute_pair(
                order("binance-usdm", Side::Buy),
                order("bybit-linear", Side::Sell),
            )
            .await;
        assert!(outcome.hedged());
        assert_eq!(recorder.distribution().unwrap().count, 2);
    }
}
