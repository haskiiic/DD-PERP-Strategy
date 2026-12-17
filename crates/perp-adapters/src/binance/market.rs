use async_trait::async_trait;
use perp_core::{Instrument, LocalOrderBook};
use perp_market_data::{
    decode_depth_snapshot_simd, decode_depth_update_simd, DepthSnapshot, FastDepthUpdate,
    FrameArena, MarketDataConnector, MarketDataError, MarketDataEvent,
};
use perp_transport::{Transport, WssTransport};
use rust_decimal::Decimal;
use serde::Deserialize;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::binance::{BinanceAdapterConfig, BINANCE_VENUE};
use crate::common::{unix_time_ms, AdapterError};

const DEPTH_LEVELS: usize = 256;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinanceSyncOutcome {
    AppliedFirstOverlappingUpdate,
    Applied,
    StaleDropped,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum BinanceSyncError {
    #[error("missing REST depth snapshot")]
    MissingSnapshot,
    #[error("first websocket update does not overlap snapshot {snapshot}: U={first:?}, u={last}, pu={previous:?}")]
    FirstUpdateDoesNotOverlapSnapshot {
        snapshot: u64,
        first: Option<u64>,
        previous: Option<u64>,
        last: u64,
    },
    #[error(
        "depth stream continuity broken: previous stream u {previous:?} != last applied {expected}"
    )]
    ContinuityGap {
        previous: Option<u64>,
        expected: u64,
    },
}

/// Pure Binance USDT-M book synchronization state machine. Rules implemented
/// from the official futures depth-sync procedure: drop events ending before
/// the REST snapshot, require the first event to overlap the snapshot, then
/// enforce `pu == previous u` continuity for every subsequent event.
pub struct BinanceBookSync<const N: usize = DEPTH_LEVELS> {
    book: LocalOrderBook,
    snapshot_update_id: Option<u64>,
    last_applied_update_id: Option<u64>,
    synced: bool,
}

impl<const N: usize> Default for BinanceBookSync<N> {
    fn default() -> Self {
        Self {
            book: LocalOrderBook::new(),
            snapshot_update_id: None,
            last_applied_update_id: None,
            synced: false,
        }
    }
}

impl<const N: usize> BinanceBookSync<N> {
    pub fn book(&self) -> &LocalOrderBook {
        &self.book
    }

    pub fn install_snapshot(&mut self, snapshot: &DepthSnapshot) {
        self.book.apply_snapshot(
            snapshot.bids.iter().copied(),
            snapshot.asks.iter().copied(),
            Some(snapshot.last_update_id),
            Some(snapshot.event_time_ms),
        );
        self.snapshot_update_id = Some(snapshot.last_update_id);
        self.last_applied_update_id = None;
        self.synced = false;
    }

    pub fn apply_update(
        &mut self,
        update: &FastDepthUpdate<N>,
    ) -> Result<BinanceSyncOutcome, BinanceSyncError> {
        let snapshot = self
            .snapshot_update_id
            .ok_or(BinanceSyncError::MissingSnapshot)?;

        if update.last_update_id <= snapshot {
            return Ok(BinanceSyncOutcome::StaleDropped);
        }

        if !self.synced {
            let overlaps_snapshot = update
                .first_update_id
                .is_some_and(|first| first <= snapshot && update.last_update_id >= snapshot)
                || update.previous_update_id == Some(snapshot);
            if !overlaps_snapshot {
                return Err(BinanceSyncError::FirstUpdateDoesNotOverlapSnapshot {
                    snapshot,
                    first: update.first_update_id,
                    previous: update.previous_update_id,
                    last: update.last_update_id,
                });
            }
            update.apply_to_book(&mut self.book);
            self.last_applied_update_id = Some(update.last_update_id);
            self.synced = true;
            return Ok(BinanceSyncOutcome::AppliedFirstOverlappingUpdate);
        }

        let expected = self.last_applied_update_id.unwrap_or(snapshot);
        if update.last_update_id <= expected {
            return Ok(BinanceSyncOutcome::StaleDropped);
        }
        if update.previous_update_id != Some(expected) {
            return Err(BinanceSyncError::ContinuityGap {
                previous: update.previous_update_id,
                expected,
            });
        }
        update.apply_to_book(&mut self.book);
        self.last_applied_update_id = Some(update.last_update_id);
        Ok(BinanceSyncOutcome::Applied)
    }
}

pub struct BinanceMarketDataConnector {
    config: BinanceAdapterConfig,
    http: reqwest::Client,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl BinanceMarketDataConnector {
    pub fn new(config: BinanceAdapterConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.tcp.connect_timeout_ms))
            .build()
            .expect("failed to build Binance HTTP client");
        Self {
            config,
            http,
            tasks: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl MarketDataConnector for BinanceMarketDataConnector {
    async fn subscribe_l2(
        &self,
        instruments: Vec<Instrument>,
    ) -> Result<tokio::sync::mpsc::Receiver<MarketDataEvent>, MarketDataError> {
        let (tx, rx) = tokio::sync::mpsc::channel(4096);
        let mut tasks = self.tasks.lock().unwrap();
        for instrument in instruments {
            tasks.push(tokio::spawn(run_binance_depth_loop(
                self.config.clone(),
                self.http.clone(),
                instrument.clone(),
                tx.clone(),
            )));
            tasks.push(tokio::spawn(run_binance_mark_price_loop(
                self.config.clone(),
                instrument,
                tx.clone(),
            )));
        }
        Ok(rx)
    }

    async fn close(&self) -> Result<(), MarketDataError> {
        for task in self.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
        Ok(())
    }
}

async fn run_binance_depth_loop(
    config: BinanceAdapterConfig,
    http: reqwest::Client,
    instrument: Instrument,
    tx: tokio::sync::mpsc::Sender<MarketDataEvent>,
) {
    loop {
        if let Err(err) = run_binance_depth_once(&config, &http, &instrument, &tx).await {
            let _ = tx
                .send(MarketDataEvent::Disconnected {
                    venue: BINANCE_VENUE.into(),
                    reason: err.to_string(),
                    timestamp_ms: unix_time_ms(),
                })
                .await;
            sleep(Duration::from_millis(config.reconnect_delay_ms)).await;
        }
    }
}

async fn run_binance_depth_once(
    config: &BinanceAdapterConfig,
    http: &reqwest::Client,
    instrument: &Instrument,
    tx: &tokio::sync::mpsc::Sender<MarketDataEvent>,
) -> Result<(), AdapterError> {
    if config.use_partial_book_snapshots && ![5, 10, 20].contains(&config.partial_book_depth) {
        return Err(AdapterError::InvalidConfig(format!(
            "Binance partial book depth must be 5, 10 or 20, got {}",
            config.partial_book_depth
        )));
    }
    let stream = if config.use_partial_book_snapshots {
        format!(
            "{}@depth{}@{}",
            instrument.symbol.to_ascii_lowercase(),
            config.partial_book_depth,
            config.depth_update_speed
        )
    } else {
        format!(
            "{}@depth@{}",
            instrument.symbol.to_ascii_lowercase(),
            config.depth_update_speed
        )
    };
    let endpoint = format!(
        "{}/{stream}",
        config.public_ws_endpoint.trim_end_matches('/')
    );
    let mut transport = WssTransport::new(endpoint, config.tcp);
    transport.connect().await?;

    // The websocket stays connected while REST is fetched; kernels buffer the
    // initial stream frames so the first read after snapshot installation is
    // still ordered before all later deltas. Partial-book smoke mode skips this
    // REST dependency because every websocket frame is already a full snapshot.
    let mut sync = BinanceBookSync::<DEPTH_LEVELS>::default();
    if !config.use_partial_book_snapshots {
        let snapshot = fetch_binance_snapshot(http, config, &instrument.symbol).await?;
        sync.install_snapshot(&snapshot);
        let _ = tx
            .send(MarketDataEvent::L2Snapshot {
                instrument: instrument.clone(),
                bids: snapshot.bids.to_vec(),
                asks: snapshot.asks.to_vec(),
                sequence: Some(snapshot.last_update_id),
                timestamp_ms: snapshot.event_time_ms,
            })
            .await;
    }

    let mut arena = FrameArena::new(64, 64 * 1024);
    let mut ping_nonce = 0u64;
    let mut last_ping_started = Instant::now() - Duration::from_secs(60);
    let mut last_reported_rtt = None;
    let mut last_observed_pong_at = None;
    let mut consecutive_timeouts = 0u32;
    loop {
        let pong_at = transport.last_pong_at();
        if pong_at != last_observed_pong_at {
            last_observed_pong_at = pong_at;
            consecutive_timeouts = 0;
        }
        if last_ping_started.elapsed() >= Duration::from_secs(5) {
            ping_nonce = ping_nonce.wrapping_add(1);
            transport.send_ping(ping_nonce).await?;
            last_ping_started = Instant::now();
        }
        if let Some(rtt) = transport.last_ping_rtt() {
            if last_reported_rtt != Some(rtt) {
                last_reported_rtt = Some(rtt);
                let _ = tx
                    .send(MarketDataEvent::Heartbeat {
                        venue: BINANCE_VENUE.into(),
                        timestamp_ms: unix_time_ms(),
                        rtt_micros: Some(rtt.as_micros() as u64),
                    })
                    .await;
            }
        }
        let slot = arena.next_slot();
        let read = match timeout(
            Duration::from_millis(config.heartbeat_timeout_ms),
            transport.recv(slot),
        )
        .await
        {
            Ok(result) => {
                consecutive_timeouts = 0;
                result?
            }
            Err(_) => {
                consecutive_timeouts += 1;
                ping_nonce = ping_nonce.wrapping_add(1);
                transport.send_ping(ping_nonce).await?;
                if consecutive_timeouts < 2 {
                    continue;
                }
                return Err(AdapterError::ResyncRequired(
                    "depth websocket heartbeat timed out twice without pong or depth data".into(),
                ));
            }
        };

        let update = decode_depth_update_simd::<DEPTH_LEVELS>(&mut slot[..read])
            .map_err(|err| AdapterError::Json(err.to_string()))?;

        if config.use_partial_book_snapshots {
            // The post-migration partial-depth stream uses the depthUpdate
            // envelope but repeats the complete top-N price ladder in every
            // frame (observable because unchanged quantities are republished).
            // Treating each frame as a full snapshot is therefore correct for
            // smoke/recovery mode and avoids the geo-sensitive REST bootstrap.
            let _ = tx
                .send(MarketDataEvent::L2Snapshot {
                    instrument: instrument.clone(),
                    bids: update.bids.iter().copied().collect(),
                    asks: update.asks.iter().copied().collect(),
                    sequence: Some(update.last_update_id),
                    timestamp_ms: update.event_time_ms,
                })
                .await;
            continue;
        }
        match sync.apply_update(&update) {
            Ok(BinanceSyncOutcome::StaleDropped) => continue,
            Ok(_) => {}
            Err(err) => return Err(AdapterError::ResyncRequired(err.to_string())),
        }

        let timestamp_ms = update.event_time_ms;
        if !update.bids.is_empty() || !update.asks.is_empty() {
            let _ = tx
                .send(MarketDataEvent::L2Delta {
                    instrument: instrument.clone(),
                    bids: update.bids.iter().copied().collect(),
                    asks: update.asks.iter().copied().collect(),
                    sequence: Some(update.last_update_id),
                    timestamp_ms,
                })
                .await;
        }
    }
}

async fn fetch_binance_snapshot(
    http: &reqwest::Client,
    config: &BinanceAdapterConfig,
    symbol: &str,
) -> Result<DepthSnapshot, AdapterError> {
    let url = format!(
        "{}/fapi/v1/depth?symbol={}&limit={}",
        config.rest_endpoint.trim_end_matches('/'),
        symbol,
        config.snapshot_limit
    );
    let bytes = http
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .bytes()
        .await?;
    let mut bytes = bytes.to_vec();
    decode_depth_snapshot_simd(&mut bytes).map_err(|err| AdapterError::Json(err.to_string()))
}

async fn run_binance_mark_price_loop(
    config: BinanceAdapterConfig,
    instrument: Instrument,
    tx: tokio::sync::mpsc::Sender<MarketDataEvent>,
) {
    loop {
        if let Err(err) = run_binance_mark_price_once(&config, &instrument, &tx).await {
            let _ = tx
                .send(MarketDataEvent::Disconnected {
                    venue: BINANCE_VENUE.into(),
                    reason: err.to_string(),
                    timestamp_ms: unix_time_ms(),
                })
                .await;
            sleep(Duration::from_millis(config.reconnect_delay_ms)).await;
        }
    }
}

async fn run_binance_mark_price_once(
    config: &BinanceAdapterConfig,
    instrument: &Instrument,
    tx: &tokio::sync::mpsc::Sender<MarketDataEvent>,
) -> Result<(), AdapterError> {
    let endpoint = format!(
        "{}/{}@markPrice@1s",
        config.market_ws_endpoint.trim_end_matches('/'),
        instrument.symbol.to_ascii_lowercase()
    );
    let mut transport = WssTransport::new(endpoint, config.tcp);
    transport.connect().await?;
    let mut arena = FrameArena::new(16, 8 * 1024);
    let mut ping_nonce = 0u64;
    let mut last_ping_started = Instant::now() - Duration::from_secs(60);
    let mut last_reported_rtt = None;
    loop {
        if last_ping_started.elapsed() >= Duration::from_secs(5) {
            ping_nonce = ping_nonce.wrapping_add(1);
            transport.send_ping(ping_nonce).await?;
            last_ping_started = Instant::now();
        }
        if let Some(rtt) = transport.last_ping_rtt() {
            if last_reported_rtt != Some(rtt) {
                last_reported_rtt = Some(rtt);
                let _ = tx
                    .send(MarketDataEvent::Heartbeat {
                        venue: BINANCE_VENUE.into(),
                        timestamp_ms: unix_time_ms(),
                        rtt_micros: Some(rtt.as_micros() as u64),
                    })
                    .await;
            }
        }
        let slot = arena.next_slot();
        let read = timeout(
            Duration::from_millis(config.heartbeat_timeout_ms.max(2_000)),
            transport.recv(slot),
        )
        .await
        .map_err(|_| AdapterError::ResyncRequired("mark-price heartbeat timed out".into()))??;
        let event: BinanceMarkPriceEvent = simd_json::serde::from_slice(&mut slot[..read])
            .map_err(|err| AdapterError::Json(err.to_string()))?;
        let _ = tx
            .send(MarketDataEvent::MarkPrice {
                instrument: instrument.clone(),
                mark_price: event.mark_price,
                funding_rate: Some(event.funding_rate),
                next_funding_time_ms: Some(event.next_funding_time_ms),
                timestamp_ms: event.event_time_ms,
            })
            .await;
    }
}

#[derive(Debug, Deserialize)]
struct BinanceMarkPriceEvent {
    #[serde(rename = "E")]
    event_time_ms: u64,
    #[serde(rename = "p")]
    mark_price: Decimal,
    #[serde(rename = "r")]
    funding_rate: Decimal,
    #[serde(rename = "T")]
    next_funding_time_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn snapshot() -> DepthSnapshot {
        let mut bytes =
            br#"{"lastUpdateId":100,"bids":[["99","1"]],"asks":[["101","1"]]}"#.to_vec();
        decode_depth_snapshot_simd(&mut bytes).unwrap()
    }

    fn update(first: u64, previous: u64, last: u64) -> FastDepthUpdate<8> {
        let raw = format!(
            r#"{{"e":"depthUpdate","E":1,"U":{first},"u":{last},"pu":{previous},"b":[["100","2"]],"a":[["101","0"]]}}"#
        );
        let mut bytes = raw.into_bytes();
        decode_depth_update_simd::<8>(&mut bytes).unwrap()
    }

    #[test]
    fn binance_depth_sync_accepts_overlapping_first_update_and_enforces_pu() {
        let mut sync = BinanceBookSync::<8>::default();
        sync.install_snapshot(&snapshot());
        assert_eq!(
            sync.apply_update(&update(99, 98, 102)).unwrap(),
            BinanceSyncOutcome::AppliedFirstOverlappingUpdate
        );
        assert_eq!(
            sync.apply_update(&update(103, 102, 103)).unwrap(),
            BinanceSyncOutcome::Applied
        );
        assert_eq!(sync.book().best_bid().unwrap().price, dec!(100));
        assert!(sync.book().best_ask().is_none());
    }

    #[test]
    fn binance_depth_sync_drops_events_finished_before_snapshot() {
        let mut sync = BinanceBookSync::<8>::default();
        sync.install_snapshot(&snapshot());
        assert_eq!(
            sync.apply_update(&update(90, 89, 100)).unwrap(),
            BinanceSyncOutcome::StaleDropped
        );
    }

    #[test]
    fn binance_depth_sync_rejects_non_overlapping_first_update() {
        let mut sync = BinanceBookSync::<8>::default();
        sync.install_snapshot(&snapshot());
        let err = sync.apply_update(&update(103, 102, 103)).unwrap_err();
        assert!(matches!(
            err,
            BinanceSyncError::FirstUpdateDoesNotOverlapSnapshot { .. }
        ));
    }

    #[test]
    fn binance_depth_sync_rejects_pu_mismatch_after_sync() {
        let mut sync = BinanceBookSync::<8>::default();
        sync.install_snapshot(&snapshot());
        sync.apply_update(&update(99, 98, 102)).unwrap();
        let err = sync.apply_update(&update(104, 103, 104)).unwrap_err();
        assert_eq!(
            err,
            BinanceSyncError::ContinuityGap {
                previous: Some(103),
                expected: 102,
            }
        );
    }

    #[test]
    fn parses_binance_mark_price_event() {
        let mut bytes = br#"{"e":"markPriceUpdate","E":1734567890000,"s":"BTCUSDT","p":"70123.4","i":"70120.1","P":"70125","r":"0.0001","T":1734576000000}"#
            .to_vec();
        let event: BinanceMarkPriceEvent = simd_json::serde::from_slice(&mut bytes).unwrap();
        assert_eq!(event.mark_price, dec!(70123.4));
        assert_eq!(event.funding_rate, dec!(0.0001));
        assert_eq!(event.next_funding_time_ms, 1_734_576_000_000);
    }

    #[tokio::test]
    #[ignore = "requires external Binance mainnet websocket access"]
    async fn binance_partial_book_mode_receives_mainnet_snapshots_without_rest() {
        let connector = BinanceMarketDataConnector::new(BinanceAdapterConfig {
            use_partial_book_snapshots: true,
            ..BinanceAdapterConfig::default()
        });
        let mut rx = connector
            .subscribe_l2(vec![Instrument::new(BINANCE_VENUE, "BTCUSDT")])
            .await
            .unwrap();
        let event = timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap()
            .unwrap();
        match event {
            MarketDataEvent::L2Snapshot { bids, asks, .. } => {
                assert!(!bids.is_empty());
                assert!(!asks.is_empty());
            }
            other => panic!("expected partial-book snapshot, got {other:?}"),
        }
        connector.close().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires external Binance testnet network access"]
    async fn binance_connector_receives_testnet_snapshot_and_depth_delta() {
        let connector = BinanceMarketDataConnector::new(BinanceAdapterConfig {
            rest_endpoint: "https://testnet.binancefuture.com".into(),
            public_ws_endpoint: "wss://stream.binancefuture.com/public/ws".into(),
            market_ws_endpoint: "wss://stream.binancefuture.com/market/ws".into(),
            ..BinanceAdapterConfig::default()
        });
        let mut rx = connector
            .subscribe_l2(vec![Instrument::new(BINANCE_VENUE, "BTCUSDT")])
            .await
            .unwrap();
        let mut saw_snapshot = false;
        let mut saw_delta = false;
        let mut saw_heartbeat_rtt = false;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && !(saw_snapshot && saw_delta && saw_heartbeat_rtt) {
            let event = timeout(Duration::from_secs(3), rx.recv())
                .await
                .unwrap()
                .unwrap();
            match event {
                MarketDataEvent::L2Snapshot { .. } => saw_snapshot = true,
                MarketDataEvent::L2Delta { .. } => saw_delta = true,
                MarketDataEvent::Disconnected { reason, .. } => {
                    panic!("unexpected disconnect: {reason}")
                }
                MarketDataEvent::MarkPrice { .. } => {}
                MarketDataEvent::Heartbeat { rtt_micros, .. } => {
                    saw_heartbeat_rtt |= rtt_micros.is_some();
                }
            }
        }
        assert!(saw_snapshot, "missing Binance testnet snapshot");
        assert!(
            saw_delta,
            "missing Binance testnet synchronized depth delta"
        );
        assert!(saw_heartbeat_rtt, "missing Binance websocket ping RTT");
        connector.close().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires external Binance network access"]
    async fn binance_mark_price_loop_receives_live_market_stream() {
        let config = BinanceAdapterConfig::default();
        let instrument = Instrument::new(BINANCE_VENUE, "BTCUSDT");
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(async move {
            let _ = run_binance_mark_price_once(&config, &instrument, &tx).await;
        });
        let event = timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(event, MarketDataEvent::MarkPrice { .. }));
        task.abort();
    }

    #[tokio::test]
    async fn invalid_binance_partial_book_depth_is_rejected_before_connecting() {
        let config = BinanceAdapterConfig {
            use_partial_book_snapshots: true,
            partial_book_depth: 50,
            ..BinanceAdapterConfig::default()
        };
        let instrument = Instrument::new(BINANCE_VENUE, "BTCUSDT");
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        let err = run_binance_depth_once(&config, &reqwest::Client::new(), &instrument, &tx)
            .await
            .unwrap_err();
        assert!(matches!(err, AdapterError::InvalidConfig(_)));
    }

    #[tokio::test]
    async fn binance_depth_loop_reports_disconnect_and_retries_automatically() {
        let config = BinanceAdapterConfig {
            public_ws_endpoint: "wss://127.0.0.1:1".into(),
            reconnect_delay_ms: 1,
            ..BinanceAdapterConfig::default()
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(run_binance_depth_loop(
            config,
            reqwest::Client::new(),
            Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            tx,
        ));
        for _ in 0..2 {
            let event = timeout(Duration::from_millis(500), rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(matches!(event, MarketDataEvent::Disconnected { .. }));
        }
        task.abort();
    }
}
