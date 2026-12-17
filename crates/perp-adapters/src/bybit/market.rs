use arrayvec::{ArrayString, ArrayVec};
use async_trait::async_trait;
use perp_core::{Instrument, LocalOrderBook, PriceLevel, Side};
use perp_market_data::fast_depth::{Levels, U64Value};
use perp_market_data::{FrameArena, MarketDataConnector, MarketDataError, MarketDataEvent};
use perp_transport::{Transport, WssTransport};
use rust_decimal::Decimal;
use serde::de::{Error as DeError, IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::fmt;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::bybit::{BybitAdapterConfig, BYBIT_VENUE};
use crate::common::{unix_time_ms, AdapterError};

const BYBIT_DEPTH_LEVELS: usize = 256;

#[derive(Clone, Debug, PartialEq)]
pub struct BybitOrderBookData<const N: usize = BYBIT_DEPTH_LEVELS> {
    pub symbol: ArrayString<32>,
    pub update_id: u64,
    pub cross_sequence: u64,
    pub matching_engine_time_ms: u64,
    pub bids: ArrayVec<PriceLevel, N>,
    pub asks: ArrayVec<PriceLevel, N>,
}

impl<const N: usize> BybitOrderBookData<N> {
    pub fn apply_to_book(&self, book: &mut LocalOrderBook) {
        for level in &self.bids {
            book.apply_delta(
                Side::Sell,
                *level,
                Some(self.update_id),
                Some(self.matching_engine_time_ms),
            );
        }
        for level in &self.asks {
            book.apply_delta(
                Side::Buy,
                *level,
                Some(self.update_id),
                Some(self.matching_engine_time_ms),
            );
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum BybitOrderBookMessage<const N: usize = BYBIT_DEPTH_LEVELS> {
    Snapshot(BybitOrderBookData<N>),
    Delta(BybitOrderBookData<N>),
}

pub fn decode_bybit_orderbook_simd<const N: usize>(
    input: &mut [u8],
) -> Result<BybitOrderBookMessage<N>, simd_json::Error> {
    simd_json::serde::from_slice(input)
}

impl<'de, const N: usize> Deserialize<'de> for BybitOrderBookMessage<N> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(BybitOuterVisitor::<N> { _private: () })
    }
}

struct BybitOuterVisitor<const N: usize> {
    _private: (),
}

impl<'de, const N: usize> Visitor<'de> for BybitOuterVisitor<N> {
    type Value = BybitOrderBookMessage<N>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a Bybit V5 orderbook websocket frame")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut kind = None;
        let mut outer_ts = None;
        let mut outer_cts = None;
        let mut data = None;
        while let Some(key) = map.next_key::<&str>()? {
            match key {
                "type" => kind = Some(map.next_value::<ArrayString<16>>()?),
                "ts" => outer_ts = Some(map.next_value::<U64Value>()?.0),
                "cts" => outer_cts = Some(map.next_value::<U64Value>()?.0),
                "data" => data = Some(map.next_value::<BybitData<N>>()?),
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        let mut data = data.ok_or_else(|| A::Error::missing_field("data"))?.0;
        data.matching_engine_time_ms = outer_cts.or(outer_ts).unwrap_or_default();
        match kind.as_deref() {
            Some("snapshot") => Ok(BybitOrderBookMessage::Snapshot(data)),
            Some("delta") => Ok(BybitOrderBookMessage::Delta(data)),
            Some(other) => Err(A::Error::custom(format!(
                "unsupported Bybit orderbook type {other}"
            ))),
            None => Err(A::Error::missing_field("type")),
        }
    }
}

struct BybitData<const N: usize>(BybitOrderBookData<N>);

impl<'de, const N: usize> Deserialize<'de> for BybitData<N> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(BybitDataVisitor::<N> { _private: () })
    }
}

struct BybitDataVisitor<const N: usize> {
    _private: (),
}

impl<'de, const N: usize> Visitor<'de> for BybitDataVisitor<N> {
    type Value = BybitData<N>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Bybit orderbook data")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut symbol = None;
        let mut update_id = None;
        let mut cross_sequence = None;
        let mut bids = None;
        let mut asks = None;
        while let Some(key) = map.next_key::<&str>()? {
            match key {
                "s" => symbol = Some(map.next_value::<ArrayString<32>>()?),
                "u" => update_id = Some(map.next_value::<U64Value>()?.0),
                "seq" => cross_sequence = Some(map.next_value::<U64Value>()?.0),
                "b" => bids = Some(map.next_value::<Levels<N>>()?.0),
                "a" => asks = Some(map.next_value::<Levels<N>>()?.0),
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(BybitData(BybitOrderBookData {
            symbol: symbol.ok_or_else(|| A::Error::missing_field("s"))?,
            update_id: update_id.ok_or_else(|| A::Error::missing_field("u"))?,
            cross_sequence: cross_sequence.ok_or_else(|| A::Error::missing_field("seq"))?,
            matching_engine_time_ms: 0,
            bids: bids.unwrap_or_default(),
            asks: asks.unwrap_or_default(),
        }))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BybitSyncOutcome {
    SnapshotInstalled,
    DeltaApplied,
    StaleDropped,
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum BybitSyncError {
    #[error("missing initial Bybit orderbook snapshot")]
    MissingSnapshot,
    #[error("Bybit update-id gap: expected {expected}, got {actual}")]
    UpdateGap { expected: u64, actual: u64 },
    #[error("Bybit cross-sequence regressed: previous {previous}, got {actual}")]
    SequenceRegression { previous: u64, actual: u64 },
    #[error("Bybit stream reset with u=1 delta; snapshot resubscribe required")]
    ResetDelta,
}

pub struct BybitBookSync<const N: usize = BYBIT_DEPTH_LEVELS> {
    book: LocalOrderBook,
    last_update_id: Option<u64>,
    last_cross_sequence: Option<u64>,
}

impl<const N: usize> Default for BybitBookSync<N> {
    fn default() -> Self {
        Self {
            book: LocalOrderBook::new(),
            last_update_id: None,
            last_cross_sequence: None,
        }
    }
}

impl<const N: usize> BybitBookSync<N> {
    pub fn book(&self) -> &LocalOrderBook {
        &self.book
    }

    pub fn apply(
        &mut self,
        message: &BybitOrderBookMessage<N>,
    ) -> Result<BybitSyncOutcome, BybitSyncError> {
        match message {
            BybitOrderBookMessage::Snapshot(data) => {
                self.book.apply_snapshot(
                    data.bids.iter().copied(),
                    data.asks.iter().copied(),
                    Some(data.update_id),
                    Some(data.matching_engine_time_ms),
                );
                self.last_update_id = Some(data.update_id);
                self.last_cross_sequence = Some(data.cross_sequence);
                Ok(BybitSyncOutcome::SnapshotInstalled)
            }
            BybitOrderBookMessage::Delta(data) => {
                let last_update = self.last_update_id.ok_or(BybitSyncError::MissingSnapshot)?;
                if data.update_id == 1 {
                    return Err(BybitSyncError::ResetDelta);
                }
                if data.update_id <= last_update {
                    return Ok(BybitSyncOutcome::StaleDropped);
                }
                let expected = last_update + 1;
                if data.update_id != expected {
                    return Err(BybitSyncError::UpdateGap {
                        expected,
                        actual: data.update_id,
                    });
                }
                if let Some(previous_seq) = self.last_cross_sequence {
                    if data.cross_sequence < previous_seq {
                        return Err(BybitSyncError::SequenceRegression {
                            previous: previous_seq,
                            actual: data.cross_sequence,
                        });
                    }
                }
                data.apply_to_book(&mut self.book);
                self.last_update_id = Some(data.update_id);
                self.last_cross_sequence = Some(data.cross_sequence);
                Ok(BybitSyncOutcome::DeltaApplied)
            }
        }
    }
}

pub struct BybitMarketDataConnector {
    config: BybitAdapterConfig,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl BybitMarketDataConnector {
    pub fn new(config: BybitAdapterConfig) -> Self {
        Self {
            config,
            tasks: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl MarketDataConnector for BybitMarketDataConnector {
    async fn subscribe_l2(
        &self,
        instruments: Vec<Instrument>,
    ) -> Result<tokio::sync::mpsc::Receiver<MarketDataEvent>, MarketDataError> {
        let (tx, rx) = tokio::sync::mpsc::channel(4096);
        let mut tasks = self.tasks.lock().unwrap();
        for instrument in instruments {
            tasks.push(tokio::spawn(run_bybit_public_loop(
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

async fn run_bybit_public_loop(
    config: BybitAdapterConfig,
    instrument: Instrument,
    tx: tokio::sync::mpsc::Sender<MarketDataEvent>,
) {
    loop {
        if let Err(err) = run_bybit_public_once(&config, &instrument, &tx).await {
            let _ = tx
                .send(MarketDataEvent::Disconnected {
                    venue: BYBIT_VENUE.into(),
                    reason: err.to_string(),
                    timestamp_ms: unix_time_ms(),
                })
                .await;
            sleep(Duration::from_millis(config.reconnect_delay_ms)).await;
        }
    }
}

fn websocket_topic(frame: &str) -> Option<&str> {
    let key = frame.find("\"topic\"")?;
    let mut cursor = key + "\"topic\"".len();
    let bytes = frame.as_bytes();
    while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
        cursor += 1;
    }
    if bytes.get(cursor) != Some(&b':') {
        return None;
    }
    cursor += 1;
    while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
        cursor += 1;
    }
    if bytes.get(cursor) != Some(&b'\"') {
        return None;
    }
    cursor += 1;
    let end = frame[cursor..].find('\"')? + cursor;
    Some(&frame[cursor..end])
}

async fn run_bybit_public_once(
    config: &BybitAdapterConfig,
    instrument: &Instrument,
    tx: &tokio::sync::mpsc::Sender<MarketDataEvent>,
) -> Result<(), AdapterError> {
    let mut transport = WssTransport::new(config.public_ws_endpoint.clone(), config.tcp);
    transport.connect().await?;
    let subscribe = format!(
        r#"{{"op":"subscribe","args":["orderbook.{}.{}","tickers.{}"]}}"#,
        config.orderbook_depth, instrument.symbol, instrument.symbol
    );
    transport.send(subscribe.as_bytes()).await?;

    let mut sync = BybitBookSync::<BYBIT_DEPTH_LEVELS>::default();
    let mut arena = FrameArena::new(64, 64 * 1024);
    let mut ping_sent_at: Option<Instant> = None;
    let mut last_ping_started = Instant::now() - Duration::from_secs(60);
    loop {
        if ping_sent_at.is_none() && last_ping_started.elapsed() >= Duration::from_secs(5) {
            transport.send(br#"{"op":"ping"}"#).await?;
            ping_sent_at = Some(Instant::now());
            last_ping_started = Instant::now();
        }

        let slot = arena.next_slot();
        let read = match timeout(
            Duration::from_millis(config.heartbeat_timeout_ms.max(2_000)),
            transport.recv(slot),
        )
        .await
        {
            Ok(result) => result?,
            Err(_) => {
                return Err(AdapterError::ResyncRequired(
                    "Bybit public websocket heartbeat timed out".into(),
                ))
            }
        };
        let frame = &mut slot[..read];
        let (is_pong, is_ticker, is_orderbook) = {
            let frame_str =
                std::str::from_utf8(frame).map_err(|err| AdapterError::Json(err.to_string()))?;
            let topic = websocket_topic(frame_str);
            (
                frame_str.contains(r#""op":"pong""#)
                    || (frame_str.contains("ret_msg") && frame_str.contains("pong")),
                topic.is_some_and(|topic| topic.starts_with("tickers.")),
                topic.is_some_and(|topic| topic.starts_with("orderbook.")),
            )
        };

        if is_pong {
            if let Some(sent_at) = ping_sent_at.take() {
                let _ = tx
                    .send(MarketDataEvent::Heartbeat {
                        venue: BYBIT_VENUE.into(),
                        timestamp_ms: unix_time_ms(),
                        rtt_micros: Some(sent_at.elapsed().as_micros() as u64),
                    })
                    .await;
            }
            continue;
        }
        if is_ticker {
            let ticker: BybitTickerFrame = simd_json::serde::from_slice(frame)
                .map_err(|err| AdapterError::Json(err.to_string()))?;
            if let Some(mark_price) = ticker.data.mark_price {
                let _ = tx
                    .send(MarketDataEvent::MarkPrice {
                        instrument: instrument.clone(),
                        mark_price,
                        funding_rate: ticker.data.funding_rate,
                        next_funding_time_ms: ticker
                            .data
                            .next_funding_time_ms
                            .and_then(|value| value.parse().ok()),
                        timestamp_ms: ticker.ts,
                    })
                    .await;
            }
            continue;
        }
        if !is_orderbook {
            continue;
        }

        let message = decode_bybit_orderbook_simd::<BYBIT_DEPTH_LEVELS>(frame)
            .map_err(|err| AdapterError::Json(err.to_string()))?;
        let data = match &message {
            BybitOrderBookMessage::Snapshot(data) | BybitOrderBookMessage::Delta(data) => data,
        };
        if data.symbol.as_str() != instrument.symbol {
            continue;
        }
        let outcome = sync
            .apply(&message)
            .map_err(|err| AdapterError::ResyncRequired(err.to_string()))?;

        match (outcome, message) {
            (BybitSyncOutcome::SnapshotInstalled, BybitOrderBookMessage::Snapshot(data)) => {
                let _ = tx
                    .send(MarketDataEvent::L2Snapshot {
                        instrument: instrument.clone(),
                        bids: data.bids.iter().copied().collect(),
                        asks: data.asks.iter().copied().collect(),
                        sequence: Some(data.update_id),
                        timestamp_ms: data.matching_engine_time_ms,
                    })
                    .await;
            }
            (BybitSyncOutcome::DeltaApplied, BybitOrderBookMessage::Delta(data)) => {
                if !data.bids.is_empty() {
                    let _ = tx
                        .send(MarketDataEvent::L2Delta {
                            instrument: instrument.clone(),
                            side: Side::Sell,
                            levels: data.bids.iter().copied().collect(),
                            sequence: Some(data.update_id),
                            timestamp_ms: data.matching_engine_time_ms,
                        })
                        .await;
                }
                if !data.asks.is_empty() {
                    let _ = tx
                        .send(MarketDataEvent::L2Delta {
                            instrument: instrument.clone(),
                            side: Side::Buy,
                            levels: data.asks.iter().copied().collect(),
                            sequence: Some(data.update_id),
                            timestamp_ms: data.matching_engine_time_ms,
                        })
                        .await;
                }
            }
            (BybitSyncOutcome::StaleDropped, _) => {}
            _ => {}
        }
    }
}

#[derive(Debug, Deserialize)]
struct BybitTickerFrame {
    ts: u64,
    data: BybitTickerData,
}

#[derive(Debug, Deserialize)]
struct BybitTickerData {
    #[serde(rename = "markPrice")]
    mark_price: Option<Decimal>,
    #[serde(rename = "fundingRate")]
    funding_rate: Option<Decimal>,
    #[serde(rename = "nextFundingTime")]
    next_funding_time_ms: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn frame(kind: &str, u: u64, seq: u64, bids: &str, asks: &str) -> Vec<u8> {
        format!(
            r#"{{"topic":"orderbook.50.BTCUSDT","type":"{kind}","ts":1000,"data":{{"s":"BTCUSDT","b":{bids},"a":{asks},"u":{u},"seq":{seq}}},"cts":999}}"#
        )
        .into_bytes()
    }

    #[test]
    fn decodes_bybit_snapshot_without_heap_level_storage() {
        let mut bytes = frame(
            "snapshot",
            10,
            500,
            r#"[["30000.1","1.5"]]"#,
            r#"[["30001.1","2.0"]]"#,
        );
        let message = decode_bybit_orderbook_simd::<4>(&mut bytes).unwrap();
        let BybitOrderBookMessage::Snapshot(data) = message else {
            panic!("expected snapshot")
        };
        assert_eq!(data.symbol.as_str(), "BTCUSDT");
        assert_eq!(data.update_id, 10);
        assert_eq!(data.cross_sequence, 500);
        assert_eq!(data.bids[0].price, dec!(30000.1));
        assert_eq!(data.asks[0].quantity, dec!(2.0));
    }

    #[test]
    fn bybit_book_sync_applies_snapshot_then_consecutive_delta() {
        let mut sync = BybitBookSync::<4>::default();
        let mut snapshot = frame(
            "snapshot",
            10,
            500,
            r#"[["30000","1"]]"#,
            r#"[["30001","1"]]"#,
        );
        let snapshot_message = decode_bybit_orderbook_simd::<4>(&mut snapshot).unwrap();
        assert_eq!(
            sync.apply(&snapshot_message).unwrap(),
            BybitSyncOutcome::SnapshotInstalled
        );

        let mut delta = frame("delta", 11, 510, r#"[["30000","0"]]"#, "[]");
        let delta_message = decode_bybit_orderbook_simd::<4>(&mut delta).unwrap();
        assert_eq!(
            sync.apply(&delta_message).unwrap(),
            BybitSyncOutcome::DeltaApplied
        );
        assert!(sync.book().best_bid().is_none());
        assert_eq!(sync.book().best_ask().unwrap().price, dec!(30001));
    }

    #[test]
    fn bybit_book_sync_rejects_update_gap_and_sequence_regression() {
        let mut sync = BybitBookSync::<4>::default();
        let mut snapshot = frame("snapshot", 10, 500, "[]", "[]");
        let snapshot_message = decode_bybit_orderbook_simd::<4>(&mut snapshot).unwrap();
        sync.apply(&snapshot_message).unwrap();

        let mut gap = frame("delta", 12, 510, "[]", "[]");
        let gap_message = decode_bybit_orderbook_simd::<4>(&mut gap).unwrap();
        assert_eq!(
            sync.apply(&gap_message).unwrap_err(),
            BybitSyncError::UpdateGap {
                expected: 11,
                actual: 12
            }
        );

        let mut regression = frame("delta", 11, 499, "[]", "[]");
        let regression_message = decode_bybit_orderbook_simd::<4>(&mut regression).unwrap();
        assert_eq!(
            sync.apply(&regression_message).unwrap_err(),
            BybitSyncError::SequenceRegression {
                previous: 500,
                actual: 499
            }
        );
    }

    #[test]
    fn bybit_book_sync_requires_snapshot_before_delta() {
        let mut sync = BybitBookSync::<4>::default();
        let mut delta = frame("delta", 11, 510, "[]", "[]");
        let delta_message = decode_bybit_orderbook_simd::<4>(&mut delta).unwrap();
        assert_eq!(
            sync.apply(&delta_message).unwrap_err(),
            BybitSyncError::MissingSnapshot
        );
    }

    #[test]
    fn subscription_ack_is_not_misclassified_as_orderbook_or_ticker_data() {
        let ack = r#"{"success":true,"ret_msg":"","conn_id":"abc","op":"subscribe","args":["orderbook.50.BTCUSDT","tickers.BTCUSDT"]}"#;
        assert_eq!(websocket_topic(ack), None);
        assert_eq!(
            websocket_topic(r#"{"topic":"orderbook.50.BTCUSDT","type":"snapshot"}"#),
            Some("orderbook.50.BTCUSDT")
        );
        assert_eq!(
            websocket_topic(r#"{ "topic" : "tickers.BTCUSDT", "type":"snapshot"}"#),
            Some("tickers.BTCUSDT")
        );
    }

    #[test]
    fn parses_bybit_ticker_mark_and_funding() {
        let mut bytes = br#"{"topic":"tickers.BTCUSDT","type":"snapshot","ts":1734567890000,"data":{"symbol":"BTCUSDT","markPrice":"70123.4","fundingRate":"0.0001","nextFundingTime":"1734576000000"}}"#
            .to_vec();
        let ticker: BybitTickerFrame = simd_json::serde::from_slice(&mut bytes).unwrap();
        assert_eq!(ticker.data.mark_price, Some(dec!(70123.4)));
        assert_eq!(ticker.data.funding_rate, Some(dec!(0.0001)));
        assert_eq!(
            ticker.data.next_funding_time_ms.as_deref(),
            Some("1734576000000")
        );
    }

    #[tokio::test]
    #[ignore = "requires external Bybit network access"]
    async fn bybit_public_connector_receives_live_orderbook_and_ticker() {
        let connector = BybitMarketDataConnector::new(BybitAdapterConfig::default());
        let mut rx = connector
            .subscribe_l2(vec![Instrument::new(BYBIT_VENUE, "BTCUSDT")])
            .await
            .unwrap();
        let mut saw_orderbook = false;
        let mut saw_ticker = false;
        let mut saw_heartbeat_rtt = false;
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline && !(saw_orderbook && saw_ticker && saw_heartbeat_rtt) {
            let event = timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap()
                .unwrap();
            match event {
                MarketDataEvent::L2Snapshot { .. } | MarketDataEvent::L2Delta { .. } => {
                    saw_orderbook = true;
                }
                MarketDataEvent::MarkPrice { .. } => saw_ticker = true,
                MarketDataEvent::Disconnected { reason, .. } => {
                    panic!("unexpected disconnect: {reason}")
                }
                MarketDataEvent::Heartbeat { rtt_micros, .. } => {
                    saw_heartbeat_rtt |= rtt_micros.is_some();
                }
            }
        }
        assert!(saw_orderbook, "missing live Bybit orderbook event");
        assert!(saw_ticker, "missing live Bybit ticker event");
        assert!(saw_heartbeat_rtt, "missing live Bybit application-ping RTT");
        connector.close().await.unwrap();
    }

    #[tokio::test]
    async fn bybit_public_loop_reports_disconnect_and_retries_automatically() {
        let config = BybitAdapterConfig {
            public_ws_endpoint: "wss://127.0.0.1:1".into(),
            reconnect_delay_ms: 1,
            ..BybitAdapterConfig::default()
        };
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        let task = tokio::spawn(run_bybit_public_loop(
            config,
            Instrument::new(BYBIT_VENUE, "BTCUSDT"),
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
