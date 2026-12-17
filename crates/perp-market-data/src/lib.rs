pub mod fast_depth;
pub mod fast_ingest;

pub use fast_depth::{
    decode_depth_update_simd, FastDepthUpdate, FrameArena, FrameArenaError, DEFAULT_DEPTH_CAPACITY,
};
pub use fast_ingest::{FastDepthIngestor, FastIngestError};
pub use perp_transport::Transport as MarketDataTransport;

use async_trait::async_trait;
use perp_core::{Instrument, LocalOrderBook, PriceLevel, Side, TimestampMs};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use thiserror::Error;
use tokio::sync::mpsc;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum MarketDataEvent {
    L2Snapshot {
        instrument: Instrument,
        bids: Vec<PriceLevel>,
        asks: Vec<PriceLevel>,
        sequence: Option<u64>,
        timestamp_ms: TimestampMs,
    },
    L2Delta {
        instrument: Instrument,
        side: Side,
        levels: Vec<PriceLevel>,
        sequence: Option<u64>,
        timestamp_ms: TimestampMs,
    },
    Heartbeat {
        venue: String,
        timestamp_ms: TimestampMs,
    },
    Disconnected {
        venue: String,
        reason: String,
        timestamp_ms: TimestampMs,
    },
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum MarketDataError {
    #[error("missing snapshot for {0}")]
    MissingSnapshot(String),
    #[error("sequence gap for {instrument}: expected {expected}, got {actual}")]
    SequenceGap {
        instrument: String,
        expected: u64,
        actual: u64,
    },
    #[error("connector error: {0}")]
    Connector(String),
}

#[derive(Default)]
pub struct OrderBookAssembler {
    books: HashMap<String, LocalOrderBook>,
}

impl OrderBookAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn book(&self, instrument: &Instrument) -> Option<&LocalOrderBook> {
        self.books.get(&book_key(instrument))
    }

    pub fn apply(
        &mut self,
        event: &MarketDataEvent,
    ) -> Result<Option<&LocalOrderBook>, MarketDataError> {
        match event {
            MarketDataEvent::L2Snapshot {
                instrument,
                bids,
                asks,
                sequence,
                timestamp_ms,
            } => {
                let book = self.books.entry(book_key(instrument)).or_default();
                book.apply_snapshot(
                    bids.iter().copied(),
                    asks.iter().copied(),
                    *sequence,
                    Some(*timestamp_ms),
                );
                Ok(self.books.get(&book_key(instrument)))
            }
            MarketDataEvent::L2Delta {
                instrument,
                side,
                levels,
                sequence,
                timestamp_ms,
            } => {
                let key = book_key(instrument);
                let book = self
                    .books
                    .get_mut(&key)
                    .ok_or_else(|| MarketDataError::MissingSnapshot(key.clone()))?;

                if let (Some(previous), Some(actual)) = (book.sequence, sequence) {
                    let expected = previous + 1;
                    if *actual != expected {
                        return Err(MarketDataError::SequenceGap {
                            instrument: key,
                            expected,
                            actual: *actual,
                        });
                    }
                }

                for level in levels {
                    book.apply_delta(*side, *level, *sequence, Some(*timestamp_ms));
                }
                Ok(self.books.get(&book_key(instrument)))
            }
            MarketDataEvent::Heartbeat { .. } | MarketDataEvent::Disconnected { .. } => Ok(None),
        }
    }
}

fn book_key(instrument: &Instrument) -> String {
    format!("{}:{}", instrument.venue, instrument.symbol)
}

#[derive(Clone, Debug)]
pub struct HeartbeatMonitor {
    timeout_ms: u64,
    last_message_at_ms: Option<TimestampMs>,
}

impl HeartbeatMonitor {
    pub fn new(timeout_ms: u64) -> Self {
        Self {
            timeout_ms,
            last_message_at_ms: None,
        }
    }

    pub fn observe(&mut self, timestamp_ms: TimestampMs) {
        self.last_message_at_ms = Some(timestamp_ms);
    }

    pub fn is_stale(&self, now_ms: TimestampMs) -> bool {
        match self.last_message_at_ms {
            Some(last) => now_ms.saturating_sub(last) > self.timeout_ms,
            None => true,
        }
    }
}

/// Connector boundary implemented by venue adapters. Implementations should
/// own websocket authentication, subscription replay, heartbeat and reconnect;
/// the engine consumes only normalized events from the returned channel.
#[async_trait]
pub trait MarketDataConnector: Send + Sync {
    async fn subscribe_l2(
        &self,
        instruments: Vec<Instrument>,
    ) -> Result<mpsc::Receiver<MarketDataEvent>, MarketDataError>;

    async fn close(&self) -> Result<(), MarketDataError> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn rejects_delta_before_snapshot() {
        let mut assembler = OrderBookAssembler::new();
        let instrument = Instrument::new("okx", "BTC-USDT-PERP");
        let err = assembler
            .apply(&MarketDataEvent::L2Delta {
                instrument,
                side: Side::Buy,
                levels: vec![PriceLevel::new(dec!(100.0), dec!(1.0))],
                sequence: Some(1),
                timestamp_ms: 1,
            })
            .unwrap_err();
        assert!(matches!(err, MarketDataError::MissingSnapshot(_)));
    }

    #[test]
    fn detects_sequence_gap() {
        let mut assembler = OrderBookAssembler::new();
        let instrument = Instrument::new("okx", "BTC-USDT-PERP");
        assembler
            .apply(&MarketDataEvent::L2Snapshot {
                instrument: instrument.clone(),
                bids: vec![PriceLevel::new(dec!(99.0), dec!(1.0))],
                asks: vec![PriceLevel::new(dec!(101.0), dec!(1.0))],
                sequence: Some(10),
                timestamp_ms: 1,
            })
            .unwrap();
        let err = assembler
            .apply(&MarketDataEvent::L2Delta {
                instrument,
                side: Side::Buy,
                levels: vec![PriceLevel::new(dec!(101.0), dec!(2.0))],
                sequence: Some(12),
                timestamp_ms: 2,
            })
            .unwrap_err();
        assert_eq!(
            err,
            MarketDataError::SequenceGap {
                instrument: "okx:BTC-USDT-PERP".into(),
                expected: 11,
                actual: 12,
            }
        );
    }

    #[test]
    fn heartbeat_goes_stale_after_timeout() {
        let mut monitor = HeartbeatMonitor::new(5_000);
        monitor.observe(10_000);
        assert!(!monitor.is_stale(14_999));
        assert!(monitor.is_stale(15_001));
    }
}
