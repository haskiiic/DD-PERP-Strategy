pub mod fast_depth;
pub mod fast_ingest;

pub use fast_depth::{
    decode_depth_snapshot_simd, decode_depth_update_simd, DepthSnapshot, FastDepthUpdate,
    FrameArena, FrameArenaError, DEFAULT_DEPTH_CAPACITY,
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
        bids: Vec<PriceLevel>,
        asks: Vec<PriceLevel>,
        sequence: Option<u64>,
        timestamp_ms: TimestampMs,
    },
    MarkPrice {
        instrument: Instrument,
        mark_price: perp_core::Price,
        funding_rate: Option<rust_decimal::Decimal>,
        next_funding_time_ms: Option<TimestampMs>,
        timestamp_ms: TimestampMs,
    },
    Heartbeat {
        venue: String,
        timestamp_ms: TimestampMs,
        rtt_micros: Option<u64>,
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
    #[error("sequence regression for {instrument}: previous {previous}, got {actual}")]
    SequenceRegression {
        instrument: String,
        previous: u64,
        actual: u64,
    },
    #[error("connector error: {0}")]
    Connector(String),
}

#[derive(Default)]
pub struct OrderBookAssembler {
    // Nested lookup avoids allocating a `venue:symbol` key on every hot-path delta.
    // Strings are only cloned when a venue/symbol book is first initialized.
    books: HashMap<String, HashMap<String, LocalOrderBook>>,
}

impl OrderBookAssembler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn book(&self, instrument: &Instrument) -> Option<&LocalOrderBook> {
        self.books
            .get(instrument.venue.0.as_str())
            .and_then(|books| books.get(instrument.symbol.as_str()))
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
                let venue_books = self.books.entry(instrument.venue.0.clone()).or_default();
                let book = venue_books.entry(instrument.symbol.clone()).or_default();
                book.apply_snapshot(
                    bids.iter().copied(),
                    asks.iter().copied(),
                    *sequence,
                    Some(*timestamp_ms),
                );
                Ok(self.book(instrument))
            }
            MarketDataEvent::L2Delta {
                instrument,
                bids,
                asks,
                sequence,
                timestamp_ms,
            } => {
                let key = book_key(instrument);
                let book = self
                    .books
                    .get_mut(instrument.venue.0.as_str())
                    .and_then(|books| books.get_mut(instrument.symbol.as_str()))
                    .ok_or_else(|| MarketDataError::MissingSnapshot(key.clone()))?;

                // Venue connectors validate their native continuity rules
                // (Binance pu/u chaining, Bybit consecutive u + monotonic seq).
                // A websocket delta may carry bid and ask sides as separate
                // normalized events with the same final update id, and one
                // delta can legitimately aggregate multiple engine updates;
                // therefore this assembler rejects regressions only rather
                // than imposing a false `previous + 1` invariant.
                if let (Some(previous), Some(actual)) = (book.sequence, sequence) {
                    if *actual < previous {
                        return Err(MarketDataError::SequenceRegression {
                            instrument: key,
                            previous,
                            actual: *actual,
                        });
                    }
                }

                for level in bids {
                    book.apply_delta(Side::Sell, *level, *sequence, Some(*timestamp_ms));
                }
                for level in asks {
                    book.apply_delta(Side::Buy, *level, *sequence, Some(*timestamp_ms));
                }
                Ok(self.book(instrument))
            }
            MarketDataEvent::MarkPrice { .. }
            | MarketDataEvent::Heartbeat { .. }
            | MarketDataEvent::Disconnected { .. } => Ok(None),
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
                bids: vec![],
                asks: vec![PriceLevel::new(dec!(100.0), dec!(1.0))],
                sequence: Some(1),
                timestamp_ms: 1,
            })
            .unwrap_err();
        assert!(matches!(err, MarketDataError::MissingSnapshot(_)));
    }

    #[test]
    fn detects_sequence_regression_without_rejecting_equal_or_aggregated_ids() {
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
        assembler
            .apply(&MarketDataEvent::L2Delta {
                instrument: instrument.clone(),
                bids: vec![PriceLevel::new(dec!(99.0), dec!(2.0))],
                asks: vec![],
                sequence: Some(12),
                timestamp_ms: 2,
            })
            .unwrap();
        assembler
            .apply(&MarketDataEvent::L2Delta {
                instrument: instrument.clone(),
                bids: vec![],
                asks: vec![PriceLevel::new(dec!(101.0), dec!(2.0))],
                sequence: Some(12),
                timestamp_ms: 2,
            })
            .unwrap();

        let err = assembler
            .apply(&MarketDataEvent::L2Delta {
                instrument,
                bids: vec![],
                asks: vec![PriceLevel::new(dec!(101.0), dec!(2.0))],
                sequence: Some(11),
                timestamp_ms: 3,
            })
            .unwrap_err();
        assert_eq!(
            err,
            MarketDataError::SequenceRegression {
                instrument: "okx:BTC-USDT-PERP".into(),
                previous: 12,
                actual: 11,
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
