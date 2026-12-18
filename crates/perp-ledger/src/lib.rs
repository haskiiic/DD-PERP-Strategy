pub mod accounting;
pub mod gateway;
pub mod storage;
pub mod worker;

pub use accounting::{
    action_for_client_order_id, apply_fill_to_position, round_trip_id_for_client_order_id,
    LedgerAction, PositionAccount,
};
pub use gateway::{timestamp_ns, LedgerExecutionGateway};
pub use storage::{
    query_aggregate_metrics, query_fill_records, LedgerAggregateMetrics, LedgerStorage, SqliteStore,
};
pub use worker::{
    format_ascii_reconciliation, Ledger, LedgerConfig, LedgerError, LedgerEvent, LedgerRecorder,
    LedgerSnapshot,
};

use perp_core::{Instrument, Price, Quantity, Side, TimestampMs};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type TimestampNs = u64;

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DecimalBreakdown {
    pub gross_pnl_usd: Decimal,
    pub total_fee_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub net_bps: Decimal,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeLegDetail {
    pub venue: String,
    pub side: Side,
    pub order_ids: Vec<String>,
    pub target_qty: Quantity,
    pub filled_qty: Quantity,
    pub avg_fill_price: Option<Price>,
    pub quote_notional: Decimal,
    pub fee_usd: Decimal,
    pub fee_asset: Option<String>,
    pub slippage_bps: Decimal,
}

impl TradeLegDetail {
    pub fn empty(venue: impl Into<String>, side: Side) -> Self {
        Self {
            venue: venue.into(),
            side,
            order_ids: Vec::new(),
            target_qty: Decimal::ZERO,
            filled_qty: Decimal::ZERO,
            avg_fill_price: None,
            quote_notional: Decimal::ZERO,
            fee_usd: Decimal::ZERO,
            fee_asset: None,
            slippage_bps: Decimal::ZERO,
        }
    }

    pub fn apply(&mut self, fill: &LedgerFillRecord) {
        let first_fill_for_order = !self
            .order_ids
            .iter()
            .any(|id| id == &fill.exchange_order_id);
        if first_fill_for_order {
            self.order_ids.push(fill.exchange_order_id.clone());
            self.target_qty += fill.target_qty;
        }
        let previous_notional = self.quote_notional;
        self.filled_qty += fill.filled_qty;
        self.quote_notional += fill.quote_notional;
        self.fee_usd += fill.fee_usd;
        if self.fee_asset.is_none() {
            self.fee_asset = fill.fee_asset.clone();
        }
        if self.quote_notional > Decimal::ZERO {
            self.avg_fill_price = Some(self.quote_notional / self.filled_qty.max(Decimal::ZERO));
        }
        if self.filled_qty > Decimal::ZERO {
            // Weighted by absolute quantity; negative bps means price improvement.
            let previous_weight = if previous_notional > Decimal::ZERO {
                self.filled_qty - fill.filled_qty
            } else {
                Decimal::ZERO
            };
            self.slippage_bps = (self.slippage_bps * previous_weight
                + fill.slippage_bps * fill.filled_qty)
                / self.filled_qty;
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TradeFillPair {
    pub action: LedgerAction,
    pub timestamp_ns: TimestampNs,
    pub legs: Vec<TradeLegDetail>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ArbitrageRoundTrip {
    pub round_trip_id: String,
    pub symbol: String,
    pub started_timestamp_ns: TimestampNs,
    pub ended_timestamp_ns: TimestampNs,
    pub final_state: String,
    #[serde(default)]
    pub fully_hedged: bool,
    pub actions: Vec<LedgerAction>,
    pub fill_pairs: Vec<TradeFillPair>,
    pub legs: Vec<TradeLegDetail>,
    pub fee_a: Decimal,
    pub fee_b: Decimal,
    pub slippage_bps_a: Decimal,
    pub slippage_bps_b: Decimal,
    /// Realized gross PnL produced by position-reducing fills in this atomic
    /// execution lifecycle. Open hedge inventory is intentionally not treated
    /// as realized PnL until a future close/flatten reduces it.
    pub gross_pnl_usd: Decimal,
    pub total_fee_usd: Decimal,
    pub net_pnl_usd: Decimal,
    pub net_bps: Decimal,
    /// Mark-independent spread captured by the currently matched open hedge:
    /// sell_avg - buy_avg times matched quantity. This is economic inventory
    /// edge, not realized PnL, and is exported separately for monitoring.
    pub hedged_spread_capture_usd: Decimal,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerFillRecord {
    pub round_trip_id: String,
    pub symbol: String,
    pub timestamp_ns: TimestampNs,
    pub action: LedgerAction,
    pub venue: String,
    pub side: Side,
    pub client_order_id: String,
    pub exchange_order_id: String,
    pub target_qty: Quantity,
    pub filled_qty: Quantity,
    pub avg_fill_price: Price,
    pub quote_notional: Decimal,
    pub fee_usd: Decimal,
    pub fee_asset: Option<String>,
    /// Non-quote fee amount that was not included in `fee_usd` because no
    /// deterministic venue conversion price was available (for example BNB fee rebates).
    pub unconverted_fee: Option<Decimal>,
    pub slippage_bps: Decimal,
    pub realized_gross_pnl_usd: Decimal,
    pub position_after_qty: Decimal,
    pub avg_entry_price_after: Option<Price>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct AccountSnapshot {
    pub venue: String,
    pub symbol: String,
    pub used_margin: Option<Decimal>,
    pub available_balance: Option<Decimal>,
    pub net_position_qty: Quantity,
    pub avg_entry_price: Option<Price>,
    pub mark_price: Option<Price>,
    pub unrealized_pnl: Decimal,
    pub realized_pnl: Decimal,
    pub updated_at_ms: TimestampMs,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LedgerMetrics {
    pub total_round_trips: u64,
    pub fully_hedged_round_trips: u64,
    pub chase_count: u64,
    pub flatten_count: u64,
    pub complete_hedge_rate_bps: Decimal,
    pub cumulative_net_pnl_usd: Decimal,
    pub average_net_bps: Decimal,
    /// Largest absolute loss of one completed round-trip lifecycle.
    pub max_single_drawdown_usd: Decimal,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StateSummary {
    pub generated_at_ms: TimestampMs,
    pub metrics: LedgerMetrics,
    pub accounts: BTreeMap<String, AccountSnapshot>,
    pub recent_trades: Vec<LedgerFillRecord>,
    pub dropped_events: u64,
}

pub fn adverse_slippage_bps(side: Side, benchmark: Price, fill: Price) -> Decimal {
    if benchmark <= Decimal::ZERO {
        return Decimal::ZERO;
    }
    let diff = match side {
        Side::Buy => fill - benchmark,
        Side::Sell => benchmark - fill,
    };
    diff / benchmark * Decimal::from(10_000u32)
}

pub fn instrument_key(instrument: &Instrument) -> String {
    format!("{}:{}", instrument.venue, instrument.symbol)
}
