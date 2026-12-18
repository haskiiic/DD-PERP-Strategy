use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub type Quantity = Decimal;
pub type Price = Decimal;
pub type Notional = Decimal;
pub type TimestampMs = u64;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Venue(pub String);

impl Venue {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }
}

impl std::fmt::Display for Venue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Instrument {
    pub venue: Venue,
    pub symbol: String,
}

impl Instrument {
    pub fn new(venue: impl Into<String>, symbol: impl Into<String>) -> Self {
        Self {
            venue: Venue::new(venue),
            symbol: symbol.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    pub fn opposite(self) -> Self {
        match self {
            Self::Buy => Self::Sell,
            Self::Sell => Self::Buy,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderType {
    Limit,
    Market,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TimeInForce {
    ImmediateOrCancel,
    FillOrKill,
    GoodTillCancel,
    PostOnly,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OrderRequest {
    pub client_order_id: String,
    pub instrument: Instrument,
    pub side: Side,
    pub order_type: OrderType,
    pub time_in_force: TimeInForce,
    pub quantity: Quantity,
    pub limit_price: Option<Price>,
    /// Local executable/mark price estimate used only for pre-flight notional
    /// validation and risk decisions. Venue codecs never transmit this field.
    pub reference_price: Option<Price>,
    pub reduce_only: bool,
    pub created_at_ms: TimestampMs,
}

impl OrderRequest {
    pub fn reverse_market(
        &self,
        client_order_id: impl Into<String>,
        quantity: Quantity,
        created_at_ms: TimestampMs,
    ) -> Self {
        Self {
            client_order_id: client_order_id.into(),
            instrument: self.instrument.clone(),
            side: self.side.opposite(),
            order_type: OrderType::Market,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity,
            limit_price: None,
            reference_price: self.limit_price.or(self.reference_price),
            reduce_only: true,
            created_at_ms,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderStatus {
    Accepted,
    PartiallyFilled,
    Filled,
    Cancelled,
    Rejected,
    Expired,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Fill {
    pub quantity: Quantity,
    pub price: Price,
    pub fee: Notional,
    pub fee_asset: Option<String>,
    pub liquidity: Option<String>,
    pub transact_time_ms: TimestampMs,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExecutionReport {
    pub client_order_id: String,
    pub exchange_order_id: Option<String>,
    pub instrument: Instrument,
    pub side: Side,
    pub status: OrderStatus,
    pub ordered_quantity: Quantity,
    pub filled_quantity: Quantity,
    pub average_fill_price: Option<Price>,
    pub total_fee: Notional,
    pub fills: Vec<Fill>,
    pub reject_reason: Option<String>,
    pub exchange_timestamp_ms: TimestampMs,
    pub received_timestamp_ms: TimestampMs,
}

impl ExecutionReport {
    pub fn is_complete(&self) -> bool {
        self.status == OrderStatus::Filled || self.filled_quantity >= self.ordered_quantity
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Signal {
    pub signal_id: String,
    pub long_instrument: Instrument,
    pub short_instrument: Instrument,
    pub target_notional: Notional,
    pub buy_vwap: Price,
    pub sell_vwap: Price,
    /// Side-aware IOC protection prices derived from marginal visible depth.
    pub buy_limit_price: Price,
    pub sell_limit_price: Price,
    pub gross_spread: Price,
    pub taker_fee_cost: Price,
    pub slippage_buffer: Price,
    pub net_spread: Price,
    pub predicted_funding_edge: Decimal,
    pub created_at_ms: TimestampMs,
}

impl Signal {
    pub fn is_actionable(&self, min_net_spread: Price) -> bool {
        self.net_spread >= min_net_spread
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct InstrumentFilters {
    pub tick_size: Price,
    pub step_size: Quantity,
    pub min_qty: Quantity,
    pub min_notional: Notional,
}

impl InstrumentFilters {
    pub fn valid(&self) -> bool {
        self.tick_size > Decimal::ZERO
            && self.step_size > Decimal::ZERO
            && self.min_qty > Decimal::ZERO
            && self.min_notional >= Decimal::ZERO
    }
}

#[derive(Clone, Debug, Default)]
pub struct InstrumentCatalog {
    filters: std::collections::HashMap<Instrument, InstrumentFilters>,
}

impl InstrumentCatalog {
    pub fn insert(
        &mut self,
        venue: impl Into<String>,
        symbol: impl Into<String>,
        filters: InstrumentFilters,
    ) {
        self.filters.insert(Instrument::new(venue, symbol), filters);
    }

    pub fn get(&self, instrument: &Instrument) -> Option<InstrumentFilters> {
        self.filters.get(instrument).copied()
    }

    pub fn contains(&self, venue: &str, symbol: &str) -> bool {
        self.filters
            .contains_key(&Instrument::new(venue.to_owned(), symbol.to_owned()))
    }

    pub fn len(&self) -> usize {
        self.filters.len()
    }

    pub fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub instrument: Instrument,
    pub signed_quantity: Quantity,
    pub entry_price: Option<Price>,
    pub mark_price: Price,
    pub liquidation_price: Option<Price>,
    pub margin_ratio: Decimal,
    pub isolated_margin: Notional,
    pub adl_percentile: Option<Decimal>,
    pub updated_at_ms: TimestampMs,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RiskMetrics {
    pub positions: Vec<PositionSnapshot>,
    pub worst_liquidation_buffer: Option<Decimal>,
    pub max_adl_percentile: Option<Decimal>,
    pub margin_call_active: bool,
    pub circuit_breaker_open: bool,
    pub updated_at_ms: TimestampMs,
}
