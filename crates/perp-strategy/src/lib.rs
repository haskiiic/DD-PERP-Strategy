use perp_core::{Instrument, LocalOrderBook, Side, Signal, TimestampMs, VwapResult};
use rust_decimal::Decimal;
use thiserror::Error;

#[derive(Clone, Debug)]
pub struct SpreadModelConfig {
    pub target_notional: Decimal,
    pub sell_taker_fee_rate: Decimal,
    pub buy_taker_fee_rate: Decimal,
    pub slippage_buffer: Decimal,
    pub min_net_spread: Decimal,
    pub predicted_funding_edge: Decimal,
}

#[derive(Clone, Debug, Error, PartialEq)]
pub enum SpreadModelError {
    #[error("sell depth incomplete at {venue}: covered {covered}/{target}")]
    IncompleteSellDepth {
        venue: String,
        covered: Decimal,
        target: Decimal,
    },
    #[error("buy depth incomplete at {venue}: covered {covered}/{target}")]
    IncompleteBuyDepth {
        venue: String,
        covered: Decimal,
        target: Decimal,
    },
    #[error("book error: {0}")]
    Book(String),
}

/// Converts two independent venue books into an executable spread signal.
/// Mid-price is deliberately absent: both prices are target-notional VWAPs
/// obtained by walking visible L2 depth.
pub struct SpreadSignalEngine {
    config: SpreadModelConfig,
}

impl SpreadSignalEngine {
    pub fn new(config: SpreadModelConfig) -> Self {
        Self { config }
    }

    pub fn evaluate(
        &self,
        sell_instrument: &Instrument,
        sell_book: &LocalOrderBook,
        buy_instrument: &Instrument,
        buy_book: &LocalOrderBook,
        signal_id: impl Into<String>,
        now_ms: TimestampMs,
    ) -> Result<Signal, SpreadModelError> {
        let sell = sell_book
            .vwap_for_taker(Side::Sell, self.config.target_notional)
            .map_err(|err| SpreadModelError::Book(err.to_string()))?;
        let buy = buy_book
            .vwap_for_taker(Side::Buy, self.config.target_notional)
            .map_err(|err| SpreadModelError::Book(err.to_string()))?;

        ensure_complete(&sell, sell_instrument, true)?;
        ensure_complete(&buy, buy_instrument, false)?;

        let gross_spread = sell.vwap - buy.vwap;
        let sell_fee_price = sell.vwap * self.config.sell_taker_fee_rate;
        let buy_fee_price = buy.vwap * self.config.buy_taker_fee_rate;
        let taker_fee_cost = sell_fee_price + buy_fee_price;
        let net_spread = gross_spread - taker_fee_cost - self.config.slippage_buffer;

        Ok(Signal {
            signal_id: signal_id.into(),
            long_instrument: buy_instrument.clone(),
            short_instrument: sell_instrument.clone(),
            target_notional: self.config.target_notional,
            buy_vwap: buy.vwap,
            sell_vwap: sell.vwap,
            // Initial IOCs use the marginal visible price exactly: it is a real
            // book price and therefore already tick-aligned. Extra aggressive
            // price improvement is left to the bounded chase order.
            buy_limit_price: buy.worst_price,
            sell_limit_price: sell.worst_price,
            gross_spread,
            taker_fee_cost,
            slippage_buffer: self.config.slippage_buffer,
            net_spread,
            predicted_funding_edge: self.config.predicted_funding_edge,
            created_at_ms: now_ms,
        })
    }

    pub fn is_actionable(&self, signal: &Signal) -> bool {
        signal.net_spread + signal.predicted_funding_edge >= self.config.min_net_spread
    }
}

fn ensure_complete(
    result: &VwapResult,
    instrument: &Instrument,
    is_sell: bool,
) -> Result<(), SpreadModelError> {
    if result.complete {
        return Ok(());
    }
    let venue = instrument.venue.to_string();
    if is_sell {
        Err(SpreadModelError::IncompleteSellDepth {
            venue,
            covered: result.filled_notional,
            target: result.target_notional,
        })
    } else {
        Err(SpreadModelError::IncompleteBuyDepth {
            venue,
            covered: result.filled_notional,
            target: result.target_notional,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::PriceLevel;
    use rust_decimal_macros::dec;

    fn book(bids: &[(Decimal, Decimal)], asks: &[(Decimal, Decimal)]) -> LocalOrderBook {
        let mut book = LocalOrderBook::new();
        book.apply_snapshot(
            bids.iter().map(|(p, q)| PriceLevel::new(*p, *q)),
            asks.iter().map(|(p, q)| PriceLevel::new(*p, *q)),
            None,
            None,
        );
        book
    }

    #[test]
    fn computes_net_spread_after_depth_fees_and_buffer() {
        let sell_book = book(&[(dec!(101.0), dec!(20.0))], &[(dec!(103.0), dec!(10.0))]);
        let buy_book = book(&[(dec!(99.0), dec!(10.0))], &[(dec!(100.0), dec!(20.0))]);
        let engine = SpreadSignalEngine::new(SpreadModelConfig {
            target_notional: dec!(1000.0),
            sell_taker_fee_rate: dec!(0.0005),
            buy_taker_fee_rate: dec!(0.0005),
            slippage_buffer: dec!(0.05),
            min_net_spread: dec!(0.0),
            predicted_funding_edge: dec!(0.0),
        });

        let signal = engine
            .evaluate(
                &Instrument::new("venue-a", "BTC-PERP"),
                &sell_book,
                &Instrument::new("venue-b", "BTC-PERP"),
                &buy_book,
                "s1",
                1,
            )
            .unwrap();

        assert_eq!(signal.sell_vwap, dec!(101.0));
        assert_eq!(signal.buy_vwap, dec!(100.0));
        assert_eq!(signal.gross_spread, dec!(1.0));
        assert_eq!(signal.taker_fee_cost, dec!(0.1005));
        assert_eq!(signal.net_spread, dec!(0.8495));
        assert_eq!(signal.buy_limit_price, dec!(100.0));
        assert_eq!(signal.sell_limit_price, dec!(101.0));
    }

    #[test]
    fn refuses_signal_when_target_depth_is_not_available() {
        let sell_book = book(&[(dec!(102.0), dec!(0.01))], &[(dec!(103.0), dec!(1.0))]);
        let buy_book = book(&[(dec!(99.0), dec!(1.0))], &[(dec!(100.0), dec!(10.0))]);
        let engine = SpreadSignalEngine::new(SpreadModelConfig {
            target_notional: dec!(1000.0),
            sell_taker_fee_rate: dec!(0.0005),
            buy_taker_fee_rate: dec!(0.0005),
            slippage_buffer: dec!(0.05),
            min_net_spread: dec!(0.0),
            predicted_funding_edge: dec!(0.0),
        });

        let err = engine
            .evaluate(
                &Instrument::new("venue-a", "BTC-PERP"),
                &sell_book,
                &Instrument::new("venue-b", "BTC-PERP"),
                &buy_book,
                "s1",
                1,
            )
            .unwrap_err();
        assert!(matches!(err, SpreadModelError::IncompleteSellDepth { .. }));
    }
}
