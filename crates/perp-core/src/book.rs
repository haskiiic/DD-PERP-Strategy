use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{btree_map, BTreeMap};
use thiserror::Error;

use crate::types::{Notional, Price, Quantity, Side, TimestampMs};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PriceLevel {
    pub price: Price,
    pub quantity: Quantity,
}

impl PriceLevel {
    pub fn new(price: Price, quantity: Quantity) -> Self {
        Self { price, quantity }
    }

    pub fn notional(&self) -> Notional {
        self.price * self.quantity
    }
}

enum TakerLevels<'a> {
    Buy(btree_map::Iter<'a, Price, Quantity>),
    Sell(std::iter::Rev<btree_map::Iter<'a, Price, Quantity>>),
}

impl<'a> Iterator for TakerLevels<'a> {
    type Item = (&'a Price, &'a Quantity);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Buy(iter) => iter.next(),
            Self::Sell(iter) => iter.next(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LocalOrderBook {
    pub bids: BTreeMap<Price, Quantity>,
    pub asks: BTreeMap<Price, Quantity>,
    pub sequence: Option<u64>,
    pub updated_at_ms: Option<TimestampMs>,
}

impl LocalOrderBook {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn apply_snapshot(
        &mut self,
        bids: impl IntoIterator<Item = PriceLevel>,
        asks: impl IntoIterator<Item = PriceLevel>,
        sequence: Option<u64>,
        updated_at_ms: Option<TimestampMs>,
    ) {
        self.bids.clear();
        self.asks.clear();
        for level in bids {
            self.insert_side(Side::Sell, level);
        }
        for level in asks {
            self.insert_side(Side::Buy, level);
        }
        self.sequence = sequence;
        self.updated_at_ms = updated_at_ms;
    }

    pub fn apply_delta(
        &mut self,
        side: Side,
        level: PriceLevel,
        sequence: Option<u64>,
        updated_at_ms: Option<TimestampMs>,
    ) {
        self.insert_side(side, level);
        if let Some(sequence) = sequence {
            self.sequence = Some(sequence);
        }
        if let Some(updated_at_ms) = updated_at_ms {
            self.updated_at_ms = Some(updated_at_ms);
        }
    }

    fn insert_side(&mut self, side: Side, level: PriceLevel) {
        let book_side = match side {
            Side::Buy => &mut self.asks,
            Side::Sell => &mut self.bids,
        };
        if level.quantity <= Decimal::ZERO {
            book_side.remove(&level.price);
        } else {
            book_side.insert(level.price, level.quantity);
        }
    }

    pub fn best_bid(&self) -> Option<PriceLevel> {
        self.bids
            .iter()
            .next_back()
            .map(|(price, quantity)| PriceLevel::new(*price, *quantity))
    }

    pub fn best_ask(&self) -> Option<PriceLevel> {
        self.asks
            .iter()
            .next()
            .map(|(price, quantity)| PriceLevel::new(*price, *quantity))
    }

    /// Computes the executable taker VWAP by walking real L2 depth until the
    /// target quote-currency notional is covered. Selling consumes bids;
    /// buying consumes asks. The result is marked incomplete when the visible
    /// depth cannot cover the full target.
    pub fn vwap_for_taker(
        &self,
        taker_side: Side,
        target_notional: Notional,
    ) -> Result<VwapResult, VwapError> {
        if target_notional <= Decimal::ZERO {
            return Err(VwapError::NonPositiveTargetNotional);
        }

        let levels = match taker_side {
            Side::Buy => TakerLevels::Buy(self.asks.iter()),
            Side::Sell => TakerLevels::Sell(self.bids.iter().rev()),
        };

        let mut remaining_notional = target_notional;
        let mut filled_quantity = Decimal::ZERO;
        let mut filled_notional = Decimal::ZERO;
        let mut levels_consumed = 0usize;
        let mut worst_price = None;

        for (price, available_quantity) in levels {
            if remaining_notional <= Decimal::ZERO {
                break;
            }
            if *available_quantity <= Decimal::ZERO || *price <= Decimal::ZERO {
                continue;
            }

            let level_notional = *price * *available_quantity;
            let take_notional = level_notional.min(remaining_notional);
            let take_quantity = take_notional / *price;

            filled_quantity += take_quantity;
            filled_notional += take_notional;
            remaining_notional -= take_notional;
            levels_consumed += 1;
            worst_price = Some(*price);
        }

        if filled_quantity <= Decimal::ZERO {
            return Err(VwapError::NoLiquidity);
        }

        Ok(VwapResult {
            side: taker_side,
            target_notional,
            filled_notional,
            filled_quantity,
            vwap: filled_notional / filled_quantity,
            worst_price: worst_price.expect("positive filled quantity implies a consumed level"),
            levels_consumed,
            complete: remaining_notional <= Decimal::ZERO,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VwapResult {
    pub side: Side,
    pub target_notional: Notional,
    pub filled_notional: Notional,
    pub filled_quantity: Quantity,
    pub vwap: Price,
    /// Marginal price of the deepest visible level required to cover the target.
    /// IOC limit orders must use this side-aware protection price rather than
    /// the average VWAP, because a single order limited at VWAP cannot consume
    /// worse-than-average tail depth.
    pub worst_price: Price,
    pub levels_consumed: usize,
    pub complete: bool,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum VwapError {
    #[error("target notional must be positive")]
    NonPositiveTargetNotional,
    #[error("order book side has no positive liquidity")]
    NoLiquidity,
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn levels(values: &[(Decimal, Decimal)]) -> Vec<PriceLevel> {
        values
            .iter()
            .map(|(p, q)| PriceLevel::new(*p, *q))
            .collect()
    }

    #[test]
    fn walks_asks_for_buy_vwap() {
        let mut book = LocalOrderBook::new();
        book.apply_snapshot(
            levels(&[(dec!(99.0), dec!(10.0))]),
            levels(&[
                (dec!(100.0), dec!(1.0)),
                (dec!(101.0), dec!(2.0)),
                (dec!(102.0), dec!(10.0)),
            ]),
            Some(1),
            Some(1),
        );

        let result = book.vwap_for_taker(Side::Buy, dec!(302.0)).unwrap();
        assert_eq!(result.filled_quantity, dec!(3.0));
        assert_eq!(result.vwap, dec!(100.66666666666666666666666667));
        assert_eq!(result.worst_price, dec!(101.0));
        assert_eq!(result.levels_consumed, 2);
        assert!(result.complete);
    }

    #[test]
    fn walks_bids_downwards_for_sell_vwap() {
        let mut book = LocalOrderBook::new();
        book.apply_snapshot(
            levels(&[
                (dec!(99.0), dec!(1.0)),
                (dec!(98.0), dec!(2.0)),
                (dec!(97.0), dec!(10.0)),
            ]),
            levels(&[(dec!(100.0), dec!(1.0))]),
            Some(1),
            Some(1),
        );

        let result = book.vwap_for_taker(Side::Sell, dec!(295.0)).unwrap();
        assert_eq!(result.filled_quantity, dec!(3.0));
        assert_eq!(result.vwap, dec!(98.33333333333333333333333333));
        assert_eq!(result.worst_price, dec!(98.0));
        assert_eq!(result.levels_consumed, 2);
        assert!(result.complete);
    }

    #[test]
    fn flags_incomplete_depth_instead_of_using_mid_price() {
        let mut book = LocalOrderBook::new();
        book.apply_snapshot(
            levels(&[(dec!(99.0), dec!(0.1))]),
            levels(&[(dec!(101.0), dec!(10.0))]),
            None,
            None,
        );

        let result = book.vwap_for_taker(Side::Sell, dec!(1000.0)).unwrap();
        assert!(!result.complete);
        assert_eq!(result.filled_notional, dec!(9.9));
    }

    #[test]
    fn zero_quantity_delta_removes_level() {
        let mut book = LocalOrderBook::new();
        book.apply_snapshot(
            levels(&[(dec!(99.0), dec!(1.0))]),
            levels(&[(dec!(101.0), dec!(1.0))]),
            None,
            None,
        );
        book.apply_delta(
            Side::Sell,
            PriceLevel::new(dec!(99.0), Decimal::ZERO),
            None,
            None,
        );
        assert!(book.best_bid().is_none());
    }
}
