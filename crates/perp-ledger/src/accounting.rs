use perp_core::{Price, Quantity, Side};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LedgerAction {
    Open,
    Close,
    Chase,
    Flatten,
}

pub fn action_for_client_order_id(client_order_id: &str) -> LedgerAction {
    if client_order_id.contains("-flatten-") {
        LedgerAction::Flatten
    } else if client_order_id.ends_with("-chase") {
        LedgerAction::Chase
    } else if client_order_id.contains("-close") || client_order_id.starts_with('c') {
        LedgerAction::Close
    } else {
        LedgerAction::Open
    }
}

pub fn round_trip_id_for_client_order_id(client_order_id: &str) -> String {
    let mut root = client_order_id;
    if let Some(index) = root.find("-flatten-") {
        root = &root[..index];
    } else if let Some(stripped) = root.strip_suffix("-chase") {
        root = stripped;
    } else if let Some(index) = root.find("-close") {
        root = &root[..index];
    }
    if let Some(stripped) = root.strip_suffix("l1").or_else(|| root.strip_suffix("l2")) {
        root = stripped;
    }
    root.to_owned()
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PositionAccount {
    pub signed_quantity: Quantity,
    pub avg_entry_price: Option<Price>,
    pub realized_pnl: Decimal,
    pub total_fee: Decimal,
    pub updated_at_ms: u64,
}

/// Applies one aggregate fill using weighted-average cost accounting. Positive
/// quantity is long, negative is short. Fees are tracked separately because
/// they are realized transaction costs rather than price PnL.
pub fn apply_fill_to_position(
    position: &mut PositionAccount,
    side: Side,
    quantity: Quantity,
    price: Price,
    fee: Decimal,
) -> Decimal {
    position.total_fee += fee;
    if quantity <= Decimal::ZERO || price <= Decimal::ZERO {
        return Decimal::ZERO;
    }

    let signed_fill = match side {
        Side::Buy => quantity,
        Side::Sell => -quantity,
    };
    let old_signed = position.signed_quantity;
    let mut realized = Decimal::ZERO;

    let same_sign = (old_signed > Decimal::ZERO && signed_fill > Decimal::ZERO)
        || (old_signed < Decimal::ZERO && signed_fill < Decimal::ZERO);
    if old_signed == Decimal::ZERO || same_sign {
        let old_abs = old_signed.abs();
        let fill_abs = signed_fill.abs();
        let total = old_abs + fill_abs;
        let old_price = position.avg_entry_price.unwrap_or(price);
        position.avg_entry_price = Some((old_price * old_abs + price * fill_abs) / total);
        position.signed_quantity = old_signed + signed_fill;
        return realized;
    }

    let close_qty = old_signed.abs().min(signed_fill.abs());
    let entry = position.avg_entry_price.unwrap_or(price);
    realized += if old_signed > Decimal::ZERO {
        (price - entry) * close_qty
    } else {
        (entry - price) * close_qty
    };

    let remaining_position = old_signed.abs() - close_qty;
    let remaining_fill = signed_fill.abs() - close_qty;
    if remaining_position > Decimal::ZERO {
        position.signed_quantity = if old_signed > Decimal::ZERO {
            remaining_position
        } else {
            -remaining_position
        };
        position.avg_entry_price = Some(entry);
    } else if remaining_fill > Decimal::ZERO {
        position.signed_quantity = if signed_fill > Decimal::ZERO {
            remaining_fill
        } else {
            -remaining_fill
        };
        position.avg_entry_price = Some(price);
    } else {
        position.signed_quantity = Decimal::ZERO;
        position.avg_entry_price = None;
    }
    position.realized_pnl += realized;
    realized
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn weighted_average_accounting_realizes_long_and_short_closes() {
        let mut position = PositionAccount::default();
        assert_eq!(
            apply_fill_to_position(&mut position, Side::Buy, dec!(2), dec!(100), dec!(0.2)),
            Decimal::ZERO
        );
        assert_eq!(position.avg_entry_price, Some(dec!(100)));
        assert_eq!(
            apply_fill_to_position(&mut position, Side::Sell, dec!(1), dec!(105), dec!(0.1)),
            dec!(5)
        );
        assert_eq!(position.signed_quantity, dec!(1));
        assert_eq!(position.realized_pnl, dec!(5));
        assert_eq!(position.total_fee, dec!(0.3));

        let mut short = PositionAccount::default();
        apply_fill_to_position(&mut short, Side::Sell, dec!(2), dec!(100), Decimal::ZERO);
        let pnl = apply_fill_to_position(&mut short, Side::Buy, dec!(1), dec!(104), Decimal::ZERO);
        assert_eq!(pnl, dec!(-4));
        assert_eq!(short.signed_quantity, dec!(-1));
    }

    #[test]
    fn client_order_ids_map_to_round_trip_actions() {
        assert_eq!(action_for_client_order_id("d000001l1"), LedgerAction::Open);
        assert_eq!(
            action_for_client_order_id("d000001l1-chase"),
            LedgerAction::Chase
        );
        assert_eq!(
            action_for_client_order_id("d000001l2-flatten-2"),
            LedgerAction::Flatten
        );
        assert_eq!(
            round_trip_id_for_client_order_id("d000001l2-flatten-2"),
            "d000001"
        );
    }
}
