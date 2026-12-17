use async_trait::async_trait;
use perp_core::{
    ExecutionReport, InstrumentCatalog, InstrumentFilters, OrderRequest, OrderType, Price,
    Quantity, Side,
};
use rust_decimal::Decimal;
use std::sync::Arc;
use thiserror::Error;

use crate::{ExecutionError, ExecutionGateway};

#[derive(Clone, Debug, Error, PartialEq)]
pub enum PrecisionError {
    #[error("missing instrument filters for {venue}:{symbol}")]
    MissingFilters { venue: String, symbol: String },
    #[error("invalid instrument filters for {venue}:{symbol}")]
    InvalidFilters { venue: String, symbol: String },
    #[error("order quantity must be positive")]
    NonPositiveQuantity,
    #[error("limit price must be positive")]
    NonPositivePrice,
    #[error("quantity truncates to zero at step {step_size}")]
    ZeroQuantityAfterRounding { step_size: Decimal },
    #[error("quantity {quantity} below minimum {min_qty}")]
    BelowMinQuantity { quantity: Decimal, min_qty: Decimal },
    #[error("market order min-notional validation requires reference_price")]
    MissingReferencePrice,
    #[error("notional {notional} below minimum {min_notional}")]
    BelowMinNotional {
        notional: Decimal,
        min_notional: Decimal,
    },
    #[error("decimal arithmetic overflow while computing {operation}")]
    ArithmeticOverflow { operation: &'static str },
}

/// Exact decimal quantizer. All arithmetic is performed on integer mantissas
/// after aligning decimal scales, so non-power-of-two/tenths steps such as
/// 0.03 cannot drift through binary or rounded-division artifacts.
pub fn quantize_down(value: Decimal, step: Decimal) -> Result<Decimal, PrecisionError> {
    quantize_integer_units(value, step, RoundingDirection::Down)
}

pub fn quantize_up(value: Decimal, step: Decimal) -> Result<Decimal, PrecisionError> {
    quantize_integer_units(value, step, RoundingDirection::Up)
}

#[derive(Clone, Copy)]
enum RoundingDirection {
    Down,
    Up,
}

fn quantize_integer_units(
    value: Decimal,
    step: Decimal,
    direction: RoundingDirection,
) -> Result<Decimal, PrecisionError> {
    if step <= Decimal::ZERO {
        return Err(PrecisionError::ArithmeticOverflow {
            operation: "quantize with non-positive step",
        });
    }
    let scale = value.scale().max(step.scale());
    let value_units = scaled_mantissa(value, scale)?;
    let step_units = scaled_mantissa(step, scale)?;
    if step_units <= 0 {
        return Err(PrecisionError::ArithmeticOverflow {
            operation: "quantize with non-positive step mantissa",
        });
    }
    let floor_units = value_units.div_euclid(step_units);
    let units = match direction {
        RoundingDirection::Down => floor_units,
        RoundingDirection::Up => {
            if value_units.rem_euclid(step_units) == 0 {
                floor_units
            } else {
                floor_units
                    .checked_add(1)
                    .ok_or(PrecisionError::ArithmeticOverflow {
                        operation: "ceil unit increment",
                    })?
            }
        }
    };
    let quantized_units =
        units
            .checked_mul(step_units)
            .ok_or(PrecisionError::ArithmeticOverflow {
                operation: "quantized mantissa multiplication",
            })?;
    Decimal::try_from_i128_with_scale(quantized_units, scale)
        .map_err(|_| PrecisionError::ArithmeticOverflow {
            operation: "quantized decimal reconstruction",
        })
        .map(|value| value.normalize())
}

fn scaled_mantissa(value: Decimal, target_scale: u32) -> Result<i128, PrecisionError> {
    let scale_delta = target_scale.saturating_sub(value.scale());
    let multiplier = 10i128
        .checked_pow(scale_delta)
        .ok_or(PrecisionError::ArithmeticOverflow {
            operation: "decimal scale power",
        })?;
    value
        .mantissa()
        .checked_mul(multiplier)
        .ok_or(PrecisionError::ArithmeticOverflow {
            operation: "decimal scale alignment",
        })
}

/// Smallest decimal quantity quantum that is an integral multiple of both
/// venue quantity steps. This avoids cross-venue mismatch when one venue uses
/// 0.001 and another uses 0.0005 or another non-identical decimal step.
pub fn common_quantity_step(
    left_step: Decimal,
    right_step: Decimal,
) -> Result<Decimal, PrecisionError> {
    if left_step <= Decimal::ZERO || right_step <= Decimal::ZERO {
        return Err(PrecisionError::ArithmeticOverflow {
            operation: "align non-positive quantity step",
        });
    }
    let scale = left_step.scale().max(right_step.scale());
    let left = scaled_mantissa(left_step, scale)?;
    let right = scaled_mantissa(right_step, scale)?;
    let gcd = gcd_i128(left, right);
    let lcm = left
        .checked_div(gcd)
        .and_then(|value| value.checked_mul(right))
        .ok_or(PrecisionError::ArithmeticOverflow {
            operation: "quantity step least common multiple",
        })?;
    Decimal::try_from_i128_with_scale(lcm, scale).map_err(|_| PrecisionError::ArithmeticOverflow {
        operation: "aligned quantity step reconstruction",
    })
}

fn gcd_i128(mut left: i128, mut right: i128) -> i128 {
    left = left.abs();
    right = right.abs();
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left.max(1)
}

pub fn normalize_order(
    request: &OrderRequest,
    filters: InstrumentFilters,
) -> Result<OrderRequest, PrecisionError> {
    validate_filters(
        &request.instrument.venue.0,
        &request.instrument.symbol,
        filters,
    )?;
    if request.quantity <= Decimal::ZERO {
        return Err(PrecisionError::NonPositiveQuantity);
    }

    let mut normalized = request.clone();
    normalized.quantity = quantize_down(request.quantity, filters.step_size)?;
    validate_quantity(&normalized.quantity, filters)?;

    if request.order_type == OrderType::Limit {
        let price = request
            .limit_price
            .ok_or(PrecisionError::NonPositivePrice)?;
        if price <= Decimal::ZERO {
            return Err(PrecisionError::NonPositivePrice);
        }
        let quantized_price = match request.side {
            // Required exchange-safe convention: passive price normalization
            // never crosses the intended side. Buy rounds down, sell rounds up.
            Side::Buy => quantize_down(price, filters.tick_size)?,
            Side::Sell => quantize_up(price, filters.tick_size)?,
        };
        if quantized_price <= Decimal::ZERO {
            return Err(PrecisionError::NonPositivePrice);
        }
        normalized.limit_price = Some(quantized_price);
    }

    validate_notional(
        normalized.quantity,
        normalized.limit_price.or(request.reference_price),
        filters,
    )?;
    Ok(normalized)
}

/// Mutates both legs to one identical quantity aligned to the least common
/// quantity step of the two venues, then validates both min_qty/min_notional
/// constraints before any venue gateway or chase/flatten recursion sees them.
pub fn align_order_pair_quantities(
    first: &mut OrderRequest,
    second: &mut OrderRequest,
    catalog: &InstrumentCatalog,
) -> Result<(), PrecisionError> {
    let first_filters = catalog
        .get(&first.instrument)
        .ok_or_else(|| missing_filters(first))?;
    let second_filters = catalog
        .get(&second.instrument)
        .ok_or_else(|| missing_filters(second))?;
    validate_filters(
        &first.instrument.venue.0,
        &first.instrument.symbol,
        first_filters,
    )?;
    validate_filters(
        &second.instrument.venue.0,
        &second.instrument.symbol,
        second_filters,
    )?;

    let common_step = common_quantity_step(first_filters.step_size, second_filters.step_size)?;
    let aligned = quantize_down(first.quantity, common_step)?;
    if aligned <= Decimal::ZERO {
        return Err(PrecisionError::ZeroQuantityAfterRounding {
            step_size: common_step,
        });
    }
    validate_quantity(&aligned, first_filters)?;
    validate_quantity(&aligned, second_filters)?;
    validate_notional(
        aligned,
        first.limit_price.or(first.reference_price),
        first_filters,
    )?;
    validate_notional(
        aligned,
        second.limit_price.or(second.reference_price),
        second_filters,
    )?;

    first.quantity = aligned;
    second.quantity = aligned;
    Ok(())
}

fn missing_filters(request: &OrderRequest) -> PrecisionError {
    PrecisionError::MissingFilters {
        venue: request.instrument.venue.0.clone(),
        symbol: request.instrument.symbol.clone(),
    }
}

fn validate_filters(
    venue: &str,
    symbol: &str,
    filters: InstrumentFilters,
) -> Result<(), PrecisionError> {
    if filters.valid() {
        Ok(())
    } else {
        Err(PrecisionError::InvalidFilters {
            venue: venue.to_owned(),
            symbol: symbol.to_owned(),
        })
    }
}

fn validate_quantity(
    quantity: &Quantity,
    filters: InstrumentFilters,
) -> Result<(), PrecisionError> {
    if *quantity <= Decimal::ZERO {
        return Err(PrecisionError::ZeroQuantityAfterRounding {
            step_size: filters.step_size,
        });
    }
    if *quantity < filters.min_qty {
        return Err(PrecisionError::BelowMinQuantity {
            quantity: *quantity,
            min_qty: filters.min_qty,
        });
    }
    Ok(())
}

fn validate_notional(
    quantity: Quantity,
    reference_price: Option<Price>,
    filters: InstrumentFilters,
) -> Result<(), PrecisionError> {
    if filters.min_notional <= Decimal::ZERO {
        return Ok(());
    }
    let reference_price = reference_price.ok_or(PrecisionError::MissingReferencePrice)?;
    if reference_price <= Decimal::ZERO {
        return Err(PrecisionError::NonPositivePrice);
    }
    let notional =
        quantity
            .checked_mul(reference_price)
            .ok_or(PrecisionError::ArithmeticOverflow {
                operation: "order notional",
            })?;
    if notional < filters.min_notional {
        return Err(PrecisionError::BelowMinNotional {
            notional,
            min_notional: filters.min_notional,
        });
    }
    Ok(())
}

pub struct NormalizingExecutionGateway {
    inner: Arc<dyn ExecutionGateway>,
    catalog: InstrumentCatalog,
}

impl NormalizingExecutionGateway {
    pub fn new(inner: Arc<dyn ExecutionGateway>, catalog: InstrumentCatalog) -> Self {
        Self { inner, catalog }
    }
}

#[async_trait]
impl ExecutionGateway for NormalizingExecutionGateway {
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError> {
        let venue = request.instrument.venue.0.clone();
        let symbol = request.instrument.symbol.clone();
        let filters = self.catalog.get(&request.instrument).ok_or_else(|| {
            precision_gateway_error(
                &venue,
                PrecisionError::MissingFilters {
                    venue: venue.clone(),
                    symbol: symbol.clone(),
                },
            )
        })?;
        let normalized = normalize_order(&request, filters)
            .map_err(|err| precision_gateway_error(&venue, err))?;
        if normalized != request {
            tracing::debug!(
                venue = %venue,
                symbol = %symbol,
                original_quantity = %request.quantity,
                normalized_quantity = %normalized.quantity,
                original_price = ?request.limit_price,
                normalized_price = ?normalized.limit_price,
                "normalized order precision before gateway submission"
            );
        }
        self.inner.place_order(normalized).await
    }
}

fn precision_gateway_error(venue: &str, err: PrecisionError) -> ExecutionError {
    ExecutionError::Gateway {
        venue: venue.to_owned(),
        message: format!("precision validation rejected order: {err}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::{Instrument, TimeInForce};
    use rust_decimal_macros::dec;

    fn filters() -> InstrumentFilters {
        InstrumentFilters {
            tick_size: dec!(0.1),
            step_size: dec!(0.001),
            min_qty: dec!(0.001),
            min_notional: dec!(50),
        }
    }

    fn order(side: Side, quantity: Decimal, price: Decimal) -> OrderRequest {
        OrderRequest {
            client_order_id: "precision-test".into(),
            instrument: Instrument::new("venue", "BTCUSDT"),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity,
            limit_price: Some(price),
            reference_price: Some(price),
            reduce_only: false,
            created_at_ms: 1,
        }
    }

    #[test]
    fn exact_integer_quantization_rounds_buy_down_and_sell_up() {
        assert_eq!(quantize_down(dec!(100.99), dec!(0.1)).unwrap(), dec!(100.9));
        assert_eq!(quantize_up(dec!(100.91), dec!(0.1)).unwrap(), dec!(101.0));
        assert_eq!(quantize_down(dec!(1.239), dec!(0.05)).unwrap(), dec!(1.20));
        assert_eq!(quantize_up(dec!(1.231), dec!(0.05)).unwrap(), dec!(1.25));
    }

    #[test]
    fn quantization_is_exact_for_non_power_step_and_decimal_scale_edges() {
        assert_eq!(quantize_down(dec!(0.09), dec!(0.03)).unwrap(), dec!(0.09));
        assert_eq!(
            quantize_down(dec!(0.0999999999999999999999999999), dec!(0.03)).unwrap(),
            dec!(0.09)
        );
        assert_eq!(
            quantize_up(dec!(0.0900000000000000000000000001), dec!(0.03)).unwrap(),
            dec!(0.12)
        );
    }

    #[test]
    fn normalizes_limit_order_and_validates_min_notional() {
        let normalized =
            normalize_order(&order(Side::Buy, dec!(1.2349), dec!(100.99)), filters()).unwrap();
        assert_eq!(normalized.quantity, dec!(1.234));
        assert_eq!(normalized.limit_price, Some(dec!(100.9)));

        let too_small = order(Side::Buy, dec!(0.49), dec!(100.0));
        let err = normalize_order(&too_small, filters()).unwrap_err();
        assert!(matches!(err, PrecisionError::BelowMinNotional { .. }));
    }

    #[test]
    fn rejects_quantity_truncated_below_step_or_min_qty() {
        let err =
            normalize_order(&order(Side::Buy, dec!(0.0009), dec!(100.0)), filters()).unwrap_err();
        assert!(matches!(
            err,
            PrecisionError::ZeroQuantityAfterRounding { .. }
                | PrecisionError::BelowMinQuantity { .. }
        ));
    }

    #[test]
    fn common_quantity_step_handles_decimal_fraction_steps() {
        assert_eq!(
            common_quantity_step(dec!(0.001), dec!(0.0005)).unwrap(),
            dec!(0.001)
        );
        assert_eq!(
            common_quantity_step(dec!(0.002), dec!(0.0005)).unwrap(),
            dec!(0.002)
        );
        assert_eq!(
            common_quantity_step(dec!(0.01), dec!(0.03)).unwrap(),
            dec!(0.03)
        );
    }

    #[test]
    fn pair_alignment_uses_common_step_and_mutates_both_legs_identically() {
        let mut catalog = InstrumentCatalog::default();
        let mut left_filters = filters();
        left_filters.min_notional = Decimal::ZERO;
        let mut right_filters = left_filters;
        right_filters.step_size = dec!(0.0005);
        catalog.insert("venue", "BTCUSDT", left_filters);
        catalog.insert("venue2", "BTCUSDT", right_filters);

        let mut first = order(Side::Buy, dec!(0.00149), dec!(100.0));
        let mut second = order(Side::Sell, dec!(0.00149), dec!(101.0));
        second.instrument = Instrument::new("venue2", "BTCUSDT");
        align_order_pair_quantities(&mut first, &mut second, &catalog).unwrap();
        assert_eq!(first.quantity, dec!(0.001));
        assert_eq!(second.quantity, dec!(0.001));
    }

    #[test]
    fn extreme_decimal_arithmetic_returns_error_instead_of_panicking() {
        assert!(quantize_down(Decimal::MAX, dec!(0.0000000000000000000000000001)).is_err());
        assert!(common_quantity_step(
            dec!(0.0000000000000000000000000001),
            dec!(0.0000000000000000000000000002),
        )
        .is_ok());
    }
    struct CaptureGateway {
        captured: Arc<tokio::sync::Mutex<Option<OrderRequest>>>,
    }

    #[async_trait]
    impl ExecutionGateway for CaptureGateway {
        async fn place_order(
            &self,
            request: OrderRequest,
        ) -> Result<perp_core::ExecutionReport, ExecutionError> {
            *self.captured.lock().await = Some(request.clone());
            Ok(perp_core::ExecutionReport {
                client_order_id: request.client_order_id,
                exchange_order_id: None,
                instrument: request.instrument,
                side: request.side,
                status: perp_core::OrderStatus::Accepted,
                ordered_quantity: request.quantity,
                filled_quantity: Decimal::ZERO,
                average_fill_price: None,
                total_fee: Decimal::ZERO,
                fills: vec![],
                reject_reason: None,
                exchange_timestamp_ms: 1,
                received_timestamp_ms: 1,
            })
        }
    }

    #[tokio::test]
    async fn gateway_normalizes_before_invoking_inner_execution_transport() {
        let captured = Arc::new(tokio::sync::Mutex::new(None));
        let inner = Arc::new(CaptureGateway {
            captured: captured.clone(),
        });
        let mut catalog = InstrumentCatalog::default();
        catalog.insert("venue", "BTCUSDT", filters());
        let gateway = NormalizingExecutionGateway::new(inner, catalog);

        gateway
            .place_order(order(Side::Buy, dec!(1.2349), dec!(100.99)))
            .await
            .unwrap();
        let sent = captured.lock().await.clone().unwrap();
        assert_eq!(sent.quantity, dec!(1.234));
        assert_eq!(sent.limit_price, Some(dec!(100.9)));

        gateway
            .place_order(order(Side::Sell, dec!(1.2349), dec!(100.91)))
            .await
            .unwrap();
        let sent = captured.lock().await.clone().unwrap();
        assert_eq!(sent.limit_price, Some(dec!(101.0)));
    }
}
