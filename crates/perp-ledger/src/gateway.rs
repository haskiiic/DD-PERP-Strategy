use async_trait::async_trait;
use perp_core::{ExecutionReport, OrderRequest};
use perp_execution::{ExecutionError, ExecutionGateway};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{action_for_client_order_id, round_trip_id_for_client_order_id, LedgerRecorder};
use rust_decimal::Decimal;

/// Non-blocking accounting tap around an execution gateway. The venue order
/// path is unchanged; completed reports are copied into a bounded channel only
/// after the gateway returns, so disk and database work never execute inline.
pub struct LedgerExecutionGateway {
    inner: Arc<dyn ExecutionGateway>,
    recorder: LedgerRecorder,
}

impl LedgerExecutionGateway {
    pub fn new(inner: Arc<dyn ExecutionGateway>, recorder: LedgerRecorder) -> Self {
        Self { inner, recorder }
    }
}

#[async_trait]
impl ExecutionGateway for LedgerExecutionGateway {
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError> {
        let action = action_for_client_order_id(&request.client_order_id);
        let round_trip_id = round_trip_id_for_client_order_id(&request.client_order_id);
        let target_qty = request.quantity;
        let reference_price = request.reference_price;
        let benchmark_price = request.limit_price;
        let result = self.inner.place_order(request).await;
        if let Ok(report) = &result {
            if report.filled_quantity > Decimal::ZERO || report.total_fee != Decimal::ZERO {
                self.recorder.record_fill(
                    round_trip_id,
                    action,
                    report.clone(),
                    target_qty,
                    reference_price,
                    benchmark_price,
                    timestamp_ns(),
                );
            }
        }
        result
    }
}

pub fn timestamp_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u128::from(u64::MAX)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Ledger, LedgerConfig};
    use perp_core::{Fill, Instrument, OrderStatus, OrderType, Side, TimeInForce};
    use rust_decimal_macros::dec;

    struct StaticGateway {
        report: ExecutionReport,
    }

    #[async_trait]
    impl ExecutionGateway for StaticGateway {
        async fn place_order(
            &self,
            _request: OrderRequest,
        ) -> Result<ExecutionReport, ExecutionError> {
            Ok(self.report.clone())
        }
    }

    #[tokio::test]
    async fn gateway_splits_multi_fill_result_into_trade_level_records() {
        let temp = tempfile::tempdir().unwrap();
        let ledger = Ledger::start(LedgerConfig {
            directory: temp.path().to_path_buf(),
            state_export_interval_ms: 10_000,
            ..LedgerConfig::default()
        })
        .unwrap();
        let recorder = ledger.recorder();
        let completion_recorder = recorder.clone();
        let instrument = Instrument::new("binance-usdm", "BTCUSDT");
        let report = ExecutionReport {
            client_order_id: "d000001l1".into(),
            exchange_order_id: Some("ex-1".into()),
            instrument: instrument.clone(),
            side: Side::Buy,
            status: OrderStatus::Filled,
            ordered_quantity: dec!(1),
            filled_quantity: dec!(1),
            average_fill_price: Some(dec!(100.5)),
            total_fee: dec!(0.0303),
            fills: vec![
                Fill {
                    quantity: dec!(0.5),
                    price: dec!(100),
                    fee: dec!(0.01),
                    fee_asset: Some("USDT".into()),
                    liquidity: Some("taker/USDT".into()),
                    transact_time_ms: 1,
                },
                Fill {
                    quantity: dec!(0.5),
                    price: dec!(101),
                    fee: dec!(0.0202),
                    fee_asset: Some("USDT".into()),
                    liquidity: Some("taker/USDT".into()),
                    transact_time_ms: 2,
                },
            ],
            reject_reason: None,
            exchange_timestamp_ms: 1,
            received_timestamp_ms: 1,
        };
        let gateway = LedgerExecutionGateway::new(Arc::new(StaticGateway { report }), recorder);
        gateway
            .place_order(OrderRequest {
                client_order_id: "d000001l1".into(),
                instrument,
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::ImmediateOrCancel,
                quantity: dec!(1),
                limit_price: Some(dec!(100.5)),
                reference_price: Some(dec!(100.5)),
                reduce_only: false,
                created_at_ms: 1,
            })
            .await
            .unwrap();
        completion_recorder.record_pair_complete(
            "d000001".into(),
            "Hedged".into(),
            false,
            false,
            true,
            timestamp_ns(),
        );
        let snapshot = ledger.shutdown().unwrap();
        assert_eq!(snapshot.recent_trades.len(), 2);
        assert_eq!(snapshot.round_trips[0].legs[0].target_qty, dec!(1));
        assert_eq!(snapshot.recent_trades[0].filled_qty, dec!(0.5));
        assert_eq!(snapshot.recent_trades[1].avg_fill_price, dec!(101));
        assert!(snapshot.recent_trades[0].slippage_bps < Decimal::ZERO);
        assert!(snapshot.recent_trades[1].slippage_bps > Decimal::ZERO);
    }
}
