pub mod precision;
pub mod transport_gateway;

pub use perp_transport::Transport as ExecutionTransport;
pub use precision::{
    align_order_pair_quantities, common_quantity_step, normalize_order, quantize_down, quantize_up,
    NormalizingExecutionGateway, PrecisionError,
};
pub use transport_gateway::{OrderCodec, TransportExecutionGateway};

use async_trait::async_trait;
use perp_core::{ExecutionReport, OrderRequest, OrderType, Price, Quantity, Side, TimeInForce};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};
use thiserror::Error;
use tokio::time::{timeout, Duration};

#[derive(Clone, Debug, Error, PartialEq)]
pub enum ExecutionError {
    #[error("gateway error on {venue}: {message}")]
    Gateway { venue: String, message: String },
    #[error("order timed out")]
    Timeout,
    #[error("invalid pair: {0}")]
    InvalidPair(String),
}

#[async_trait]
pub trait ExecutionGateway: Send + Sync {
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SpreadOrderState {
    Idle,
    SubmittingBoth,
    AligningHedge,
    ChasingUnderfilledLeg,
    FlatteningExcessLeg,
    Hedged,
    CoolingDown,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateTransition {
    pub from: SpreadOrderState,
    pub to: SpreadOrderState,
    pub reason: String,
    pub timestamp_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LegDeviationLog {
    pub overfilled_client_order_id: String,
    pub underfilled_client_order_id: String,
    pub initial_deviation_quantity: Quantity,
    pub residual_deviation_quantity: Quantity,
    pub chase_attempted: bool,
    pub chase_timed_out: bool,
    pub flatten_client_order_ids: Vec<String>,
    pub flatten_filled_quantity: Quantity,
    pub unflattened_quantity: Quantity,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PairExecutionOutcome {
    pub final_state: SpreadOrderState,
    pub leg1_reports: Vec<ExecutionReport>,
    pub leg2_reports: Vec<ExecutionReport>,
    pub transitions: Vec<StateTransition>,
    pub deviation_log: Option<LegDeviationLog>,
}

impl PairExecutionOutcome {
    pub fn hedged(&self) -> bool {
        self.final_state == SpreadOrderState::Hedged
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct AtomicExecutionConfig {
    pub leg_timeout_ms: u64,
    pub chase_slippage_bps: u32,
    pub max_flatten_attempts: u32,
}

impl Default for AtomicExecutionConfig {
    fn default() -> Self {
        Self {
            leg_timeout_ms: 75,
            chase_slippage_bps: 25,
            max_flatten_attempts: 3,
        }
    }
}

pub struct AtomicSpreadExecutor {
    leg1_gateway: Arc<dyn ExecutionGateway>,
    leg2_gateway: Arc<dyn ExecutionGateway>,
    config: AtomicExecutionConfig,
}

impl AtomicSpreadExecutor {
    pub fn new(
        leg1_gateway: Arc<dyn ExecutionGateway>,
        leg2_gateway: Arc<dyn ExecutionGateway>,
        config: AtomicExecutionConfig,
    ) -> Self {
        Self {
            leg1_gateway,
            leg2_gateway,
            config,
        }
    }

    /// Submits both hedge legs as IOC orders concurrently, then resolves any
    /// quantity mismatch by chasing the underfilled leg for a bounded time and
    /// finally flattening the excess leg with reduce-only market orders.
    pub async fn execute_pair(
        &self,
        leg1: OrderRequest,
        leg2: OrderRequest,
    ) -> PairExecutionOutcome {
        let mut state = SpreadOrderState::Idle;
        let mut transitions = Vec::new();
        let mut leg1_reports = Vec::new();
        let mut leg2_reports = Vec::new();

        transition(
            &mut state,
            SpreadOrderState::SubmittingBoth,
            &mut transitions,
            "pair accepted",
        );

        if leg1.quantity != leg2.quantity {
            transition(
                &mut state,
                SpreadOrderState::Failed,
                &mut transitions,
                "leg quantities must be contract-normalized before execution",
            );
            return PairExecutionOutcome {
                final_state: state,
                leg1_reports,
                leg2_reports,
                transitions,
                deviation_log: None,
            };
        }

        let (leg1_result, leg2_result) = tokio::join!(
            self.leg1_gateway.place_order(leg1.clone()),
            self.leg2_gateway.place_order(leg2.clone())
        );

        let mut leg1_error = None;
        let mut leg2_error = None;
        let initial_leg1 = match leg1_result {
            Ok(report) => Some(report),
            Err(err) => {
                leg1_error = Some(err);
                None
            }
        };
        let initial_leg2 = match leg2_result {
            Ok(report) => Some(report),
            Err(err) => {
                leg2_error = Some(err);
                None
            }
        };

        let mut filled1 = initial_leg1
            .as_ref()
            .map(|report| report.filled_quantity)
            .unwrap_or(Decimal::ZERO);
        let mut filled2 = initial_leg2
            .as_ref()
            .map(|report| report.filled_quantity)
            .unwrap_or(Decimal::ZERO);
        if let Some(report) = initial_leg1 {
            leg1_reports.push(report);
        }
        if let Some(report) = initial_leg2 {
            leg2_reports.push(report);
        }

        transition(
            &mut state,
            SpreadOrderState::AligningHedge,
            &mut transitions,
            "initial IOC reports received",
        );

        if leg1_error.is_some() || leg2_error.is_some() {
            let deviation = filled1 - filled2;
            if deviation == Decimal::ZERO {
                transition(
                    &mut state,
                    SpreadOrderState::Failed,
                    &mut transitions,
                    "initial gateway error without any known exposure",
                );
                return PairExecutionOutcome {
                    final_state: state,
                    leg1_reports,
                    leg2_reports,
                    transitions,
                    deviation_log: None,
                };
            }

            let leg1_overfilled = deviation > Decimal::ZERO;
            let deviation_quantity = deviation.abs();
            let (flatten_gateway, flatten_template, underfilled_template) = if leg1_overfilled {
                (&self.leg1_gateway, &leg1, &leg2)
            } else {
                (&self.leg2_gateway, &leg2, &leg1)
            };

            transition(
                &mut state,
                SpreadOrderState::FlatteningExcessLeg,
                &mut transitions,
                "initial gateway error with known single-leg exposure",
            );
            let attempt = flatten_exposure(
                flatten_gateway,
                flatten_template,
                deviation_quantity,
                self.config.max_flatten_attempts,
            )
            .await;
            let flatten_is_leg1 = flatten_template.client_order_id == leg1.client_order_id;
            let flatten_client_order_ids = attempt.client_order_ids.clone();
            let flatten_filled_quantity = attempt.filled_quantity;
            let unflattened_quantity = attempt.remaining_quantity;
            if flatten_is_leg1 {
                leg1_reports.extend(attempt.reports);
            } else {
                leg2_reports.extend(attempt.reports);
            }

            let terminal = if unflattened_quantity == Decimal::ZERO {
                SpreadOrderState::CoolingDown
            } else {
                SpreadOrderState::Failed
            };
            let reason = if terminal == SpreadOrderState::CoolingDown {
                "known exposure flattened after initial gateway error"
            } else {
                "exposure remains after flatten attempts; manual intervention required"
            };
            transition(&mut state, terminal, &mut transitions, reason);

            return PairExecutionOutcome {
                final_state: state,
                leg1_reports,
                leg2_reports,
                transitions,
                deviation_log: Some(LegDeviationLog {
                    overfilled_client_order_id: flatten_template.client_order_id.clone(),
                    underfilled_client_order_id: underfilled_template.client_order_id.clone(),
                    initial_deviation_quantity: deviation_quantity,
                    residual_deviation_quantity: deviation_quantity,
                    chase_attempted: false,
                    chase_timed_out: false,
                    flatten_client_order_ids,
                    flatten_filled_quantity,
                    unflattened_quantity,
                }),
            };
        }

        let mut deviation = filled1 - filled2;
        if deviation == Decimal::ZERO {
            let terminal = if filled1 > Decimal::ZERO {
                SpreadOrderState::Hedged
            } else {
                SpreadOrderState::Failed
            };
            let reason = if terminal == SpreadOrderState::Hedged {
                "legs aligned"
            } else {
                "both IOC legs missed; no position opened"
            };
            transition(&mut state, terminal, &mut transitions, reason);
            return PairExecutionOutcome {
                final_state: state,
                leg1_reports,
                leg2_reports,
                transitions,
                deviation_log: None,
            };
        }

        let leg1_overfilled = deviation > Decimal::ZERO;
        let initial_deviation_quantity = deviation.abs();
        let (chase_gateway, chase_template, flatten_gateway, flatten_template) = if leg1_overfilled
        {
            (&self.leg2_gateway, &leg2, &self.leg1_gateway, &leg1)
        } else {
            (&self.leg1_gateway, &leg1, &self.leg2_gateway, &leg2)
        };

        transition(
            &mut state,
            SpreadOrderState::ChasingUnderfilledLeg,
            &mut transitions,
            "hedge quantity mismatch detected",
        );

        let chase_request = aggressive_ioc(
            chase_template,
            initial_deviation_quantity,
            self.config.chase_slippage_bps,
        );
        let chase_future = chase_gateway.place_order(chase_request);
        let chase_result = timeout(
            Duration::from_millis(self.config.leg_timeout_ms),
            chase_future,
        )
        .await;

        let mut chase_timed_out = false;
        match chase_result {
            Ok(Ok(report)) => {
                if leg1_overfilled {
                    filled2 += report.filled_quantity;
                    leg2_reports.push(report);
                } else {
                    filled1 += report.filled_quantity;
                    leg1_reports.push(report);
                }
            }
            Ok(Err(err)) => {
                tracing::warn!(error = %err, "hedge chase order rejected");
            }
            Err(_) => {
                chase_timed_out = true;
                tracing::warn!(
                    timeout_ms = self.config.leg_timeout_ms,
                    "hedge chase timed out"
                );
            }
        }

        deviation = filled1 - filled2;
        let residual_deviation_quantity = deviation.abs();
        let mut flatten_client_order_ids = Vec::new();
        let mut flatten_filled_quantity = Decimal::ZERO;
        let mut unflattened_quantity = Decimal::ZERO;

        if residual_deviation_quantity > Decimal::ZERO {
            transition(
                &mut state,
                SpreadOrderState::FlatteningExcessLeg,
                &mut transitions,
                "chase did not align hedge; flattening excess exposure",
            );

            let attempt = flatten_exposure(
                flatten_gateway,
                flatten_template,
                residual_deviation_quantity,
                self.config.max_flatten_attempts,
            )
            .await;
            flatten_client_order_ids = attempt.client_order_ids.clone();
            flatten_filled_quantity = attempt.filled_quantity;
            unflattened_quantity = attempt.remaining_quantity;
            if flatten_template.client_order_id == leg1.client_order_id {
                leg1_reports.extend(attempt.reports);
            } else {
                leg2_reports.extend(attempt.reports);
            }

            if unflattened_quantity == Decimal::ZERO {
                transition(
                    &mut state,
                    SpreadOrderState::CoolingDown,
                    &mut transitions,
                    "single-leg exposure stopped out; strategy cooldown required",
                );
            } else {
                transition(
                    &mut state,
                    SpreadOrderState::Failed,
                    &mut transitions,
                    "exposure remains after flatten attempts; manual intervention required",
                );
            }
        } else {
            transition(
                &mut state,
                SpreadOrderState::Hedged,
                &mut transitions,
                "chase aligned hedge quantities",
            );
        }

        PairExecutionOutcome {
            final_state: state,
            leg1_reports,
            leg2_reports,
            transitions,
            deviation_log: Some(LegDeviationLog {
                overfilled_client_order_id: flatten_template.client_order_id.clone(),
                underfilled_client_order_id: chase_template.client_order_id.clone(),
                initial_deviation_quantity,
                residual_deviation_quantity,
                chase_attempted: true,
                chase_timed_out,
                flatten_client_order_ids,
                flatten_filled_quantity,
                unflattened_quantity,
            }),
        }
    }
}

struct FlattenAttempt {
    reports: Vec<ExecutionReport>,
    client_order_ids: Vec<String>,
    filled_quantity: Quantity,
    remaining_quantity: Quantity,
}

async fn flatten_exposure(
    gateway: &Arc<dyn ExecutionGateway>,
    template: &OrderRequest,
    quantity: Quantity,
    max_attempts: u32,
) -> FlattenAttempt {
    let mut reports = Vec::new();
    let mut client_order_ids = Vec::new();
    let mut filled_quantity = Decimal::ZERO;
    let mut remaining_quantity = quantity;

    for attempt_index in 1..=max_attempts.max(1) {
        if remaining_quantity <= Decimal::ZERO {
            break;
        }
        let client_order_id = format!("{}-flatten-{}", template.client_order_id, attempt_index);
        client_order_ids.push(client_order_id.clone());
        let request = template.reverse_market(client_order_id, remaining_quantity, now_ms());

        match gateway.place_order(request).await {
            Ok(report) => {
                let applied = if report.filled_quantity > remaining_quantity {
                    remaining_quantity
                } else {
                    report.filled_quantity
                };
                filled_quantity += applied;
                remaining_quantity -= applied;
                reports.push(report);
            }
            Err(err) => {
                tracing::warn!(error = %err, "reduce-only flatten attempt failed");
            }
        }
    }

    FlattenAttempt {
        reports,
        client_order_ids,
        filled_quantity,
        remaining_quantity,
    }
}

fn aggressive_ioc(template: &OrderRequest, quantity: Quantity, slippage_bps: u32) -> OrderRequest {
    let mut request = template.clone();
    request.client_order_id = format!("{}-chase", template.client_order_id);
    request.quantity = quantity;
    request.time_in_force = TimeInForce::ImmediateOrCancel;
    request.created_at_ms = now_ms();

    if let Some(price) = template.limit_price {
        request.order_type = OrderType::Limit;
        request.limit_price = Some(aggressive_price(price, template.side, slippage_bps));
    } else {
        request.order_type = OrderType::Market;
        request.limit_price = None;
    }
    request
}

fn aggressive_price(price: Price, side: Side, slippage_bps: u32) -> Price {
    let bps = Decimal::from(slippage_bps);
    let ten_thousand = Decimal::from(10_000u32);
    match side {
        Side::Buy => price * (ten_thousand + bps) / ten_thousand,
        Side::Sell => price * (ten_thousand - bps) / ten_thousand,
    }
}

fn transition(
    state: &mut SpreadOrderState,
    to: SpreadOrderState,
    transitions: &mut Vec<StateTransition>,
    reason: &str,
) {
    transitions.push(StateTransition {
        from: *state,
        to,
        reason: reason.to_string(),
        timestamp_ms: now_ms(),
    });
    *state = to;
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::{Fill, Instrument, OrderStatus};
    use rust_decimal_macros::dec;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    enum MockResponse {
        Ready(ExecutionReport),
        Delayed(Duration, ExecutionReport),
        Fail(ExecutionError),
    }

    struct MockGateway {
        responses: Mutex<VecDeque<MockResponse>>,
    }

    impl MockGateway {
        fn new(responses: Vec<MockResponse>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
            }
        }
    }

    #[async_trait]
    impl ExecutionGateway for MockGateway {
        async fn place_order(
            &self,
            request: OrderRequest,
        ) -> Result<ExecutionReport, ExecutionError> {
            let response = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| {
                    MockResponse::Ready(report(&request, dec!(0.0), OrderStatus::Cancelled))
                });
            match response {
                MockResponse::Ready(report) => Ok(report),
                MockResponse::Delayed(delay, report) => {
                    tokio::time::sleep(delay).await;
                    Ok(report)
                }
                MockResponse::Fail(err) => Err(err),
            }
        }
    }

    fn request(id: &str, venue: &str, side: Side) -> OrderRequest {
        OrderRequest {
            client_order_id: id.into(),
            instrument: Instrument::new(venue, "BTC-USDT-PERP"),
            side,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity: dec!(1.0),
            limit_price: Some(dec!(100.0)),
            reference_price: Some(dec!(100.0)),
            reduce_only: false,
            created_at_ms: 1,
        }
    }

    fn report(request: &OrderRequest, filled: Quantity, status: OrderStatus) -> ExecutionReport {
        ExecutionReport {
            client_order_id: request.client_order_id.clone(),
            exchange_order_id: Some(format!("ex-{}", request.client_order_id)),
            instrument: request.instrument.clone(),
            side: request.side,
            status,
            ordered_quantity: request.quantity,
            filled_quantity: filled,
            average_fill_price: if filled > Decimal::ZERO {
                Some(dec!(100.0))
            } else {
                None
            },
            total_fee: Decimal::ZERO,
            fills: if filled > Decimal::ZERO {
                vec![Fill {
                    quantity: filled,
                    price: dec!(100.0),
                    fee: Decimal::ZERO,
                    fee_asset: None,
                    liquidity: Some("taker".into()),
                    transact_time_ms: 1,
                }]
            } else {
                vec![]
            },
            reject_reason: None,
            exchange_timestamp_ms: 1,
            received_timestamp_ms: 1,
        }
    }

    #[tokio::test]
    async fn concurrent_ioc_pair_is_hedged_when_both_fill() {
        let req1 = request("l1", "venue-a", Side::Buy);
        let req2 = request("l2", "venue-b", Side::Sell);
        let gw1 = Arc::new(MockGateway::new(vec![MockResponse::Ready(report(
            &req1,
            dec!(1.0),
            OrderStatus::Filled,
        ))]));
        let gw2 = Arc::new(MockGateway::new(vec![MockResponse::Ready(report(
            &req2,
            dec!(1.0),
            OrderStatus::Filled,
        ))]));
        let executor = AtomicSpreadExecutor::new(gw1, gw2, AtomicExecutionConfig::default());

        let outcome = executor.execute_pair(req1, req2).await;
        assert_eq!(outcome.final_state, SpreadOrderState::Hedged);
        assert!(outcome.deviation_log.is_none());
    }

    #[tokio::test]
    async fn chases_underfilled_leg_and_completes_hedge() {
        let req1 = request("l1", "venue-a", Side::Buy);
        let req2 = request("l2", "venue-b", Side::Sell);
        let mut chase_req2 = req2.clone();
        chase_req2.client_order_id = "l2-chase".into();
        chase_req2.quantity = dec!(0.4);

        let gw1 = Arc::new(MockGateway::new(vec![MockResponse::Ready(report(
            &req1,
            dec!(1.0),
            OrderStatus::Filled,
        ))]));
        let gw2 = Arc::new(MockGateway::new(vec![
            MockResponse::Ready(report(&req2, dec!(0.6), OrderStatus::PartiallyFilled)),
            MockResponse::Ready(report(&chase_req2, dec!(0.4), OrderStatus::Filled)),
        ]));
        let executor = AtomicSpreadExecutor::new(gw1, gw2, AtomicExecutionConfig::default());

        let outcome = executor.execute_pair(req1, req2).await;
        assert_eq!(outcome.final_state, SpreadOrderState::Hedged);
        assert_eq!(outcome.leg2_reports.len(), 2);
        assert_eq!(
            outcome.deviation_log.unwrap().initial_deviation_quantity,
            dec!(0.4)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flattens_excess_leg_when_chase_times_out() {
        let req1 = request("l1", "venue-a", Side::Buy);
        let req2 = request("l2", "venue-b", Side::Sell);
        let chase_req2 = OrderRequest {
            client_order_id: "l2-chase".into(),
            quantity: dec!(1.0),
            ..req2.clone()
        };
        let flatten_req1 = req1.reverse_market("l1-flatten-1", dec!(1.0), 1);

        let gw1 = Arc::new(MockGateway::new(vec![
            MockResponse::Ready(report(&req1, dec!(1.0), OrderStatus::Filled)),
            MockResponse::Ready(report(&flatten_req1, dec!(1.0), OrderStatus::Filled)),
        ]));
        let gw2 = Arc::new(MockGateway::new(vec![
            MockResponse::Ready(report(&req2, dec!(0.0), OrderStatus::Cancelled)),
            MockResponse::Delayed(
                Duration::from_millis(150),
                report(&chase_req2, dec!(1.0), OrderStatus::Filled),
            ),
        ]));
        let executor = AtomicSpreadExecutor::new(
            gw1,
            gw2,
            AtomicExecutionConfig {
                leg_timeout_ms: 20,
                chase_slippage_bps: 25,
                max_flatten_attempts: 3,
            },
        );

        let outcome = executor.execute_pair(req1, req2).await;
        assert_eq!(outcome.final_state, SpreadOrderState::CoolingDown);
        assert_eq!(outcome.leg1_reports.len(), 2);
        let deviation = outcome.deviation_log.unwrap();
        assert!(deviation.chase_timed_out);
        assert_eq!(deviation.flatten_filled_quantity, dec!(1.0));
    }

    #[tokio::test]
    async fn flattens_known_exposure_when_initial_other_leg_gateway_errors() {
        let req1 = request("l1", "venue-a", Side::Buy);
        let req2 = request("l2", "venue-b", Side::Sell);
        let flatten_req1 = req1.reverse_market("l1-flatten-1", dec!(1.0), 1);

        let gw1 = Arc::new(MockGateway::new(vec![
            MockResponse::Ready(report(&req1, dec!(1.0), OrderStatus::Filled)),
            MockResponse::Ready(report(&flatten_req1, dec!(1.0), OrderStatus::Filled)),
        ]));
        let gw2 = Arc::new(MockGateway::new(vec![MockResponse::Fail(
            ExecutionError::Gateway {
                venue: "venue-b".into(),
                message: "websocket disconnected".into(),
            },
        )]));
        let executor = AtomicSpreadExecutor::new(gw1, gw2, AtomicExecutionConfig::default());

        let outcome = executor.execute_pair(req1, req2).await;
        assert_eq!(outcome.final_state, SpreadOrderState::CoolingDown);
        assert_eq!(outcome.leg1_reports.len(), 2);
        let deviation = outcome.deviation_log.unwrap();
        assert!(!deviation.chase_attempted);
        assert_eq!(deviation.unflattened_quantity, dec!(0.0));
    }

    #[tokio::test]
    async fn retries_market_flatten_until_residual_exposure_is_cleared() {
        let req1 = request("l1", "venue-a", Side::Buy);
        let req2 = request("l2", "venue-b", Side::Sell);
        let chase_req2 = OrderRequest {
            client_order_id: "l2-chase".into(),
            quantity: dec!(1.0),
            ..req2.clone()
        };
        let flatten_req1 = req1.reverse_market("l1-flatten-1", dec!(1.0), 1);
        let flatten_req2 = req1.reverse_market("l1-flatten-2", dec!(0.6), 1);

        let gw1 = Arc::new(MockGateway::new(vec![
            MockResponse::Ready(report(&req1, dec!(1.0), OrderStatus::Filled)),
            MockResponse::Ready(report(
                &flatten_req1,
                dec!(0.4),
                OrderStatus::PartiallyFilled,
            )),
            MockResponse::Ready(report(&flatten_req2, dec!(0.6), OrderStatus::Filled)),
        ]));
        let gw2 = Arc::new(MockGateway::new(vec![
            MockResponse::Ready(report(&req2, dec!(0.0), OrderStatus::Cancelled)),
            MockResponse::Ready(report(&chase_req2, dec!(0.0), OrderStatus::Cancelled)),
        ]));
        let executor = AtomicSpreadExecutor::new(gw1, gw2, AtomicExecutionConfig::default());

        let outcome = executor.execute_pair(req1, req2).await;
        assert_eq!(outcome.final_state, SpreadOrderState::CoolingDown);
        assert_eq!(outcome.leg1_reports.len(), 3);
        let deviation = outcome.deviation_log.unwrap();
        assert_eq!(deviation.flatten_client_order_ids.len(), 2);
        assert_eq!(deviation.flatten_filled_quantity, dec!(1.0));
        assert_eq!(deviation.unflattened_quantity, dec!(0.0));
    }

    #[test]
    fn aggressive_price_moves_toward_liquidity() {
        assert_eq!(aggressive_price(dec!(100.0), Side::Buy, 25), dec!(100.25));
        assert_eq!(aggressive_price(dec!(100.0), Side::Sell, 25), dec!(99.75));
    }
}
