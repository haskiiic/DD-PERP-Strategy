use perp_core::{PositionSnapshot, Quantity, Side, TimestampMs};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct MarginGuardConfig {
    pub warn_liquidation_buffer: Decimal,
    pub critical_liquidation_buffer: Decimal,
    pub adl_circuit_breaker_percentile: Decimal,
}

impl Default for MarginGuardConfig {
    fn default() -> Self {
        Self {
            warn_liquidation_buffer: Decimal::new(15, 2),
            critical_liquidation_buffer: Decimal::new(8, 2),
            adl_circuit_breaker_percentile: Decimal::new(90, 2),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RiskSeverity {
    Normal,
    Warn,
    Critical,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReduceOrderIntent {
    pub venue: String,
    pub symbol: String,
    pub side: Side,
    pub quantity: Quantity,
    pub reduce_only: bool,
    pub ladder_step: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RiskAssessment {
    pub severity: RiskSeverity,
    pub worst_liquidation_buffer: Option<Decimal>,
    pub max_adl_percentile: Option<Decimal>,
    pub symmetric_deleverage_plan: Vec<ReduceOrderIntent>,
    pub circuit_breaker_open: bool,
}

/// Independent-margin liquidation guard. The important invariant is that a
/// critical buffer on either isolated leg reduces both legs symmetrically;
/// closing only the endangered leg would create the exact naked exposure the
/// hedge is meant to avoid.
pub struct MarginGuard {
    config: MarginGuardConfig,
}

impl MarginGuard {
    pub fn new(config: MarginGuardConfig) -> Self {
        Self { config }
    }

    pub fn liquidation_buffer(position: &PositionSnapshot) -> Option<Decimal> {
        let liquidation_price = position.liquidation_price?;
        if position.mark_price <= Decimal::ZERO {
            return None;
        }
        Some((position.mark_price - liquidation_price).abs() / position.mark_price)
    }

    pub fn assess(&self, positions: &[PositionSnapshot]) -> RiskAssessment {
        let buffers: Vec<Decimal> = positions
            .iter()
            .filter_map(Self::liquidation_buffer)
            .collect();
        let worst_buffer = buffers.iter().copied().reduce(Decimal::min);
        let max_adl = positions
            .iter()
            .filter_map(|position| position.adl_percentile)
            .reduce(Decimal::max);

        let liquidation_critical = worst_buffer
            .map(|buffer| buffer < self.config.critical_liquidation_buffer)
            .unwrap_or(false);
        let liquidation_warn = worst_buffer
            .map(|buffer| buffer < self.config.warn_liquidation_buffer)
            .unwrap_or(false);
        let adl_critical = max_adl
            .map(|percentile| percentile >= self.config.adl_circuit_breaker_percentile)
            .unwrap_or(false);

        let severity = if liquidation_critical || adl_critical {
            RiskSeverity::Critical
        } else if liquidation_warn {
            RiskSeverity::Warn
        } else {
            RiskSeverity::Normal
        };

        let symmetric_deleverage_plan = if severity == RiskSeverity::Critical {
            symmetric_ladder_plan(positions)
        } else {
            Vec::new()
        };

        RiskAssessment {
            severity,
            worst_liquidation_buffer: worst_buffer,
            max_adl_percentile: max_adl,
            symmetric_deleverage_plan,
            circuit_breaker_open: adl_critical,
        }
    }
}

/// 25% / 25% / 50% ladder. Every rung is generated for every non-zero hedge
/// leg, preserving matched quantity across venues rather than merely closing
/// the leg closest to liquidation.
fn symmetric_ladder_plan(positions: &[PositionSnapshot]) -> Vec<ReduceOrderIntent> {
    let ladder = [
        Decimal::new(25, 2),
        Decimal::new(25, 2),
        Decimal::new(50, 2),
    ];
    let mut intents = Vec::new();

    for position in positions {
        let abs_quantity = position.signed_quantity.abs();
        if abs_quantity <= Decimal::ZERO {
            continue;
        }
        let side = if position.signed_quantity > Decimal::ZERO {
            Side::Sell
        } else {
            Side::Buy
        };
        for (index, fraction) in ladder.iter().enumerate() {
            intents.push(ReduceOrderIntent {
                venue: position.instrument.venue.to_string(),
                symbol: position.instrument.symbol.clone(),
                side,
                quantity: abs_quantity * fraction,
                reduce_only: true,
                ladder_step: index + 1,
            });
        }
    }

    intents
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CircuitBreakerState {
    Closed,
    Open,
    HalfOpen,
}

#[derive(Clone, Debug)]
pub struct CircuitBreaker {
    failure_threshold: u32,
    cooldown_ms: u64,
    consecutive_failures: u32,
    opened_at_ms: Option<TimestampMs>,
    pub state: CircuitBreakerState,
}

impl CircuitBreaker {
    pub fn new(failure_threshold: u32, cooldown_ms: u64) -> Self {
        Self {
            failure_threshold,
            cooldown_ms,
            consecutive_failures: 0,
            opened_at_ms: None,
            state: CircuitBreakerState::Closed,
        }
    }

    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        if self.state == CircuitBreakerState::HalfOpen {
            self.state = CircuitBreakerState::Closed;
            self.opened_at_ms = None;
        }
    }

    pub fn record_failure(&mut self, now_ms: TimestampMs) {
        self.consecutive_failures += 1;
        if self.consecutive_failures >= self.failure_threshold {
            self.state = CircuitBreakerState::Open;
            self.opened_at_ms = Some(now_ms);
        }
    }

    pub fn can_attempt(&mut self, now_ms: TimestampMs) -> bool {
        match self.state {
            CircuitBreakerState::Closed => true,
            CircuitBreakerState::HalfOpen => true,
            CircuitBreakerState::Open => {
                if now_ms.saturating_sub(self.opened_at_ms.unwrap_or(0)) >= self.cooldown_ms {
                    self.state = CircuitBreakerState::HalfOpen;
                    true
                } else {
                    false
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::Instrument;
    use rust_decimal_macros::dec;

    fn position(
        venue: &str,
        qty: Decimal,
        mark: Decimal,
        liq: Decimal,
        adl: Option<Decimal>,
    ) -> PositionSnapshot {
        PositionSnapshot {
            instrument: Instrument::new(venue, "BTC-USDT-PERP"),
            signed_quantity: qty,
            entry_price: Some(mark),
            mark_price: mark,
            liquidation_price: Some(liq),
            margin_ratio: dec!(0.2),
            isolated_margin: dec!(1000.0),
            adl_percentile: adl,
            updated_at_ms: 1,
        }
    }

    #[test]
    fn warns_below_fifteen_percent_liquidation_buffer() {
        let guard = MarginGuard::new(MarginGuardConfig::default());
        // (100 - 90) / 100 = 10%
        let assessment = guard.assess(&[position("a", dec!(1.0), dec!(100.0), dec!(90.0), None)]);
        assert_eq!(assessment.severity, RiskSeverity::Warn);
        assert!(assessment.symmetric_deleverage_plan.is_empty());
    }

    #[test]
    fn critical_buffer_generates_symmetric_ladder_on_both_legs() {
        let guard = MarginGuard::new(MarginGuardConfig::default());
        // Long leg is 5% away from liquidation; short leg is healthy. Both must reduce.
        let assessment = guard.assess(&[
            position("a", dec!(2.0), dec!(100.0), dec!(95.0), None),
            position("b", dec!(-2.0), dec!(100.0), dec!(150.0), None),
        ]);

        assert_eq!(assessment.severity, RiskSeverity::Critical);
        assert_eq!(assessment.symmetric_deleverage_plan.len(), 6);
        assert!(assessment
            .symmetric_deleverage_plan
            .iter()
            .any(|intent| intent.venue == "b" && intent.side == Side::Buy && intent.reduce_only));
        assert_eq!(assessment.symmetric_deleverage_plan[0].quantity, dec!(0.5));
    }

    #[test]
    fn high_adl_percentile_opens_circuit_breaker_action() {
        let guard = MarginGuard::new(MarginGuardConfig::default());
        let assessment = guard.assess(&[position(
            "a",
            dec!(1.0),
            dec!(100.0),
            dec!(50.0),
            Some(dec!(0.95)),
        )]);
        assert_eq!(assessment.severity, RiskSeverity::Critical);
        assert!(assessment.circuit_breaker_open);
    }

    #[test]
    fn circuit_breaker_moves_open_then_half_open() {
        let mut breaker = CircuitBreaker::new(2, 1_000);
        breaker.record_failure(100);
        assert!(breaker.can_attempt(101));
        breaker.record_failure(102);
        assert!(!breaker.can_attempt(500));
        assert!(breaker.can_attempt(1_200));
        assert_eq!(breaker.state, CircuitBreakerState::HalfOpen);
    }
}
