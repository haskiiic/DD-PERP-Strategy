use async_trait::async_trait;
use perp_adapters::binance::{BinanceMarketDataConnector, BINANCE_VENUE};
use perp_adapters::bybit::{BybitMarketDataConnector, BYBIT_VENUE};
use perp_adapters::{
    build_execution_clients, build_instrument_catalog, unix_time_ms, AdapterError,
    ExecutionClients, ExecutionMode, LatencyRecorder,
};
use perp_core::{
    ExecutionReport, Instrument, OrderRequest, OrderStatus, OrderType, Side, TimeInForce,
};
use perp_execution::{
    align_order_pair_quantities, AtomicSpreadExecutor, ExecutionError, ExecutionGateway,
    PairExecutionOutcome, SpreadOrderState,
};
use perp_ledger::{
    format_ascii_reconciliation, timestamp_ns, Ledger, LedgerEvent, LedgerExecutionGateway,
    LedgerRecorder,
};
use perp_market_data::{MarketDataConnector, MarketDataError, MarketDataEvent};
use perp_runtime::RuntimeError;
use perp_strategy::{SpreadModelConfig, SpreadSignalEngine};
use rust_decimal::Decimal;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::task::JoinSet;
use tokio::time::timeout;

use crate::{DryRunScenario, Engine, EngineConfig, StrategyConfig};

#[derive(Debug, Error)]
pub enum EngineRunError {
    #[error("invalid runtime affinity: {0}")]
    Runtime(#[from] RuntimeError),
    #[error("adapter initialization failed: {0}")]
    Adapter(#[from] AdapterError),
    #[error("market data subscription failed: {0}")]
    MarketData(#[from] MarketDataError),
    #[error("ledger initialization failed: {0}")]
    Ledger(#[from] perp_ledger::LedgerError),
}

#[derive(Default)]
struct RunnerStats {
    market_events: u64,
    l2_events: u64,
    mark_events: u64,
    heartbeats: u64,
    disconnects: u64,
    heartbeat_rtt_micros: HashMap<String, u64>,
    quotes_logged: u64,
    actionable_signals: u64,
    executions_started: u64,
    executions_completed: u64,
    hedged: u64,
    cooling_down: u64,
    failed: u64,
    decision_latency: LatencyRecorder,
    pair_latency: LatencyRecorder,
}

pub async fn run_end_to_end(config: EngineConfig) -> Result<(), EngineRunError> {
    perp_runtime::CoreAffinityManager::new(config.affinity)?;

    let binance_config = config.binance.clone();
    let bybit_config = config.bybit.clone();
    let binance_mode = binance_config.execution_mode;
    let bybit_mode = bybit_config.execution_mode;
    let binance_symbols = config.binance_symbols.clone();
    let bybit_symbols = config.bybit_symbols.clone();
    let strategy = config.strategy;
    let execution_config = config.execution;
    let instrument_filter_overrides = config.instrument_filters.clone();

    let instrument_catalog = build_instrument_catalog(
        &binance_config,
        &bybit_config,
        &binance_symbols,
        &bybit_symbols,
        &instrument_filter_overrides,
    )
    .await?;
    let execution_clients =
        build_execution_clients(&binance_config, &bybit_config, &instrument_catalog).await?;
    let ledger_enabled = config.ledger.enabled;
    let ledger_directory = config.ledger.directory.clone();
    let ledger = Ledger::start(config.ledger.clone())?;
    let ledger_recorder = ledger.recorder();
    let account_snapshot_interval_ms = config.ledger.account_snapshot_interval_ms;
    let (mut engine, mut market_data_rx) = Engine::new(config);

    let mut binance_connector = None;
    if !binance_symbols.is_empty() {
        let connector = BinanceMarketDataConnector::new(binance_config);
        let instruments = binance_symbols
            .iter()
            .map(|symbol| Instrument::new(BINANCE_VENUE, symbol.clone()))
            .collect();
        let rx = connector.subscribe_l2(instruments).await?;
        forward_market_data(rx, engine.market_data_sender());
        binance_connector = Some(connector);
    }

    let mut bybit_connector = None;
    if !bybit_symbols.is_empty() {
        let connector = BybitMarketDataConnector::new(bybit_config);
        let instruments = bybit_symbols
            .iter()
            .map(|symbol| Instrument::new(BYBIT_VENUE, symbol.clone()))
            .collect();
        let rx = connector.subscribe_l2(instruments).await?;
        forward_market_data(rx, engine.market_data_sender());
        bybit_connector = Some(connector);
    }

    println!(
        "BOOT symbols={:?} filters={} binance={:?} bybit={:?} target_notional={} threshold={} scenario={:?}",
        common_symbols(&binance_symbols, &bybit_symbols),
        instrument_catalog.len(),
        binance_mode,
        bybit_mode,
        strategy.target_notional,
        strategy.min_net_spread,
        strategy.dry_run_scenario,
    );

    let mut account_tasks = Vec::new();
    for source in execution_clients
        .account_fetchers
        .iter()
        .filter(|_| ledger_enabled)
    {
        let symbols = match source.venue.as_str() {
            BINANCE_VENUE => binance_symbols.clone(),
            BYBIT_VENUE => bybit_symbols.clone(),
            _ => Vec::new(),
        };
        if symbols.is_empty() {
            continue;
        }
        account_tasks.push(spawn_account_snapshot_task(
            source.fetcher.clone(),
            symbols,
            Duration::from_millis(account_snapshot_interval_ms.max(250)),
            ledger_recorder.clone(),
        ));
    }

    let mut stats = RunnerStats::default();
    let mut executions = JoinSet::new();
    let mut signal_sequence = 0u64;
    let mut last_quote_log_ms = HashMap::<String, u64>::new();
    let mut last_execution_ms = HashMap::<String, u64>::new();
    let mut shutdown_reason = "market-data channel closed";
    // Keep one signal future alive across select iterations. Recreating it in
    // the loop can miss SIGINT while continuous market-data events are ready.
    let mut ctrl_c = Box::pin(tokio::signal::ctrl_c());

    loop {
        tokio::select! {
            event = market_data_rx.recv() => {
                let Some(event) = event else { break };
                stats.market_events += 1;
                let trigger_symbol = observe_event_kind(&event, &mut stats, &ledger_recorder);
                engine.apply_market_data(&event);
                if let Some(symbol) = trigger_symbol {
                    let started = Instant::now();
                    if let Some(evaluation) = evaluate_symbol(&engine, &symbol, strategy) {
                        stats.decision_latency.record(started.elapsed());
                        log_quote_and_maybe_execute(
                            evaluation,
                            &symbol,
                            strategy,
                            execution_config,
                            binance_mode,
                            bybit_mode,
                            &execution_clients,
                            &ledger_recorder,
                            &mut executions,
                            &mut stats,
                            &mut signal_sequence,
                            &mut last_quote_log_ms,
                            &mut last_execution_ms,
                        );
                    }
                }
            }
            completion = executions.join_next(), if !executions.is_empty() => {
                if let Some(completion) = completion {
                    handle_execution_completion(completion, &mut stats, &ledger_recorder);
                }
            }
            ctrl_c_result = &mut ctrl_c => {
                if let Err(err) = ctrl_c_result {
                    tracing::warn!(error = %err, "failed to listen for Ctrl+C");
                }
                shutdown_reason = "ctrl-c";
                break;
            }
        }
    }

    println!("SHUTDOWN reason={shutdown_reason}; closing venue connectors");
    for task in &account_tasks {
        task.abort();
    }
    if let Some(connector) = &binance_connector {
        let _ = connector.close().await;
    }
    if let Some(connector) = &bybit_connector {
        let _ = connector.close().await;
    }

    while !executions.is_empty() {
        match timeout(Duration::from_millis(500), executions.join_next()).await {
            Ok(Some(completion)) => {
                handle_execution_completion(completion, &mut stats, &ledger_recorder)
            }
            Ok(None) => break,
            Err(_) => {
                executions.abort_all();
                break;
            }
        }
    }

    engine.clear_state();
    print_summary(&stats, &execution_clients);
    match ledger.shutdown() {
        Ok(snapshot) => {
            if ledger_enabled {
                print!("{}", format_ascii_reconciliation(&snapshot));
                println!(
                    "LEDGER_STATE path={} recent_trades={} accounts={}",
                    ledger_directory.join("state_summary.json").display(),
                    snapshot.recent_trades.len(),
                    snapshot.accounts.len(),
                );
            }
        }
        Err(err) => tracing::warn!(error = %err, "ledger shutdown failed"),
    }
    Ok(())
}

fn forward_market_data(
    mut adapter_rx: tokio::sync::mpsc::Receiver<MarketDataEvent>,
    engine_tx: tokio::sync::mpsc::Sender<MarketDataEvent>,
) {
    tokio::spawn(async move {
        while let Some(event) = adapter_rx.recv().await {
            if engine_tx.send(event).await.is_err() {
                break;
            }
        }
    });
}

fn spawn_account_snapshot_task(
    fetcher: Arc<dyn perp_adapters::account::AccountSnapshotFetcher>,
    symbols: Vec<String>,
    interval: Duration,
    recorder: LedgerRecorder,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match fetcher.fetch_account_snapshots(&symbols).await {
                Ok(snapshots) => {
                    for snapshot in snapshots {
                        recorder.try_send(LedgerEvent::AccountSnapshot(snapshot));
                    }
                }
                Err(err) => tracing::warn!(error = %err, "account snapshot fetch failed"),
            }
            tokio::time::sleep(interval).await;
        }
    })
}

fn observe_event_kind(
    event: &MarketDataEvent,
    stats: &mut RunnerStats,
    ledger_recorder: &LedgerRecorder,
) -> Option<String> {
    match event {
        MarketDataEvent::L2Snapshot { instrument, .. }
        | MarketDataEvent::L2Delta { instrument, .. } => {
            stats.l2_events += 1;
            Some(instrument.symbol.clone())
        }
        MarketDataEvent::MarkPrice {
            instrument,
            mark_price,
            timestamp_ms,
            ..
        } => {
            stats.mark_events += 1;
            ledger_recorder.record_mark_price(instrument.clone(), *mark_price, *timestamp_ms);
            Some(instrument.symbol.clone())
        }
        MarketDataEvent::Heartbeat {
            venue, rtt_micros, ..
        } => {
            stats.heartbeats += 1;
            if let Some(rtt) = rtt_micros {
                stats.heartbeat_rtt_micros.insert(venue.clone(), *rtt);
            }
            None
        }
        MarketDataEvent::Disconnected { .. } => {
            stats.disconnects += 1;
            None
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpreadDirection {
    ShortBinanceLongBybit,
    ShortBybitLongBinance,
}

impl SpreadDirection {
    fn label(self) -> &'static str {
        match self {
            Self::ShortBinanceLongBybit => "S:BIN/B:BYB",
            Self::ShortBybitLongBinance => "S:BYB/B:BIN",
        }
    }
}

struct DirectionEvaluation {
    signal: perp_core::Signal,
    direction: SpreadDirection,
    actionable: bool,
}

fn evaluate_symbol(
    engine: &Engine,
    symbol: &str,
    strategy: StrategyConfig,
) -> Option<DirectionEvaluation> {
    let first = evaluate_direction(
        engine,
        symbol,
        BINANCE_VENUE,
        BYBIT_VENUE,
        SpreadDirection::ShortBinanceLongBybit,
        strategy,
    );
    let second = evaluate_direction(
        engine,
        symbol,
        BYBIT_VENUE,
        BINANCE_VENUE,
        SpreadDirection::ShortBybitLongBinance,
        strategy,
    );
    match (first, second) {
        (Some(a), Some(b)) => {
            let edge_a = a.signal.net_spread + a.signal.predicted_funding_edge;
            let edge_b = b.signal.net_spread + b.signal.predicted_funding_edge;
            if edge_a >= edge_b {
                Some(a)
            } else {
                Some(b)
            }
        }
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn evaluate_direction(
    engine: &Engine,
    symbol: &str,
    sell_venue: &str,
    buy_venue: &str,
    direction: SpreadDirection,
    strategy: StrategyConfig,
) -> Option<DirectionEvaluation> {
    let sell_instrument = Instrument::new(sell_venue, symbol);
    let buy_instrument = Instrument::new(buy_venue, symbol);
    let sell_book = engine.book(&sell_instrument)?;
    let buy_book = engine.book(&buy_instrument)?;

    let model = SpreadSignalEngine::new(SpreadModelConfig {
        target_notional: strategy.target_notional,
        sell_taker_fee_rate: taker_fee(sell_venue, strategy),
        buy_taker_fee_rate: taker_fee(buy_venue, strategy),
        slippage_buffer: strategy.slippage_buffer,
        min_net_spread: strategy.min_net_spread,
        predicted_funding_edge: Decimal::ZERO,
    });
    let mut signal = model
        .evaluate(
            &sell_instrument,
            sell_book,
            &buy_instrument,
            buy_book,
            "pending",
            unix_time_ms(),
        )
        .ok()?;
    signal.predicted_funding_edge =
        funding_edge(engine, &sell_instrument, &buy_instrument, signal.buy_vwap);
    let actionable = model.is_actionable(&signal)
        && mark_data_ready(
            engine,
            &sell_instrument,
            &buy_instrument,
            unix_time_ms(),
            strategy.market_data_max_age_ms,
        )
        && orderbook_data_ready(
            sell_book,
            buy_book,
            unix_time_ms(),
            strategy.orderbook_max_age_ms,
        );
    Some(DirectionEvaluation {
        signal,
        direction,
        actionable,
    })
}

fn orderbook_data_ready(
    sell_book: &perp_core::LocalOrderBook,
    buy_book: &perp_core::LocalOrderBook,
    now_ms: u64,
    max_age_ms: u64,
) -> bool {
    [sell_book, buy_book].into_iter().all(|book| {
        book.updated_at_ms
            .is_some_and(|updated_at| now_ms.saturating_sub(updated_at) <= max_age_ms)
    })
}

fn mark_data_ready(
    engine: &Engine,
    sell_instrument: &Instrument,
    buy_instrument: &Instrument,
    now_ms: u64,
    max_age_ms: u64,
) -> bool {
    [sell_instrument, buy_instrument]
        .into_iter()
        .all(|instrument| {
            engine
                .mark_state(instrument)
                .and_then(|state| state.updated_at_ms)
                .is_some_and(|updated_at| now_ms.saturating_sub(updated_at) <= max_age_ms)
                && engine
                    .mark_state(instrument)
                    .and_then(|state| state.funding_rate)
                    .is_some()
        })
}

fn taker_fee(venue: &str, strategy: StrategyConfig) -> Decimal {
    match venue {
        BINANCE_VENUE => strategy.binance_taker_fee_rate,
        BYBIT_VENUE => strategy.bybit_taker_fee_rate,
        _ => Decimal::ZERO,
    }
}

fn funding_edge(
    engine: &Engine,
    short_instrument: &Instrument,
    long_instrument: &Instrument,
    reference_price: Decimal,
) -> Decimal {
    // Positive perpetual funding is paid by longs and received by shorts.
    // Therefore the carry edge of short A + long B is (rate_A - rate_B),
    // converted from a rate into per-unit price edge at the executable VWAP.
    let short_rate = engine
        .mark_state(short_instrument)
        .and_then(|state| state.funding_rate)
        .unwrap_or(Decimal::ZERO);
    let long_rate = engine
        .mark_state(long_instrument)
        .and_then(|state| state.funding_rate)
        .unwrap_or(Decimal::ZERO);
    (short_rate - long_rate) * reference_price
}

#[allow(clippy::too_many_arguments)]
fn log_quote_and_maybe_execute(
    mut evaluation: DirectionEvaluation,
    symbol: &str,
    strategy: StrategyConfig,
    execution_config: perp_execution::AtomicExecutionConfig,
    binance_mode: ExecutionMode,
    bybit_mode: ExecutionMode,
    clients: &ExecutionClients,
    ledger_recorder: &LedgerRecorder,
    executions: &mut JoinSet<(String, String, PairExecutionOutcome, Duration)>,
    stats: &mut RunnerStats,
    signal_sequence: &mut u64,
    last_quote_log_ms: &mut HashMap<String, u64>,
    last_execution_ms: &mut HashMap<String, u64>,
) {
    let now = unix_time_ms();
    let edge = evaluation.signal.net_spread + evaluation.signal.predicted_funding_edge;
    let edge_bps = if evaluation.signal.buy_vwap > Decimal::ZERO {
        edge / evaluation.signal.buy_vwap * Decimal::from(10_000u32)
    } else {
        Decimal::ZERO
    };
    let should_log = now.saturating_sub(last_quote_log_ms.get(symbol).copied().unwrap_or_default())
        >= strategy.quote_log_interval_ms;
    if should_log {
        stats.quotes_logged += 1;
        last_quote_log_ms.insert(symbol.to_owned(), now);
        println!(
            "QUOTE sym={} dir={} sell_vwap={} buy_vwap={} net={} funding_edge={} edge_bps={} action={}",
            symbol,
            evaluation.direction.label(),
            fmt_price(evaluation.signal.sell_vwap),
            fmt_price(evaluation.signal.buy_vwap),
            fmt_price(evaluation.signal.net_spread),
            fmt_price(evaluation.signal.predicted_funding_edge),
            fmt_price(edge_bps),
            evaluation.actionable,
        );
    }

    if !evaluation.actionable {
        return;
    }
    if strategy.max_executions != 0 && stats.executions_started >= strategy.max_executions {
        return;
    }
    if executions.len() >= strategy.max_concurrent_pairs {
        return;
    }
    if now.saturating_sub(last_execution_ms.get(symbol).copied().unwrap_or_default())
        < strategy.execution_cooldown_ms
    {
        return;
    }

    *signal_sequence += 1;
    let sequence = *signal_sequence;
    evaluation.signal.signal_id = format!("s{sequence:06}");
    let (mut long_order, mut short_order) = orders_for_signal(&evaluation.signal, sequence, now);
    if let Err(err) = align_order_pair_quantities(
        &mut long_order,
        &mut short_order,
        &clients.instrument_catalog,
    ) {
        tracing::warn!(error = %err, "precision alignment rejected signal");
        return;
    }
    if long_order.quantity <= Decimal::ZERO || short_order.quantity <= Decimal::ZERO {
        tracing::warn!(
            target_notional = %evaluation.signal.target_notional,
            "rounded order quantity is zero; refusing execution"
        );
        return;
    }
    stats.actionable_signals += 1;
    let Some(long_gateway) = gateway_for_signal_leg(
        clients,
        ledger_recorder,
        &long_order.instrument,
        mode_for_venue(
            long_order.instrument.venue.0.as_str(),
            binance_mode,
            bybit_mode,
        ),
        strategy,
        execution_config.leg_timeout_ms,
        long_order.limit_price.or(long_order.reference_price),
    ) else {
        tracing::warn!(venue = %long_order.instrument.venue, "no execution gateway for long leg");
        return;
    };
    let Some(short_gateway) = gateway_for_signal_leg(
        clients,
        ledger_recorder,
        &short_order.instrument,
        mode_for_venue(
            short_order.instrument.venue.0.as_str(),
            binance_mode,
            bybit_mode,
        ),
        strategy,
        execution_config.leg_timeout_ms,
        short_order.limit_price.or(short_order.reference_price),
    ) else {
        tracing::warn!(venue = %short_order.instrument.venue, "no execution gateway for short leg");
        return;
    };

    stats.executions_started += 1;
    println!(
        "SIGNAL id={} sym={} qty={} long={}:{} short={}:{} edge_bps={}",
        evaluation.signal.signal_id,
        symbol,
        long_order.quantity,
        long_order.instrument.venue,
        long_order
            .limit_price
            .map(fmt_price)
            .unwrap_or_else(|| "market".into()),
        short_order.instrument.venue,
        short_order
            .limit_price
            .map(fmt_price)
            .unwrap_or_else(|| "market".into()),
        fmt_price(edge_bps),
    );
    last_execution_ms.insert(symbol.to_owned(), now);
    let executor = AtomicSpreadExecutor::new(long_gateway, short_gateway, execution_config);
    let signal_id = evaluation.signal.signal_id.clone();
    let round_trip_id = evaluation.signal.signal_id.clone();
    executions.spawn(async move {
        let started = Instant::now();
        let outcome = executor.execute_pair(long_order, short_order).await;
        (signal_id, round_trip_id, outcome, started.elapsed())
    });
}

fn mode_for_venue(
    venue: &str,
    binance_mode: ExecutionMode,
    bybit_mode: ExecutionMode,
) -> ExecutionMode {
    match venue {
        BINANCE_VENUE => binance_mode,
        BYBIT_VENUE => bybit_mode,
        _ => ExecutionMode::DryRun,
    }
}

fn gateway_for_signal_leg(
    clients: &ExecutionClients,
    ledger_recorder: &LedgerRecorder,
    instrument: &Instrument,
    mode: ExecutionMode,
    strategy: StrategyConfig,
    leg_timeout_ms: u64,
    reference_price: Option<Decimal>,
) -> Option<Arc<dyn ExecutionGateway>> {
    let gateway = clients.gateway(instrument.venue.0.as_str())?;
    let gateway = if mode == ExecutionMode::DryRun
        && strategy.dry_run_scenario == DryRunScenario::PartialLongLegAndTimeout
    {
        Arc::new(ScenarioDryRunGateway {
            inner: gateway,
            timeout: Duration::from_millis(leg_timeout_ms + 20),
            reference_price,
        }) as Arc<dyn ExecutionGateway>
    } else {
        gateway
    };
    let gateway = if mode == ExecutionMode::DryRun {
        Arc::new(FeeModelingDryRunGateway {
            inner: gateway,
            taker_fee_rate: taker_fee(instrument.venue.0.as_str(), strategy),
        }) as Arc<dyn ExecutionGateway>
    } else {
        gateway
    };
    Some(Arc::new(LedgerExecutionGateway::new(
        gateway,
        ledger_recorder.clone(),
    )))
}

fn orders_for_signal(
    signal: &perp_core::Signal,
    sequence: u64,
    now_ms: u64,
) -> (OrderRequest, OrderRequest) {
    let reference_price = (signal.buy_vwap + signal.sell_vwap) / Decimal::from(2u32);
    let quantity = if reference_price > Decimal::ZERO {
        signal.target_notional / reference_price
    } else {
        Decimal::ZERO
    };
    let long = OrderRequest {
        client_order_id: format!("s{sequence:06}l1"),
        instrument: signal.long_instrument.clone(),
        side: Side::Buy,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::ImmediateOrCancel,
        quantity,
        limit_price: Some(signal.buy_limit_price),
        reference_price: Some(signal.buy_vwap),
        reduce_only: false,
        created_at_ms: now_ms,
    };
    let short = OrderRequest {
        client_order_id: format!("s{sequence:06}l2"),
        instrument: signal.short_instrument.clone(),
        side: Side::Sell,
        order_type: OrderType::Limit,
        time_in_force: TimeInForce::ImmediateOrCancel,
        quantity,
        limit_price: Some(signal.sell_limit_price),
        reference_price: Some(signal.sell_vwap),
        reduce_only: false,
        created_at_ms: now_ms,
    };
    (long, short)
}

struct FeeModelingDryRunGateway {
    inner: Arc<dyn ExecutionGateway>,
    taker_fee_rate: Decimal,
}

#[async_trait]
impl ExecutionGateway for FeeModelingDryRunGateway {
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError> {
        let mut report = self.inner.place_order(request).await?;
        if report.total_fee == Decimal::ZERO && report.filled_quantity > Decimal::ZERO {
            if let Some(price) = report.average_fill_price {
                report.total_fee = report.filled_quantity * price * self.taker_fee_rate;
            }
        }
        Ok(report)
    }
}

struct ScenarioDryRunGateway {
    inner: Arc<dyn ExecutionGateway>,
    timeout: Duration,
    reference_price: Option<Decimal>,
}

#[async_trait]
impl ExecutionGateway for ScenarioDryRunGateway {
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError> {
        if request.client_order_id.ends_with("-chase") {
            // The atomic executor wraps this future in its own bounded timeout;
            // sleeping past that point deterministically exercises the recovery
            // path without depending on fragile wall-clock ordering in tests.
            tokio::time::sleep(self.timeout).await;
            return Err(ExecutionError::Timeout);
        }

        let mut report = self.inner.place_order(request.clone()).await?;
        if report.average_fill_price.is_none() {
            report.average_fill_price = self.reference_price;
        }
        if request.client_order_id.ends_with("l1") {
            report.filled_quantity = (report.ordered_quantity / Decimal::from(2u32)).round_dp(8);
            report.status = OrderStatus::Expired;
        }
        Ok(report)
    }
}

fn handle_execution_completion(
    completion: Result<(String, String, PairExecutionOutcome, Duration), tokio::task::JoinError>,
    stats: &mut RunnerStats,
    ledger_recorder: &LedgerRecorder,
) {
    let Ok((signal_id, round_trip_id, outcome, elapsed)) = completion else {
        stats.failed += 1;
        tracing::warn!("execution task join failed");
        return;
    };
    stats.executions_completed += 1;
    stats.pair_latency.record(elapsed);
    let signed_filled = |reports: &[ExecutionReport]| {
        reports.iter().fold(Decimal::ZERO, |acc, report| {
            acc + match report.side {
                Side::Buy => report.filled_quantity,
                Side::Sell => -report.filled_quantity,
            }
        })
    };
    let leg1_filled = signed_filled(&outcome.leg1_reports).abs();
    let leg2_filled = signed_filled(&outcome.leg2_reports).abs();
    let fully_hedged = leg1_filled == leg2_filled && leg1_filled > Decimal::ZERO;
    let chase_attempted = outcome
        .deviation_log
        .as_ref()
        .map(|deviation| deviation.chase_attempted)
        .unwrap_or(false);
    let flatten_attempted = outcome
        .deviation_log
        .as_ref()
        .map(|deviation| !deviation.flatten_client_order_ids.is_empty())
        .unwrap_or(false);
    ledger_recorder.record_pair_complete(
        round_trip_id,
        format!("{:?}", outcome.final_state),
        chase_attempted,
        flatten_attempted,
        fully_hedged,
        timestamp_ns(),
    );
    if fully_hedged {
        stats.hedged += 1;
    }
    match outcome.final_state {
        SpreadOrderState::CoolingDown => stats.cooling_down += 1,
        SpreadOrderState::Failed => stats.failed += 1,
        _ => {}
    }
    let path = outcome
        .transitions
        .iter()
        .map(|transition| format!("{:?}", transition.to))
        .collect::<Vec<_>>()
        .join(">");
    for report in outcome
        .leg1_reports
        .iter()
        .chain(outcome.leg2_reports.iter())
    {
        println!(
            "FILL id={} cid={} venue={} side={:?} status={:?} filled={}/{} px={} fee={}",
            signal_id,
            report.client_order_id,
            report.instrument.venue,
            report.side,
            report.status,
            report.filled_quantity,
            report.ordered_quantity,
            report
                .average_fill_price
                .map(fmt_price)
                .unwrap_or_else(|| "none".into()),
            report.total_fee,
        );
    }
    if let Some(deviation) = &outcome.deviation_log {
        println!(
            "EXEC id={} state={:?} elapsed_us={} leg1_total={} leg2_total={} chase_timeout={} flat_fill={} unflat={} path={}",
            signal_id,
            outcome.final_state,
            elapsed.as_micros(),
            leg1_filled,
            leg2_filled,
            deviation.chase_timed_out,
            deviation.flatten_filled_quantity,
            deviation.unflattened_quantity,
            path,
        );
    } else {
        println!(
            "EXEC id={} state={:?} elapsed_us={} leg1_total={} leg2_total={} path={}",
            signal_id,
            outcome.final_state,
            elapsed.as_micros(),
            leg1_filled,
            leg2_filled,
            path,
        );
    }
}

fn print_summary(stats: &RunnerStats, clients: &ExecutionClients) {
    println!(
        "SUMMARY events={} l2={} marks={} heartbeats={} disconnects={} rtt_binance_us={} rtt_bybit_us={} quotes={} actionable={} exec_started={} exec_completed={} hedged={} cooling={} failed={} state_cleared=true",
        stats.market_events,
        stats.l2_events,
        stats.mark_events,
        stats.heartbeats,
        stats.disconnects,
        optional_u64(stats.heartbeat_rtt_micros.get(BINANCE_VENUE)),
        optional_u64(stats.heartbeat_rtt_micros.get(BYBIT_VENUE)),
        stats.quotes_logged,
        stats.actionable_signals,
        stats.executions_started,
        stats.executions_completed,
        stats.hedged,
        stats.cooling_down,
        stats.failed,
    );
    println!(
        "DECISION_LATENCY {}",
        format_distribution(&stats.decision_latency)
    );
    println!("PAIR_LATENCY {}", format_distribution(&stats.pair_latency));
    println!(
        "ORDER_LATENCY {}",
        format_distribution(&clients.latency_recorder)
    );
}

fn optional_u64(value: Option<&u64>) -> String {
    value
        .map(ToString::to_string)
        .unwrap_or_else(|| "na".into())
}

fn format_distribution(recorder: &LatencyRecorder) -> String {
    match recorder.distribution() {
        Some(distribution) => format!(
            "n={} min_us={} p50_us={} p95_us={} p99_us={} max_us={}",
            distribution.count,
            distribution.min_micros,
            distribution.p50_micros,
            distribution.p95_micros,
            distribution.p99_micros,
            distribution.max_micros,
        ),
        None => "n=0".into(),
    }
}

fn fmt_price(value: Decimal) -> String {
    value.round_dp(6).to_string()
}

fn common_symbols(binance_symbols: &[String], bybit_symbols: &[String]) -> Vec<String> {
    binance_symbols
        .iter()
        .filter(|symbol| bybit_symbols.contains(*symbol))
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn orders_use_side_aware_ioc_protection_prices_and_compact_client_ids() {
        let signal = perp_core::Signal {
            signal_id: "s1".into(),
            long_instrument: Instrument::new(BYBIT_VENUE, "BTCUSDT"),
            short_instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            target_notional: dec!(100.0),
            buy_vwap: dec!(101.0),
            sell_vwap: dec!(102.0),
            buy_limit_price: dec!(101.2),
            sell_limit_price: dec!(101.8),
            gross_spread: dec!(1.0),
            taker_fee_cost: dec!(0.1),
            slippage_buffer: dec!(0.01),
            net_spread: dec!(0.89),
            predicted_funding_edge: Decimal::ZERO,
            created_at_ms: 1,
        };
        let (long, short) = orders_for_signal(&signal, 7, 2);
        assert_eq!(long.client_order_id, "s000007l1");
        assert_eq!(short.client_order_id, "s000007l2");
        assert_eq!(long.quantity, dec!(0.9852216748768472906403940887));
        assert_eq!(long.limit_price, Some(dec!(101.2)));
        assert_eq!(short.limit_price, Some(dec!(101.8)));
    }

    #[tokio::test]
    async fn scenario_gateway_exercises_partial_fill_timeout_and_flatten_path() {
        let recorder = Arc::new(LatencyRecorder::default());
        let inner: Arc<dyn ExecutionGateway> = Arc::new(
            perp_adapters::DryRunExecutionGateway::new(BINANCE_VENUE, recorder),
        );
        let gateway = ScenarioDryRunGateway {
            inner,
            timeout: Duration::from_millis(20),
            reference_price: Some(dec!(100.0)),
        };
        let mut report = gateway
            .place_order(OrderRequest {
                client_order_id: "d000001l1".into(),
                instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
                side: Side::Buy,
                order_type: OrderType::Limit,
                time_in_force: TimeInForce::ImmediateOrCancel,
                quantity: dec!(1.0),
                limit_price: Some(dec!(100.0)),
                reference_price: Some(dec!(100.0)),
                reduce_only: false,
                created_at_ms: 1,
            })
            .await
            .unwrap();
        assert_eq!(report.status, OrderStatus::Expired);
        assert_eq!(report.filled_quantity, dec!(0.5));

        let chase = OrderRequest {
            client_order_id: "d000001l1-chase".into(),
            ..report_request_template()
        };
        let result = timeout(Duration::from_millis(5), gateway.place_order(chase)).await;
        assert!(
            result.is_err(),
            "chase should remain pending past the executor deadline"
        );

        report = gateway
            .place_order(OrderRequest {
                client_order_id: "d000001l1-flatten-1".into(),
                ..report_request_template()
            })
            .await
            .unwrap();
        assert_eq!(report.status, OrderStatus::Filled);
    }

    #[test]
    fn evaluates_cross_venue_vwap_direction_and_signed_funding_edge() {
        let (mut engine, _rx) = Engine::new(EngineConfig::default());
        for (venue, bid, ask, funding) in [
            (BINANCE_VENUE, dec!(101.0), dec!(103.0), dec!(0.0001)),
            (BYBIT_VENUE, dec!(99.0), dec!(100.0), dec!(0.0)),
        ] {
            let instrument = Instrument::new(venue, "BTCUSDT");
            engine.apply_market_data(&MarketDataEvent::L2Snapshot {
                instrument: instrument.clone(),
                bids: vec![perp_core::PriceLevel::new(bid, dec!(10.0))],
                asks: vec![perp_core::PriceLevel::new(ask, dec!(10.0))],
                sequence: Some(1),
                timestamp_ms: unix_time_ms(),
            });
            engine.apply_market_data(&MarketDataEvent::MarkPrice {
                instrument,
                mark_price: (bid + ask) / Decimal::from(2u32),
                funding_rate: Some(funding),
                next_funding_time_ms: None,
                timestamp_ms: unix_time_ms(),
            });
        }

        let evaluation = evaluate_symbol(&engine, "BTCUSDT", StrategyConfig::default()).unwrap();
        assert_eq!(evaluation.direction, SpreadDirection::ShortBinanceLongBybit);
        assert_eq!(evaluation.signal.sell_vwap, dec!(101.0));
        assert_eq!(evaluation.signal.buy_vwap, dec!(100.0));
        assert_eq!(evaluation.signal.predicted_funding_edge, dec!(0.0100));
        assert!(evaluation.actionable);

        engine.apply_market_data(&MarketDataEvent::L2Snapshot {
            instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            bids: vec![perp_core::PriceLevel::new(dec!(101.0), dec!(10.0))],
            asks: vec![perp_core::PriceLevel::new(dec!(103.0), dec!(10.0))],
            sequence: Some(2),
            timestamp_ms: 1,
        });
        let stale_book = evaluate_symbol(&engine, "BTCUSDT", StrategyConfig::default()).unwrap();
        assert!(
            !stale_book.actionable,
            "stale orderbook must block execution"
        );
        engine.apply_market_data(&MarketDataEvent::L2Snapshot {
            instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            bids: vec![perp_core::PriceLevel::new(dec!(101.0), dec!(10.0))],
            asks: vec![perp_core::PriceLevel::new(dec!(103.0), dec!(10.0))],
            sequence: Some(3),
            timestamp_ms: unix_time_ms(),
        });

        engine.apply_market_data(&MarketDataEvent::MarkPrice {
            instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            mark_price: dec!(102.0),
            funding_rate: Some(dec!(0.0001)),
            next_funding_time_ms: None,
            timestamp_ms: 1,
        });
        let stale = evaluate_symbol(&engine, "BTCUSDT", StrategyConfig::default()).unwrap();
        assert!(
            !stale.actionable,
            "stale funding/mark data must block execution"
        );
    }

    #[tokio::test]
    async fn atomic_executor_walks_dry_run_partial_timeout_and_flatten_to_cooldown() {
        let recorder = Arc::new(LatencyRecorder::default());
        let inner1: Arc<dyn ExecutionGateway> = Arc::new(
            perp_adapters::DryRunExecutionGateway::new(BINANCE_VENUE, recorder.clone()),
        );
        let inner2: Arc<dyn ExecutionGateway> = Arc::new(
            perp_adapters::DryRunExecutionGateway::new(BYBIT_VENUE, recorder),
        );
        let leg1_gateway = Arc::new(ScenarioDryRunGateway {
            inner: inner1,
            timeout: Duration::from_millis(25),
            reference_price: Some(dec!(100.0)),
        });
        let leg2_gateway = Arc::new(ScenarioDryRunGateway {
            inner: inner2,
            timeout: Duration::from_millis(25),
            reference_price: Some(dec!(100.0)),
        });
        let executor = AtomicSpreadExecutor::new(
            leg1_gateway,
            leg2_gateway,
            perp_execution::AtomicExecutionConfig {
                leg_timeout_ms: 5,
                chase_slippage_bps: 25,
                max_flatten_attempts: 2,
            },
        );
        let leg1 = OrderRequest {
            client_order_id: "d000001l1".into(),
            instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity: dec!(1.0),
            limit_price: Some(dec!(100.0)),
            reference_price: Some(dec!(100.0)),
            reduce_only: false,
            created_at_ms: 1,
        };
        let mut leg2 = leg1.clone();
        leg2.client_order_id = "d000001l2".into();
        leg2.instrument = Instrument::new(BYBIT_VENUE, "BTCUSDT");
        leg2.side = Side::Sell;

        let outcome = executor.execute_pair(leg1, leg2).await;
        assert_eq!(outcome.final_state, SpreadOrderState::CoolingDown);
        let deviation = outcome.deviation_log.unwrap();
        assert!(deviation.chase_attempted);
        assert!(deviation.chase_timed_out);
        assert_eq!(deviation.initial_deviation_quantity, dec!(0.5));
        assert_eq!(deviation.flatten_filled_quantity, dec!(0.5));
        assert_eq!(deviation.unflattened_quantity, Decimal::ZERO);
    }

    fn report_request_template() -> OrderRequest {
        OrderRequest {
            client_order_id: "unused".into(),
            instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            side: Side::Sell,
            order_type: OrderType::Market,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity: dec!(0.5),
            limit_price: None,
            reference_price: None,
            reduce_only: true,
            created_at_ms: 1,
        }
    }
}
