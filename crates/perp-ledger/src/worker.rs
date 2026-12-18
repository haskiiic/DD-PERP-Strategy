use crossbeam_channel::{bounded, Receiver, Sender};
use perp_core::{ExecutionReport, Instrument, Price, Quantity, Side, TimestampMs};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::accounting::{apply_fill_to_position, LedgerAction, PositionAccount};
use crate::storage::{read_fill_records, read_round_trips, LedgerStorage, SqliteStore};
use crate::{
    adverse_slippage_bps, instrument_key, AccountSnapshot, ArbitrageRoundTrip, LedgerFillRecord,
    LedgerMetrics, StateSummary, TimestampNs, TradeFillPair, TradeLegDetail,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct LedgerConfig {
    pub enabled: bool,
    pub directory: PathBuf,
    pub channel_capacity: usize,
    pub jsonl_enabled: bool,
    pub sqlite_enabled: bool,
    pub sync_data: bool,
    pub state_export_interval_ms: u64,
    pub account_snapshot_interval_ms: u64,
    pub recent_fill_limit: usize,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            directory: PathBuf::from("state/ledger"),
            channel_capacity: 4096,
            jsonl_enabled: true,
            sqlite_enabled: false,
            sync_data: true,
            state_export_interval_ms: 5_000,
            account_snapshot_interval_ms: 5_000,
            recent_fill_limit: 50,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("ledger json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("ledger sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("ledger journal corruption: {0}")]
    JournalCorruption(String),
    #[error("ledger worker join failed")]
    WorkerJoin,
}

#[derive(Clone, Debug)]
pub enum LedgerEvent {
    Fill {
        round_trip_id: String,
        action: LedgerAction,
        report: ExecutionReport,
        target_qty: Quantity,
        reference_price: Option<Price>,
        benchmark_price: Option<Price>,
        timestamp_ns: TimestampNs,
    },
    PairComplete {
        round_trip_id: String,
        final_state: String,
        chase_attempted: bool,
        flatten_attempted: bool,
        fully_hedged: bool,
        timestamp_ns: TimestampNs,
    },
    MarkPrice {
        instrument: Instrument,
        mark_price: Price,
        timestamp_ms: TimestampMs,
    },
    AccountSnapshot(AccountSnapshot),
    Shutdown,
}

#[derive(Clone)]
pub struct LedgerRecorder {
    sender: Option<Sender<LedgerEvent>>,
    dropped_events: Arc<AtomicU64>,
}

impl LedgerRecorder {
    pub fn disabled() -> Self {
        Self {
            sender: None,
            dropped_events: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn try_send(&self, event: LedgerEvent) {
        let Some(sender) = &self.sender else { return };
        if sender.try_send(event).is_err() {
            self.dropped_events.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_fill(
        &self,
        round_trip_id: String,
        action: LedgerAction,
        report: ExecutionReport,
        target_qty: Quantity,
        reference_price: Option<Price>,
        benchmark_price: Option<Price>,
        timestamp_ns: TimestampNs,
    ) {
        self.try_send(LedgerEvent::Fill {
            round_trip_id,
            action,
            report,
            target_qty,
            reference_price,
            benchmark_price,
            timestamp_ns,
        });
    }

    pub fn record_pair_complete(
        &self,
        round_trip_id: String,
        final_state: String,
        chase_attempted: bool,
        flatten_attempted: bool,
        fully_hedged: bool,
        timestamp_ns: TimestampNs,
    ) {
        self.try_send(LedgerEvent::PairComplete {
            round_trip_id,
            final_state,
            chase_attempted,
            flatten_attempted,
            fully_hedged,
            timestamp_ns,
        });
    }

    pub fn record_mark_price(
        &self,
        instrument: Instrument,
        mark_price: Price,
        timestamp_ms: TimestampMs,
    ) {
        self.try_send(LedgerEvent::MarkPrice {
            instrument,
            mark_price,
            timestamp_ms,
        });
    }

    pub fn dropped_events(&self) -> u64 {
        self.dropped_events.load(Ordering::Relaxed)
    }
}

pub struct Ledger {
    recorder: LedgerRecorder,
    worker: Option<JoinHandle<Result<LedgerSnapshot, LedgerError>>>,
}

impl Ledger {
    pub fn start(config: LedgerConfig) -> Result<Self, LedgerError> {
        if !config.enabled {
            return Ok(Self {
                recorder: LedgerRecorder::disabled(),
                worker: None,
            });
        }
        let (sender, receiver) = bounded(config.channel_capacity.max(1));
        let dropped_events = Arc::new(AtomicU64::new(0));
        let worker_dropped = dropped_events.clone();
        let worker_config = config.clone();
        let worker = std::thread::Builder::new()
            .name("perp-ledger".into())
            .spawn(move || run_worker(worker_config, receiver, worker_dropped))
            .map_err(LedgerError::Io)?;
        Ok(Self {
            recorder: LedgerRecorder {
                sender: Some(sender),
                dropped_events,
            },
            worker: Some(worker),
        })
    }

    pub fn recorder(&self) -> LedgerRecorder {
        self.recorder.clone()
    }

    pub fn shutdown(mut self) -> Result<LedgerSnapshot, LedgerError> {
        // Explicit close token makes shutdown independent of gateway-held recorder
        // clones. The bounded worker is already draining, so this blocking send is
        // confined to the non-hot shutdown path and cannot deadlock a live worker.
        if let Some(sender) = self.recorder.sender.take() {
            let _ = sender.send(LedgerEvent::Shutdown);
        }
        let Some(worker) = self.worker.take() else {
            return Ok(LedgerSnapshot::default());
        };
        worker.join().map_err(|_| LedgerError::WorkerJoin)?
    }
}

#[derive(Clone, Debug, Default)]
pub struct LedgerSnapshot {
    pub metrics: LedgerMetrics,
    pub accounts: BTreeMap<String, AccountSnapshot>,
    pub recent_trades: Vec<LedgerFillRecord>,
    pub round_trips: Vec<ArbitrageRoundTrip>,
    pub dropped_events: u64,
}

#[derive(Default)]
struct WorkerState {
    positions: HashMap<String, PositionAccount>,
    session_position_keys_with_fills: BTreeSet<String>,
    marks: HashMap<String, (Price, TimestampMs)>,
    external_accounts: HashMap<String, AccountSnapshot>,
    round_trips: HashMap<String, RoundTripAccumulator>,
    completed_round_trips: Vec<ArbitrageRoundTrip>,
    metrics: LedgerMetrics,
    recent_trades: VecDeque<LedgerFillRecord>,
}

type LegKey = (String, Side);
type ActionLegMap = BTreeMap<LedgerAction, (TimestampNs, BTreeMap<LegKey, TradeLegDetail>)>;

#[derive(Clone, Default)]
struct RoundTripAccumulator {
    symbol: String,
    started_timestamp_ns: TimestampNs,
    last_timestamp_ns: TimestampNs,
    fills: Vec<LedgerFillRecord>,
    final_state: Option<String>,
    fully_hedged: bool,
    chase_attempted: bool,
    flatten_attempted: bool,
}

fn run_worker(
    config: LedgerConfig,
    receiver: Receiver<LedgerEvent>,
    dropped_events: Arc<AtomicU64>,
) -> Result<LedgerSnapshot, LedgerError> {
    let mut storage =
        LedgerStorage::open(&config.directory, config.jsonl_enabled, config.sync_data)?;
    let sqlite_path = config.directory.join("ledger.sqlite3");
    let mut sqlite = if config.sqlite_enabled {
        Some(SqliteStore::open(&sqlite_path)?)
    } else {
        None
    };
    let mut state = recovered_state(&config)?;
    let mut last_export_ms = 0u64;

    loop {
        match receiver.recv_timeout(Duration::from_millis(200)) {
            Ok(event) => {
                if matches!(event, LedgerEvent::Shutdown) {
                    break;
                }
                process_event(event, &mut state, &mut storage, sqlite.as_mut(), &config)?
            }
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => {}
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        }
        let now = now_ms();
        if config.state_export_interval_ms > 0
            && now.saturating_sub(last_export_ms) >= config.state_export_interval_ms
        {
            export_state_summary(&config, &state, dropped_events.load(Ordering::Relaxed))?;
            last_export_ms = now;
        }
    }

    storage.flush()?;
    let snapshot = snapshot_state(&state, dropped_events.load(Ordering::Relaxed));
    export_state_summary(&config, &state, snapshot.dropped_events)?;
    Ok(snapshot)
}

fn recovered_state(config: &LedgerConfig) -> Result<WorkerState, LedgerError> {
    let mut state = WorkerState::default();
    for fill in read_fill_records(&config.directory.join("fills.jsonl"))? {
        replay_fill(fill, &mut state, config.recent_fill_limit);
    }
    for round_trip in read_round_trips(&config.directory.join("trades.jsonl"))? {
        absorb_completed_round_trip(&mut state.metrics, &round_trip);
        state.completed_round_trips.push(round_trip);
    }
    Ok(state)
}

fn process_event(
    event: LedgerEvent,
    state: &mut WorkerState,
    storage: &mut LedgerStorage,
    mut sqlite: Option<&mut SqliteStore>,
    config: &LedgerConfig,
) -> Result<(), LedgerError> {
    match event {
        LedgerEvent::Fill {
            round_trip_id,
            action,
            report,
            target_qty,
            reference_price,
            benchmark_price,
            timestamp_ns,
        } => {
            for report in split_report_into_trade_reports(report) {
                let fill_timestamp_ns = report
                    .fills
                    .first()
                    .map(|fill| fill.transact_time_ms.saturating_mul(1_000_000))
                    .filter(|timestamp| *timestamp > 0)
                    .unwrap_or(timestamp_ns);
                let Some(fill) = build_fill_record(
                    state,
                    round_trip_id.clone(),
                    action,
                    report,
                    target_qty,
                    reference_price,
                    benchmark_price,
                    fill_timestamp_ns,
                ) else {
                    continue;
                };
                storage.append_fill(&fill)?;
                if let Some(store) = sqlite.as_deref_mut() {
                    store.insert_fill(&fill)?;
                }
                let accumulator = state
                    .round_trips
                    .entry(fill.round_trip_id.clone())
                    .or_default();
                if accumulator.started_timestamp_ns == 0 {
                    accumulator.started_timestamp_ns = fill.timestamp_ns;
                    accumulator.symbol = fill.symbol.clone();
                }
                accumulator.last_timestamp_ns = fill.timestamp_ns;
                accumulator.fills.push(fill.clone());
                state.recent_trades.push_back(fill);
                while state.recent_trades.len() > config.recent_fill_limit {
                    state.recent_trades.pop_front();
                }
            }
        }
        LedgerEvent::PairComplete {
            round_trip_id,
            final_state,
            chase_attempted,
            flatten_attempted,
            fully_hedged,
            timestamp_ns,
        } => {
            let accumulator = state.round_trips.entry(round_trip_id.clone()).or_default();
            accumulator.final_state = Some(final_state.clone());
            accumulator.fully_hedged |= fully_hedged;
            accumulator.chase_attempted |= chase_attempted;
            accumulator.flatten_attempted |= flatten_attempted;
            accumulator.last_timestamp_ns = accumulator.last_timestamp_ns.max(timestamp_ns);
            if accumulator.started_timestamp_ns == 0 {
                accumulator.started_timestamp_ns = timestamp_ns;
            }
            let round_trip = finalize_round_trip(accumulator.clone());
            storage.append_round_trip(&round_trip)?;
            if let Some(store) = sqlite {
                store.insert_round_trip(&round_trip, now_ms())?;
            }
            absorb_completed_round_trip(&mut state.metrics, &round_trip);
            state.completed_round_trips.push(round_trip);
            state.round_trips.remove(&round_trip_id);
        }
        LedgerEvent::MarkPrice {
            instrument,
            mark_price,
            timestamp_ms,
        } => {
            state
                .marks
                .insert(instrument_key(&instrument), (mark_price, timestamp_ms));
        }
        LedgerEvent::AccountSnapshot(snapshot) => {
            let key = format!("{}:{}", snapshot.venue, snapshot.symbol);
            // Seed pre-existing live inventory before the first ledger fill. Once
            // local fills start, weighted-average accounting owns the position and
            // repeated exchange snapshots are used only for margin/balance display.
            if !state.session_position_keys_with_fills.contains(&key) {
                state.positions.insert(
                    key.clone(),
                    PositionAccount {
                        signed_quantity: snapshot.net_position_qty,
                        avg_entry_price: snapshot.avg_entry_price,
                        realized_pnl: Decimal::ZERO,
                        total_fee: Decimal::ZERO,
                        updated_at_ms: snapshot.updated_at_ms,
                    },
                );
            }
            state.external_accounts.insert(key, snapshot);
        }
        LedgerEvent::Shutdown => {}
    }
    Ok(())
}

fn split_report_into_trade_reports(report: ExecutionReport) -> Vec<ExecutionReport> {
    if report.fills.is_empty() {
        return vec![report];
    }
    report
        .fills
        .iter()
        .map(|fill| {
            let mut fill_report = report.clone();
            fill_report.filled_quantity = fill.quantity;
            fill_report.average_fill_price = Some(fill.price);
            fill_report.total_fee = fill.fee;
            fill_report.fills = vec![fill.clone()];
            fill_report
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn build_fill_record(
    state: &mut WorkerState,
    round_trip_id: String,
    action: LedgerAction,
    report: ExecutionReport,
    target_qty: Quantity,
    reference_price: Option<Price>,
    benchmark_price: Option<Price>,
    timestamp_ns: TimestampNs,
) -> Option<LedgerFillRecord> {
    let quantity = report.filled_quantity;
    let price = report
        .average_fill_price
        .or(reference_price)
        .or(benchmark_price)?;
    if quantity <= Decimal::ZERO {
        return None;
    }
    let key = instrument_key(&report.instrument);
    let latest_mark = state.marks.get(&key).map(|(mark_price, _)| *mark_price);
    let fee_asset = report.fills.first().and_then(|fill| fill.fee_asset.clone());
    let unconverted_fee = fee_asset
        .as_deref()
        .filter(|asset| !asset.eq_ignore_ascii_case("USDT"))
        .map(|_| report.total_fee);
    let fee_usd = if unconverted_fee.is_some() {
        Decimal::ZERO
    } else {
        report.total_fee
    };
    state.session_position_keys_with_fills.insert(key.clone());
    let position = state.positions.entry(key).or_default();
    let realized = apply_fill_to_position(position, report.side, quantity, price, fee_usd);
    position.updated_at_ms = timestamp_ns / 1_000_000;
    // Limit/IOC orders are measured against their transmitted protection price.
    // Market reduce-only orders have no such price, so use the freshest mark
    // known when the fill is accounted rather than the stale opening reference.
    let benchmark = benchmark_price
        .or(latest_mark)
        .or(reference_price)
        .unwrap_or(price);
    let quote_notional = quantity * price;
    Some(LedgerFillRecord {
        round_trip_id,
        symbol: report.instrument.symbol.clone(),
        timestamp_ns,
        action,
        venue: report.instrument.venue.0.clone(),
        side: report.side,
        client_order_id: report.client_order_id.clone(),
        exchange_order_id: report
            .exchange_order_id
            .clone()
            .unwrap_or_else(|| report.client_order_id.clone()),
        target_qty,
        filled_qty: quantity,
        avg_fill_price: price,
        quote_notional,
        fee_usd,
        fee_asset,
        unconverted_fee,
        slippage_bps: adverse_slippage_bps(report.side, benchmark, price),
        realized_gross_pnl_usd: realized,
        position_after_qty: position.signed_quantity,
        avg_entry_price_after: position.avg_entry_price,
    })
}

fn replay_fill(fill: LedgerFillRecord, state: &mut WorkerState, recent_limit: usize) {
    // Fill journals are already post-accounting records. Replaying them into
    // positions requires reversing the accounting effect, so instead trust the
    // position_after snapshot of the newest fill per instrument and retain the
    // operational recent-trades view exactly as written.
    let key = format!("{}:{}", fill.venue, fill.symbol);
    let position = state.positions.entry(key).or_default();
    position.realized_pnl += fill.realized_gross_pnl_usd;
    position.total_fee += fill.fee_usd;
    position.signed_quantity = fill.position_after_qty;
    position.avg_entry_price = fill.avg_entry_price_after;
    position.updated_at_ms = fill.timestamp_ns / 1_000_000;
    state.recent_trades.push_back(fill);
    while state.recent_trades.len() > recent_limit {
        state.recent_trades.pop_front();
    }
}

fn finalize_round_trip(accumulator: RoundTripAccumulator) -> ArbitrageRoundTrip {
    let mut actions = Vec::new();
    let mut action_legs: ActionLegMap = BTreeMap::new();
    let mut legs: BTreeMap<(String, Side), TradeLegDetail> = BTreeMap::new();
    let mut buy_notional = Decimal::ZERO;
    let mut sell_notional = Decimal::ZERO;
    let mut buy_qty = Decimal::ZERO;
    let mut sell_qty = Decimal::ZERO;

    for fill in &accumulator.fills {
        if !actions.contains(&fill.action) {
            actions.push(fill.action);
        }
        let leg_key = (fill.venue.clone(), fill.side);
        let action_entry = action_legs
            .entry(fill.action)
            .or_insert_with(|| (fill.timestamp_ns, BTreeMap::new()));
        if fill.timestamp_ns < action_entry.0 {
            action_entry.0 = fill.timestamp_ns;
        }
        let action_leg = action_entry
            .1
            .entry(leg_key.clone())
            .or_insert_with(|| TradeLegDetail::empty(fill.venue.clone(), fill.side));
        action_leg.apply(fill);
        let leg = legs
            .entry(leg_key)
            .or_insert_with(|| TradeLegDetail::empty(fill.venue.clone(), fill.side));
        leg.apply(fill);
        if matches!(fill.action, LedgerAction::Open | LedgerAction::Chase) {
            match fill.side {
                Side::Buy => {
                    buy_notional += fill.quote_notional;
                    buy_qty += fill.filled_qty;
                }
                Side::Sell => {
                    sell_notional += fill.quote_notional;
                    sell_qty += fill.filled_qty;
                }
            }
        }
    }

    if accumulator.chase_attempted && !actions.contains(&LedgerAction::Chase) {
        if let Some(flatten_index) = actions
            .iter()
            .position(|action| *action == LedgerAction::Flatten)
        {
            actions.insert(flatten_index, LedgerAction::Chase);
        } else {
            actions.push(LedgerAction::Chase);
        }
    }
    if accumulator.flatten_attempted && !actions.contains(&LedgerAction::Flatten) {
        actions.push(LedgerAction::Flatten);
    }

    let mut fill_pairs = action_legs
        .into_iter()
        .map(|(action, (timestamp_ns, legs))| TradeFillPair {
            action,
            timestamp_ns,
            legs: legs.into_values().collect(),
        })
        .collect::<Vec<_>>();
    fill_pairs.sort_by_key(|pair| pair.timestamp_ns);
    let legs = legs.into_values().collect::<Vec<_>>();
    let mut venue_fees: BTreeMap<String, Decimal> = BTreeMap::new();
    let mut venue_slippage: BTreeMap<String, (Decimal, Decimal)> = BTreeMap::new();
    for fill in &accumulator.fills {
        *venue_fees.entry(fill.venue.clone()).or_default() += fill.fee_usd;
        let entry = venue_slippage.entry(fill.venue.clone()).or_default();
        entry.0 += fill.slippage_bps * fill.filled_qty;
        entry.1 += fill.filled_qty;
    }
    let venue_keys = venue_fees.keys().cloned().collect::<Vec<_>>();
    let venue_fee = |index: usize| {
        venue_keys
            .get(index)
            .and_then(|venue| venue_fees.get(venue))
            .copied()
            .unwrap_or(Decimal::ZERO)
    };
    let venue_slip = |index: usize| {
        venue_keys
            .get(index)
            .and_then(|venue| venue_slippage.get(venue))
            .map(|(weighted, qty)| {
                if *qty > Decimal::ZERO {
                    *weighted / *qty
                } else {
                    Decimal::ZERO
                }
            })
            .unwrap_or(Decimal::ZERO)
    };
    let fee_a = venue_fee(0);
    let fee_b = venue_fee(1);
    let slippage_a = venue_slip(0);
    let slippage_b = venue_slip(1);
    let gross = accumulator
        .fills
        .iter()
        .fold(Decimal::ZERO, |acc, fill| acc + fill.realized_gross_pnl_usd);
    let fees = accumulator
        .fills
        .iter()
        .fold(Decimal::ZERO, |acc, fill| acc + fill.fee_usd);
    let net = gross - fees;
    let denominator = buy_notional.max(sell_notional);
    let net_bps = if denominator > Decimal::ZERO {
        net / denominator * Decimal::from(10_000u32)
    } else {
        Decimal::ZERO
    };
    let matched_qty = buy_qty.min(sell_qty);
    let hedged_capture =
        if matched_qty > Decimal::ZERO && buy_qty > Decimal::ZERO && sell_qty > Decimal::ZERO {
            let buy_avg = buy_notional / buy_qty;
            let sell_avg = sell_notional / sell_qty;
            (sell_avg - buy_avg) * matched_qty
        } else {
            Decimal::ZERO
        };

    ArbitrageRoundTrip {
        round_trip_id: accumulator
            .fills
            .first()
            .map(|fill| fill.round_trip_id.clone())
            .unwrap_or_default(),
        symbol: accumulator.symbol,
        started_timestamp_ns: accumulator.started_timestamp_ns,
        ended_timestamp_ns: accumulator.last_timestamp_ns,
        final_state: accumulator.final_state.unwrap_or_else(|| "unknown".into()),
        fully_hedged: accumulator.fully_hedged,
        actions,
        fill_pairs,
        legs,
        fee_a,
        fee_b,
        slippage_bps_a: slippage_a,
        slippage_bps_b: slippage_b,
        gross_pnl_usd: gross,
        total_fee_usd: fees,
        net_pnl_usd: net,
        net_bps,
        hedged_spread_capture_usd: hedged_capture,
    }
}

fn absorb_completed_round_trip(metrics: &mut LedgerMetrics, round_trip: &ArbitrageRoundTrip) {
    metrics.total_round_trips += 1;
    if round_trip.fully_hedged || round_trip.final_state == "Hedged" {
        metrics.fully_hedged_round_trips += 1;
    }
    if round_trip.actions.contains(&LedgerAction::Chase) {
        metrics.chase_count += 1;
    }
    if round_trip.actions.contains(&LedgerAction::Flatten) {
        metrics.flatten_count += 1;
    }
    metrics.cumulative_net_pnl_usd += round_trip.net_pnl_usd;
    let total = metrics.total_round_trips;
    metrics.average_net_bps = (metrics.average_net_bps * Decimal::from(total - 1)
        + round_trip.net_bps)
        / Decimal::from(total);
    if round_trip.net_pnl_usd < Decimal::ZERO {
        metrics.max_single_drawdown_usd = metrics
            .max_single_drawdown_usd
            .max(round_trip.net_pnl_usd.abs());
    }
    metrics.complete_hedge_rate_bps = Decimal::from(metrics.fully_hedged_round_trips)
        / Decimal::from(total)
        * Decimal::from(10_000u32);
}

fn snapshot_state(state: &WorkerState, dropped_events: u64) -> LedgerSnapshot {
    LedgerSnapshot {
        metrics: state.metrics.clone(),
        accounts: account_snapshots(state),
        recent_trades: state.recent_trades.iter().cloned().collect(),
        round_trips: state.completed_round_trips.clone(),
        dropped_events,
    }
}

fn account_snapshots(state: &WorkerState) -> BTreeMap<String, AccountSnapshot> {
    let mut keys = BTreeSet::new();
    keys.extend(state.positions.keys().cloned());
    keys.extend(state.marks.keys().cloned());
    keys.extend(state.external_accounts.keys().cloned());

    keys.into_iter()
        .map(|key| {
            let mut split = key.splitn(2, ':');
            let venue = split.next().unwrap_or_default().to_owned();
            let symbol = split.next().unwrap_or_default().to_owned();
            let position = state.positions.get(&key);
            let external = state.external_accounts.get(&key);
            let mark = state.marks.get(&key).copied();
            let position_updated_at = position.map(|account| account.updated_at_ms).unwrap_or(0);
            let use_external_position = external
                .map(|snapshot| snapshot.updated_at_ms >= position_updated_at)
                .unwrap_or(false);
            let signed_qty = if use_external_position {
                external
                    .map(|snapshot| snapshot.net_position_qty)
                    .unwrap_or(Decimal::ZERO)
            } else {
                position
                    .map(|account| account.signed_quantity)
                    .unwrap_or(Decimal::ZERO)
            };
            let entry = if use_external_position {
                external.and_then(|snapshot| snapshot.avg_entry_price)
            } else {
                position.and_then(|account| account.avg_entry_price)
            };
            let mark_price = external
                .and_then(|snapshot| snapshot.mark_price)
                .or_else(|| mark.map(|value| value.0));
            let unrealized = if use_external_position {
                external
                    .map(|snapshot| snapshot.unrealized_pnl)
                    .unwrap_or(Decimal::ZERO)
            } else {
                match (entry, mark_price) {
                    (Some(entry), Some(mark_price)) if signed_qty != Decimal::ZERO => {
                        (mark_price - entry) * signed_qty
                    }
                    _ => Decimal::ZERO,
                }
            };
            (
                key.clone(),
                AccountSnapshot {
                    venue,
                    symbol,
                    used_margin: external.and_then(|snapshot| snapshot.used_margin),
                    available_balance: external.and_then(|snapshot| snapshot.available_balance),
                    net_position_qty: signed_qty,
                    avg_entry_price: entry,
                    mark_price,
                    unrealized_pnl: unrealized,
                    realized_pnl: position
                        .map(|account| account.realized_pnl - account.total_fee)
                        .unwrap_or(Decimal::ZERO),
                    updated_at_ms: external
                        .map(|snapshot| snapshot.updated_at_ms)
                        .or_else(|| mark.map(|value| value.1))
                        .unwrap_or_else(now_ms),
                },
            )
        })
        .collect()
}

fn export_state_summary(
    config: &LedgerConfig,
    state: &WorkerState,
    dropped_events: u64,
) -> Result<(), LedgerError> {
    let summary = StateSummary {
        generated_at_ms: now_ms(),
        metrics: state.metrics.clone(),
        accounts: account_snapshots(state),
        recent_trades: state.recent_trades.iter().cloned().collect(),
        dropped_events,
    };
    let path = config.directory.join("state_summary.json");
    let tmp = config.directory.join("state_summary.json.tmp");
    let bytes = serde_json::to_vec_pretty(&summary).map_err(LedgerError::Json)?;
    std::fs::write(&tmp, bytes).map_err(LedgerError::Io)?;
    std::fs::rename(tmp, path).map_err(LedgerError::Io)?;
    Ok(())
}

pub fn format_ascii_reconciliation(snapshot: &LedgerSnapshot) -> String {
    let mut output = String::new();
    output.push_str("+------------+------+-----------+-----------+-----------+----------+\n");
    output.push_str("| round_trip | sym  | gross_usd | fee_usd   | net_usd   | net_bps  |\n");
    output.push_str("+------------+------+-----------+-----------+-----------+----------+\n");
    for trip in snapshot.round_trips.iter().rev().take(10) {
        output.push_str(&format!(
            "| {:<10} | {:<4} | {:>9} | {:>9} | {:>9} | {:>8} |\n",
            truncate(&trip.round_trip_id, 10),
            truncate(&trip.symbol, 4),
            trip.gross_pnl_usd.round_dp(4),
            trip.total_fee_usd.round_dp(4),
            trip.net_pnl_usd.round_dp(4),
            trip.net_bps.round_dp(2),
        ));
    }
    output.push_str("+------------+------+-----------+-----------+-----------+----------+\n");
    output.push_str(&format!(
        "LEDGER trips={} hedged={} hedge_rate_bps={} chase={} flatten={} net_pnl={} avg_bps={} max_dd={} dropped={}\n",
        snapshot.metrics.total_round_trips,
        snapshot.metrics.fully_hedged_round_trips,
        snapshot.metrics.complete_hedge_rate_bps.round_dp(2),
        snapshot.metrics.chase_count,
        snapshot.metrics.flatten_count,
        snapshot.metrics.cumulative_net_pnl_usd.round_dp(6),
        snapshot.metrics.average_net_bps.round_dp(4),
        snapshot.metrics.max_single_drawdown_usd.round_dp(6),
        snapshot.dropped_events,
    ));
    output
}

fn truncate(value: &str, len: usize) -> String {
    value.chars().take(len).collect()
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
    use crate::gateway::timestamp_ns;
    use crate::{action_for_client_order_id, LedgerAction};
    use perp_core::{ExecutionReport, Instrument, OrderStatus};
    use rust_decimal_macros::dec;
    use std::thread::sleep;

    fn test_config(dir: &std::path::Path, sqlite: bool) -> LedgerConfig {
        LedgerConfig {
            enabled: true,
            directory: dir.to_path_buf(),
            channel_capacity: 16,
            jsonl_enabled: true,
            sqlite_enabled: sqlite,
            sync_data: true,
            state_export_interval_ms: 1,
            account_snapshot_interval_ms: 1,
            recent_fill_limit: 50,
        }
    }

    fn report(
        id: &str,
        venue: &str,
        side: Side,
        qty: Decimal,
        price: Decimal,
        fee: Decimal,
    ) -> ExecutionReport {
        ExecutionReport {
            client_order_id: id.into(),
            exchange_order_id: Some(format!("ex-{id}")),
            instrument: Instrument::new(venue, "BTCUSDT"),
            side,
            status: OrderStatus::Filled,
            ordered_quantity: qty,
            filled_quantity: qty,
            average_fill_price: Some(price),
            total_fee: fee,
            fills: vec![],
            reject_reason: None,
            exchange_timestamp_ms: 1,
            received_timestamp_ms: 1,
        }
    }

    fn send_fill(
        recorder: &LedgerRecorder,
        id: &str,
        venue: &str,
        side: Side,
        qty: Decimal,
        price: Decimal,
        fee: Decimal,
    ) {
        recorder.record_fill(
            round_trip_id_for_client_order_id_test(id),
            action_for_client_order_id(id),
            report(id, venue, side, qty, price, fee),
            qty,
            Some(price),
            Some(price),
            timestamp_ns(),
        );
    }

    fn round_trip_id_for_client_order_id_test(id: &str) -> String {
        crate::round_trip_id_for_client_order_id(id)
    }

    #[test]
    fn fully_closed_hedge_accounts_fees_slippage_and_realized_net_pnl() {
        let temp = tempfile::tempdir().unwrap();
        let ledger = Ledger::start(test_config(temp.path(), false)).unwrap();
        let recorder = ledger.recorder();

        send_fill(
            &recorder,
            "d000001l1",
            "binance-usdm",
            Side::Buy,
            dec!(1),
            dec!(100),
            dec!(0.05),
        );
        send_fill(
            &recorder,
            "d000001l2",
            "bybit-linear",
            Side::Sell,
            dec!(1),
            dec!(101),
            dec!(0.055),
        );
        send_fill(
            &recorder,
            "d000001l1-close-1",
            "binance-usdm",
            Side::Sell,
            dec!(1),
            dec!(102),
            dec!(0.04),
        );
        send_fill(
            &recorder,
            "d000001l2-close-1",
            "bybit-linear",
            Side::Buy,
            dec!(1),
            dec!(100.5),
            dec!(0.045),
        );
        recorder.record_pair_complete(
            "d000001".into(),
            "Hedged".into(),
            false,
            false,
            true,
            timestamp_ns(),
        );
        let snapshot = ledger.shutdown().unwrap();
        let trip = snapshot
            .round_trips
            .iter()
            .find(|trip| trip.round_trip_id == "d000001")
            .unwrap();
        assert_eq!(trip.gross_pnl_usd, dec!(2.5));
        assert_eq!(trip.total_fee_usd, dec!(0.19));
        assert_eq!(trip.net_pnl_usd, dec!(2.31));
        assert_eq!(trip.fee_a, dec!(0.09));
        assert_eq!(trip.fee_b, dec!(0.10));
        assert!(trip.net_bps > Decimal::ZERO);
        assert_eq!(trip.actions, vec![LedgerAction::Open, LedgerAction::Close]);
        assert_eq!(snapshot.metrics.total_round_trips, 1);
        assert_eq!(snapshot.metrics.fully_hedged_round_trips, 1);
        assert_eq!(snapshot.metrics.cumulative_net_pnl_usd, dec!(2.31));
        assert!(format_ascii_reconciliation(&snapshot).contains("2.31"));
    }

    #[test]
    fn chase_timeout_and_flatten_stop_loss_are_recorded_as_realized_loss() {
        let temp = tempfile::tempdir().unwrap();
        let ledger = Ledger::start(test_config(temp.path(), false)).unwrap();
        let recorder = ledger.recorder();

        // Opening short at 100, then a flatten buy at 105 closes half of it:
        // realized gross loss is exactly -5 before fees.
        recorder.record_fill(
            "d000001".into(),
            LedgerAction::Open,
            report(
                "d000001l2",
                "binance-usdm",
                Side::Sell,
                dec!(2),
                dec!(100),
                dec!(0.10),
            ),
            dec!(2),
            Some(dec!(100)),
            Some(dec!(100)),
            timestamp_ns(),
        );
        recorder.record_fill(
            "d000001".into(),
            LedgerAction::Flatten,
            report(
                "d000001l2-flatten-1",
                "binance-usdm",
                Side::Buy,
                dec!(1),
                dec!(105),
                dec!(0.05),
            ),
            dec!(1),
            Some(dec!(100)),
            Some(dec!(100)),
            timestamp_ns(),
        );
        recorder.record_pair_complete(
            "d000001".into(),
            "CoolingDown".into(),
            true,
            true,
            false,
            timestamp_ns(),
        );
        let snapshot = ledger.shutdown().unwrap();
        let trip = &snapshot.round_trips[0];
        assert_eq!(trip.gross_pnl_usd, dec!(-5));
        assert_eq!(trip.net_pnl_usd, dec!(-5.15));
        assert!(trip.actions.contains(&LedgerAction::Chase));
        assert!(trip.actions.contains(&LedgerAction::Flatten));
        let flatten = trip
            .fill_pairs
            .iter()
            .find(|pair| pair.action == LedgerAction::Flatten)
            .unwrap();
        assert_eq!(flatten.legs[0].slippage_bps, dec!(500));
        assert_eq!(snapshot.metrics.chase_count, 1);
        assert_eq!(snapshot.metrics.flatten_count, 1);
        assert_eq!(snapshot.metrics.max_single_drawdown_usd, dec!(5.15));
    }

    #[test]
    fn jsonl_sqlite_and_restart_recovery_are_consistent_after_flush() {
        let temp = tempfile::tempdir().unwrap();
        let config = test_config(temp.path(), true);
        {
            let ledger = Ledger::start(config.clone()).unwrap();
            let recorder = ledger.recorder();
            send_fill(
                &recorder,
                "d000001l1",
                "binance-usdm",
                Side::Buy,
                dec!(1),
                dec!(100),
                dec!(0.05),
            );
            recorder.record_pair_complete(
                "d000001".into(),
                "Hedged".into(),
                false,
                false,
                true,
                timestamp_ns(),
            );
            let snapshot = ledger.shutdown().unwrap();
            assert_eq!(snapshot.metrics.total_round_trips, 1);
        }

        assert!(temp.path().join("fills.jsonl").exists());
        assert!(temp.path().join("trades.jsonl").exists());
        assert!(temp.path().join("state_summary.json").exists());
        assert!(temp.path().join("ledger.sqlite3").exists());
        let fills = crate::storage::read_fill_records(&temp.path().join("fills.jsonl")).unwrap();
        assert_eq!(fills.len(), 1);
        let round_trips =
            crate::storage::read_round_trips(&temp.path().join("trades.jsonl")).unwrap();
        assert_eq!(round_trips.len(), 1);
        let queried = crate::query_fill_records(
            temp.path().join("ledger.sqlite3"),
            Some("BTCUSDT"),
            None,
            None,
            10,
        )
        .unwrap();
        assert_eq!(queried.len(), 1);
        assert_eq!(queried[0].round_trip_id, "d000001");
        let aggregate = crate::query_aggregate_metrics(
            temp.path().join("ledger.sqlite3"),
            Some("BTCUSDT"),
            None,
            None,
        )
        .unwrap();
        assert_eq!(aggregate.round_trips, 1);
        assert_eq!(aggregate.win_rate_bps, Decimal::ZERO);
        assert!(aggregate.cumulative_net_pnl_usd < Decimal::ZERO);

        // Simulate restart: the worker reconstructs completed round-trip metrics
        // and the latest position snapshot from durable journals without rewrites.
        sleep(Duration::from_millis(5));
        let restarted = Ledger::start(config).unwrap();
        let snapshot = restarted.shutdown().unwrap();
        assert_eq!(snapshot.metrics.total_round_trips, 1);
        assert_eq!(snapshot.recent_trades.len(), 1);
        assert_eq!(
            snapshot.accounts["binance-usdm:BTCUSDT"].net_position_qty,
            dec!(1)
        );
    }

    #[test]
    fn disabled_ledger_is_zero_cost_noop() {
        let temp = tempfile::tempdir().unwrap();
        let mut config = test_config(temp.path(), false);
        config.enabled = false;
        let ledger = Ledger::start(config).unwrap();
        let recorder = ledger.recorder();
        send_fill(
            &recorder,
            "d000001l1",
            "binance-usdm",
            Side::Buy,
            dec!(1),
            dec!(100),
            dec!(0.05),
        );
        let snapshot = ledger.shutdown().unwrap();
        assert_eq!(snapshot.metrics.total_round_trips, 0);
        assert!(!temp.path().join("fills.jsonl").exists());
    }
    #[test]
    fn recovery_discards_only_a_torn_final_jsonl_tail() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(temp.path()).unwrap();
        let fill = LedgerFillRecord {
            round_trip_id: "d000001".into(),
            symbol: "BTCUSDT".into(),
            timestamp_ns: 1,
            action: LedgerAction::Open,
            venue: "binance-usdm".into(),
            side: Side::Buy,
            client_order_id: "d000001l1".into(),
            exchange_order_id: "ex1".into(),
            target_qty: dec!(1),
            filled_qty: dec!(1),
            avg_fill_price: dec!(100),
            quote_notional: dec!(100),
            fee_usd: dec!(0.01),
            fee_asset: Some("USDT".into()),
            unconverted_fee: None,
            slippage_bps: Decimal::ZERO,
            realized_gross_pnl_usd: Decimal::ZERO,
            position_after_qty: dec!(1),
            avg_entry_price_after: Some(dec!(100)),
        };
        let mut encoded = serde_json::to_string(&fill).unwrap();
        encoded.push('\n');
        encoded.push_str("{\"torn\":");
        std::fs::write(temp.path().join("fills.jsonl"), encoded).unwrap();
        let recovered =
            crate::storage::read_fill_records(&temp.path().join("fills.jsonl")).unwrap();
        assert_eq!(recovered.len(), 1);
    }
    #[test]
    fn preexisting_exchange_position_seeds_weighted_average_close_accounting() {
        let temp = tempfile::tempdir().unwrap();
        let ledger = Ledger::start(test_config(temp.path(), false)).unwrap();
        let recorder = ledger.recorder();
        recorder.try_send(LedgerEvent::AccountSnapshot(AccountSnapshot {
            venue: "binance-usdm".into(),
            symbol: "BTCUSDT".into(),
            used_margin: Some(dec!(10)),
            available_balance: Some(dec!(1000)),
            net_position_qty: dec!(1),
            avg_entry_price: Some(dec!(100)),
            mark_price: Some(dec!(101)),
            unrealized_pnl: dec!(1),
            realized_pnl: Decimal::ZERO,
            updated_at_ms: 1,
        }));
        send_fill(
            &recorder,
            "d000001l1-close-1",
            "binance-usdm",
            Side::Sell,
            dec!(1),
            dec!(105),
            dec!(0.05),
        );
        recorder.record_pair_complete(
            "d000001".into(),
            "Hedged".into(),
            false,
            false,
            true,
            timestamp_ns(),
        );
        let snapshot = ledger.shutdown().unwrap();
        assert_eq!(snapshot.round_trips[0].gross_pnl_usd, dec!(5));
        assert_eq!(
            snapshot.accounts["binance-usdm:BTCUSDT"].used_margin,
            Some(dec!(10))
        );
    }
    #[test]
    fn non_usdt_fee_asset_is_exposed_but_not_fake_converted() {
        let temp = tempfile::tempdir().unwrap();
        let ledger = Ledger::start(test_config(temp.path(), false)).unwrap();
        let recorder = ledger.recorder();
        let mut fill_report = report(
            "d000001l1",
            "binance-usdm",
            Side::Buy,
            dec!(1),
            dec!(100),
            dec!(0.001),
        );
        fill_report.fills = vec![perp_core::Fill {
            quantity: dec!(1),
            price: dec!(100),
            fee: dec!(0.001),
            fee_asset: Some("BNB".into()),
            liquidity: Some("taker".into()),
            transact_time_ms: 1,
        }];
        recorder.record_fill(
            "d000001".into(),
            LedgerAction::Open,
            fill_report,
            dec!(1),
            Some(dec!(100)),
            Some(dec!(100)),
            timestamp_ns(),
        );
        recorder.record_pair_complete(
            "d000001".into(),
            "Hedged".into(),
            false,
            false,
            true,
            timestamp_ns(),
        );
        let snapshot = ledger.shutdown().unwrap();
        assert_eq!(snapshot.recent_trades[0].fee_usd, Decimal::ZERO);
        assert_eq!(snapshot.recent_trades[0].unconverted_fee, Some(dec!(0.001)));
        assert_eq!(snapshot.round_trips[0].total_fee_usd, Decimal::ZERO);
    }
}
