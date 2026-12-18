use crate::{ArbitrageRoundTrip, LedgerFillRecord};
use rusqlite::{params, Connection, OptionalExtension};
use rust_decimal::Decimal;
use serde_json;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use crate::worker::LedgerError;

pub struct LedgerStorage {
    pub directory: PathBuf,
    fills_jsonl: Option<File>,
    trades_jsonl: Option<File>,
    sync_data: bool,
}

impl LedgerStorage {
    pub fn open(
        directory: impl AsRef<Path>,
        jsonl_enabled: bool,
        sync_data: bool,
    ) -> Result<Self, LedgerError> {
        let directory = directory.as_ref().to_path_buf();
        std::fs::create_dir_all(&directory).map_err(LedgerError::Io)?;
        let open_append = |directory: &Path, name: &str| -> Result<File, LedgerError> {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(directory.join(name))
                .map_err(LedgerError::Io)
        };
        let fills_jsonl = if jsonl_enabled {
            Some(open_append(&directory, "fills.jsonl")?)
        } else {
            None
        };
        let trades_jsonl = if jsonl_enabled {
            Some(open_append(&directory, "trades.jsonl")?)
        } else {
            None
        };
        Ok(Self {
            directory,
            fills_jsonl,
            trades_jsonl,
            sync_data,
        })
    }

    pub fn append_fill(&mut self, fill: &LedgerFillRecord) -> Result<(), LedgerError> {
        if let Some(file) = &mut self.fills_jsonl {
            append_json_line(file, fill, self.sync_data)?;
        }
        Ok(())
    }

    pub fn append_round_trip(
        &mut self,
        round_trip: &ArbitrageRoundTrip,
    ) -> Result<(), LedgerError> {
        if let Some(file) = &mut self.trades_jsonl {
            append_json_line(file, round_trip, self.sync_data)?;
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<(), LedgerError> {
        for file in [&mut self.fills_jsonl, &mut self.trades_jsonl]
            .into_iter()
            .flatten()
        {
            file.flush().map_err(LedgerError::Io)?;
            if self.sync_data {
                file.sync_data().map_err(LedgerError::Io)?;
            }
        }
        Ok(())
    }
}

fn append_json_line<T: serde::Serialize>(
    file: &mut File,
    value: &T,
    sync_data: bool,
) -> Result<(), LedgerError> {
    let mut line = serde_json::to_vec(value).map_err(LedgerError::Json)?;
    line.push(b'\n');
    file.write_all(&line).map_err(LedgerError::Io)?;
    file.flush().map_err(LedgerError::Io)?;
    if sync_data {
        file.sync_data().map_err(LedgerError::Io)?;
    }
    Ok(())
}

pub fn read_fill_records(path: &Path) -> Result<Vec<LedgerFillRecord>, LedgerError> {
    read_jsonl(path)
}

pub fn read_round_trips(path: &Path) -> Result<Vec<ArbitrageRoundTrip>, LedgerError> {
    read_jsonl(path)
}

fn read_jsonl<T: for<'de> serde::Deserialize<'de>>(path: &Path) -> Result<Vec<T>, LedgerError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let file = File::open(path).map_err(LedgerError::Io)?;
    let lines = BufReader::new(file)
        .lines()
        .collect::<Result<Vec<_>, _>>()
        .map_err(LedgerError::Io)?;
    let last_nonempty = lines
        .iter()
        .rposition(|line| !line.trim().is_empty())
        .unwrap_or(0);
    let mut output = Vec::new();
    for (index, line) in lines.into_iter().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str(&line) {
            Ok(value) => output.push(value),
            // A power loss can leave one partially written tail record. Journals
            // are append-only and every complete line is independently durable,
            // so discard only that torn tail while still rejecting corruption in
            // any older complete line.
            Err(err) if index == last_nonempty => {
                let _ = err;
                break;
            }
            Err(err) => {
                return Err(LedgerError::JournalCorruption(format!(
                    "{}:{}: {err}",
                    path.display(),
                    index + 1
                )))
            }
        }
    }
    Ok(output)
}

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct LedgerAggregateMetrics {
    pub round_trips: u64,
    pub cumulative_net_pnl_usd: Decimal,
    pub win_rate_bps: Decimal,
    pub average_slippage_bps: Decimal,
}

pub struct SqliteStore {
    conn: Connection,
}

impl SqliteStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LedgerError> {
        let conn = Connection::open(path).map_err(LedgerError::Sqlite)?;
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(LedgerError::Sqlite)?;
        conn.pragma_update(None, "synchronous", "FULL")
            .map_err(LedgerError::Sqlite)?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS fills (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp_ns INTEGER NOT NULL,
                round_trip_id TEXT NOT NULL,
                symbol TEXT NOT NULL,
                action TEXT NOT NULL,
                venue TEXT NOT NULL,
                side TEXT NOT NULL,
                order_id TEXT NOT NULL,
                filled_qty TEXT NOT NULL,
                avg_fill_price TEXT NOT NULL,
                fee_usd TEXT NOT NULL,
                slippage_bps TEXT NOT NULL,
                realized_gross_pnl_usd TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS fills_symbol_time_idx ON fills(symbol, timestamp_ns);
            CREATE INDEX IF NOT EXISTS fills_round_trip_idx ON fills(round_trip_id);

            CREATE TABLE IF NOT EXISTS round_trips (
                round_trip_id TEXT PRIMARY KEY,
                symbol TEXT NOT NULL,
                started_timestamp_ns INTEGER NOT NULL,
                ended_timestamp_ns INTEGER NOT NULL,
                final_state TEXT NOT NULL,
                gross_pnl_usd TEXT NOT NULL,
                total_fee_usd TEXT NOT NULL,
                net_pnl_usd TEXT NOT NULL,
                net_bps TEXT NOT NULL,
                payload_json TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS round_trips_symbol_time_idx ON round_trips(symbol, ended_timestamp_ns);

            CREATE TABLE IF NOT EXISTS daily_summary (
                day TEXT PRIMARY KEY,
                round_trips INTEGER NOT NULL,
                gross_pnl_usd TEXT NOT NULL,
                total_fee_usd TEXT NOT NULL,
                net_pnl_usd TEXT NOT NULL,
                updated_at_ms INTEGER NOT NULL
            );
            "#,
        )
        .map_err(LedgerError::Sqlite)?;
        Ok(Self { conn })
    }

    pub fn insert_fill(&mut self, fill: &LedgerFillRecord) -> Result<(), LedgerError> {
        self.conn
            .execute(
                r#"INSERT INTO fills (
                    timestamp_ns, round_trip_id, symbol, action, venue, side, order_id,
                    filled_qty, avg_fill_price, fee_usd, slippage_bps, realized_gross_pnl_usd,
                    payload_json
                ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)"#,
                params![
                    fill.timestamp_ns as i64,
                    fill.round_trip_id,
                    fill.symbol,
                    format!("{:?}", fill.action).to_lowercase(),
                    fill.venue,
                    format!("{:?}", fill.side),
                    fill.exchange_order_id,
                    fill.filled_qty.to_string(),
                    fill.avg_fill_price.to_string(),
                    fill.fee_usd.to_string(),
                    fill.slippage_bps.to_string(),
                    fill.realized_gross_pnl_usd.to_string(),
                    serde_json::to_string(fill).map_err(LedgerError::Json)?,
                ],
            )
            .map_err(LedgerError::Sqlite)?;
        Ok(())
    }

    pub fn insert_round_trip(
        &mut self,
        round_trip: &ArbitrageRoundTrip,
        updated_at_ms: u64,
    ) -> Result<(), LedgerError> {
        let tx = self.conn.transaction().map_err(LedgerError::Sqlite)?;
        let existed_before = tx
            .query_row(
                "SELECT COUNT(*) FROM round_trips WHERE round_trip_id=?1",
                params![round_trip.round_trip_id],
                |row| row.get::<_, i64>(0),
            )
            .map_err(LedgerError::Sqlite)?
            > 0;
        tx.execute(
            r#"INSERT OR REPLACE INTO round_trips (
                round_trip_id, symbol, started_timestamp_ns, ended_timestamp_ns, final_state,
                gross_pnl_usd, total_fee_usd, net_pnl_usd, net_bps, payload_json
            ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)"#,
            params![
                round_trip.round_trip_id,
                round_trip.symbol,
                round_trip.started_timestamp_ns as i64,
                round_trip.ended_timestamp_ns as i64,
                round_trip.final_state,
                round_trip.gross_pnl_usd.to_string(),
                round_trip.total_fee_usd.to_string(),
                round_trip.net_pnl_usd.to_string(),
                round_trip.net_bps.to_string(),
                serde_json::to_string(round_trip).map_err(LedgerError::Json)?,
            ],
        )
        .map_err(LedgerError::Sqlite)?;

        if existed_before {
            tx.commit().map_err(LedgerError::Sqlite)?;
            return Ok(());
        }
        let day = utc_day(round_trip.ended_timestamp_ns / 1_000_000);
        let existing: Option<(i64, String, String, String)> = tx
            .query_row(
                "SELECT round_trips, gross_pnl_usd, total_fee_usd, net_pnl_usd FROM daily_summary WHERE day=?1",
                params![day],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()
            .map_err(LedgerError::Sqlite)?;
        let (count, gross, fees, net) = existing
            .map(|(count, gross, fees, net)| {
                (
                    count,
                    gross.parse::<Decimal>().unwrap_or(Decimal::ZERO),
                    fees.parse::<Decimal>().unwrap_or(Decimal::ZERO),
                    net.parse::<Decimal>().unwrap_or(Decimal::ZERO),
                )
            })
            .unwrap_or((0, Decimal::ZERO, Decimal::ZERO, Decimal::ZERO));
        let increment = i64::from(!existed_before);
        tx.execute(
            r#"INSERT OR REPLACE INTO daily_summary(day, round_trips, gross_pnl_usd, total_fee_usd, net_pnl_usd, updated_at_ms)
               VALUES (?1,?2,?3,?4,?5,?6)"#,
            params![
                day,
                count + increment,
                (gross + round_trip.gross_pnl_usd).to_string(),
                (fees + round_trip.total_fee_usd).to_string(),
                (net + round_trip.net_pnl_usd).to_string(),
                updated_at_ms as i64,
            ],
        )
        .map_err(LedgerError::Sqlite)?;
        tx.commit().map_err(LedgerError::Sqlite)?;
        Ok(())
    }

    pub fn query_round_trips(
        &self,
        symbol: Option<&str>,
        start_timestamp_ns: Option<u64>,
        end_timestamp_ns: Option<u64>,
        limit: usize,
    ) -> Result<Vec<ArbitrageRoundTrip>, LedgerError> {
        let mut sql = "SELECT payload_json FROM round_trips WHERE 1=1".to_owned();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(symbol) = symbol {
            sql.push_str(" AND symbol=?");
            values.push(symbol.to_owned().into());
        }
        if let Some(start) = start_timestamp_ns {
            sql.push_str(" AND ended_timestamp_ns>=?");
            values.push((start as i64).into());
        }
        if let Some(end) = end_timestamp_ns {
            sql.push_str(" AND ended_timestamp_ns<=?");
            values.push((end as i64).into());
        }
        sql.push_str(" ORDER BY ended_timestamp_ns DESC LIMIT ?");
        values.push((limit as i64).into());
        let mut stmt = self.conn.prepare(&sql).map_err(LedgerError::Sqlite)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(values), |row| {
                row.get::<_, String>(0)
            })
            .map_err(LedgerError::Sqlite)?;
        let mut output = Vec::new();
        for row in rows {
            let payload = row.map_err(LedgerError::Sqlite)?;
            output.push(serde_json::from_str(&payload).map_err(LedgerError::Json)?);
        }
        Ok(output)
    }

    pub fn query_aggregate_metrics(
        &self,
        symbol: Option<&str>,
        start_timestamp_ns: Option<u64>,
        end_timestamp_ns: Option<u64>,
    ) -> Result<LedgerAggregateMetrics, LedgerError> {
        let round_trips =
            self.query_round_trips(symbol, start_timestamp_ns, end_timestamp_ns, 100_000)?;
        if round_trips.is_empty() {
            return Ok(LedgerAggregateMetrics::default());
        }
        let count = round_trips.len() as u64;
        let cumulative_net = round_trips
            .iter()
            .fold(Decimal::ZERO, |acc, trip| acc + trip.net_pnl_usd);
        let wins = round_trips
            .iter()
            .filter(|trip| trip.net_pnl_usd > Decimal::ZERO)
            .count() as u64;
        let mut weighted_slippage = Decimal::ZERO;
        let mut slippage_qty = Decimal::ZERO;
        for trip in &round_trips {
            for leg in &trip.legs {
                weighted_slippage += leg.slippage_bps * leg.filled_qty;
                slippage_qty += leg.filled_qty;
            }
        }
        Ok(LedgerAggregateMetrics {
            round_trips: count,
            cumulative_net_pnl_usd: cumulative_net,
            win_rate_bps: Decimal::from(wins) / Decimal::from(count) * Decimal::from(10_000u32),
            average_slippage_bps: if slippage_qty > Decimal::ZERO {
                weighted_slippage / slippage_qty
            } else {
                Decimal::ZERO
            },
        })
    }

    pub fn query_fills(
        &self,
        symbol: Option<&str>,
        start_timestamp_ns: Option<u64>,
        end_timestamp_ns: Option<u64>,
        limit: usize,
    ) -> Result<Vec<LedgerFillRecord>, LedgerError> {
        let mut sql = "SELECT payload_json FROM fills WHERE 1=1".to_owned();
        let mut values: Vec<rusqlite::types::Value> = Vec::new();
        if let Some(symbol) = symbol {
            sql.push_str(" AND symbol=?");
            values.push(symbol.to_owned().into());
        }
        if let Some(start) = start_timestamp_ns {
            sql.push_str(" AND timestamp_ns>=?");
            values.push((start as i64).into());
        }
        if let Some(end) = end_timestamp_ns {
            sql.push_str(" AND timestamp_ns<=?");
            values.push((end as i64).into());
        }
        sql.push_str(" ORDER BY timestamp_ns DESC LIMIT ?");
        values.push((limit as i64).into());
        let mut stmt = self.conn.prepare(&sql).map_err(LedgerError::Sqlite)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(values), |row| {
                row.get::<_, String>(0)
            })
            .map_err(LedgerError::Sqlite)?;
        let mut output = Vec::new();
        for row in rows {
            let payload = row.map_err(LedgerError::Sqlite)?;
            output.push(serde_json::from_str(&payload).map_err(LedgerError::Json)?);
        }
        Ok(output)
    }
}

pub fn query_fill_records(
    db_path: impl AsRef<Path>,
    symbol: Option<&str>,
    start_timestamp_ns: Option<u64>,
    end_timestamp_ns: Option<u64>,
    limit: usize,
) -> Result<Vec<LedgerFillRecord>, LedgerError> {
    SqliteStore::open(db_path)?.query_fills(symbol, start_timestamp_ns, end_timestamp_ns, limit)
}

pub fn query_aggregate_metrics(
    db_path: impl AsRef<Path>,
    symbol: Option<&str>,
    start_timestamp_ns: Option<u64>,
    end_timestamp_ns: Option<u64>,
) -> Result<LedgerAggregateMetrics, LedgerError> {
    SqliteStore::open(db_path)?.query_aggregate_metrics(
        symbol,
        start_timestamp_ns,
        end_timestamp_ns,
    )
}

pub fn utc_day(timestamp_ms: u64) -> String {
    chrono::DateTime::from_timestamp_millis(timestamp_ms as i64)
        .map(|time| time.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| "1970-01-01".to_owned())
}
