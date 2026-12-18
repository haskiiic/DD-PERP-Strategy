use async_trait::async_trait;
use perp_ledger::AccountSnapshot;
use perp_market_data::fast_depth::parse_decimal_fast;
use rust_decimal::Decimal;
use serde_json::Value;
use std::sync::Arc;

use crate::account::AccountSnapshotFetcher;
use crate::bybit::{sign_bybit_payload, BYBIT_VENUE};
use crate::common::{unix_time_ms, AdapterError, ServerClock, VenueCredentials};

pub struct BybitAccountClient {
    client: reqwest::Client,
    rest_endpoint: String,
    category: String,
    credentials: VenueCredentials,
    recv_window_ms: u64,
    clock: Arc<ServerClock>,
}

impl BybitAccountClient {
    pub fn new(
        client: reqwest::Client,
        rest_endpoint: impl Into<String>,
        category: impl Into<String>,
        credentials: VenueCredentials,
        recv_window_ms: u64,
        clock: Arc<ServerClock>,
    ) -> Self {
        Self {
            client,
            rest_endpoint: rest_endpoint.into().trim_end_matches('/').to_owned(),
            category: category.into(),
            credentials,
            recv_window_ms,
            clock,
        }
    }

    async fn signed_get(&self, path: &str, query: &str) -> Result<Value, AdapterError> {
        let timestamp = self.clock.now_ms();
        let signature = sign_bybit_payload(
            &self.credentials.api_secret,
            timestamp,
            &self.credentials.api_key,
            self.recv_window_ms,
            query,
        );
        let response = self
            .client
            .get(format!("{}{path}?{query}", self.rest_endpoint))
            .header("X-BAPI-API-KEY", &self.credentials.api_key)
            .header("X-BAPI-SIGN", signature)
            .header("X-BAPI-TIMESTAMP", timestamp.to_string())
            .header("X-BAPI-RECV-WINDOW", self.recv_window_ms.to_string())
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let ret_code = response
            .get("retCode")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        if ret_code != 0 {
            return Err(AdapterError::Exchange(format!(
                "Bybit account error {ret_code}: {}",
                response
                    .get("retMsg")
                    .and_then(Value::as_str)
                    .unwrap_or("<missing retMsg>")
            )));
        }
        Ok(response)
    }
}

#[async_trait]
impl AccountSnapshotFetcher for BybitAccountClient {
    async fn fetch_account_snapshots(
        &self,
        symbols: &[String],
    ) -> Result<Vec<AccountSnapshot>, AdapterError> {
        let wallet = self
            .signed_get("/v5/account/wallet-balance", "accountType=UNIFIED")
            .await?;
        let wallet_entry = wallet
            .get("result")
            .and_then(|result| result.get("list"))
            .and_then(Value::as_array)
            .and_then(|list| list.first());
        let available_balance = wallet_entry.and_then(|value| {
            decimal_field(value, "totalAvailableBalance")
                .or_else(|| decimal_field(value, "availableBalance"))
        });
        let used_margin = wallet_entry.and_then(|value| {
            decimal_field(value, "totalInitialMargin")
                .or_else(|| decimal_field(value, "totalMarginBalance"))
        });

        let mut output = Vec::new();
        for symbol in symbols {
            let query = format!("category={}&symbol={symbol}", self.category);
            let position_response = self.signed_get("/v5/position/list", &query).await?;
            let position = position_response
                .get("result")
                .and_then(|result| result.get("list"))
                .and_then(Value::as_array)
                .and_then(|list| list.first());
            let size = position
                .and_then(|value| decimal_field(value, "size"))
                .unwrap_or(Decimal::ZERO);
            let side = position
                .and_then(|value| value.get("side").and_then(Value::as_str))
                .unwrap_or("");
            let signed_qty = if side == "Sell" { -size } else { size };
            output.push(AccountSnapshot {
                venue: BYBIT_VENUE.into(),
                symbol: symbol.clone(),
                used_margin,
                available_balance,
                net_position_qty: signed_qty,
                avg_entry_price: position
                    .and_then(|value| decimal_field(value, "avgPrice"))
                    .filter(|price| *price > Decimal::ZERO),
                mark_price: position
                    .and_then(|value| decimal_field(value, "markPrice"))
                    .filter(|price| *price > Decimal::ZERO),
                unrealized_pnl: position
                    .and_then(|value| decimal_field(value, "unrealisedPnl"))
                    .unwrap_or(Decimal::ZERO),
                realized_pnl: Decimal::ZERO,
                updated_at_ms: unix_time_ms(),
            });
        }
        Ok(output)
    }
}

fn decimal_field(value: &Value, key: &str) -> Option<Decimal> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| parse_decimal_fast(raw).ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::test_utils::{read_http_request, write_json_response};
    use rust_decimal_macros::dec;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn bybit_account_snapshot_fetches_wallet_and_position_with_signed_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut lines = Vec::new();
            for body in [
                r#"{"retCode":0,"result":{"list":[{"totalAvailableBalance":"900.5","totalInitialMargin":"80.25"}]}}"#,
                r#"{"retCode":0,"result":{"list":[{"side":"Buy","size":"0.002","avgPrice":"45000.0","markPrice":"45010.0","unrealisedPnl":"0.02"}]}}"#,
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let captured = read_http_request(&mut socket).await;
                lines.push(captured.request_line);
                write_json_response(&mut socket, body).await;
            }
            lines
        });
        let client = BybitAccountClient::new(
            reqwest::Client::new(),
            format!("http://{addr}"),
            "linear",
            VenueCredentials::new("key", "secret"),
            5000,
            Arc::new(ServerClock::default()),
        );
        let snapshots = client
            .fetch_account_snapshots(&["BTCUSDT".into()])
            .await
            .unwrap();
        assert_eq!(snapshots[0].available_balance, Some(dec!(900.5)));
        assert_eq!(snapshots[0].used_margin, Some(dec!(80.25)));
        assert_eq!(snapshots[0].net_position_qty, dec!(0.002));
        let lines = server.await.unwrap();
        assert_eq!(
            lines[0],
            "GET /v5/account/wallet-balance?accountType=UNIFIED HTTP/1.1"
        );
        assert_eq!(
            lines[1],
            "GET /v5/position/list?category=linear&symbol=BTCUSDT HTTP/1.1"
        );
    }
}
