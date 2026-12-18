use async_trait::async_trait;
use perp_ledger::AccountSnapshot;
use perp_market_data::fast_depth::parse_decimal_fast;
use rust_decimal::Decimal;
use serde_json::Value;
use std::sync::Arc;

use crate::account::AccountSnapshotFetcher;
use crate::binance::BINANCE_VENUE;
use crate::common::{hmac_sha256_hex, unix_time_ms, AdapterError, ServerClock, VenueCredentials};

pub struct BinanceAccountClient {
    client: reqwest::Client,
    rest_endpoint: String,
    credentials: VenueCredentials,
    recv_window_ms: u64,
    clock: Arc<ServerClock>,
}

impl BinanceAccountClient {
    pub fn new(
        client: reqwest::Client,
        rest_endpoint: impl Into<String>,
        credentials: VenueCredentials,
        recv_window_ms: u64,
        clock: Arc<ServerClock>,
    ) -> Self {
        Self {
            client,
            rest_endpoint: rest_endpoint.into().trim_end_matches('/').to_owned(),
            credentials,
            recv_window_ms,
            clock,
        }
    }

    fn signed_query(&self) -> String {
        let unsigned = format!(
            "recvWindow={}&timestamp={}",
            self.recv_window_ms,
            self.clock.now_ms()
        );
        let signature = hmac_sha256_hex(&self.credentials.api_secret, &unsigned);
        format!("{unsigned}&signature={signature}")
    }
}

#[async_trait]
impl AccountSnapshotFetcher for BinanceAccountClient {
    async fn fetch_account_snapshots(
        &self,
        symbols: &[String],
    ) -> Result<Vec<AccountSnapshot>, AdapterError> {
        let query = self.signed_query();
        let response = self
            .client
            .get(format!("{}/fapi/v2/account?{query}", self.rest_endpoint))
            .header("X-MBX-APIKEY", &self.credentials.api_key)
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        if let (Some(code), Some(message)) = (response.get("code"), response.get("msg")) {
            return Err(AdapterError::Exchange(format!(
                "Binance account error {code}: {}",
                message.as_str().unwrap_or("<non-string>")
            )));
        }
        let available_balance = decimal_field(&response, "availableBalance");
        let used_margin = decimal_field(&response, "totalInitialMargin")
            .or_else(|| decimal_field(&response, "totalMaintMargin"));
        let mut output = Vec::new();
        let empty = Vec::new();
        let positions = response
            .get("positions")
            .and_then(Value::as_array)
            .unwrap_or(&empty);
        for symbol in symbols {
            let position = positions.iter().find(|position| {
                position.get("symbol").and_then(Value::as_str) == Some(symbol.as_str())
            });
            let raw_qty = position
                .and_then(|value| decimal_field(value, "positionAmt"))
                .unwrap_or(Decimal::ZERO);
            let signed_qty = match position
                .and_then(|value| value.get("positionSide").and_then(Value::as_str))
            {
                Some("SHORT") => -raw_qty.abs(),
                Some("LONG") => raw_qty.abs(),
                _ => raw_qty,
            };
            let entry = position.and_then(|value| decimal_field(value, "entryPrice"));
            let mark = position.and_then(|value| decimal_field(value, "markPrice"));
            let unrealized = position
                .and_then(|value| decimal_field(value, "unrealizedProfit"))
                .unwrap_or(Decimal::ZERO);
            output.push(AccountSnapshot {
                venue: BINANCE_VENUE.into(),
                symbol: symbol.clone(),
                used_margin,
                available_balance,
                net_position_qty: signed_qty,
                avg_entry_price: entry.filter(|price| *price > Decimal::ZERO),
                mark_price: mark.filter(|price| *price > Decimal::ZERO),
                unrealized_pnl: unrealized,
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
    async fn binance_account_snapshot_parses_margin_balance_and_positions() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let captured = read_http_request(&mut socket).await;
            write_json_response(
                &mut socket,
                r#"{"availableBalance":"980.25","totalInitialMargin":"19.75","positions":[{"symbol":"BTCUSDT","positionAmt":"0.002","positionSide":"SHORT","entryPrice":"45000.0","markPrice":"44990.0","unrealizedProfit":"0.02"}]}"#,
            )
            .await;
            captured
        });
        let clock = Arc::new(ServerClock::default());
        let client = BinanceAccountClient::new(
            reqwest::Client::new(),
            format!("http://{addr}"),
            VenueCredentials::new("key", "secret"),
            5000,
            clock,
        );
        let snapshots = client
            .fetch_account_snapshots(&["BTCUSDT".into()])
            .await
            .unwrap();
        assert_eq!(snapshots[0].available_balance, Some(dec!(980.25)));
        assert_eq!(snapshots[0].used_margin, Some(dec!(19.75)));
        assert_eq!(snapshots[0].net_position_qty, dec!(-0.002));
        assert_eq!(snapshots[0].unrealized_pnl, dec!(0.02));
        let captured = server.await.unwrap();
        assert!(captured.request_line.starts_with("GET /fapi/v2/account?"));
        assert!(captured.request_line.contains("signature="));
        assert_eq!(captured.headers["x-mbx-apikey"], "key");
    }
}
