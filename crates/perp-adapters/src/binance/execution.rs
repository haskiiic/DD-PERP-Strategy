use async_trait::async_trait;
use perp_core::{
    ExecutionReport, Fill, Instrument, OrderRequest, OrderStatus, OrderType, Side, TimeInForce,
};
use perp_execution::{ExecutionError, ExecutionGateway, OrderCodec, TransportExecutionGateway};
use perp_market_data::fast_depth::parse_decimal_fast;
use perp_transport::{Transport, TransportError};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use crate::binance::{BinanceAdapterConfig, BINANCE_VENUE};
use crate::common::{
    hmac_sha256_hex, unix_time_ms, AdapterError, DryRunExecutionGateway, ExecutionMode,
    LatencyRecorder, ServerClock, VenueCredentials,
};

pub struct BinanceOrderCodec {
    credentials: VenueCredentials,
    recv_window_ms: u64,
    clock: Arc<ServerClock>,
}

impl BinanceOrderCodec {
    pub fn new(
        credentials: VenueCredentials,
        recv_window_ms: u64,
        clock: Arc<ServerClock>,
    ) -> Self {
        Self {
            credentials,
            recv_window_ms,
            clock,
        }
    }

    pub fn encode_query_at(
        &self,
        request: &OrderRequest,
        timestamp_ms: u64,
    ) -> Result<String, ExecutionError> {
        encode_binance_order_query(
            request,
            timestamp_ms,
            self.recv_window_ms,
            &self.credentials.api_secret,
        )
    }
}

impl OrderCodec for BinanceOrderCodec {
    fn encode_order(
        &self,
        request: &OrderRequest,
        output: &mut [u8],
    ) -> Result<usize, ExecutionError> {
        let query = self.encode_query_at(request, self.clock.now_ms())?;
        if query.len() > output.len() {
            return Err(ExecutionError::Gateway {
                venue: BINANCE_VENUE.into(),
                message: format!(
                    "encoded Binance order len {} exceeds transmit buffer {}",
                    query.len(),
                    output.len()
                ),
            });
        }
        output[..query.len()].copy_from_slice(query.as_bytes());
        Ok(query.len())
    }

    fn decode_report(&self, input: &[u8]) -> Result<ExecutionReport, ExecutionError> {
        let value: Value =
            serde_json::from_slice(input).map_err(|err| ExecutionError::Gateway {
                venue: BINANCE_VENUE.into(),
                message: format!("invalid Binance order response JSON: {err}"),
            })?;
        decode_binance_order_response(&value)
    }
}

pub fn encode_binance_order_query(
    request: &OrderRequest,
    timestamp_ms: u64,
    recv_window_ms: u64,
    api_secret: &str,
) -> Result<String, ExecutionError> {
    let mut pairs = Vec::with_capacity(12);
    pairs.push(("symbol", request.instrument.symbol.clone()));
    pairs.push(("side", binance_side(request.side).to_owned()));
    pairs.push(("type", binance_order_type(request.order_type).to_owned()));
    if request.order_type == OrderType::Limit {
        pairs.push((
            "timeInForce",
            binance_time_in_force(request.time_in_force).to_owned(),
        ));
        let price = request.limit_price.ok_or_else(|| ExecutionError::Gateway {
            venue: BINANCE_VENUE.into(),
            message: "Binance limit order requires limit_price".into(),
        })?;
        pairs.push(("price", price.to_string()));
    }
    pairs.push(("quantity", request.quantity.to_string()));
    if request.reduce_only {
        pairs.push(("reduceOnly", "true".to_owned()));
    }
    pairs.push(("newClientOrderId", request.client_order_id.clone()));
    pairs.push(("newOrderRespType", "RESULT".to_owned()));
    pairs.push(("recvWindow", recv_window_ms.to_string()));
    pairs.push(("timestamp", timestamp_ms.to_string()));

    let unsigned = encode_query_pairs(&pairs);
    let signature = hmac_sha256_hex(api_secret, &unsigned);
    Ok(format!("{unsigned}&signature={signature}"))
}

fn encode_query_pairs(pairs: &[(&str, String)]) -> String {
    pairs
        .iter()
        .map(|(key, value)| format!("{key}={}", form_encode(value)))
        .collect::<Vec<_>>()
        .join("&")
}

fn form_encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

fn binance_side(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

fn binance_order_type(order_type: OrderType) -> &'static str {
    match order_type {
        OrderType::Limit => "LIMIT",
        OrderType::Market => "MARKET",
    }
}

fn binance_time_in_force(time_in_force: TimeInForce) -> &'static str {
    match time_in_force {
        TimeInForce::ImmediateOrCancel => "IOC",
        TimeInForce::FillOrKill => "FOK",
        TimeInForce::GoodTillCancel => "GTC",
        TimeInForce::PostOnly => "GTX",
    }
}

fn decode_binance_order_response(value: &Value) -> Result<ExecutionReport, ExecutionError> {
    if let (Some(code), Some(message)) = (value.get("code"), value.get("msg")) {
        return Err(ExecutionError::Gateway {
            venue: BINANCE_VENUE.into(),
            message: format!(
                "Binance error {}: {}",
                code,
                message.as_str().unwrap_or("<non-string>")
            ),
        });
    }

    let symbol = string_field(value, "symbol")?;
    let client_order_id = string_field(value, "clientOrderId")?;
    let status = match string_field(value, "status")? {
        "NEW" => OrderStatus::Accepted,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" => OrderStatus::Cancelled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
        other => {
            return Err(ExecutionError::Gateway {
                venue: BINANCE_VENUE.into(),
                message: format!("unknown Binance order status {other}"),
            })
        }
    };
    let side = match string_field(value, "side")? {
        "BUY" => Side::Buy,
        "SELL" => Side::Sell,
        other => {
            return Err(ExecutionError::Gateway {
                venue: BINANCE_VENUE.into(),
                message: format!("unknown Binance side {other}"),
            })
        }
    };
    let ordered_quantity = decimal_field(value, "origQty")?;
    let filled_quantity = decimal_field(value, "executedQty")?;
    let average_fill_price = decimal_field(value, "avgPrice")
        .ok()
        .filter(|price| *price > Decimal::ZERO);
    let exchange_timestamp_ms = u64_field(value, "updateTime")
        .or_else(|_| u64_field(value, "transactTime"))
        .unwrap_or_else(|_| unix_time_ms());
    let mut fills = Vec::new();
    let mut total_fee = Decimal::ZERO;
    if let Some(raw_fills) = value.get("fills").and_then(Value::as_array) {
        for raw_fill in raw_fills {
            let quantity = decimal_field(raw_fill, "qty")?;
            let price = decimal_field(raw_fill, "price")?;
            let fee = decimal_field(raw_fill, "commission")?;
            // USD-M linear commissions are quote-denominated for normal accounts.
            // Non-USDT rebate assets remain explicit in the fill journal rather
            // than being silently converted at an unknown rate.
            let fee_asset = raw_fill
                .get("commissionAsset")
                .and_then(Value::as_str)
                .unwrap_or("USDT");
            if fee_asset.eq_ignore_ascii_case("USDT") {
                total_fee += fee;
            }
            fills.push(Fill {
                quantity,
                price,
                fee,
                fee_asset: Some(fee_asset.to_owned()),
                liquidity: Some("taker".into()),
                transact_time_ms: u64_field(raw_fill, "time").unwrap_or(exchange_timestamp_ms),
            });
        }
    }

    let average_fill_price = average_fill_price.or_else(|| {
        let fill_qty = fills
            .iter()
            .fold(Decimal::ZERO, |acc, fill| acc + fill.quantity);
        if fill_qty > Decimal::ZERO {
            Some(
                fills
                    .iter()
                    .fold(Decimal::ZERO, |acc, fill| acc + fill.quantity * fill.price)
                    / fill_qty,
            )
        } else {
            None
        }
    });

    Ok(ExecutionReport {
        client_order_id: client_order_id.to_owned(),
        exchange_order_id: value
            .get("orderId")
            .and_then(Value::as_u64)
            .map(|order_id| order_id.to_string()),
        instrument: Instrument::new(BINANCE_VENUE, symbol),
        side,
        status,
        ordered_quantity,
        filled_quantity,
        average_fill_price,
        total_fee,
        fills,
        reject_reason: None,
        exchange_timestamp_ms,
        received_timestamp_ms: unix_time_ms(),
    })
}

fn string_field<'a>(value: &'a Value, key: &str) -> Result<&'a str, ExecutionError> {
    value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| ExecutionError::Gateway {
            venue: BINANCE_VENUE.into(),
            message: format!("missing Binance string field {key}"),
        })
}

fn decimal_field(value: &Value, key: &str) -> Result<Decimal, ExecutionError> {
    parse_decimal_fast(string_field(value, key)?).map_err(|err| ExecutionError::Gateway {
        venue: BINANCE_VENUE.into(),
        message: format!("invalid Binance decimal field {key}: {err}"),
    })
}

fn u64_field(value: &Value, key: &str) -> Result<u64, ExecutionError> {
    value
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| ExecutionError::Gateway {
            venue: BINANCE_VENUE.into(),
            message: format!("missing Binance u64 field {key}"),
        })
}

pub struct BinanceRestTransport {
    client: reqwest::Client,
    order_endpoint: String,
    api_key: String,
    pending_response: VecDeque<Vec<u8>>,
    latency_recorder: Arc<LatencyRecorder>,
}

impl BinanceRestTransport {
    pub fn new(
        client: reqwest::Client,
        rest_endpoint: impl Into<String>,
        credentials: &VenueCredentials,
        latency_recorder: Arc<LatencyRecorder>,
    ) -> Self {
        Self {
            client,
            order_endpoint: format!(
                "{}/fapi/v1/order",
                rest_endpoint.into().trim_end_matches('/')
            ),
            api_key: credentials.api_key.clone(),
            pending_response: VecDeque::new(),
            latency_recorder,
        }
    }
}

#[async_trait]
impl Transport for BinanceRestTransport {
    async fn connect(&mut self) -> Result<(), TransportError> {
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
        let started = Instant::now();
        let response = self
            .client
            .post(&self.order_endpoint)
            .header("X-MBX-APIKEY", &self.api_key)
            .header(
                reqwest::header::CONTENT_TYPE,
                "application/x-www-form-urlencoded",
            )
            .body(bytes.to_vec())
            .send()
            .await
            .map_err(|err| TransportError::Protocol(err.to_string()))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map_err(|err| TransportError::Protocol(err.to_string()))?
            .to_vec();
        self.latency_recorder.record(started.elapsed());
        if !status.is_success() && body.is_empty() {
            return Err(TransportError::Protocol(format!(
                "Binance order HTTP {status} with empty body"
            )));
        }
        self.pending_response.push_back(body);
        Ok(bytes.len())
    }

    async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
        let response = self
            .pending_response
            .pop_front()
            .ok_or(TransportError::RemoteClosed)?;
        if response.len() > buffer.len() {
            return Err(TransportError::FrameTooLarge);
        }
        buffer[..response.len()].copy_from_slice(&response);
        Ok(response.len())
    }
}

pub async fn calibrate_binance_clock(
    client: &reqwest::Client,
    rest_endpoint: &str,
    clock: &ServerClock,
) -> Result<i64, AdapterError> {
    let local_start = unix_time_ms();
    let response: Value = client
        .get(format!(
            "{}/fapi/v1/time",
            rest_endpoint.trim_end_matches('/')
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let local_end = unix_time_ms();
    let server_time = response
        .get("serverTime")
        .and_then(Value::as_u64)
        .ok_or_else(|| AdapterError::Json("missing Binance serverTime".into()))?;
    clock.observe_server_time(server_time, local_start, local_end);
    Ok(clock.offset_ms())
}

pub fn binance_execution_gateway(
    config: &BinanceAdapterConfig,
    credentials: VenueCredentials,
    clock: Arc<ServerClock>,
    latency_recorder: Arc<LatencyRecorder>,
) -> Arc<dyn ExecutionGateway> {
    if config.execution_mode == ExecutionMode::DryRun {
        return Arc::new(DryRunExecutionGateway::new(BINANCE_VENUE, latency_recorder));
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_millis(
            config.tcp.connect_timeout_ms,
        ))
        .build()
        .expect("failed to build Binance order client");
    let transport = BinanceRestTransport::new(
        client,
        config.rest_endpoint.clone(),
        &credentials,
        latency_recorder,
    );
    let codec = BinanceOrderCodec::new(credentials, config.recv_window_ms, clock);
    Arc::new(TransportExecutionGateway::new(
        transport,
        codec,
        4096,
        16 * 1024,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::{OrderType, TimeInForce};
    use rust_decimal_macros::dec;

    fn request() -> OrderRequest {
        OrderRequest {
            client_order_id: "test-cid-1".into(),
            instrument: Instrument::new(BINANCE_VENUE, "BTCUSDT"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity: dec!(0.001),
            limit_price: Some(dec!(70000.5)),
            reference_price: Some(dec!(70000.5)),
            reduce_only: false,
            created_at_ms: 1,
        }
    }

    #[test]
    fn binance_order_query_contains_ioc_gtx_signature_and_timestamp() {
        let query =
            encode_binance_order_query(&request(), 1_700_000_000_123, 5_000, "secret").unwrap();
        assert!(query.contains("symbol=BTCUSDT"));
        assert!(query.contains("timeInForce=IOC"));
        assert!(query.contains("price=70000.5"));
        assert!(query.contains("timestamp=1700000000123"));
        assert!(query.contains("&signature="));
        assert!(!query.contains("secret"));

        let mut post_only = request();
        post_only.time_in_force = TimeInForce::PostOnly;
        let query = encode_binance_order_query(&post_only, 1, 5_000, "secret").unwrap();
        assert!(query.contains("timeInForce=GTX"));
    }

    #[test]
    fn binance_market_reduce_only_omits_price_and_time_in_force() {
        let mut market = request();
        market.order_type = OrderType::Market;
        market.limit_price = None;
        market.reduce_only = true;
        let query = encode_binance_order_query(&market, 1, 5_000, "secret").unwrap();
        assert!(query.contains("type=MARKET"));
        assert!(query.contains("reduceOnly=true"));
        assert!(!query.contains("timeInForce="));
        assert!(!query.contains("price="));
    }

    #[test]
    fn binance_response_maps_to_normalized_execution_report() {
        let response = serde_json::json!({
            "orderId": 123456,
            "symbol": "BTCUSDT",
            "status": "FILLED",
            "clientOrderId": "test-cid-1",
            "price": "70000.5",
            "avgPrice": "70000.4",
            "origQty": "0.001",
            "executedQty": "0.001",
            "side": "BUY",
            "updateTime": 1700000000124u64
        });
        let report = decode_binance_order_response(&response).unwrap();
        assert_eq!(report.status, OrderStatus::Filled);
        assert_eq!(report.filled_quantity, dec!(0.001));
        assert_eq!(report.average_fill_price, Some(dec!(70000.4)));
        assert_eq!(report.exchange_order_id.as_deref(), Some("123456"));
    }

    #[test]
    fn binance_error_response_is_gateway_error() {
        let response = serde_json::json!({"code":-1111,"msg":"Precision is over the maximum defined for this asset."});
        assert!(decode_binance_order_response(&response).is_err());
    }

    #[test]
    fn binance_ioc_expiration_preserves_partial_fill_quantity() {
        let response = serde_json::json!({
            "orderId":123457,
            "symbol":"BTCUSDT",
            "status":"EXPIRED",
            "clientOrderId":"test-cid-1",
            "price":"70000.5",
            "avgPrice":"70000.4",
            "origQty":"0.001",
            "executedQty":"0.0006",
            "side":"BUY",
            "updateTime":1700000000124u64
        });
        let report = decode_binance_order_response(&response).unwrap();
        assert_eq!(report.status, OrderStatus::Expired);
        assert_eq!(report.filled_quantity, dec!(0.0006));
        assert!(!report.is_complete());
    }

    #[tokio::test]
    async fn binance_rest_transport_sends_signed_form_and_gateway_decodes_mock_response() {
        use crate::common::hmac_sha256_hex;
        use crate::common::test_utils::{read_http_request, write_json_response};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let captured = read_http_request(&mut socket).await;
            write_json_response(
                &mut socket,
                r#"{"orderId":123456,"symbol":"BTCUSDT","status":"FILLED","clientOrderId":"test-cid-1","price":"70000.5","avgPrice":"70000.4","origQty":"0.001","executedQty":"0.001","side":"BUY","updateTime":1700000000124}"#,
            )
            .await;
            captured
        });

        let credentials = VenueCredentials::new("binance-key", "binance-secret");
        let transport = BinanceRestTransport::new(
            reqwest::Client::new(),
            format!("http://{addr}"),
            &credentials,
            Arc::new(LatencyRecorder::default()),
        );
        let codec = BinanceOrderCodec::new(credentials, 5_000, Arc::new(ServerClock::default()));
        let gateway = TransportExecutionGateway::new(transport, codec, 4096, 8192);
        let report = gateway.place_order(request()).await.unwrap();
        assert_eq!(report.status, OrderStatus::Filled);

        let captured = server.await.unwrap();
        assert!(captured.request_line.starts_with("POST /fapi/v1/order"));
        assert_eq!(
            captured.headers.get("x-mbx-apikey").map(String::as_str),
            Some("binance-key")
        );
        let body = String::from_utf8(captured.body).unwrap();
        let (unsigned, signature) = body.rsplit_once("&signature=").unwrap();
        assert_eq!(signature, hmac_sha256_hex("binance-secret", unsigned));
        assert!(unsigned.contains("timeInForce=IOC"));
    }
    #[test]
    fn binance_result_fills_are_decoded_into_usdt_fee_and_fill_journal() {
        let response = serde_json::json!({
            "orderId":123458,
            "symbol":"BTCUSDT",
            "status":"FILLED",
            "clientOrderId":"test-cid-fee",
            "price":"70000.5",
            "avgPrice":"0",
            "origQty":"0.002",
            "executedQty":"0.002",
            "side":"BUY",
            "updateTime":1700000000124u64,
            "fills":[
                {"price":"70000.4","qty":"0.001","commission":"0.0350014","commissionAsset":"USDT","time":1700000000124u64},
                {"price":"70000.4","qty":"0.001","commission":"0.0350014","commissionAsset":"USDT","time":1700000000125u64}
            ]
        });
        let report = decode_binance_order_response(&response).unwrap();
        assert_eq!(report.fills.len(), 2);
        assert_eq!(report.total_fee, dec!(0.0700028));
        assert_eq!(report.fills[0].quantity, dec!(0.001));
        assert_eq!(report.fills[0].liquidity.as_deref(), Some("taker"));
        assert_eq!(report.fills[0].fee_asset.as_deref(), Some("USDT"));
    }
}
