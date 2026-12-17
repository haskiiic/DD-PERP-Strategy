use async_trait::async_trait;
use perp_core::{
    ExecutionReport, Instrument, OrderRequest, OrderStatus, OrderType, Side, TimeInForce,
};
use perp_execution::{ExecutionError, ExecutionGateway, OrderCodec, TransportExecutionGateway};
use perp_market_data::fast_depth::parse_decimal_fast;
use perp_transport::{Transport, TransportError};
use rust_decimal::Decimal;
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Instant;

use crate::bybit::{BybitAdapterConfig, BYBIT_VENUE};
use crate::common::{
    hmac_sha256_hex, unix_time_ms, AdapterError, DryRunExecutionGateway, ExecutionMode,
    LatencyRecorder, ServerClock, VenueCredentials,
};

pub struct BybitOrderCodec {
    category: String,
}

impl BybitOrderCodec {
    pub fn new(category: impl Into<String>) -> Self {
        Self {
            category: category.into(),
        }
    }

    pub fn encode_body(&self, request: &OrderRequest) -> Result<String, ExecutionError> {
        encode_bybit_order_body(request, &self.category)
    }
}

impl OrderCodec for BybitOrderCodec {
    fn encode_order(
        &self,
        request: &OrderRequest,
        output: &mut [u8],
    ) -> Result<usize, ExecutionError> {
        let body = self.encode_body(request)?;
        if body.len() > output.len() {
            return Err(ExecutionError::Gateway {
                venue: BYBIT_VENUE.into(),
                message: format!(
                    "encoded Bybit order len {} exceeds transmit buffer {}",
                    body.len(),
                    output.len()
                ),
            });
        }
        output[..body.len()].copy_from_slice(body.as_bytes());
        Ok(body.len())
    }

    fn decode_report(&self, input: &[u8]) -> Result<ExecutionReport, ExecutionError> {
        let value: Value =
            serde_json::from_slice(input).map_err(|err| ExecutionError::Gateway {
                venue: BYBIT_VENUE.into(),
                message: format!("invalid Bybit order response JSON: {err}"),
            })?;
        decode_bybit_order_response(&value)
    }
}

pub fn encode_bybit_order_body(
    request: &OrderRequest,
    category: &str,
) -> Result<String, ExecutionError> {
    let order_type = match request.order_type {
        OrderType::Limit => "Limit",
        OrderType::Market => "Market",
    };
    let time_in_force = match request.time_in_force {
        TimeInForce::ImmediateOrCancel => "IOC",
        TimeInForce::FillOrKill => "FOK",
        TimeInForce::GoodTillCancel => "GTC",
        TimeInForce::PostOnly => "PostOnly",
    };
    let side = match request.side {
        Side::Buy => "Buy",
        Side::Sell => "Sell",
    };
    let mut body = format!(
        "{{\"category\":{},\"symbol\":{},\"side\":\"{side}\",\"positionIdx\":0,\"orderType\":\"{order_type}\",\"qty\":\"{}\",\"timeInForce\":\"{time_in_force}\",\"reduceOnly\":{},\"orderLinkId\":{}",
        json_string(category),
        json_string(&request.instrument.symbol),
        request.quantity,
        request.reduce_only,
        json_string(&request.client_order_id),
    );
    if request.order_type == OrderType::Limit {
        let price = request.limit_price.ok_or_else(|| ExecutionError::Gateway {
            venue: BYBIT_VENUE.into(),
            message: "Bybit limit order requires limit_price".into(),
        })?;
        body.push_str(&format!(",\"price\":\"{price}\""));
    }
    body.push('}');
    Ok(body)
}

fn json_string(value: &str) -> String {
    serde_json::to_string(value).expect("serializing a string cannot fail")
}

pub fn bybit_signature_payload(
    timestamp_ms: u64,
    api_key: &str,
    recv_window_ms: u64,
    payload: &str,
) -> String {
    format!("{timestamp_ms}{api_key}{recv_window_ms}{payload}")
}

pub fn sign_bybit_payload(
    api_secret: &str,
    timestamp_ms: u64,
    api_key: &str,
    recv_window_ms: u64,
    payload: &str,
) -> String {
    hmac_sha256_hex(
        api_secret,
        &bybit_signature_payload(timestamp_ms, api_key, recv_window_ms, payload),
    )
}

fn decode_bybit_order_response(value: &Value) -> Result<ExecutionReport, ExecutionError> {
    let ret_code = value.get("retCode").and_then(Value::as_i64).unwrap_or(-1);
    if ret_code != 0 {
        let message = value
            .get("retMsg")
            .and_then(Value::as_str)
            .unwrap_or("<missing retMsg>");
        return Err(ExecutionError::Gateway {
            venue: BYBIT_VENUE.into(),
            message: format!("Bybit error {ret_code}: {message}"),
        });
    }
    let result = value.get("result").ok_or_else(|| ExecutionError::Gateway {
        venue: BYBIT_VENUE.into(),
        message: "missing Bybit result".into(),
    })?;
    let order = if let Some(list) = result.get("list").and_then(Value::as_array) {
        list.first().ok_or_else(|| ExecutionError::Gateway {
            venue: BYBIT_VENUE.into(),
            message: "Bybit realtime order query returned an empty list".into(),
        })?
    } else {
        result
    };

    let client_order_id = optional_string(order, "orderLinkId")
        .or_else(|| optional_string(order, "clientOrderId"))
        .ok_or_else(|| missing_bybit_field("orderLinkId"))?;
    let symbol = optional_string(order, "symbol").ok_or_else(|| missing_bybit_field("symbol"))?;
    let status_text =
        optional_string(order, "orderStatus").ok_or_else(|| missing_bybit_field("orderStatus"))?;
    let status = match status_text.as_str() {
        "New" | "Active" => OrderStatus::Accepted,
        "PartiallyFilled" => OrderStatus::PartiallyFilled,
        "Filled" => OrderStatus::Filled,
        "Cancelled" | "Deactivated" => OrderStatus::Cancelled,
        "Rejected" => OrderStatus::Rejected,
        _ => OrderStatus::Accepted,
    };
    let side_text = optional_string(order, "side").ok_or_else(|| missing_bybit_field("side"))?;
    let side = match side_text.as_str() {
        "Buy" => Side::Buy,
        "Sell" => Side::Sell,
        other => {
            return Err(ExecutionError::Gateway {
                venue: BYBIT_VENUE.into(),
                message: format!("unknown Bybit side {other}"),
            })
        }
    };
    let ordered_quantity = optional_decimal(order, "qty").unwrap_or(Decimal::ZERO);
    let filled_quantity = optional_decimal(order, "cumExecQty").unwrap_or(Decimal::ZERO);
    let average_fill_price =
        optional_decimal(order, "avgPrice").filter(|price| *price > Decimal::ZERO);
    let total_fee = optional_decimal(order, "cumExecFee").unwrap_or(Decimal::ZERO);
    let exchange_timestamp_ms = optional_string(order, "updatedTime")
        .and_then(|value| value.parse::<u64>().ok())
        .or_else(|| value.get("time").and_then(Value::as_u64))
        .unwrap_or_else(unix_time_ms);

    Ok(ExecutionReport {
        client_order_id,
        exchange_order_id: optional_string(order, "orderId"),
        instrument: Instrument::new(BYBIT_VENUE, symbol),
        side,
        status,
        ordered_quantity,
        filled_quantity,
        average_fill_price,
        total_fee,
        fills: vec![],
        reject_reason: optional_string(order, "rejectReason")
            .filter(|reason| !reason.is_empty() && reason != "EC_NoError"),
        exchange_timestamp_ms,
        received_timestamp_ms: unix_time_ms(),
    })
}

fn missing_bybit_field(key: &str) -> ExecutionError {
    ExecutionError::Gateway {
        venue: BYBIT_VENUE.into(),
        message: format!("missing Bybit order field {key}"),
    }
}

fn optional_string(value: &Value, key: &str) -> Option<String> {
    value.get(key).and_then(Value::as_str).map(str::to_owned)
}

fn optional_decimal(value: &Value, key: &str) -> Option<Decimal> {
    optional_string(value, key).and_then(|raw| {
        if raw.is_empty() {
            None
        } else {
            parse_decimal_fast(&raw).ok()
        }
    })
}

pub struct BybitRestTransport {
    client: reqwest::Client,
    rest_endpoint: String,
    category: String,
    credentials: VenueCredentials,
    recv_window_ms: u64,
    clock: Arc<ServerClock>,
    pending_response: VecDeque<Vec<u8>>,
    latency_recorder: Arc<LatencyRecorder>,
}

impl BybitRestTransport {
    pub fn new(
        client: reqwest::Client,
        rest_endpoint: impl Into<String>,
        category: impl Into<String>,
        credentials: VenueCredentials,
        recv_window_ms: u64,
        clock: Arc<ServerClock>,
        latency_recorder: Arc<LatencyRecorder>,
    ) -> Self {
        Self {
            client,
            rest_endpoint: rest_endpoint.into().trim_end_matches('/').to_owned(),
            category: category.into(),
            credentials,
            recv_window_ms,
            clock,
            pending_response: VecDeque::new(),
            latency_recorder,
        }
    }

    fn signed_headers(&self, payload: &str) -> [(String, String); 5] {
        let timestamp = self.clock.now_ms();
        let signature = sign_bybit_payload(
            &self.credentials.api_secret,
            timestamp,
            &self.credentials.api_key,
            self.recv_window_ms,
            payload,
        );
        [
            (
                "X-BAPI-API-KEY".to_owned(),
                self.credentials.api_key.clone(),
            ),
            ("X-BAPI-SIGN".to_owned(), signature),
            ("X-BAPI-SIGN-TYPE".to_owned(), "2".to_owned()),
            ("X-BAPI-TIMESTAMP".to_owned(), timestamp.to_string()),
            (
                "X-BAPI-RECV-WINDOW".to_owned(),
                self.recv_window_ms.to_string(),
            ),
        ]
    }

    async fn query_order_after_create(
        &self,
        order_link_id: &str,
    ) -> Result<Vec<u8>, TransportError> {
        let query = format!(
            "category={}&orderLinkId={}",
            self.category,
            url::form_urlencoded::byte_serialize(order_link_id.as_bytes()).collect::<String>()
        );
        let mut last_error = None;
        for attempt in 0..3 {
            let headers = self.signed_headers(&query);
            let mut request = self
                .client
                .get(format!("{}/v5/order/realtime?{query}", self.rest_endpoint));
            for (key, value) in headers {
                request = request.header(key, value);
            }
            let attempt_result = async {
                let response = request
                    .send()
                    .await
                    .map_err(|err| TransportError::Protocol(err.to_string()))?;
                let body = response
                    .bytes()
                    .await
                    .map_err(|err| TransportError::Protocol(err.to_string()))?
                    .to_vec();
                let empty_list = serde_json::from_slice::<Value>(&body)
                    .ok()
                    .and_then(|value| {
                        value
                            .get("result")?
                            .get("list")?
                            .as_array()
                            .map(Vec::is_empty)
                    })
                    .unwrap_or(true);
                if empty_list {
                    return Err(TransportError::Protocol(
                        "Bybit realtime order query returned no order".into(),
                    ));
                }
                Ok(body)
            }
            .await;
            match attempt_result {
                Ok(body) => return Ok(body),
                Err(err) => last_error = Some(err),
            }
            if attempt + 1 < 3 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
        Err(last_error.expect("at least one realtime query attempt ran"))
    }
}

#[async_trait]
impl Transport for BybitRestTransport {
    async fn connect(&mut self) -> Result<(), TransportError> {
        Ok(())
    }

    async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
        let body_string = String::from_utf8(bytes.to_vec())
            .map_err(|err| TransportError::Protocol(err.to_string()))?;
        let headers = self.signed_headers(&body_string);
        let started = Instant::now();
        let mut request = self
            .client
            .post(format!("{}/v5/order/create", self.rest_endpoint))
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body_string);
        for (key, value) in headers {
            request = request.header(key, value);
        }
        let response = request
            .send()
            .await
            .map_err(|err| TransportError::Protocol(err.to_string()))?;
        let create_body = response
            .bytes()
            .await
            .map_err(|err| TransportError::Protocol(err.to_string()))?
            .to_vec();

        let order_link_id = serde_json::from_slice::<Value>(&create_body)
            .ok()
            .and_then(|value| {
                value
                    .get("result")?
                    .get("orderLinkId")?
                    .as_str()
                    .map(str::to_owned)
            });
        let final_body = match order_link_id {
            Some(order_link_id) => self.query_order_after_create(&order_link_id).await?,
            None => create_body,
        };
        self.latency_recorder.record(started.elapsed());
        self.pending_response.push_back(final_body);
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

pub async fn calibrate_bybit_clock(
    client: &reqwest::Client,
    rest_endpoint: &str,
    clock: &ServerClock,
) -> Result<i64, AdapterError> {
    let local_start = unix_time_ms();
    let response: Value = client
        .get(format!(
            "{}/v5/market/time",
            rest_endpoint.trim_end_matches('/')
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let local_end = unix_time_ms();
    let server_time = response
        .get("time")
        .and_then(Value::as_u64)
        .ok_or_else(|| AdapterError::Json("missing Bybit server time".into()))?;
    clock.observe_server_time(server_time, local_start, local_end);
    Ok(clock.offset_ms())
}

pub fn bybit_execution_gateway(
    config: &BybitAdapterConfig,
    credentials: VenueCredentials,
    clock: Arc<ServerClock>,
    latency_recorder: Arc<LatencyRecorder>,
) -> Arc<dyn ExecutionGateway> {
    if config.execution_mode == ExecutionMode::DryRun {
        return Arc::new(DryRunExecutionGateway::new(BYBIT_VENUE, latency_recorder));
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_millis(
            config.tcp.connect_timeout_ms,
        ))
        .build()
        .expect("failed to build Bybit order client");
    let transport = BybitRestTransport::new(
        client,
        config.rest_endpoint.clone(),
        config.category.clone(),
        credentials.clone(),
        config.recv_window_ms,
        clock,
        latency_recorder,
    );
    let codec = BybitOrderCodec::new(config.category.clone());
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
            client_order_id: "bybit-cid-1".into(),
            instrument: Instrument::new(BYBIT_VENUE, "BTCUSDT"),
            side: Side::Sell,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::PostOnly,
            quantity: dec!(0.001),
            limit_price: Some(dec!(70100.5)),
            reference_price: Some(dec!(70100.5)),
            reduce_only: false,
            created_at_ms: 1,
        }
    }

    #[test]
    fn bybit_body_encodes_postonly_and_compact_json() {
        let body = encode_bybit_order_body(&request(), "linear").unwrap();
        assert_eq!(
            body,
            r#"{"category":"linear","symbol":"BTCUSDT","side":"Sell","positionIdx":0,"orderType":"Limit","qty":"0.001","timeInForce":"PostOnly","reduceOnly":false,"orderLinkId":"bybit-cid-1","price":"70100.5"}"#
        );
    }

    #[test]
    fn bybit_hmac_payload_follows_official_concatenation_rule() {
        let payload = bybit_signature_payload(
            1_658_384_314_791,
            "XXXXXXXXXX",
            5_000,
            "category=option&symbol=BTC-29JUL22-25000-C",
        );
        assert_eq!(
            payload,
            "1658384314791XXXXXXXXXX5000category=option&symbol=BTC-29JUL22-25000-C"
        );
        assert_eq!(
            hmac_sha256_hex("secret", &payload),
            "02e9182e346177050f199ce1e0703d738589e3763805ed71590ced65539a73a7"
        );
    }

    #[test]
    fn bybit_realtime_response_maps_fill_to_execution_report() {
        let response = serde_json::json!({
            "retCode": 0,
            "retMsg": "OK",
            "result": {"list": [{
                "orderId":"exchange-1",
                "orderLinkId":"bybit-cid-1",
                "symbol":"BTCUSDT",
                "side":"Sell",
                "orderStatus":"Filled",
                "qty":"0.001",
                "cumExecQty":"0.001",
                "avgPrice":"70100.4",
                "cumExecFee":"0.035",
                "rejectReason":"EC_NoError",
                "updatedTime":"1700000000124"
            }]},
            "time": 1700000000124u64
        });
        let report = decode_bybit_order_response(&response).unwrap();
        assert_eq!(report.status, OrderStatus::Filled);
        assert_eq!(report.side, Side::Sell);
        assert_eq!(report.filled_quantity, dec!(0.001));
        assert_eq!(report.average_fill_price, Some(dec!(70100.4)));
        assert_eq!(report.total_fee, dec!(0.035));
    }

    #[test]
    fn bybit_error_response_is_gateway_error() {
        let response = serde_json::json!({"retCode":10001,"retMsg":"parameter error"});
        assert!(decode_bybit_order_response(&response).is_err());
    }

    #[tokio::test]
    async fn bybit_rest_transport_signs_post_and_realtime_query_then_decodes_fill() {
        use crate::common::test_utils::{read_http_request, write_json_response};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut post_socket, _) = listener.accept().await.unwrap();
            let post = read_http_request(&mut post_socket).await;
            write_json_response(
                &mut post_socket,
                r#"{"retCode":0,"retMsg":"OK","result":{"orderId":"exchange-1","orderLinkId":"bybit-cid-1"},"time":1700000000123}"#,
            )
            .await;

            let (mut empty_get_socket, _) = listener.accept().await.unwrap();
            let empty_get = read_http_request(&mut empty_get_socket).await;
            write_json_response(
                &mut empty_get_socket,
                r#"{"retCode":0,"retMsg":"OK","result":{"list":[]},"time":1700000000123}"#,
            )
            .await;

            let (mut get_socket, _) = listener.accept().await.unwrap();
            let get = read_http_request(&mut get_socket).await;
            write_json_response(
                &mut get_socket,
                r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"orderId":"exchange-1","orderLinkId":"bybit-cid-1","symbol":"BTCUSDT","side":"Sell","orderStatus":"Filled","qty":"0.001","cumExecQty":"0.001","avgPrice":"70100.4","cumExecFee":"0.035","rejectReason":"EC_NoError","updatedTime":"1700000000124"}]},"time":1700000000124}"#,
            )
            .await;
            (post, empty_get, get)
        });

        let credentials = VenueCredentials::new("bybit-key", "bybit-secret");
        let transport = BybitRestTransport::new(
            reqwest::Client::new(),
            format!("http://{addr}"),
            "linear",
            credentials,
            5_000,
            Arc::new(ServerClock::default()),
            Arc::new(LatencyRecorder::default()),
        );
        let gateway =
            TransportExecutionGateway::new(transport, BybitOrderCodec::new("linear"), 4096, 8192);
        let report = gateway.place_order(request()).await.unwrap();
        assert_eq!(report.status, OrderStatus::Filled);
        assert_eq!(report.average_fill_price, Some(dec!(70100.4)));

        let (post, empty_get, get) = server.await.unwrap();
        assert!(post.request_line.starts_with("POST /v5/order/create"));
        let post_body = String::from_utf8(post.body).unwrap();
        let post_timestamp: u64 = post.headers["x-bapi-timestamp"].parse().unwrap();
        assert_eq!(
            post.headers["x-bapi-sign"],
            sign_bybit_payload(
                "bybit-secret",
                post_timestamp,
                "bybit-key",
                5_000,
                &post_body,
            )
        );
        assert!(post_body.contains(r#""timeInForce":"PostOnly""#));

        assert!(empty_get
            .request_line
            .starts_with("GET /v5/order/realtime?"));
        assert!(get.request_line.starts_with("GET /v5/order/realtime?"));
        let query = get
            .request_line
            .split_once('?')
            .unwrap()
            .1
            .split_once(' ')
            .unwrap()
            .0;
        assert!(query.contains("category=linear"));
        assert!(query.contains("orderLinkId=bybit-cid-1"));
        let get_timestamp: u64 = get.headers["x-bapi-timestamp"].parse().unwrap();
        assert_eq!(
            get.headers["x-bapi-sign"],
            sign_bybit_payload("bybit-secret", get_timestamp, "bybit-key", 5_000, query)
        );
    }
}
