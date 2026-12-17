use perp_core::InstrumentFilters;
use perp_market_data::fast_depth::parse_decimal_fast;
use rust_decimal::Decimal;
use serde_json::Value;

use crate::common::AdapterError;

pub async fn fetch_bybit_instrument_filters(
    client: &reqwest::Client,
    rest_endpoint: &str,
    category: &str,
    symbol: &str,
) -> Result<(String, InstrumentFilters), AdapterError> {
    let symbol_query = url::form_urlencoded::byte_serialize(symbol.as_bytes()).collect::<String>();
    let category_query =
        url::form_urlencoded::byte_serialize(category.as_bytes()).collect::<String>();
    let response: Value = client
        .get(format!(
            "{}/v5/market/instruments-info?category={category_query}&symbol={symbol_query}",
            rest_endpoint.trim_end_matches('/')
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    parse_bybit_instruments_info(&response, symbol).map(|filters| (symbol.to_owned(), filters))
}

pub fn parse_bybit_instruments_info(
    response: &Value,
    symbol: &str,
) -> Result<InstrumentFilters, AdapterError> {
    let ret_code = response
        .get("retCode")
        .and_then(Value::as_i64)
        .unwrap_or(-1);
    if ret_code != 0 {
        let message = response
            .get("retMsg")
            .and_then(Value::as_str)
            .unwrap_or("<missing retMsg>");
        return Err(AdapterError::Exchange(format!(
            "Bybit instruments-info error {ret_code}: {message}"
        )));
    }
    let list = response
        .get("result")
        .and_then(|result| result.get("list"))
        .and_then(Value::as_array)
        .ok_or_else(|| AdapterError::Json("missing Bybit instruments-info result.list".into()))?;
    let instrument = list
        .iter()
        .find(|value| value.get("symbol").and_then(Value::as_str) == Some(symbol))
        .ok_or_else(|| {
            AdapterError::Json(format!("missing Bybit instrument metadata for {symbol}"))
        })?;

    let price_filter = instrument
        .get("priceFilter")
        .ok_or_else(|| AdapterError::Json("missing Bybit priceFilter".into()))?;
    let lot_filter = instrument
        .get("lotSizeFilter")
        .ok_or_else(|| AdapterError::Json("missing Bybit lotSizeFilter".into()))?;
    let filters = InstrumentFilters {
        tick_size: parse_bybit_decimal(price_filter, "tickSize")?,
        step_size: parse_bybit_decimal(lot_filter, "qtyStep")?,
        min_qty: parse_bybit_decimal(lot_filter, "minOrderQty")?,
        min_notional: parse_bybit_decimal(lot_filter, "minNotionalValue")?,
    };
    if !filters.valid() {
        return Err(AdapterError::Json(format!(
            "invalid non-positive Bybit instrument filters: {filters:?}"
        )));
    }
    Ok(filters)
}

fn parse_bybit_decimal(value: &Value, key: &str) -> Result<Decimal, AdapterError> {
    let raw = value
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::Json(format!("missing Bybit instrument field {key}")))?;
    parse_decimal_fast(raw).map_err(|err| {
        AdapterError::Json(format!(
            "invalid Bybit instrument decimal {key}={raw:?}: {err}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn official_shape(tick: &str, step: &str, min_qty: &str, min_notional: &str) -> Value {
        serde_json::json!({
            "retCode": 0,
            "retMsg": "OK",
            "result": {"category":"linear","list":[{
                "symbol":"BTCUSDT",
                "contractType":"LinearPerpetual",
                "status":"Trading",
                "priceFilter":{"minPrice":"0.10","maxPrice":"1999999.80","tickSize":tick},
                "lotSizeFilter":{
                    "maxOrderQty":"1500.000",
                    "minOrderQty":min_qty,
                    "qtyStep":step,
                    "maxMktOrderQty":"150.000",
                    "minNotionalValue":min_notional
                }
            }]}
        })
    }

    #[test]
    fn parses_bybit_official_filter_shape() {
        let parsed =
            parse_bybit_instruments_info(&official_shape("0.10", "0.001", "0.001", "5"), "BTCUSDT")
                .unwrap();
        assert_eq!(parsed.tick_size, dec!(0.1));
        assert_eq!(parsed.step_size, dec!(0.001));
        assert_eq!(parsed.min_qty, dec!(0.001));
        assert_eq!(parsed.min_notional, dec!(5));
    }

    #[test]
    fn parses_scientific_notation_without_binary_float() {
        let parsed =
            parse_bybit_instruments_info(&official_shape("1e-1", "1e-3", "1E-3", "5e0"), "BTCUSDT")
                .unwrap();
        assert_eq!(parsed.tick_size, dec!(0.1));
        assert_eq!(parsed.step_size, dec!(0.001));
        assert_eq!(parsed.min_notional, dec!(5));
    }

    #[test]
    fn rejects_scale_and_mantissa_overflow() {
        assert!(parse_bybit_instruments_info(
            &official_shape("0.00000000000000000000000000001", "0.001", "0.001", "5"),
            "BTCUSDT",
        )
        .is_err());
        assert!(parse_bybit_instruments_info(
            &official_shape("79228162514264337593543950336", "0.001", "0.001", "5"),
            "BTCUSDT",
        )
        .is_err());
    }
    #[tokio::test]
    async fn fetch_bybit_metadata_hits_instruments_info_endpoint_and_parses_response() {
        use crate::common::test_utils::{read_http_request, write_json_response};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let captured = read_http_request(&mut socket).await;
            write_json_response(
                &mut socket,
                r#"{"retCode":0,"retMsg":"OK","result":{"list":[{"symbol":"BTCUSDT","priceFilter":{"tickSize":"0.10"},"lotSizeFilter":{"qtyStep":"0.001","minOrderQty":"0.001","minNotionalValue":"5"}}]}}"#,
            )
            .await;
            captured
        });

        let (_symbol, filters) = fetch_bybit_instrument_filters(
            &reqwest::Client::new(),
            &format!("http://{addr}"),
            "linear",
            "BTCUSDT",
        )
        .await
        .unwrap();
        assert_eq!(filters.min_notional, rust_decimal_macros::dec!(5));
        let captured = server.await.unwrap();
        assert_eq!(
            captured.request_line,
            "GET /v5/market/instruments-info?category=linear&symbol=BTCUSDT HTTP/1.1"
        );
    }
}
