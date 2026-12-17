use perp_core::InstrumentFilters;
use perp_execution::common_quantity_step;
use perp_market_data::fast_depth::parse_decimal_fast;
use rust_decimal::Decimal;
use serde_json::Value;

use crate::common::AdapterError;

pub async fn fetch_binance_instrument_filters(
    client: &reqwest::Client,
    rest_endpoint: &str,
    symbols: &[String],
) -> Result<Vec<(String, InstrumentFilters)>, AdapterError> {
    if symbols.is_empty() {
        return Ok(Vec::new());
    }
    let response: Value = client
        .get(format!(
            "{}/fapi/v1/exchangeInfo",
            rest_endpoint.trim_end_matches('/')
        ))
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    parse_binance_exchange_info(&response, symbols)
}

pub fn parse_binance_exchange_info(
    response: &Value,
    symbols: &[String],
) -> Result<Vec<(String, InstrumentFilters)>, AdapterError> {
    let response_symbols = response
        .get("symbols")
        .and_then(Value::as_array)
        .ok_or_else(|| AdapterError::Json("missing Binance exchangeInfo symbols".into()))?;
    let mut result = Vec::with_capacity(symbols.len());
    for symbol in symbols {
        let info = response_symbols
            .iter()
            .find(|value| value.get("symbol").and_then(Value::as_str) == Some(symbol.as_str()))
            .ok_or_else(|| {
                AdapterError::Json(format!("missing Binance instrument metadata for {symbol}"))
            })?;
        result.push((symbol.clone(), parse_binance_symbol_filters(info)?));
    }
    Ok(result)
}

fn parse_binance_symbol_filters(symbol: &Value) -> Result<InstrumentFilters, AdapterError> {
    let filters = symbol
        .get("filters")
        .and_then(Value::as_array)
        .ok_or_else(|| AdapterError::Json("missing Binance symbol filters".into()))?;

    let mut tick_size = None;
    let mut limit_step = None;
    let mut limit_min_qty = None;
    let mut market_step = None;
    let mut market_min_qty = None;
    let mut min_notional = Decimal::ZERO;

    for filter in filters {
        let filter_type = filter
            .get("filterType")
            .and_then(Value::as_str)
            .unwrap_or_default();
        match filter_type {
            "PRICE_FILTER" => {
                tick_size = Some(parse_filter_decimal(filter, "tickSize", filter_type)?);
            }
            "LOT_SIZE" => {
                limit_step = Some(parse_filter_decimal(filter, "stepSize", filter_type)?);
                limit_min_qty = Some(parse_filter_decimal(filter, "minQty", filter_type)?);
            }
            "MARKET_LOT_SIZE" => {
                market_step = Some(parse_filter_decimal(filter, "stepSize", filter_type)?);
                market_min_qty = Some(parse_filter_decimal(filter, "minQty", filter_type)?);
            }
            "MIN_NOTIONAL" => {
                if let Some(raw) = filter
                    .get("notional")
                    .or_else(|| filter.get("minNotional"))
                    .and_then(Value::as_str)
                {
                    min_notional = parse_decimal_fast(raw).map_err(|err| {
                        AdapterError::Json(format!("invalid Binance MIN_NOTIONAL decimal: {err}"))
                    })?;
                }
            }
            _ => {}
        }
    }

    let tick_size = tick_size
        .ok_or_else(|| AdapterError::Json("missing Binance PRICE_FILTER tickSize".into()))?;
    let step_size = match (limit_step, market_step) {
        (Some(limit), Some(market)) => common_quantity_step(limit, market).map_err(|err| {
            AdapterError::Json(format!(
                "cannot align Binance limit/market quantity steps: {err}"
            ))
        })?,
        (Some(limit), None) => limit,
        (None, Some(market)) => market,
        (None, None) => {
            return Err(AdapterError::Json(
                "missing Binance LOT_SIZE/MARKET_LOT_SIZE stepSize".into(),
            ))
        }
    };
    let min_qty = match (limit_min_qty, market_min_qty) {
        (Some(limit), Some(market)) => limit.max(market),
        (Some(limit), None) => limit,
        (None, Some(market)) => market,
        (None, None) => Decimal::ZERO,
    };

    let filters = InstrumentFilters {
        tick_size,
        step_size,
        min_qty,
        min_notional,
    };
    if !filters.valid() {
        return Err(AdapterError::Json(format!(
            "invalid non-positive Binance instrument filters: {filters:?}"
        )));
    }
    Ok(filters)
}

fn parse_filter_decimal(
    filter: &Value,
    key: &str,
    filter_type: &str,
) -> Result<Decimal, AdapterError> {
    let raw = filter
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| AdapterError::Json(format!("missing Binance {filter_type}.{key}")))?;
    parse_decimal_fast(raw).map_err(|err| {
        AdapterError::Json(format!(
            "invalid Binance {filter_type}.{key} decimal {raw:?}: {err}"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn official_shape(tick: &str, step: &str, min_qty: &str, notional: &str) -> Value {
        serde_json::json!({
            "symbols": [{
                "symbol": "BTCUSDT",
                "status": "TRADING",
                "filters": [
                    {"filterType":"PRICE_FILTER","minPrice":"556.80","maxPrice":"4529764","tickSize":tick},
                    {"filterType":"LOT_SIZE","minQty":min_qty,"maxQty":"1000","stepSize":step},
                    {"filterType":"MARKET_LOT_SIZE","minQty":min_qty,"maxQty":"120","stepSize":step},
                    {"filterType":"MIN_NOTIONAL","notional":notional}
                ]
            }]
        })
    }

    #[test]
    fn parses_binance_official_filter_shape() {
        let parsed = parse_binance_exchange_info(
            &official_shape("0.10", "0.001", "0.001", "50"),
            &["BTCUSDT".into()],
        )
        .unwrap();
        assert_eq!(parsed[0].1.tick_size, dec!(0.1));
        assert_eq!(parsed[0].1.step_size, dec!(0.001));
        assert_eq!(parsed[0].1.min_qty, dec!(0.001));
        assert_eq!(parsed[0].1.min_notional, dec!(50));
    }

    #[test]
    fn parses_scientific_notation_without_binary_float() {
        let parsed = parse_binance_exchange_info(
            &official_shape("1e-1", "1e-3", "1E-3", "5e1"),
            &["BTCUSDT".into()],
        )
        .unwrap();
        assert_eq!(parsed[0].1.tick_size, dec!(0.1));
        assert_eq!(parsed[0].1.step_size, dec!(0.001));
        assert_eq!(parsed[0].1.min_notional, dec!(50));
    }

    #[test]
    fn rejects_mantissa_overflow_instead_of_rounding() {
        let parsed = parse_binance_exchange_info(
            &official_shape("79228162514264337593543950336", "0.001", "0.001", "50"),
            &["BTCUSDT".into()],
        );
        assert!(parsed.is_err());
    }
    #[tokio::test]
    async fn fetch_binance_metadata_hits_exchange_info_endpoint_and_parses_response() {
        use crate::common::test_utils::{read_http_request, write_json_response};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let captured = read_http_request(&mut socket).await;
            write_json_response(
                &mut socket,
                r#"{"symbols":[{"symbol":"BTCUSDT","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.10"},{"filterType":"LOT_SIZE","minQty":"0.001","stepSize":"0.001"},{"filterType":"MARKET_LOT_SIZE","minQty":"0.001","stepSize":"0.001"},{"filterType":"MIN_NOTIONAL","notional":"50"}]}]}"#,
            )
            .await;
            captured
        });

        let parsed = fetch_binance_instrument_filters(
            &reqwest::Client::new(),
            &format!("http://{addr}"),
            &["BTCUSDT".into()],
        )
        .await
        .unwrap();
        assert_eq!(parsed[0].1.step_size, rust_decimal_macros::dec!(0.001));
        let captured = server.await.unwrap();
        assert_eq!(captured.request_line, "GET /fapi/v1/exchangeInfo HTTP/1.1");
    }
    #[tokio::test]
    #[ignore = "requires external Binance testnet network access"]
    async fn binance_testnet_exchange_info_returns_btcusdt_filters() {
        let parsed = fetch_binance_instrument_filters(
            &reqwest::Client::new(),
            "https://testnet.binancefuture.com",
            &["BTCUSDT".into()],
        )
        .await
        .unwrap();
        let filters = parsed[0].1;
        assert!(filters.tick_size > Decimal::ZERO);
        assert!(filters.step_size > Decimal::ZERO);
        assert!(filters.min_qty > Decimal::ZERO);
    }
}
