use arrayvec::ArrayVec;
use perp_core::{LocalOrderBook, PriceLevel, Side};
use rust_decimal::Decimal;
use serde::de::{Error as DeError, IgnoredAny, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use std::fmt;
use std::str::FromStr;

/// Allocation-free fixed-point parser for the non-scientific decimal format
/// used by exchange price/quantity strings. Scientific notation falls back to
/// `Decimal::from_scientific`; values that cannot fit Decimal's 96-bit mantissa
/// or 28-digit scale are rejected rather than rounded silently.
pub fn parse_decimal_fast(value: &str) -> Result<Decimal, DecimalParseError> {
    let bytes = value.as_bytes();
    if bytes.is_empty() {
        return Err(DecimalParseError::Empty);
    }

    let mut index = 0usize;
    let negative = match bytes[0] {
        b'-' => {
            index = 1;
            true
        }
        b'+' => {
            index = 1;
            false
        }
        _ => false,
    };

    let mut mantissa = 0i128;
    let mut scale = 0u32;
    let mut digits = 0usize;
    let mut fractional = false;

    while index < bytes.len() {
        match bytes[index] {
            digit @ b'0'..=b'9' => {
                if fractional {
                    if scale == 28 {
                        return Err(DecimalParseError::ScaleTooLarge);
                    }
                    scale += 1;
                }
                mantissa = mantissa
                    .checked_mul(10)
                    .and_then(|value| value.checked_add(i128::from(digit - b'0')))
                    .ok_or(DecimalParseError::MantissaTooLarge)?;
                digits += 1;
            }
            b'.' if !fractional => {
                fractional = true;
            }
            b'e' | b'E' => {
                return Decimal::from_scientific(value).map_err(|_| DecimalParseError::Invalid);
            }
            _ => return Err(DecimalParseError::Invalid),
        }
        index += 1;
    }

    if digits == 0 {
        return Err(DecimalParseError::Invalid);
    }
    if negative {
        mantissa = -mantissa;
    }
    if scale > 28 {
        return Err(DecimalParseError::ScaleTooLarge);
    }
    Decimal::try_from_i128_with_scale(mantissa, scale)
        .map_err(|_| DecimalParseError::MantissaTooLarge)
}

#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum DecimalParseError {
    #[error("empty decimal")]
    Empty,
    #[error("invalid decimal")]
    Invalid,
    #[error("decimal mantissa exceeds Decimal range")]
    MantissaTooLarge,
    #[error("decimal scale exceeds 28 digits")]
    ScaleTooLarge,
}

pub const DEFAULT_DEPTH_CAPACITY: usize = 128;

/// Fixed-capacity normalized depth update. The parser never allocates a
/// String or Vec: decimal scalars are stack values and every side is backed by
/// an inline ArrayVec. Venue-specific symbol metadata is carried out-of-band
/// by the subscription owner instead of repeated in every frame.
#[derive(Clone, Debug, PartialEq)]
pub struct FastDepthUpdate<const N: usize = DEFAULT_DEPTH_CAPACITY> {
    pub first_update_id: Option<u64>,
    pub previous_update_id: Option<u64>,
    pub last_update_id: u64,
    pub event_time_ms: u64,
    pub bids: ArrayVec<PriceLevel, N>,
    pub asks: ArrayVec<PriceLevel, N>,
}

impl<const N: usize> Default for FastDepthUpdate<N> {
    fn default() -> Self {
        Self {
            first_update_id: None,
            previous_update_id: None,
            last_update_id: 0,
            event_time_ms: 0,
            bids: ArrayVec::new_const(),
            asks: ArrayVec::new_const(),
        }
    }
}

impl<const N: usize> FastDepthUpdate<N> {
    pub fn apply_to_book(&self, book: &mut LocalOrderBook) {
        for level in &self.bids {
            book.apply_delta(
                Side::Sell,
                *level,
                Some(self.last_update_id),
                Some(self.event_time_ms),
            );
        }
        for level in &self.asks {
            book.apply_delta(
                Side::Buy,
                *level,
                Some(self.last_update_id),
                Some(self.event_time_ms),
            );
        }
    }
}

pub fn decode_depth_update_simd<const N: usize>(
    input: &mut [u8],
) -> Result<FastDepthUpdate<N>, simd_json::Error> {
    simd_json::serde::from_slice(input)
}

impl<'de, const N: usize> Deserialize<'de> for FastDepthUpdate<N> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_map(FastDepthVisitor::<N> { _private: () })
    }
}

struct FastDepthVisitor<const N: usize> {
    _private: (),
}

impl<'de, const N: usize> Visitor<'de> for FastDepthVisitor<N> {
    type Value = FastDepthUpdate<N>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a fixed-capacity orderbook depth update object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: serde::de::MapAccess<'de>,
    {
        let mut first_update_id = None;
        let mut previous_update_id = None;
        let mut last_update_id = None;
        let mut event_time_ms = None;
        let mut bids = None;
        let mut asks = None;

        while let Some(key) = map.next_key::<&str>()? {
            match key {
                "U" | "first_update_id" | "firstUpdateId" => {
                    first_update_id = Some(map.next_value::<U64Value>()?.0);
                }
                "pu" | "previous_update_id" | "previousUpdateId" => {
                    previous_update_id = Some(map.next_value::<U64Value>()?.0);
                }
                "u" | "last_update_id" | "lastUpdateId" | "final_update_id" | "finalUpdateId" => {
                    last_update_id = Some(map.next_value::<U64Value>()?.0);
                }
                "E" | "T" | "event_time_ms" | "eventTime" | "transactionTime" => {
                    event_time_ms = Some(map.next_value::<U64Value>()?.0);
                }
                "b" | "bids" => {
                    bids = Some(map.next_value::<Levels<N>>()?.0);
                }
                "a" | "asks" => {
                    asks = Some(map.next_value::<Levels<N>>()?.0);
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }

        Ok(FastDepthUpdate {
            first_update_id,
            previous_update_id,
            last_update_id: last_update_id
                .ok_or_else(|| A::Error::missing_field("u/last_update_id"))?,
            event_time_ms: event_time_ms.unwrap_or_default(),
            bids: bids.unwrap_or_default(),
            asks: asks.unwrap_or_default(),
        })
    }
}

pub struct Levels<const N: usize>(pub ArrayVec<PriceLevel, N>);

impl<const N: usize> Default for Levels<N> {
    fn default() -> Self {
        Self(ArrayVec::new_const())
    }
}

impl<'de, const N: usize> Deserialize<'de> for Levels<N> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_seq(LevelsVisitor::<N> { _private: () })
    }
}

struct LevelsVisitor<const N: usize> {
    _private: (),
}

impl<'de, const N: usize> Visitor<'de> for LevelsVisitor<N> {
    type Value = Levels<N>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an array of [price, quantity] levels")
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let mut levels = ArrayVec::new_const();
        while let Some(level) = seq.next_element::<WirePriceLevel>()? {
            levels
                .try_push(PriceLevel::new(level.price, level.quantity))
                .map_err(|_| A::Error::custom(format!("depth capacity {N} exceeded")))?;
        }
        Ok(Levels(levels))
    }
}

#[derive(Clone, Copy)]
struct WirePriceLevel {
    price: Decimal,
    quantity: Decimal,
}

/// REST depth snapshots are cold-path initialization data. Unlike hot websocket
/// deltas, they may legitimately contain 500/1000 levels, so owned vectors are
/// deliberate here and never appear in the per-frame hot update type.
#[derive(Clone, Debug, PartialEq)]
pub struct DepthSnapshot {
    pub last_update_id: u64,
    pub event_time_ms: u64,
    pub bids: Vec<PriceLevel>,
    pub asks: Vec<PriceLevel>,
}

#[derive(Deserialize)]
struct WireDepthSnapshot {
    #[serde(rename = "lastUpdateId")]
    last_update_id: u64,
    #[serde(rename = "E", default)]
    event_time_ms: u64,
    bids: Vec<WirePriceLevel>,
    asks: Vec<WirePriceLevel>,
}

pub fn decode_depth_snapshot_simd(input: &mut [u8]) -> Result<DepthSnapshot, simd_json::Error> {
    let wire: WireDepthSnapshot = simd_json::serde::from_slice(input)?;
    Ok(DepthSnapshot {
        last_update_id: wire.last_update_id,
        event_time_ms: wire.event_time_ms,
        bids: wire
            .bids
            .into_iter()
            .map(|level| PriceLevel::new(level.price, level.quantity))
            .collect(),
        asks: wire
            .asks
            .into_iter()
            .map(|level| PriceLevel::new(level.price, level.quantity))
            .collect(),
    })
}

impl<'de> Deserialize<'de> for WirePriceLevel {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_seq(WirePriceLevelVisitor)
    }
}

struct WirePriceLevelVisitor;

impl<'de> Visitor<'de> for WirePriceLevelVisitor {
    type Value = WirePriceLevel;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a [price, quantity] pair")
    }

    fn visit_seq<A>(self, mut seq: A) -> Result<Self::Value, A::Error>
    where
        A: SeqAccess<'de>,
    {
        let price = seq
            .next_element::<DecimalValue>()?
            .ok_or_else(|| A::Error::invalid_length(0, &self))?
            .0;
        let quantity = seq
            .next_element::<DecimalValue>()?
            .ok_or_else(|| A::Error::invalid_length(1, &self))?
            .0;
        Ok(WirePriceLevel { price, quantity })
    }
}

pub struct DecimalValue(pub Decimal);

impl<'de> Deserialize<'de> for DecimalValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(DecimalVisitor)
    }
}

struct DecimalVisitor;

impl<'de> Visitor<'de> for DecimalVisitor {
    type Value = DecimalValue;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a decimal string or JSON number")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        parse_decimal_fast(value)
            .map(DecimalValue)
            .map_err(|_| E::custom(format!("invalid decimal {value}")))
    }

    fn visit_borrowed_str<E>(self, value: &'de str) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        self.visit_str(value)
    }

    fn visit_string<E>(self, value: String) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        self.visit_str(&value)
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        Ok(DecimalValue(Decimal::from(value)))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        Ok(DecimalValue(Decimal::from(value)))
    }

    fn visit_f64<E>(self, value: f64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        if !value.is_finite() {
            return Err(E::custom("non-finite decimal"));
        }
        let mut buffer = ryu::Buffer::new();
        let formatted = buffer.format_finite(value);
        Decimal::from_str(formatted)
            .map(DecimalValue)
            .map_err(|_| E::custom(format!("invalid decimal {formatted}")))
    }
}

pub struct U64Value(pub u64);

impl<'de> Deserialize<'de> for U64Value {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(U64Visitor)
    }
}

struct U64Visitor;

impl<'de> Visitor<'de> for U64Visitor {
    type Value = U64Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("an unsigned integer or integer string")
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        Ok(U64Value(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        u64::try_from(value)
            .map(U64Value)
            .map_err(|_| E::custom("negative integer cannot become u64"))
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: DeError,
    {
        value
            .parse::<u64>()
            .map(U64Value)
            .map_err(|_| E::custom(format!("invalid u64 {value}")))
    }
}

/// Preallocated byte-frame ring. Allocation happens once at startup; every
/// `copy_frame` call reuses an aligned slot and returns only the populated
/// prefix, ready for destructive simd-json parsing.
pub struct FrameArena {
    storage: Vec<u8>,
    frame_len: usize,
    cursor: usize,
}

impl FrameArena {
    pub fn new(frame_count: usize, frame_len: usize) -> Self {
        Self {
            storage: vec![0; frame_count * frame_len],
            frame_len,
            cursor: 0,
        }
    }

    pub fn next_slot(&mut self) -> &mut [u8] {
        if self.cursor + self.frame_len > self.storage.len() {
            self.cursor = 0;
        }
        let start = self.cursor;
        self.cursor += self.frame_len;
        &mut self.storage[start..start + self.frame_len]
    }

    pub fn copy_frame(&mut self, bytes: &[u8]) -> Result<&mut [u8], FrameArenaError> {
        if bytes.len() > self.frame_len {
            return Err(FrameArenaError::FrameTooLarge {
                len: bytes.len(),
                frame_len: self.frame_len,
            });
        }
        let slot = self.next_slot();
        slot[..bytes.len()].copy_from_slice(bytes);
        Ok(&mut slot[..bytes.len()])
    }

    pub fn allocated_len(&self) -> usize {
        self.storage.len()
    }
}

#[derive(Clone, Debug, thiserror::Error, PartialEq, Eq)]
pub enum FrameArenaError {
    #[error("frame len {len} exceeds arena slot len {frame_len}")]
    FrameTooLarge { len: usize, frame_len: usize },
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    const SAMPLE: &str = r#"{
        "e":"depthUpdate","E":1734567890123,"s":"BTCUSDT",
        "U":1001,"u":1004,
        "b":[["70123.45000000","1.25000000"],["70123.44000000","0.50000000"]],
        "a":[["70124.00000000","2.00000000"],["70124.10000000","0"]],
        "ignored":{"nested":[1,2,3]}
    }"#;

    #[test]
    fn simd_depth_decoder_uses_fixed_capacity_levels() {
        let mut bytes = SAMPLE.as_bytes().to_vec();
        let update = decode_depth_update_simd::<8>(&mut bytes).unwrap();
        assert_eq!(update.first_update_id, Some(1001));
        assert_eq!(update.last_update_id, 1004);
        assert_eq!(update.event_time_ms, 1_734_567_890_123);
        assert_eq!(update.bids.len(), 2);
        assert_eq!(update.asks.len(), 2);
        assert_eq!(update.bids[0].price, dec!(70123.45));
        assert_eq!(update.bids[0].quantity, dec!(1.25));
    }

    #[test]
    fn simd_depth_decoder_accepts_numeric_price_and_quantity_without_heap_conversion() {
        let mut bytes = br#"{"u":2,"b":[[100.5,1.25]],"a":[]}"#.to_vec();
        let update = decode_depth_update_simd::<1>(&mut bytes).unwrap();
        assert_eq!(update.bids[0].price, dec!(100.5));
        assert_eq!(update.bids[0].quantity, dec!(1.25));
    }

    #[test]
    fn depth_capacity_overflow_is_an_error_not_a_silent_truncation() {
        let mut bytes = SAMPLE.as_bytes().to_vec();
        let err = decode_depth_update_simd::<1>(&mut bytes).unwrap_err();
        assert!(err.to_string().contains("capacity"));
    }

    #[test]
    fn fast_update_applies_directly_to_local_order_book() {
        let mut bytes = SAMPLE.as_bytes().to_vec();
        let update = decode_depth_update_simd::<8>(&mut bytes).unwrap();
        let mut book = LocalOrderBook::new();
        update.apply_to_book(&mut book);
        assert_eq!(book.best_bid().unwrap().price, dec!(70123.45));
        assert_eq!(book.best_ask().unwrap().price, dec!(70124.0));
    }

    #[test]
    fn fast_decimal_parser_preserves_fixed_point_precision() {
        assert_eq!(
            parse_decimal_fast("70123.45000000").unwrap(),
            dec!(70123.45)
        );
        assert_eq!(
            parse_decimal_fast("-0.00000001").unwrap(),
            dec!(-0.00000001)
        );
        assert_eq!(parse_decimal_fast("1e3").unwrap(), dec!(1000));
        assert_eq!(parse_decimal_fast("1E-3").unwrap(), dec!(0.001));
        assert_eq!(
            parse_decimal_fast("79228162514264337593543950335").unwrap(),
            Decimal::MAX
        );
        assert_eq!(
            parse_decimal_fast("79228162514264337593543950336"),
            Err(DecimalParseError::MantissaTooLarge)
        );
        assert!(parse_decimal_fast("7.9228162514264337593543950336e28").is_err());
        assert!(parse_decimal_fast("1e-29").is_err());
        assert!(parse_decimal_fast("").is_err());
        assert!(parse_decimal_fast("1.2.3").is_err());
    }

    #[test]
    fn frame_arena_reuses_preallocated_slots() {
        let mut arena = FrameArena::new(2, 1024);
        assert_eq!(arena.allocated_len(), 2048);
        let first = arena.copy_frame(b"first").unwrap() as *mut [u8];
        let second = arena.copy_frame(b"second").unwrap() as *mut [u8];
        assert_ne!(first, second);
        let third = arena.copy_frame(b"third").unwrap() as *mut [u8];
        assert_eq!(first, third);
    }
}
