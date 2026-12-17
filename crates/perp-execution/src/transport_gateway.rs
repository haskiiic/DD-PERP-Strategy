use async_trait::async_trait;
use perp_core::{ExecutionReport, OrderRequest};
use perp_transport::Transport;
use tokio::sync::Mutex;

use crate::{ExecutionError, ExecutionGateway};

/// Venue-specific synchronous order codec. Implementations write into the
/// caller-owned transmit buffer and decode execution reports from borrowed
/// bytes, keeping allocation policy outside the protocol implementation.
pub trait OrderCodec: Send + Sync {
    fn encode_order(
        &self,
        request: &OrderRequest,
        output: &mut [u8],
    ) -> Result<usize, ExecutionError>;

    fn decode_report(&self, input: &[u8]) -> Result<ExecutionReport, ExecutionError>;
}

struct GatewayIo<T> {
    transport: T,
    tx_buffer: Vec<u8>,
    rx_buffer: Vec<u8>,
}

/// Generic execution gateway over the shared transport abstraction. Buffers
/// are allocated once at construction and reused for every order; venue
/// adapters only provide the codec and concrete WS/FIX/Binary transport.
pub struct TransportExecutionGateway<T, C> {
    io: Mutex<GatewayIo<T>>,
    codec: C,
}

impl<T, C> TransportExecutionGateway<T, C> {
    pub fn new(transport: T, codec: C, tx_buffer_len: usize, rx_buffer_len: usize) -> Self {
        Self {
            io: Mutex::new(GatewayIo {
                transport,
                tx_buffer: vec![0; tx_buffer_len],
                rx_buffer: vec![0; rx_buffer_len],
            }),
            codec,
        }
    }
}

#[async_trait]
impl<T, C> ExecutionGateway for TransportExecutionGateway<T, C>
where
    T: Transport,
    C: OrderCodec,
{
    async fn place_order(&self, request: OrderRequest) -> Result<ExecutionReport, ExecutionError> {
        let mut io = self.io.lock().await;
        let encoded_len = self
            .codec
            .encode_order(&request, &mut io.tx_buffer)
            .map_err(|err| ExecutionError::Gateway {
                venue: request.instrument.venue.to_string(),
                message: format!("order encode failed: {err}"),
            })?;

        {
            let GatewayIo {
                transport,
                tx_buffer,
                rx_buffer: _,
            } = &mut *io;
            transport
                .send(&tx_buffer[..encoded_len])
                .await
                .map_err(|err| ExecutionError::Gateway {
                    venue: request.instrument.venue.to_string(),
                    message: err.to_string(),
                })?;
        }

        let read = {
            let GatewayIo {
                transport,
                tx_buffer: _,
                rx_buffer,
            } = &mut *io;
            transport
                .recv(rx_buffer)
                .await
                .map_err(|err| ExecutionError::Gateway {
                    venue: request.instrument.venue.to_string(),
                    message: err.to_string(),
                })?
        };
        self.codec
            .decode_report(&io.rx_buffer[..read])
            .map_err(|err| ExecutionError::Gateway {
                venue: request.instrument.venue.to_string(),
                message: format!("execution report decode failed: {err}"),
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perp_core::{Instrument, OrderStatus, OrderType, Side, TimeInForce};
    use perp_transport::TransportError;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::collections::VecDeque;
    use std::sync::Mutex as StdMutex;

    struct LoopbackTransport {
        inbound: StdMutex<VecDeque<Vec<u8>>>,
        outbound: StdMutex<Vec<Vec<u8>>>,
    }

    #[async_trait]
    impl Transport for LoopbackTransport {
        async fn connect(&mut self) -> Result<(), TransportError> {
            Ok(())
        }

        async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
            self.outbound.lock().unwrap().push(bytes.to_vec());
            Ok(bytes.len())
        }

        async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
            let frame = self.inbound.lock().unwrap().pop_front().unwrap();
            buffer[..frame.len()].copy_from_slice(&frame);
            Ok(frame.len())
        }
    }

    struct OneByteCodec;

    impl OrderCodec for OneByteCodec {
        fn encode_order(
            &self,
            _request: &OrderRequest,
            output: &mut [u8],
        ) -> Result<usize, ExecutionError> {
            output[0] = 1;
            Ok(1)
        }

        fn decode_report(&self, input: &[u8]) -> Result<ExecutionReport, ExecutionError> {
            assert_eq!(input, &[1]);
            Ok(ExecutionReport {
                client_order_id: "test".into(),
                exchange_order_id: Some("ex-test".into()),
                instrument: Instrument::new("venue", "BTC-USDT-PERP"),
                side: Side::Buy,
                status: OrderStatus::Filled,
                ordered_quantity: dec!(1.0),
                filled_quantity: dec!(1.0),
                average_fill_price: Some(dec!(100.0)),
                total_fee: Decimal::ZERO,
                fills: vec![],
                reject_reason: None,
                exchange_timestamp_ms: 1,
                received_timestamp_ms: 1,
            })
        }
    }

    #[tokio::test]
    async fn transport_gateway_reuses_buffers_around_codec_and_transport() {
        let transport = LoopbackTransport {
            inbound: StdMutex::new(VecDeque::from([vec![1]])),
            outbound: StdMutex::new(Vec::new()),
        };
        let gateway = TransportExecutionGateway::new(transport, OneByteCodec, 64, 64);
        let request = OrderRequest {
            client_order_id: "test".into(),
            instrument: Instrument::new("venue", "BTC-USDT-PERP"),
            side: Side::Buy,
            order_type: OrderType::Limit,
            time_in_force: TimeInForce::ImmediateOrCancel,
            quantity: dec!(1.0),
            limit_price: Some(dec!(100.0)),
            reference_price: Some(dec!(100.0)),
            reduce_only: false,
            created_at_ms: 1,
        };

        let report = gateway.place_order(request).await.unwrap();
        assert_eq!(report.status, OrderStatus::Filled);
    }
}
