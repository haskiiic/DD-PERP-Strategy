use perp_transport::{Transport, TransportError};
use thiserror::Error;

use crate::fast_depth::{
    decode_depth_update_simd, FastDepthUpdate, FrameArena, DEFAULT_DEPTH_CAPACITY,
};

pub struct FastDepthIngestor<T, const N: usize = DEFAULT_DEPTH_CAPACITY> {
    transport: T,
    arena: FrameArena,
}

impl<T, const N: usize> FastDepthIngestor<T, N> {
    pub fn new(transport: T, arena: FrameArena) -> Self {
        Self { transport, arena }
    }

    pub fn transport(&self) -> &T {
        &self.transport
    }
}

impl<T: Transport, const N: usize> FastDepthIngestor<T, N> {
    /// Receives one frame directly into the next preallocated arena slot and
    /// destructively parses it in-place. No intermediate Vec/String event is
    /// constructed on the hot path.
    pub async fn next_update(&mut self) -> Result<FastDepthUpdate<N>, FastIngestError> {
        let slot = self.arena.next_slot();
        let read = self.transport.recv(slot).await?;
        decode_depth_update_simd(&mut slot[..read]).map_err(FastIngestError::Decode)
    }
}

#[derive(Debug, Error)]
pub enum FastIngestError {
    #[error(transparent)]
    Transport(#[from] TransportError),
    #[error("depth decode error: {0}")]
    Decode(simd_json::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    struct MockTransport {
        frames: Mutex<VecDeque<Vec<u8>>>,
    }

    #[async_trait]
    impl Transport for MockTransport {
        async fn connect(&mut self) -> Result<(), TransportError> {
            Ok(())
        }

        async fn send(&mut self, bytes: &[u8]) -> Result<usize, TransportError> {
            Ok(bytes.len())
        }

        async fn recv(&mut self, buffer: &mut [u8]) -> Result<usize, TransportError> {
            let frame = self.frames.lock().unwrap().pop_front().unwrap();
            buffer[..frame.len()].copy_from_slice(&frame);
            Ok(frame.len())
        }
    }

    #[tokio::test]
    async fn ingestor_reads_directly_into_arena_and_decodes_fixed_depth() {
        let frame = br#"{"u":9,"b":[["100.1","1.0"]],"a":[["101.1","1.0"]]}"#.to_vec();
        let transport = MockTransport {
            frames: Mutex::new(VecDeque::from([frame])),
        };
        let mut ingestor = FastDepthIngestor::<_, 4>::new(transport, FrameArena::new(2, 1024));
        let update = ingestor.next_update().await.unwrap();
        assert_eq!(update.last_update_id, 9);
        assert_eq!(update.bids.len(), 1);
    }
}
