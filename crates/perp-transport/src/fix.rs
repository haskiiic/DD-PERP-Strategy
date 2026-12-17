use arrayvec::ArrayVec;
use thiserror::Error;

pub const SOH: u8 = 0x01;
pub const FIX_TRAILER_LEN: usize = 7; // "10=ddd<SOH>"

/// Returns the exclusive end offset of the first complete FIX tag-value frame
/// in `buffer`. FIX fields are variable-length, so the parser scans for the
/// checksum trailer instead of allocating tag/value strings.
pub fn scan_fix_message(buffer: &[u8]) -> Option<usize> {
    buffer
        .windows(FIX_TRAILER_LEN)
        .enumerate()
        .find_map(|(index, window)| {
            if window[0] == b'1'
                && window[1] == b'0'
                && window[2] == b'='
                && window[3].is_ascii_digit()
                && window[4].is_ascii_digit()
                && window[5].is_ascii_digit()
                && window[6] == SOH
            {
                Some(index + FIX_TRAILER_LEN)
            } else {
                None
            }
        })
}

/// Validates the standard FIX checksum over one complete frame. The input must
/// contain exactly one frame ending with `10=ddd<SOH>`.
pub fn validate_fix_checksum(frame: &[u8]) -> bool {
    if frame.len() < FIX_TRAILER_LEN || scan_fix_message(frame) != Some(frame.len()) {
        return false;
    }
    let checksum_start = frame.len() - FIX_TRAILER_LEN;
    let expected = frame[checksum_start + 3..checksum_start + 6]
        .iter()
        .fold(0u16, |acc, byte| acc * 10 + u16::from(byte - b'0'));
    let actual = frame[..checksum_start]
        .iter()
        .fold(0u16, |acc, byte| (acc + u16::from(*byte)) % 256);
    actual == expected
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum FixDecodeError {
    #[error("FIX decoder capacity exceeded")]
    CapacityExceeded,
}

/// Bounded streaming decoder for TCP fragmentation. The backing ArrayVec is
/// fixed-capacity and never spills to the heap; a venue adapter can reuse one
/// decoder per connection.
pub struct FixStreamDecoder<const CAP: usize = 8192> {
    buffer: ArrayVec<u8, CAP>,
}

impl<const CAP: usize> Default for FixStreamDecoder<CAP> {
    fn default() -> Self {
        Self {
            buffer: ArrayVec::new_const(),
        }
    }
}

impl<const CAP: usize> FixStreamDecoder<CAP> {
    pub fn push_bytes(&mut self, bytes: &[u8]) -> Result<(), FixDecodeError> {
        if self.buffer.len() + bytes.len() > CAP {
            return Err(FixDecodeError::CapacityExceeded);
        }
        self.buffer.extend(bytes.iter().copied());
        Ok(())
    }

    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }

    pub fn next_message(&mut self) -> Option<ArrayVec<u8, CAP>> {
        let end = scan_fix_message(&self.buffer)?;
        let mut frame = ArrayVec::new_const();
        frame.extend(self.buffer[..end].iter().copied());

        let remaining = self.buffer.len() - end;
        self.buffer.copy_within(end.., 0);
        self.buffer.truncate(remaining);
        Some(frame)
    }
}

/// Skeleton boundary for a venue/native FIX order or market-data session.
/// Authentication, sequence reset and TLS termination are venue-specific and
/// intentionally sit outside the parser.
#[derive(Clone, Copy, Debug, Default)]
pub struct FixTransport;

#[cfg(test)]
mod tests {
    use super::*;

    fn fix_frame(body: &str) -> Vec<u8> {
        let mut bytes = body.replace('|', "\x01").into_bytes();
        let checksum = bytes
            .iter()
            .fold(0u16, |acc, byte| (acc + u16::from(*byte)) % 256);
        bytes.extend_from_slice(format!("10={:03}", checksum).as_bytes());
        bytes.push(SOH);
        bytes
    }

    #[test]
    fn scans_and_validates_complete_fix_frame() {
        let frame = fix_frame("8=FIX.4.4|35=D|49=SENDER|56=TARGET|");
        assert_eq!(scan_fix_message(&frame), Some(frame.len()));
        assert!(validate_fix_checksum(&frame));
    }

    #[test]
    fn streaming_decoder_handles_tcp_fragmentation_without_heap_spill() {
        let frame = fix_frame("8=FIX.4.4|35=A|");
        let split = frame.len() / 2;
        let mut decoder = FixStreamDecoder::<1024>::default();
        decoder.push_bytes(&frame[..split]).unwrap();
        assert!(decoder.next_message().is_none());
        decoder.push_bytes(&frame[split..]).unwrap();
        let decoded = decoder.next_message().unwrap();
        assert_eq!(decoded.as_slice(), frame.as_slice());
        assert_eq!(decoder.buffered_len(), 0);
    }
}
