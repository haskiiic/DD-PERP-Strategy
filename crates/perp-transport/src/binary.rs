use thiserror::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SbeMessageHeader {
    pub block_length: u16,
    pub template_id: u16,
    pub schema_id: u16,
    pub version: u16,
}

impl SbeMessageHeader {
    pub const ENCODED_LENGTH: usize = 8;
}

#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum SbeError {
    #[error("buffer too short for SBE header: {0} bytes")]
    ShortBuffer(usize),
}

/// Decodes the standard 8-byte little-endian SBE message header without
/// copying. The returned payload slice borrows the caller's frame.
pub fn decode_sbe_header(frame: &[u8]) -> Result<(SbeMessageHeader, &[u8]), SbeError> {
    if frame.len() < SbeMessageHeader::ENCODED_LENGTH {
        return Err(SbeError::ShortBuffer(frame.len()));
    }
    let read_u16 = |offset: usize| u16::from_le_bytes([frame[offset], frame[offset + 1]]);
    let header = SbeMessageHeader {
        block_length: read_u16(0),
        template_id: read_u16(2),
        schema_id: read_u16(4),
        version: read_u16(6),
    };
    Ok((header, &frame[SbeMessageHeader::ENCODED_LENGTH..]))
}

/// Marker/skeleton for venue-specific binary protocols. Implementations should
/// decode directly from caller-owned byte slices into fixed-capacity structs;
/// schema-generated SBE decoders can be placed behind this boundary without
/// changing market-data or execution consumers.
#[derive(Clone, Copy, Debug, Default)]
pub struct BinaryTransport;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_sbe_header_without_copying_payload() {
        let frame = [10, 0, 42, 0, 7, 0, 3, 0, 1, 2, 3];
        let (header, payload) = decode_sbe_header(&frame).unwrap();
        assert_eq!(header.block_length, 10);
        assert_eq!(header.template_id, 42);
        assert_eq!(header.schema_id, 7);
        assert_eq!(header.version, 3);
        assert_eq!(payload, &[1, 2, 3]);
    }

    #[test]
    fn rejects_short_sbe_header() {
        assert_eq!(
            decode_sbe_header(&[1, 2]).unwrap_err(),
            SbeError::ShortBuffer(2)
        );
    }
}
