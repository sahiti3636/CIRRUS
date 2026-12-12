use crate::{FormatError, varint};

/// Location of a block inside an SST: `[offset, offset + len)`. `len` includes
/// the block's checksum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct BlockHandle {
    pub offset: u64,
    pub len: u64,
}

impl BlockHandle {
    pub fn new(offset: u64, len: u64) -> Self {
        BlockHandle { offset, len }
    }

    /// `offset + len`, or `None` on overflow.
    pub fn end(&self) -> Option<u64> {
        self.offset.checked_add(self.len)
    }

    /// Varint encoding, used as the value of index-block entries.
    pub fn encode_varint(&self, buf: &mut Vec<u8>) {
        varint::put_u64(buf, self.offset);
        varint::put_u64(buf, self.len);
    }

    /// Decodes a varint-encoded handle that must span all of `input`.
    pub fn decode_varint(input: &[u8]) -> Result<Self, FormatError> {
        const WHAT: &str = "block handle";
        let (offset, n1) =
            varint::get_u64(input).ok_or(FormatError::corrupt(WHAT, "bad offset varint"))?;
        let rest = input.get(n1..).unwrap_or(&[]);
        let (len, n2) =
            varint::get_u64(rest).ok_or(FormatError::corrupt(WHAT, "bad length varint"))?;
        if n1 + n2 != input.len() {
            return Err(FormatError::corrupt(WHAT, "trailing bytes"));
        }
        Ok(BlockHandle { offset, len })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn varint_roundtrip(offset: u64, len: u64) {
            let h = BlockHandle::new(offset, len);
            let mut buf = Vec::new();
            h.encode_varint(&mut buf);
            prop_assert_eq!(BlockHandle::decode_varint(&buf), Ok(h));
            buf.push(0);
            prop_assert!(BlockHandle::decode_varint(&buf).is_err());
        }
    }
}
