//! LEB128 unsigned varints (little-endian base-128), at most 10 bytes for a u64.

pub(crate) fn put_u64(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

/// Decodes a varint from the front of `input`, returning `(value, bytes_read)`.
/// Returns `None` if the input is truncated or the value overflows a u64.
pub(crate) fn get_u64(input: &[u8]) -> Option<(u64, usize)> {
    let mut result = 0u64;
    for (i, &byte) in input.iter().enumerate().take(10) {
        if i == 9 && byte > 1 {
            return None; // would overflow 64 bits
        }
        result |= u64::from(byte & 0x7f) << (7 * i);
        if byte & 0x80 == 0 {
            return Some((result, i + 1));
        }
    }
    None
}

/// Like [`get_u64`] but converts to `usize`.
pub(crate) fn get_usize(input: &[u8]) -> Option<(usize, usize)> {
    let (v, n) = get_u64(input)?;
    Some((usize::try_from(v).ok()?, n))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn roundtrip(v: u64, trailing in proptest::collection::vec(any::<u8>(), 0..4)) {
            let mut buf = Vec::new();
            put_u64(&mut buf, v);
            let n = buf.len();
            prop_assert!(n <= 10);
            buf.extend_from_slice(&trailing);
            prop_assert_eq!(get_u64(&buf), Some((v, n)));
        }

        #[test]
        fn arbitrary_input_never_panics(input in proptest::collection::vec(any::<u8>(), 0..16)) {
            if let Some((_, n)) = get_u64(&input) {
                prop_assert!(n >= 1 && n <= input.len());
            }
        }
    }

    #[test]
    fn rejects_overflow_and_truncation() {
        assert_eq!(get_u64(&[]), None);
        assert_eq!(get_u64(&[0x80]), None);
        let mut max = Vec::new();
        put_u64(&mut max, u64::MAX);
        assert_eq!(get_u64(&max), Some((u64::MAX, 10)));
        let mut over = vec![0xff; 9];
        over.push(0x02);
        assert_eq!(get_u64(&over), None);
    }
}
