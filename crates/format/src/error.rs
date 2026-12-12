use cirrus_runtime::ReadError;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FormatError {
    #[error("checksum mismatch in {what}: stored {expected:#010x}, computed {actual:#010x}")]
    Checksum {
        what: &'static str,
        expected: u32,
        actual: u32,
    },
    #[error("corrupt {what}: {detail}")]
    Corrupt {
        what: &'static str,
        detail: &'static str,
    },
    #[error("bad magic number {0:#018x}")]
    BadMagic(u64),
    #[error("unsupported format version {0}")]
    UnsupportedVersion(u32),
    /// Writer misuse: a key sorted before the previous key.
    #[error("keys added out of order")]
    OutOfOrder,
    /// Writer misuse: the same internal key was added twice in a row.
    #[error("duplicate internal key")]
    DuplicateKey,
    /// Writer misuse: two versions with the same user key and seq (different
    /// kinds). Seqs identify versions, so this has no defined winner.
    #[error("two versions of one user key share a seq")]
    DuplicateSeq,
    /// Writer misuse: an SST must contain at least one entry.
    #[error("cannot finish an empty SST")]
    EmptySst,
    #[error("{0} too large for the format")]
    TooLarge(&'static str),
    #[error(transparent)]
    Read(#[from] ReadError),
}

impl FormatError {
    pub(crate) const fn corrupt(what: &'static str, detail: &'static str) -> Self {
        FormatError::Corrupt { what, detail }
    }

    /// True if the error means the bytes are damaged (checksum, magic, structure),
    /// as opposed to an I/O error or caller misuse.
    pub fn is_corruption(&self) -> bool {
        matches!(
            self,
            FormatError::Checksum { .. }
                | FormatError::Corrupt { .. }
                | FormatError::BadMagic(_)
                | FormatError::UnsupportedVersion(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_damage_counts_as_corruption() {
        for e in [
            FormatError::Checksum {
                what: "x",
                expected: 1,
                actual: 2,
            },
            FormatError::corrupt("x", "y"),
            FormatError::BadMagic(0),
            FormatError::UnsupportedVersion(9),
        ] {
            assert!(e.is_corruption(), "{e:?}");
        }
        // I/O failures and caller misuse must never be reported as damage:
        // a transient S3 error must not make a reader drop a good SST.
        for e in [
            FormatError::Read(ReadError::Transient("503".into())),
            FormatError::Read(ReadError::NotFound),
            FormatError::OutOfOrder,
            FormatError::DuplicateKey,
            FormatError::DuplicateSeq,
            FormatError::EmptySst,
            FormatError::TooLarge("block"),
        ] {
            assert!(!e.is_corruption(), "{e:?}");
        }
    }
}
