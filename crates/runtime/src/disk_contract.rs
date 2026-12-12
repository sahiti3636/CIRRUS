//! The [`DiskStore`] contract as an executable suite that every
//! implementation must pass: `cirrus_cache::SimDisk` and
//! `cirrus_storage::LocalDisk`. Fault injection is `SimDisk`-only and tested
//! there; this suite is the behavior of a disk that isn't failing.
//!
//! Use [`disk_store_contract_tests!`](crate::disk_store_contract_tests) to
//! generate one `#[test]` per case.

use bytes::Bytes;

use crate::{DiskError, DiskStore};

/// Generates one `#[test]` per contract case.
///
/// - `make`: returns `S`, where `S` derefs to a fresh, empty `DiskStore`.
///   There is no skip path: a store that can't be made must fail.
/// - `block_on`: how to drive a future for this store.
#[macro_export]
macro_rules! disk_store_contract_tests {
    (make = $make:expr, block_on = $block_on:path $(,)?) => {
        $crate::disk_store_contract_tests!(@cases $make, $block_on;
            write_then_read_returns_the_bytes,
            write_replaces_the_whole_file,
            empty_files_are_files,
            missing_files_are_not_found,
            remove_deletes_and_is_idempotent,
            list_reports_every_file_with_its_size,
            large_files_roundtrip,
            names_are_independent,
        );
    };
    (@cases $make:expr, $block_on:path; $($case:ident),* $(,)?) => {
        $(
            #[test]
            fn $case() {
                let store = ($make)();
                $block_on($crate::disk_contract::$case(&*store));
            }
        )*
    };
}

fn b(s: &'static [u8]) -> Bytes {
    Bytes::from_static(s)
}

async fn names(d: &dyn DiskStore) -> Vec<(String, u64)> {
    let mut v = d.list().await.expect("list");
    v.sort();
    v
}

pub async fn write_then_read_returns_the_bytes(d: &dyn DiskStore) {
    d.write("a.blk", b(b"hello")).await.expect("write");
    assert_eq!(d.read("a.blk").await, Ok(b(b"hello")));
}

pub async fn write_replaces_the_whole_file(d: &dyn DiskStore) {
    d.write("a", b(b"a much longer first version"))
        .await
        .expect("write");
    d.write("a", b(b"short")).await.expect("overwrite");
    assert_eq!(
        d.read("a").await,
        Ok(b(b"short")),
        "no tail of the old content"
    );
    assert_eq!(names(d).await, vec![("a".to_owned(), 5)]);
}

pub async fn empty_files_are_files(d: &dyn DiskStore) {
    d.write("empty", Bytes::new()).await.expect("write");
    assert_eq!(d.read("empty").await, Ok(Bytes::new()));
    assert_eq!(names(d).await, vec![("empty".to_owned(), 0)]);
}

pub async fn missing_files_are_not_found(d: &dyn DiskStore) {
    assert_eq!(d.read("nope").await, Err(DiskError::NotFound));
    assert_eq!(names(d).await, vec![]);
}

pub async fn remove_deletes_and_is_idempotent(d: &dyn DiskStore) {
    d.write("x", b(b"1")).await.expect("write");
    d.remove("x").await.expect("remove");
    assert_eq!(d.read("x").await, Err(DiskError::NotFound));
    d.remove("x").await.expect("removing a missing file is Ok");
    d.remove("never-existed")
        .await
        .expect("removing a missing file is Ok");
    assert_eq!(names(d).await, vec![]);
}

pub async fn list_reports_every_file_with_its_size(d: &dyn DiskStore) {
    for (n, data) in [("c-3", &b"ccc"[..]), ("a-1", b"a"), ("b-2", b"bb")] {
        d.write(n, Bytes::copy_from_slice(data))
            .await
            .expect("write");
    }
    d.remove("b-2").await.expect("remove");
    assert_eq!(
        names(d).await,
        vec![("a-1".to_owned(), 1), ("c-3".to_owned(), 3)]
    );
}

pub async fn large_files_roundtrip(d: &dyn DiskStore) {
    let data: Bytes = (0..(1u32 << 20)).map(|i| (i * 7 % 251) as u8).collect();
    d.write("big", data.clone()).await.expect("write");
    assert_eq!(d.read("big").await, Ok(data));
}

pub async fn names_are_independent(d: &dyn DiskStore) {
    let full = "0123456789abcdef0123456789abcdef-0000000000001000.blk";
    d.write(full, b(b"one")).await.expect("write");
    d.write(
        "0123456789abcdef0123456789abcdef-0000000000002000.blk",
        b(b"two"),
    )
    .await
    .expect("write");
    assert_eq!(d.read(full).await, Ok(b(b"one")));
    d.remove(full).await.expect("remove");
    assert_eq!(names(d).await.len(), 1);
}
