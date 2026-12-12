//! The object-store abstraction every durable byte in Cirrus goes through.
//!
//! The semantic contract (conditional writes, error outcomes, ETag and
//! LastModified rules) is specified in `docs/design.md` §3. Every
//! implementation must match it exactly; the protocols in the engine are only
//! as safe as this contract.
//!
//! - [`SimObjectStore`]: in-memory, deterministic, fault-injecting (M2a).
//! - [`LocalFs`]: a local directory with atomic conditional writes (dev).
//! - [`LocalDisk`]: the real-filesystem [`cirrus_runtime::DiskStore`] behind
//!   the block cache's disk tier (not an object store; it lives here because
//!   this crate holds the workspace's real-I/O exemptions, CLAUDE.md §5).
//! - [`S3Store`] (feature `s3`): S3 / MinIO via `aws-sdk-s3`, translating S3's
//!   raw behavior onto the contract (e.g. 416 on an empty-object tail read).

#[cfg(any(test, feature = "test-util"))]
pub mod contract;
mod error;
pub mod local_disk;
pub mod local_fs;
mod reader;
#[cfg(feature = "s3")]
pub mod s3;
pub mod sim_store;
mod store;

pub use error::StoreError;
pub use local_disk::LocalDisk;
pub use local_fs::LocalFs;
pub use reader::ObjectReader;
#[cfg(feature = "s3")]
pub use s3::{S3Config, S3Store};
pub use sim_store::{Fault, FaultConfig, Op, RequestStats, SimObjectStore, content_etag};
pub use store::{ETag, GetResult, ObjectMeta, ObjectStore, PutMode, PutResult, validate_key};
