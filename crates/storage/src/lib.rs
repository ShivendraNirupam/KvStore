//! Storage engines for the key-value store.

pub mod bloom;
mod durable;
mod error;
mod lsm;
mod manifest;
mod memory;
mod memtable;
mod merge;
pub mod sstable;
pub mod wal;

pub use durable::DurableEngine;
pub use error::{Error, Result};
pub use lsm::LsmEngine;
pub use memory::MemoryEngine;
pub use wal::{Recovery, SyncPolicy};

use std::ops::RangeBounds;

/// A key-value storage engine.
pub trait Engine {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()>;
    fn delete(&mut self, key: &[u8]) -> Result<()>;
    /// The first `limit` pairs in `range`, in key order.
    fn scan<R: RangeBounds<Vec<u8>>>(
        &self,
        range: R,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}
