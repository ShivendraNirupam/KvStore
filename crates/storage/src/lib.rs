//! Storage engines for the key-value store.

mod error;
mod memory;

use std::ops::RangeBounds;

pub use error::{Error, Result};
pub use memory::MemoryEngine;

/// A key-value storage engine. Keys and values are raw bytes.
pub trait Engine {
    /// Returns the value stored under `key`, or `None`.
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    /// Stores `value` under `key`, replacing any old value.
    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()>;

    /// Removes `key`. Removing a key that isn't there is not an error.
    fn delete(&mut self, key: &[u8]) -> Result<()>;

    /// Returns every pair whose key is in `range`, in key order.
    fn scan<R: RangeBounds<Vec<u8>>>(&self, range: R) -> Result<Vec<(Vec<u8>, Vec<u8>)>>;
}
