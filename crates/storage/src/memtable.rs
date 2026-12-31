//! The memtable: recent writes, sorted in memory, including deletions.

use std::collections::BTreeMap;
use std::ops::RangeBounds;

/// A value, or `None` for a tombstone (the key was deleted).
pub type Entry = Option<Vec<u8>>;

#[derive(Default)]
pub struct Memtable {
    map: BTreeMap<Vec<u8>, Entry>,
    /// Approximate memory used by keys and values, in bytes.
    size: usize,
}

impl Memtable {
    /// `None`: this memtable knows nothing about the key (look in older data).
    /// `Some(None)`: the key was deleted here. `Some(Some(v))`: its current value.
    pub fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.map.get(key)
    }

    pub fn insert(&mut self, key: &[u8], entry: Entry) {
        self.size += key.len() + entry.as_ref().map_or(0, Vec::len);
        if let Some(old) = self.map.insert(key.to_vec(), entry) {
            self.size -= key.len() + old.map_or(0, |v| v.len());
        }
    }

    pub fn range<R: RangeBounds<Vec<u8>>>(
        &self,
        range: R,
    ) -> impl Iterator<Item = (&Vec<u8>, &Entry)> {
        self.map.range(range)
    }

    /// Every entry in key order, tombstones included.
    pub fn iter(&self) -> impl Iterator<Item = (&Vec<u8>, &Entry)> {
        self.map.iter()
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn clear(&mut self) {
        self.map.clear();
        self.size = 0;
    }
}
