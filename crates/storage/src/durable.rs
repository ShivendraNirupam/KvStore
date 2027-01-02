//! An in-memory engine made durable by a write-ahead log.

use std::ops::RangeBounds;
use std::path::Path;

use crate::wal::{Record, Recovery, SyncPolicy, Wal};
use crate::{Engine, MemoryEngine, Result};

/// Writes go to the log first, then to memory. On open, the log is replayed into memory.
pub struct DurableEngine {
    wal: Wal,
    memory: MemoryEngine,
}

impl DurableEngine {
    pub fn open(path: &Path, sync: SyncPolicy) -> Result<(Self, Recovery)> {
        let mut memory = MemoryEngine::new();
        let (wal, recovery) = Wal::open(path, sync, |record| match record {
            Record::Set { key, value } => memory.set(key, value.to_vec()),
            Record::Delete { key } => memory.delete(key),
        })?;
        Ok((Self { wal, memory }, recovery))
    }
}

impl Engine for DurableEngine {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.memory.get(key)
    }

    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()> {
        self.wal.append(Record::Set { key, value: &value })?;
        self.memory.set(key, value)
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.wal.append(Record::Delete { key })?;
        self.memory.delete(key)
    }

    fn scan<R: RangeBounds<Vec<u8>>>(
        &self,
        range: R,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.memory.scan(range, limit)
    }

    fn flush(&mut self) -> Result<()> {
        self.wal.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");

        let (mut engine, _) = DurableEngine::open(&path, SyncPolicy::Always).unwrap();
        engine.set(b"a", b"1".to_vec()).unwrap();
        engine.set(b"b", b"2".to_vec()).unwrap();
        engine.delete(b"a").unwrap();
        drop(engine);

        let (engine, recovery) = DurableEngine::open(&path, SyncPolicy::Always).unwrap();
        assert_eq!(recovery.records, 3);
        assert_eq!(engine.get(b"a").unwrap(), None);
        assert_eq!(engine.get(b"b").unwrap(), Some(b"2".to_vec()));
    }
}
