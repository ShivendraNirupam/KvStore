use std::collections::BTreeMap;
use std::ops::RangeBounds;

use crate::{Engine, Result};

/// Keeps everything in memory. Fast, but all data is lost when the process exits.
#[derive(Debug, Default)]
pub struct MemoryEngine {
    data: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemoryEngine {
    pub fn new() -> Self {
        Self::default()
    }
}

impl Engine for MemoryEngine {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.data.get(key).cloned())
    }

    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()> {
        self.data.insert(key.to_vec(), value);
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.data.remove(key);
        Ok(())
    }

    fn scan<R: RangeBounds<Vec<u8>>>(
        &self,
        range: R,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .data
            .range(range)
            .take(limit)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_get_delete() -> Result<()> {
        let mut e = MemoryEngine::new();
        assert_eq!(e.get(b"a")?, None);

        e.set(b"a", b"1".to_vec())?;
        assert_eq!(e.get(b"a")?, Some(b"1".to_vec()));

        e.set(b"a", b"2".to_vec())?; // overwrite
        assert_eq!(e.get(b"a")?, Some(b"2".to_vec()));

        e.delete(b"a")?;
        assert_eq!(e.get(b"a")?, None);
        e.delete(b"missing")?; // not an error
        Ok(())
    }

    #[test]
    fn scan_returns_keys_in_order() -> Result<()> {
        let mut e = MemoryEngine::new();
        for k in [b"c", b"a", b"d", b"b"] {
            e.set(k, k.to_vec())?;
        }
        let keys: Vec<Vec<u8>> = e
            .scan(b"b".to_vec()..b"d".to_vec(), 10)?
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        assert_eq!(keys, vec![b"b".to_vec(), b"c".to_vec()]);
        Ok(())
    }
}
