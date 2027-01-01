//! A log-structured merge (LSM) engine: a memtable backed by a WAL, plus SSTables.
//!
//! Writes go to the WAL and the memtable. When the memtable grows past a threshold it
//! is written out as a new SSTable and the WAL is emptied. Reads check the memtable
//! first, then the SSTables from newest to oldest; the first answer found wins.

use std::collections::BTreeMap;
use std::fs;
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};

use crate::memtable::{Entry, Memtable};
use crate::sstable::{self, Table};
use crate::wal::{Record, Recovery, SyncPolicy, Wal};
use crate::{Engine, Result};

/// Bloom filter size for new SSTables: about 1% false positives.
const BLOOM_BITS_PER_KEY: usize = 10;
/// Also flush once the WAL is this many times the memtable limit. Overwrites of the
/// same keys grow the WAL but not the memtable, so the memtable limit alone is not enough.
const WAL_LIMIT_FACTOR: u64 = 4;

pub struct LsmEngine {
    dir: PathBuf,
    wal: Wal,
    memtable: Memtable,
    /// Open SSTables, oldest first. Each is paired with its file number.
    tables: Vec<(u64, Table)>,
    next_table: u64,
    memtable_limit: usize,
}

impl LsmEngine {
    /// Opens (or creates) an engine in `dir`. The memtable becomes an SSTable once it
    /// holds about `memtable_limit` bytes.
    pub fn open(dir: &Path, sync: SyncPolicy, memtable_limit: usize) -> Result<(Self, Recovery)> {
        fs::create_dir_all(dir)?;

        // Taking the WAL's lock first means no other process can touch these files.
        let mut memtable = Memtable::default();
        let (wal, recovery) = Wal::open(&dir.join("wal.log"), sync, |record| {
            match record {
                Record::Set { key, value } => memtable.insert(key, Some(value.to_vec())),
                Record::Delete { key } => memtable.insert(key, None),
            }
            Ok(())
        })?;

        let mut numbers = Vec::new();
        for item in fs::read_dir(dir)? {
            let path = item?.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if name.ends_with(".tmp") {
                fs::remove_file(&path)?; // left over from a flush that crashed midway
            } else if let Some(n) = name
                .strip_suffix(".sst")
                .and_then(|n| n.parse::<u64>().ok())
            {
                numbers.push(n);
            }
        }
        numbers.sort_unstable();

        let mut tables = Vec::with_capacity(numbers.len());
        for &n in &numbers {
            tables.push((n, Table::open(&table_path(dir, n))?));
        }
        let next_table = numbers.last().map_or(1, |n| n + 1);

        let engine = Self {
            dir: dir.to_path_buf(),
            wal,
            memtable,
            tables,
            next_table,
            memtable_limit,
        };
        Ok((engine, recovery))
    }

    /// Number of SSTables on disk.
    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    /// Writes the memtable out as a new SSTable, then empties the memtable and the WAL.
    ///
    /// Crash safety, step by step:
    /// 1. Write `N.sst.tmp` and fsync it. A crash here leaves a `.tmp` file that the next
    ///    `open` deletes; the WAL still has every record.
    /// 2. Rename it to `N.sst` and fsync the directory. Rename is atomic: after a crash the
    ///    file is either fully there or not there at all.
    /// 3. Empty the WAL. A crash just before this replays records that are also in the new
    ///    table, which is harmless: replaying a write twice gives the same result.
    fn flush_memtable(&mut self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }
        let n = self.next_table;
        let final_path = table_path(&self.dir, n);
        let tmp_path = final_path.with_extension("sst.tmp");

        let entries = self
            .memtable
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_deref()));
        sstable::write(&tmp_path, entries, BLOOM_BITS_PER_KEY)?;
        fs::rename(&tmp_path, &final_path)?;
        fs::File::open(&self.dir)?.sync_all()?;

        self.wal.reset()?;
        self.tables.push((n, Table::open(&final_path)?));
        self.next_table += 1;
        self.memtable.clear();
        Ok(())
    }
}

fn table_path(dir: &Path, n: u64) -> PathBuf {
    dir.join(format!("{n:06}.sst"))
}

impl Engine for LsmEngine {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(entry) = self.memtable.get(key) {
            return Ok(entry.clone());
        }
        for (_, table) in self.tables.iter().rev() {
            if let Some(entry) = table.get(key)? {
                return Ok(entry); // the newest answer wins, even a tombstone
            }
        }
        Ok(None)
    }

    fn set(&mut self, key: &[u8], value: Vec<u8>) -> Result<()> {
        self.wal.append(Record::Set { key, value: &value })?;
        self.memtable.insert(key, Some(value));
        Ok(())
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.wal.append(Record::Delete { key })?;
        self.memtable.insert(key, None);
        Ok(())
    }

    fn scan<R: RangeBounds<Vec<u8>>>(&self, range: R) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();

        // Lay the sources on top of each other, oldest first, so newer entries replace
        // older ones. Simple, but it holds the whole range in memory (see Phase 3C).
        let mut merged: BTreeMap<Vec<u8>, Entry> = BTreeMap::new();
        for (_, table) in &self.tables {
            table.scan(&start, &end, |k, v| {
                merged.insert(k.to_vec(), v.map(<[u8]>::to_vec));
            })?;
        }
        for (k, v) in self.memtable.range((start, end)) {
            merged.insert(k.clone(), v.clone());
        }

        // Tombstones have done their job (hiding older values); drop them now.
        Ok(merged
            .into_iter()
            .filter_map(|(k, v)| Some((k, v?)))
            .collect())
    }

    /// Makes the batch durable, then turns the memtable into an SSTable if it is full
    /// (or if the WAL has grown too long).
    fn flush(&mut self) -> Result<()> {
        self.wal.flush()?;
        let wal_limit = self.memtable_limit as u64 * WAL_LIMIT_FACTOR;
        if self.memtable.size() >= self.memtable_limit || self.wal.size() >= wal_limit {
            self.flush_memtable()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(dir: &Path, limit: usize) -> LsmEngine {
        LsmEngine::open(dir, SyncPolicy::Never, limit).unwrap().0
    }

    fn key(i: u32) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    #[test]
    fn newer_values_and_deletes_hide_older_tables() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = open(dir.path(), 1); // limit 1 byte: every flush makes a table

        e.set(b"a", b"1".to_vec()).unwrap();
        e.set(b"b", b"1".to_vec()).unwrap();
        e.flush().unwrap();
        e.set(b"a", b"2".to_vec()).unwrap(); // overwrite in a newer table
        e.delete(b"b").unwrap(); // tombstone in a newer table
        e.flush().unwrap();
        assert_eq!(e.table_count(), 2);

        assert_eq!(e.get(b"a").unwrap(), Some(b"2".to_vec()));
        assert_eq!(e.get(b"b").unwrap(), None);
        let all = e.scan(..).unwrap();
        assert_eq!(all, vec![(b"a".to_vec(), b"2".to_vec())]);
    }

    #[test]
    fn everything_survives_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        {
            let mut e = open(dir.path(), 4096);
            for i in 0..2000 {
                e.set(&key(i), key(i)).unwrap();
                if i % 100 == 99 {
                    e.flush().unwrap(); // a batch boundary, like the store thread's
                }
            }
            for i in (0..2000).step_by(3) {
                e.delete(&key(i)).unwrap();
            }
            e.flush().unwrap();
            assert!(e.table_count() > 1);
        } // dropped without flushing the last memtable: those records are only in the WAL

        let e = open(dir.path(), 4096);
        for i in 0..2000 {
            let expected = (i % 3 != 0).then(|| key(i));
            assert_eq!(e.get(&key(i)).unwrap(), expected, "key {i}");
        }
        let scanned = e.scan(key(100)..key(200)).unwrap();
        assert_eq!(scanned.len(), (100..200).filter(|i| i % 3 != 0).count());
    }

    #[test]
    fn overwrites_flush_once_the_wal_is_too_long() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = open(dir.path(), 1024);
        // One key overwritten again and again: the memtable stays tiny, the WAL grows.
        for i in 0..1000u32 {
            e.set(b"k", i.to_le_bytes().to_vec()).unwrap();
            e.flush().unwrap();
        }
        assert!(
            e.table_count() >= 1,
            "the WAL limit should have forced a flush"
        );
        assert!(e.wal.size() < 4 * 1024);
        assert_eq!(e.get(b"k").unwrap(), Some(999u32.to_le_bytes().to_vec()));
    }

    #[test]
    fn removes_leftovers_from_a_crashed_flush() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("000007.sst.tmp"), b"half-written").unwrap();
        let e = open(dir.path(), 4096);
        assert!(!dir.path().join("000007.sst.tmp").exists());
        assert_eq!(e.table_count(), 0);
    }
}
