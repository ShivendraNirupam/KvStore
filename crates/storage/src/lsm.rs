//! A log-structured merge (LSM) engine: a memtable backed by a WAL, plus SSTables.
//!
//! Writes go to the WAL and the memtable. When the memtable grows past a threshold it
//! is written out as a new SSTable and the WAL is emptied. Reads check the memtable
//! first, then the SSTables from newest to oldest; the first answer found wins.
//!
//! Compaction merges SSTables of similar size into one, dropping values that have been
//! overwritten. The manifest records which SSTables are live.

use std::fs;
use std::ops::{Bound, RangeBounds};
use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::manifest;
use crate::memtable::Memtable;
use crate::merge::{MergeIter, Source};
use crate::sstable::{self, Table, TableWriter};
use crate::wal::{Record, Recovery, SyncPolicy, Wal};
use crate::{Engine, Result};

/// Bloom filter size for new SSTables: about 1% false positives.
const BLOOM_BITS_PER_KEY: usize = 10;
/// Also flush once the WAL is this many times the memtable limit. Overwrites of the
/// same keys grow the WAL but not the memtable, so the memtable limit alone is not enough.
const WAL_LIMIT_FACTOR: u64 = 4;
/// Compact once this many neighbouring tables have similar sizes.
const COMPACT_MIN_TABLES: usize = 4;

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

        // Table files on disk, and leftovers from a write that crashed midway.
        let mut on_disk = Vec::new();
        for item in fs::read_dir(dir)? {
            let path = item?.path();
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default();
            if name.ends_with(".tmp") {
                fs::remove_file(&path)?;
            } else if let Some(n) = name.strip_suffix(".sst").and_then(|n| n.parse().ok()) {
                on_disk.push(n);
            }
        }
        on_disk.sort_unstable();
        let next_table = on_disk.last().map_or(1, |n: &u64| n + 1);

        let live = match manifest::load(dir)? {
            Some(live) => live,
            None => {
                // A new directory, or one from before manifests: every table is live.
                manifest::save(dir, &on_disk)?;
                on_disk.clone()
            }
        };
        // Tables the manifest does not list: a crash came before they went live, or after
        // they were replaced but before they were deleted.
        for n in on_disk.iter().filter(|n| !live.contains(n)) {
            fs::remove_file(table_path(dir, *n))?;
        }

        let mut tables = Vec::with_capacity(live.len());
        for n in live {
            tables.push((n, Table::open(&table_path(dir, n))?));
        }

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

    /// Number of live SSTables.
    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    /// Writes the memtable out as a new SSTable, then empties the memtable and the WAL.
    ///
    /// The table goes live when the manifest is saved. A crash before that leaves a file
    /// the next `open` deletes, and the WAL still has every record. A crash after it, but
    /// before the WAL is emptied, replays records that are also in the new table, which is
    /// harmless: replaying a write twice gives the same result.
    fn flush_memtable(&mut self) -> Result<()> {
        if self.memtable.is_empty() {
            return Ok(());
        }
        let n = self.next_table;
        self.next_table += 1; // never reuse a number, even if this attempt fails
        let entries = self
            .memtable
            .iter()
            .map(|(k, v)| (k.as_slice(), v.as_deref()));
        sstable::write(&self.tmp_path(n), entries, BLOOM_BITS_PER_KEY)?;
        let table = self.install(n)?;

        let mut live = self.live();
        live.push(n);
        manifest::save(&self.dir, &live)?;
        self.tables.push((n, table));
        self.memtable.clear();
        self.wal.reset()
    }

    /// Merges the newest tables into one if enough of them have similar sizes.
    fn maybe_compact(&mut self) -> Result<()> {
        let sizes: Vec<u64> = self.tables.iter().map(|(_, t)| t.size()).collect();
        match pick_compaction(&sizes) {
            Some(first) => self.compact(first),
            None => Ok(()),
        }
    }

    /// Merges the tables from index `first` up to the newest into a single table.
    fn compact(&mut self, first: usize) -> Result<()> {
        let started = Instant::now();
        let inputs = &self.tables[first..];
        let input_bytes: u64 = inputs.iter().map(|(_, t)| t.size()).sum();
        // A tombstone must stay while an older table might still hold its key.
        let drop_tombstones = first == 0;

        let n = self.next_table;
        self.next_table += 1;
        let mut writer = TableWriter::create(&self.tmp_path(n))?;
        let sources = inputs
            .iter()
            .rev() // newest first
            .map(|(_, t)| Box::new(t.iter(Bound::Unbounded, Bound::Unbounded)) as Source)
            .collect();
        for item in MergeIter::new(sources)? {
            let (key, entry) = item?;
            if entry.is_none() && drop_tombstones {
                continue;
            }
            writer.add(&key, entry.as_deref())?;
        }

        // If everything was deleted, there is nothing left to store.
        let merged = if writer.entries() == 0 {
            drop(writer);
            fs::remove_file(self.tmp_path(n))?;
            None
        } else {
            writer.finish(BLOOM_BITS_PER_KEY)?;
            Some((n, self.install(n)?))
        };

        // The switch: saving the manifest replaces all the inputs in one atomic step.
        let mut live = self.live();
        live.truncate(first);
        live.extend(merged.as_ref().map(|(n, _)| n));
        manifest::save(&self.dir, &live)?;

        let output_bytes = merged.as_ref().map_or(0, |(_, t)| t.size());
        let old = self.tables.split_off(first);
        self.tables.extend(merged);
        for (n, _) in &old {
            // Failing to delete only wastes space: the next `open` tries again.
            let _ = fs::remove_file(table_path(&self.dir, *n));
        }
        tracing::info!(
            tables = old.len(),
            input_bytes,
            output_bytes,
            millis = started.elapsed().as_millis() as u64,
            "compacted"
        );
        Ok(())
    }

    /// Gives a finished temporary table its real name, durably, and opens it.
    fn install(&self, n: u64) -> Result<Table> {
        let path = table_path(&self.dir, n);
        fs::rename(self.tmp_path(n), &path)?;
        fs::File::open(&self.dir)?.sync_all()?;
        Table::open(&path)
    }

    /// The numbers of the live tables, oldest first.
    fn live(&self) -> Vec<u64> {
        self.tables.iter().map(|(n, _)| *n).collect()
    }

    fn tmp_path(&self, n: u64) -> PathBuf {
        self.dir.join(format!("{n:06}.sst.tmp"))
    }
}

fn table_path(dir: &Path, n: u64) -> PathBuf {
    dir.join(format!("{n:06}.sst"))
}

/// Decides what to compact, given the table sizes (oldest first). Starting from the newest
/// table, it takes in each older one that is at most twice the size of everything taken so
/// far. Returns the index of the oldest table taken, if there are enough to be worth it.
fn pick_compaction(sizes: &[u64]) -> Option<usize> {
    let mut first = sizes.len();
    let mut total = 0;
    while first > 0 && (total == 0 || sizes[first - 1] <= 2 * total) {
        first -= 1;
        total += sizes[first];
    }
    (sizes.len() - first >= COMPACT_MIN_TABLES).then_some(first)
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

    fn scan<R: RangeBounds<Vec<u8>>>(
        &self,
        range: R,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let start = range.start_bound().cloned();
        let end = range.end_bound().cloned();

        // Newest first: the memtable, then the tables from newest to oldest.
        let recent = self
            .memtable
            .range((start.clone(), end.clone()))
            .map(|(k, v)| Ok((k.clone(), v.clone())));
        let mut sources: Vec<Source> = vec![Box::new(recent)];
        for (_, table) in self.tables.iter().rev() {
            sources.push(Box::new(table.iter(start.clone(), end.clone())));
        }

        MergeIter::new(sources)?
            .filter_map(|item| match item {
                Ok((key, Some(value))) => Some(Ok((key, value))),
                Ok((_, None)) => None, // deleted
                Err(e) => Some(Err(e)),
            })
            .take(limit)
            .collect()
    }

    /// Makes the batch durable, then turns the memtable into an SSTable if it is full
    /// (or if the WAL has grown too long), and compacts if that left enough tables.
    fn flush(&mut self) -> Result<()> {
        self.wal.flush()?;
        let wal_limit = self.memtable_limit as u64 * WAL_LIMIT_FACTOR;
        if self.memtable.size() >= self.memtable_limit || self.wal.size() >= wal_limit {
            self.flush_memtable()?;
            self.maybe_compact()?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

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
        let all = e.scan(.., 10).unwrap();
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
            assert!(e.table_count() >= 1);
        } // dropped without flushing the last memtable: those records are only in the WAL

        let e = open(dir.path(), 4096);
        for i in 0..2000 {
            let expected = (i % 3 != 0).then(|| key(i));
            assert_eq!(e.get(&key(i)).unwrap(), expected, "key {i}");
        }
        let scanned = e.scan(key(100)..key(200), usize::MAX).unwrap();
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

    fn sst_files(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .unwrap()
            .map(|item| item.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == "sst"))
            .collect()
    }

    #[test]
    fn picks_runs_of_similar_tables() {
        assert_eq!(pick_compaction(&[]), None);
        assert_eq!(pick_compaction(&[10, 10, 10]), None); // too few
        assert_eq!(pick_compaction(&[10, 10, 10, 10]), Some(0));
        assert_eq!(pick_compaction(&[1000, 10, 10, 10, 10]), Some(1)); // leave the big one
        assert_eq!(pick_compaction(&[40, 10, 10, 10]), Some(0)); // 40 <= 2 x 30
    }

    #[test]
    fn compaction_keeps_one_version_and_drops_tombstones() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = open(dir.path(), 1);
        for round in 0..4u8 {
            for i in 0..100 {
                e.set(&key(i), vec![round; 20]).unwrap();
            }
            if round == 3 {
                e.delete(&key(5)).unwrap();
            }
            e.flush().unwrap(); // the 4th table triggers a compaction
        }
        assert_eq!(e.table_count(), 1);
        assert_eq!(sst_files(dir.path()).len(), 1, "old files are deleted");

        let table = &e.tables[0].1;
        let entries: Vec<_> = table
            .iter(Bound::Unbounded, Bound::Unbounded)
            .map(|item| item.unwrap())
            .collect();
        assert_eq!(entries.len(), 99); // one version per key, and no tombstone
        assert!(entries.iter().all(|(_, v)| *v == Some(vec![3; 20])));
    }

    #[test]
    fn tombstones_stay_while_an_older_table_remains() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = open(dir.path(), 1);
        for i in 0..2000 {
            e.set(&key(i), vec![0; 50]).unwrap();
        }
        e.flush().unwrap(); // one big table
        e.delete(&key(7)).unwrap();
        e.flush().unwrap();
        for i in 0..3 {
            e.set(&key(9000 + i), b"x".to_vec()).unwrap();
            e.flush().unwrap();
        }
        assert_eq!(e.table_count(), 2, "only the four small tables were merged");
        assert_eq!(e.get(&key(7)).unwrap(), None);
    }

    /// A crash after the switch but before the old files are deleted must not bring
    /// deleted keys back.
    #[test]
    fn old_tables_left_by_a_crash_are_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let first_table = table_path(dir.path(), 1);
        let mut e = open(dir.path(), 1);
        e.set(b"a", b"1".to_vec()).unwrap();
        e.set(b"gone", b"1".to_vec()).unwrap();
        e.flush().unwrap();
        let saved = fs::read(&first_table).unwrap();
        e.delete(b"gone").unwrap();
        e.flush().unwrap();
        for i in 0..2 {
            e.set(&key(i), b"x".to_vec()).unwrap();
            e.flush().unwrap();
        }
        assert_eq!(e.table_count(), 1);
        drop(e);

        fs::write(&first_table, saved).unwrap(); // as if it had never been deleted
        let e = open(dir.path(), 1);
        assert_eq!(e.get(b"gone").unwrap(), None);
        assert_eq!(e.get(b"a").unwrap(), Some(b"1".to_vec()));
        assert!(!first_table.exists());
    }

    #[test]
    fn a_limited_scan_reads_few_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let mut e = open(dir.path(), 1);
        for i in 0..10_000 {
            e.set(&key(i), vec![0; 100]).unwrap();
        }
        e.flush().unwrap();
        assert_eq!(e.scan(.., 5).unwrap().len(), 5);
        assert_eq!(e.tables[0].1.block_reads(), 1);
    }

    /// Runs thousands of random operations on the engine and on a plain `BTreeMap`, with
    /// restarts in between. The two must always agree.
    #[test]
    fn behaves_like_a_btreemap() {
        for seed in 1..=20u64 {
            let dir = tempfile::tempdir().unwrap();
            let mut e = open(dir.path(), 512);
            let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
            let mut rng = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let mut random = |n: u64| {
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                (rng >> 11) % n
            };
            for step in 0..3000 {
                let k = key(random(200) as u32);
                match random(100) {
                    0..50 => {
                        let v = vec![step as u8; random(40) as usize];
                        e.set(&k, v.clone()).unwrap();
                        model.insert(k, v);
                    }
                    50..75 => {
                        e.delete(&k).unwrap();
                        model.remove(&k);
                    }
                    75..90 => {
                        assert_eq!(e.get(&k).unwrap(), model.get(&k).cloned(), "seed {seed}");
                    }
                    90..98 => e.flush().unwrap(),
                    98 => {
                        let limit = random(50) as usize;
                        let expected: Vec<_> = model
                            .range(k.clone()..)
                            .take(limit)
                            .map(|(k, v)| (k.clone(), v.clone()))
                            .collect();
                        assert_eq!(e.scan(k.., limit).unwrap(), expected, "seed {seed}");
                    }
                    _ => {
                        drop(e);
                        e = open(dir.path(), 512);
                    }
                }
            }
            let expected: Vec<_> = model.into_iter().collect();
            assert_eq!(e.scan(.., usize::MAX).unwrap(), expected, "seed {seed}");
        }
    }
}
