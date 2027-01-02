//! SSTables: sorted, immutable files of key-value entries.
//!
//! ```text
//! +---------+-----+---------+--------+-------+--------+
//! | block 0 | ... | block N | filter | index | footer |
//! +---------+-----+---------+--------+-------+--------+
//! ```
//!
//! - A block holds entries in key order, then a CRC of those entries. Entry:
//!   `[key len: u32][value len: u32][key][value]`; value len `u32::MAX` = tombstone.
//! - The index holds one item per block: `[key len: u32][first key][offset: u64][len: u32]`.
//! - The filter is a bloom filter over every key (see `bloom`).
//! - The footer has a fixed size, so a reader finds it at the end of the file:
//!   `[filter offset: u64][filter len: u32][filter crc: u32]`
//!   `[index offset: u64][index len: u32][index crc: u32][magic: u64]`.
//!
//! Version 1 files (magic `KVSSTBL1`) have no filter and a 24-byte footer
//! `[index offset][index len][index crc][magic]`; they can still be read.
//!
//! A reader keeps the index and filter in memory and reads at most one block per lookup.

use std::fs::File;
use std::io::{BufWriter, Write};
use std::ops::Bound;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::bloom;
use crate::memtable::Entry;
use crate::{Error, Result};

/// Start a new block once the current one reaches this size.
const BLOCK_SIZE: usize = 4096;
const TOMBSTONE: u32 = u32::MAX;
const FOOTER_V1_LEN: usize = 24;
const FOOTER_V2_LEN: usize = 40;
const MAGIC_V1: u64 = u64::from_le_bytes(*b"KVSSTBL1");
const MAGIC_V2: u64 = u64::from_le_bytes(*b"KVSSTBL2");

/// Writes `entries` (which must be in strictly increasing key order) to a new file at
/// `path` and fsyncs it. `bits_per_key` sizes the bloom filter; 0 writes no filter.
pub fn write<'a>(
    path: &Path,
    entries: impl Iterator<Item = (&'a [u8], Option<&'a [u8]>)>,
    bits_per_key: usize,
) -> Result<()> {
    let mut writer = TableWriter::create(path)?;
    for (key, value) in entries {
        writer.add(key, value)?;
    }
    writer.finish(bits_per_key)
}

/// Builds an SSTable one entry at a time, holding only the current block in memory (plus
/// the index and one hash per key).
pub struct TableWriter {
    out: BufWriter<File>,
    offset: u64,
    block: Vec<u8>,
    /// First key of the current block.
    first_key: Vec<u8>,
    index: Vec<u8>,
    hashes: Vec<u64>,
}

impl TableWriter {
    pub fn create(path: &Path) -> Result<Self> {
        Ok(Self {
            out: BufWriter::new(File::create(path)?),
            offset: 0,
            block: Vec::with_capacity(BLOCK_SIZE + 1024),
            first_key: Vec::new(),
            index: Vec::new(),
            hashes: Vec::new(),
        })
    }

    /// Adds one entry. Keys must arrive in strictly increasing order.
    pub fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<()> {
        if self.block.is_empty() {
            self.first_key = key.to_vec();
        }
        self.hashes.push(bloom::hash(key));
        let value_len = value.map_or(TOMBSTONE, |v| v.len() as u32);
        self.block
            .extend_from_slice(&(key.len() as u32).to_le_bytes());
        self.block.extend_from_slice(&value_len.to_le_bytes());
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(value.unwrap_or_default());

        if self.block.len() >= BLOCK_SIZE {
            self.finish_block()?;
        }
        Ok(())
    }

    /// Number of entries added so far.
    pub fn entries(&self) -> usize {
        self.hashes.len()
    }

    /// Writes the current block plus its CRC and records it in the index.
    fn finish_block(&mut self) -> Result<()> {
        let crc = crc32fast::hash(&self.block);
        self.block.extend_from_slice(&crc.to_le_bytes());
        self.out.write_all(&self.block)?;

        let len = self.block.len() as u32;
        self.index
            .extend_from_slice(&(self.first_key.len() as u32).to_le_bytes());
        self.index.extend_from_slice(&self.first_key);
        self.index.extend_from_slice(&self.offset.to_le_bytes());
        self.index.extend_from_slice(&len.to_le_bytes());

        self.offset += u64::from(len);
        self.block.clear();
        Ok(())
    }

    /// Writes the last block, the filter, the index and the footer, then fsyncs the file.
    pub fn finish(mut self, bits_per_key: usize) -> Result<()> {
        if !self.block.is_empty() {
            self.finish_block()?;
        }
        let filter = if bits_per_key == 0 {
            Vec::new()
        } else {
            bloom::build(&self.hashes, bits_per_key)
        };
        let filter_offset = self.offset;
        let index_offset = filter_offset + filter.len() as u64;
        self.out.write_all(&filter)?;
        self.out.write_all(&self.index)?;

        let mut footer = Vec::with_capacity(FOOTER_V2_LEN);
        footer.extend_from_slice(&filter_offset.to_le_bytes());
        footer.extend_from_slice(&(filter.len() as u32).to_le_bytes());
        footer.extend_from_slice(&crc32fast::hash(&filter).to_le_bytes());
        footer.extend_from_slice(&index_offset.to_le_bytes());
        footer.extend_from_slice(&(self.index.len() as u32).to_le_bytes());
        footer.extend_from_slice(&crc32fast::hash(&self.index).to_le_bytes());
        footer.extend_from_slice(&MAGIC_V2.to_le_bytes());
        self.out.write_all(&footer)?;

        let file = self.out.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        Ok(())
    }
}

struct BlockHandle {
    first_key: Vec<u8>,
    offset: u64,
    len: u32,
}

/// An open SSTable. Its index and filter live in memory.
pub struct Table {
    file: File,
    size: u64,
    index: Vec<BlockHandle>,
    /// Serialized bloom filter; empty for version 1 files.
    filter: Vec<u8>,
    /// Blocks read from disk so far (for measuring).
    block_reads: AtomicU64,
}

impl Table {
    pub fn open(path: &Path) -> Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let corrupted = |what: &str| Error::Corrupted(format!("{}: {what}", path.display()));
        if len < FOOTER_V1_LEN as u64 {
            return Err(corrupted("too short"));
        }

        // The last 8 bytes are the magic number, which says which format follows.
        let mut magic = [0u8; 8];
        file.read_exact_at(&mut magic, len - 8)?;
        let footer_len = match u64::from_le_bytes(magic) {
            MAGIC_V1 => FOOTER_V1_LEN,
            MAGIC_V2 if len >= FOOTER_V2_LEN as u64 => FOOTER_V2_LEN,
            _ => return Err(corrupted("bad magic number")),
        };
        let mut footer = vec![0u8; footer_len];
        file.read_exact_at(&mut footer, len - footer_len as u64)?;

        // A section is (offset: u64, len: u32, crc: u32). V2 has the filter section
        // first, then the index section; v1 has only the index.
        let section = |at: usize| -> Result<Vec<u8>> {
            // Fixed footer layout, so these slices always have the right length.
            let offset = u64::from_le_bytes(footer[at..at + 8].try_into().unwrap());
            let size = u32::from_le_bytes(footer[at + 8..at + 12].try_into().unwrap());
            let crc = u32::from_le_bytes(footer[at + 12..at + 16].try_into().unwrap());
            let mut raw = vec![0u8; size as usize];
            file.read_exact_at(&mut raw, offset)?;
            if crc32fast::hash(&raw) != crc {
                return Err(corrupted("section checksum mismatch"));
            }
            Ok(raw)
        };
        let (filter, raw_index) = if footer_len == FOOTER_V2_LEN {
            (section(0)?, section(16)?)
        } else {
            (Vec::new(), section(0)?)
        };

        let mut index = Vec::new();
        let mut rest = raw_index.as_slice();
        while !rest.is_empty() {
            let handle = parse_handle(&mut rest).ok_or_else(|| corrupted("malformed index"))?;
            index.push(handle);
        }
        Ok(Self {
            file,
            size: len,
            index,
            filter,
            block_reads: AtomicU64::new(0),
        })
    }

    /// Size of the file in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Number of blocks read from disk since the table was opened.
    pub fn block_reads(&self) -> u64 {
        self.block_reads.load(Ordering::Relaxed)
    }

    /// Like `Memtable::get`: `None` = not in this table, `Some(None)` = deleted here.
    pub fn get(&self, key: &[u8]) -> Result<Option<Entry>> {
        if !self.filter.is_empty() && !bloom::may_contain(&self.filter, bloom::hash(key)) {
            return Ok(None); // definitely not here: no disk read needed
        }
        // The last block whose first key is <= `key` is the only one that can hold it.
        let i = self
            .index
            .partition_point(|b| b.first_key.as_slice() <= key);
        if i == 0 {
            return Ok(None); // smaller than every key in the table
        }
        let block = self.read_block(i - 1)?;
        for item in Entries(&block) {
            let (k, v) = item?;
            if k == key {
                return Ok(Some(v.map(<[u8]>::to_vec)));
            }
            if k > key {
                break;
            }
        }
        Ok(None)
    }

    /// The entries (tombstones included) with keys between `start` and `end`, in order.
    /// Blocks are read one at a time, only when the iterator reaches them.
    pub fn iter(&self, start: Bound<Vec<u8>>, end: Bound<Vec<u8>>) -> TableIter<'_> {
        // Begin at the block that could hold the start key.
        let next_block = match &start {
            Bound::Unbounded => 0,
            Bound::Included(s) | Bound::Excluded(s) => self
                .index
                .partition_point(|b| b.first_key <= *s)
                .saturating_sub(1),
        };
        TableIter {
            table: self,
            start,
            end,
            next_block,
            block: Vec::new(),
            pos: 0,
            done: false,
        }
    }

    /// Reads block `i` and checks its CRC; returns the entries without the CRC.
    fn read_block(&self, i: usize) -> Result<Vec<u8>> {
        self.block_reads.fetch_add(1, Ordering::Relaxed);
        let handle = &self.index[i];
        let mut buf = vec![0u8; handle.len as usize];
        self.file.read_exact_at(&mut buf, handle.offset)?;
        let crc_at = buf
            .len()
            .checked_sub(4)
            .ok_or_else(|| Error::Corrupted("block too short".into()))?;
        let (entries, crc) = buf.split_at(crc_at);
        if crc32fast::hash(entries) != u32::from_le_bytes(crc.try_into().unwrap()) {
            return Err(Error::Corrupted(format!("block {i} checksum mismatch")));
        }
        buf.truncate(crc_at);
        Ok(buf)
    }
}

/// See `Table::iter`.
pub struct TableIter<'a> {
    table: &'a Table,
    start: Bound<Vec<u8>>,
    end: Bound<Vec<u8>>,
    next_block: usize,
    /// The current block, and how far into it we have read.
    block: Vec<u8>,
    pos: usize,
    done: bool,
}

impl TableIter<'_> {
    /// The next entry in the range, or `None` at the end.
    fn advance(&mut self) -> Result<Option<(Vec<u8>, Entry)>> {
        loop {
            if self.pos == self.block.len() {
                if self.next_block == self.table.index.len() {
                    return Ok(None);
                }
                self.block = self.table.read_block(self.next_block)?;
                self.pos = 0;
                self.next_block += 1;
            }
            let mut entries = Entries(&self.block[self.pos..]);
            let Some(item) = entries.next() else {
                continue; // an empty block: go on to the next one
            };
            let (key, value) = item?;
            self.pos = self.block.len() - entries.0.len();

            if !before_end(key, &self.end) {
                return Ok(None);
            }
            if after_start(key, &self.start) {
                return Ok(Some((key.to_vec(), value.map(<[u8]>::to_vec))));
            }
        }
    }
}

impl Iterator for TableIter<'_> {
    type Item = Result<(Vec<u8>, Entry)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.advance().transpose();
        self.done = !matches!(item, Some(Ok(_))); // stop at the end or after an error
        item
    }
}

pub fn after_start(key: &[u8], start: &Bound<Vec<u8>>) -> bool {
    match start {
        Bound::Unbounded => true,
        Bound::Included(s) => key >= s.as_slice(),
        Bound::Excluded(s) => key > s.as_slice(),
    }
}

pub fn before_end(key: &[u8], end: &Bound<Vec<u8>>) -> bool {
    match end {
        Bound::Unbounded => true,
        Bound::Included(e) => key <= e.as_slice(),
        Bound::Excluded(e) => key < e.as_slice(),
    }
}

/// Reads one index item from the front of `rest`, advancing it.
fn parse_handle(rest: &mut &[u8]) -> Option<BlockHandle> {
    let (key_len, r) = rest.split_first_chunk::<4>()?;
    let (first_key, r) = r.split_at_checked(u32::from_le_bytes(*key_len) as usize)?;
    let (offset, r) = r.split_first_chunk::<8>()?;
    let (len, r) = r.split_first_chunk::<4>()?;
    *rest = r;
    Some(BlockHandle {
        first_key: first_key.to_vec(),
        offset: u64::from_le_bytes(*offset),
        len: u32::from_le_bytes(*len),
    })
}

/// An iterator over the entries of one block. It borrows the block: nothing is copied.
struct Entries<'a>(&'a [u8]);

impl<'a> Iterator for Entries<'a> {
    type Item = Result<(&'a [u8], Option<&'a [u8]>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let parsed = (|| {
            let (key_len, rest) = self.0.split_first_chunk::<4>()?;
            let (value_len, rest) = rest.split_first_chunk::<4>()?;
            let (key, rest) = rest.split_at_checked(u32::from_le_bytes(*key_len) as usize)?;
            match u32::from_le_bytes(*value_len) {
                TOMBSTONE => Some((key, None, rest)),
                n => {
                    let (value, rest) = rest.split_at_checked(n as usize)?;
                    Some((key, Some(value), rest))
                }
            }
        })();
        match parsed {
            Some((key, value, rest)) => {
                self.0 = rest;
                Some(Ok((key, value)))
            }
            None => {
                self.0 = &[]; // stop after reporting the error once
                Some(Err(Error::Corrupted("malformed block entry".into())))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    fn key(i: u32) -> Vec<u8> {
        format!("key{i:05}").into_bytes()
    }

    /// Writes keys 0, 2, 4, ... 1998 (so odd keys are missing); every 10th is a tombstone.
    fn sample(dir: &Path) -> std::path::PathBuf {
        let path = dir.join("t.sst");
        let keys: Vec<Vec<u8>> = (0..1000).map(|i| key(i * 2)).collect();
        write(
            &path,
            keys.iter()
                .enumerate()
                .map(|(i, k)| (k.as_slice(), (i % 10 != 0).then_some(k.as_slice()))),
            10,
        )
        .unwrap();
        path
    }

    #[test]
    fn finds_every_key_across_many_blocks() {
        let dir = tempfile::tempdir().unwrap();
        let table = Table::open(&sample(dir.path())).unwrap();
        assert!(
            table.index.len() > 1,
            "test data should span several blocks"
        );

        for i in 0..1000 {
            let k = key(i * 2);
            let expected = if i % 10 == 0 {
                Some(None)
            } else {
                Some(Some(k.clone()))
            };
            assert_eq!(table.get(&k).unwrap(), expected, "key {i}");
            assert_eq!(table.get(&key(i * 2 + 1)).unwrap(), None, "missing key {i}");
        }
        assert_eq!(table.get(b"a").unwrap(), None); // before every key
        assert_eq!(table.get(b"z").unwrap(), None); // after every key
    }

    #[test]
    fn scans_a_range_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let table = Table::open(&sample(dir.path())).unwrap();
        let seen: Vec<Vec<u8>> = table
            .iter(Bound::Included(key(1001)), Bound::Excluded(key(1100)))
            .map(|item| item.unwrap().0)
            .collect();
        let expected: Vec<Vec<u8>> = (501..550).map(|i| key(i * 2)).collect();
        assert_eq!(seen, expected);
    }

    #[test]
    fn the_filter_skips_most_missing_keys() {
        let dir = tempfile::tempdir().unwrap();
        let table = Table::open(&sample(dir.path())).unwrap();
        for i in 0..1000 {
            assert_eq!(table.get(&key(i * 2 + 1)).unwrap(), None);
        }
        // Without a filter this would be 1,000 block reads; with ~1% false positives, ~10.
        assert!(
            table.block_reads() < 50,
            "{} block reads",
            table.block_reads()
        );
    }

    #[test]
    fn still_reads_version_1_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("v1.sst");
        let keys: Vec<Vec<u8>> = (0..100).map(key).collect();
        write(
            &path,
            keys.iter().map(|k| (k.as_slice(), Some(k.as_slice()))),
            0,
        )
        .unwrap();

        // Rewrite the v2 footer as a v1 footer: [index offset][index len][index crc][magic].
        let mut bytes = fs::read(&path).unwrap();
        let footer = bytes.split_off(bytes.len() - FOOTER_V2_LEN);
        bytes.extend_from_slice(&footer[16..32]);
        bytes.extend_from_slice(&MAGIC_V1.to_le_bytes());
        fs::write(&path, &bytes).unwrap();

        let table = Table::open(&path).unwrap();
        assert!(table.filter.is_empty());
        assert_eq!(table.get(&key(42)).unwrap(), Some(Some(key(42))));
        assert_eq!(table.get(b"nope").unwrap(), None);
    }

    #[test]
    fn detects_a_corrupted_block() {
        let dir = tempfile::tempdir().unwrap();
        let path = sample(dir.path());
        let mut bytes = fs::read(&path).unwrap();
        bytes[100] ^= 0xFF; // inside block 0
        fs::write(&path, &bytes).unwrap();

        let table = Table::open(&path).unwrap(); // the index is still fine
        assert!(matches!(table.get(&key(0)), Err(Error::Corrupted(_))));
    }
}
