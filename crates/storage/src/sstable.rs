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
    let mut out = BufWriter::new(File::create(path)?);
    let mut index = Vec::new();
    let mut block = Vec::with_capacity(BLOCK_SIZE + 1024);
    let mut first_key: Option<Vec<u8>> = None;
    let mut offset = 0u64;
    let mut hashes = Vec::new();

    for (key, value) in entries {
        hashes.push(bloom::hash(key));
        if first_key.is_none() {
            first_key = Some(key.to_vec());
        }
        block.extend_from_slice(&(key.len() as u32).to_le_bytes());
        block.extend_from_slice(&value.map_or(TOMBSTONE, |v| v.len() as u32).to_le_bytes());
        block.extend_from_slice(key);
        block.extend_from_slice(value.unwrap_or_default());

        if block.len() >= BLOCK_SIZE {
            offset += finish_block(&mut out, &mut block, &mut index, first_key.take(), offset)?;
        }
    }
    if !block.is_empty() {
        offset += finish_block(&mut out, &mut block, &mut index, first_key.take(), offset)?;
    }

    let filter = if bits_per_key == 0 {
        Vec::new()
    } else {
        bloom::build(&hashes, bits_per_key)
    };
    let filter_offset = offset;
    let index_offset = filter_offset + filter.len() as u64;
    out.write_all(&filter)?;
    out.write_all(&index)?;

    let mut footer = Vec::with_capacity(FOOTER_V2_LEN);
    footer.extend_from_slice(&filter_offset.to_le_bytes());
    footer.extend_from_slice(&(filter.len() as u32).to_le_bytes());
    footer.extend_from_slice(&crc32fast::hash(&filter).to_le_bytes());
    footer.extend_from_slice(&index_offset.to_le_bytes());
    footer.extend_from_slice(&(index.len() as u32).to_le_bytes());
    footer.extend_from_slice(&crc32fast::hash(&index).to_le_bytes());
    footer.extend_from_slice(&MAGIC_V2.to_le_bytes());
    out.write_all(&footer)?;

    let file = out.into_inner().map_err(|e| e.into_error())?;
    file.sync_all()?;
    Ok(())
}

/// Writes `block` plus its CRC, records it in `index`, and returns the bytes written.
fn finish_block(
    out: &mut impl Write,
    block: &mut Vec<u8>,
    index: &mut Vec<u8>,
    first_key: Option<Vec<u8>>,
    offset: u64,
) -> Result<u64> {
    let crc = crc32fast::hash(block);
    block.extend_from_slice(&crc.to_le_bytes());
    out.write_all(block)?;

    let first_key = first_key.unwrap_or_default();
    index.extend_from_slice(&(first_key.len() as u32).to_le_bytes());
    index.extend_from_slice(&first_key);
    index.extend_from_slice(&offset.to_le_bytes());
    index.extend_from_slice(&(block.len() as u32).to_le_bytes());

    let written = block.len() as u64;
    block.clear();
    Ok(written)
}

struct BlockHandle {
    first_key: Vec<u8>,
    offset: u64,
    len: u32,
}

/// An open SSTable. Its index and filter live in memory.
pub struct Table {
    file: File,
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
            index,
            filter,
            block_reads: AtomicU64::new(0),
        })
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

    /// Every entry (tombstones included) with a key between `start` and `end`, calling
    /// `visit` for each one in key order.
    pub fn scan(
        &self,
        start: &Bound<Vec<u8>>,
        end: &Bound<Vec<u8>>,
        mut visit: impl FnMut(&[u8], Option<&[u8]>),
    ) -> Result<()> {
        // Begin at the block that could hold the start key.
        let first = match start {
            Bound::Unbounded => 0,
            Bound::Included(s) | Bound::Excluded(s) => self
                .index
                .partition_point(|b| b.first_key <= *s)
                .saturating_sub(1),
        };
        for i in first..self.index.len() {
            let block = self.read_block(i)?;
            for item in Entries(&block) {
                let (k, v) = item?;
                if !after_start(k, start) {
                    continue;
                }
                if !before_end(k, end) {
                    return Ok(());
                }
                visit(k, v);
            }
        }
        Ok(())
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
        let mut seen = Vec::new();
        table
            .scan(
                &Bound::Included(key(1001)),
                &Bound::Excluded(key(1100)),
                |k, _| seen.push(k.to_vec()),
            )
            .unwrap();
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
