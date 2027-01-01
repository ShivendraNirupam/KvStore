//! Write-ahead log: an append-only file of checksummed records.
//!
//! Each record on disk is a frame:
//!
//! ```text
//! +-------------+-------------+---------------------+
//! | length: u32 | crc32: u32  | payload (length B)  |
//! +-------------+-------------+---------------------+
//! ```
//!
//! The CRC covers the payload. On startup every intact frame is replayed; the first
//! frame that is incomplete or fails its checksum marks the end of the log, and
//! everything from there on is cut off.

use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::path::Path;

use crate::{Error, Result};

const HEADER_LEN: usize = 8;
const TAG_SET: u8 = 1;
const TAG_DELETE: u8 = 2;

/// One change to the store. It borrows its bytes instead of copying them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Record<'a> {
    Set { key: &'a [u8], value: &'a [u8] },
    Delete { key: &'a [u8] },
}

impl<'a> Record<'a> {
    /// Payload layout: Set = [1][key length: u32][key][value]; Delete = [2][key].
    fn encode_into(&self, buf: &mut Vec<u8>) {
        match *self {
            Record::Set { key, value } => {
                buf.push(TAG_SET);
                buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
                buf.extend_from_slice(key);
                buf.extend_from_slice(value);
            }
            Record::Delete { key } => {
                buf.push(TAG_DELETE);
                buf.extend_from_slice(key);
            }
        }
    }

    /// Reads a record out of `payload` without copying: the result points into it.
    fn decode(payload: &'a [u8]) -> Option<Self> {
        let (&tag, rest) = payload.split_first()?;
        match tag {
            TAG_SET => {
                let (key_len, rest) = rest.split_first_chunk::<4>()?;
                let (key, value) = rest.split_at_checked(u32::from_le_bytes(*key_len) as usize)?;
                Some(Record::Set { key, value })
            }
            TAG_DELETE => Some(Record::Delete { key: rest }),
            _ => None,
        }
    }
}

/// When to force writes to disk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    /// fsync after every record: an acknowledged write survives power loss.
    Always,
    /// Leave it to the OS: survives a process crash, but not a power cut.
    Never,
}

/// What `Wal::open` found.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Recovery {
    /// Intact records replayed.
    pub records: u64,
    /// Bytes cut off the end (a half-written or damaged tail).
    pub discarded_bytes: u64,
}

pub struct Wal {
    file: File,
    sync: SyncPolicy,
    buf: Vec<u8>,
    poisoned: bool,
    dirty: bool,
    size: u64,
}

impl Wal {
    /// Opens the log at `path`, creating it if needed, and calls `apply` for every
    /// intact record in order.
    pub fn open(
        path: &Path,
        sync: SyncPolicy,
        mut apply: impl FnMut(Record<'_>) -> Result<()>,
    ) -> Result<(Self, Recovery)> {
        let existed = path.exists();
        let mut file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        // Only one process may own the log; two writers would interleave and corrupt it.
        // The OS releases the lock when the file closes, even if the process is killed.
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Error::Locked(path.display().to_string())),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        if !existed {
            // A new file's name lives in its directory; sync that too, or the file can vanish.
            sync_dir(path)?;
        }

        let mut data = Vec::new();
        file.read_to_end(&mut data)?;

        let mut recovery = Recovery::default();
        let mut pos = 0;
        while let Some((record, frame_len)) = read_frame(&data[pos..]) {
            apply(record)?;
            pos += frame_len;
            recovery.records += 1;
        }

        if pos < data.len() {
            recovery.discarded_bytes = (data.len() - pos) as u64;
            file.set_len(pos as u64)?;
            file.sync_all()?;
        }

        Ok((
            Self {
                file,
                sync,
                buf: Vec::new(),
                poisoned: false,
                dirty: false,
                size: pos as u64,
            },
            recovery,
        ))
    }

    /// Append one Record. It is not durable until the next 'flush'.
    pub fn append(&mut self, record: Record<'_>) -> Result<()> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }

        self.buf.clear();
        self.buf.extend_from_slice(&[0; HEADER_LEN]);
        record.encode_into(&mut self.buf);
        let len = (self.buf.len() - HEADER_LEN) as u32;
        let crc = crc32fast::hash(&self.buf[HEADER_LEN..]);
        self.buf[0..4].copy_from_slice(&len.to_le_bytes());
        self.buf[4..8].copy_from_slice(&crc.to_le_bytes());

        if let Err(e) = self.file.write_all(&self.buf) {
            // We no longer know what reached the disk, so stop accepting writes.
            self.poisoned = true;
            return Err(e.into());
        }
        self.dirty = true;
        self.size += self.buf.len() as u64;
        Ok(())
    }

    /// Makes every appended record durable (under `SyncPolicy::Always`) with one fsync.
    pub fn flush(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        // Never retry a failed fsync: the OS may have dropped the data already.
        if self.dirty
            && self.sync == SyncPolicy::Always
            && let Err(e) = self.file.sync_data()
        {
            self.poisoned = true;
            return Err(e.into());
        }
        self.dirty = false;
        Ok(())
    }

    /// Empties the log once everything in it is safely stored elsewhere (in an SSTable)
    pub fn reset(&mut self) -> Result<()> {
        if self.poisoned {
            return Err(Error::Poisoned);
        }
        if let Err(e) = self.file.set_len(0).and_then(|()| self.file.sync_all()) {
            self.poisoned = true;
            return Err(e.into());
        }
        self.dirty = false;
        self.size = 0;
        Ok(())
    }

    /// Current size of the log file in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }
}

/// Reads one frame from the start of `data`, returning the record and the frame's size.
/// `None` means the log ends here: too short, a bad checksum, or an unknown record.
fn read_frame(data: &[u8]) -> Option<(Record<'_>, usize)> {
    let (len, rest) = data.split_first_chunk::<4>()?;
    let (crc, rest) = rest.split_first_chunk::<4>()?;
    let len = u32::from_le_bytes(*len) as usize;
    let payload = rest.get(..len)?;
    if crc32fast::hash(payload) != u32::from_le_bytes(*crc) {
        return None;
    }
    Some((Record::decode(payload)?, HEADER_LEN + len))
}

fn sync_dir(path: &Path) -> Result<()> {
    let dir = match path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::*;

    /// A replayed record with its own copies of the bytes. `None` value = delete.
    type Owned = (Vec<u8>, Option<Vec<u8>>);

    fn replay(path: &Path) -> (Vec<Owned>, Recovery) {
        let mut seen = Vec::new();
        let (_, recovery) = Wal::open(path, SyncPolicy::Never, |record| {
            seen.push(match record {
                Record::Set { key, value } => (key.to_vec(), Some(value.to_vec())),
                Record::Delete { key } => (key.to_vec(), None),
            });
            Ok(())
        })
        .unwrap();
        (seen, recovery)
    }

    /// Writes three records and returns the log's path and the file size after each one.
    fn write_three(dir: &Path) -> (PathBuf, Vec<u64>) {
        let path = dir.join("wal.log");
        let (mut wal, _) = Wal::open(&path, SyncPolicy::Never, |_| Ok(())).unwrap();
        let mut ends = Vec::new();
        for record in [
            Record::Set {
                key: b"a",
                value: b"1",
            },
            Record::Set {
                key: b"b",
                value: b"22",
            },
            Record::Delete { key: b"a" },
        ] {
            wal.append(record).unwrap();
            ends.push(fs::metadata(&path).unwrap().len());
        }
        (path, ends)
    }

    #[test]
    fn replays_records_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let (path, _) = write_three(dir.path());
        let (seen, recovery) = replay(&path);
        let expected: Vec<Owned> = vec![
            (b"a".to_vec(), Some(b"1".to_vec())),
            (b"b".to_vec(), Some(b"22".to_vec())),
            (b"a".to_vec(), None),
        ];
        assert_eq!(seen, expected);
        assert_eq!(
            recovery,
            Recovery {
                records: 3,
                discarded_bytes: 0
            }
        );
    }

    /// Simulates a crash at every possible byte: recovery must keep exactly the whole
    /// records before the cut and remove the rest.
    #[test]
    fn recovers_from_a_cut_at_every_byte() {
        let dir = tempfile::tempdir().unwrap();
        let (path, ends) = write_three(dir.path());
        let full = fs::read(&path).unwrap();

        for cut in 0..=full.len() {
            fs::write(&path, &full[..cut]).unwrap();
            let (seen, recovery) = replay(&path);
            let whole = ends.iter().filter(|&&end| end <= cut as u64).count();
            let kept = if whole == 0 { 0 } else { ends[whole - 1] };
            assert_eq!(seen.len(), whole, "cut at byte {cut}");
            assert_eq!(
                recovery.discarded_bytes,
                cut as u64 - kept,
                "cut at byte {cut}"
            );
            assert_eq!(
                fs::metadata(&path).unwrap().len(),
                kept,
                "cut at byte {cut}"
            );
        }
    }

    #[test]
    fn stops_at_a_corrupted_record() {
        let dir = tempfile::tempdir().unwrap();
        let (path, ends) = write_three(dir.path());
        let mut bytes = fs::read(&path).unwrap();
        bytes[ends[0] as usize + HEADER_LEN] ^= 0xFF; // flip a byte in record 2's payload
        fs::write(&path, &bytes).unwrap();

        let (seen, recovery) = replay(&path);
        assert_eq!(seen.len(), 1);
        assert_eq!(recovery.discarded_bytes, ends[2] - ends[0]);
    }

    #[test]
    fn appends_after_recovering_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let (path, ends) = write_three(dir.path());
        let full = fs::read(&path).unwrap();
        fs::write(&path, &full[..ends[1] as usize + 3]).unwrap(); // tear record 3

        let (mut wal, _) = Wal::open(&path, SyncPolicy::Never, |_| Ok(())).unwrap();
        wal.append(Record::Set {
            key: b"c",
            value: b"3",
        })
        .unwrap();
        drop(wal);

        let (seen, recovery) = replay(&path);
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2], (b"c".to_vec(), Some(b"3".to_vec())));
        assert_eq!(recovery.discarded_bytes, 0);
    }

    #[test]
    fn refuses_a_second_owner() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.log");
        let (first, _) = Wal::open(&path, SyncPolicy::Never, |_| Ok(())).unwrap();
        let second = Wal::open(&path, SyncPolicy::Never, |_| Ok(()));
        assert!(matches!(second, Err(Error::Locked(_))));
        drop(first);
        assert!(Wal::open(&path, SyncPolicy::Never, |_| Ok(())).is_ok());
    }
}
