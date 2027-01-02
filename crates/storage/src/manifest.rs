//! The manifest: the file that says which SSTables are live.
//!
//! It is plain text, with one table number per line, oldest first, and a checksum:
//!
//! ```text
//! kvstore-manifest 1
//! 6
//! 9
//! crc 1a2b3c4d
//! ```
//!
//! The manifest is always replaced as a whole with an atomic rename, so after a crash it
//! holds either the old list or the new one. Any `.sst` file it does not list is garbage.

use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::Path;

use crate::{Error, Result};

const NAME: &str = "MANIFEST";
const HEADER: &str = "kvstore-manifest 1";

/// Returns the live table numbers, or `None` if there is no manifest yet.
pub fn load(dir: &Path) -> Result<Option<Vec<u64>>> {
    let text = match fs::read_to_string(dir.join(NAME)) {
        Ok(text) => text,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    match parse(&text) {
        Some(tables) => Ok(Some(tables)),
        None => Err(Error::Corrupted("the manifest is damaged".into())),
    }
}

fn parse(text: &str) -> Option<Vec<u64>> {
    let (body, crc) = text.trim_end().rsplit_once("crc ")?;
    if u32::from_str_radix(crc, 16).ok()? != crc32fast::hash(body.as_bytes()) {
        return None;
    }
    let mut lines = body.lines();
    if lines.next()? != HEADER {
        return None;
    }
    lines.map(|line| line.parse().ok()).collect()
}

/// Atomically replaces the manifest. Once this returns, `tables` is the live set.
pub fn save(dir: &Path, tables: &[u64]) -> Result<()> {
    let mut text = format!("{HEADER}\n");
    for n in tables {
        text.push_str(&format!("{n}\n"));
    }
    let crc = crc32fast::hash(text.as_bytes());
    text.push_str(&format!("crc {crc:08x}\n"));

    let tmp = dir.join("MANIFEST.tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    fs::rename(&tmp, dir.join(NAME))?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saves_and_loads() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(load(dir.path()).unwrap(), None);
        save(dir.path(), &[]).unwrap();
        assert_eq!(load(dir.path()).unwrap(), Some(vec![]));
        save(dir.path(), &[3, 7, 12]).unwrap();
        assert_eq!(load(dir.path()).unwrap(), Some(vec![3, 7, 12]));
    }

    #[test]
    fn detects_damage() {
        let dir = tempfile::tempdir().unwrap();
        save(dir.path(), &[3, 7]).unwrap();
        let path = dir.path().join(NAME);
        let text = fs::read_to_string(&path).unwrap().replace('7', "8");
        fs::write(&path, text).unwrap();
        assert!(matches!(load(dir.path()), Err(Error::Corrupted(_))));
    }
}
