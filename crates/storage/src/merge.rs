//! A k-way merge: many sorted sources in, one sorted stream out.
//!
//! A min-heap holds the next entry of every source, so only one entry per source is in
//! memory at a time, however large the sources are.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use crate::Result;
use crate::memtable::Entry;

/// A sorted stream of entries, tombstones included.
pub type Source<'a> = Box<dyn Iterator<Item = Result<(Vec<u8>, Entry)>> + 'a>;

/// Merges sources that are ordered newest first. When several sources hold the same key,
/// only the entry from the newest one comes out.
pub struct MergeIter<'a> {
    sources: Vec<Source<'a>>,
    /// The next entry of each source. Tuples compare field by field, so the smallest key
    /// comes out first and, for equal keys, the smallest source number: the newest.
    heap: BinaryHeap<Reverse<(Vec<u8>, usize, Entry)>>,
    last_key: Option<Vec<u8>>,
    failed: bool,
}

impl<'a> MergeIter<'a> {
    pub fn new(sources: Vec<Source<'a>>) -> Result<Self> {
        let mut merge = Self {
            heap: BinaryHeap::with_capacity(sources.len()),
            sources,
            last_key: None,
            failed: false,
        };
        for i in 0..merge.sources.len() {
            merge.refill(i)?;
        }
        Ok(merge)
    }

    /// Moves the next entry of source `i`, if there is one, into the heap.
    fn refill(&mut self, i: usize) -> Result<()> {
        if let Some(item) = self.sources[i].next() {
            let (key, entry) = item?;
            self.heap.push(Reverse((key, i, entry)));
        }
        Ok(())
    }
}

impl Iterator for MergeIter<'_> {
    type Item = Result<(Vec<u8>, Entry)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        while let Some(Reverse((key, i, entry))) = self.heap.pop() {
            if let Err(e) = self.refill(i) {
                self.failed = true; // report the error once, then stop
                return Some(Err(e));
            }
            if self.last_key.as_ref() == Some(&key) {
                continue; // an older version of the key we just returned
            }
            self.last_key = Some(key.clone());
            return Some(Ok((key, entry)));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error;

    fn source(items: &[(&str, Option<&str>)]) -> Source<'static> {
        let items: Vec<_> = items
            .iter()
            .map(|(k, v)| Ok((k.as_bytes().to_vec(), v.map(|v| v.as_bytes().to_vec()))))
            .collect();
        Box::new(items.into_iter())
    }

    #[test]
    fn keeps_order_and_the_newest_version() {
        let newest = source(&[("b", None), ("d", Some("new"))]);
        let middle = source(&[("a", Some("1")), ("d", Some("mid"))]);
        let oldest = source(&[("b", Some("old")), ("c", Some("3")), ("d", Some("old"))]);

        let merged: Vec<_> = MergeIter::new(vec![newest, middle, oldest])
            .unwrap()
            .map(|item| {
                let (k, v) = item.unwrap();
                let text = |bytes: Vec<u8>| String::from_utf8(bytes).unwrap();
                (text(k), v.map(text))
            })
            .collect();
        let expected = [
            ("a", Some("1")),
            ("b", None),
            ("c", Some("3")),
            ("d", Some("new")),
        ]
        .map(|(k, v)| (k.to_string(), v.map(str::to_string)));
        assert_eq!(merged, expected);
    }

    #[test]
    fn reports_an_error_once_and_stops() {
        let bad: Source = Box::new(
            vec![
                Ok((b"a".to_vec(), None)),
                Err(Error::Corrupted("test".into())),
            ]
            .into_iter(),
        );
        let mut merge = MergeIter::new(vec![bad]).unwrap();
        assert!(merge.next().unwrap().is_err());
        assert!(merge.next().is_none());
    }
}
