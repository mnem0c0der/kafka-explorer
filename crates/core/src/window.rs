//! A bounded window of records that the UI keeps in memory.

use std::collections::VecDeque;

use crate::reader::Record;

/// Default maximum number of records in the window.
pub const MAX_RECORDS: usize = 5_000;
/// Default maximum number of bytes in the window (by `Record::approx_bytes`).
pub const MAX_BYTES: usize = 64 * 1024 * 1024;

/// A queue of records limited by count and by bytes. The oldest are evicted
/// from the head; a single record stays even if it exceeds the limit.
#[derive(Debug)]
pub struct Window {
    records: VecDeque<Record>,
    bytes: usize,
    max_records: usize,
    max_bytes: usize,
}

impl Window {
    pub fn new(max_records: usize, max_bytes: usize) -> Window {
        Window {
            records: VecDeque::new(),
            bytes: 0,
            max_records,
            max_bytes,
        }
    }

    /// Appends a record; returns how many old records were evicted.
    pub fn push(&mut self, r: Record) -> usize {
        self.bytes += r.approx_bytes();
        self.records.push_back(r);
        let mut evicted = 0;
        while self.records.len() > 1
            && (self.records.len() > self.max_records || self.bytes > self.max_bytes)
        {
            if let Some(old) = self.records.pop_front() {
                self.bytes -= old.approx_bytes();
                evicted += 1;
            }
        }
        evicted
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    pub fn get(&self, index: usize) -> Option<&Record> {
        self.records.get(index)
    }

    pub fn find(&self, partition: i32, offset: i64) -> Option<&Record> {
        self.records
            .iter()
            .find(|r| r.partition == partition && r.offset == offset)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Record> {
        self.records.iter()
    }

    pub fn clear(&mut self) {
        self.records.clear();
        self.bytes = 0;
    }
}

impl Default for Window {
    fn default() -> Self {
        Window::new(MAX_RECORDS, MAX_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::Decoded;

    fn rec(offset: i64, size: usize) -> Record {
        Record {
            partition: 0,
            offset,
            timestamp_ms: None,
            key: None,
            headers: vec![],
            value_size: size,
            value: Decoded::Binary(vec![0; size]),
        }
    }

    #[test]
    fn evicts_oldest_by_count() {
        let mut w = Window::new(3, usize::MAX);
        assert_eq!((0..5).map(|i| w.push(rec(i, 1))).sum::<usize>(), 2);
        assert_eq!(
            w.iter().map(|r| r.offset).collect::<Vec<_>>(),
            vec![2, 3, 4]
        );
    }

    #[test]
    fn evicts_oldest_by_bytes() {
        let mut w = Window::new(usize::MAX, 2 * rec(0, 1000).approx_bytes());
        for i in 0..5 {
            w.push(rec(i, 1000));
        }
        assert_eq!(w.len(), 2);
        assert!(w.bytes() <= 2 * rec(0, 1000).approx_bytes());
    }

    #[test]
    fn keeps_single_oversized_record() {
        let mut w = Window::new(10, 100);
        w.push(rec(0, 10));
        w.push(rec(1, 100_000));
        assert_eq!(w.iter().map(|r| r.offset).collect::<Vec<_>>(), vec![1]);
    }

    #[test]
    fn find_and_clear() {
        let mut w = Window::default();
        w.push(rec(7, 1));
        assert!(w.find(0, 7).is_some());
        assert!(w.find(0, 8).is_none());
        w.clear();
        assert_eq!((w.len(), w.bytes()), (0, 0));
    }
}
