//! Byte-key external merge sort with bounded RAM and bounded merge fan-in.
use crate::{Result, error::corrupt};
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    fs::File,
    io::{BufReader, BufWriter, Read, Write},
    path::PathBuf,
};
type Item = (Vec<u8>, Vec<u8>);
const FAN_IN: usize = 24;
pub(crate) struct Sorter {
    dir: tempfile::TempDir,
    rows: Vec<Item>,
    used: usize,
    budget: usize,
    runs: Vec<PathBuf>,
    next: usize,
}
impl Sorter {
    pub fn new(budget: usize) -> Result<Self> {
        Ok(Self {
            dir: tempfile::tempdir()?,
            rows: Vec::new(),
            used: 0,
            budget,
            runs: Vec::new(),
            next: 0,
        })
    }
    pub fn push(&mut self, k: Vec<u8>, v: Vec<u8>) -> Result<()> {
        let cost = k.len() + v.len() + 64;
        if !self.rows.is_empty() && self.used.saturating_add(cost) > self.budget {
            self.flush()?;
        }
        self.used = self.used.saturating_add(cost);
        self.rows.push((k, v));
        Ok(())
    }
    fn path(&mut self) -> PathBuf {
        let p = self.dir.path().join(self.next.to_string());
        self.next += 1;
        p
    }
    fn flush(&mut self) -> Result<()> {
        if self.rows.is_empty() {
            return Ok(());
        }
        self.rows.sort_unstable();
        let p = self.path();
        let mut w = BufWriter::new(File::create(&p)?);
        for row in self.rows.drain(..) {
            write_row(&mut w, &row)?;
        }
        w.flush()?;
        self.used = 0;
        self.runs.push(p);
        Ok(())
    }
    pub fn finish(mut self) -> Result<Sorted> {
        if self.runs.is_empty() {
            self.rows.sort_unstable();
            return Ok(Sorted {
                data: SortedData::Memory(self.rows.into_iter()),
                _dir: self.dir,
            });
        }
        self.flush()?;
        while self.runs.len() > FAN_IN {
            let old = std::mem::take(&mut self.runs);
            for group in old.chunks(FAN_IN) {
                let p = self.path();
                let mut w = BufWriter::new(File::create(&p)?);
                let mut merge = Merge::new(group)?;
                for row in &mut merge {
                    write_row(&mut w, &row?)?;
                }
                w.flush()?;
                drop(merge);
                for old in group {
                    std::fs::remove_file(old)?;
                }
                self.runs.push(p);
            }
        }
        let merge = Merge::new(&self.runs)?;
        Ok(Sorted {
            data: SortedData::Disk(merge),
            _dir: self.dir,
        })
    }
}
fn write_row(w: &mut impl Write, row: &Item) -> Result<()> {
    for b in [&row.0, &row.1] {
        w.write_all(&(b.len() as u64).to_le_bytes())?;
        w.write_all(b)?;
    }
    Ok(())
}
fn read_row(r: &mut impl Read) -> Result<Option<Item>> {
    let mut n = [0; 8];
    if r.read(&mut n[..1])? == 0 {
        return Ok(None);
    }
    r.read_exact(&mut n[1..])?;
    let a = usize::try_from(u64::from_le_bytes(n)).map_err(|_| corrupt("sort length overflow"))?;
    let mut k = Vec::new();
    r.take(a as u64).read_to_end(&mut k)?;
    if k.len() != a {
        return Err(corrupt("truncated sort key"));
    }
    r.read_exact(&mut n)?;
    let b = usize::try_from(u64::from_le_bytes(n)).map_err(|_| corrupt("sort length overflow"))?;
    let mut v = Vec::new();
    r.take(b as u64).read_to_end(&mut v)?;
    if v.len() != b {
        return Err(corrupt("truncated sort value"));
    }
    Ok(Some((k, v)))
}
struct Merge {
    readers: Vec<BufReader<File>>,
    heap: BinaryHeap<Reverse<(Item, usize)>>,
    failed: bool,
}
impl Merge {
    fn new(paths: &[PathBuf]) -> Result<Self> {
        let mut m = Self {
            readers: Vec::new(),
            heap: BinaryHeap::new(),
            failed: false,
        };
        for p in paths {
            let mut r = BufReader::new(File::open(p)?);
            if let Some(row) = read_row(&mut r)? {
                m.heap.push(Reverse((row, m.readers.len())));
            }
            m.readers.push(r);
        }
        Ok(m)
    }
}
impl Iterator for Merge {
    type Item = Result<Item>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        let Reverse((row, i)) = self.heap.pop()?;
        match read_row(&mut self.readers[i]) {
            Ok(Some(r)) => self.heap.push(Reverse((r, i))),
            Ok(None) => (),
            Err(e) => {
                self.failed = true;
                return Some(Err(e));
            }
        }
        Some(Ok(row))
    }
}
enum SortedData {
    Memory(std::vec::IntoIter<Item>),
    Disk(Merge),
}
pub(crate) struct Sorted {
    data: SortedData,
    _dir: tempfile::TempDir,
}
impl Iterator for Sorted {
    type Item = Result<Item>;
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.data {
            SortedData::Memory(i) => i.next().map(Ok),
            SortedData::Disk(m) => m.next(),
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn multiple_merge_passes_keep_duplicates_and_order() {
        let mut s = Sorter::new(100).unwrap();
        for i in (0..1000u64).rev() {
            s.push((i % 51).to_be_bytes().to_vec(), i.to_be_bytes().to_vec())
                .unwrap();
        }
        let got = s.finish().unwrap().collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(got.len(), 1000);
        assert!(got.windows(2).all(|w| w[0] <= w[1]));
    }
}
