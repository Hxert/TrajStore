//! Appendable, bounded blocks for adjacency and trigram postings.
//! Blocks span commits; only a group's final block is rewritten on append.
use crate::{
    Result,
    codec::{Cursor, put_uleb},
    error::corrupt,
    paged::{self, Row, View, Write},
    sort::Sorted,
};
use std::collections::VecDeque;

const EDGE_TARGET: usize = 4096;
const POSTING_TARGET: usize = 256;

fn edge_key(k: &[u8]) -> Result<()> {
    if !matches!((k.first(), k.len()), (Some(b'P'), 17) | (Some(b'B'), 25)) {
        return Err(corrupt("adjacency block key"));
    }
    Ok(())
}

fn decode_edges(k: &[u8], v: &[u8]) -> Result<VecDeque<(Vec<u8>, Vec<u8>)>> {
    edge_key(k)?;
    let mut c = Cursor::new(v);
    let count = c.uleb()?;
    if count == 0 || count > v.len() as u64 {
        return Err(corrupt("adjacency block count"));
    }
    let mut a = paged::number(&k[9..17])?;
    let mut b = if k[0] == b'B' {
        paged::number(&k[17..25])?
    } else {
        0
    };
    let mut rows = VecDeque::new();
    let mut previous: Option<Vec<u8>> = None;
    for i in 0..count {
        let delta = c.uleb()?;
        a = a
            .checked_add(delta)
            .ok_or_else(|| corrupt("adjacency key overflow"))?;
        let mut key = k[..9].to_vec();
        key.extend_from_slice(&a.to_be_bytes());
        if k[0] == b'B' {
            if delta != 0 {
                b = 0;
            }
            b = b
                .checked_add(c.uleb()?)
                .ok_or_else(|| corrupt("adjacency slot overflow"))?;
            key.extend_from_slice(&b.to_be_bytes());
        }
        if (i == 0 && key != k) || previous.as_ref().is_some_and(|p| p >= &key) {
            return Err(corrupt("adjacency block order"));
        }
        let len = usize::try_from(c.uleb()?).map_err(|_| corrupt("adjacency value length"))?;
        let value = c.take(len)?.to_vec();
        previous = Some(key.clone());
        rows.push_back((key, value));
    }
    c.finish()?;
    Ok(rows)
}

pub(super) struct EdgeRows {
    rows: paged::Cursor,
    pending: VecDeque<(Vec<u8>, Vec<u8>)>,
    failed: bool,
}
impl EdgeRows {
    pub fn new(rows: paged::Cursor) -> Self {
        Self {
            rows,
            pending: VecDeque::new(),
            failed: false,
        }
    }
}
impl Iterator for EdgeRows {
    type Item = Row;
    fn next(&mut self) -> Option<Row> {
        if self.failed {
            return None;
        }
        if let Some(row) = self.pending.pop_front() {
            return Some(Ok(row));
        }
        let row = self.rows.next()?;
        match row.and_then(|(k, v)| decode_edges(&k, &v)) {
            Ok(rows) => {
                self.pending = rows;
                self.pending.pop_front().map(Ok)
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

#[derive(Default)]
struct EdgeBlock {
    first: Vec<u8>,
    last: Vec<u8>,
    body: Vec<u8>,
    count: u64,
}
impl EdgeBlock {
    fn load(tx: &Write<'_, '_>, prefix: &[u8]) -> Result<Self> {
        if let Some((k, v)) = tx.last(prefix)? {
            let rows = decode_edges(&k, &v)?;
            let mut c = Cursor::new(&v);
            let count = c.uleb()?;
            Ok(Self {
                first: k,
                last: rows.back().unwrap().0.clone(),
                body: v[c.pos..].to_vec(),
                count,
            })
        } else {
            Ok(Self::default())
        }
    }
    fn flush(&mut self, tx: &mut Write<'_, '_>) -> Result<()> {
        if self.count != 0 {
            let mut v = Vec::new();
            put_uleb(self.count, &mut v);
            v.extend_from_slice(&self.body);
            tx.put(&self.first, &v)?;
            *self = Self::default();
        }
        Ok(())
    }
    fn append(&mut self, tx: &mut Write<'_, '_>, k: Vec<u8>, v: Vec<u8>) -> Result<()> {
        edge_key(&k)?;
        if self.count != 0 && (k[..9] != self.first[..9] || k <= self.last) {
            return Err(corrupt("duplicate/unsorted adjacency append"));
        }
        // A large single field is retained intact, never truncated or rejected.
        if self.count != 0
            && self.body.len().saturating_add(v.len()).saturating_add(30) > EDGE_TARGET
        {
            self.flush(tx)?;
        }
        if self.count == 0 {
            self.first = k.clone();
            self.last = k.clone();
        }
        let a = paged::number(&k[9..17])?;
        let old_a = paged::number(&self.last[9..17])?;
        put_uleb(a - old_a, &mut self.body);
        if k[0] == b'B' {
            let b = paged::number(&k[17..25])?;
            let old_b = if a == old_a {
                paged::number(&self.last[17..25])?
            } else {
                0
            };
            put_uleb(b - old_b, &mut self.body);
        }
        put_uleb(v.len() as u64, &mut self.body);
        self.body.extend_from_slice(&v);
        self.last = k;
        self.count += 1;
        Ok(())
    }
}

fn header(v: &[u8]) -> Result<(bool, u64, usize)> {
    let mut c = Cursor::new(v);
    let inline = match c.u8()? {
        0 => true,
        1 => false,
        _ => return Err(corrupt("posting metadata tag")),
    };
    let count = c.uleb()?;
    if count == 0 || inline != (count <= POSTING_TARGET as u64) || (!inline && c.pos != v.len()) {
        return Err(corrupt("posting metadata count/length"));
    }
    Ok((inline, count, c.pos))
}
pub(super) fn posting_count(view: &View, gram: u64) -> Result<u64> {
    view.get(&paged::key(b'g', &[gram]))?
        .map(|v| header(&v).map(|h| h.1))
        .transpose()
        .map(|n| n.unwrap_or(0))
}
fn decode_ids(v: &[u8]) -> Result<Vec<u64>> {
    let mut c = Cursor::new(v);
    let mut out = Vec::new();
    let mut prior = 0u64;
    while c.pos < v.len() {
        let delta = c.uleb()?;
        if delta == 0 || out.len() == POSTING_TARGET {
            return Err(corrupt("posting block order/length"));
        }
        prior = prior
            .checked_add(delta)
            .ok_or_else(|| corrupt("posting overflow"))?;
        out.push(prior);
    }
    if out.is_empty() {
        return Err(corrupt("empty posting block"));
    }
    Ok(out)
}
fn encode_ids(ids: &[u64], out: &mut Vec<u8>) {
    let mut prior = 0;
    for &id in ids {
        put_uleb(id - prior, out);
        prior = id;
    }
}

struct Postings {
    gram: u64,
    count: u64,
    external: bool,
    tail: Vec<u64>,
    last: u64,
}
impl Postings {
    fn load(tx: &Write<'_, '_>, gram: u64) -> Result<Self> {
        let Some(v) = tx.get(&paged::key(b'g', &[gram]))? else {
            return Ok(Self {
                gram,
                count: 0,
                external: false,
                tail: Vec::new(),
                last: 0,
            });
        };
        let (inline, count, offset) = header(&v)?;
        let tail = if inline {
            let ids = decode_ids(&v[offset..])?;
            if ids.len() as u64 != count {
                return Err(corrupt("inline posting count"));
            }
            ids
        } else {
            let (k, v) = tx
                .last(&paged::key(b'G', &[gram]))?
                .ok_or_else(|| corrupt("missing posting tail"))?;
            let ids = decode_ids(&v)?;
            if k.len() != 17 || paged::number(&k[9..])? != ids[0] {
                return Err(corrupt("posting tail key"));
            }
            ids
        };
        let last = *tail.last().unwrap();
        Ok(Self {
            gram,
            count,
            external: !inline,
            tail,
            last,
        })
    }
    fn write_tail(&mut self, tx: &mut Write<'_, '_>) -> Result<()> {
        if !self.tail.is_empty() {
            let mut v = Vec::new();
            encode_ids(&self.tail, &mut v);
            tx.put(&paged::key(b'G', &[self.gram, self.tail[0]]), &v)?;
            self.tail.clear();
        }
        Ok(())
    }
    fn append(&mut self, tx: &mut Write<'_, '_>, id: u64) -> Result<()> {
        if id <= self.last {
            return Err(corrupt("duplicate/unsorted posting append"));
        }
        if self.tail.len() == POSTING_TARGET {
            self.write_tail(tx)?;
            self.external = true;
        }
        self.tail.push(id);
        self.last = id;
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| corrupt("posting count overflow"))?;
        Ok(())
    }
    fn finish(mut self, tx: &mut Write<'_, '_>) -> Result<()> {
        let mut v = vec![u8::from(self.external)];
        put_uleb(self.count, &mut v);
        if self.external {
            self.write_tail(tx)?;
        } else {
            encode_ids(&self.tail, &mut v);
        }
        tx.put(&paged::key(b'g', &[self.gram]), &v)
    }
}

/// The sorter is bounded/spilling, and the writer retains just one group tail.
pub(super) fn append_sorted(tx: &mut Write<'_, '_>, rows: Sorted) -> Result<()> {
    let mut edge = EdgeBlock::default();
    let mut prefix = Vec::new();
    let mut postings: Option<Postings> = None;
    for row in rows {
        let (k, v) = row?;
        if k.first() == Some(&b'G') {
            if k.len() != 17 || !v.is_empty() {
                return Err(corrupt("posting sort row"));
            }
            edge.flush(tx)?;
            prefix.clear();
            let gram = paged::number(&k[1..9])?;
            if postings.as_ref().is_none_or(|p| p.gram != gram) {
                if let Some(p) = postings.take() {
                    p.finish(tx)?;
                }
                postings = Some(Postings::load(tx, gram)?);
            }
            postings
                .as_mut()
                .unwrap()
                .append(tx, paged::number(&k[9..])?)?;
        } else {
            if let Some(p) = postings.take() {
                p.finish(tx)?;
            }
            edge_key(&k)?;
            if prefix != k[..9] {
                edge.flush(tx)?;
                prefix = k[..9].to_vec();
                edge = EdgeBlock::load(tx, &prefix)?;
            }
            edge.append(tx, k, v)?;
        }
    }
    edge.flush(tx)?;
    if let Some(p) = postings {
        p.finish(tx)?;
    }
    Ok(())
}

pub(super) fn posting_contains(view: &View, gram: u64, id: u64) -> Result<bool> {
    let Some(v) = view.get(&paged::key(b'g', &[gram]))? else {
        return Ok(false);
    };
    let (inline, _, offset) = header(&v)?;
    let block = if inline {
        v[offset..].to_vec()
    } else {
        let Some((_, v)) =
            view.floor(&paged::key(b'G', &[gram]), &paged::key(b'G', &[gram, id]))?
        else {
            return Ok(false);
        };
        v
    };
    let mut c = Cursor::new(&block);
    let mut prior = 0u64;
    while c.pos < block.len() {
        let delta = c.uleb()?;
        if delta == 0 {
            return Err(corrupt("zero posting delta"));
        }
        prior = prior
            .checked_add(delta)
            .ok_or_else(|| corrupt("posting overflow"))?;
        if prior >= id {
            return Ok(prior == id);
        }
    }
    Ok(false)
}

pub(super) struct PostingIter {
    rows: Option<paged::Cursor>,
    block: std::vec::IntoIter<u64>,
    failed: bool,
}
impl PostingIter {
    pub fn new(view: &View, gram: u64) -> Result<Self> {
        let mut out = Self {
            rows: None,
            block: Vec::new().into_iter(),
            failed: false,
        };
        if let Some(v) = view.get(&paged::key(b'g', &[gram]))? {
            let (inline, count, offset) = header(&v)?;
            if inline {
                let ids = decode_ids(&v[offset..])?;
                if ids.len() as u64 != count {
                    return Err(corrupt("inline posting count"));
                }
                out.block = ids.into_iter();
            } else {
                out.rows = Some(view.prefix(&paged::key(b'G', &[gram]))?);
            }
        }
        Ok(out)
    }
}
impl Iterator for PostingIter {
    type Item = Result<u64>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        if let Some(id) = self.block.next() {
            return Some(Ok(id));
        }
        let row = self.rows.as_mut()?.next()?;
        match row.and_then(|(k, v)| {
            let ids = decode_ids(&v)?;
            if k.len() != 17 || paged::number(&k[9..])? != ids[0] {
                return Err(corrupt("posting block key"));
            }
            Ok(ids)
        }) {
            Ok(ids) => {
                self.block = ids.into_iter();
                self.block.next().map(Ok)
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{paged::Disk, sort::Sorter};

    fn rows(first: u64, last: u64) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        for id in first..=last {
            out.push((paged::key(b'G', &[123, id]), Vec::new()));
            out.push((
                paged::key(b'P', &[1, id]),
                vec![7; if id == 260 { 12000 } else { 5 }],
            ));
            for slot in [0, 7] {
                out.push((paged::key(b'B', &[2, id, slot]), vec![8; 11]));
            }
        }
        out
    }
    fn append(db: &mut Disk, first: u64, last: u64) -> Result<()> {
        let mut sorter = Sorter::new(1024)?; // Exercise disk spill and multi-pass merge.
        for (k, v) in rows(first, last) {
            sorter.push(k, v)?;
        }
        db.update(|tx| append_sorted(tx, sorter.finish()?))
    }

    #[test]
    fn blocks_span_commits_and_inline_transition_without_changing_rows() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let mut whole = Disk::open(&temp.path().join("whole"), 1024 * 1024)?;
        let mut batches = Disk::open(&temp.path().join("batches"), 1024 * 1024)?;
        append(&mut whole, 1, 700)?;
        let mut first = 1;
        for last in [1, 255, 256, 257, 259, 260, 512, 700] {
            append(&mut batches, first, last)?;
            let view = batches.view();
            assert_eq!(posting_count(&view, 123)?, last);
            assert_eq!(
                PostingIter::new(&view, 123)?.collect::<Result<Vec<_>>>()?,
                (1..=last).collect::<Vec<_>>()
            );
            for id in [0, 1, 255, 256, 257, 512, 700, 701, u64::MAX] {
                assert_eq!(posting_contains(&view, 123, id)?, (1..=last).contains(&id));
            }
            let (inline, _, _) = header(&view.get(&paged::key(b'g', &[123]))?.unwrap())?;
            assert_eq!(inline, last <= 256);
            for (tag, owner) in [(b'P', 1), (b'B', 2)] {
                let actual = EdgeRows::new(view.prefix(&paged::key(tag, &[owner]))?)
                    .collect::<Result<Vec<_>>>()?;
                let mut expected: Vec<_> = rows(1, last)
                    .into_iter()
                    .filter(|(k, _)| k[0] == tag)
                    .collect();
                expected.sort();
                assert_eq!(actual, expected);
            }
            first = last + 1;
        }
        assert_eq!(
            whole
                .view()
                .range(&[0], &[255])?
                .collect::<Result<Vec<_>>>()?,
            batches
                .view()
                .range(&[0], &[255])?
                .collect::<Result<Vec<_>>>()?
        );
        assert!(!posting_contains(&batches.view(), 456, 1)?);
        assert_eq!(posting_count(&batches.view(), 456)?, 0);
        assert!(append(&mut batches, 700, 701).is_err());
        assert_eq!(posting_count(&batches.view(), 123)?, 700); // Failed write transaction rolled back.
        Ok(())
    }

    #[test]
    fn malformed_blocks_and_extreme_ids_are_checked() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let mut db = Disk::open(&temp.path().join("db"), 1024 * 1024)?;
        append(&mut db, u64::MAX - 1, u64::MAX)?;
        assert!(posting_contains(&db.view(), 123, u64::MAX)?);
        let k = paged::key(b'B', &[2, u64::MAX, 7]);
        for bad in [
            vec![],
            vec![0],
            vec![1, 0],
            vec![1, 1, 0, 0],
            vec![1, 0, 0, 0, 1],
        ] {
            assert!(decode_edges(&k, &bad).is_err());
        }
        for bad in [
            vec![],
            vec![0],
            vec![0, 0],
            vec![2, 1],
            vec![1, 1],
            vec![1, 129, 2, 0],
        ] {
            assert!(header(&bad).is_err());
        }
        assert!(decode_ids(&[0]).is_err());
        assert!(decode_ids(&[128]).is_err());
        assert!(decode_ids(&vec![1; 257]).is_err());
        Ok(())
    }
}
