//! Placement table: `(string node, JSON Pointer) -> call set`, the materialized
//! answer that search otherwise re-derives by walking reverse edges. Format and
//! rules: design/trajstore_v0/placements_v060.md. Derived only: `catch_up`
//! builds it in the same transaction as the rest of a generation, and
//! `verify_derived` rebuilds it from committed authority and compares bytes.
use super::*;
use crate::{
    codec::{Cursor, put_uleb},
    paged::{View, Write as Tx},
    positions::{Edge, Relation},
    sort::{Sorted, Sorter},
};
use std::{fmt::Write as _, rc::Rc};

/// Sorted, disjoint, non-adjacent half-open call-ID runs; every ID is >= 1.
pub(super) type Runs = Vec<(u64, u64)>;

const INTERVAL: u8 = 1;
const DELTA: u8 = 2;
const BITSET: u8 = 3;

fn uleb_len(n: u64) -> u128 {
    u128::from((64 - n.leading_zeros()).max(1)).div_ceil(7)
}

fn check_runs(runs: &[(u64, u64)]) -> Result<()> {
    let mut end = 0;
    for &(s, e) in runs {
        // `s > end` also rejects adjacent runs, which must have been merged.
        if s == 0 || s >= e || (end != 0 && s <= end) {
            return Err(corrupt("placement call set shape"));
        }
        end = e;
    }
    if runs.is_empty() {
        return Err(corrupt("empty placement call set"));
    }
    Ok(())
}

fn interval_len(runs: &[(u64, u64)]) -> u128 {
    let mut n = 1 + uleb_len(runs.len() as u64);
    let mut end = 0;
    for &(s, e) in runs {
        n += uleb_len(s - end) + uleb_len(e - s);
        end = e;
    }
    n
}

/// Inside a run every step is 1, which costs exactly one byte.
fn delta_len(runs: &[(u64, u64)]) -> u128 {
    let count: u128 = runs.iter().map(|&(s, e)| u128::from(e - s)).sum();
    let mut n = 1 + uleb_len(u64::try_from(count).unwrap_or(u64::MAX));
    let mut last = 0;
    for &(s, e) in runs {
        n += uleb_len(s - last) + u128::from(e - s - 1);
        last = e - 1;
    }
    n
}

fn bitset_span(runs: &[(u64, u64)]) -> u64 {
    (runs[runs.len() - 1].1 - 1 - runs[0].0) / 8 + 1
}

fn bitset_len(runs: &[(u64, u64)]) -> u128 {
    let span = bitset_span(runs);
    1 + uleb_len(runs[0].0) + uleb_len(span) + u128::from(span)
}

/// Smallest of the three complete encodings including the tag; ties prefer
/// interval, then delta, then bitset (spec.json `call_set_choice`). Sizes are
/// computed from runs, so only the chosen form is ever materialized.
pub(super) fn encode_call_set(runs: &[(u64, u64)], out: &mut Vec<u8>) -> Result<()> {
    check_runs(runs)?;
    let (i, d, b) = (interval_len(runs), delta_len(runs), bitset_len(runs));
    if i <= d && i <= b {
        out.push(INTERVAL);
        put_uleb(runs.len() as u64, out);
        let mut end = 0;
        for &(s, e) in runs {
            put_uleb(s - end, out);
            put_uleb(e - s, out);
            end = e;
        }
    } else if d <= b {
        out.push(DELTA);
        put_uleb(runs.iter().map(|&(s, e)| e - s).sum(), out);
        let mut last = 0;
        for &(s, e) in runs {
            put_uleb(s - last, out);
            out.resize(out.len() + (e - s - 1) as usize, 1);
            last = e - 1;
        }
    } else {
        out.push(BITSET);
        let base = runs[0].0;
        let span = bitset_span(runs);
        put_uleb(base, out);
        put_uleb(span, out);
        let at = out.len();
        out.resize(at + span as usize, 0);
        for &(s, e) in runs {
            for id in s..e {
                let bit = id - base;
                out[at + (bit / 8) as usize] |= 1 << (bit % 8);
            }
        }
    }
    Ok(())
}

fn push_id(runs: &mut Runs, id: u64) -> Result<()> {
    let next = id
        .checked_add(1)
        .ok_or_else(|| corrupt("placement call ID overflow"))?;
    match runs.last_mut() {
        Some(last) if last.1 == id => last.1 = next,
        _ => runs.push((id, next)),
    }
    Ok(())
}

/// Decodes into runs, so a corrupt length can never force a huge allocation:
/// every run costs at least one stored byte or one stored bit.
fn decode_call_set(c: &mut Cursor<'_>) -> Result<Runs> {
    let remaining = |c: &Cursor<'_>| (c.bytes.len() - c.pos) as u64;
    let mut runs = Vec::new();
    match c.u8()? {
        INTERVAL => {
            let n = c.uleb()?;
            if n == 0 || n > remaining(c) {
                return Err(corrupt("placement interval count"));
            }
            let mut end = 0u64;
            for _ in 0..n {
                let gap = c.uleb()?;
                let len = c.uleb()?;
                if gap == 0 || len == 0 {
                    return Err(corrupt("placement interval shape"));
                }
                let s = end
                    .checked_add(gap)
                    .ok_or_else(|| corrupt("placement interval overflow"))?;
                end = s
                    .checked_add(len)
                    .ok_or_else(|| corrupt("placement interval overflow"))?;
                runs.push((s, end));
            }
        }
        DELTA => {
            let n = c.uleb()?;
            if n == 0 || n > remaining(c) {
                return Err(corrupt("placement delta count"));
            }
            let mut id = 0u64;
            for _ in 0..n {
                let step = c.uleb()?;
                if step == 0 {
                    return Err(corrupt("placement delta order"));
                }
                id = id
                    .checked_add(step)
                    .ok_or_else(|| corrupt("placement delta overflow"))?;
                push_id(&mut runs, id)?;
            }
        }
        BITSET => {
            let base = c.uleb()?;
            let span = c.uleb()?;
            if base == 0 || span == 0 || span > remaining(c) {
                return Err(corrupt("placement bitset shape"));
            }
            let bytes = c.take(span as usize)?;
            if bytes[0] & 1 == 0 || bytes[bytes.len() - 1] == 0 {
                return Err(corrupt("placement bitset bounds"));
            }
            for (k, &byte) in bytes.iter().enumerate() {
                for bit in 0..8u64 {
                    if byte & (1 << bit) != 0 {
                        let id = base
                            .checked_add(8 * k as u64 + bit)
                            .ok_or_else(|| corrupt("placement bitset overflow"))?;
                        push_id(&mut runs, id)?;
                    }
                }
            }
        }
        _ => return Err(corrupt("unknown placement call set tag")),
    }
    Ok(runs)
}

/// Union of two call sets. Overlap means one call was counted twice.
pub(super) fn union(a: &[(u64, u64)], b: &[(u64, u64)]) -> Result<Runs> {
    let mut out: Runs = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() || j < b.len() {
        let next = if j == b.len() || (i < a.len() && a[i].0 < b[j].0) {
            i += 1;
            a[i - 1]
        } else {
            j += 1;
            b[j - 1]
        };
        match out.last_mut() {
            Some(last) if last.1 > next.0 => return Err(corrupt("placement call set overlap")),
            Some(last) if last.1 == next.0 => last.1 = next.1,
            _ => out.push(next),
        }
    }
    Ok(out)
}

/// One string node's complete row: `(pointer, calls)` in strictly increasing
/// pointer byte order. Pointers are front-coded against the previous entry.
pub(super) fn encode_row(entries: &[(String, Runs)]) -> Result<Vec<u8>> {
    if entries.is_empty() {
        return Err(corrupt("empty placement row"));
    }
    let mut out = Vec::new();
    put_uleb(entries.len() as u64, &mut out);
    let mut prev: &[u8] = &[];
    for (i, (pointer, runs)) in entries.iter().enumerate() {
        let p = pointer.as_bytes();
        if i > 0 && p <= prev {
            return Err(corrupt("placement pointer order"));
        }
        let shared = p.iter().zip(prev).take_while(|(a, b)| a == b).count();
        put_uleb(shared as u64, &mut out);
        put_uleb((p.len() - shared) as u64, &mut out);
        out.extend_from_slice(&p[shared..]);
        encode_call_set(runs, &mut out)?;
        prev = p;
    }
    Ok(out)
}

pub(super) fn decode_row(bytes: &[u8]) -> Result<Vec<(String, Runs)>> {
    let mut c = Cursor::new(bytes);
    let n = c.uleb()?;
    if n == 0 || n > bytes.len() as u64 {
        return Err(corrupt("placement row count"));
    }
    let mut out: Vec<(String, Runs)> = Vec::with_capacity(n as usize);
    let mut prev: Vec<u8> = Vec::new();
    for i in 0..n {
        let shared = usize::try_from(c.uleb()?).map_err(|_| corrupt("placement prefix"))?;
        let len = usize::try_from(c.uleb()?).map_err(|_| corrupt("placement suffix"))?;
        let suffix = c.take(len)?;
        if shared > prev.len()
            || (i == 0 && shared != 0)
            // Canonical front coding: the shared prefix is maximal.
            || (shared < prev.len() && suffix.first() == Some(&prev[shared]))
        {
            return Err(corrupt("placement pointer prefix"));
        }
        let mut p = prev[..shared].to_vec();
        p.extend_from_slice(suffix);
        if i > 0 && p <= prev {
            return Err(corrupt("placement pointer order"));
        }
        let runs = decode_call_set(&mut c)?;
        let pointer =
            String::from_utf8(p.clone()).map_err(|_| corrupt("placement pointer UTF-8"))?;
        out.push((pointer, runs));
        prev = p;
    }
    c.finish()?;
    Ok(out)
}

// ---------------------------------------------------------------- build

/// Workspace budget for each of the edge cache and the open-run map.
const BUDGET: usize = catalog::WORKSPACE;

/// Search-equivalent path step for one task (see search.rs `Local::down`).
enum Step {
    None,
    Key(Rc<[Edge]>, usize),
    Index(u64),
}
struct Task {
    id: u64,
    /// `Some(base)` while inside a DAG sequence, as `Local::Sequence`.
    base: Option<u64>,
    len: usize,
    step: Step,
}

struct Walker<'t, 'a, 'b> {
    tx: &'t Tx<'a, 'b>,
    cache: HashMap<u64, (u8, Rc<[Edge]>)>,
    cache_used: usize,
    open: HashMap<u64, HashMap<Box<str>, (u64, u64)>>,
    open_used: usize,
    sorter: Sorter,
}

/// Sorter key: node, escaped pointer, terminator, run start. Value: run end.
/// The escaping matches `paged::string_key`, so byte order equals pointer order.
fn push_run(sorter: &mut Sorter, node: u64, pointer: &str, run: (u64, u64)) -> Result<()> {
    let mut k = Vec::with_capacity(pointer.len() + 18);
    k.extend_from_slice(&node.to_be_bytes());
    for b in pointer.bytes() {
        if b == 0 {
            k.extend_from_slice(&[0, 255]);
        } else {
            k.push(b);
        }
    }
    k.extend_from_slice(&[0, 0]);
    k.extend_from_slice(&run.0.to_be_bytes());
    sorter.push(k, run.1.to_be_bytes().to_vec())
}

fn parse_run(k: &[u8], v: &[u8]) -> Result<(u64, String, (u64, u64))> {
    if k.len() < 18 {
        return Err(corrupt("placement sort key"));
    }
    let node = number(&k[..8])?;
    let mut p = Vec::new();
    let mut i = 8;
    loop {
        match k.get(i..i + 2) {
            Some([0, 0]) => break,
            Some([0, 255]) => {
                p.push(0);
                i += 2;
            }
            Some([b, _]) if *b != 0 => {
                p.push(*b);
                i += 1;
            }
            _ => return Err(corrupt("placement sort key escape")),
        }
    }
    let start = number(
        k.get(i + 2..)
            .ok_or_else(|| corrupt("placement sort key"))?,
    )?;
    let pointer = String::from_utf8(p).map_err(|_| corrupt("placement pointer UTF-8"))?;
    Ok((node, pointer, (start, number(v)?)))
}

impl Walker<'_, '_, '_> {
    /// Kind and forward edges exactly as `catalog::forward` decodes them.
    fn node(&mut self, id: u64) -> Result<(u8, Rc<[Edge]>)> {
        if let Some((kind, edges)) = self.cache.get(&id) {
            return Ok((*kind, edges.clone()));
        }
        let kind = catalog::node_tx(self.tx, id)?.kind;
        let edges: Rc<[Edge]> = if kind == 4 {
            Rc::from([])
        } else {
            let count = self
                .tx
                .get(&key(b'p', &[id]))?
                .ok_or_else(|| corrupt("unindexed node"))?;
            let edges = lookup_blocks::EdgeRows::new(self.tx.prefix(&key(b'P', &[id]))?)
                .map(|r| {
                    let (k, v) = r?;
                    lookup_codec::decode_forward(&k, &v)
                })
                .collect::<Result<Vec<_>>>()?;
            if number(&count)? != edges.len() as u64 {
                return Err(corrupt("placement edge count"));
            }
            edges.into()
        };
        let cost = 96
            + edges
                .iter()
                .map(|e| match &e.relation {
                    Relation::Field { key, .. } => 64 + key.len(),
                    _ => 64,
                })
                .sum::<usize>();
        if self.cache_used + cost > BUDGET {
            self.cache.clear();
            self.cache_used = 0;
        }
        self.cache_used += cost;
        self.cache.insert(id, (kind, edges.clone()));
        Ok((kind, edges))
    }

    /// Record one placement. Calls arrive in increasing ID order, so a run is
    /// extended or closed; closed runs go to the bounded external sorter.
    fn emit(&mut self, node: u64, pointer: &str, call: u64) -> Result<()> {
        let next = call
            .checked_add(1)
            .ok_or_else(|| Error::ResourceLimit("call ID overflow".into()))?;
        let runs = self.open.entry(node).or_default();
        if let Some(run) = runs.get_mut(pointer) {
            if run.1 > call {
                return Err(corrupt("placement repeated within one call"));
            }
            if run.1 == call {
                run.1 = next;
            } else {
                let closed = std::mem::replace(run, (call, next));
                push_run(&mut self.sorter, node, pointer, closed)?;
            }
            return Ok(());
        }
        runs.insert(pointer.into(), (call, next));
        self.open_used += pointer.len() + 96;
        if self.open_used > BUDGET {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        for (node, runs) in self.open.drain() {
            for (pointer, run) in runs {
                push_run(&mut self.sorter, node, &pointer, run)?;
            }
        }
        self.open_used = 0;
        Ok(())
    }

    /// Visible-edge DFS from one input root; same visibility and coordinate
    /// rules as search (`positions::edges`, `Local::down`, `Local::pointer`).
    fn call(&mut self, call: u64, root: u64) -> Result<()> {
        let mut path = String::new();
        let mut stack = vec![Task {
            id: root,
            base: None,
            len: 0,
            step: Step::None,
        }];
        while let Some(task) = stack.pop() {
            path.truncate(task.len);
            match &task.step {
                Step::None => {}
                Step::Key(edges, i) => {
                    let Relation::Field { key, .. } = &edges[*i].relation else {
                        return Err(corrupt("placement field step"));
                    };
                    path.push('/');
                    for ch in key.chars() {
                        match ch {
                            '~' => path.push_str("~0"),
                            '/' => path.push_str("~1"),
                            c => path.push(c),
                        }
                    }
                }
                Step::Index(n) => {
                    path.push('/');
                    write!(path, "{n}").expect("writing to a String");
                }
            }
            let (kind, edges) = self.node(task.id)?;
            if kind == 4 {
                if task.base.is_some() {
                    return Err(corrupt("placement string inside a sequence"));
                }
                self.emit(task.id, &path, call)?;
                continue;
            }
            let here = path.len();
            let overflow = || corrupt("array offset overflow");
            for (i, e) in edges.iter().enumerate().rev() {
                if !e.relation.visible() {
                    continue;
                }
                let (base, step) = match (task.base, &e.relation) {
                    (None, Relation::Field { .. }) => (None, Step::Key(edges.clone(), i)),
                    (None, Relation::Flat { index }) => (None, Step::Index(*index)),
                    (None, Relation::Array { .. }) => (Some(0), Step::None),
                    (Some(b), Relation::Inner { base, .. }) => {
                        (Some(b.checked_add(*base).ok_or_else(overflow)?), Step::None)
                    }
                    (Some(b), Relation::Leaf { index }) => (
                        None,
                        Step::Index(b.checked_add(*index).ok_or_else(overflow)?),
                    ),
                    _ => return Err(corrupt("placement coordinate type")),
                };
                stack.push(Task {
                    id: e.child,
                    base,
                    len: here,
                    step,
                });
            }
        }
        Ok(())
    }

    fn finish(mut self) -> Result<Sorted> {
        self.flush()?;
        self.sorter.finish()
    }
}

fn merge_rows(
    old: Vec<(String, Runs)>,
    new: Vec<(String, Runs)>,
    added: &mut u64,
) -> Result<Vec<(String, Runs)>> {
    let mut out = Vec::with_capacity(old.len() + new.len());
    let mut a = old.into_iter().peekable();
    let mut b = new.into_iter().peekable();
    loop {
        let next = match (a.peek(), b.peek()) {
            (None, None) => break,
            (Some(_), None) => a.next().unwrap(),
            (None, Some(_)) => {
                *added += 1;
                b.next().unwrap()
            }
            (Some(x), Some(y)) => match x.0.cmp(&y.0) {
                std::cmp::Ordering::Less => a.next().unwrap(),
                std::cmp::Ordering::Greater => {
                    *added += 1;
                    b.next().unwrap()
                }
                std::cmp::Ordering::Equal => {
                    let (p, x) = a.next().unwrap();
                    let (_, y) = b.next().unwrap();
                    (p, union(&x, &y)?)
                }
            },
        };
        out.push(next);
    }
    Ok(out)
}

fn write_row(
    tx: &mut Tx<'_, '_>,
    node: u64,
    entries: Vec<(String, Runs)>,
    totals: &mut catalog::Totals,
) -> Result<()> {
    let k = key(b'V', &[node]);
    let rows = match tx.get(&k)? {
        None => {
            totals.placement_rows += 1;
            totals.placement_pairs += entries.len() as u64;
            entries
        }
        Some(old) => merge_rows(decode_row(&old)?, entries, &mut totals.placement_pairs)?,
    };
    tx.put(&k, &encode_row(&rows)?)
}

/// Build or extend placement rows for one generation's newly indexed calls.
/// Runs after the generation's forward edges are in `tx`; existing rows for
/// shared nodes from earlier generations are merged and rewritten.
pub(super) fn build(
    tx: &mut Tx<'_, '_>,
    roots: &mut [(u64, u64)],
    totals: &mut catalog::Totals,
) -> Result<()> {
    roots.sort_unstable();
    let mut walker = Walker {
        tx,
        cache: HashMap::new(),
        cache_used: 0,
        open: HashMap::new(),
        open_used: 0,
        sorter: Sorter::new(catalog::WORKSPACE)?,
    };
    for &(call, root) in roots.iter() {
        walker.call(call, root)?;
    }
    let sorted = walker.finish()?;
    let mut node = None;
    let mut entries: Vec<(String, Runs)> = Vec::new();
    for row in sorted {
        let (k, v) = row?;
        let (n, pointer, (s, e)) = parse_run(&k, &v)?;
        if node != Some(n) {
            if let Some(prev) = node {
                write_row(tx, prev, std::mem::take(&mut entries), totals)?;
            }
            node = Some(n);
        }
        match entries.last_mut() {
            Some((p, runs)) if *p == pointer => {
                let last = runs.last_mut().expect("entries always hold a run");
                if last.1 > s {
                    return Err(corrupt("placement run overlap"));
                }
                if last.1 == s {
                    last.1 = e;
                } else {
                    runs.push((s, e));
                }
            }
            _ => entries.push((pointer, vec![(s, e)])),
        }
    }
    if let Some(prev) = node {
        write_row(tx, prev, entries, totals)?;
    }
    Ok(())
}

/// A decoded `V` row: `(pointer, calls)` entries in pointer order.
pub(super) type Row = Vec<(String, Runs)>;

/// One string node's placements as stored, or `None` when the node is not
/// reachable from any input root. Also returns the value bytes read.
pub(super) fn row(view: &View, node: u64) -> Result<Option<(Row, usize)>> {
    view.get(&key(b'V', &[node]))?
        .map(|v| Ok((decode_row(&v)?, v.len())))
        .transpose()
}

#[cfg(test)]
pub(super) fn expand(runs: &[(u64, u64)]) -> Vec<u64> {
    runs.iter().flat_map(|&(s, e)| s..e).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn runs(ids: &[u64]) -> Runs {
        let mut out = Vec::new();
        for &id in ids {
            push_id(&mut out, id).unwrap();
        }
        out
    }
    fn encoded(ids: &[u64]) -> Vec<u8> {
        let mut out = Vec::new();
        encode_call_set(&runs(ids), &mut out).unwrap();
        out
    }
    fn roundtrip(ids: &[u64]) {
        let bytes = encoded(ids);
        let mut c = Cursor::new(&bytes);
        assert_eq!(expand(&decode_call_set(&mut c).unwrap()), ids, "{ids:?}");
        c.finish().unwrap();
    }

    #[test]
    fn each_encoding_wins_where_it_should_and_ties_prefer_interval() {
        assert_eq!(encoded(&(1..=1000).collect::<Vec<_>>())[0], INTERVAL);
        // One ID: interval 4 bytes, delta 3, bitset 4.
        assert_eq!(encoded(&[5])[0], DELTA);
        let dense: Vec<u64> = (1..=400).filter(|x| x % 3 != 0).collect();
        assert_eq!(encoded(&dense)[0], BITSET);
        assert_eq!(encoded(&[1, 1_000, 1_000_000, 1_000_000_000])[0], DELTA);
        // [1, 2]: all three encodings take 4 bytes; interval wins the tie.
        let r = runs(&[1, 2]);
        assert_eq!((interval_len(&r), delta_len(&r), bitset_len(&r)), (4, 4, 4));
        assert_eq!(encoded(&[1, 2])[0], INTERVAL);
        // Computed sizes equal the bytes actually written, for every choice.
        for ids in [vec![5], vec![1, 2], dense, vec![1, 1_000, 1_000_000]] {
            let r = runs(&ids);
            let size = interval_len(&r).min(delta_len(&r)).min(bitset_len(&r));
            assert_eq!(encoded(&ids).len() as u128, size, "{ids:?}");
        }
    }

    #[test]
    fn call_sets_roundtrip_across_shapes_and_extremes() {
        for ids in [
            vec![1],
            vec![u64::MAX - 1],
            vec![1, u64::MAX - 1],
            vec![7, 8, 9, 20, 21, 4_000_000],
            (1..=64).collect(),
            (1..=200).step_by(2).collect(),
            (9..=17).collect(),
            vec![u64::MAX - 3, u64::MAX - 2, u64::MAX - 1],
        ] {
            roundtrip(&ids);
        }
        // Every subset of 1..=12 exercises all three encodings and run edges.
        for mask in 1u32..(1 << 12) {
            let ids: Vec<u64> = (0..12)
                .filter(|b| mask & (1 << b) != 0)
                .map(|b| b + 1)
                .collect();
            roundtrip(&ids);
        }
    }

    #[test]
    fn huge_runs_and_spans_never_allocate_by_id_count() {
        // One run of 2^60 calls is a few bytes and decodes to one run.
        let r = vec![(1, 1 << 60)];
        let mut bytes = Vec::new();
        encode_call_set(&r, &mut bytes).unwrap();
        assert_eq!(bytes[0], INTERVAL);
        assert!(bytes.len() < 16);
        assert_eq!(decode_call_set(&mut Cursor::new(&bytes)).unwrap(), r);
        // Two IDs 2^60 apart choose delta without sizing a dense bitmap.
        assert_eq!(encoded(&[1, 1 << 60])[0], DELTA);
        roundtrip(&[1, 1 << 60]);
    }

    #[test]
    fn union_coalesces_and_rejects_overlap() {
        assert_eq!(union(&[(1, 3)], &[(3, 5)]).unwrap(), vec![(1, 5)]);
        assert_eq!(
            union(&[(1, 2), (9, 10)], &[(4, 6)]).unwrap(),
            vec![(1, 2), (4, 6), (9, 10)]
        );
        assert!(union(&[(1, 5)], &[(4, 6)]).is_err());
        assert!(union(&[(1, 2)], &[(1, 2)]).is_err());
    }

    #[test]
    fn rows_roundtrip_and_reject_bad_input() {
        let entries = vec![
            (String::new(), runs(&[1])),
            ("/messages/0/content".into(), runs(&[1, 2, 3])),
            ("/messages/1/content".into(), runs(&[5])),
            (
                "/messages/10".into(),
                runs(&(1..=300).filter(|x| x % 2 == 1).collect::<Vec<_>>()),
            ),
            ("/z/中文~0~1\0".into(), runs(&[u64::MAX - 1])),
        ];
        let bytes = encode_row(&entries).unwrap();
        assert_eq!(decode_row(&bytes).unwrap(), entries);
        assert!(encode_row(&[]).is_err());
        let a = || runs(&[1]);
        assert!(encode_row(&[("/a".into(), a()), ("/a".into(), a())]).is_err());
        assert!(encode_row(&[("/b".into(), a()), ("/a".into(), a())]).is_err());
        assert!(encode_row(&[("/a".into(), vec![])]).is_err());
        assert!(encode_row(&[("/a".into(), vec![(0, 1)])]).is_err());
        assert!(encode_row(&[("/a".into(), vec![(1, 3), (3, 4)])]).is_err());
        assert!(encode_row(&[("/a".into(), vec![(2, 2)])]).is_err());
    }

    #[test]
    fn malformed_rows_are_rejected_without_panics() {
        let good = encode_row(&[
            ("/a".into(), runs(&[1, 2, 3, 9])),
            ("/ab".into(), runs(&[7])),
        ])
        .unwrap();
        for len in 0..good.len() {
            assert!(decode_row(&good[..len]).is_err(), "truncated at {len}");
        }
        let mut long = good.clone();
        long.push(0);
        assert!(decode_row(&long).is_err());
        // Layout: count, then per entry shared, suffix len, suffix, call set.
        for bytes in [
            vec![],
            vec![0],                                      // zero entries
            vec![1, 1, 0, DELTA, 1, 1],                   // first entry shares a prefix
            vec![1, 0, 1, b'a', 9, 1, 1],                 // unknown tag
            vec![1, 0, 1, b'a', DELTA, 0],                // zero delta count
            vec![1, 0, 1, b'a', DELTA, 2, 1, 0],          // repeated ID
            vec![1, 0, 1, b'a', DELTA, 1, 0],             // ID 0
            vec![1, 0, 1, b'a', INTERVAL, 0],             // zero runs
            vec![1, 0, 1, b'a', INTERVAL, 1, 0, 3],       // starts at 0
            vec![1, 0, 1, b'a', INTERVAL, 1, 1, 0],       // empty run
            vec![1, 0, 1, b'a', INTERVAL, 2, 1, 2, 0, 2], // adjacent runs
            vec![1, 0, 1, b'a', BITSET, 0, 1, 1],         // base 0
            vec![1, 0, 1, b'a', BITSET, 1, 0],            // zero span
            vec![1, 0, 1, b'a', BITSET, 1, 1, 2],         // base bit unset
            vec![1, 0, 1, b'a', BITSET, 1, 2, 1, 0],      // trailing zero byte
            vec![1, 0, 1, b'a', BITSET, 1, 9, 1],         // span past end
            vec![1, 0, 1, 0xff, DELTA, 1, 1],             // invalid UTF-8
            // second pointer equal to the first, or not maximal, or smaller
            vec![2, 0, 1, b'a', DELTA, 1, 1, 1, 0, DELTA, 1, 2],
            vec![2, 0, 1, b'a', DELTA, 1, 1, 0, 1, b'a', DELTA, 1, 2],
            vec![2, 0, 1, b'b', DELTA, 1, 1, 0, 1, b'a', DELTA, 1, 2],
            vec![
                0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2,
            ],
        ] {
            assert!(decode_row(&bytes).is_err(), "{bytes:?}");
        }
    }

    #[test]
    fn sort_keys_roundtrip_pointers_with_nul_and_preserve_order() {
        let mut s = Sorter::new(1 << 20).unwrap();
        for (node, p, start) in [(2, "/b", 3), (1, "/a\0z", 1), (1, "/a", 9), (1, "/a", 2)] {
            push_run(&mut s, node, p, (start, start + 1)).unwrap();
        }
        let got: Vec<_> = s
            .finish()
            .unwrap()
            .map(|r| {
                let (k, v) = r.unwrap();
                parse_run(&k, &v).unwrap()
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (1, "/a".to_string(), (2, 3)),
                (1, "/a".to_string(), (9, 10)),
                (1, "/a\0z".to_string(), (1, 2)),
                (2, "/b".to_string(), (3, 4)),
            ]
        );
    }
}
