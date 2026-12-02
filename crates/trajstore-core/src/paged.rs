//! Bounded-cache, transactional byte-key storage for derived indexes and spill.
//! Payload segments and the commit chain remain the source of truth.
use crate::{Result, error::corrupt};
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::{collections::BTreeMap, path::Path, sync::Arc};

pub(crate) const DATA: TableDefinition<&[u8], &[u8]> = TableDefinition::new("entries");
type ReadTable = redb::ReadOnlyTable<&'static [u8], &'static [u8]>;
type Range = redb::Range<'static, &'static [u8], &'static [u8]>;
pub(crate) type Row = Result<(Vec<u8>, Vec<u8>)>;

fn err(e: impl std::fmt::Display) -> crate::Error {
    corrupt(format!("paged index: {e}"))
}

#[derive(Clone)]
pub(crate) struct View(Arc<ReadTable>);
impl View {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.0.get(key).map_err(err)?.map(|v| v.value().to_vec()))
    }
    pub fn range(&self, start: &[u8], end: &[u8]) -> Result<Cursor> {
        Ok(Cursor::Disk(Box::new(
            self.0.range(start..end).map_err(err)?,
        )))
    }
    pub fn prefix(&self, prefix: &[u8]) -> Result<Cursor> {
        self.range(prefix, &prefix_end(prefix)?)
    }
    pub fn floor(&self, start: &[u8], key: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        self.0
            .range(start..=key)
            .map_err(err)?
            .next_back()
            .map(|r| {
                r.map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                    .map_err(err)
            })
            .transpose()
    }
}

pub(crate) enum Cursor {
    Disk(Box<Range>),
    Memory(std::collections::btree_map::IntoIter<Vec<u8>, Vec<u8>>),
}
impl Iterator for Cursor {
    type Item = Row;
    fn next(&mut self) -> Option<Row> {
        match self {
            Self::Disk(r) => r.next().map(|r| {
                r.map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                    .map_err(err)
            }),
            Self::Memory(r) => r.next().map(Ok),
        }
    }
}

pub(crate) struct Disk {
    db: Database,
    view: View,
    pub cache_budget: usize,
}
impl Disk {
    pub fn open(path: &Path, cache_budget: usize) -> Result<Self> {
        let db = Database::builder()
            .set_cache_size(cache_budget)
            .create(path)
            .map_err(err)?;
        let tx = db.begin_write().map_err(err)?;
        {
            tx.open_table(DATA).map_err(err)?;
        }
        tx.commit().map_err(err)?;
        let view = View(Arc::new(
            db.begin_read()
                .map_err(err)?
                .open_table(DATA)
                .map_err(err)?,
        ));
        Ok(Self {
            db,
            view,
            cache_budget,
        })
    }
    pub fn view(&self) -> View {
        self.view.clone()
    }
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.view.get(key)
    }
    pub fn update<T>(&mut self, action: impl FnOnce(&mut Write<'_, '_>) -> Result<T>) -> Result<T> {
        let tx = self.db.begin_write().map_err(err)?;
        let result = {
            let mut table = tx.open_table(DATA).map_err(err)?;
            action(&mut Write(&mut table))?
        };
        tx.commit().map_err(err)?;
        self.view = View(Arc::new(
            self.db
                .begin_read()
                .map_err(err)?
                .open_table(DATA)
                .map_err(err)?,
        ));
        Ok(result)
    }
}

pub(crate) struct Write<'a, 'tx>(&'a mut redb::Table<'tx, &'static [u8], &'static [u8]>);
impl Write<'_, '_> {
    pub fn last(&self, prefix: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let end = prefix_end(prefix)?;
        self.0
            .range(prefix..end.as_slice())
            .map_err(err)?
            .next_back()
            .map(|r| {
                r.map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                    .map_err(err)
            })
            .transpose()
    }
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.0.get(key).map_err(err)?.map(|v| v.value().to_vec()))
    }
    /// Rows under `prefix` as they stand inside this transaction. Collected,
    /// because the borrow of the table cannot outlive the next write.
    pub fn prefix(&self, prefix: &[u8]) -> Result<Cursor> {
        let end = prefix_end(prefix)?;
        let rows = self
            .0
            .range(prefix..end.as_slice())
            .map_err(err)?
            .map(|r| {
                r.map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                    .map_err(err)
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        Ok(Cursor::Memory(rows.into_iter()))
    }
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.0.insert(key, value).map_err(err)?;
        Ok(())
    }
    #[cfg(test)]
    pub fn remove(&mut self, key: &[u8]) -> Result<()> {
        self.0.remove(key).map_err(err)?;
        Ok(())
    }
    pub fn insert_new(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        if self.0.insert(key, value).map_err(err)?.is_some() {
            return Err(corrupt("duplicate paged index key"));
        }
        Ok(())
    }
}

pub(crate) fn key(tag: u8, numbers: &[u64]) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + numbers.len() * 8);
    k.push(tag);
    for n in numbers {
        k.extend_from_slice(&n.to_be_bytes());
    }
    k
}
pub(crate) fn string_key(tag: u8, values: &[&str]) -> Vec<u8> {
    let mut k = vec![tag];
    for s in values {
        for b in s.bytes() {
            if b == 0 {
                k.extend_from_slice(&[0, 255]);
            } else {
                k.push(b);
            }
        }
        k.extend_from_slice(&[0, 0]);
    }
    k
}
pub(crate) fn prefix_end(prefix: &[u8]) -> Result<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(b) = end.pop() {
        if b != 255 {
            end.push(b + 1);
            return Ok(end);
        }
    }
    Err(corrupt("unbounded byte prefix"))
}
pub(crate) fn number(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(
        bytes
            .try_into()
            .map_err(|_| corrupt("paged integer width"))?,
    ))
}

/// Small workspaces stay in RAM; exceeding the byte budget spills all entries.
/// It never rejects data, drops candidates, or limits output cardinality.
pub(crate) struct SpillMap {
    memory: BTreeMap<Vec<u8>, Vec<u8>>,
    used: usize,
    budget: usize,
    spill: Option<Spill>,
    pub peak_accounted: usize,
}
struct Spill {
    // Drop the transaction and database before removing this owned scratch dir.
    tx: Option<redb::WriteTransaction>,
    db: Database,
    _directory: tempfile::TempDir,
}
impl SpillMap {
    pub fn new(budget: usize) -> Self {
        Self {
            memory: BTreeMap::new(),
            used: 0,
            budget,
            spill: None,
            peak_accounted: 0,
        }
    }
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        if let Some(s) = &self.spill {
            if let Some(tx) = &s.tx {
                let t = tx.open_table(DATA).map_err(err)?;
                return Ok(t.get(key).map_err(err)?.map(|v| v.value().to_vec()));
            }
            let t =
                s.db.begin_read()
                    .map_err(err)?
                    .open_table(DATA)
                    .map_err(err)?;
            return Ok(t.get(key).map_err(err)?.map(|v| v.value().to_vec()));
        }
        Ok(self.memory.get(key).cloned())
    }
    pub fn contains(&self, key: &[u8]) -> Result<bool> {
        Ok(self.get(key)?.is_some())
    }
    pub fn insert(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
        if self.spill.is_none() {
            let old = self
                .memory
                .get(&key)
                .map_or(0, |v| key.len() + v.len() + 96);
            let cost = key.len() + value.len() + 96;
            if self.used.saturating_sub(old).saturating_add(cost) <= self.budget {
                self.used = self.used - old + cost;
                self.peak_accounted = self.peak_accounted.max(self.used);
                self.memory.insert(key, value);
                return Ok(());
            }
            let directory = tempfile::tempdir()?;
            let db = Database::builder()
                .set_cache_size(2 * 1024 * 1024)
                .create(directory.path().join("spill.redb"))
                .map_err(err)?;
            let mut tx = db.begin_write().map_err(err)?;
            tx.set_durability(redb::Durability::None).map_err(err)?;
            {
                let mut t = tx.open_table(DATA).map_err(err)?;
                for (k, v) in std::mem::take(&mut self.memory) {
                    t.insert(k.as_slice(), v.as_slice()).map_err(err)?;
                }
            }
            self.used = 0;
            self.spill = Some(Spill {
                tx: Some(tx),
                db,
                _directory: directory,
            });
        }
        let s = self.spill.as_mut().unwrap();
        if s.tx.is_none() {
            let mut tx = s.db.begin_write().map_err(err)?;
            tx.set_durability(redb::Durability::None).map_err(err)?;
            s.tx = Some(tx);
        }
        s.tx.as_ref()
            .unwrap()
            .open_table(DATA)
            .map_err(err)?
            .insert(key.as_slice(), value.as_slice())
            .map_err(err)?;
        Ok(())
    }
    pub fn prefix(&mut self, prefix: &[u8]) -> Result<Cursor> {
        let end = prefix_end(prefix)?;
        if let Some(s) = &mut self.spill {
            if let Some(tx) = s.tx.take() {
                tx.commit().map_err(err)?;
            }
            let t =
                s.db.begin_read()
                    .map_err(err)?
                    .open_table(DATA)
                    .map_err(err)?;
            return Ok(Cursor::Disk(Box::new(
                t.range(prefix..end.as_slice()).map_err(err)?,
            )));
        }
        Ok(Cursor::Memory(
            self.memory
                .range(prefix.to_vec()..end)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect::<BTreeMap<_, _>>()
                .into_iter(),
        ))
    }
    pub fn seek(&self, start: &[u8], end: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if let Some(s) = &self.spill {
            if let Some(tx) = &s.tx {
                let t = tx.open_table(DATA).map_err(err)?;
                return t
                    .range(start..end)
                    .map_err(err)?
                    .next()
                    .map(|r| {
                        r.map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                            .map_err(err)
                    })
                    .transpose();
            }
            let t =
                s.db.begin_read()
                    .map_err(err)?
                    .open_table(DATA)
                    .map_err(err)?;
            return t
                .range(start..end)
                .map_err(err)?
                .next()
                .map(|r| {
                    r.map(|(k, v)| (k.value().to_vec(), v.value().to_vec()))
                        .map_err(err)
                })
                .transpose();
        }
        Ok(self
            .memory
            .range(start.to_vec()..end.to_vec())
            .next()
            .map(|(k, v)| (k.clone(), v.clone())))
    }
    #[cfg(test)]
    pub fn spilled(&self) -> bool {
        self.spill.is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn spill_preserves_order_updates_and_snapshot_reads() {
        let mut map = SpillMap::new(128);
        for i in (0..300).rev() {
            map.insert(key(b'x', &[i]), i.to_be_bytes().to_vec())
                .unwrap();
        }
        assert!(map.spilled());
        let snapshot = map.prefix(b"x").unwrap();
        map.insert(key(b'x', &[1]), 999u64.to_be_bytes().to_vec())
            .unwrap();
        let rows = snapshot.collect::<Result<Vec<_>>>().unwrap();
        assert_eq!(rows.len(), 300);
        assert_eq!(number(&rows[1].1).unwrap(), 1);
        assert_eq!(
            number(&map.get(&key(b'x', &[1])).unwrap().unwrap()).unwrap(),
            999
        );
        assert!(map.peak_accounted <= 128);
    }
}
