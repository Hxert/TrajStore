use crate::{
    Error, Result,
    api::*,
    codec::{Value, sha, write_string},
    error::corrupt,
    format::{self, FileKind, FileReader, Location, Page},
    journal::{self, IndexState, Manifest, StoreFormat},
    node::{Body, Node},
    paged::{self, SpillMap, key, number, string_key},
    positions::{self, IndexRecord},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
#[cfg(test)]
use std::collections::BTreeSet;
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
};
use uuid::Uuid;

#[path = "analytics.rs"]
mod analytics;
#[path = "cache.rs"]
mod cache;
#[path = "catalog.rs"]
mod catalog;
#[path = "index_repack.rs"]
mod index_repack;
#[path = "lookup_blocks.rs"]
mod lookup_blocks;
#[path = "lookup_codec.rs"]
mod lookup_codec;
#[path = "placements.rs"]
mod placements;
#[cfg(test)]
#[path = "store_regression.rs"]
mod regression;
#[path = "search.rs"]
mod search;
#[path = "text_index.rs"]
mod text_index;
#[path = "workload.rs"]
mod workload;

#[derive(Default, Copy, Clone)]
struct ReadCounters {
    pages: u64,
    hits: u64,
    stored: u64,
    decoded: u64,
    node_decodes: u64,
    node_hits: u64,
}

#[cfg(test)]
mod collision_test {
    use super::*;
    #[test]
    fn hash_bucket_candidate_requires_full_body_equality() {
        let tmp = tempfile::tempdir().unwrap();
        let mut store = Store::create(tmp.path().join("s"), Options::default()).unwrap();
        let first = CanonicalCall::from_json(br#"{"source":"test","trajectory_key":"t","call_key":"a","source_sequence":0,"valid":true,"input":["old"],"output":null,"metadata":{}}"#).unwrap();
        store.append_batch([Ok(first)]).unwrap();
        let old = (1..=store.manifest.max_node)
            .map(|id| store.node_meta(id).unwrap())
            .find(|n| n.kind == 4)
            .unwrap();
        let digest = Body::String("new".into())
            .fingerprint(|_| unreachable!())
            .unwrap();
        // Inject an unequal candidate into the collision bucket, without weakening SHA-256.
        let mut key = catalog::intern_key(old.trajectory, 4, &digest);
        key.extend_from_slice(&old.id.to_be_bytes());
        store.catalog.disk.update(|tx| tx.put(&key, &[])).unwrap();
        let second = CanonicalCall::from_json(br#"{"source":"test","trajectory_key":"t","call_key":"b","source_sequence":1,"valid":true,"input":["new"],"output":null,"metadata":{}}"#).unwrap();
        store.append_batch([Ok(second)]).unwrap();
        assert_eq!(
            store.restore_bytes(CallId(1), Field::Input).unwrap(),
            br#"["old"]"#
        );
        assert_eq!(
            store.restore_bytes(CallId(2), Field::Input).unwrap(),
            br#"["new"]"#
        );
        store.catalog.disk.update(|tx| tx.remove(&key)).unwrap();
        store.verify().unwrap();
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeMeta {
    id: u64,
    trajectory: u64,
    kind: u8,
    digest: [u8; 32],
    location: Location,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CallRecord {
    meta: CallMetadata,
    trajectory: u64,
    roots: [u64; 3],
    lengths: [u64; 3],
    hashes: [[u8; 32]; 3],
}
#[derive(Serialize, Deserialize)]
#[serde(tag = "table", content = "record", deny_unknown_fields)]
enum CatalogRecord {
    Node(NodeMeta),
    Call(Box<CallRecord>),
}

/// Scope-filtered `(call, projection)` rows, streamed without decoding call records.
type ScopedRows = Box<dyn Iterator<Item = Result<(CallId, lookup_codec::ScopeRow)>>>;

/// Resolved scope predicate over fixed-width projection rows. The trajectory
/// domain is resolved once to a set of trajectory IDs; `None` selects all.
struct ScopeFilter {
    domain: Option<HashSet<u64>>,
    min_sequence: Option<u64>,
    max_sequence: Option<u64>,
    valid_only: bool,
}
impl ScopeFilter {
    fn admits(&self, row: &lookup_codec::ScopeRow) -> bool {
        self.domain
            .as_ref()
            .is_none_or(|ids| ids.contains(&row.trajectory))
            && self.min_sequence.is_none_or(|n| row.source_sequence >= n)
            && self.max_sequence.is_none_or(|n| row.source_sequence <= n)
            && (!self.valid_only || row.valid)
    }
}

/// One owner operates a store at a time. The lock protects publication/recovery.
pub struct Store {
    root: PathBuf,
    format: StoreFormat,
    manifest: Manifest,
    last_commit_sha: [u8; 32],
    mode: OpenMode,
    _lock: File,
    log: File,
    failed: bool,
    readers: HashMap<Uuid, FileReader>,
    catalog: catalog::Catalog,
    cache: cache::ReadCache,
    page_cache_budget_bytes: usize,
    read_counters: ReadCounters,
    // A generation-bound, lazy cache; absence must never mean an empty answer.
    analytical: Option<analytics::Indexes>,
}

impl Store {
    pub fn create(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        options.validate()?;
        let path = path.as_ref();
        fs::create_dir(path).map_err(|e| {
            if e.kind() == io::ErrorKind::AlreadyExists {
                Error::Conflict("create destination already exists".into())
            } else {
                e.into()
            }
        })?;
        let root = path.canonicalize()?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(root.join("LOCK"))?;
        lock.try_lock().map_err(|_| Error::StoreBusy)?;
        lock.sync_all()?;
        for name in [
            "segments",
            "catalogs",
            "indexes",
            "manifests",
            "text_indexes",
        ] {
            fs::create_dir(root.join(name))?;
        }
        let (format, format_sha) = journal::create_format(&root, options)?;
        let mut log = OpenOptions::new()
            .read(true)
            .append(true)
            .create_new(true)
            .open(root.join("commit.log"))?;
        log.sync_all()?;
        format::sync_dir(&root)?;
        format::sync_dir(
            root.parent()
                .ok_or_else(|| Error::InvalidInput("store has no parent".into()))?,
        )?;
        let manifest = Manifest {
            generation: 1,
            store_uuid: format.uuid,
            format_sha256: format_sha,
            files: Vec::new(),
            max_node: 0,
            max_call: 0,
            max_trajectory: 0,
            search_index: Some(IndexState {
                version: 1,
                max_node: 0,
                max_call: 0,
            }),
            text_index: format
                .options
                .text_index
                .then_some(journal::TextIndexState {
                    version: 1,
                    max_node: 0,
                    strings: 0,
                }),
        };
        journal::publish(&root, &format, &manifest, [0; 32], &mut log)?;
        drop(log);
        drop(lock);
        Self::open(root, OpenMode::Append)
    }

    pub fn open(path: impl AsRef<Path>, mode: OpenMode) -> Result<Self> {
        Self::open_with_index_cache_budget(path, mode, catalog::INDEX_CACHE)
    }

    /// Open with a runtime lookup-page cache budget. Payload and analytics caches
    /// are accounted separately; this does not change the persisted format.
    pub fn open_with_index_cache_budget(
        path: impl AsRef<Path>,
        mode: OpenMode,
        index_cache_bytes: usize,
    ) -> Result<Self> {
        let root = path.as_ref().canonicalize()?;
        let lock = OpenOptions::new()
            .read(true)
            .write(mode == OpenMode::Append)
            .open(root.join("LOCK"))?;
        lock.try_lock().map_err(|_| Error::StoreBusy)?;
        let (format, format_sha) = journal::read_format(&root)?;
        let mut catalog = catalog::Catalog::open_with_cache_budget(&root, index_cache_bytes)?;
        let recovered = journal::recover_with(&root, &format, format_sha, |m, sha| {
            catalog.catch_up(&root, &format, m, sha)
        })?;
        if catalog.totals.generation != recovered.manifest.generation
            || catalog.totals.commit != recovered.last_commit_sha
        {
            return Err(corrupt("paged catalog checkpoint mismatch"));
        }
        catalog.check_files(&root)?;
        let log = OpenOptions::new()
            .read(true)
            .append(mode == OpenMode::Append)
            .open(root.join("commit.log"))?;
        let store = Self {
            root,
            page_cache_budget_bytes: format.options.page_cache_bytes,
            format,
            manifest: recovered.manifest,
            last_commit_sha: recovered.last_commit_sha,
            mode,
            _lock: lock,
            log,
            failed: false,
            readers: HashMap::new(),
            catalog,
            cache: cache::ReadCache::default(),
            read_counters: ReadCounters::default(),
            analytical: None,
        };

        if mode == OpenMode::Append && store.log.metadata()?.len() != recovered.complete_bytes {
            store.log.set_len(recovered.complete_bytes)?;
            store.log.sync_all()?;
        }
        Ok(store)
    }

    /// Change only this reader's decoded page/node cache budget, not the store format.
    /// Lookup pages and analytical indexes have separate memory accounting.
    pub fn set_page_cache_budget_bytes(&mut self, bytes: usize) -> Result<()> {
        self.usable()?;
        self.clear_page_cache();
        self.page_cache_budget_bytes = bytes;
        Ok(())
    }

    fn usable(&self) -> Result<()> {
        if self.failed {
            Err(Error::WriterFailed)
        } else {
            Ok(())
        }
    }

    /// Repack the derived index once after bulk ingestion or as offline maintenance.
    /// Requires Append mode and consumes this handle. The exclusive Store lock stays
    /// held through verification, atomic publication and directory synchronization.
    /// Ordinary opens, reads and individual batch commits never trigger a repack.
    pub fn repack_index(self) -> Result<IndexRepackReceipt> {
        self.usable()?;
        if self.mode != OpenMode::Append {
            return Err(Error::InvalidInput(
                "index repack requires append mode".into(),
            ));
        }
        let generation = self.manifest.generation;
        let uuid = self.format.uuid.to_string();
        let Self {
            root,
            _lock: lock,
            log,
            readers,
            catalog,
            cache,
            ..
        } = self;
        // Release all read snapshots/caches and close redb before opening a read-only
        // source. Keep the separate Store lock alive, including on the error path.
        drop((log, readers, catalog, cache));
        let result = index_repack::run(&root, generation, uuid, catalog::INDEX_CACHE);
        drop(lock);
        result
    }

    fn node_meta(&self, id: u64) -> Result<NodeMeta> {
        catalog::node(&self.catalog.view(), id)
    }
    fn call(&self, id: CallId) -> Result<CallRecord> {
        catalog::call(&self.catalog.view(), id)
    }
    /// Complete call records in scope. Callers here need the whole record, so
    /// the projection rows would only add a second lookup per call: a wide
    /// scope reads `C` in one ordered scan, a keyed trajectory reads its `Q`
    /// range. Search uses `scoped_rows`, which never decodes a full record.
    fn scoped_calls(&self, scope: &Scope) -> Result<Box<dyn Iterator<Item = Result<CallRecord>>>> {
        let scope = scope.clone();
        let view = self.catalog.view();
        let rows: Box<dyn Iterator<Item = Result<CallRecord>>> =
            if let (Some(source), Some(rid)) = (&scope.source, &scope.trajectory_key) {
                match catalog::trajectory(&view, source, rid)? {
                    Some((tid, _)) => {
                        let lo = key(b'Q', &[tid, scope.min_sequence.unwrap_or(0), 0]);
                        let hi = paged::prefix_end(&key(
                            b'Q',
                            &[tid, scope.max_sequence.unwrap_or(u64::MAX), u64::MAX],
                        ))?;
                        if lo >= hi {
                            Box::new(std::iter::empty())
                        } else {
                            Box::new(view.range(&lo, &hi)?.map(move |r| {
                                let (_, v) = r?;
                                catalog::call(&view, CallId(number(&v)?))
                            }))
                        }
                    }
                    None => Box::new(std::iter::empty()),
                }
            } else {
                Box::new(view.prefix(b"C")?.map(|r| {
                    let (_, v) = r?;
                    journal::decode(&v)
                }))
            };
        Ok(Box::new(rows.filter_map(move |row| match row {
            Ok(c) if scope.contains(&c.meta) => Some(Ok(c)),
            Ok(_) => None,
            Err(e) => Some(Err(e)),
        })))
    }
    /// Scope enumeration over fixed-width projection rows. Resolves the
    /// trajectory domain once, then filters on `(trajectory, sequence, valid)`
    /// without decoding any complete call record.
    fn scoped_rows(&self, scope: &Scope) -> Result<ScopedRows> {
        let view = self.catalog.view();
        let filter = self.scope_filter(scope)?;
        if scope.trajectory_key.is_some() {
            // Narrow scope: walk only the named trajectories' ordered
            // (sequence, call) ranges, then read each call's projection row.
            let mut tids: Vec<u64> = filter.domain.iter().flatten().copied().collect();
            tids.sort_unstable();
            let lo_seq = scope.min_sequence.unwrap_or(0);
            let hi_seq = scope.max_sequence.unwrap_or(u64::MAX);
            let mut cursors = Vec::with_capacity(tids.len());
            for tid in tids {
                let lo = key(b'Q', &[tid, lo_seq, 0]);
                let hi = paged::prefix_end(&key(b'Q', &[tid, hi_seq, u64::MAX]))?;
                if lo < hi {
                    cursors.push(view.range(&lo, &hi)?);
                }
            }
            let lookup = view.clone();
            return Ok(Box::new(cursors.into_iter().flatten().filter_map(
                move |r| {
                    let row = (|| -> Result<(CallId, lookup_codec::ScopeRow)> {
                        let (_, v) = r?;
                        let id = CallId(number(&v)?);
                        Ok((id, catalog::scope_row(&lookup, id)?))
                    })();
                    match row {
                        Ok((id, row)) if filter.admits(&row) => Some(Ok((id, row))),
                        Ok(_) => None,
                        Err(e) => Some(Err(e)),
                    }
                },
            )));
        }
        Ok(Box::new(catalog::scope_rows(&view)?.filter_map(
            move |r| match r {
                Ok((id, row)) if filter.admits(&row) => Some(Ok((id, row))),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            },
        )))
    }
    /// Trajectory-domain filter shared by both plans. `None` means the whole store.
    fn scope_filter(&self, scope: &Scope) -> Result<ScopeFilter> {
        let view = self.catalog.view();
        let domain = if scope.source.is_none() && scope.trajectory_key.is_none() {
            None
        } else if let (Some(source), Some(rid)) = (&scope.source, &scope.trajectory_key) {
            // One keyed lookup instead of scanning every trajectory row.
            Some(
                catalog::trajectory(&view, source, rid)?
                    .map(|(tid, _)| tid)
                    .into_iter()
                    .collect(),
            )
        } else {
            let mut ids = HashSet::new();
            for row in catalog::trajectories(&view)? {
                let (tid, source, rid) = row?;
                if scope.source.as_ref().is_none_or(|s| s == &source)
                    && scope.trajectory_key.as_ref().is_none_or(|r| r == &rid)
                {
                    ids.insert(tid);
                }
            }
            Some(ids)
        };
        Ok(ScopeFilter {
            domain,
            min_sequence: scope.min_sequence,
            max_sequence: scope.max_sequence,
            valid_only: scope.valid_only,
        })
    }

    fn page(&mut self, loc: Location) -> Result<Arc<Page>> {
        if let Some(page) = self.cache.page(loc.file, loc.page) {
            self.read_counters.hits += 1;
            return Ok(page);
        }
        if !self.readers.contains_key(&loc.file) {
            let desc: format::FileRef = journal::decode(
                &self
                    .catalog
                    .view()
                    .get(&catalog::file_key(loc.file))?
                    .ok_or_else(|| corrupt("page file missing"))?,
            )?;
            if self.readers.len() >= 32
                && let Some(id) = self.readers.keys().next().copied()
            {
                self.readers.remove(&id);
            }
            self.readers.insert(
                loc.file,
                FileReader::open(&self.root, self.format.uuid, desc)?,
            );
        }
        let reader = &self.readers[&loc.file];
        let page = reader.page(loc.page)?;
        let (stored, decoded) = reader.page_sizes(loc.page)?;
        self.read_counters.pages += 1;
        self.read_counters.stored += stored;
        self.read_counters.decoded += decoded;
        self.cache.insert_page(
            loc.file,
            loc.page,
            page.clone(),
            self.page_cache_budget_bytes,
        );
        Ok(page)
    }
    fn node(&mut self, id: u64) -> Result<Arc<Node>> {
        if let Some(node) = self.cache.node(id) {
            self.read_counters.node_hits += 1;
            return Ok(node);
        }
        let meta = self.node_meta(id)?;
        let page = self.page(meta.location)?;
        let node = Node::decode(page.record(meta.location.slot)?)?;
        self.read_counters.node_decodes += 1;
        if node.id != id
            || node.trajectory != meta.trajectory
            || node.body.kind() != meta.kind
            || node.digest != meta.digest
        {
            return Err(corrupt("node disagrees with catalog"));
        }
        for child in node.body.children() {
            let m = self.node_meta(child)?;
            if m.trajectory != node.trajectory
                || matches!(node.body.kind(), 5 | 7 | 9) && matches!(m.kind, 7 | 8)
                || matches!(node.body.kind(), 6 | 8) && !matches!(m.kind, 7 | 8)
            {
                return Err(corrupt("child domain/type"));
            }
        }
        if node
            .body
            .fingerprint(|child| Ok(self.node_meta(child)?.digest))?
            != node.digest
        {
            return Err(corrupt("structural fingerprint"));
        }
        let node = Arc::new(node);
        self.cache
            .insert_node(node.clone(), self.page_cache_budget_bytes);
        Ok(node)
    }

    pub fn generation(&self) -> u64 {
        self.manifest.generation
    }
    pub fn metadata(&self, id: CallId) -> Result<CallMetadata> {
        self.usable()?;
        Ok(self.call(id)?.meta)
    }
    pub fn call_ids(&self) -> impl Iterator<Item = CallId> + use<> {
        (1..=self.manifest.max_call).map(CallId)
    }
    pub fn lookup_source_key(&self, source: &str, call_key: &str) -> Result<CallId> {
        self.usable()?;
        let v = self
            .catalog
            .view()
            .get(&string_key(b'S', &[source, call_key]))?
            .ok_or_else(|| Error::NotFound("source key".into()))?;
        Ok(CallId(number(&v)?))
    }
    pub fn lookup_external_cid(&self, cid: u64) -> Result<CallId> {
        self.usable()?;
        let v = self
            .catalog
            .view()
            .get(&key(b'E', &[cid]))?
            .ok_or_else(|| Error::NotFound("external ID".into()))?;
        Ok(CallId(number(&v)?))
    }
    pub fn restore(&mut self, id: CallId, field: Field, out: &mut impl Write) -> Result<u64> {
        self.usable()?;
        let c = self.call(id)?;
        let index = field.index();
        let mut limited = LimitedWriter {
            inner: out,
            written: 0,
            maximum: c.lengths[index],
        };
        self.render(c.roots[index], &mut limited)?;
        if limited.written != limited.maximum {
            return Err(corrupt("canonical field length"));
        }
        Ok(limited.written)
    }
    pub fn restore_bytes(&mut self, id: CallId, field: Field) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.restore(id, field, &mut bytes)?;
        Ok(bytes)
    }
    fn render(&mut self, id: u64, out: &mut impl Write) -> Result<()> {
        match self.node(id)?.body {
            Body::Null => out.write_all(b"null")?,
            Body::Bool(v) => out.write_all(if v { b"true" } else { b"false" })?,
            Body::Number(ref n) => out.write_all(n.as_bytes())?,
            Body::String(ref s) => write_string(s, out)?,
            Body::Object(ref fields) => {
                out.write_all(b"{")?;
                for (i, (key, child)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.write_all(b",")?;
                    }
                    write_string(key, out)?;
                    out.write_all(b":")?;
                    self.render(*child, out)?;
                }
                out.write_all(b"}")?;
            }
            Body::Flat(ref items) => {
                out.write_all(b"[")?;
                for (i, &child) in items.iter().enumerate() {
                    if i > 0 {
                        out.write_all(b",")?;
                    }
                    self.render(child, out)?;
                }
                out.write_all(b"]")?;
            }
            Body::Array { root, len } => {
                out.write_all(b"[")?;
                let mut emitted = 0;
                self.render_sequence(root, 0, len, out, &mut emitted)?;
                if emitted != len {
                    return Err(corrupt("array logical length"));
                }
                out.write_all(b"]")?;
            }
            Body::Leaf(_) | Body::Inner { .. } => {
                return Err(corrupt("sequence used as JSON value"));
            }
        }
        Ok(())
    }
    fn render_sequence(
        &mut self,
        id: u64,
        start: u64,
        end: u64,
        out: &mut impl Write,
        emitted: &mut u64,
    ) -> Result<()> {
        match self.node(id)?.body {
            Body::Leaf(ref items) => {
                if end > items.len() as u64 {
                    return Err(corrupt("leaf range"));
                }
                for child in &items[start as usize..end as usize] {
                    if *emitted > 0 {
                        out.write_all(b",")?;
                    }
                    self.render(*child, out)?;
                    *emitted += 1;
                }
            }
            Body::Inner { ref children, .. } => {
                if end > children.last().map_or(0, |(_, n)| *n) {
                    return Err(corrupt("inner range"));
                }
                let mut base = 0;
                for &(child, cumulative) in children {
                    if start < cumulative && end > base {
                        self.render_sequence(
                            child,
                            start.saturating_sub(base),
                            end.min(cumulative) - base,
                            out,
                            emitted,
                        )?;
                    }
                    base = cumulative;
                    if base >= end {
                        break;
                    }
                }
            }
            _ => return Err(corrupt("expected sequence node")),
        }
        Ok(())
    }
    fn message_root(&mut self, id: CallId) -> Result<(u64, u64)> {
        let root = self.call(id)?.roots[0];
        let node = self.node(root)?;
        let root = match node.body {
            Body::Object(ref fields) => fields
                .iter()
                .find(|(key, _)| key == "messages")
                .map(|(_, id)| *id)
                .ok_or_else(|| Error::InvalidQuery("input has no messages array".into()))?,
            _ => root,
        };
        match self.node(root)?.body {
            Body::Array { len, .. } => Ok((root, len)),
            Body::Flat(ref items) => Ok((root, items.len() as u64)),
            _ => Err(Error::InvalidQuery("messages is not an array".into())),
        }
    }
    pub fn messages(
        &mut self,
        id: CallId,
        start: u64,
        count: u64,
        out: &mut impl Write,
    ) -> Result<u64> {
        self.usable()?;
        let (root, len) = self.message_root(id)?;
        let start = start.min(len);
        let end = start.saturating_add(count).min(len);
        let maximum = self.call(id)?.lengths[0];
        let mut out = LimitedWriter {
            inner: out,
            written: 0,
            maximum,
        };
        out.write_all(b"[")?;
        match self.node(root)?.body {
            Body::Array { root, .. } => {
                let mut emitted = 0;
                self.render_sequence(root, start, end, &mut out, &mut emitted)?;
                if emitted != end - start {
                    return Err(corrupt("message range count"));
                }
            }
            Body::Flat(ref items) => {
                for (i, child) in items[start as usize..end as usize].iter().enumerate() {
                    if i > 0 {
                        out.write_all(b",")?;
                    }
                    self.render(*child, &mut out)?;
                }
            }
            _ => return Err(corrupt("message root type changed")),
        }
        out.write_all(b"]")?;
        Ok(out.written)
    }
    pub fn tail(&mut self, id: CallId, count: u64, out: &mut impl Write) -> Result<u64> {
        self.usable()?;
        let (_, len) = self.message_root(id)?;
        self.messages(id, len.saturating_sub(count), count, out)
    }

    pub fn append_batch(
        &mut self,
        records: impl IntoIterator<Item = Result<CanonicalCall>>,
    ) -> Result<CommitReceipt> {
        self.usable()?;
        if self.mode != OpenMode::Append {
            return Err(Error::InvalidQuery("store opened read-only".into()));
        }
        let mut batch = Batch::build(self, records)?;
        if batch.call_count == 0 {
            return Ok(CommitReceipt {
                generation: self.generation(),
                already_present_calls: batch.return_ids.len(),
                call_ids: batch.return_ids,
                inserted_calls: 0,
                new_file_bytes: 0,
            });
        }
        let index_rows = self.prepare_positions(Some(&mut batch))?;
        self.failed = true;
        let result = self.persist(batch, index_rows);
        if result.is_ok() {
            self.failed = false;
        }
        result
    }
    fn persist(&mut self, mut batch: Batch, mut index_rows: SpillMap) -> Result<CommitReceipt> {
        let generation = self
            .generation()
            .checked_add(1)
            .ok_or_else(|| Error::ResourceLimit("generation overflow".into()))?;
        let mut manifest = self.manifest.clone();
        manifest.generation = generation;
        if self.format.minor >= 3 {
            manifest.files.clear();
        }
        manifest.max_node += batch.node_count;
        manifest.max_call += batch.call_count;
        manifest.max_trajectory = batch.max_trajectory;
        let mut locators = SpillMap::new(catalog::WORKSPACE);
        let mut new_bytes = 0;
        for kind in [FileKind::Content, FileKind::Structure] {
            let iter = batch.pending.prefix(b"N")?.filter_map(|r| match r {
                Err(e) => Some(Err(e)),
                Ok((_, v)) => match Node::decode(&v) {
                    Err(e) => Some(Err(e)),
                    Ok(n) if (n.body.kind() <= 4) == (kind == FileKind::Content) => {
                        Some(Ok((n.id, v)))
                    }
                    Ok(_) => None,
                },
            });
            let files = format::write_records_stream(
                &self.root,
                self.format.uuid,
                generation,
                kind,
                iter,
                self.format.options.page_bytes,
                |id, loc| {
                    let n = batch.node(id)?;
                    let meta = NodeMeta {
                        id,
                        trajectory: n.trajectory,
                        kind: n.body.kind(),
                        digest: n.digest,
                        location: loc,
                    };
                    locators.insert(key(b'N', &[id]), catalog::encode_node(&meta))
                },
            )?;
            new_bytes += files.iter().map(|f| f.bytes).sum::<u64>();
            manifest.files.extend(files);
        }
        let ns = locators.prefix(b"N")?.map(|r| {
            let (_, v) = r?;
            let n = catalog::decode_node(&v)?;
            Ok((n.id, journal::json(&CatalogRecord::Node(n))?))
        });
        let cs = batch.pending.prefix(b"C")?.map(|r| {
            let (_, v) = r?;
            let c: CallRecord = journal::decode(&v)?;
            Ok((
                c.meta.call_id.0,
                journal::json(&CatalogRecord::Call(Box::new(c)))?,
            ))
        });
        let files = format::write_records_stream(
            &self.root,
            self.format.uuid,
            generation,
            FileKind::Catalog,
            ns.chain(cs),
            self.format.options.page_bytes,
            |_, _| Ok(()),
        )?;
        new_bytes += files.iter().map(|f| f.bytes).sum::<u64>();
        manifest.files.extend(files);
        new_bytes += self.persist_positions(&mut manifest, &mut index_rows)?;
        new_bytes += self.persist_text_index(&mut manifest, &mut batch)?;

        journal::fault("after_data_sync");
        let (commit_sha, commit_bytes) = journal::publish(
            &self.root,
            &self.format,
            &manifest,
            self.last_commit_sha,
            &mut self.log,
        )?;
        self.catalog
            .catch_up(&self.root, &self.format, &manifest, commit_sha)?;
        self.manifest = manifest;
        self.last_commit_sha = commit_sha;

        // No fallible analytical work after publication. Rebuild lazily from
        // the complete new generation, including calls from before this open.
        self.analytical = None;

        Ok(CommitReceipt {
            generation,
            inserted_calls: batch.call_count as usize,
            already_present_calls: batch.return_ids.len() - batch.call_count as usize,
            call_ids: batch.return_ids,
            new_file_bytes: new_bytes + commit_bytes,
        })
    }

    pub fn verify(&mut self) -> Result<VerifyReport> {
        self.usable()?;
        // Explicit verification always re-reads and revalidates committed data.
        self.clear_page_cache();
        self.catalog.verify_derived(&self.root, &self.format)?;
        for file in self.catalog.files()? {
            let file = file?;
            if format::hash_file(&file.path(&self.root))? != file.sha256 {
                return Err(corrupt("immutable file checksum"));
            }
        }
        let mut sizes = SpillMap::new(catalog::WORKSPACE);
        let mut heights = SpillMap::new(catalog::WORKSPACE);
        for id in 1..=self.manifest.max_node {
            let node = self.node(id)?;
            if self.manifest.search_index.is_some() {
                let expected = positions::edges(&node.body, |child| {
                    Ok(matches!(self.node(child)?.body, Body::String(ref s) if s == "base64"))
                })?;
                if catalog::forward(&self.catalog.view(), id)?.collect::<Result<Vec<_>>>()?
                    != expected
                {
                    return Err(corrupt("position index disagrees with canonical structure"));
                }
            }
            match node.body {
                Body::Leaf(ref items) => {
                    sizes.insert(
                        key(b'x', &[id]),
                        (items.len() as u64).to_be_bytes().to_vec(),
                    )?;
                    heights.insert(key(b'x', &[id]), 0u64.to_be_bytes().to_vec())?;
                }
                Body::Inner {
                    height,
                    ref children,
                } => {
                    let mut total: u64 = 0;
                    for &(child, cumulative) in children {
                        if heights
                            .get(&key(b'x', &[child]))?
                            .map(|v| number(&v))
                            .transpose()?
                            != Some(height - 1)
                        {
                            return Err(corrupt("sequence child height"));
                        }
                        total = total
                            .checked_add(number(
                                &sizes
                                    .get(&key(b'x', &[child]))?
                                    .ok_or_else(|| corrupt("sequence child length"))?,
                            )?)
                            .ok_or_else(|| corrupt("sequence length overflow"))?;
                        if total != cumulative {
                            return Err(corrupt("sequence length/count mismatch"));
                        }
                    }
                    sizes.insert(key(b'x', &[id]), total.to_be_bytes().to_vec())?;
                    heights.insert(key(b'x', &[id]), height.to_be_bytes().to_vec())?;
                }
                Body::Array { root, len }
                    if sizes
                        .get(&key(b'x', &[root]))?
                        .map(|v| number(&v))
                        .transpose()?
                        != Some(len) =>
                {
                    return Err(corrupt("array sequence length mismatch"));
                }
                _ => {}
            }
        }
        self.verify_text_index()?;
        let mut canonical_bytes = 0;
        for id in self.call_ids() {
            let c = self.call(id)?;
            for field in [Field::Input, Field::Output, Field::Metadata] {
                let mut sink = HashSink(Sha256::new());
                canonical_bytes += self.restore(id, field, &mut sink)?;
                let actual: [u8; 32] = sink.0.finalize().into();
                if actual != c.hashes[field.index()] {
                    return Err(corrupt("canonical value witness mismatch"));
                }
            }
            let root = self.node(c.roots[0])?;
            let (kind, count) = match root.body {
                Body::Array { len, .. } => ("list", len),
                Body::Flat(ref items) => ("list", items.len() as u64),
                Body::Object(ref fields) => {
                    let count = if let Some((_, child)) =
                        fields.iter().find(|(key, _)| key == "messages")
                    {
                        match self.node(*child)?.body {
                            Body::Array { len, .. } => len,
                            Body::Flat(ref items) => items.len() as u64,
                            _ => 0,
                        }
                    } else {
                        0
                    };
                    ("dict", count)
                }
                _ => return Err(corrupt("input root shape")),
            };
            if c.meta.input_kind != kind || c.meta.message_count != count {
                return Err(corrupt("input metadata projection"));
            }
        }
        Ok(VerifyReport {
            generation: self.generation(),
            calls_verified: self.manifest.max_call as usize,
            nodes_verified: self.manifest.max_node as usize,
            canonical_bytes_verified: canonical_bytes,
            indexed_nodes_verified: self.catalog.totals.indexed_nodes as usize,
            reverse_edges_verified: self.catalog.totals.edges,
        })
    }
    pub fn inspect(&self) -> Result<InspectReport> {
        self.usable()?;
        let (logical, allocated, count) = directory_usage(&self.root)?;
        Ok(InspectReport {
            engine_version: env!("CARGO_PKG_VERSION").into(),
            format_version: format!("{}.{}", self.format.major, self.format.minor),
            mechanism: self.format.options.mechanism,
            generation: self.generation(),
            store_uuid: self.format.uuid.to_string(),
            calls: self.manifest.max_call as usize,
            trajectories: self.manifest.max_trajectory as usize,
            nodes: self.manifest.max_node as usize,
            committed_data_files: self.catalog.totals.files,
            logical_file_bytes: logical,
            allocated_file_bytes: allocated,
            physical_files: count,
            catalog_accounted_bytes: 0,
            cached_page_bytes: self.cache.page_bytes(),
            page_cache_budget_bytes: self.page_cache_budget_bytes,
            cached_node_bytes: self.cache.bytes - self.cache.page_bytes(),
            search_index_ready: self.manifest.search_index.is_some(),
            index_accounted_bytes: 0,
            index_file_bytes: self.catalog.totals.index_bytes,
            reverse_edges: self.catalog.totals.edges,
            text_index_ready: self.manifest.text_index.is_some(),
            text_index_file_bytes: self.catalog.totals.text_bytes,
            text_index_accounted_bytes: 0,
            text_index_strings: self.catalog.totals.strings,
            text_index_postings: self.catalog.totals.postings,
            paged_index_file_bytes: fs::metadata(self.root.join(lookup_codec::FILE_NAME))?.len(),
            paged_index_cache_budget_bytes: self.catalog.disk.cache_budget,
            reader_cache_entries: self.readers.len(),
            reader_cache_capacity: 32,
            workspace_map_budget_bytes: catalog::WORKSPACE,
            analytical_indexes_ready: self.analytical.is_some(),
            analytical_index_calls: self.analytical.as_ref().map_or(0, |i| i.counts.len()),
            analytical_index_accounted_bytes: self
                .analytical
                .as_ref()
                .map_or(0, |i| i.accounted_bytes()),
        })
    }
}

fn directory_usage(root: &Path) -> Result<(u64, u64, usize)> {
    let mut result = (0, 0, 0);
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let meta = entry.path().symlink_metadata()?;
        if meta.file_type().is_symlink() {
            return Err(corrupt("symlink in storage directory"));
        }
        let (bytes, blocks, files) = if meta.is_dir() {
            directory_usage(&entry.path())?
        } else {
            (meta.len(), meta.blocks() * 512, 1)
        };
        result.0 += bytes;
        result.1 += blocks;
        result.2 += files;
    }
    Ok(result)
}
struct LimitedWriter<'a, W> {
    inner: &'a mut W,
    written: u64,
    maximum: u64,
}
impl<W: Write> Write for LimitedWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() as u64 > self.maximum.saturating_sub(self.written) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "canonical output exceeds declared length",
            ));
        }
        let n = self.inner.write(bytes)?;
        self.written += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
struct HashSink(Sha256);
impl Write for HashSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct Batch {
    pending: SpillMap,
    node_count: u64,
    call_count: u64,
    max_trajectory: u64,
    return_ids: Vec<CallId>,
    node_base: u64,
}
impl Batch {
    fn build(
        store: &mut Store,
        records: impl IntoIterator<Item = Result<CanonicalCall>>,
    ) -> Result<Self> {
        let mut batch = Self {
            pending: SpillMap::new(catalog::WORKSPACE),
            node_count: 0,
            call_count: 0,
            max_trajectory: store.manifest.max_trajectory,
            return_ids: Vec::new(),
            node_base: store.manifest.max_node,
        };
        for input in records {
            let call = input?;
            call.validate()?;
            let trajectory_key = string_key(b'T', &[&call.source, &call.trajectory_key]);
            let (trajectory, ordinal) = if let Some(v) = batch.pending.get(&trajectory_key)? {
                (number(&v[..8])?, number(&v[8..])?)
            } else if let Some(t) =
                catalog::trajectory(&store.catalog.view(), &call.source, &call.trajectory_key)?
            {
                t
            } else {
                batch.max_trajectory = batch
                    .max_trajectory
                    .checked_add(1)
                    .ok_or_else(|| Error::ResourceLimit("trajectory ID overflow".into()))?;
                (batch.max_trajectory, 0)
            };
            let values = [
                Value::parse(&call.input_json)?,
                Value::parse(&call.output_json)?,
                Value::parse(&call.metadata_json)?,
            ];
            let (kind, message_count) = match &values[0] {
                Value::Array(items) => ("list", items.len()),
                Value::Object(fields) => (
                    "dict",
                    match fields.get("messages") {
                        Some(Value::Array(v)) => v.len(),
                        _ => 0,
                    },
                ),
                _ => {
                    return Err(Error::InvalidInput(
                        "input must be a JSON array or object".into(),
                    ));
                }
            };
            let mut roots = [0; 3];
            let mut lengths = [0; 3];
            let mut hashes = [[0; 32]; 3];
            for (i, value) in values.into_iter().enumerate() {
                let canonical = value.canonical()?;
                lengths[i] = canonical.len() as u64;
                hashes[i] = sha(&canonical);
                roots[i] = batch.value(store, trajectory, value)?;
            }
            let source_key = string_key(b'S', &[&call.source, &call.call_key]);
            let existing = if let Some(v) = batch.pending.get(&source_key)? {
                Some(journal::decode::<CallRecord>(
                    &batch
                        .pending
                        .get(&key(b'C', &[number(&v)?]))?
                        .ok_or_else(|| corrupt("pending call"))?,
                )?)
            } else if let Some(v) = store.catalog.view().get(&source_key)? {
                Some(store.call(CallId(number(&v)?))?)
            } else {
                None
            };
            if let Some(old) = existing {
                if old.roots != roots
                    || old.meta.external_cid != call.external_cid
                    || old.meta.trajectory_key != call.trajectory_key
                    || old.meta.source_sequence != call.source_sequence
                    || old.meta.timestamp != call.timestamp
                    || old.meta.valid != call.valid
                {
                    return Err(Error::Conflict(
                        "source key already has a different complete record".into(),
                    ));
                }
                batch.return_ids.push(old.meta.call_id);
                continue;
            }
            if let Some(cid) = call.external_cid {
                let k = key(b'E', &[cid]);
                if store.catalog.view().get(&k)?.is_some() || batch.pending.contains(&k)? {
                    return Err(Error::Conflict("external ID already used".into()));
                }
                batch.pending.insert(k, Vec::new())?;
            }
            let id = CallId(
                store
                    .manifest
                    .max_call
                    .checked_add(batch.call_count + 1)
                    .ok_or_else(|| Error::ResourceLimit("call ID overflow".into()))?,
            );
            let meta = CallMetadata {
                call_id: id,
                external_cid: call.external_cid,
                source: call.source,
                trajectory_key: call.trajectory_key,
                call_key: call.call_key,
                source_sequence: call.source_sequence,
                ingest_ordinal: ordinal,
                timestamp: call.timestamp,
                valid: call.valid,
                input_kind: kind.into(),
                input_bytes: lengths[0],
                message_count: message_count as u64,
            };
            batch
                .pending
                .insert(source_key, id.0.to_be_bytes().to_vec())?;
            batch.pending.insert(
                key(b'C', &[id.0]),
                journal::json(&CallRecord {
                    meta,
                    trajectory,
                    roots,
                    lengths,
                    hashes,
                })?,
            )?;
            batch.call_count += 1;
            let mut tv = trajectory.to_be_bytes().to_vec();
            tv.extend_from_slice(&(ordinal + 1).to_be_bytes());
            batch.pending.insert(trajectory_key, tv)?;
            batch.return_ids.push(id);
        }
        Ok(batch)
    }
    fn node(&self, id: u64) -> Result<Node> {
        Node::decode(
            &self
                .pending
                .get(&key(b'N', &[id]))?
                .ok_or_else(|| corrupt("pending node missing"))?,
        )
    }
    fn digest(&self, store: &Store, id: u64) -> Result<[u8; 32]> {
        if id > self.node_base {
            Ok(self.node(id)?.digest)
        } else {
            Ok(store.node_meta(id)?.digest)
        }
    }
    fn intern_node(&mut self, store: &mut Store, trajectory: u64, body: Body) -> Result<u64> {
        let digest = body.fingerprint(|id| self.digest(store, id))?;
        let prefix = catalog::intern_key(trajectory, body.kind(), &digest);
        let mut start = prefix.clone();
        let end = paged::prefix_end(&prefix)?;
        while let Some((k, _)) = self.pending.seek(&start, &end)? {
            let id = number(&k[k.len() - 8..])?;
            if self.node(id)?.body == body {
                return Ok(id);
            }
            start = k;
            start.push(0);
        }
        for row in store.catalog.view().prefix(&prefix)? {
            let (k, _) = row?;
            let id = number(&k[k.len() - 8..])?;
            if store.node(id)?.body == body {
                return Ok(id);
            }
        }
        let id = self
            .node_base
            .checked_add(self.node_count + 1)
            .ok_or_else(|| Error::ResourceLimit("node ID overflow".into()))?;
        let node = Node {
            id,
            trajectory,
            digest,
            body,
        };
        self.pending.insert(key(b'N', &[id]), node.encode())?;
        let mut k = prefix;
        k.extend_from_slice(&id.to_be_bytes());
        self.pending.insert(k, Vec::new())?;
        self.node_count += 1;
        Ok(id)
    }
    fn value(&mut self, store: &mut Store, trajectory: u64, value: Value) -> Result<u64> {
        let body = match value {
            Value::Null => Body::Null,
            Value::Bool(b) => Body::Bool(b),
            Value::Number(n) => Body::Number(n),
            Value::String(s) => Body::String(s),
            Value::Object(fields) => {
                let mut children = Vec::with_capacity(fields.len());
                for (key, value) in fields {
                    children.push((key, self.value(store, trajectory, value)?));
                }
                Body::Object(children)
            }
            Value::Array(items) => {
                let mut children = Vec::with_capacity(items.len());
                for value in items {
                    children.push(self.value(store, trajectory, value)?);
                }
                if store.format.options.mechanism == Mechanism::Flat {
                    Body::Flat(children)
                } else {
                    let len = children.len() as u64;
                    let root = self.sequence(store, trajectory, children)?;
                    Body::Array { root, len }
                }
            }
        };
        self.intern_node(store, trajectory, body)
    }
    fn sequence(&mut self, store: &mut Store, trajectory: u64, items: Vec<u64>) -> Result<u64> {
        if items.is_empty() {
            return self.intern_node(store, trajectory, Body::Leaf(Vec::new()));
        }
        let mut level = 0u64;
        let mut items: Vec<(u64, u64)> = items.into_iter().map(|id| (id, 1)).collect();
        loop {
            let mut next = Vec::new();
            let mut group = Vec::new();
            let mut total = 0;
            let n = items.len();
            for (i, (id, count)) in items.into_iter().enumerate() {
                total += count;
                group.push((id, total));
                let mut key = Vec::with_capacity(47);
                key.extend_from_slice(b"TSSEQ1\0");
                key.extend_from_slice(&level.to_le_bytes());
                key.extend_from_slice(&self.digest(store, id)?);
                if group.len() == 64 || (group.len() >= 8 && sha(&key)[0] & 31 == 0) || i + 1 == n {
                    let body = if level == 0 {
                        Body::Leaf(group.iter().map(|(id, _)| *id).collect())
                    } else {
                        Body::Inner {
                            height: level,
                            children: std::mem::take(&mut group),
                        }
                    };
                    next.push((self.intern_node(store, trajectory, body)?, total));
                    group.clear();
                    total = 0;
                }
            }
            if next.len() == 1 {
                return Ok(next[0].0);
            }
            items = next;
            level += 1;
        }
    }
}
