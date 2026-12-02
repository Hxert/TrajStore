//! Recoverable, paged lookup sidecar. Immutable files plus commit.log are authoritative.
use super::*;
use crate::{
    paged::{Disk, View, Write as Tx, key, number, string_key},
    positions::{Edge, Relation},
    sort::Sorter,
};
pub(super) const INDEX_CACHE: usize = 64 * 1024 * 1024;
pub(super) const WORKSPACE: usize = 16 * 1024 * 1024;
#[derive(Default, Clone, Serialize, Deserialize)]
pub(super) struct Totals {
    pub nodes: u64,
    pub calls: u64,
    pub trajectories: u64,
    pub strings: u64,
    pub indexed_strings: u64,
    pub indexed_nodes: u64,
    pub indexed_calls: u64,
    pub edges: usize,
    pub postings: u64,
    /// Rows of the fixed-width `y` scope projection; equals `calls` in a complete index.
    #[serde(default)]
    pub scope_rows: u64,
    /// `V` placement rows (one per input-reachable string node) and the
    /// `(string, pointer)` pairs they hold. See placements.rs.
    #[serde(default)]
    pub placement_rows: u64,
    #[serde(default)]
    pub placement_pairs: u64,
    pub files: usize,
    pub index_bytes: u64,
    pub text_bytes: u64,
    pub generation: u64,
    pub commit: [u8; 32],
    pub uuid: Option<Uuid>,
}
pub(super) struct Catalog {
    pub disk: Disk,
    pub totals: Totals,
    pub replayed_generations: usize,
}
pub(super) fn intern_key(t: u64, kind: u8, digest: &[u8; 32]) -> Vec<u8> {
    let mut k = key(b'I', &[t]);
    k.push(kind);
    k.extend_from_slice(digest);
    k
}
pub(super) fn file_key(uuid: Uuid) -> Vec<u8> {
    let mut k = vec![b'F'];
    k.extend_from_slice(uuid.as_bytes());
    k
}
// Keep the transient import locator representation unchanged; only persisted
// lookup N/P/B values use lookup_codec. Authoritative catalog pages stay JSON.
pub(super) fn encode_node(n: &NodeMeta) -> Vec<u8> {
    let mut v = Vec::with_capacity(77);
    for x in [n.id, n.trajectory] {
        v.extend_from_slice(&x.to_be_bytes());
    }
    v.push(n.kind);
    v.extend_from_slice(&n.digest);
    v.extend_from_slice(n.location.file.as_bytes());
    v.extend_from_slice(&n.location.page.to_be_bytes());
    v.extend_from_slice(&n.location.slot.to_be_bytes());
    v
}
pub(super) fn decode_node(v: &[u8]) -> Result<NodeMeta> {
    if v.len() != 77 {
        return Err(corrupt("node catalog width"));
    }
    Ok(NodeMeta {
        id: number(&v[..8])?,
        trajectory: number(&v[8..16])?,
        kind: v[16],
        digest: v[17..49].try_into().unwrap(),
        location: Location {
            file: Uuid::from_slice(&v[49..65]).map_err(|_| corrupt("node uuid"))?,
            page: number(&v[65..73])?,
            slot: u32::from_be_bytes(v[73..77].try_into().unwrap()),
        },
    })
}
pub(super) fn node_tx(tx: &Tx<'_, '_>, id: u64) -> Result<NodeMeta> {
    lookup_codec::decode_node(
        id,
        &tx.get(&key(b'N', &[id]))?
            .ok_or_else(|| corrupt("node catalog missing"))?,
    )
}
pub(super) fn node(view: &View, id: u64) -> Result<NodeMeta> {
    lookup_codec::decode_node(
        id,
        &view
            .get(&key(b'N', &[id]))?
            .ok_or_else(|| corrupt("node catalog missing"))?,
    )
}
pub(super) fn call(view: &View, id: CallId) -> Result<CallRecord> {
    journal::decode(
        &view
            .get(&key(b'C', &[id.0]))?
            .ok_or_else(|| Error::NotFound("call ID".into()))?,
    )
}
pub(super) fn trajectory(view: &View, source: &str, rid: &str) -> Result<Option<(u64, u64)>> {
    view.get(&string_key(b'T', &[source, rid]))?
        .map(|v| Ok((number(&v[..8])?, number(&v[8..])?)))
        .transpose()
}
/// One row per trajectory: `(trajectory id, source, trajectory key)`.
pub(super) fn trajectories(
    view: &View,
) -> Result<impl Iterator<Item = Result<(u64, String, String)>> + use<>> {
    Ok(view.prefix(b"D")?.map(|r| {
        let (k, v) = r?;
        let (source, rid): (String, String) = journal::decode(&v)?;
        Ok((number(&k[1..])?, source, rid))
    }))
}
/// Fixed-width scope projection for one call; never decodes the wide record.
pub(super) fn scope_row(view: &View, id: CallId) -> Result<lookup_codec::ScopeRow> {
    lookup_codec::decode_scope(
        &view
            .get(&key(b'y', &[id.0]))?
            .ok_or_else(|| corrupt("scope projection missing"))?,
    )
}
/// Input root recorded for an indexed call; avoids decoding the wide record.
pub(super) fn root(view: &View, id: CallId) -> Result<u64> {
    number(
        &view
            .get(&key(b'O', &[id.0]))?
            .ok_or_else(|| corrupt("call root missing"))?,
    )
}
pub(super) fn scope_rows(
    view: &View,
) -> Result<impl Iterator<Item = Result<(CallId, lookup_codec::ScopeRow)>> + use<>> {
    Ok(view.prefix(b"y")?.map(|r| {
        let (k, v) = r?;
        Ok((CallId(number(&k[1..])?), lookup_codec::decode_scope(&v)?))
    }))
}
pub(super) fn forward(view: &View, id: u64) -> Result<impl Iterator<Item = Result<Edge>> + use<>> {
    if view.get(&key(b'p', &[id]))?.is_none() {
        return Err(corrupt("unindexed node"));
    }
    Ok(
        lookup_blocks::EdgeRows::new(view.prefix(&key(b'P', &[id]))?).map(|r| {
            let (k, v) = r?;
            lookup_codec::decode_forward(&k, &v)
        }),
    )
}
pub(super) fn reverse(
    view: &View,
    id: u64,
) -> Result<impl Iterator<Item = Result<(u64, Relation)>> + use<>> {
    Ok(
        lookup_blocks::EdgeRows::new(view.prefix(&key(b'B', &[id]))?).map(|r| {
            let (k, v) = r?;
            lookup_codec::decode_reverse(&k, &v)
        }),
    )
}
pub(super) fn roots(view: &View, id: u64) -> Result<impl Iterator<Item = Result<CallId>> + use<>> {
    Ok(view.prefix(&key(b'R', &[id]))?.map(|r| {
        let (k, _) = r?;
        Ok(CallId(number(&k[9..17])?))
    }))
}
impl Catalog {
    /// Recognized v2 derived indexes are rebuilt from committed authority in a
    /// sibling scratch directory. The Store lock is held by the caller. A crash
    /// leaves either the complete old index or the complete new one at FILE_NAME.
    fn upgrade(root: &Path, legacy: Disk) -> Result<Self> {
        let (format, format_sha) = journal::read_format(root)?;
        if let Some(v) = legacy.get(b"m")? {
            let old: Totals = journal::decode(&v)?;
            if old.uuid.is_some_and(|uuid| uuid != format.uuid) {
                return Err(corrupt("legacy catalog belongs to another store"));
            }
        }
        let permissions = fs::metadata(root.join(lookup_codec::FILE_NAME))?.permissions();
        let scratch = tempfile::Builder::new()
            .prefix(".lookup-upgrade-")
            .tempdir_in(root)?;
        let mut rebuilt = Self::open(scratch.path())?;
        let recovered = journal::recover_with(root, &format, format_sha, |m, sha| {
            rebuilt.catch_up(root, &format, m, sha)
        })?;
        if rebuilt.totals.generation != recovered.manifest.generation
            || rebuilt.totals.commit != recovered.last_commit_sha
        {
            return Err(corrupt("upgraded catalog checkpoint mismatch"));
        }
        drop(rebuilt);
        index_repack::run(
            scratch.path(),
            recovered.manifest.generation,
            format.uuid.to_string(),
            INDEX_CACHE,
        )?;
        journal::fault("lookup_upgrade_after_build");
        let next = scratch.path().join(lookup_codec::FILE_NAME);
        fs::set_permissions(&next, permissions)?;
        File::open(&next)?.sync_all()?;
        drop(legacy);
        journal::fault("lookup_upgrade_before_publish");
        fs::rename(&next, root.join(lookup_codec::FILE_NAME))?;
        journal::fault("lookup_upgrade_after_publish");
        format::sync_dir(root)?;
        format::sync_dir(scratch.path())?;
        journal::fault("lookup_upgrade_after_directory_sync");
        drop(scratch);
        format::sync_dir(root)?;
        Self::open(root)
    }
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_with_cache_budget(root, INDEX_CACHE)
    }
    pub fn open_with_cache_budget(root: &Path, cache_budget: usize) -> Result<Self> {
        let mut disk = Disk::open(&root.join(lookup_codec::FILE_NAME), cache_budget)?;
        match disk.get(lookup_codec::SCHEMA_KEY)? {
            Some(schema) if schema == lookup_codec::SCHEMA => {}
            Some(schema) if lookup_codec::LEGACY_SCHEMAS.contains(&schema.as_slice()) => {
                drop(Self::upgrade(root, disk)?);
                return Self::open_with_cache_budget(root, cache_budget);
            }
            Some(_) => return Err(corrupt("unsupported lookup value schema")),
            None => {
                if disk
                    .view()
                    .range(&[0], &[255])?
                    .next()
                    .transpose()?
                    .is_some()
                {
                    return Err(corrupt("missing lookup value schema"));
                }
                disk.update(|tx| tx.put(lookup_codec::SCHEMA_KEY, lookup_codec::SCHEMA))?;
            }
        }
        let totals = disk
            .get(b"m")?
            .map(|v| journal::decode(&v))
            .transpose()?
            .unwrap_or_default();
        Ok(Self {
            disk,
            totals,
            replayed_generations: 0,
        })
    }
    pub fn view(&self) -> View {
        self.disk.view()
    }
    pub fn files(&self) -> Result<impl Iterator<Item = Result<format::FileRef>> + use<>> {
        Ok(self.view().prefix(b"F")?.map(|r| {
            let (_, v) = r?;
            journal::decode(&v)
        }))
    }
    pub fn check_files(&mut self, root: &Path) -> Result<()> {
        let view = self.view();
        let mut changed = SpillMap::new(WORKSPACE);
        for file in self.files()? {
            let file = file?;
            let metadata =
                fs::metadata(file.path(root)).map_err(|_| corrupt("committed file missing"))?;
            if metadata.len() != file.bytes {
                return Err(corrupt("committed file length"));
            }
            if matches!(
                file.kind,
                FileKind::Catalog | FileKind::Index | FileKind::TextIndex
            ) {
                let k = stamp_key(file.uuid);
                let current = stamp(&metadata);
                if view.get(&k)?.as_ref() != Some(&current) {
                    if format::hash_file(&file.path(root))? != file.sha256 {
                        return Err(corrupt("changed catalog/index checksum"));
                    }
                    changed.insert(k, current)?;
                }
            }
        }
        let mut rows = changed.prefix(b"f")?;
        if let Some(first) = rows.next() {
            let first = first?;
            self.disk.update(|tx| {
                tx.put(&first.0, &first.1)?;
                for r in rows {
                    let (k, v) = r?;
                    tx.put(&k, &v)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
    pub fn verify_derived(&self, root: &Path, format: &StoreFormat) -> Result<()> {
        let scratch = tempfile::tempdir()?;
        let mut expected = Self::open(scratch.path())?;
        let (_, format_sha) = journal::read_format(root)?;
        journal::recover_with(root, format, format_sha, |m, sha| {
            expected.catch_up(root, format, m, sha)
        })?;
        let mut actual = self
            .view()
            .range(&[0], &[255])?
            .filter(|r| !matches!(r,Ok((k,_)) if k.first()==Some(&b'f')));
        let mut rebuilt = expected
            .view()
            .range(&[0], &[255])?
            .filter(|r| !matches!(r,Ok((k,_)) if k.first()==Some(&b'f')));
        loop {
            match (actual.next(), rebuilt.next()) {
                (None, None) => return Ok(()),
                (Some(a), Some(b)) => {
                    let a = a?;
                    let b = b?;
                    if a != b {
                        return Err(corrupt("paged index disagrees with committed files"));
                    }
                }
                _ => return Err(corrupt("paged index key coverage")),
            }
        }
    }
    pub fn catch_up(
        &mut self,
        root: &Path,
        format: &StoreFormat,
        m: &Manifest,
        commit: [u8; 32],
    ) -> Result<()> {
        if self.totals.uuid.is_some_and(|u| u != format.uuid) {
            return Err(corrupt("paged catalog belongs to another store"));
        }
        if m.generation <= self.totals.generation {
            if m.generation == self.totals.generation && commit != self.totals.commit {
                return Err(corrupt("paged catalog commit disagreement"));
            }
            return Ok(());
        }
        if m.generation != self.totals.generation + 1 {
            return Err(corrupt("paged catalog generation gap"));
        }
        let first_generation = self.totals.generation;
        let files: Vec<_> = m
            .files
            .iter()
            .filter(|f| f.generation > first_generation)
            .cloned()
            .collect();
        let mut totals = self.totals.clone();
        let mut pairs = Sorter::new(WORKSPACE)?;
        // (call, input root) for every call indexed in this generation.
        let mut placement_roots: Vec<(u64, u64)> = Vec::new();
        self.disk.update(|tx| {
            for f in &files {
                if f.generation != m.generation || f.kind == FileKind::Manifest {
                    return Err(corrupt("manifest data generation/kind"));
                }
                let reader = FileReader::open(root, format.uuid, f.clone())?;
                tx.insert_new(&file_key(f.uuid), &journal::json(f)?)?;
                tx.put(&stamp_key(f.uuid), &stamp(&fs::metadata(f.path(root))?))?;
                totals.files += 1;
                if f.kind == FileKind::Index {
                    totals.index_bytes += f.bytes;
                }
                if f.kind == FileKind::TextIndex {
                    totals.text_bytes += f.bytes;
                }
                if f.kind == FileKind::Catalog {
                    let mut prev = None;
                    for p in 0..reader.page_count() {
                        let page = reader.page(p as u64)?;
                        for slot in 0..page.count() {
                            let row: CatalogRecord = journal::decode(page.record(slot as u32)?)?;
                            let order = match &row {
                                CatalogRecord::Node(n) => (0, n.id),
                                CatalogRecord::Call(c) => (1, c.meta.call_id.0),
                            };
                            if prev.is_some_and(|x| x >= order) {
                                return Err(corrupt("unsorted catalog"));
                            }
                            prev = Some(order);
                            match row {
                                CatalogRecord::Node(n) => {
                                    if n.id != totals.nodes + 1
                                        || !(1..=9).contains(&n.kind)
                                        || n.trajectory == 0
                                        || n.trajectory > m.max_trajectory
                                    {
                                        return Err(corrupt("node catalog high water/type"));
                                    }
                                    let desc: format::FileRef = journal::decode(
                                        &tx.get(&file_key(n.location.file))?
                                            .ok_or_else(|| corrupt("node file missing"))?,
                                    )?;
                                    if desc.generation != m.generation
                                        || desc.kind
                                            != if n.kind <= 4 {
                                                FileKind::Content
                                            } else {
                                                FileKind::Structure
                                            }
                                    {
                                        return Err(corrupt("node locator kind/generation"));
                                    }
                                    let mut loc = vec![b'L'];
                                    loc.extend_from_slice(n.location.file.as_bytes());
                                    loc.extend_from_slice(&n.location.page.to_be_bytes());
                                    loc.extend_from_slice(&n.location.slot.to_be_bytes());
                                    tx.insert_new(&loc, &[])?;
                                    tx.insert_new(
                                        &key(b'N', &[n.id]),
                                        &lookup_codec::encode_node(&n),
                                    )?;
                                    let mut k = intern_key(n.trajectory, n.kind, &n.digest);
                                    k.extend_from_slice(&n.id.to_be_bytes());
                                    tx.insert_new(&k, &[])?;
                                    totals.nodes += 1;
                                    totals.strings += u64::from(n.kind == 4);
                                }
                                CatalogRecord::Call(c) => {
                                    let id = c.meta.call_id.0;
                                    if id != totals.calls + 1
                                        || c.trajectory == 0
                                        || c.trajectory > m.max_trajectory
                                        || c.meta.external_cid == Some(0)
                                        || c.meta.source.is_empty()
                                        || c.meta.trajectory_key.is_empty()
                                        || c.meta.call_key.is_empty()
                                        || c.meta.input_bytes != c.lengths[0]
                                        || !["list", "dict"].contains(&c.meta.input_kind.as_str())
                                    {
                                        return Err(corrupt("call metadata"));
                                    }
                                    for r in c.roots {
                                        let n = node_tx(tx, r)?;
                                        if n.trajectory != c.trajectory || matches!(n.kind, 7 | 8) {
                                            return Err(corrupt("call root domain/kind"));
                                        }
                                    }
                                    tx.insert_new(&key(b'C', &[id]), &journal::json(&c)?)?;
                                    tx.insert_new(
                                        &key(b'y', &[id]),
                                        &lookup_codec::encode_scope(&lookup_codec::ScopeRow {
                                            trajectory: c.trajectory,
                                            source_sequence: c.meta.source_sequence,
                                            valid: c.meta.valid,
                                            external_cid: c.meta.external_cid,
                                        }),
                                    )?;
                                    totals.scope_rows += 1;
                                    tx.insert_new(
                                        &string_key(b'S', &[&c.meta.source, &c.meta.call_key]),
                                        &id.to_be_bytes(),
                                    )?;
                                    if let Some(cid) = c.meta.external_cid {
                                        tx.insert_new(&key(b'E', &[cid]), &id.to_be_bytes())?;
                                    }
                                    let tk =
                                        string_key(b'T', &[&c.meta.source, &c.meta.trajectory_key]);
                                    if let Some(v) = tx.get(&tk)? {
                                        if number(&v[..8])? != c.trajectory
                                            || number(&v[8..])? != c.meta.ingest_ordinal
                                        {
                                            return Err(corrupt("trajectory ordinal"));
                                        }
                                    } else {
                                        if c.meta.ingest_ordinal != 0
                                            || c.trajectory != totals.trajectories + 1
                                        {
                                            return Err(corrupt("trajectory sequence"));
                                        }
                                        tx.insert_new(
                                            &key(b'D', &[c.trajectory]),
                                            &journal::json(&(
                                                &c.meta.source,
                                                &c.meta.trajectory_key,
                                            ))?,
                                        )?;
                                        totals.trajectories += 1;
                                    }
                                    let mut tv = c.trajectory.to_be_bytes().to_vec();
                                    tv.extend_from_slice(
                                        &(c.meta.ingest_ordinal + 1).to_be_bytes(),
                                    );
                                    tx.put(&tk, &tv)?;
                                    tx.insert_new(
                                        &key(b'Q', &[c.trajectory, c.meta.source_sequence, id]),
                                        &id.to_be_bytes(),
                                    )?;
                                    totals.calls += 1;
                                }
                            }
                        }
                    }
                }
            }
            for f in files
                .iter()
                .filter(|f| matches!(f.kind, FileKind::Index | FileKind::TextIndex))
            {
                let reader = FileReader::open(root, format.uuid, f.clone())?;
                let mut prev = None;
                for p in 0..reader.page_count() {
                    let page = reader.page(p as u64)?;
                    for slot in 0..page.count() {
                        let bytes = page.record(slot as u32)?;
                        if f.kind == FileKind::Index {
                            if m.search_index.is_none() {
                                return Err(corrupt("index without coverage"));
                            }
                            let row: IndexRecord = journal::decode(bytes)?;
                            if prev.is_some_and(|v| v >= row.key()) {
                                return Err(corrupt("index order"));
                            }
                            prev = Some(row.key());
                            match row {
                                IndexRecord::Node { id, edges } => {
                                    let parent = node_tx(tx, id)?;
                                    tx.insert_new(
                                        &key(b'p', &[id]),
                                        &(edges.len() as u64).to_be_bytes(),
                                    )?;
                                    totals.indexed_nodes += 1;
                                    for (slot, e) in edges.iter().enumerate() {
                                        let child = node_tx(tx, e.child)?;
                                        let compatible = match (&e.relation, parent.kind) {
                                            (Relation::Field { .. }, 5) => {
                                                !matches!(child.kind, 7 | 8)
                                            }
                                            (Relation::Array { .. }, 6) => {
                                                matches!(child.kind, 7 | 8)
                                            }
                                            (Relation::Leaf { index }, 7)
                                            | (Relation::Flat { index }, 9) => {
                                                *index == e.slot && !matches!(child.kind, 7 | 8)
                                            }
                                            (Relation::Inner { base, end }, 8) => {
                                                base < end && matches!(child.kind, 7 | 8)
                                            }
                                            _ => false,
                                        };
                                        if e.child == 0
                                            || e.child >= id
                                            || e.slot != slot as u64
                                            || parent.trajectory != child.trajectory
                                            || !compatible
                                        {
                                            return Err(corrupt("position topology/domain/type"));
                                        }
                                        pairs.push(
                                            key(b'P', &[id, e.slot]),
                                            lookup_codec::encode_forward(e)?,
                                        )?;
                                        pairs.push(
                                            key(b'B', &[e.child, id, e.slot]),
                                            lookup_codec::encode_relation(&e.relation, e.slot)?,
                                        )?;
                                        totals.edges += 1;
                                    }
                                }
                                IndexRecord::Root { call_id, root } => {
                                    let c: CallRecord = journal::decode(
                                        &tx.get(&key(b'C', &[call_id.0]))?
                                            .ok_or_else(|| corrupt("indexed call missing"))?,
                                    )?;
                                    if c.roots[0] != root {
                                        return Err(corrupt("indexed root mismatch"));
                                    }
                                    tx.insert_new(&key(b'O', &[call_id.0]), &root.to_be_bytes())?;
                                    tx.insert_new(&key(b'R', &[root, call_id.0]), &[])?;
                                    placement_roots.push((call_id.0, root));
                                    totals.indexed_calls += 1;
                                }
                            }
                        } else {
                            if m.text_index.is_none() {
                                return Err(corrupt("text index without coverage"));
                            }
                            let (id, grams) = text_index::decode(bytes)?;
                            if node_tx(tx, id)?.kind != 4 {
                                return Err(corrupt("text index node type"));
                            }
                            tx.insert_new(&key(b'X', &[id]), &[])?;
                            totals.indexed_strings += 1;
                            for gram in grams {
                                pairs.push(key(b'G', &[gram, id]), Vec::new())?;
                                totals.postings += 1;
                            }
                        }
                    }
                }
            }
            lookup_blocks::append_sorted(tx, pairs.finish()?)?;
            // Needs this generation's forward edges, which append_sorted just wrote.
            placements::build(tx, &mut placement_roots, &mut totals)?;
            journal::fault("lookup_blocks_before_commit");
            if totals.nodes != m.max_node
                || totals.calls != m.max_call
                || totals.trajectories != m.max_trajectory
            {
                return Err(corrupt("catalog high water marks"));
            }
            if m.search_index.is_some()
                && (totals.indexed_nodes != totals.nodes || totals.indexed_calls != totals.calls)
            {
                return Err(corrupt("position coverage"));
            }
            if let Some(t) = &m.text_index
                && (t.strings != totals.strings || totals.indexed_strings != totals.strings)
            {
                return Err(corrupt("string coverage"));
            }
            totals.generation = m.generation;
            totals.commit = commit;
            totals.uuid = Some(format.uuid);
            tx.put(b"m", &journal::json(&totals)?)?;
            Ok(())
        })?;
        journal::fault("lookup_blocks_after_commit");
        self.totals = totals;
        self.replayed_generations += 1;
        Ok(())
    }
}
pub(super) use super::lookup_blocks::{PostingIter, posting_contains, posting_count};

fn stamp_key(uuid: Uuid) -> Vec<u8> {
    let mut k = vec![b'f'];
    k.extend_from_slice(uuid.as_bytes());
    k
}
fn stamp(m: &fs::Metadata) -> Vec<u8> {
    let mut v = Vec::new();
    for n in [
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime() as u64,
        m.mtime_nsec() as u64,
        m.ctime() as u64,
        m.ctime_nsec() as u64,
    ] {
        v.extend_from_slice(&n.to_be_bytes());
    }
    v
}
