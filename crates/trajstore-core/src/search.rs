//! Streaming exact search; large workspaces spill, and sorted output is merged from disk.
use super::*;
use crate::{
    positions::Relation,
    sort::{Sorted, Sorter},
};
use std::time::Instant;

/// Auto runs scope_first iff `selected_calls * SCOPE_CALL_WEIGHT` is below
/// the content plan's candidate count. Fitted once on a development grid and
/// frozen; see design/trajstore_v0/planner_calibration.json.
const SCOPE_CALL_WEIGHT: u64 = 200;

/// Elapsed nanoseconds, saturating; stage timers never fail a query.
pub(super) fn ns(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX)
}
impl Store {
    pub(super) fn prepare_positions(&mut self, mut batch: Option<&mut Batch>) -> Result<SpillMap> {
        let rebuild = self.manifest.search_index.is_none();
        let mut rows = SpillMap::new(catalog::WORKSPACE);
        if rebuild {
            for id in 1..=self.manifest.max_node {
                let node = self.node(id)?;
                let edges = positions::edges(&node.body, |child| {
                    Ok(matches!(self.node(child)?.body,Body::String(ref s) if s=="base64"))
                })?;
                rows.insert(
                    key(b'n', &[id]),
                    journal::json(&IndexRecord::Node { id, edges })?,
                )?;
            }
        }
        if let Some(b) = batch.as_mut() {
            for row in b.pending.prefix(b"N")? {
                let (_, v) = row?;
                let node = Node::decode(&v)?;
                let edges = positions::edges(&node.body, |child| {
                    if child > b.node_base {
                        Ok(matches!(b.node(child)?.body,Body::String(ref s) if s=="base64"))
                    } else {
                        Ok(matches!(self.node(child)?.body,Body::String(ref s) if s=="base64"))
                    }
                })?;
                rows.insert(
                    key(b'n', &[node.id]),
                    journal::json(&IndexRecord::Node { id: node.id, edges })?,
                )?;
            }
        }
        if rebuild {
            for id in self.call_ids() {
                rows.insert(
                    key(b'r', &[id.0]),
                    journal::json(&IndexRecord::Root {
                        call_id: id,
                        root: self.call(id)?.roots[0],
                    })?,
                )?;
            }
        }
        if let Some(b) = batch.as_mut() {
            for row in b.pending.prefix(b"C")? {
                let (_, v) = row?;
                let c: CallRecord = journal::decode(&v)?;
                rows.insert(
                    key(b'r', &[c.meta.call_id.0]),
                    journal::json(&IndexRecord::Root {
                        call_id: c.meta.call_id,
                        root: c.roots[0],
                    })?,
                )?;
            }
        }
        Ok(rows)
    }
    pub(super) fn persist_positions(&self, m: &mut Manifest, rows: &mut SpillMap) -> Result<u64> {
        let ns = rows.prefix(b"n")?;
        let rs = rows.prefix(b"r")?;
        let records = ns.chain(rs).map(|r| {
            let (k, v) = r?;
            Ok((number(&k[1..])?, v))
        });
        let files = format::write_records_stream(
            &self.root,
            self.format.uuid,
            m.generation,
            FileKind::Index,
            records,
            self.format.options.page_bytes,
            |_, _| Ok(()),
        )?;
        let bytes = files.iter().map(|f| f.bytes).sum();
        m.files.extend(files);
        m.search_index = Some(IndexState {
            version: 1,
            max_node: m.max_node,
            max_call: m.max_call,
        });
        Ok(bytes)
    }
    pub fn build_index(&mut self) -> Result<IndexReceipt> {
        self.usable()?;
        if self.manifest.search_index.is_some() {
            return Ok(self.index_receipt(true, 0));
        }
        if self.mode != OpenMode::Append {
            return Err(Error::InvalidQuery(
                "index construction requires append mode".into(),
            ));
        }
        let mut rows = self.prepare_positions(None)?;
        let mut m = self.manifest.clone();
        m.generation += 1;
        if self.format.minor >= 3 {
            m.files.clear();
        }
        self.failed = true;
        let result = (|| {
            let bytes = self.persist_positions(&mut m, &mut rows)?;
            journal::fault("after_data_sync");
            let (sha, commit_bytes) = journal::publish(
                &self.root,
                &self.format,
                &m,
                self.last_commit_sha,
                &mut self.log,
            )?;
            self.catalog.catch_up(&self.root, &self.format, &m, sha)?;
            self.manifest = m;
            self.last_commit_sha = sha;
            Ok(bytes + commit_bytes)
        })();
        match result {
            Ok(bytes) => {
                self.failed = false;
                Ok(self.index_receipt(false, bytes))
            }
            Err(e) => Err(e),
        }
    }
    fn index_receipt(&self, already_indexed: bool, new_file_bytes: u64) -> IndexReceipt {
        IndexReceipt {
            generation: self.generation(),
            already_indexed,
            indexed_nodes: self.catalog.totals.indexed_nodes as usize,
            indexed_calls: self.catalog.totals.indexed_calls as usize,
            reverse_edges: self.catalog.totals.edges,
            new_file_bytes,
        }
    }
    /// Collecting convenience API. Use query_workload for bounded, complete JSONL output.
    pub fn search(
        &mut self,
        literal: &str,
        scope: &Scope,
        options: &SearchOptions,
    ) -> Result<SearchResult> {
        let (sorted, mut stats) = self.search_sorted(literal, scope, options)?;
        let started = Instant::now();
        let mut previous = None;
        let hits = sorted
            .map(|r| {
                let (k, v) = r?;
                if previous.as_ref() == Some(&k) {
                    return Err(corrupt("duplicate search occurrence"));
                }
                previous = Some(k);
                journal::decode(&v)
            })
            .collect::<Result<Vec<_>>>()?;
        let elapsed = ns(started);
        stats.stage_ns.output += elapsed;
        stats.stage_ns.total += elapsed;
        Ok(SearchResult { hits, stats })
    }
    pub(super) fn search_sorted(
        &mut self,
        literal: &str,
        scope: &Scope,
        options: &SearchOptions,
    ) -> Result<(Sorted, SearchStats)> {
        self.usable()?;
        if self.manifest.search_index.is_none() {
            return Err(Error::UnsupportedQuery(
                "search index is absent; run index in append mode".into(),
            ));
        }
        if literal.is_empty() {
            return Err(Error::InvalidQuery("literal must not be empty".into()));
        }
        if scope
            .min_sequence
            .zip(scope.max_sequence)
            .is_some_and(|(a, b)| a > b)
        {
            return Err(Error::InvalidQuery(
                "min_sequence exceeds max_sequence".into(),
            ));
        }
        let before = self.read_counters;
        let mut stats = SearchStats {
            generation: self.generation(),
            requested_plan: options.plan,
            executed_plan: options.plan,
            ..SearchStats::default()
        };
        let started = Instant::now();
        let filter = self.scope_filter(scope)?;
        for row in self.scoped_rows(scope)? {
            let (_, projection) = row?;
            if options.order == SearchOrder::ExternalCid && projection.external_cid.is_none() {
                return Err(Error::InvalidQuery(
                    "external_cid order requires IDs on every selected call".into(),
                ));
            }
            stats.selected_calls += 1;
        }
        stats.stage_ns.scope = ns(started);
        let mut hits = HitSort::new(options.order)?;
        let grams = if self.manifest.text_index.is_some() {
            text_index::grams(literal)
        } else {
            Vec::new()
        };
        stats.text_index_used = !grams.is_empty();
        stats.trigram_keys = grams.len();
        let mut memory = Budget::new();
        let planned;
        let options = if options.plan == SearchPlan::Auto {
            let deciding = Instant::now();
            let candidates = self.candidate_estimate(&grams)?;
            stats.planner_candidates = candidates;
            let plan =
                if (stats.selected_calls as u64).saturating_mul(SCOPE_CALL_WEIGHT) < candidates {
                    SearchPlan::ScopeFirst
                } else {
                    SearchPlan::ContentPlacements
                };
            stats.executed_plan = plan;
            stats.stage_ns.candidates += ns(deciding);
            planned = SearchOptions {
                plan,
                ..options.clone()
            };
            &planned
        } else {
            options
        };
        if matches!(
            options.plan,
            SearchPlan::ContentFirst | SearchPlan::ContentPlacements
        ) {
            match self.content_first(
                literal,
                scope,
                &filter,
                options,
                &grams,
                &mut memory,
                &mut stats,
                &mut hits,
            ) {
                Ok(()) => (),
                Err(Error::PlanFallback(_)) => {
                    hits = HitSort::new(options.order)?;
                    stats.result_items = 0;
                    stats.fallback_count = 1;
                    stats.executed_plan = SearchPlan::ScopeFirst;
                    self.scope_first(literal, scope, &grams, &mut memory, &mut stats, &mut hits)?;
                }
                Err(e) => return Err(e),
            }
        } else {
            self.scope_first(literal, scope, &grams, &mut memory, &mut stats, &mut hits)?;
        }
        stats.result_items = hits.count;
        stats.workspace_peak_accounted_bytes = memory.peak;
        stats.page_reads = self.read_counters.pages - before.pages;
        stats.page_cache_hits = self.read_counters.hits - before.hits;
        stats.node_decodes = self.read_counters.node_decodes - before.node_decodes;
        stats.node_cache_hits = self.read_counters.node_hits - before.node_hits;
        stats.stored_bytes_read = self.read_counters.stored - before.stored;
        stats.decoded_bytes = self.read_counters.decoded - before.decoded;
        let finishing = Instant::now();
        let sorted = hits.sort.finish()?;
        stats.stage_ns.output += ns(finishing);
        stats.stage_ns.total = ns(started);
        Ok((sorted, stats))
    }
    fn match_string(
        &mut self,
        id: u64,
        literal: &str,
        memory: &mut Budget,
        stats: &mut SearchStats,
    ) -> Result<Vec<u64>> {
        let started = Instant::now();
        let node = self.node(id)?;
        let Body::String(ref text) = node.body else {
            return Err(corrupt("string candidate type"));
        };
        stats.unique_strings_verified += 1;
        let mut offsets = Vec::new();
        let (mut byte_start, mut cp_start) = (0, 0);
        while let Some(delta) = text[byte_start..].find(literal) {
            let at = byte_start + delta;
            cp_start += text[byte_start..at].chars().count() as u64;
            offsets.push(cp_start);
            byte_start = at + text[at..].chars().next().unwrap().len_utf8();
            cp_start += 1;
        }
        memory.peak = memory.peak.max(text.len() + offsets.capacity() * 8);
        stats.stage_ns.verify += ns(started);
        Ok(offsets)
    }
    fn positive(
        &mut self,
        id: u64,
        literal: &str,
        grams: &[u64],
        memo: &mut SpillMap,
        memory: &mut Budget,
        stats: &mut SearchStats,
    ) -> Result<bool> {
        let k = key(b'p', &[id]);
        if let Some(v) = memo.get(&k)? {
            return Ok(v == [1]);
        }
        stats.forward_nodes_visited += 1;
        let view = self.catalog.view();
        let n = self.node_meta(id)?;
        let found = if n.kind == 4 {
            let mut candidate = true;
            for &g in grams {
                if !catalog::posting_contains(&view, g, id)? {
                    candidate = false;
                    break;
                }
            }
            if candidate {
                if !grams.is_empty() {
                    stats.text_candidates += 1;
                }
                let offsets = self.match_string(id, literal, memory, stats)?;
                let yes = !offsets.is_empty();
                if yes {
                    memo.insert(key(b'm', &[id]), journal::json(&offsets)?)?;
                }
                yes
            } else {
                false
            }
        } else {
            let mut found = false;
            for edge in catalog::forward(&view, id)? {
                let e = edge?;
                if e.relation.visible()
                    && self.positive(e.child, literal, grams, memo, memory, stats)?
                {
                    found = true;
                }
            }
            found
        };
        memo.insert(k, vec![u8::from(found)])?;
        memory.peak = memory.peak.max(memo.peak_accounted);
        Ok(found)
    }
    fn scope_first(
        &mut self,
        literal: &str,
        scope: &Scope,
        grams: &[u64],
        memory: &mut Budget,
        stats: &mut SearchStats,
        hits: &mut HitSort,
    ) -> Result<()> {
        let started = Instant::now();
        let empty = self.text_candidates_empty(grams, stats)?;
        stats.stage_ns.candidates += ns(started);
        if empty {
            return Ok(());
        }
        let walking = Instant::now();
        let (verify0, emit0) = (stats.stage_ns.verify, stats.stage_ns.emit);
        let mut memo = SpillMap::new(catalog::WORKSPACE);
        for row in self.scoped_rows(scope)? {
            let (call_id, projection) = row?;
            let root = catalog::root(&self.catalog.view(), call_id)?;
            if self.positive(root, literal, grams, &mut memo, memory, stats)? {
                let mut expansion = Expansion {
                    view: self.catalog.view(),
                    memory,
                    stats,
                    hits,
                };
                expansion.forward(
                    root,
                    &Local::Value(Vec::new()),
                    call_id,
                    projection.external_cid,
                    &memo,
                )?;
            }
        }
        // Both forward walks (match marking and emission), net of the exact
        // string checks and row emission they call into.
        let inner = (stats.stage_ns.verify - verify0) + (stats.stage_ns.emit - emit0);
        stats.stage_ns.forward += ns(walking).saturating_sub(inner);
        Ok(())
    }
    /// Nodes a content plan would enumerate: the rarest trigram's posting
    /// count, 0 when some trigram has no postings, or every node when the
    /// literal yields no trigrams. Reads only `g` metadata rows.
    fn candidate_estimate(&self, grams: &[u64]) -> Result<u64> {
        if grams.is_empty() {
            return Ok(self.manifest.max_node);
        }
        let view = self.catalog.view();
        let mut least = u64::MAX;
        for &g in grams {
            least = least.min(catalog::posting_count(&view, g)?);
            if least == 0 {
                break;
            }
        }
        Ok(least)
    }
    fn text_candidates_empty(&self, grams: &[u64], stats: &mut SearchStats) -> Result<bool> {
        let view = self.catalog.view();
        let mut least = None;
        for &g in grams {
            let count = catalog::posting_count(&view, g)?;
            if count == 0 {
                return Ok(true);
            }
            if least.is_none_or(|(_, n)| count < n) {
                least = Some((g, count));
            }
        }
        let Some((seed, count)) = least else {
            // A short literal or absent text index provides no negative proof.
            return Ok(false);
        };
        stats.trigram_seed_postings = count as usize;
        // Stream only the shortest posting list, retaining one decoded block.
        // Stop at the first common ID: no candidate set or corpus-sized memo
        // is needed, and exact matching remains the existing search's job.
        for id in catalog::PostingIter::new(&view, seed)? {
            let id = id?;
            let mut common = true;
            for &g in grams {
                if g != seed && !catalog::posting_contains(&view, g, id)? {
                    common = false;
                    break;
                }
            }
            if common {
                return Ok(false);
            }
        }
        Ok(true)
    }
    /// Attributes content-first time to candidates (postings, scope domain,
    /// exact checks excluded), reverse expansion (row emission excluded),
    /// verify and emit. Accounts partial work too when a fallback interrupts.
    #[allow(clippy::too_many_arguments)]
    fn content_first(
        &mut self,
        literal: &str,
        scope: &Scope,
        filter: &ScopeFilter,
        options: &SearchOptions,
        grams: &[u64],
        memory: &mut Budget,
        stats: &mut SearchStats,
        hits: &mut HitSort,
    ) -> Result<()> {
        let started = Instant::now();
        let (verify0, emit0) = (stats.stage_ns.verify, stats.stage_ns.emit);
        let mut reverse_ns = 0;
        let result = self.content_first_stages(
            literal,
            scope,
            filter,
            options,
            grams,
            memory,
            stats,
            hits,
            &mut reverse_ns,
        );
        let verify = stats.stage_ns.verify - verify0;
        let emit = stats.stage_ns.emit - emit0;
        stats.stage_ns.candidates += ns(started).saturating_sub(reverse_ns + verify);
        stats.stage_ns.reverse += reverse_ns.saturating_sub(emit);
        result
    }
    #[allow(clippy::too_many_arguments)]
    fn content_first_stages(
        &mut self,
        literal: &str,
        scope: &Scope,
        filter: &ScopeFilter,
        options: &SearchOptions,
        grams: &[u64],
        memory: &mut Budget,
        stats: &mut SearchStats,
        hits: &mut HitSort,
        reverse_ns: &mut u64,
    ) -> Result<()> {
        let view = self.catalog.view();
        let candidates: Box<dyn Iterator<Item = Result<u64>>> = if grams.is_empty() {
            Box::new((1..=self.manifest.max_node).map(Ok))
        } else {
            let mut least = None;
            for &g in grams {
                let count = catalog::posting_count(&view, g)?;
                if count == 0 {
                    return Ok(());
                }
                if least.is_none_or(|(_, n)| count < n) {
                    least = Some((g, count));
                }
            }
            let (g, n) = least.unwrap();
            stats.trigram_seed_postings = n as usize;
            Box::new(catalog::PostingIter::new(&view, g)?)
        };
        for id in candidates {
            let id = id?;
            let n = self.node_meta(id)?;
            if n.kind != 4 {
                continue;
            }
            let domain: (String, String) = journal::decode(
                &view
                    .get(&key(b'D', &[n.trajectory]))?
                    .ok_or_else(|| corrupt("trajectory domain missing"))?,
            )?;
            if scope.source.as_ref().is_some_and(|s| s != &domain.0)
                || scope
                    .trajectory_key
                    .as_ref()
                    .is_some_and(|r| r != &domain.1)
            {
                continue;
            }
            let mut candidate = true;
            for &g in grams {
                if !catalog::posting_contains(&view, g, id)? {
                    candidate = false;
                    break;
                }
            }
            if !candidate {
                continue;
            }
            if !grams.is_empty() {
                stats.text_candidates += 1;
            }
            let offsets = self.match_string(id, literal, memory, stats)?;
            if !offsets.is_empty() {
                let mut expansion = Expansion {
                    view: view.clone(),
                    memory,
                    stats,
                    hits,
                };
                let walking = Instant::now();
                let walked = if options.plan == SearchPlan::ContentPlacements {
                    expansion.placements(id, &offsets, filter, &options.limits)
                } else {
                    expansion.reverse(
                        id,
                        &Local::Value(Vec::new()),
                        &offsets,
                        filter,
                        &options.limits,
                    )
                };
                *reverse_ns += ns(walking);
                walked?;
            }
        }
        Ok(())
    }
}
struct HitSort {
    sort: Sorter,
    order: SearchOrder,
    count: usize,
}
impl HitSort {
    fn new(order: SearchOrder) -> Result<Self> {
        Ok(Self {
            sort: Sorter::new(catalog::WORKSPACE)?,
            order,
            count: 0,
        })
    }
    fn emit(&mut self, hit: SearchHit) -> Result<()> {
        let id = if self.order == SearchOrder::ExternalCid {
            hit.external_cid
                .ok_or_else(|| corrupt("external CID missing"))?
        } else {
            hit.call_id.0
        };
        let mut k = key(b'h', &[id]);
        k.extend_from_slice(&string_key(b'p', &[&hit.json_pointer]));
        k.extend_from_slice(&hit.codepoint_offset.to_be_bytes());
        self.sort.push(k, journal::json(&hit)?)?;
        self.count += 1;
        Ok(())
    }
}
struct Budget {
    used: usize,
    peak: usize,
}
impl Budget {
    fn new() -> Self {
        Self { used: 0, peak: 0 }
    }
    fn charge(&mut self, n: usize) -> Result<()> {
        self.used = self
            .used
            .checked_add(n)
            .ok_or_else(|| Error::ResourceLimit("workspace address overflow".into()))?;
        self.peak = self.peak.max(self.used);
        Ok(())
    }
    fn release(&mut self, n: usize) {
        self.used = self.used.saturating_sub(n);
    }
}
#[derive(Clone)]
enum Token {
    Field(String),
    Index(u64),
}
#[derive(Clone)]
enum Local {
    Value(Vec<Token>),
    Sequence(u64, Vec<Token>),
}
impl Local {
    fn tokens(&self) -> &[Token] {
        match self {
            Self::Value(v) | Self::Sequence(_, v) => v,
        }
    }
    fn cost(&self) -> usize {
        512 + self
            .tokens()
            .iter()
            .map(|t| {
                128 + match t {
                    Token::Field(s) => 4 * s.len(),
                    Token::Index(_) => 32,
                }
            })
            .sum::<usize>()
    }
    fn pointer(&self) -> Result<String> {
        let Self::Value(tokens) = self else {
            return Err(corrupt("sequence coordinate at input root"));
        };
        let mut path = String::new();
        for token in tokens {
            path.push('/');
            match token {
                Token::Field(key) => path.push_str(&key.replace('~', "~0").replace('/', "~1")),
                Token::Index(index) => path.push_str(&index.to_string()),
            }
        }
        Ok(path)
    }
    fn down(&self, r: &Relation) -> Result<Self> {
        match (self, r) {
            (Self::Value(path), Relation::Field { key, .. }) => {
                let mut p = path.clone();
                p.push(Token::Field(key.clone()));
                Ok(Self::Value(p))
            }
            (Self::Value(path), Relation::Flat { index }) => {
                let mut p = path.clone();
                p.push(Token::Index(*index));
                Ok(Self::Value(p))
            }
            (Self::Value(path), Relation::Array { .. }) => Ok(Self::Sequence(0, path.clone())),
            (Self::Sequence(base, path), Relation::Inner { base: delta, .. }) => {
                Ok(Self::Sequence(
                    base.checked_add(*delta)
                        .ok_or_else(|| corrupt("array offset overflow"))?,
                    path.clone(),
                ))
            }
            (Self::Sequence(base, path), Relation::Leaf { index }) => {
                let mut p = path.clone();
                p.push(Token::Index(
                    base.checked_add(*index)
                        .ok_or_else(|| corrupt("array offset overflow"))?,
                ));
                Ok(Self::Value(p))
            }
            _ => Err(corrupt("forward position coordinate type")),
        }
    }
    fn up(&self, r: &Relation) -> Result<Self> {
        match (self, r) {
            (Self::Value(path), Relation::Field { key, .. }) => {
                let mut p = path.clone();
                p.insert(0, Token::Field(key.clone()));
                Ok(Self::Value(p))
            }
            (Self::Value(path), Relation::Flat { index }) => {
                let mut p = path.clone();
                p.insert(0, Token::Index(*index));
                Ok(Self::Value(p))
            }
            (Self::Value(path), Relation::Leaf { index }) => {
                Ok(Self::Sequence(*index, path.clone()))
            }
            (Self::Sequence(index, path), Relation::Inner { base, end }) => {
                let i = base
                    .checked_add(*index)
                    .ok_or_else(|| corrupt("array offset overflow"))?;
                if i >= *end {
                    return Err(corrupt("sequence position outside child"));
                }
                Ok(Self::Sequence(i, path.clone()))
            }
            (Self::Sequence(index, path), Relation::Array { len }) => {
                if index >= len {
                    return Err(corrupt("array position outside length"));
                }
                let mut p = path.clone();
                p.insert(0, Token::Index(*index));
                Ok(Self::Value(p))
            }
            _ => Err(corrupt("reverse position coordinate type")),
        }
    }
}

struct Expansion<'a> {
    view: paged::View,
    memory: &'a mut Budget,
    stats: &'a mut SearchStats,
    hits: &'a mut HitSort,
}
impl Expansion<'_> {
    fn emit(
        &mut self,
        call_id: CallId,
        external_cid: Option<u64>,
        local: &Local,
        offsets: &[u64],
    ) -> Result<()> {
        let started = Instant::now();
        let path = local.pointer()?;
        self.push_rows(call_id, external_cid, &path, offsets)?;
        self.stats.stage_ns.emit += ns(started);
        Ok(())
    }
    /// `emit` for a pointer that is already rendered (placement rows).
    fn emit_at(
        &mut self,
        call_id: CallId,
        external_cid: Option<u64>,
        pointer: &str,
        offsets: &[u64],
    ) -> Result<()> {
        let started = Instant::now();
        self.push_rows(call_id, external_cid, pointer, offsets)?;
        self.stats.stage_ns.emit += ns(started);
        Ok(())
    }
    fn push_rows(
        &mut self,
        call_id: CallId,
        external_cid: Option<u64>,
        pointer: &str,
        offsets: &[u64],
    ) -> Result<()> {
        for &offset in offsets {
            self.hits.emit(SearchHit {
                call_id,
                external_cid,
                json_pointer: pointer.to_string(),
                codepoint_offset: offset,
            })?;
        }
        Ok(())
    }
    fn forward(
        &mut self,
        id: u64,
        local: &Local,
        call_id: CallId,
        external_cid: Option<u64>,
        memo: &SpillMap,
    ) -> Result<()> {
        self.stats.forward_nodes_visited += 1;
        if let Some(v) = memo.get(&key(b'm', &[id]))? {
            let offsets: Vec<u64> = journal::decode(&v)?;
            self.emit(call_id, external_cid, local, &offsets)?;
        }
        for edge in catalog::forward(&self.view, id)? {
            let edge = edge?;
            if edge.relation.visible()
                && memo.get(&key(b'p', &[edge.child]))?.as_deref() == Some(&[1])
            {
                let next = local.down(&edge.relation)?;
                let cost = next.cost();
                self.memory.charge(cost)?;
                self.forward(edge.child, &next, call_id, external_cid, memo)?;
                self.memory.release(cost);
            }
        }
        Ok(())
    }
    /// The placement-table equivalent of `reverse`: every `(pointer, call)`
    /// the string occupies is read from its `V` row instead of being derived by
    /// walking reverse edges. Emits the same rows: scope is applied per call,
    /// and every offset yields one row at that call and pointer.
    fn placements(
        &mut self,
        id: u64,
        offsets: &[u64],
        filter: &ScopeFilter,
        limits: &SearchLimits,
    ) -> Result<()> {
        if limits
            .placements
            .is_some_and(|n| self.stats.placement_candidates >= n)
        {
            return Err(Error::PlanFallback(
                "caller-requested reverse placement threshold".into(),
            ));
        }
        self.stats.placement_candidates += 1;
        let Some((entries, bytes)) = placements::row(&self.view, id)? else {
            // Not reachable from any input root: reverse would emit nothing too.
            return Ok(());
        };
        self.stats.placement_bytes += bytes as u64;
        for (pointer, runs) in entries {
            self.stats.placement_entries += 1;
            for (start, end) in runs {
                for call in start..end {
                    self.stats.placement_calls += 1;
                    let call = CallId(call);
                    let projection = catalog::scope_row(&self.view, call)?;
                    if filter.admits(&projection) {
                        self.emit_at(call, projection.external_cid, &pointer, offsets)?;
                    }
                }
            }
        }
        Ok(())
    }
    fn reverse(
        &mut self,
        id: u64,
        local: &Local,
        offsets: &[u64],
        filter: &ScopeFilter,
        limits: &SearchLimits,
    ) -> Result<()> {
        if limits
            .placements
            .is_some_and(|n| self.stats.placement_candidates >= n)
        {
            return Err(Error::PlanFallback(
                "caller-requested reverse placement threshold".into(),
            ));
        }
        self.stats.placement_candidates += 1;
        for call in catalog::roots(&self.view, id)? {
            let call = call?;
            let projection = catalog::scope_row(&self.view, call)?;
            if filter.admits(&projection) {
                self.emit(call, projection.external_cid, local, offsets)?;
            }
        }
        for edge in catalog::reverse(&self.view, id)? {
            let (parent, relation) = edge?;
            if limits
                .reverse_edges
                .is_some_and(|n| self.stats.reverse_edges_visited >= n)
            {
                return Err(Error::PlanFallback(
                    "caller-requested reverse edge threshold".into(),
                ));
            }
            self.stats.reverse_edges_visited += 1;
            if !relation.visible() {
                continue;
            }
            let next = local.up(&relation)?;
            let cost = next.cost();
            self.memory.charge(cost)?;
            self.reverse(parent, &next, offsets, filter, limits)?;
            self.memory.release(cost);
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    // Construct the previous manifest schema, keeping real canonical payload/catalog files.
    // This avoids relying on the developer's data directory or another executable.
    fn legacy_store(root: &Path, target: &Path) {
        let source = Store::open(root, OpenMode::Read).unwrap();
        fs::create_dir(target).unwrap();
        for dir in ["segments", "catalogs", "indexes", "manifests"] {
            fs::create_dir(target.join(dir)).unwrap();
        }
        fs::copy(root.join("FORMAT"), target.join("FORMAT")).unwrap();
        fs::write(target.join("LOCK"), []).unwrap();
        let mut log = OpenOptions::new()
            .create_new(true)
            .append(true)
            .read(true)
            .open(target.join("commit.log"))
            .unwrap();
        let mut manifest = source.manifest.clone();
        manifest.files.retain(|f| f.kind != FileKind::Index);
        manifest.search_index = None;
        for f in &manifest.files {
            fs::copy(f.path(root), f.path(target)).unwrap();
        }
        let initial = Manifest {
            generation: 1,
            store_uuid: manifest.store_uuid,
            format_sha256: manifest.format_sha256,
            files: Vec::new(),
            max_node: 0,
            max_call: 0,
            max_trajectory: 0,
            search_index: None,
            text_index: None,
        };
        let (previous, _) =
            journal::publish(target, &source.format, &initial, [0; 32], &mut log).unwrap();
        assert_eq!(manifest.generation, 2);
        journal::publish(target, &source.format, &manifest, previous, &mut log).unwrap();
    }

    #[test]
    fn legacy_index_upgrade_and_append_are_atomic_and_reopenable() {
        for explicit_index in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let source = temp.path().join("source");
            let target = temp.path().join("legacy");
            let mut store = Store::create(
                &source,
                Options {
                    text_index: false,
                    ..Options::default()
                },
            )
            .unwrap();
            let row = CanonicalCall::from_json(br#"{"source":"s","trajectory_key":"t","call_key":"a","source_sequence":0,"valid":true,"input":["banana"],"output":null,"metadata":{}}"#).unwrap();
            store.append_batch([Ok(row.clone())]).unwrap();
            drop(store);
            legacy_store(&source, &target);
            let mut legacy = Store::open(&target, OpenMode::Read).unwrap();
            assert!(!legacy.inspect().unwrap().search_index_ready);
            assert_eq!(
                legacy.restore_bytes(CallId(1), Field::Input).unwrap(),
                br#"["banana"]"#
            );
            assert!(matches!(
                legacy.search("ana", &Scope::default(), &SearchOptions::default()),
                Err(Error::UnsupportedQuery(_))
            ));
            assert!(legacy.build_index().is_err());
            drop(legacy);
            let mut legacy = Store::open(&target, OpenMode::Append).unwrap();
            if explicit_index {
                let receipt = legacy.build_index().unwrap();
                assert!(!receipt.already_indexed);
                assert_eq!(receipt.indexed_calls, 1);
                let receipt = legacy.build_index().unwrap();
                assert!(receipt.already_indexed);
                assert_eq!(receipt.new_file_bytes, 0);
            }
            let mut second = row;
            second.call_key = "b".into();
            legacy.append_batch([Ok(second)]).unwrap();
            drop(legacy);
            let mut legacy = Store::open(target, OpenMode::Read).unwrap();
            legacy.verify().unwrap();
            for plan in [
                SearchPlan::ScopeFirst,
                SearchPlan::ContentFirst,
                SearchPlan::ContentPlacements,
                SearchPlan::Auto,
            ] {
                let found = legacy
                    .search(
                        "ana",
                        &Scope::default(),
                        &SearchOptions {
                            plan,
                            ..SearchOptions::default()
                        },
                    )
                    .unwrap();
                assert_eq!(found.hits.len(), 4);
            }
        }
    }
}
