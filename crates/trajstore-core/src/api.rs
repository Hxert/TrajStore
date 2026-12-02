use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CallId(pub u64);

#[derive(Debug, Copy, Clone, Eq, PartialEq, Serialize, Deserialize, Default)]
pub enum Mechanism {
    #[serde(rename = "ts_flat")]
    Flat,
    #[default]
    #[serde(rename = "ts_dag")]
    Sequence,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Options {
    pub mechanism: Mechanism,
    pub page_bytes: usize,
    /// Shared accounted budget for decoded pages and validated nodes; oversize entries bypass it.
    pub page_cache_bytes: usize,
    /// Content-derived Unicode trigram candidates; exact search still verifies every candidate.
    /// Missing in older FORMAT files means disabled, preserving their checksums.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub text_index: bool,
    /// Old FORMAT fields are retained for checksum compatibility, never enforced.
    #[doc(hidden)]
    #[serde(
        default,
        rename = "catalog_budget_bytes",
        skip_serializing_if = "Option::is_none"
    )]
    pub legacy_catalog_budget_bytes: Option<usize>,
    #[doc(hidden)]
    #[serde(
        default,
        rename = "batch_budget_bytes",
        skip_serializing_if = "Option::is_none"
    )]
    pub legacy_batch_budget_bytes: Option<usize>,
    /// Preserves old FORMAT checksums only; never limits index construction or loading.
    #[doc(hidden)]
    #[serde(
        default,
        rename = "index_budget_bytes",
        skip_serializing_if = "Option::is_none"
    )]
    pub legacy_index_budget_bytes: Option<usize>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            mechanism: Mechanism::Sequence,
            page_bytes: 65536,
            page_cache_bytes: 512 * 1024 * 1024,
            text_index: true,
            legacy_catalog_budget_bytes: None,
            legacy_batch_budget_bytes: None,
            legacy_index_budget_bytes: None,
        }
    }
}
impl Options {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.page_bytes == 0 {
            return Err(Error::InvalidInput("page target must be positive".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum OpenMode {
    Read,
    Append,
}

#[derive(Debug, Copy, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Field {
    Input,
    Output,
    Metadata,
}
impl Field {
    pub(crate) fn index(self) -> usize {
        match self {
            Self::Input => 0,
            Self::Output => 1,
            Self::Metadata => 2,
        }
    }
}

/// Native input is one envelope per line; payloads are JSON values, not quoted JSON.
#[derive(Debug, Clone)]
pub struct CanonicalCall {
    pub source: String,
    pub trajectory_key: String,
    pub call_key: String,
    pub source_sequence: u64,
    pub timestamp: Option<String>,
    pub valid: bool,
    pub external_cid: Option<u64>,
    pub input_json: Vec<u8>,
    pub output_json: Vec<u8>,
    pub metadata_json: Vec<u8>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputEnvelope {
    source: String,
    trajectory_key: String,
    call_key: String,
    source_sequence: u64,
    timestamp: Option<String>,
    valid: bool,
    external_cid: Option<u64>,
    input: Box<RawValue>,
    output: Box<RawValue>,
    metadata: Box<RawValue>,
}
impl CanonicalCall {
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        let mut decoder = serde_json::Deserializer::from_slice(bytes);
        decoder.disable_recursion_limit();
        let v = InputEnvelope::deserialize(&mut decoder)
            .map_err(|e| Error::InvalidInput(e.to_string()))?;
        decoder
            .end()
            .map_err(|e| Error::InvalidInput(e.to_string()))?;
        Ok(Self {
            source: v.source,
            trajectory_key: v.trajectory_key,
            call_key: v.call_key,
            source_sequence: v.source_sequence,
            timestamp: v.timestamp,
            valid: v.valid,
            external_cid: v.external_cid,
            input_json: v.input.get().as_bytes().to_vec(),
            output_json: v.output.get().as_bytes().to_vec(),
            metadata_json: v.metadata.get().as_bytes().to_vec(),
        })
    }
    pub(crate) fn validate(&self) -> Result<()> {
        for s in [&self.source, &self.trajectory_key, &self.call_key] {
            if s.is_empty() {
                return Err(Error::InvalidInput(
                    "identity strings must not be empty".into(),
                ));
            }
        }
        if self.external_cid == Some(0) {
            return Err(Error::InvalidInput("external ID must be positive".into()));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CallMetadata {
    pub call_id: CallId,
    pub external_cid: Option<u64>,
    pub source: String,
    pub trajectory_key: String,
    pub call_key: String,
    pub source_sequence: u64,
    pub ingest_ordinal: u64,
    pub timestamp: Option<String>,
    pub valid: bool,
    pub input_kind: String,
    pub input_bytes: u64,
    pub message_count: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct CommitReceipt {
    pub generation: u64,
    pub call_ids: Vec<CallId>,
    pub inserted_calls: usize,
    pub already_present_calls: usize,
    pub new_file_bytes: u64,
}
/// Explicit offline maintenance. Consumes the Store; the next operation reopens it.
/// No canonical files, record identifiers, generations or query semantics change.
#[derive(Debug, Serialize, Deserialize)]
pub struct IndexRepackReceipt {
    pub operation: String,
    pub store_uuid: String,
    pub generation: u64,
    pub published: bool,
    pub entries_verified: u64,
    pub kv_sha256: String,
    pub before_bytes: u64,
    pub after_bytes: u64,
    pub before_allocated_bytes: u64,
    pub after_allocated_bytes: u64,
    pub source_cache_budget_bytes: usize,
    pub destination_cache_budget_bytes: usize,
    pub copy_and_compact_seconds: f64,
    pub validation_seconds: f64,
    pub publish_seconds: f64,
    pub elapsed_seconds: f64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct InspectReport {
    /// Effective decoded page/node cache budget for this reader; not a process limit.
    #[serde(default)]
    pub page_cache_budget_bytes: usize,
    /// Lazy analytical cache, separate from bounded page/lookup caches.
    #[serde(default)]
    pub analytical_indexes_ready: bool,
    #[serde(default)]
    pub analytical_index_calls: usize,
    /// Logical allocations; excludes allocator overhead and is not process RSS.
    #[serde(default)]
    pub analytical_index_accounted_bytes: usize,
    pub paged_index_file_bytes: u64,
    pub paged_index_cache_budget_bytes: usize,
    pub reader_cache_entries: usize,
    pub reader_cache_capacity: usize,
    pub workspace_map_budget_bytes: usize,

    pub engine_version: String,
    pub format_version: String,
    pub mechanism: Mechanism,
    pub generation: u64,
    pub store_uuid: String,
    pub calls: usize,
    pub trajectories: usize,
    pub nodes: usize,
    pub committed_data_files: usize,
    pub logical_file_bytes: u64,
    pub allocated_file_bytes: u64,
    pub physical_files: usize,
    pub catalog_accounted_bytes: usize,
    pub cached_page_bytes: usize,
    #[serde(default)]
    pub cached_node_bytes: usize,
    pub search_index_ready: bool,
    pub index_accounted_bytes: usize,
    pub index_file_bytes: u64,
    pub reverse_edges: usize,
    #[serde(default)]
    pub text_index_ready: bool,
    #[serde(default)]
    pub text_index_file_bytes: u64,
    #[serde(default)]
    pub text_index_accounted_bytes: usize,
    #[serde(default)]
    pub text_index_strings: u64,
    #[serde(default)]
    pub text_index_postings: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct VerifyReport {
    pub generation: u64,
    pub calls_verified: usize,
    pub nodes_verified: usize,
    pub canonical_bytes_verified: u64,
    pub indexed_nodes_verified: usize,
    pub reverse_edges_verified: usize,
}

/// Sequence bounds are inclusive. No filter implies all recorded calls.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scope {
    pub source: Option<String>,
    pub trajectory_key: Option<String>,
    pub min_sequence: Option<u64>,
    pub max_sequence: Option<u64>,
    pub valid_only: bool,
}
impl Scope {
    pub(crate) fn contains(&self, c: &CallMetadata) -> bool {
        self.source.as_ref().is_none_or(|s| s == &c.source)
            && self
                .trajectory_key
                .as_ref()
                .is_none_or(|s| s == &c.trajectory_key)
            && self.min_sequence.is_none_or(|n| c.source_sequence >= n)
            && self.max_sequence.is_none_or(|n| c.source_sequence <= n)
            && (!self.valid_only || c.valid)
    }
}
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchPlan {
    #[default]
    ScopeFirst,
    /// Trigram candidates and exact matching, then reverse edges to input roots.
    ContentFirst,
    /// Same candidates and matching, then the materialized placement table
    /// (`V` rows) instead of the reverse-edge walk. Output is identical.
    ContentPlacements,
    /// Chooses `scope_first` or `content_placements` per query from two
    /// quantities known before either runs: the calls the scope selects and
    /// the candidate nodes the content plan would enumerate. Coefficients are
    /// frozen in design/trajstore_v0/planner_calibration.json.
    Auto,
}
#[derive(Debug, Copy, Clone, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchOrder {
    #[default]
    CallId,
    ExternalCid,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchLimits {
    /// Compatibility only: the old workspace quota is no longer enforced.
    pub workspace_bytes: usize,
    /// Optional caller-requested plan switch; never truncates results. None by default.
    pub reverse_edges: Option<u64>,
    pub placements: Option<u64>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SearchOptions {
    pub plan: SearchPlan,
    pub order: SearchOrder,
    pub limits: SearchLimits,
}
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub struct SearchHit {
    pub call_id: CallId,
    pub external_cid: Option<u64>,
    pub json_pointer: String,
    pub codepoint_offset: u64,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SearchStats {
    pub generation: u64,
    pub requested_plan: SearchPlan,
    pub executed_plan: SearchPlan,
    pub selected_calls: usize,
    pub unique_strings_verified: u64,
    #[serde(default)]
    pub text_index_used: bool,
    #[serde(default)]
    pub trigram_keys: usize,
    #[serde(default)]
    pub trigram_seed_postings: usize,
    #[serde(default)]
    pub text_candidates: usize,
    pub forward_nodes_visited: u64,
    pub reverse_edges_visited: u64,
    /// Placement candidates examined. `content_first` counts every node its
    /// reverse walk reaches; `content_placements` counts one `V` lookup per
    /// matching string, including strings with no input placement (output- or
    /// metadata-only). `SearchLimits::placements` applies in both plans.
    pub placement_candidates: u64,
    /// `content_placements`: `(string, pointer)` entries decoded from `V` rows,
    /// the call IDs they expand to, and the `V` value bytes read.
    #[serde(default)]
    pub placement_entries: u64,
    #[serde(default)]
    pub placement_calls: u64,
    #[serde(default)]
    pub placement_bytes: u64,
    pub result_items: usize,
    pub fallback_count: u64,
    pub workspace_peak_accounted_bytes: usize,
    pub page_reads: u64,
    pub page_cache_hits: u64,
    #[serde(default)]
    pub node_decodes: u64,
    #[serde(default)]
    pub node_cache_hits: u64,
    pub stored_bytes_read: u64,
    pub decoded_bytes: u64,
    /// `auto`: the candidate-node estimate the planner compared against
    /// `selected_calls`; 0 for explicit plans.
    #[serde(default)]
    pub planner_candidates: u64,
    /// Wall time inside each search stage, in nanoseconds. Diagnostic only:
    /// stages overlap the counters above and are not additive with page reads.
    #[serde(default)]
    pub stage_ns: SearchStages,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct SearchStages {
    /// Resolving the scope and counting the calls it selects.
    pub scope: u64,
    /// Candidate generation: trigram postings and the trajectory-domain check
    /// (content_first), or the empty-candidate proof (scope_first).
    pub candidates: u64,
    /// Exact substring matching inside candidate strings.
    pub verify: u64,
    /// Reverse-edge walk from a matching string to its input roots
    /// (content_first), or reading and expanding its placement row
    /// (content_placements); row emission excluded in both.
    pub reverse: u64,
    /// Forward walks over the scope's calls, excluding exact matching and row
    /// emission (scope_first only).
    pub forward: u64,
    /// Rendering pointers and pushing one row per occurrence into the sorter.
    pub emit: u64,
    /// Merging the sorter and decoding or writing the ordered rows.
    pub output: u64,
    /// The whole search, scope through output.
    pub total: u64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct SearchResult {
    pub hits: Vec<SearchHit>,
    pub stats: SearchStats,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct IndexReceipt {
    pub generation: u64,
    pub already_indexed: bool,
    pub indexed_nodes: usize,
    pub indexed_calls: usize,
    pub reverse_edges: usize,
    pub new_file_bytes: u64,
}

/// Frozen call-input-screen-v1 workload; all payload processing stays native.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkloadQuery {
    pub template: String,
    pub mode: String,
    pub source: String,
    pub qid: Option<String>,
    pub rid: Option<String>,
    pub cid: Option<u64>,
    pub min_seq: Option<u64>,
    pub max_seq: Option<u64>,
    #[serde(default)]
    pub valid_only: bool,
    pub needle: Option<String>,
    pub k: Option<u64>,
    // T12-T19 analytical query parameters
    pub tool_name: Option<String>,
    pub threshold: Option<u64>,
    pub min_turns: Option<u64>,
    pub status_list: Option<Vec<String>>,
    pub status_codes: Option<Vec<String>>, // T22: error status codes to filter
    pub model_name: Option<String>,
    pub tool_a: Option<String>,
    pub tool_b: Option<String>,
    pub min_tools: Option<u64>,
    pub limit: Option<u64>,
    pub percentiles: Option<Vec<u64>>, // T14: percentiles to compute
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadStats {
    pub generation: u64,
    pub rows: u64,
    pub bytes: u64,
    pub search: Option<SearchStats>,
    #[serde(default)]
    pub query_time_us: u64,
    /// Included in query_time_us on the first analytical query if not prepared.
    #[serde(default)]
    pub analytics_prepare_us: u64,
}
