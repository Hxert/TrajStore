# Implementation and parameter guide

## Problem and record identity

Agent applications repeatedly submit growing message histories. Storing each
complete request independently duplicates both text and nested structure.
TrajStore retains exact recorded input, output and metadata while sharing
repeated values and supporting restoration and exact input-text retrieval.
It does not reconstruct an agent's unrecorded state or infer missing responses.

A record contains `source`, `trajectory_key`, `call_key`, `source_sequence`,
`timestamp`, `valid`, `external_cid`, `input`, `output`, and `metadata`.
`trajectory_key` identifies a recorded trajectory/session **inside its source
namespace**. It is not a global identifier. `call_key` identifies the call;
`external_cid` preserves the benchmark's numeric call ID. Native internal IDs
are separate. Every baseline receives the same full canonical records.

## Storage and retrieval path

1. `codec.rs` validates and canonicalizes JSON without converting numeric
   tokens to floating point. `node.rs` represents typed values and sequences.
2. `store.rs` interns repeated values within a trajectory. Fingerprints identify
   candidates and equality is checked. The DAG layout also shares sequence
   groups; flat keeps flat sequence edges while retaining value sharing.
   DAG edges describe stored structure, not causal dependencies between actions.
3. `paged.rs`, `catalog.rs`, `lookup_codec.rs` and `lookup_blocks.rs` persist
   compact lookup structures, grouped adjacency and merged postings. Immutable
   payload pages are compressed. The persisted lookup is redb 4.4.0.
4. `index_repack.rs` performs an explicit, ordered rewrite after import. It
   validates equivalence and publishes atomically. It is not run before each query.
5. `text_index.rs` indexes Unicode trigrams from input string values. A query's
   trigrams identify candidate strings, which are checked against the original
   literal. Short literals use a fallback. This index is built from data, not a
   list of known benchmark search words.
6. `search.rs`, `positions.rs` and `placements.rs` connect matching strings to
   exact paths and calls. `auto` chooses between supported scope/content paths.
7. `workload.rs` implements the benchmark tasks; `analytics.rs` prepares
   process-local analytical facts and indexes. `journal.rs` and `format.rs`
   manage the committed persistent representation and recovery.

## Build, open, prepare and query are different costs

- **Build:** convert records, import, build indexes, and perform the final ordered
  rewrite. Charged once for each new database in the reported experiment.
- **Open:** validate and open a persisted Store in a new process.
- **Analytical preparation:** prepare disposable analytical structures for that
  process. The benchmark explicitly prepares them once and records the time.
- **Query:** execute a request on the already-open worker, serialize the complete
  result and send it to a buffered temporary output file. Hash comparison follows
  outside the query timer. No per-query worker restart is required.

`backfill-indexes` is a diagnostic command for process-local preparation;
it does not persist a materialized analytical index for the next process.

## Main profile and controls

| Setting | Main profile | Measured control |
| --- | --- | --- |
| Layout | `ts_dag` | `ts_flat` |
| Text candidates | enabled | `create --no-text-index` |
| Runtime page/node budget B | `--page-cache-mib 512` | 0, 128, 512, 1024, 2048 MiB |
| Lookup cache | `--lookup-cache-mib 64` | 8 and 512 MiB at B=512 |
| Planner | `--plan auto` | fixed throughout this experiment |
| Session | `--retain-cache --prepare-analytics` | two same-process sensitivity passes |
| Import | batches of 1,000; one final repack | unchanged for comparisons |

The reader uses FIFO eviction for decoded pages and validated nodes. This is a
budget for those objects, not a reservation or a bound on total process memory.
The lookup cache, analytical structures, temporary values, allocator overhead
and OS file cache are separate. Analytical indexes still grow with data size.
The 1,000-trajectory experiment is not proof of a total-memory bound at millions
of trajectories.

Changing B reuses the **same database files**. Disabling trigram is a separate
persistent-representation ablation that requires its own build. It saves storage
but may substantially increase scanning. The artifact does not claim a single
memory knob automatically compresses disk storage or accelerates every task.

The frozen CLI's plain `search` default remains `scope_first`. Reproduction
explicitly passes `auto`; the artifact does not silently change CLI defaults or
engine semantics. The plain query interface can materialize results; the
benchmark-worker protocol streams framed output without a total-output quota.
