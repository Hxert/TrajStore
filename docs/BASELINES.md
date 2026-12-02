# Baseline implementations

All entries below are implemented in this artifact. They store complete canonical
records and preserve exact output semantics. Auxiliary metadata, dictionaries,
indexes and analytical tables are charged to each method's serving storage and
build time. The source code is copied from the measured freeze.

| ID | Representation and execution path |
| --- | --- |
| `ts_dag` | TrajStore Rust engine; typed-value sharing plus shared sequence structure, compact persistent lookup, trigram candidates and exact path placement. |
| `ts_flat` | Same engine and contracts with flat sequence representation; value sharing remains enabled. |
| `postgres` | PostgreSQL plain layout: full canonical per-call JSON text, metadata and `pg_trgm` GIN indexes; exact input-leaf checks after candidate filtering; SQL analytical tables. |
| `postgres_shared` | Custom PostgreSQL shared-unit schema: whole input units stored once, call-to-unit membership, output/metadata and analytical tables. GIN indexes filter unit candidates; the adapter restores exact input leaves and paths. It does not reproduce TrajStore's recursive DAG. |
| `duckdb` | DuckDB native database tables, metadata and analytical tables; SQL filtering and residual exact matching. The 1,000-tier build failed with OOM; no query timings are imputed. |
| `parquet` | Zstd-compressed Parquet tables read through DuckDB views, with exact matching in the adapter. It differs from building a DuckDB native database. |
| `file_zstd` | Independently compressed per-call Zstd frames with SQLite offset/metadata and auxiliary analytical access. Matching requires reading/decompressing applicable records. |
| `agentfootprint_cas` | The vendored authors' CAS compactor core externalizes sufficiently long strings into compressed shared objects. Our adapter supplies exact reconstruction and the common benchmark queries. |
| `agentfootprint_cas_zstd` | Same CAS core plus compressed record skeletons, a storage control. |
| `rstore_bu_k1_c256` | Local offline RStore-style version layout, bottom-up, k=1, 256 KiB chunks. |
| `rstore_bu_k4_c256` | Same adaptation, bottom-up, k=4, 256 KiB chunks. |
| `rstore_sh_k4_c256` | Same adaptation, shingles, k=4, 256 KiB chunks. |
| `rstore_bu_k4_c1024` | Same adaptation, bottom-up, k=4, 1,024 KiB chunks. |

The RStore-style implementations are **local adaptations**, not a claim to run
the original full RStore engine. AgentFootprint uses its original CAS core plus
our query adapter; its license and commit identity are retained.

## Code map

- `benchmark/baselines/scripts/trajectory_backends.py`: generic builds,
  restoration, PostgreSQL/DuckDB/Parquet/file execution.
- `trajectory_paper_backends.py`: CAS and RStore-style storage/query adapters.
- `rstore_layout.py`: offline version/chunk organization.
- `trajectory_analytics.py`, `analytical_tables.py`: recorded-fact extraction
  and shared analytical output contracts.
- `benchmark/harness/baseline.py`: the measured long-lived baseline workers,
  charged per-method conversion and PostgreSQL lifecycle.
- `benchmark/harness/runtime.py`: measured build, query, output validation and
  memory boundaries for all methods.

The main run used PostgreSQL shared's **content-first** path and TrajStore's
**auto** path. Top-level fields in the frozen protocol define these actual
settings; the protocol's inherited `method_definitions` include earlier planner
descriptions and do not override them.

All methods receive 8 CPUs and **16 GiB total**. PostgreSQL server and client run
inside the same container/cgroup. `shared_buffers=3GB`, `work_mem=64MB` and
`maintenance_work_mem=512MB` are internal allocations within that limit, not
additional host allowances. DuckDB's buffer budget is 12 GiB, build threads=2,
query threads=8; its process is still subject to the same total cgroup limit.
