# Building and reproducing

All paths below are relative to the artifact directory. Use a new output path
for each execution. These commands are instructions; preparing this handoff
does not launch the private experiment.

## 1. Native engine and tests

Use the recorded Rust 1.99.1 toolchain and included Cargo.lock:

```bash
cargo build --locked --release -p trajstore-cli
cargo test --locked --workspace --all-features
python3 tools/smoke.py --binary target/release/trajstore
```

Add `--offline` to Cargo commands if all dependencies are already cached.
The full tests include large-record and crash-injection cases, so they take
longer than the tiny smoke check. `--all-features` enables the test failpoints;
the ordinary release build above uses the default features.

For a manual example:

```bash
mkdir -p .runs
target/release/trajstore create --store .runs/demo-store --mechanism ts_dag
target/release/trajstore import --store .runs/demo-store --input examples/analytics.jsonl --batch-records 3 --repack-index
target/release/trajstore search --store .runs/demo-store --literal error --plan auto
target/release/trajstore verify --store .runs/demo-store
```

The public CLI is independent of Python. Import is append-oriented; the example
must not reuse an existing Store when intending a fresh experiment.

## 2. Build the benchmark image

For Linux containers with cgroup v2 and at least 8 available CPUs:

```bash
docker build -f environment/Dockerfile -t trajstore-artifact:0.5.3 .
```

This builds the frozen Rust source and installs the minimal measured Python
dependencies in a PostgreSQL 18.6 image. The historical experiment used
Linux ARM64. Rebuilding on another architecture is useful for functionality but
is a different performance environment. Image construction requires network
access; benchmark execution uses `--pull never --network none`.

The new Dockerfile is a portable source-build recipe, not a claim that it
recreates the historical image digest bit for bit. The original image and
binary SHA-256 values remain in `provenance/original/`. A launcher receipt
records the actual image used, architecture and enforced resource settings.

## 3. Run all backend correctness checks on synthetic data

```bash
python3 tools/benchmark.py gate --image trajstore-artifact:0.5.3 --out .runs/gate-01
```

On a machine where Docker is not on PATH, add `--docker /path/to/docker` or set
`DOCKER`. The launcher checks for an idle Docker host, creates a uniquely named
volume/container, and mounts the packaged frozen workers read-only. The gate
checks 76 fixture requests on 15 configurations: 13 main methods and both
unindexed TrajStore controls. It is untimed correctness work, not paper data.
No external corpus or database password is needed.

The database server and client run in the same 16 GiB cgroup; total CPU quota is
8, swap allowance is zero and CPUs are 0–7. The worker checks these settings.
The gate aborts on an output mismatch. Its `gate.json`, full check records,
receipt and log are under the new output directory. Created containers and
volumes are retained for inspection; this launcher does not run pruning commands.

## 4. Inspect or repeat the full private-data schedule

Read-only schedule inspection:

```bash
python3 tools/benchmark.py plan
python3 tools/benchmark.py plan --main-only
```

Exact full reproduction with authorized external inputs:

```bash
python3 tools/benchmark.py run \
  --image trajstore-artifact:0.5.3 \
  --prepared /absolute/path/to/PREPARED \
  --inputs /absolute/path/to/INPUTS \
  --out .runs/private-reproduction-01
```

Add `--main-only` to omit sensitivity measurements. Both modes run the synthetic
gate first. The launcher checks the cohort and query/oracle hashes, runs methods
serially, creates fresh per-method stores, and retains failures. It does not
retry failed builds or queries. It does not mount or overwrite historical
experiment volumes. Enough host/Docker disk space is needed for source,
independent stores, conversion staging, final index rewrite and output scratch;
the measured serving sizes alone are not a sufficient disk allowance.

Each action retains a receipt and raw measurements. The standard full schedule
contains 50 possible measurement/verification actions plus the gate; a failed
build causes dependent actions to be skipped. Two indexed builds are reused for
all ordinary cache settings. The no-text controls each require a separate build.

**Timing:** one build and one persistent main query session per method; the
fixed 109 requests are shuffled with seed 1701. Native `auto`, 512 MiB decoded
cache, 64 MiB lookup cache, retained session caches and one analytical preparation
are explicit. Sensitivity uses one session with two passes of 31 requests for
each setting. No complete-result truncation or query timeout is added.

**Memory:** record cgroup total, anonymous/shared pages, file pages, sampled RSS
and available PSS. Process RSS sums can double-count shared pages; PostgreSQL
PSS may be unavailable. Sampled peaks and kernel whole-action peaks have different
boundaries. A final PSS is not a per-query peak.

**Interpretation:** a finished schedule may contain configuration failures. Only
fully validated queries are eligible for comparisons. One run is not a variance
study; the first pass is not claimed to be an OS-cold measurement.

## 5. Validate a different small dataset locally

After installing `environment/requirements.txt` into an isolated Python
environment:

```bash
python3 benchmark/baselines/scripts/benchmark_recovery.py prepare --input examples/analytics.jsonl --dest .runs/local-stage
python3 benchmark/baselines/scripts/benchmark_recovery.py check --root .runs/local-stage --binary target/release/trajstore --output .runs/local-validation --methods dag flat file_zstd duckdb parquet
```

This compares complete answers with the source-derived oracle. It is a portable
correctness check, not a resource-controlled performance benchmark. For the
PostgreSQL/CAS/RStore-style gate use the Linux container command above.
