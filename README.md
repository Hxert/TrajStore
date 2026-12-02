# TrajStore: publication code artifact

This directory contains the **measured TrajStore 0.5.3 implementation**, its
baseline adapters, correctness checks, benchmark workers and result-generation
code. It is an unpacked source handoff. It does not start an experiment on import
and contains no private trajectory payloads or prebuilt databases.

The reference experiment is `private_recovery_1000_sensitivity_v1`: 1,000
trajectories, 62,089 calls, 13 attempted configurations, **109 queries per
successful configuration**, and 18 TrajStore sensitivity settings. Twelve main
configurations completed; DuckDB exhausted its 16 GiB container during building.
All 2,424 completed timed outputs passed the recorded full-output checks.
The complete measured workload is retained. The proposed instance-removal edit
of the manuscript is not used by this code artifact.

## Start here

| Goal | Entry point |
| --- | --- |
| Build the independent Rust engine | `cargo build --locked --release -p trajstore-cli` |
| Run the Rust tests, including crash recovery | `cargo test --locked --workspace --all-features` |
| Run a small DAG/flat, indexed/unindexed example | `python3 tools/smoke.py` |
| Check source identity and measurement consistency | `make check` |
| Export complete recorded metrics and plot data | `make tables` |
| Inspect the benchmark schedule without executing it | `python3 tools/benchmark.py plan` |
| Run the synthetic cross-backend correctness gate | See [reproduction instructions](docs/REPRODUCING.md) |
| Repeat the private-data experiment | See [data contract](docs/DATA.md) and [reproduction instructions](docs/REPRODUCING.md) |

Run commands from this directory. Rust **1.99.1** is the recorded toolchain;
Cargo.lock is included. Native building and engine use do not require Python,
PostgreSQL or Docker. Python 3.9+ is sufficient for the package checker, smoke
test, table exporter and launcher. The benchmark image uses Python 3.12 and
PostgreSQL 18.6. A first dependency installation or source image build requires
network access; execution with an existing image does not download anything.

```bash
cargo build --locked --release -p trajstore-cli
python3 tools/smoke.py
python3 tools/check_artifact.py
python3 analysis/export_tables.py
```

The smoke test uses eight explicitly synthetic records. It checks complete
restoration, integrity verification, positive and absent searches, both layouts
and both index settings. It is a correctness demonstration, not a substitute
for the private workload's performance measurements.

## Directory map

```text
Cargo.toml, Cargo.lock         Locked Rust workspace, version 0.5.3
crates/                       Core engine, CLI, native tests
examples/                     Small public synthetic records and requests
benchmark/baselines/scripts/  Measured adapters and their required imports
benchmark/harness/            Unchanged measured workers and historical controls
configs/                      Main profile and external private-input checksums
environment/                  Build recipe and pinned dependency versions
tools/                        Portable launcher, smoke check, artifact checker
analysis/                     Full metric exports and original plot-generation code
evidence/                     Payload-free recorded measurements, including failures
provenance/                   Source-to-artifact mapping and original identities
docs/                         Design, tasks, baselines, data and reproduction guide
tests/                        Packaging/launcher consistency tests
validation/                   Checks actually performed on this delivery
MANIFEST.json                 File inventory and SHA-256 checksums
```

The main paper profile fixes the persistent format, enables trigram candidates,
uses `auto`, keeps the lookup cache at 64 MiB, and varies only the decoded
page/node cache budget B. The full main run used B=512 MiB. DAG is the proposed
layout and flat is its representation control. B is **not an RSS ceiling** and
changing it does not change database size. See [design and parameters](docs/DESIGN.md).

## Reading and verification

- [What the implementation contains](docs/DESIGN.md)
- [Query meanings, including exact output contracts](docs/WORKLOAD.md)
- [What each baseline stores and executes](docs/BASELINES.md)
- [Build, gate and benchmark commands](docs/REPRODUCING.md)
- [Private-data boundary and synthetic example](docs/DATA.md)
- [How results and figures are regenerated](analysis/README.md)
- [Provenance and packaging changes](docs/PROVENANCE.md)
- [Third-party attribution](THIRD_PARTY_NOTICES.md) and [license status](LICENSE_STATUS.md)
- [Validation record](validation/README.md)

This directory deliberately excludes the evolving workspace's Python mock
engines, obsolete experiment branches, historical binary releases, machine
credentials, raw data, conversion staging, database files and large build
outputs. The original project and measured result directories remain separate.
No publication archive or upload has been created.
