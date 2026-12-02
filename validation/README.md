# Validation of this delivery

These are preparation-time checks of the packaged source and entry points,
not a new run of the private performance experiment.

| Check | Result and scope |
| --- | --- |
| Frozen source identity | All 36 non-README engine files match the recorded freeze; all included baseline dependencies and 14 harness files match their source map. |
| Rust tests | 81 tests passed, zero failed, with `--offline --locked --workspace --all-features`; includes crash recovery and large-record cases. |
| Native build | Rust 1.99.1 release build succeeded from the packaged Cargo workspace. |
| Native smoke | DAG/flat, text index on/off, three search plans, exact export and verification on eight synthetic calls; debug and default-feature release binaries checked. |
| Linux backend gate | 15 configurations × 76 queries = 1,140 full-output checks passed under 8 CPUs / 16 GiB / zero swap. Packaged adapters/workers mounted read-only into the existing recorded ARM64 experiment image. |
| Packaging tests | Schedule counts, omitted/changed measurement rejection and private-parameter exclusion checked. |
| Recorded evidence | All 1,308 main and 1,116 sensitivity rows retained; per-task and per-setting timing totals recomputed and checked. |
| Plot source | Numerical inputs regenerated and the four-page vector figure preview compiled with LaTeX. |
| Relocation | Checker, table/plot-data generators, schedule inspection and tiny native smoke exercised from a copied directory outside the original project. |

The new source-build Dockerfile is included; its full network-dependent rebuild
was not repeated for this handoff. The backend gate reused the original local
image and verified the newly packaged host-side launch path and adapter files.
The native Rust workspace was independently rebuilt locally. No 1,000-trajectory
build, main query run or sensitivity run was repeated.

Machine-readable records in this directory include the synthetic gate and smoke
receipts, engine test/build summary, and final portability/check summary. The
original experiment completion record remains separate in
`provenance/original/completion_audit.json`.
