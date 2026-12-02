# Provenance and packaging changes

## Reference identity

The reference is the frozen engine and harness of
`results/private_recovery_1000_sensitivity_v1`, not the evolving root checkout,
the older CURRENT=0.5.1 archive, a pure-memory 0.4.x implementation or an
unmerged compression research branch. The Rust workspace version is 0.5.3.

`provenance/source-map.json` maps each copied file to its project-relative source
and SHA-256. `provenance/original/engine_sha256.json`, `harness_sha256.json` and
`baseline_sha256.json` are the original full freeze manifests. The original
baseline freeze included many unused development scripts; this artifact carries
only the transitive imports required by the measured workers and correctness
gate. Included adapter files remain byte-identical.

## What changed while preparing this handoff

- The Rust implementation, manifests, lockfile and native tests are copied
  without functional changes. The engine README is replaced with a short current
  source map because the frozen README described older 0.5.1 release commands.
- The measured Python workers and baseline dependencies are copied unchanged.
- `tools/benchmark.py` is a **new packaging launcher**. It replaces machine-local
  host paths with explicit arguments, uses fresh isolated output/volume names,
  preserves serial scheduling and resource limits, checks external input hashes,
  and invokes the original container workers. It does not implement new query
  logic or reuse stored answers.
- `tools/smoke.py`, package consistency checks, documentation and dependency/build
  recipes are new handoff support. Their checks are not new performance results.
- Recorded metrics omit private parameter values but retain all 109 query IDs,
  all 13 main configurations and all 18 sensitivity settings, including failures.
- Original manuscript plot sources and their complete-workload aggregate input
  are included. The abandoned selected-instance manuscript is not included.

`benchmark/harness/run.py`, `common.py` and `finalize.py` are retained as
historical control/provenance code. They contain original workspace assumptions
and are **not portable entry points**. Use `tools/benchmark.py` instead.
`baseline.py` also contains legacy command branches; the launcher invokes the
measured `runtime.py` path, not those standalone branches.

`analysis/rebuild_private_report.py` is the final historical report generator.
It expects a complete original result/evidence layout, including its audit and
infrastructure records. For the self-contained exported evidence, use
`analysis/export_tables.py` and the plot generators instead.

No raw experiment file, original paper, release pointer or project engine file
is changed by preparing this directory. No new benchmark rankings are implied.

## Integrity

`MANIFEST.json` inventories delivered files (excluding itself and user-created
build/run directories). `python3 tools/check_artifact.py` checks those hashes,
the original code identities, import closure and the completeness/consistency
of the exported full measurements. See `validation/README.md` for checks
actually completed during preparation.
