# Data and distribution boundary

## Included

- `examples/analytics.jsonl`: eight synthetic calls extracted from the frozen
  correctness fixture. They contain Unicode, repeated context, tool calls,
  multiple models, recorded statuses, invalid-call flags and separate sources.
- `examples/basic/`: two small synthetic calls and public API request examples.
- `evidence/metrics.json`: every measured main and sensitivity metric, with
  private query parameter values removed. No instance timing is removed.
- `analysis/paper_plots/evidence/paper_data.json`: the original manuscript's
  aggregate evidence used by its vector figure generators.
- Original protocol, source and input checksums, and completion evidence.

## External private inputs

The private cohort is not licensed or distributed by this handoff. Exact private
reproduction requires authorized access to these external directories:

```text
PREPARED/
  calls.parquet
  prepared.json
INPUTS/
  workload.json
  oracle.json
  sensitivity_queries.json
  input_validation.json
```

The prepared cohort has 1,000 trajectories and 62,089 calls, seed 1701, from
`private_agent_scale_v2`. `configs/private-input-contract.json` records the
required SHA-256 values. The launcher verifies them before any build or timing.
It neither downloads the cohort nor silently substitutes synthetic records.
`benchmark/harness/prepare_inputs.py` preserves the historical oracle preparation
code; it expects the original prepared 84-query input stage and is not a generic
public dataset downloader.

To validate a different authorized JSONL dataset, use
`benchmark/baselines/scripts/benchmark_recovery.py prepare/check`. That tool
derives a correctness workload and compares full results. It does **not** claim
to reproduce the private 109-query timings. See the reproduction guide.

## Size and memory definitions

The private source Parquet is approximately 6.806 GiB. The canonical logical
input/output/metadata total is approximately 32.807 GiB. This is an encoding and
compression difference, not evidence that conversion adds new logical calls.

Serving space includes each method's data and query-support structures. It
excludes the shared source, conversion staging and scratch query output.
PostgreSQL's primary space measure includes target-schema tables, TOAST and
indexes; the whole instance, including WAL/system files, is separately recorded.
These storage boundaries must be retained when using the exported results.

Build and query temporary space can be much larger than serving space. The
historical run exhausted host disk while converting the final unindexed flat
build; after explicit authorized staging cleanup, only that interrupted work
was resumed. A new run in this package never removes data automatically.
