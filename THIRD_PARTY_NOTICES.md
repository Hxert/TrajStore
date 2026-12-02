# Third-party notices

## AgentFootprint CAS core

Location: `benchmark/baselines/scripts/vendor/agentfootprint/`.

Repository: https://github.com/polyuiislab/AgentFootprint

Recorded commit: `fb32377518353898a3600ba871639854dc6a4389`.

The unmodified `cas_compactor.py`, original `LICENSE` (MIT), and
`PROVENANCE.json` are distributed together. Our benchmark adapter is separate;
use of this code is not a claim that the full author application is being run.

## RStore-style adapters

`rstore_layout.py` and its adapter implement a local offline version-layout
comparison inspired by RStore. They are not a vendored original RStore release.
This distinction should be retained in descriptions and figure labels.

## Dependencies

Rust dependency versions/checksums are recorded in Cargo.lock, including redb
4.4.0 and Zstd bindings. Python benchmark versions are in
`environment/requirements.txt`; the historical broader dependency lock is
`environment/original-requirements.lock`. PostgreSQL/Python image references are
in the Dockerfile and `environment/images.lock.env`.

Plot rendering uses LaTeX with TikZ/PGFPlots; no external stock images or fonts
are redistributed. The dependency build commands fetch upstream packages using
their own licenses. See `LICENSE_STATUS.md` for first-party source status.
