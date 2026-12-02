# TrajStore 0.5.3 native implementation

This artifact carries the measured 0.5.3 Rust source, not the historical
CURRENT=0.5.1 distribution. Build from the artifact root with:

```sh
cargo build --locked --release -p trajstore-cli
cargo test --locked --workspace --all-features
```

- [Core library](trajstore-core/src/lib.rs): persistent storage and exact queries.
- [CLI](trajstore-cli/src/main.rs): standalone engine and persistent worker protocols.
- [Current design and parameters](../docs/DESIGN.md).
- [Reproduction instructions](../docs/REPRODUCING.md).
- [Measured task contracts](../docs/WORKLOAD.md).

All Rust files, Cargo manifests and Cargo.lock are byte-identical to the measured
freeze. Only this README was updated during packaging, replacing obsolete
release instructions and machine-local links. The original file checksum remains
in the provenance manifests.
