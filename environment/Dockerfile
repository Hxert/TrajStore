# Source rebuild recipe. The historical image identity is in provenance/original/images.json.
FROM rust:1.99.1-slim-bookworm AS engine
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo test --locked --release --workspace --all-features
RUN cargo build --locked --release -p trajstore-cli

FROM python:3.12-slim-bookworm@sha256:e697c81897302a4c4333bade000d98038fbb21eb064f8ee1fd42d02ebcd9d337 AS python
COPY environment/requirements.txt /requirements.txt
RUN python -m pip install --no-cache-dir -r /requirements.txt && python -m pip check

FROM postgres:18.6-bookworm@sha256:5c4783a8cc3f0074912164f94dfa1be4e043438f0f707cf968d7af9a0d31a2c8
COPY --from=python /usr/local/ /usr/local/
COPY --from=engine /build/target/release/trajstore /usr/local/bin/trajstore
ENV PATH="/usr/local/bin:/usr/lib/postgresql/18/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    TRAJ_THREADS=8 OMP_NUM_THREADS=8 OPENBLAS_NUM_THREADS=8 \
    DUCKDB_MEMORY_LIMIT=12GiB DUCKDB_BUILD_THREADS=2 DUCKDB_PRESERVE_INSERTION_ORDER=false
RUN ldconfig && trajstore --version && python -c "import duckdb, pyarrow, psycopg, psutil, simplejson, zstandard"
WORKDIR /workspace
ENTRYPOINT ["python"]
